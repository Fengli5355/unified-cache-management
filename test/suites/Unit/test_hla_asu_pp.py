# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
"""CPU checks of stage geometry, native group lookup and PP/TP key routing."""

import __future__

import ast
import hashlib
import logging
import math
import pickle
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from types import MethodType
from types import SimpleNamespace as NS

import pytest
from test_hla_asu_compact import DIRECTORY, Store, configs, connector_class, module
from test_hla_asu_layerwise import GROUPS, UNITS, geometry, layerwise_class


class Hasher:
    seed = b"root"

    def __call__(self, value):
        return hashlib.sha256(pickle.dumps(value)).digest()[:16]

    def make_request_block_hasher(self, *args):
        return lambda request: []


@pytest.fixture
def native(connector_class):
    cls = connector_class
    names = {
        "GroupInfo",
        "SchedulerContext",
        "KVCacheGroupManager",
        "block_size_from_kv_cache_spec",
        "is_mamba_align_kv_cache_spec",
        "participates_in_prefix_caching",
        "group_state_flags",
        "kv_cache_layout_name",
        "is_cuda_blnhc_layout",
        "is_npu_layer_major_blnhc",
    }
    namespace = dict(
        math=math,
        dataclass=dataclass,
        field=field,
        ThreadPoolExecutor=ThreadPoolExecutor,
        MambaSpec=cls.Mamba,
        UniformTypeKVCacheSpecs=cls.Uniform,
        current_platform=NS(device_type="npu", is_cuda_alike=lambda: False),
        logger=logging.getLogger("asu_pp_test"),
        _BLNHC_UNHASHED_ROLES=("compressed", "raw_key"),
        _record_counter=lambda _: None,
    )
    tree = ast.parse((DIRECTORY / "hla_connector.py").read_text())
    nodes = [node for node in tree.body if getattr(node, "name", None) in names]
    parent = next(
        node
        for node in tree.body
        if getattr(node, "name", None) == "UCMHybridLinearAttentionConnector"
    )
    nodes += [
        node
        for node in parent.body
        if getattr(node, "name", None)
        in {
            "_stage_ids",
            "_scope_blocks",
            "_scope_blocks_tp",
            "_keep_owned",
        }
    ]
    exec(
        compile(
            ast.Module(body=nodes, type_ignores=[]),
            "native_pp",
            "exec",
            flags=__future__.annotations.compiler_flag,
        ),
        namespace,
    )
    cls.set_xfer_handshake_metadata_pp_aware.__globals__.update(
        KVCacheGroupManager=namespace["KVCacheGroupManager"],
        SchedulerContext=namespace["SchedulerContext"],
    )
    return namespace


def stage_layout(stage, *, layerwise=True, state_only=False, unequal=False):
    selected = {0: (0, 1), 1: (2, 3)}[stage]
    groups = {stage + 1: GROUPS[stage + 1]}
    units = {stage + 1: UNITS[stage + 1]}
    if not state_only:
        names = tuple(GROUPS[0].names[i] for i in selected)
        sizes = tuple(GROUPS[0].sizes[i] for i in selected)
        if unequal and stage == 1:
            sizes = ((2048,), (512,))
        groups[0] = module.CompactGroup("attention", names, sizes)
        units[0] = (names,)
    layout = (
        module.CompactLayerLayout(groups, units)
        if layerwise
        else module.CompactLayout(groups, allow_partial=True)
    )
    layout.segments = {
        name: geometry().segments[name]
        for group in groups.values()
        for name in group.names
    }
    return layout


def setup(
    cls, native, *, layerwise=True, state_only=False, unequal=False, stage_nsids=None
):
    base = cls.base if layerwise else cls
    config, caches = configs(base)
    config.parallel_config.pipeline_parallel_size = 2
    config.launch["use_layerwise"] = layerwise
    store_config = config.launch["ucm_connectors"][0]["ucm_connector_config"]
    store_config["asu_fake_backend_path"] = "/cache"
    if stage_nsids is not None:
        store_config["asu_pp_ns_ids"] = stage_nsids
    for spec in caches.kv_cache_groups[0].kv_cache_spec.kv_cache_specs.values():
        spec.block_size = 4
    for group in caches.kv_cache_groups[1:]:
        group.kv_cache_spec.block_size = 4
    workers, payloads = {}, {}
    for stage in range(2):
        config.test_pp_rank = stage
        worker = cls(config, "worker", caches)
        worker.compact_layout = stage_layout(
            stage,
            layerwise=layerwise,
            state_only=state_only and stage == 1,
            unequal=unequal,
        )
        worker.store = module.CompactStoreRouter(
            worker.compact_layout,
            {kind: Store() for kind in worker.compact_layout.sizes},
        )
        worker.is_mla, worker.tp_size, worker.tp_rank = True, 2, 0
        worker._stage_hasher = (
            None if stage == 0 else lambda key: Hasher()((b"stage1", key))
        )
        worker._owned_group_ids = set(worker.compact_layout.groups)
        worker.request_hasher = Hasher()
        for name in ("_scope_blocks", "_scope_blocks_tp", "_keep_owned"):
            setattr(worker, name, MethodType(native[name], worker))
        payloads[stage, 0] = worker.get_handshake_metadata()
        workers[stage] = worker
    config.test_pp_rank = 0
    scheduler = cls(config, "scheduler", caches)
    scheduler.request_hasher = Hasher()
    scheduler._stage_hashers = {0: None, 1: workers[1]._stage_hasher}
    scheduler._stage_ids = MethodType(native["_stage_ids"], scheduler)
    scheduler._rank_consistency = NS(
        lookup_on_prefix=lambda store, keys: store.lookup_on_prefix(keys),
        lookup_all=lambda store, keys: store.lookup(keys),
    )
    scheduler.set_xfer_handshake_metadata_pp_aware(payloads)
    for stage, worker in workers.items():
        for kind, store in worker.store.stores.items():
            scheduler._stage_stores[stage].stores[kind].values = store.values
    return scheduler, workers, payloads


def populate(scheduler, workers, *, layerwise=True):
    hashes = [[b"prefix0", b"prefix1", b"prefix2"], [], [], []]
    for worker in workers.values():
        for gid, group in worker.compact_layout.groups.items():
            if group.kind == "attention":
                keys = hashes[0]
            else:
                info = scheduler.group_manager.groups_by_id[gid]
                keys = [
                    scheduler.group_manager.compute_mamba_align_state_hash(
                        info, pos, hashes
                    )
                    for pos in (4, 8, 12)
                ]
            _, keys, blocks, gids = worker._scope_blocks(
                keys, [0, 1, 2], [gid] * 3, 3 if group.kind == "attention" else 0, False
            )
            if layerwise:
                for unit in range(len(worker.compact_layout.units[gid])):
                    view = module.CompactLayerStoreView(worker.store, gid, unit, blocks)
                    view.wait(view.dump_data(keys, [0] * 3, [[], [], []]))
            else:
                worker.store.bind(keys, blocks, gids, [[], [], []])
                worker.store.wait(worker.store.dump_data(keys, [0] * 3, [[], [], []]))
    return hashes


@pytest.mark.parametrize("layerwise", [False, True])
def test_pp_lookup_matches_actual_worker_scoping_and_all_stages(
    connector_class, layerwise_class, native, layerwise
):
    cls = layerwise_class if layerwise else connector_class
    scheduler, workers, payloads = setup(cls, native, layerwise=layerwise)
    try:
        hashes = populate(scheduler, workers, layerwise=layerwise)
        assert scheduler._lookup_all_stages(0, hashes, "req")[:2] == (12, 3)
        assert scheduler._lookup_all_stages(4, hashes, "req")[:2] == (8, 2)
        assert scheduler.group_manager.owner_stages == {0: [0, 1], 1: [0], 2: [1]}
        old = dict(scheduler._stage_stores)
        scheduler.set_xfer_handshake_metadata_pp_aware(payloads)
        assert scheduler._stage_stores == old
        worker = workers[1]
        original = scheduler.group_manager.compute_mamba_align_state_hash(
            scheduler.group_manager.groups_by_id[2], 12, hashes
        )
        scoped = worker._stage_hasher(original)
        del worker.store.stores["state"].values[
            worker.compact_layout.keys(scoped, 2)[0]
        ]
        assert scheduler._lookup_all_stages(0, hashes, "req")[:2] == (8, 2)
        first = worker.compact_layout.keys(worker._stage_hasher(hashes[0][0]), 0)[0]
        del worker.store.stores["attention"].values[first]
        assert scheduler._lookup_all_stages(0, hashes, "req")[:2] == (0, 0)
    finally:
        scheduler.shutdown()


def test_pp_stage_with_only_states_still_constrains_common_boundary(
    layerwise_class, native
):
    scheduler, workers, _ = setup(layerwise_class, native, state_only=True)
    try:
        hashes = populate(scheduler, workers)
        assert scheduler._lookup_all_stages(0, hashes, "req")[:2] == (12, 3)
        assert set(scheduler._stage_stores[1].stores) == {"state"}
        workers[1].store.stores["state"].values.clear()
        assert scheduler._lookup_all_stages(0, hashes, "req")[:2] == (0, 0)
    finally:
        scheduler.shutdown()


def test_pp_namespace_requires_fixed_entry_size(connector_class, native):
    with pytest.raises(ValueError, match="conflicting PP valuesizes"):
        setup(connector_class, native, layerwise=False, unequal=True)
    connector_class.test_configs.clear()
    scheduler, _, _ = setup(
        connector_class,
        native,
        layerwise=False,
        unequal=True,
        stage_nsids=[[101, 102], [201, 202]],
    )
    try:
        created = connector_class.test_configs
        assert [config["kv_ns_ids"] for config in created] == [
            [101],
            [102],
            [201],
            [202],
        ]
        assert [config["block_size"] for config in created] == [1536, 1024, 2560, 1024]
        assert "/pp0/attention" in created[0]["asu_fake_backend_path"]
        assert "/pp1/attention" in created[2]["asu_fake_backend_path"]
    finally:
        scheduler.shutdown()


def test_pp_tp_private_state_keys_and_owned_group_filter(layerwise_class, native):
    scheduler, workers, _ = setup(layerwise_class, native)
    try:
        worker = workers[1]
        worker.tp_rank = 3  # global rank: PP1, TP1
        context, keys, blocks, groups = worker._scope_blocks(
            [b"attention", b"state0", b"state1"], [2, 3, 4], [0, 1, 2], 1, False
        )
        context, keys, blocks, groups = worker._keep_owned(
            context, keys, blocks, groups
        )
        assert groups == [0, 2] and blocks == [2, 4]
        assert context == [
            worker._stage_hasher(b"attention"),
            worker._stage_hasher(b"state1"),
        ]
        assert keys[0] == context[0]
        assert keys[1] == worker.request_hasher(context[1])
    finally:
        scheduler.shutdown()


def test_pp_attention_dump_slices_cover_all_blocks_per_stage(layerwise_class, native):
    scheduler, workers, _ = setup(layerwise_class, native)
    try:
        for worker in workers.values():
            slices = []
            for rank in (0, 1):
                worker.tp_rank = rank
                _, keys, _, _ = worker._scope_blocks(
                    [b"a", b"b", b"c", b"state"],
                    [1, 2, 3, 4],
                    [0, 0, 0, worker.pp_rank + 1],
                    3,
                    True,
                )
                slices.extend(keys[:-1])
            expected = [
                worker._stage_hasher(key) if worker._stage_hasher else key
                for key in (b"a", b"b", b"c")
            ]
            assert slices == expected
    finally:
        scheduler.shutdown()


@pytest.mark.parametrize("bad", ["missing_stage", "tp_mismatch", "changed_format"])
def test_pp_handshake_rejects_missing_or_changed_stage_geometry(
    layerwise_class, native, bad
):
    scheduler, _, payloads = setup(layerwise_class, native)
    try:
        import copy

        payloads = copy.deepcopy(payloads)
        if bad == "missing_stage":
            del payloads[1, 0]
        elif bad == "tp_mismatch":
            payloads[1, 1] = copy.deepcopy(payloads[1, 0])
            payloads[1, 1]["hla_asu_compact"]["format"] = "ff" * 32
        else:
            payloads[1, 0]["hla_asu_compact"]["format"] = "ff" * 32
        with pytest.raises(ValueError):
            scheduler.set_xfer_handshake_metadata_pp_aware(payloads)
    finally:
        scheduler.shutdown()
