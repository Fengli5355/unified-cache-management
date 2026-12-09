# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
"""CPU coverage of compact entries and the actual native layerwise pipeline."""

import __future__

import ast
import copy
import logging
from collections import defaultdict
from types import SimpleNamespace as NS

import pytest
from test_hla_asu_compact import (
    DIRECTORY,
    Store,
    Tensor,
    configs,
    connector_class,
    module,
    query_view,
)

MLA0 = "model.layers.1.self_attn.attn"
IDX0 = "model.layers.1.self_attn.indexer.k_cache"
MLA1 = "model.layers.3.self_attn.attn"
IDX1 = "model.layers.3.self_attn.indexer.k_cache"
KDA0 = "model.layers.0.linear_attn"
KDA1 = "model.layers.2.linear_attn"
GROUPS = {
    0: module.CompactGroup(
        "attention", (MLA0, IDX0, MLA1, IDX1), ((1024,), (512,), (1024,), (512,))
    ),
    1: module.CompactGroup("state", (KDA0,), ((512, 512),)),
    2: module.CompactGroup("state", (KDA1,), ((512, 512),)),
}
UNITS = {0: ((MLA0, IDX0), (MLA1, IDX1)), 1: ((KDA0,),), 2: ((KDA1,),)}


def geometry():
    value = module.CompactLayerLayout(GROUPS, UNITS)
    value.segments = {
        MLA0: [(10000, 4096)],
        IDX0: [(12000, 4096)],
        MLA1: [(20000, 4096)],
        IDX1: [(22000, 4096)],
        KDA0: [(30000, 8192), (31024, 8192)],
        KDA1: [(40000, 8192), (41024, 8192)],
    }
    return value


@pytest.fixture
def layerwise_class(connector_class):
    base = connector_class
    test_logger = logging.getLogger("layerwise_asu_test")
    test_logger.error_limit = test_logger.error
    namespace = dict(
        copy=copy,
        defaultdict=defaultdict,
        UCMHybridLinearAttentionConnector=base.__bases__[0],
        is_cuda_blnhc_layout=lambda _: False,
        state_group_ids=lambda _: {1, 2},
        UCMConnectorMetadata=NS,
        logger=test_logger,
        ucmmetrics=NS(update_stats=lambda _: None),
    )
    tree = ast.parse((DIRECTORY / "hla_connector.py").read_text())
    native = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef)
        and node.name == "UCMHybridLinearAttentionLayerWiseConnector"
    )
    exec(
        compile(
            ast.Module(body=[native], type_ignores=[]),
            "native_layerwise",
            "exec",
            flags=__future__.annotations.compiler_flag,
        ),
        namespace,
    )
    namespace.update(
        UCMAsuHybridLinearAttentionConnector=base,
        CompactLayerLayout=module.CompactLayerLayout,
        CompactLayerStoreView=module.CompactLayerStoreView,
        PendingDumpTask=NS,
        KVConnectorRole=NS(WORKER="worker", SCHEDULER="scheduler"),
        _has_layer_component=lambda name, parts: bool(set(name.split(".")) & parts),
    )
    tree = ast.parse((DIRECTORY / "hla_asu_layerwise_connector.py").read_text())
    node = next(node for node in tree.body if isinstance(node, ast.ClassDef))
    exec(
        compile(ast.Module(body=[node], type_ignores=[]), "asu_layerwise", "exec"),
        namespace,
    )
    cls = namespace[node.name]
    cls.base = base
    return cls


def worker(cls):
    config, caches = configs(cls.base)
    config.launch["use_layerwise"] = True
    obj = cls(config, "worker", caches)
    obj.compact_layout = geometry()
    obj.store = module.CompactStoreRouter(
        geometry(), {"attention": Store(), "state": Store()}
    )
    obj.layer_order = [KDA0, IDX0, MLA0, KDA1, IDX1, MLA1]
    obj.layer_pos = {name: pos for pos, name in enumerate(obj.layer_order)}
    obj.layer_to_group = {
        name: gid for gid, group in GROUPS.items() for name in group.names
    }
    obj.layer_to_slot = {
        name: slot
        for gid, units in UNITS.items()
        for slot, names in enumerate(units)
        for name in names
    }
    obj.layer_name_to_id = {KDA0: 0, MLA0: 1, IDX0: 1, KDA1: 2, MLA1: 3, IDX1: 3}
    obj.load_tasks = defaultdict(dict)
    obj._load_bytes_by_pair = defaultdict(int)
    obj._load_bytes_total = 0
    obj._load_bytes_recorded = False
    obj._failure_req_ids = set()
    obj._submitted_positions = set()
    obj._submitted_group_slots = set()
    obj._waited_group_slots = set()
    obj._waited_layers = set()
    obj._dumped_layers = set()
    obj._dumped_group_slots = set()
    obj._dump_plan = None
    obj._dump_tasks = []
    obj._save_bytes_total = 0
    obj.is_save = False
    obj.need_load = True
    obj.is_mla = True
    obj.request_data = [
        ("request", [b"a", b"s", b"t"], [b"a", b"s", b"t"], [2, 3, 4], [0, 1, 2])
    ]
    obj.plan = (
        [b"a", b"s", b"t"],
        [2, 3, 4],
        [0, 1, 2],
        {"request"},
        {"request": {b"a", b"s", b"t"}},
    )
    obj._connector_metadata = NS()
    obj.kv_cache_layout = NS()
    obj._get_connector_metadata = lambda: obj._connector_metadata
    obj._mark_load_failed = lambda _, request: obj._failure_req_ids.add(request)
    obj.enable_event_sync = True
    events, destroyed = [], []
    obj._get_event_handle = lambda: events.append(len(events) + 1) or events[-1]
    obj.device = NS(
        synchronize=lambda: None,
        destroy_event_handle=destroyed.append,
        destroy_event_handles=lambda: destroyed.extend(
            event for event in events if event not in destroyed
        ),
    )
    obj.events, obj.destroyed, obj.finished = events, destroyed, []
    obj._rank_consistency = NS(
        submit_load=lambda view, contexts, keys, indices, ptrs, **kw: (
            view,
            view.load_data(keys, indices, ptrs, **kw),
        ),
        wait_load=lambda task: task[0].wait(task[1]),
        submit_dump=lambda view, contexts, keys, indices, ptrs, event: (
            view,
            view.dump_data(keys, indices, ptrs, event),
        ),
        wait_dump=lambda task: task[0].wait(task[1]),
        finish_dump=obj.finished.append,
    )
    obj._reset_transfer_state = lambda: None
    obj._build_checkpoint_windows()
    return obj


def test_layer_values_and_keys_are_uniform_and_separate_from_direct():
    layout = geometry()
    assert layout.sizes == {"attention": (1024, 512), "state": (512, 512)}
    assert len(layout.keys(b"a", 0)) == 2
    assert len(set(layout.keys(b"a", 0))) == 2
    assert layout.keys(b"a", 0) != module.CompactLayout(GROUPS).keys(b"a", 0)
    assert layout.keys(b"a", 0) == geometry().keys(b"a", 0)
    assert layout.addresses(0, 2) == [[18192, 20192], [28192, 30192]]


def test_attention_lookup_requires_every_layer_entry():
    g, store = geometry(), Store()
    view = query_view()(g, store, [0])
    for key in g.keys(b"a", 0):
        store.values[key] = True
    assert view.lookup_on_prefix([b"a"]) == 0
    del store.values[g.keys(b"a", 0)[1]]
    assert view.lookup_on_prefix([b"a"]) == -1
    assert view.last_missing[0][1] == g.labels(0)[1]


def test_heterogeneous_attention_entries_need_separate_namespace():
    groups = dict(GROUPS)
    groups[0] = module.CompactGroup(
        "attention", (MLA0, IDX0, MLA1, IDX1), ((1024,), (512,), (2048,), (512,))
    )
    with pytest.raises(ValueError, match="equal entry formats"):
        module.CompactLayerLayout(groups, UNITS)


def test_native_prefetch_waits_and_deduplicates_mla_indexer(layerwise_class):
    obj = worker(layerwise_class)
    obj.start_load_kv(None)
    assert len(obj.store.stores["state"].calls) == 1
    assert len(obj.store.stores["attention"].calls) == 1
    for name in obj.layer_order:
        obj.wait_for_layer_load(name)
    assert len(obj.store.stores["attention"].calls) == 2
    assert len(obj.store.stores["state"].calls) == 2
    assert not obj.load_tasks
    assert obj.store.stores["attention"].waits == [1, 2]
    assert obj.store.stores["state"].waits == [1, 2]
    assert obj._load_bytes_total == 2 * 1536 + 2 * 1024
    assert all(
        call[3]["distribute_backend_load"]
        for call in obj.store.stores["attention"].calls
    )
    assert not any(
        call[3]["distribute_backend_load"] for call in obj.store.stores["state"].calls
    )


def test_checkpoint_hook_dumps_window_then_catches_up_tail(layerwise_class):
    obj = worker(layerwise_class)
    obj.need_load = False
    obj.save_kv_layer(IDX0, None, None)
    assert not obj.store.stores["attention"].calls
    obj.save_kv_layer(MLA0, None, None)
    assert len(obj.store.stores["attention"].calls) == 1
    assert len(obj.store.stores["state"].calls) == 1
    obj.save_kv_layer(MLA0, None, None)
    obj.wait_for_save()
    assert len(obj.store.stores["attention"].calls) == 2
    assert len(obj.store.stores["state"].calls) == 2
    assert obj.finished == [{"request"}]
    assert sorted(obj.destroyed) == obj.events
    assert not obj._dump_tasks and obj._dump_plan is None
    assert all(
        len(row) == 2 and all(row)
        for store in obj.store.stores.values()
        for call in store.calls
        for row in call[2]
    )
    assert all(
        index == 0
        for store in obj.store.stores.values()
        for call in store.calls
        for index in call[1]
    )


@pytest.mark.parametrize("phase", ["fail_submit", "fail_wait"])
def test_dump_error_drains_other_layers_and_releases_events(layerwise_class, phase):
    obj = worker(layerwise_class)
    obj.need_load = False
    setattr(obj.store.stores["state"], phase, True)
    obj.wait_for_save()
    assert obj.store.stores["attention"].waits == [1, 2]
    assert sorted(obj.destroyed) == obj.events
    assert obj.finished == [{"request"}]


def test_load_error_marks_request_failed_and_drains_prefetched_partner(layerwise_class):
    obj = worker(layerwise_class)
    obj.store.stores["state"].fail_wait = True
    obj.start_load_kv(None)
    obj.wait_for_layer_load(KDA0)
    assert obj._failure_req_ids == {"request"}
    obj._drain_unwaited_loads()
    assert obj.store.stores["attention"].waits == [1]
    assert not obj.load_tasks


def test_layerwise_scheduler_adopts_worker_units_and_store_geometry(layerwise_class):
    obj = worker(layerwise_class)
    config, caches = configs(layerwise_class.base)
    config.launch["use_layerwise"] = True
    scheduler = layerwise_class(config, "scheduler", caches)
    scheduler.set_xfer_handshake_metadata_pp_aware(
        {(0, 0): obj.get_handshake_metadata()}
    )
    assert scheduler.compact_layout.units == obj.compact_layout.units
    assert scheduler.compact_layout.keys(b"a", 0) == obj.compact_layout.keys(b"a", 0)
    assert [c["block_size"] for c in layerwise_class.base.test_configs] == [1536, 1024]
    assert all("layerwise" in c["unique_id"] for c in layerwise_class.base.test_configs)


@pytest.mark.parametrize(
    "field",
    [
        "pipeline_parallel_size",
        "prefill_context_parallel_size",
        "decode_context_parallel_size",
    ],
)
def test_layerwise_still_rejects_parallel_context_and_pipeline_modes(
    layerwise_class, field
):
    config, caches = configs(layerwise_class.base)
    config.launch["use_layerwise"] = True
    setattr(config.parallel_config, field, 2)
    with pytest.raises(ValueError, match="PP, PCP or DCP"):
        layerwise_class(config, "worker", caches)


def test_repeated_checkpoint_has_explicit_per_request_layer_destinations(
    layerwise_class,
):
    obj = worker(layerwise_class)
    obj.request_data.append(
        ("other", [b"a", b"s", b"t"], [b"a", b"s", b"t"], [5, 6, 7], [0, 1, 2])
    )
    obj.start_load_kv(None)
    calls = obj.store.stores["state"].calls
    assert calls[0][0] == calls[1][0]
    assert calls[0][2].tolist() == obj.compact_layout.addresses(1, 3)
    assert calls[1][2].tolist() == obj.compact_layout.addresses(1, 6)
    obj._drain_unwaited_loads()


def test_registration_groups_real_layer_ids_and_does_not_use_padded_shards(
    layerwise_class,
):
    obj = worker(layerwise_class)
    direct = module.CompactLayout(GROUPS)
    obj._make_compact_layout = lambda _: direct
    obj._kv_cache_config = NS()
    storage = NS(data_ptr=lambda: 8192, nbytes=lambda: 100000)

    class StateTensor(Tensor):
        def untyped_storage(self):
            return storage

    obj.kv_caches = {
        KDA0: [StateTensor(), StateTensor()],
        KDA1: [StateTensor(), StateTensor()],
    }
    physical = NS(
        layer_anchors={
            name: [
                NS(ptr=segments[0][0], block_stride=segments[0][1], copy_size=size[0])
            ]
            for name, size in zip(GROUPS[0].names, GROUPS[0].sizes)
            for segments in [geometry().segments[name]]
        },
        _iter_kv_tensors=iter,
        direct_group_bytes={},
        layer_column_bytes={},
    )

    def register(caches):
        assert not obj.use_layerwise and not obj.launch_config["use_layerwise"]
        return physical, None, None

    obj._register_common = register
    obj._create_store_bound = lambda layout, *args: setattr(
        obj, "store", obj._create_store(layout)
    )
    obj.register_kv_caches(obj.kv_caches)
    assert obj.use_layerwise and obj.launch_config["use_layerwise"]
    assert obj.compact_layout.units == UNITS
    assert obj.layer_to_slot[MLA0] == obj.layer_to_slot[IDX0] == 0
    assert obj.layer_to_slot[MLA1] == obj.layer_to_slot[IDX1] == 1
    assert [c["block_size"] for c in layerwise_class.base.test_configs] == [1536, 1024]
    assert obj.compact_layout.segments[KDA0][0][1] == 2048


def test_layer_entry_byte_roundtrip_at_different_physical_blocks():
    g, memory = geometry(), {}

    class ByteStore(Store):
        def __init__(self, sizes):
            super().__init__()
            self.sizes = sizes

        def dump_data(self, keys, indices, rows, **options):
            handle = super().dump_data(keys, indices, rows, **options)
            for key, row in zip(keys, rows):
                self.values[key] = b"".join(memory[int(addr)] for addr in row)
                assert len(self.values[key]) == sum(self.sizes)
            return handle

        def load_data(self, keys, indices, rows, **options):
            self.calls.append((keys, indices, rows, options))
            for key, row in zip(keys, rows):
                offset = 0
                for addr, size in zip(row, self.sizes):
                    memory[int(addr)][:] = self.values[key][offset : offset + size]
                    offset += size
            return len(self.calls)

    stores = {kind: ByteStore(sizes) for kind, sizes in g.sizes.items()}
    router = module.CompactStoreRouter(g, stores)
    for gid, units in UNITS.items():
        kind = GROUPS[gid].kind
        for unit in range(len(units)):
            for addr, size in zip(g.addresses(gid, 0)[unit], g.sizes[kind]):
                memory[addr] = bytearray([len(memory) + 1]) * size
            for addr, size in zip(g.addresses(gid, 1)[unit], g.sizes[kind]):
                memory[addr] = bytearray(size)
            write = module.CompactLayerStoreView(router, gid, unit, [0])
            write.wait(write.dump_data([b"checkpoint"], [0], [[]], 13))
            read = module.CompactLayerStoreView(router, gid, unit, [1])
            read.wait(read.load_data([b"checkpoint"], [0], [[]]))
            for before, after in zip(
                g.addresses(gid, 0)[unit], g.addresses(gid, 1)[unit]
            ):
                assert memory[before] == memory[after]
