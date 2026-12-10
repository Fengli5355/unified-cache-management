# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
"""CPU-only coverage of the private ASU serialization and task router."""

import ast
import copy
import importlib.util
import logging
import math
import sys
from pathlib import Path
from types import SimpleNamespace as NS

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[3]
DIRECTORY = ROOT / "ucm/integration/vllm"
spec = importlib.util.spec_from_file_location(
    "compact_asu_test_layout", DIRECTORY / "hla_asu_layout.py"
)
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


def layout():
    return module.CompactLayout(
        {
            0: module.CompactGroup("attention", ("mla", "indexer"), ((1024,), (512,))),
            1: module.CompactGroup("state", ("kda0", "kda1"), ((512, 512), (512, 512))),
            2: module.CompactGroup("state", ("kda2",), ((512, 512),)),
        }
    )


class Store:
    def __init__(self):
        self.calls = []
        self.values = {}
        self.waits = []
        self.ready = True
        self.fail_submit = self.fail_wait = self.fail_check = False

    def dump_data(self, keys, indices, rows, **options):
        if self.fail_submit:
            raise RuntimeError("submit")
        self.calls.append((list(keys), list(indices), rows.copy(), options))
        for key, row in zip(keys, rows):
            self.values[key] = tuple(map(int, row))
        return len(self.calls)

    load_data = dump_data

    def wait(self, task):
        self.waits.append(task)
        if self.fail_wait:
            raise RuntimeError("wait")

    def check(self, task):
        if self.fail_check:
            raise RuntimeError("check")
        return self.ready

    def lookup(self, keys):
        return [key in self.values for key in keys]


def router():
    geometry = layout()
    geometry.segments = {
        "mla": [(10000, 4096)],
        "indexer": [(12000, 4096)],
        "kda0": [(20000, 8192), (21024, 8192)],
        "kda1": [(30000, 8192), (31024, 8192)],
        "kda2": [(40000, 8192), (41024, 8192)],
    }
    stores = {"attention": Store(), "state": Store()}
    return module.CompactStoreRouter(geometry, stores)


def query_view():
    tree = ast.parse((DIRECTORY / "hla_asu_connector.py").read_text())
    node = next(
        n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "_QueryView"
    )
    namespace = {}
    exec(
        compile(ast.Module(body=[node], type_ignores=[]), "query_view", "exec"),
        namespace,
    )
    return namespace["_QueryView"]


@pytest.mark.parametrize("operation", ["dump_data", "load_data"])
def test_routes_mixed_batch_and_expands_one_key_per_kda_layer(operation):
    r = router()
    r.bind([b"a", b"s", b"t"], [2, 3, 4], [0, 1, 2], np.zeros((3, 7)))
    task = getattr(r, operation)(
        [b"a", b"s", b"t"],
        [0, 0, 0],
        np.zeros((3, 7)),
        prerequisite_handle=123,
        distribute_backend_load=True,
    )
    attention = r.stores["attention"].calls[0]
    state = r.stores["state"].calls[0]
    assert attention[2].tolist() == [[18192, 20192]]
    assert state[2].tolist() == [[44576, 45600], [54576, 55600], [72768, 73792]]
    assert len(state[0]) == 3 and len(set(state[0])) == 3
    assert r.layout.sizes == {"attention": (1024, 512), "state": (512, 512)}
    assert state[3]["prerequisite_handle"] == 123
    if operation == "load_data":
        assert attention[3]["distribute_backend_load"]
        assert not state[3]["distribute_backend_load"]
    r.wait(task)
    assert all(store.waits == [1] for store in r.stores.values())


def test_checkpoint_requires_every_layer_and_rekeys_after_restart():
    geometry, store = layout(), Store()
    view = query_view()(geometry, store, [1, 2])
    for key, gid in [(b"s", 1), (b"t", 2)]:
        for wire_key in geometry.keys(key, gid):
            store.values[wire_key] = True
    assert view.lookup([b"s", b"t"]) == [True, True]
    del store.values[geometry.keys(b"s", 1)[1]]
    assert view.lookup([b"s", b"t"]) == [False, True]
    assert view.stats == dict(calls=2, group_keys=4, wire_keys=6, wire_hits=5)
    assert view.last_missing == [(1, "kda1", geometry.keys(b"s", 1)[1].hex())]
    assert layout().keys(b"s", 1) == geometry.keys(b"s", 1)
    assert geometry.keys(b"rank1-s", 1) != geometry.keys(b"s", 1)
    assert geometry.keys(b"s", 1)[0] != b"s"


def test_attention_prefix_stops_at_first_missing_key():
    geometry, store = layout(), Store()
    view = query_view()(geometry, store, [0])
    store.values[geometry.keys(b"a", 0)[0]] = True
    store.values[geometry.keys(b"c", 0)[0]] = True
    assert view.lookup_on_prefix([b"a", b"b", b"c"]) == 0
    assert view.lookup_on_prefix([]) == -1


@pytest.mark.parametrize("failure", ["fail_submit", "fail_wait", "fail_check"])
def test_partial_failure_drains_both_stores_before_parent_reclaims_buffers(failure):
    r = router()
    r.bind([b"a", b"s"], [1, 1], [0, 1], [[], []])
    r.stores["state"].__dict__[failure] = True
    if failure == "fail_submit":
        with pytest.raises(RuntimeError, match="submit"):
            r.load_data([b"a", b"s"], [0, 0], [[], []])
        assert r.stores["attention"].waits == [1]
        return
    task = r.load_data([b"a", b"s"], [0, 0], [[], []])
    if failure == "fail_check":
        assert r.check(task)  # parent must still consume wait() and its error
    with pytest.raises(RuntimeError):
        r.wait(task)
    assert all(s.waits == [1] for s in r.stores.values())
    with pytest.raises(RuntimeError):
        r.wait(task)
    assert all(s.waits == [1] for s in r.stores.values())


def test_pending_child_keeps_aggregate_pending():
    r = router()
    r.bind([b"a", b"s"], [0, 0], [0, 1], [[], []])
    task = r.load_data([b"a", b"s"], [0, 0], [[], []])
    r.stores["state"].ready = False
    assert not r.check(task)
    assert not any(s.waits for s in r.stores.values())
    r.stores["state"].ready = True
    assert r.check(task)
    r.wait(task)


def test_io_trace_distinguishes_submission_from_completion(caplog):
    caplog.set_level(logging.INFO, logger=module.__name__)
    r = router()
    r.context = "tp_rank=7 device=7"
    r.bind([b"a", b"s"], [0, 0], [0, 1], [[], []])
    task = r.load_data([b"a", b"s"], [0, 0], [[], []])
    assert (
        "io.submit.done tp_rank=7 device=7 task=1 op=load_data kind=state"
        in caplog.text
    )
    assert "io.complete" not in caplog.text
    r.wait(task)
    assert "status=ok children=2" in caplog.text
    assert caplog.text.count("io.child.complete") == 2
    r.wait(task)
    assert caplog.text.count("io.complete") == 1


@pytest.mark.parametrize("failure", ["fail_submit", "fail_wait", "fail_check"])
def test_io_error_trace_identifies_failed_store_and_drained_task(caplog, failure):
    caplog.set_level(logging.INFO, logger=module.__name__)
    r = router()
    r.bind([b"a", b"s"], [0, 0], [0, 1], [[], []])
    r.stores["state"].__dict__[failure] = True
    with pytest.raises(RuntimeError):
        task = r.load_data([b"a", b"s"], [0, 0], [[], []])
        if failure == "fail_check":
            r.check(task)
        r.wait(task)
    phase = {"fail_submit": "submit", "fail_wait": "wait", "fail_check": "check"}[
        failure
    ]
    assert f"io.{phase}.failed" in caplog.text
    assert "kind=state" in caplog.text
    assert "status=error" in caplog.text
    assert r.stores["attention"].waits == [1]


def test_same_checkpoint_can_load_into_two_running_slots():
    r = router()
    r.bind([b"s", b"s"], [1, 2], [1, 1], [[111], [222]])
    task = r.load_data([b"s", b"s"], [0, 0], [[111], [222]])
    keys, _, rows, _ = r.stores["state"].calls[0]
    assert keys[:2] == keys[2:]
    assert rows[0, 0] != rows[2, 0]
    r.wait(task)


def test_skipped_request_does_not_redirect_next_checkpoint_load():
    r = router()
    r.bind([b"s", b"s"], [1, 2], [1, 1], [[111], [222]])
    # The first request never submits its state load after an attention failure.
    r.wait(r.load_data([b"s"], [0], [[222]]))
    assert r.stores["state"].calls[0][2].tolist() == r.layout.addresses(1, 2)


def test_rejects_unrouted_io():
    r = router()
    with pytest.raises(KeyError):
        r.load_data([b"unknown"], [0], [[]])


class Tensor:
    shape = (10, 16, 16)

    def element_size(self):
        return 2

    def stride(self, i):
        return (1024, 16, 1)[i]

    def dim(self):
        return 3

    def data_ptr(self):
        return 50000


def test_state_memory_binding_uses_live_stride_without_page_padding():
    geometry = layout()
    physical = NS(
        layer_anchors={
            "mla": [NS(ptr=10000, block_stride=4096, copy_size=1024)],
            "indexer": [NS(ptr=12000, block_stride=4096, copy_size=512)],
        },
        _iter_kv_tensors=lambda tensors: iter(tensors),
    )
    caches = {name: [Tensor(), Tensor()] for name in ("kda0", "kda1", "kda2")}
    geometry.bind_memory(caches, physical)
    assert geometry.addresses(1, 2) == [[54096, 54096], [54096, 54096]]
    assert geometry.sizes["state"] == (512, 512)


def test_source_files_compile_and_flag_keeps_default_branch():
    for name in ("hla_asu_connector.py", "hla_asu_layout.py"):
        compile((DIRECTORY / name).read_text(), name, "exec")
    tree = ast.parse((DIRECTORY / "ucm_connector.py").read_text())
    assert any(
        isinstance(n, ast.Constant) and n.value == "hla_asu_compact"
        for n in ast.walk(tree)
    )


@pytest.fixture
def connector_class():
    class Parent:
        def __init__(self, config, role, caches):
            assert self._defer_scheduler_store
            self.pp_size = config.parallel_config.pipeline_parallel_size
            self.pp_rank = getattr(config, "test_pp_rank", 0)
            self._is_pp = self.pp_size > 1
            self.store = None
            self._role = role
            self.device_id = 3
            self.tp_rank = 0
            self.unique_id = "engine"
            self.blocks_per_chunk = 1
            self.launch_config = config.launch
            self.connector_configs = config.launch["ucm_connectors"]
            self._kv_cache_config = caches
            self.request_hasher = None
            self._seed = b"seed"
            self._stage_id_cache = {}
            self._bind_request_block_hasher = lambda: None

        def get_handshake_metadata(self):
            return {"groups": {gid: "" for gid in self.compact_layout.groups}}

        def _prepare_load_plan(self, metadata):
            pass

        def _ensure_dump_plan(self):
            self._dump_plan = self.plan
            return self.plan

        def shutdown(self):
            pass

    class Mamba(NS):
        pass

    class Uniform(NS):
        pass

    configs = []

    def create(name, config, module_path):
        configs.append(config)
        return Store()

    namespace = dict(
        copy=copy,
        math=math,
        Path=Path,
        KVConnectorRole=NS(SCHEDULER="scheduler", WORKER="worker"),
        MambaSpec=Mamba,
        UniformTypeKVCacheSpecs=Uniform,
        CompactGroup=module.CompactGroup,
        CompactLayout=module.CompactLayout,
        CompactLayerLayout=module.CompactLayerLayout,
        CompactStoreRouter=module.CompactStoreRouter,
        UCMHybridLinearAttentionConnector=Parent,
        participates_in_prefix_caching=lambda spec: getattr(
            spec, "prefix_cacheable", True
        ),
        UcmConnectorFactoryV1=NS(create_connector=create),
        logger=logging.getLogger("hla_asu_connector_test"),
    )
    tree = ast.parse((DIRECTORY / "hla_asu_connector.py").read_text())
    nodes = [n for n in tree.body if isinstance(n, ast.ClassDef)]
    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), "connector", "exec"), namespace
    )
    cls = namespace["UCMAsuHybridLinearAttentionConnector"]
    cls.test_configs, cls.Mamba, cls.Uniform = configs, Mamba, Uniform
    return cls


def configs(cls):
    dtype = NS(itemsize=2)
    states = cls.Mamba(
        shapes=((16, 16), (16, 16)), dtypes=(dtype, dtype), mamba_cache_mode="align"
    )
    caches = NS(
        kv_cache_groups=[
            NS(
                layer_names=["mla", "indexer"],
                kv_cache_spec=cls.Uniform(
                    kv_cache_specs={
                        "mla": NS(page_size_bytes=1024),
                        "indexer": NS(page_size_bytes=512),
                    }
                ),
            ),
            NS(layer_names=["kda0", "kda1"], kv_cache_spec=states),
            NS(layer_names=["kda2"], kv_cache_spec=states),
            NS(layer_names=["tail"], kv_cache_spec=NS(prefix_cacheable=False)),
        ]
    )
    config = NS(
        parallel_config=NS(pipeline_parallel_size=1),
        model_config=NS(hf_text_config=NS(model_type="glm5_next_text")),
        launch={
            "use_layerwise": False,
            "ucm_connectors": [
                {
                    "ucm_connector_name": "UcmPipelineStore",
                    "ucm_connector_config": {
                        "store_pipeline": "ASU",
                        "kv_ns_ids": [101, 102],
                        "asu_ids": [1001],
                        "tensor_size": 999,
                        "gpu_kv_buffer_addrs": [123],
                        "gpu_kv_buffer_sizes": [321],
                    },
                }
            ],
        },
    )
    return config, caches


def make_scheduler(cls, config, caches):
    worker = cls(config, "worker", caches)
    scheduler = cls(config, "scheduler", caches)
    assert scheduler.store is None
    scheduler.set_xfer_handshake_metadata_pp_aware(
        {(0, 0): worker.get_handshake_metadata()}
    )
    return scheduler


def test_scheduler_creates_two_single_namespace_stores_with_exact_geometry(
    connector_class,
):
    cls = connector_class
    config, caches = configs(cls)
    connector = make_scheduler(cls, config, caches)
    attention, state = cls.test_configs
    assert attention["kv_ns_ids"] == [101]
    assert state["kv_ns_ids"] == [102]
    assert attention["block_size"] == attention["shard_size"] == 1536
    assert state["block_size"] == state["shard_size"] == 1024
    assert attention["unique_id"] != state["unique_id"]
    assert all(
        c["device_id"] == -1 and "gpu_kv_buffer_addrs" not in c
        for c in cls.test_configs
    )
    assert all("tensor_size" not in c for c in cls.test_configs)
    assert config.launch["ucm_connectors"][0]["ucm_connector_config"]["kv_ns_ids"] == [
        101,
        102,
    ]
    assert cls._consistency_manager_enabled({}, True)
    connector.shutdown()
    assert connector.store is None and not connector._compact_stores


def test_worker_registration_configuration_and_key_format_match_scheduler(
    connector_class,
):
    cls = connector_class
    config, caches = configs(cls)
    scheduler = make_scheduler(cls, config, caches)
    worker = cls(config, "worker", caches)
    assert (
        len(cls.test_configs) == 2
    )  # worker defers Store creation until KV registration
    storage = NS(data_ptr=lambda: 8192, nbytes=lambda: 65536)
    worker.kv_caches = {
        "a": [NS(untyped_storage=lambda: storage)],
        "alias": [NS(untyped_storage=lambda: storage)],
    }
    physical = NS(_iter_kv_tensors=iter)
    worker.store = worker._create_store(physical)
    for c in cls.test_configs[2:]:
        assert c["device_id"] == 3
        assert c["gpu_kv_buffer_addrs"] == [8192]
        assert c["gpu_kv_buffer_sizes"] == [65536]
    assert scheduler.compact_layout.format_id == worker.compact_layout.format_id
    for gid in worker.compact_layout.groups:
        assert scheduler.compact_layout.keys(b"key", gid) == worker.compact_layout.keys(
            b"key", gid
        )


def test_handshake_uses_worker_format_when_scheduler_attention_specs_differ(
    connector_class,
):
    cls = connector_class
    config, caches = configs(cls)
    worker = cls(config, "worker", caches)
    scheduler_caches = copy.deepcopy(caches)
    scheduler_caches.kv_cache_groups[0].kv_cache_spec.kv_cache_specs[
        "mla"
    ].page_size_bytes = 8192
    scheduler = cls(config, "scheduler", scheduler_caches)
    assert scheduler.store is None and not cls.test_configs
    metadata = {(0, rank): worker.get_handshake_metadata() for rank in range(8)}
    scheduler.set_xfer_handshake_metadata_pp_aware(metadata)
    assert scheduler.compact_layout.sizes == worker.compact_layout.sizes
    assert cls.test_configs[0]["block_size"] == 1536
    for gid in worker.compact_layout.groups:
        key = b"checkpoint"
        wire_keys = worker.compact_layout.keys(key, gid)
        store = scheduler._compact_stores[worker.compact_layout.groups[gid].kind]
        store.values.update(dict.fromkeys(wire_keys, True))
        assert query_view()(scheduler.compact_layout, store, [gid]).lookup([key]) == [
            True
        ]
    scheduler.set_xfer_handshake_metadata_pp_aware(metadata)
    assert len(cls.test_configs) == 2


def test_handshake_rejects_inconsistent_worker_formats(connector_class):
    cls = connector_class
    config, caches = configs(cls)
    worker = cls(config, "worker", caches)
    scheduler = cls(config, "scheduler", caches)
    first = worker.get_handshake_metadata()
    second = copy.deepcopy(first)
    second["hla_asu_compact"]["format"] = "00" * 32
    with pytest.raises(ValueError, match="identical worker wire formats"):
        scheduler.set_xfer_handshake_metadata_pp_aware({(0, 0): first, (0, 1): second})
    assert not cls.test_configs


def test_outer_connector_forwards_compact_handshake_without_pp():
    tree = ast.parse((DIRECTORY / "ucm_connector.py").read_text())
    outer = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "UCMConnector"
    )
    methods = [
        node
        for node in outer.body
        if isinstance(node, ast.FunctionDef)
        and node.name
        in ("get_handshake_metadata", "set_xfer_handshake_metadata_pp_aware")
    ]
    for method in methods:
        method.decorator_list = []
    namespace = {"Optional": __import__("typing").Optional}
    exec(
        compile(ast.Module(body=methods, type_ignores=[]), "outer_connector", "exec"),
        namespace,
    )
    received = []
    outer_self = NS(
        connector=NS(
            _is_pp=False,
            _requires_worker_handshake=True,
            get_handshake_metadata=lambda: {"wire": "worker"},
            set_xfer_handshake_metadata_pp_aware=received.append,
        )
    )
    assert namespace["get_handshake_metadata"](outer_self) == {"wire": "worker"}
    namespace["set_xfer_handshake_metadata_pp_aware"](outer_self, {(0, 0): "geometry"})
    assert received == [{(0, 0): "geometry"}]


@pytest.mark.parametrize(
    "bad",
    ["layerwise", "same_ns", "pcp", "dcp", "pipeline", "model", "state_shape"],
)
def test_unsupported_configurations_fail_explicitly(connector_class, bad):
    cls = connector_class
    config, caches = configs(cls)
    base = config.launch["ucm_connectors"][0]["ucm_connector_config"]
    if bad == "layerwise":
        config.launch["use_layerwise"] = True
    elif bad == "same_ns":
        base["kv_ns_ids"] = [101, 101]
    elif bad in ("pp", "pcp", "dcp"):
        setattr(
            config.parallel_config,
            {
                "pp": "pipeline_parallel_size",
                "pcp": "prefill_context_parallel_size",
                "dcp": "decode_context_parallel_size",
            }[bad],
            2,
        )
    elif bad == "pipeline":
        base["store_pipeline"] = "Cache|ASU"
    elif bad == "model":
        config.model_config.hf_text_config.model_type = "other"
    else:
        caches.kv_cache_groups[2].kv_cache_spec = cls.Mamba(
            shapes=((32, 16),), dtypes=(NS(itemsize=2),), mamba_cache_mode="align"
        )
    with pytest.raises(ValueError):
        cls(config, "worker", caches)


def test_parent_load_and_dump_plans_bind_explicit_routes(connector_class):
    cls = connector_class
    config, caches = configs(cls)
    connector = cls(config, "worker", caches)
    connector.store = router()
    connector.kv_cache_layout = NS(
        extract_block_addrs=lambda blocks, groups: [[block] for block in blocks]
    )
    connector.request_data = [("req", [], [b"a", b"s"], [1, 2], [0, 1])]
    connector._prepare_load_plan(None)
    assert connector.store.routes[b"s", (2,)] == (1, 2)
    connector._dump_plan = None
    connector.plan = ([b"t"], [3], [2], {"req"}, {"req": {b"t"}})
    connector._ensure_dump_plan()
    assert connector.store.routes[b"t", (3,)] == (2, 3)
    connector._ensure_dump_plan()
    assert len(connector.store.routes) == 1


def test_compact_byte_roundtrip_restores_all_layers_into_different_physical_blocks():
    r = router()
    memory = {}

    class ByteStore(Store):
        def __init__(self, sizes):
            super().__init__()
            self.sizes = sizes

        def dump_data(self, keys, indices, rows, **options):
            task = super().dump_data(keys, indices, rows, **options)
            for key, row in zip(keys, rows):
                self.values[key] = b"".join(bytes(memory[int(addr)]) for addr in row)
                assert len(self.values[key]) == sum(self.sizes)
            return task

        def load_data(self, keys, indices, rows, **options):
            self.calls.append((list(keys), list(indices), rows.copy(), options))
            for key, row in zip(keys, rows):
                value = self.values[key]
                offset = 0
                for addr, size in zip(row, self.sizes):
                    memory[int(addr)][:] = value[offset : offset + size]
                    offset += size
            return len(self.calls)

    r.stores = {kind: ByteStore(sizes) for kind, sizes in r.layout.sizes.items()}
    source = {}
    for gid, group in r.layout.groups.items():
        for row, sizes in zip(
            r.layout.addresses(gid, 0),
            [r.layout.sizes[group.kind]] * len(r.layout.keys(b"key", gid)),
        ):
            for addr, size in zip(row, sizes):
                source[addr] = bytes([len(source) + 1]) * size
                memory[addr] = bytearray(source[addr])
        for row in r.layout.addresses(gid, 1):
            for addr, size in zip(row, r.layout.sizes[group.kind]):
                memory[addr] = bytearray(size)
    keys, gids = [b"a", b"s", b"t"], [0, 1, 2]
    r.bind(keys, [0, 0, 0], gids, [[], [], []])
    r.wait(r.dump_data(keys, [0, 0, 0], [[], [], []]))
    assert {len(value) for value in r.stores["state"].values.values()} == {1024}
    assert {len(value) for value in r.stores["attention"].values.values()} == {1536}
    r.bind(keys, [1, 1, 1], gids, [[], [], []])
    r.wait(r.load_data(keys, [0, 0, 0], [[], [], []]))
    for gid in gids:
        for before, after in zip(
            r.layout.addresses(gid, 0), r.layout.addresses(gid, 1)
        ):
            for source_addr, destination_addr in zip(before, after):
                assert bytes(memory[destination_addr]) == source[source_addr]


def test_scheduler_lookup_uses_both_stores_and_checks_every_layer(connector_class):
    cls = connector_class
    config, caches = configs(cls)
    connector = make_scheduler(cls, config, caches)
    g = connector.compact_layout
    for key, gid in [(b"a", 0), (b"s", 1), (b"t", 2)]:
        kind = g.groups[gid].kind
        for wire_key in g.keys(key, gid):
            connector._compact_stores[kind].values[wire_key] = True
    seen = []

    def lookup_all(store, keys):
        seen.extend(keys)
        return store.lookup(keys)

    connector._rank_consistency = NS(
        lookup_on_prefix=lambda store, keys: store.lookup_on_prefix(keys),
        lookup_all=lookup_all,
    )

    def query(computed, hashes, prefix, states):
        return prefix([b"a"]), states([b"s", b"t"])

    connector.group_manager = NS(
        full_attn_groups=[NS(group_id=0)],
        state_groups=[NS(group_id=1), NS(group_id=2)],
        lookup_external_hit_tokens=query,
    )
    assert connector._lookup_all_stages(0, [], "req") == (0, [True, True])
    del connector._compact_stores["state"].values[g.keys(b"s", 1)[1]]
    assert connector._lookup_all_stages(0, [], "req") == (0, [False, True])
    assert seen == [b"s", b"t", b"s", b"t"]  # rank consistency keeps group identities
