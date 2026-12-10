# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
"""Opt-in personal-branch GLM/ASU compact format. StoreV1 is unchanged."""

import copy
import math
from pathlib import Path

from vllm.distributed.kv_transfer.kv_connector.v1.base import KVConnectorRole
from vllm.v1.kv_cache_interface import MambaSpec, UniformTypeKVCacheSpecs

from ucm.integration.vllm.hla_asu_layout import (
    CompactGroup,
    CompactLayerLayout,
    CompactLayout,
    CompactStoreRouter,
)
from ucm.integration.vllm.hla_connector import (
    UCMHybridLinearAttentionConnector,
    participates_in_prefix_caching,
)
from ucm.logger import init_logger
from ucm.store.factory_v1 import UcmConnectorFactoryV1

logger = init_logger(__name__)


class _QueryView:
    """Keep canonical group keys in rank consistency while querying wire keys."""

    def __init__(self, layout, store, gids):
        self.layout, self.store, self.gids = layout, store, gids

    def lookup(self, keys):
        gids = self.gids * len(keys) if len(self.gids) == 1 else self.gids
        if len(gids) != len(keys):
            raise ValueError("Compact ASU state lookup group count mismatch.")
        expanded = [self.layout.keys(key, gid) for key, gid in zip(keys, gids)]
        flags = self.store.lookup([key for group in expanded for key in group])
        if len(flags) != sum(map(len, expanded)):
            raise RuntimeError("Compact ASU returned an incomplete lookup result.")
        result, offset = [], 0
        for group in expanded:
            result.append(all(flags[offset : offset + len(group)]))
            offset += len(group)
        return result

    def lookup_on_prefix(self, keys):
        flags = self.lookup(keys)
        return next((i - 1 for i, hit in enumerate(flags) if not hit), len(flags) - 1)


class UCMAsuHybridLinearAttentionConnector(UCMHybridLinearAttentionConnector):
    _requires_worker_handshake = True
    _asu_layerwise = False

    @staticmethod
    def _consistency_manager_enabled(launch_config, is_mla):
        # A checkpoint is reusable only after all rank-local layer writes succeed.
        return True

    def __init__(self, vllm_config, role, kv_cache_config):
        parallel = vllm_config.parallel_config
        if (
            parallel.pipeline_parallel_size != 1
            or getattr(parallel, "prefill_context_parallel_size", 1) != 1
            or getattr(parallel, "decode_context_parallel_size", 1) != 1
        ):
            raise ValueError("hla_asu_compact does not support PP, PCP or DCP.")
        self._defer_scheduler_store = True
        self._compact_stores = {}
        super().__init__(vllm_config, role, kv_cache_config)
        self._trace_context = (
            f"role={role} tp_rank={self.tp_rank} device={self.device_id}"
        )
        model_type = getattr(vllm_config.model_config.hf_text_config, "model_type", "")
        if model_type not in ("glm5_next", "glm5_next_text"):
            raise ValueError("hla_asu_compact supports only GLM-5.3-Flash.")
        if (
            self.launch_config.get("use_layerwise", True)
            and self.launch_config.get("hybrid_linear_attention_layerwise", True)
            and not self._asu_layerwise
        ):
            raise ValueError("hla_asu_compact requires use_layerwise: false.")
        if len(self.connector_configs) != 1:
            raise ValueError("hla_asu_compact requires exactly one connector config.")
        base = self.connector_configs[0]
        config = base["ucm_connector_config"]
        if (
            base["ucm_connector_name"] != "UcmPipelineStore"
            or config.get("store_pipeline") != "ASU"
        ):
            raise ValueError("hla_asu_compact requires the direct ASU pipeline.")
        if config.get("asu_config_path"):
            raise ValueError(
                "Configure compact ASU via inline settings, not asu_config_path."
            )
        nsids = config.get("kv_ns_ids", [])
        if len(nsids) != 2 or nsids[0] == nsids[1]:
            raise ValueError(
                "kv_ns_ids must be [attention_nsid, state_nsid], distinct."
            )
        # Ascend can rewrite attention specs on workers (e.g. FP8 pages).
        # The scheduler's pre-rewrite spec is not the persistent wire format.
        if role == KVConnectorRole.SCHEDULER:
            return
        if self._asu_layerwise:
            return  # Layer units are derived from the worker's physical layer map.
        self.compact_layout = self._make_compact_layout(kv_cache_config)

    def get_handshake_metadata(self):
        layout = self.compact_layout
        return {
            "hla_asu_compact": {
                "format": layout.format_id.hex(),
                "units": layout.units if self._asu_layerwise else None,
                "groups": {
                    gid: (group.kind, group.names, group.sizes)
                    for gid, group in layout.groups.items()
                },
            }
        }

    def set_xfer_handshake_metadata_pp_aware(self, metadata):
        payloads = [value["hla_asu_compact"] for value in metadata.values()]
        if not payloads or any(payload != payloads[0] for payload in payloads):
            raise ValueError("Compact ASU requires identical worker wire formats.")
        payload = payloads[0]
        if self.store is not None:
            if self.compact_layout.format_id.hex() != payload["format"]:
                raise ValueError("Compact ASU worker wire format changed after setup.")
            return
        groups = {
            gid: CompactGroup(kind, names, sizes)
            for gid, (kind, names, sizes) in payload["groups"].items()
        }
        self.compact_layout = (
            CompactLayerLayout(groups, payload["units"])
            if self._asu_layerwise
            else CompactLayout(groups)
        )
        self.compact_layout.format_id = bytes.fromhex(payload["format"])
        self.store = self._create_store(None)

    @staticmethod
    def _make_compact_layout(cache_config):
        groups, signatures, state_formats = {}, [], set()
        for gid, group in enumerate(cache_config.kv_cache_groups):
            spec = group.kv_cache_spec
            if not participates_in_prefix_caching(spec):
                continue
            if getattr(group, "is_eagle_group", False):
                raise ValueError(
                    "Independent draft cache groups are not supported by compact ASU."
                )
            by_name = (
                spec.kv_cache_specs
                if isinstance(spec, UniformTypeKVCacheSpecs)
                else None
            )
            names = tuple(sorted(group.layer_names))
            sizes, kinds = [], set()
            for name in names:
                layer = by_name[name] if by_name is not None else spec
                if isinstance(layer, MambaSpec):
                    if layer.mamba_cache_mode != "align":
                        raise ValueError("Compact ASU requires align-mode KDA states.")
                    kinds.add("state")
                    sizes.append(
                        tuple(
                            math.prod(shape) * dtype.itemsize
                            for shape, dtype in zip(layer.shapes, layer.dtypes)
                        )
                    )
                    signatures.append(
                        (name, str(layer.shapes), tuple(map(str, layer.dtypes)))
                    )
                    state_formats.add(
                        (
                            tuple(tuple(shape) for shape in layer.shapes),
                            tuple(map(str, layer.dtypes)),
                        )
                    )
                else:
                    kinds.add("attention")
                    # Preserve each Attention page's format, including in-page scales.
                    sizes.append((int(layer.page_size_bytes),))
                    signatures.append(
                        (
                            name,
                            type(layer).__name__,
                            getattr(layer, "block_size", None),
                            str(getattr(layer, "dtype", None)),
                            getattr(layer, "head_size", None),
                            getattr(layer, "num_kv_heads", None),
                            getattr(layer, "scale_dim", None),
                            str(getattr(layer, "scale_dtype", None)),
                        )
                    )
            if len(kinds) != 1:
                raise ValueError(
                    "Compact ASU cannot mix attention and KDA in one group."
                )
            groups[gid] = CompactGroup(kinds.pop(), names, tuple(sizes))
        if len(state_formats) != 1:
            raise ValueError("Compact ASU requires identical KDA shapes and dtypes.")
        return CompactLayout(groups, signatures)

    def _create_store(self, kv_cache_layout, cpu_affinity_cores=None, **kwargs):
        layout = self.compact_layout
        stores = {}
        base = self.connector_configs[0]
        for index, kind in enumerate(("attention", "state")):
            config = copy.deepcopy(base["ucm_connector_config"])
            nsids = config["kv_ns_ids"]
            config["kv_ns_ids"] = [nsids[index]]
            config["unique_id"] = f"{self.unique_id}_hla_asu_{kind}_v1"
            mode = "layerwise-v1" if self._asu_layerwise else "hla-compact-v1"
            if self._asu_layerwise:
                config["unique_id"] += "_layerwise"
            config["asu_client_id"] = (
                f"{config.get('asu_client_id', 'ucm-asu-store')}_{kind}_v1"
            )
            if self._asu_layerwise:
                config["asu_client_id"] += "_layerwise"
            if config.get("asu_fake_backend_path"):
                config["asu_fake_backend_path"] = str(
                    Path(config["asu_fake_backend_path"]) / mode / kind
                )
            config["device_id"] = (
                self.device_id if self._role == KVConnectorRole.WORKER else -1
            )
            config.pop("tensor_size", None)
            config["tensor_layout"] = "hma"
            config["tensor_size_list"] = list(layout.sizes[kind])
            config["shard_size"] = config["block_size"] = sum(layout.sizes[kind])
            config["posix_gc_enable"] = False
            if cpu_affinity_cores:
                config["cpu_affinity_cores"] = list(cpu_affinity_cores)
            if self._role == KVConnectorRole.WORKER:
                regions = {}
                for cache in self.kv_caches.values():
                    for tensor in kv_cache_layout._iter_kv_tensors(cache):
                        storage = tensor.untyped_storage()
                        regions[int(storage.data_ptr())] = int(storage.nbytes())
                config["gpu_kv_buffer_addrs"] = list(regions)
                config["gpu_kv_buffer_sizes"] = list(regions.values())
            else:
                config.pop("gpu_kv_buffer_addrs", None)
                config.pop("gpu_kv_buffer_sizes", None)
            try:
                stores[kind] = UcmConnectorFactoryV1.create_connector(
                    base["ucm_connector_name"],
                    config,
                    base.get("ucm_connector_module_path"),
                )
            except Exception:
                logger.exception(
                    "[HLA_ASU] store.create.failed %s kind=%s nsid=%s",
                    self._trace_context,
                    kind,
                    config["kv_ns_ids"][0],
                )
                raise
        self._compact_stores = stores
        return CompactStoreRouter(layout, stores, self._trace_context)

    def register_kv_caches(self, kv_caches):
        super().register_kv_caches(kv_caches)
        self.compact_layout.bind_memory(self.kv_caches, self.kv_cache_layout)
        for gid, group in self.compact_layout.groups.items():
            self.kv_cache_layout.direct_group_bytes[gid] = (
                sum(self.compact_layout.sizes["attention"])
                if group.kind == "attention"
                else len(group.names) * sum(self.compact_layout.sizes["state"])
            )

    def _lookup_all_stages(self, num_computed_tokens, group_block_ids, request_id):
        manager = self.group_manager
        attn_gid = manager.full_attn_groups[0].group_id
        attn = _QueryView(
            self.compact_layout, self._compact_stores["attention"], [attn_gid]
        )
        state = _QueryView(
            self.compact_layout,
            self._compact_stores["state"],
            [group.group_id for group in manager.state_groups],
        )
        result = manager.lookup_external_hit_tokens(
            num_computed_tokens,
            group_block_ids,
            lambda keys: self._rank_consistency.lookup_on_prefix(attn, keys),
            lambda keys: self._rank_consistency.lookup_all(state, keys),
        )
        return result

    def _prepare_load_plan(self, metadata):
        super()._prepare_load_plan(metadata)
        self.store.routes.clear()
        for request_id, _, keys, blocks, groups in self.request_data:
            self.store.bind(
                keys,
                blocks,
                groups,
                self.kv_cache_layout.extract_block_addrs(blocks, groups),
            )

    def _ensure_dump_plan(self):
        new = self._dump_plan is None
        plan = super()._ensure_dump_plan()
        if new:
            self.store.routes.clear()
            self.store.bind(
                plan[0],
                plan[1],
                plan[2],
                self.kv_cache_layout.extract_block_addrs(plan[1], plan[2]),
            )
        return plan

    def _prefetch_direct_hit_key_hotness(self, *args):
        # Direct AsuStore::Prefetch is a no-op; do not route opaque group keys.
        pass

    def shutdown(self):
        # Parent drains asynchronous IO before its source buffers can be released.
        super().shutdown()
        self.store = None
        self._compact_stores.clear()
