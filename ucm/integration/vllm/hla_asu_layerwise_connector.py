# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
"""ASU layer entries with native HLA load pipelining and checkpoint hooks."""

import copy

from vllm.distributed.kv_transfer.kv_connector.v1.base import KVConnectorRole

from ucm.integration.vllm.hla_asu_connector import UCMAsuHybridLinearAttentionConnector
from ucm.integration.vllm.hla_asu_layout import (
    CompactLayerLayout,
    CompactLayerStoreView,
)
from ucm.integration.vllm.hla_connector import (
    UCMHybridLinearAttentionConnector,
    UCMHybridLinearAttentionLayerWiseConnector,
)
from ucm.integration.vllm.ucm_connector import PendingDumpTask, _has_layer_component
from ucm.logger import init_logger
from ucm.shared.metrics import ucmmetrics

logger = init_logger(__name__)


class UCMAsuHybridLinearAttentionLayerWiseConnector(
    UCMAsuHybridLinearAttentionConnector, UCMHybridLinearAttentionLayerWiseConnector
):
    _asu_layerwise = True

    def register_kv_caches(self, kv_caches):
        logger.info(
            "[HLA_ASU] memory.bind.begin %s mode=layerwise", self._trace_context
        )
        # Physical anchors are independent of transfer granularity. Building a
        # direct layout also supports packed descriptors without padded shards.
        original = self.launch_config
        self.launch_config = copy.deepcopy(original)
        self.launch_config["use_layerwise"] = False
        self.use_layerwise = False
        try:
            layout, worker_cores, store_cores = self._register_common(kv_caches)
        finally:
            self.launch_config = original
            self.use_layerwise = True
        geometry = (
            self._make_compact_layout(self._kv_cache_config, self.kv_caches)
            if self._is_pp
            else self._make_compact_layout(self._kv_cache_config)
        )
        units = {}
        for gid, group in geometry.groups.items():
            by_layer = {}
            for name in group.names:
                by_layer.setdefault(self.layer_name_to_id[name], []).append(name)
            units[gid] = tuple(tuple(by_layer[index]) for index in sorted(by_layer))
        self.compact_layout = CompactLayerLayout(
            geometry.groups, units, geometry.format_id.hex()
        )
        self.compact_layout.bind_memory(self.kv_caches, layout)
        self.layer_to_slot = {
            name: slot
            for group_units in units.values()
            for slot, unit in enumerate(group_units)
            for name in unit
        }
        for gid, group_units in units.items():
            size = sum(self.compact_layout.sizes[geometry.groups[gid].kind])
            layout.direct_group_bytes[gid] = size * len(group_units)
            for unit in group_units:
                for name in unit:
                    layout.layer_column_bytes[name] = size
            logger.info(
                "[HLA_ASU] layer.units %s gid=%d entries=%d value_size=%d units=%s",
                self._trace_context,
                gid,
                len(group_units),
                size,
                group_units,
            )
        self._log_compact_layout()
        self.block_data_size = max(
            sum(sizes) for sizes in self.compact_layout.sizes.values()
        )
        self._create_store_bound(
            layout,
            list(next(iter(self.compact_layout.sizes.values()))),
            self.block_data_size,
            self.block_data_size,
            worker_cores,
            store_cores,
        )
        self._build_checkpoint_windows()
        logger.info(
            "[HLA_ASU] memory.bind.done %s mode=layerwise layers=%d windows=%s format=%s",
            self._trace_context,
            len(self.compact_layout.segments),
            self.checkpoint_windows,
            self.compact_layout.format_id.hex(),
        )

    def _build_checkpoint_windows(self):
        # Save a full-attention entry only after MLA has produced its KV; its
        # indexer partner may emit an earlier hook and must not commit the pair.
        checkpoints = set()
        for gid, group in self.compact_layout.groups.items():
            if group.kind != "attention":
                continue
            for unit in self.compact_layout.units[gid]:
                leaders = [
                    name
                    for name in unit
                    if not _has_layer_component(
                        name, {"indexer", "index_cache", "k_cache"}
                    )
                ]
                if len(leaders) != 1:
                    raise ValueError(f"Ambiguous GLM MLA checkpoint hook: {unit}")
                checkpoints.add(leaders[0])
        self.checkpoint_windows = []
        self._checkpoint_to_window = {}
        start = 0
        for end, name in enumerate(self.layer_order):
            if name in checkpoints:
                self._checkpoint_to_window[name] = len(self.checkpoint_windows)
                self.checkpoint_windows.append(self.layer_order[start : end + 1])
                start = end + 1
        if start < len(self.layer_order):
            self.checkpoint_windows.append(self.layer_order[start:])

    def _prepare_load_plan(self, metadata):
        UCMHybridLinearAttentionConnector._prepare_load_plan(self, metadata)
        for request, _, keys, blocks, groups in self.request_data:
            logger.info(
                "[HLA_ASU] load.plan %s request=%s mode=layerwise keys=%d groups=%s",
                self._trace_context,
                request,
                len(keys),
                {gid: groups.count(gid) for gid in set(groups)},
            )

    def _ensure_dump_plan(self):
        new = self._dump_plan is None
        plan = UCMHybridLinearAttentionConnector._ensure_dump_plan(self)
        if new and plan[0]:
            logger.info(
                "[HLA_ASU] dump.plan %s mode=layerwise requests=%s keys=%d",
                self._trace_context,
                sorted(plan[3]),
                len(plan[0]),
            )
        return plan

    def wait_for_layer_load(self, layer_name):
        trace = (
            self.need_load
            and layer_name in self.layer_pos
            and layer_name not in self._waited_layers
        )
        if trace:
            logger.info(
                "[HLA_ASU] layer.wait.begin %s layer=%s gid=%d unit=%d",
                self._trace_context,
                layer_name,
                self.layer_to_group[layer_name],
                self.layer_to_slot[layer_name],
            )
        super().wait_for_layer_load(layer_name)
        if trace:
            logger.info(
                "[HLA_ASU] layer.wait.done %s layer=%s failed_requests=%s",
                self._trace_context,
                layer_name,
                sorted(self._failure_req_ids),
            )

    def save_kv_layer(self, layer_name, kv_layer, attn_metadata, **kwargs):
        if (
            self._connector_metadata
            and layer_name in self._checkpoint_to_window
            and layer_name not in self._dumped_layers
        ):
            logger.info(
                "[HLA_ASU] layer.checkpoint %s layer=%s window=%d",
                self._trace_context,
                layer_name,
                self._checkpoint_to_window[layer_name],
            )
        super().save_kv_layer(layer_name, kv_layer, attn_metadata, **kwargs)

    def _submit_layer_load(self, pos):
        if pos >= len(self.layer_order) or pos in self._submitted_positions:
            return
        name = self.layer_order[pos]
        gid, slot = self.layer_to_group[name], self.layer_to_slot[name]
        pair = gid, slot
        self._submitted_positions.add(pos)
        if pair in self._submitted_group_slots:
            return
        self._submitted_group_slots.add(pair)
        metadata = self._get_connector_metadata()
        for request, original, keys, blocks, groups in self.request_data:
            if request in self._failure_req_ids:
                continue
            selected = [i for i, group in enumerate(groups) if group == gid]
            if not selected:
                continue
            view = CompactLayerStoreView(
                self.store, gid, slot, [blocks[i] for i in selected]
            )
            try:
                task = self._rank_consistency.submit_load(
                    view,
                    {request: [original[i] for i in selected]},
                    [keys[i] for i in selected],
                    [0] * len(selected),
                    [[] for _ in selected],
                    distribute_backend_load=self.is_mla
                    and gid not in self._state_group_ids,
                )
                self.load_tasks[pair][request] = task
                self._load_bytes_by_pair[pair] += len(selected) * sum(
                    self.compact_layout.sizes[self.compact_layout.groups[gid].kind]
                )
                logger.info(
                    "[HLA_ASU] layer.load %s request=%s layer=%s gid=%d unit=%d entries=%d",
                    self._trace_context,
                    request,
                    name,
                    gid,
                    slot,
                    len(selected),
                )
            except Exception:
                logger.exception(
                    "[HLA_ASU] layer.load.failed request=%s layer=%s", request, name
                )
                self._mark_load_failed(metadata, request)

    def _submit_layer_dump(self, name):
        gid, slot = self.layer_to_group[name], self.layer_to_slot[name]
        pair = gid, slot
        self._dumped_layers.update(self.compact_layout.units[gid][slot])
        if pair in self._dumped_group_slots:
            return
        self._dumped_group_slots.add(pair)
        keys, blocks, groups, requests, contexts = self._ensure_dump_plan()
        selected = [i for i, group in enumerate(groups) if group == gid]
        if not selected:
            return
        view = CompactLayerStoreView(
            self.store, gid, slot, [blocks[i] for i in selected]
        )
        event = 0
        try:
            event = self._get_event_handle()
            task = self._rank_consistency.submit_dump(
                view,
                contexts,
                [keys[i] for i in selected],
                [0] * len(selected),
                [[] for _ in selected],
                event,
            )
            self._dump_tasks.append(
                PendingDumpTask(
                    task=task,
                    request_ids=set(requests),
                    event_handle=event,
                )
            )
            self._save_bytes_total += len(selected) * sum(
                self.compact_layout.sizes[self.compact_layout.groups[gid].kind]
            )
            self.is_save = True
            logger.info(
                "[HLA_ASU] layer.dump %s layer=%s gid=%d unit=%d entries=%d event=%s",
                self._trace_context,
                name,
                gid,
                slot,
                len(selected),
                event,
            )
        except Exception:
            logger.exception(
                "[HLA_ASU] layer.dump.failed %s layer=%s", self._trace_context, name
            )
            if self.enable_event_sync and event:
                self.device.destroy_event_handle(event)

    def wait_for_save(self):
        try:
            if self.need_load:
                self._drain_unwaited_loads()
            if self._connector_metadata:
                self._ensure_dump_plan()
                for name in self.layer_order:
                    if name not in self._dumped_layers:
                        self._submit_layer_dump(name)
        finally:
            # No Posix shard padding/commit: each ASU layer entry is complete.
            self._wait_dump_tasks()
            if self._dump_plan is not None:
                self._rank_consistency.finish_dump(self._dump_plan[3])
            self._record_load_bytes()
            if self._save_bytes_total:
                ucmmetrics.update_stats({"save_bytes_total": self._save_bytes_total})
            self._save_bytes_total = 0
            self._dump_plan = None
            self._dumped_layers.clear()
            self._dumped_group_slots.clear()
            self._submitted_group_slots.clear()
            self._waited_group_slots.clear()
            self.is_save = False
            if self.enable_event_sync:
                self.device.destroy_event_handles()

    def shutdown(self):
        if self._role == KVConnectorRole.WORKER:
            self._drain_unwaited_loads()
            self._wait_dump_tasks()
            if self.enable_event_sync:
                self.device.destroy_event_handles()
        super().shutdown()
