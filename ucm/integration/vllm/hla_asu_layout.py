# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
"""Private ASU format: attention pages per group, recurrent states per layer."""

import hashlib
import json
import logging
import math
from dataclasses import dataclass, field

import numpy as np

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CompactGroup:
    kind: str
    names: tuple[str, ...]
    # Each layer has one or more contiguous segments, in serialization order.
    sizes: tuple[tuple[int, ...], ...]


class CompactLayout:
    key_domain = b"UCM_ASU_COMPACT_V1"

    def __init__(self, groups, signature=(), *, allow_partial=False):
        self.groups = groups
        attention = [g for g in groups.values() if g.kind == "attention"]
        states = [g for g in groups.values() if g.kind == "state"]
        if len(attention) > 1 or (not allow_partial and (not attention or not states)):
            raise ValueError("Compact ASU requires one attention group and KDA groups.")
        self.sizes = {}
        if attention:
            self.sizes["attention"] = tuple(
                s for layer in attention[0].sizes for s in layer
            )
        if states:
            self.sizes["state"] = states[0].sizes[0]
        for sizes in self.sizes.values():
            if not sizes or any(s <= 0 or s % 512 for s in sizes):
                raise ValueError(
                    "Compact ASU segments must be positive multiples of 512 bytes."
                )
        payload = [
            signature,
            [(gid, g.kind, g.names, g.sizes) for gid, g in sorted(groups.items())],
        ]
        self.format_id = hashlib.sha256(json.dumps(payload).encode()).digest()
        self.segments = {}

    def keys(self, key, gid):
        return [
            hashlib.sha256(
                self.key_domain
                + self.format_id
                + key
                + str(gid).encode()
                + b":"
                + label.encode()
            ).digest()[:16]
            for label in self.labels(gid)
        ]

    def labels(self, gid):
        group = self.groups[gid]
        return group.names if group.kind == "state" else ("attention",)

    def bind_memory(self, kv_caches, physical_layout):
        """Keep physical strides; only the Store's destination offsets are compact."""
        for gid, group in self.groups.items():
            for name, sizes in zip(group.names, group.sizes):
                if group.kind == "attention":
                    anchors = physical_layout.layer_anchors[name]
                    base = min(s.ptr for s in anchors)
                    stride = anchors[0].block_stride
                    if max(s.ptr + s.copy_size for s in anchors) > base + sizes[0]:
                        raise ValueError(
                            f"Attention page exceeds compact format: {name}"
                        )
                    self.segments[name] = [(base, stride)]
                    continue
                tensors = list(physical_layout._iter_kv_tensors(kv_caches[name]))
                if len(tensors) != len(sizes):
                    raise ValueError(f"KDA state component count mismatch: {name}")
                segments = []
                for tensor, size in zip(tensors, sizes):
                    if math.prod(tensor.shape[1:]) * tensor.element_size() != size:
                        raise ValueError(f"KDA state shape mismatch: {name}")
                    expected = 1
                    for stride, dim in sorted(
                        (tensor.stride(i), tensor.shape[i])
                        for i in range(1, tensor.dim())
                        if tensor.shape[i] > 1
                    ):
                        if stride != expected:
                            raise ValueError(
                                f"KDA state is not a dense component: {name}"
                            )
                        expected *= dim
                    stride = tensor.stride(0) * tensor.element_size()
                    if stride < size:
                        raise ValueError(f"Overlapping KDA states: {name}")
                    segments.append((tensor.data_ptr(), stride))
                self.segments[name] = segments

    def addresses(self, gid, block):
        group = self.groups[gid]
        rows = [
            [base + block * stride for base, stride in self.segments[name]]
            for name in group.names
        ]
        if group.kind == "attention":
            return [sum(rows, [])]
        return rows


class CompactLayerLayout(CompactLayout):
    """One entry per model layer: MLA+indexer together, KDA separately."""

    key_domain = b"UCM_ASU_LAYERWISE_V1"

    def __init__(self, groups, units, signature=()):
        super().__init__(groups, signature, allow_partial=True)
        self.units = units
        for gid, group in groups.items():
            by_name = dict(zip(group.names, group.sizes))
            formats = {
                tuple(size for name in unit for size in by_name[name])
                for unit in units[gid]
            }
            if len(formats) != 1:
                raise ValueError(
                    f"Layerwise ASU requires equal entry formats in group {gid}."
                )
            sizes = formats.pop()
            if group.kind == "state" and sizes != self.sizes["state"]:
                raise ValueError(
                    "Each layerwise KDA entry must contain exactly one layer."
                )
            self.sizes[group.kind] = sizes
        self.format_id = hashlib.sha256(
            self.format_id + json.dumps(sorted(units.items())).encode()
        ).digest()

    def labels(self, gid):
        return tuple(json.dumps(unit) for unit in self.units[gid])

    def addresses(self, gid, block):
        return [
            [
                base + block * stride
                for name in unit
                for base, stride in self.segments[name]
            ]
            for unit in self.units[gid]
        ]


class CompactLayerStoreView:
    """Keep explicit layer/block routing inside a rank-consistency task."""

    supports_distributed_backend_load = True

    def __init__(self, router, gid, unit, blocks):
        self.router, self.gid, self.unit, self.blocks = router, gid, unit, blocks

    def _submit(
        self, operation, keys, indices, addresses, prerequisite_handle=0, **options
    ):
        layout = self.router.layout
        kind = layout.groups[self.gid].kind
        batch = (
            [layout.keys(key, self.gid)[self.unit] for key in keys],
            [layout.addresses(self.gid, block)[self.unit] for block in self.blocks],
            [(self.gid, block) for block in self.blocks],
        )
        return self.router._submit_batches(
            operation, {kind: batch}, prerequisite_handle, **options
        )

    def load_data(self, *args, **kwargs):
        return self._submit("load_data", *args, **kwargs)

    def dump_data(self, *args, **kwargs):
        return self._submit("dump_data", *args, **kwargs)

    def wait(self, task):
        return self.router.wait(task)

    def check(self, task):
        return self.router.check(task)


@dataclass
class CompactTask:
    children: list = field(default_factory=list)
    done: bool = False
    error: Exception | None = None
    trace_id: int = 0
    operation: str = ""
    kinds: list = field(default_factory=list)


class CompactStoreRouter:
    """Private Python facade, preserving HLA's original task/consistency lifecycle."""

    supports_distributed_backend_load = True

    def __init__(self, layout, stores, context=""):
        self.layout, self.stores = layout, stores
        self.routes = {}
        self.context = context
        self._sequence = 0

    def bind(self, keys, blocks, groups, addresses):
        # A checkpoint can target several physical slots in the same batch.
        # Match the parent's address row rather than relying on request order:
        # an earlier request may skip its state load after an attention error.
        for key, block, gid, row in zip(keys, blocks, groups, addresses):
            self.routes[key, tuple(row)] = (gid, block)

    def _submit(
        self,
        operation,
        keys,
        indices,
        addresses,
        prerequisite_handle=0,
        *,
        distribute_backend_load=False,
    ):
        batches = {}
        for key, row in zip(keys, addresses):
            gid, block = self.routes[key, tuple(row)]
            kind = self.layout.groups[gid].kind
            out_keys, rows, sources = batches.setdefault(kind, ([], [], []))
            out_keys.extend(self.layout.keys(key, gid))
            rows.extend(self.layout.addresses(gid, block))
            sources.append((gid, block))
        return self._submit_batches(
            operation,
            batches,
            prerequisite_handle,
            distribute_backend_load=distribute_backend_load,
        )

    def _submit_batches(
        self,
        operation,
        batches,
        prerequisite_handle=0,
        *,
        distribute_backend_load=False,
    ):
        self._sequence += 1
        task = CompactTask(trace_id=self._sequence, operation=operation)
        try:
            for kind, (out_keys, rows, sources) in batches.items():
                store = self.stores[kind]
                options = {}
                if operation == "load_data":
                    options["distribute_backend_load"] = (
                        distribute_backend_load and kind == "attention"
                    )
                logger.info(
                    "[HLA_ASU] io.submit.begin %s task=%d op=%s kind=%s "
                    "entries=%d bytes=%d segments=%d first_key=%s first_addrs=%s "
                    "event=%s distributed=%s first_group_blocks=%s",
                    self.context,
                    task.trace_id,
                    operation,
                    kind,
                    len(out_keys),
                    len(out_keys) * sum(self.layout.sizes[kind]),
                    len(self.layout.sizes[kind]),
                    out_keys[0].hex(),
                    [hex(int(addr)) for addr in rows[0]],
                    prerequisite_handle,
                    options.get("distribute_backend_load", False),
                    sources[:4],
                )
                child = getattr(store, operation)(
                    out_keys,
                    [0] * len(out_keys),
                    np.asarray(rows, dtype=np.uint64),
                    prerequisite_handle=prerequisite_handle,
                    **options,
                )
                task.children.append((store, child))
                task.kinds.append(kind)
                logger.info(
                    "[HLA_ASU] io.submit.done %s task=%d op=%s kind=%s",
                    self.context,
                    task.trace_id,
                    operation,
                    kind,
                )
        except Exception as error:
            logger.exception(
                "[HLA_ASU] io.submit.failed %s task=%d op=%s kind=%s",
                self.context,
                task.trace_id,
                operation,
                kind,
            )
            task.error = error
            # A partial submission must drain before the parent may free its buffers.
            self._drain(task)
            raise
        return task

    def load_data(self, *args, **kwargs):
        return self._submit("load_data", *args, **kwargs)

    def dump_data(self, *args, **kwargs):
        return self._submit("dump_data", *args, **kwargs)

    def _drain(self, task):
        if task.done:
            return
        for kind, (store, child) in zip(task.kinds, task.children):
            try:
                store.wait(child)
                logger.info(
                    "[HLA_ASU] io.child.complete %s task=%d op=%s kind=%s",
                    self.context,
                    task.trace_id,
                    task.operation,
                    kind,
                )
            except Exception as error:
                logger.exception(
                    "[HLA_ASU] io.wait.failed %s task=%d op=%s kind=%s",
                    self.context,
                    task.trace_id,
                    task.operation,
                    kind,
                )
                if task.error is None:
                    task.error = error
        task.done = True
        logger.info(
            "[HLA_ASU] io.complete %s task=%d op=%s status=%s children=%d",
            self.context,
            task.trace_id,
            task.operation,
            "error" if task.error is not None else "ok",
            len(task.children),
        )

    def wait(self, task):
        self._drain(task)
        if task.error is not None:
            raise task.error

    def check(self, task):
        if task.done:
            return True
        ready = True
        for kind, (store, child) in zip(task.kinds, task.children):
            try:
                ready = store.check(child) and ready
            except Exception as error:
                logger.exception(
                    "[HLA_ASU] io.check.failed %s task=%d op=%s kind=%s",
                    self.context,
                    task.trace_id,
                    task.operation,
                    kind,
                )
                task.error = task.error or error
        if task.error is not None:
            self._drain(task)
            # Report through wait(), so RankConsistencyManager consumes its context.
            return True
        return ready
