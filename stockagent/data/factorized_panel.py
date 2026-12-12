"""Bounded, factorized [date, instrument, feature] storage for the usual trainer.

This is a storage adapter, not a sparse-event executor or a different sampler.
Shared features live once at [T,G]; individual features are compressed, immutable
date blocks. Only requested slabs become dense tensors. Raw observations remain
separate nullable tables. Model inputs may carry explicit observation metadata
or use the versioned value-only policy; missing numerical inputs remain neutral
zeros, not fabricated raw observations.
"""
from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import hashlib
import io
import json
import os
from pathlib import Path
import threading
from typing import Any
import weakref

import numpy as np
import torch

CONTRACT = "tw_factorized_nullable_panel_lag1_v1"
VALUE_ONLY_CONTRACT = "tw_factorized_nullable_panel_values_lag1_v2"
SUPPORTED_CONTRACTS = {CONTRACT, VALUE_ONLY_CONTRACT}
_LIVE_PACKET_INIT_LOCK = threading.Lock()


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def write_array_block(path: Path, values: np.ndarray, *, omit_zero_columns: bool = False,
                      logical_columns: np.ndarray | None = None,
                      logical_shape: tuple[int, int, int] | None = None,
                      output_open=None) -> dict:
    """Lossless Float32 storage; never quantize training inputs to BF16."""
    import pyarrow as pa
    path.parent.mkdir(parents=True, exist_ok=True)
    values = np.ascontiguousarray(values, dtype=np.float32)
    serialized = io.BytesIO()
    extra = {}
    shape = tuple(values.shape)
    if logical_columns is not None:
        if not omit_zero_columns or logical_shape is None or values.ndim != 3:
            raise ValueError("compact coordinates require the lossless column codec and logical shape")
        logical_columns = np.asarray(logical_columns)
        if (logical_columns.ndim != 1 or logical_columns.dtype.kind not in "iu"
            or len(logical_columns) != values.shape[-1] or tuple(logical_shape[:2]) != values.shape[:2]
            or len(logical_shape) != 3 or logical_shape[-1] < 0
            or np.any(logical_columns < 0) or np.any(logical_columns >= logical_shape[-1])
            or np.any(np.diff(logical_columns.astype(np.int64)) <= 0)):
            raise ValueError("compact block logical coordinates/shape mismatch")
        shape = tuple(logical_shape)
    elif logical_shape is not None:
        raise ValueError("logical shape requires matching compact column coordinates")
    if omit_zero_columns:
        if values.ndim != 3:
            raise ValueError("column-elided blocks must be [date, symbol, feature]")
        # Preserve every bit, including negative zero. This is a storage
        # codec, not feature selection, a sparse neural model or execution.
        columns = np.flatnonzero(np.any(values.view(np.uint32) != 0, axis=(0, 1))).astype(np.uint32)
        stored = np.ascontiguousarray(values[..., columns])
        if logical_columns is not None:
            columns = logical_columns[columns].astype(np.uint32)
        np.savez(serialized, values=stored, columns=columns)
        extra = {"storage_format": "positive_zero_columns_npz_v1",
            "stored_shape": list(stored.shape), "stored_value_bytes": int(stored.nbytes),
            "stored_column_bytes": int(columns.nbytes)}
    else:
        np.save(serialized, values, allow_pickle=False)
    raw = serialized.getbuffer()
    codec = pa.Codec("zstd", compression_level=3)
    with (output_open(path) if output_open is not None else path.open("xb")) as stream:
        stream.write(codec.compress(raw))
    return {"path": path.name, "sha256": file_sha256(path),
            "bytes": path.stat().st_size, "shape": list(shape),
            "uncompressed_bytes": int(np.prod(shape, dtype=np.int64)) * 4, "serialized_bytes": len(raw), **extra}


@dataclass(frozen=True)
class _ColumnBlock:
    values: np.ndarray
    columns: np.ndarray

    @property
    def nbytes(self):
        return self.values.nbytes + self.columns.nbytes


@dataclass
class _BlockCache:
    root: Path
    blocks: list[dict]
    budget_bytes: int

    def __post_init__(self):
        self.cache: OrderedDict[Any, Any] = OrderedDict()
        self.bytes = 0
        self.hits = self.misses = self.bytes_read = 0
        self.prepared_hits = self.prepared_misses = self.prepared_admissions = 0
        # Same immutable packet owner as the host LRU. Only raw, lossless
        # inference payloads may survive a request, never model activations.
        self._live_device_packets = OrderedDict()
        self._live_device_bytes = 0
        # Training sources remain pickleable; a device lock exists only once
        # an admitted private inference owner actually uses this path.
        self._live_device_lock = None
        self._live_device_retired = False

    def retire_live_device_packets(self):
        if self._live_device_lock is None:
            self._live_device_retired = True
            return False
        with self._live_device_lock:
            retained = bool(self._live_device_packets)
            self._live_device_retired = True
            self._live_device_packets.clear()
            self._live_device_bytes = 0
            return retained

    def live_device_packet(self, host, device, *, non_blocking):
        """Own bounded immutable CUDA bytes; order producer/consumer streams.

        A weak host identity also fences source/window/coordinate changes and
        does not pin evicted host packets outside their existing byte budget.
        Each cache owns at most min(host budget, 1 GiB) across ALL devices.
        Capacity rejection is the ordinary transport, not a changed input.
        """
        index = device.index if device.index is not None else torch.cuda.current_device()
        device = torch.device("cuda", index)
        stream = torch.cuda.current_stream(device)
        key = (index, id(host))
        if self._live_device_lock is None:
            with _LIVE_PACKET_INIT_LOCK:
                if self._live_device_lock is None:
                    self._live_device_lock = threading.Lock()
        with self._live_device_lock:
            # An evicted host object can never validate a later reused id.
            for old_key, (reference, packet, _ready) in list(self._live_device_packets.items()):
                if reference() is None:
                    self._live_device_packets.pop(old_key)
                    self._live_device_bytes -= packet.numel() * packet.element_size()
            budget = min(self.budget_bytes, 1024**3)
            while self._live_device_packets and self._live_device_bytes > budget:
                _, (_, old, _ready) = self._live_device_packets.popitem(last=False)
                self._live_device_bytes -= old.numel() * old.element_size()
            entry = self._live_device_packets.get(key)
            if not self._live_device_retired and entry is not None and entry[0]() is host:
                self._live_device_packets.move_to_end(key)
                stream.wait_event(entry[2])
                entry[1].record_stream(stream)
                return entry[1], True
            size = host.packet.numel() * host.packet.element_size()
            free, _ = torch.cuda.mem_get_info(device)
            admit = (not self._live_device_retired and size <= budget
                     and free >= size + 1024**3)
            if admit:
                while self._live_device_packets and self._live_device_bytes + size > budget:
                    _, (_, old, _ready) = self._live_device_packets.popitem(last=False)
                    self._live_device_bytes -= old.numel() * old.element_size()
            packet = host.packet.to(device=device, non_blocking=non_blocking)
            if admit:
                ready = torch.cuda.Event()
                ready.record(stream)
                self._live_device_packets[key] = (weakref.ref(host), packet, ready)
                self._live_device_bytes += size
            return packet, False

    def _admit(self, key, value):
        if value.nbytes > self.budget_bytes:
            return False  # An uncacheable packet must not evict useful blocks.
        previous = self.cache.pop(key, None)
        if previous is not None:
            self.bytes -= previous.nbytes
        while self.cache and self.bytes + value.nbytes > self.budget_bytes:
            _, old = self.cache.popitem(last=False)
            self.bytes -= old.nbytes
        if value.nbytes <= self.budget_bytes:
            self.cache[key] = value
            self.bytes += value.nbytes
            return True
        return False

    def prepared(self, key):
        value = self.cache.get(key)
        if value is None:
            self.prepared_misses += 1
        else:
            self.prepared_hits += 1
            self.cache.move_to_end(key)
        return value

    def get(self, index: int) -> np.ndarray | _ColumnBlock:
        if index in self.cache:
            self.hits += 1
            self.cache.move_to_end(index)
            return self.cache[index]
        value, compressed_bytes = self._decode_verified(index)
        self.misses += 1
        self.bytes_read += compressed_bytes
        self._admit(index, value)
        return value

    def _decode_verified(self, index: int) -> tuple[np.ndarray | _ColumnBlock, int]:
        """Decode immutable bytes without touching the mutable packet cache."""
        import pyarrow as pa

        proof = self.blocks[index]
        path = (self.root / proof["path"]).resolve(strict=True)
        if not path.is_relative_to(self.root):
            raise ValueError("factorized block escaped its immutable root")
        compressed = path.read_bytes()
        if hashlib.sha256(compressed).hexdigest() != proof["sha256"]:
            raise ValueError(f"factorized block changed: {path.name}")
        raw = pa.decompress(compressed, proof["serialized_bytes"], codec="zstd",
                            memory_pool=pa.system_memory_pool())
        # NumPy can seek directly in the Arrow buffer. Keep the reader open
        # through the lazy NPZ member reads instead of copying the whole tile.
        with pa.BufferReader(raw) as reader:
            loaded = np.load(reader, allow_pickle=False)
            if isinstance(loaded, np.lib.npyio.NpzFile):
                with loaded:
                    if (proof.get("storage_format") != "positive_zero_columns_npz_v1"
                            or set(loaded.files) != {"values", "columns"}):
                        raise ValueError("column-elided block payload differs from its codec")
                    values, columns = loaded["values"], loaded["columns"]
            else:
                values, columns = loaded, None
        if proof.get("storage_format") == "positive_zero_columns_npz_v1":
            if columns is None:
                raise ValueError("column-elided block payload differs from its codec")
            if (list(values.shape) != proof["stored_shape"] or values.dtype != np.float32
                    or list(values.shape[:2]) != proof["shape"][:2]
                    or columns.dtype != np.uint32 or columns.ndim != 1
                    or len(columns) != values.shape[-1]
                    or (columns.size and (int(columns[-1]) >= proof["shape"][-1]
                                          or np.any(columns[1:] <= columns[:-1])))):
                raise ValueError("column-elided block shape/dtype/coordinates mismatch")
            columns.setflags(write=False)
            value = _ColumnBlock(values, columns)
        else:
            if not isinstance(values, np.ndarray) or list(values.shape) != proof["shape"] or values.dtype != np.float32:
                raise ValueError("factorized block shape/dtype mismatch")
            value = values
        if not np.isfinite(values).all():
            raise ValueError("training blocks must be finite; raw missing observations remain NULL")
        values.setflags(write=False)
        return value, len(compressed)


class FactorizedPanelFeatures:
    """NumPy-shaped view that refuses accidental whole-panel expansion."""
    _stockagent_factorized_features = True
    dtype = np.dtype("float32")
    ndim = 3

    def __init__(self, root: Path, manifest: dict, base: np.ndarray,
                 *, cache_bytes: int = 512 * 1024**2,
                 max_slab_bytes: int = 2 * 1024**3,
                 symbols: np.ndarray | None = None, cache: _BlockCache | None = None,
                 base_identity: dict | None = None, transfer_mode: str = "dense_cpu",
                 date_offset: int | None = None):
        if transfer_mode not in {"dense_cpu", "compact_cuda", "compact_cuda_packed", "compact_cuda_cached"}:
            raise ValueError("factorized transfer mode must be dense_cpu, compact_cuda, compact_cuda_packed or compact_cuda_cached")
        self.transfer_mode = transfer_mode
        self.transfer_stats = {"chunks": 0, "logical_dense_bytes": 0, "host_payload_bytes": 0,
            "payload_cache_hits": 0, "payload_cache_admissions": 0, "payload_cache_peak_bytes": 0}
        self.root, self.manifest, self.base = root.resolve(), manifest, base
        self.symbol_indices = (np.arange(base.shape[1], dtype=np.int64)
                               if symbols is None else np.asarray(symbols, dtype=np.int64))
        self.max_slab_bytes = int(max_slab_bytes)
        common = np.load(self.root / manifest["common"]["path"], mmap_mode="r", allow_pickle=False)
        if common.ndim != 2 or common.shape[1] != len(manifest["common_channels"]):
            raise ValueError("shared feature calendar/schema mismatch")
        if date_offset is None:
            if common.shape[0] != base.shape[0]:
                raise ValueError("shared feature calendar/schema mismatch")
            offset = 0
            self.common = common
        else:
            offset = int(date_offset)
            if offset != date_offset or offset < 0 or offset + base.shape[0] > common.shape[0]:
                raise ValueError("factorized source calendar slice is out of bounds")
            self.common = common[offset:offset + base.shape[0]]
        flat=[];self._symbol_blocks=[]
        for block in manifest["blocks"]:
            entries=[]
            for part in block.get("symbol_blocks",[{**block,"symbol_start":0}]):
                entries.append((len(flat),part["symbol_start"],part["symbol_start"]+part["shape"][1]))
                flat.append(part)
            self._symbol_blocks.append(entries)
        self._cache = cache or _BlockCache(self.root, flat, int(cache_bytes))
        self._starts = np.asarray([b["start"] for b in manifest["blocks"]], dtype=np.int64)
        self.shape = (int(base.shape[0]), int(len(self.symbol_indices)),
                      int(base.shape[2]) + len(manifest["individual_channels"]) + len(manifest["common_channels"]))
        if self.common.shape != (base.shape[0], len(manifest["common_channels"])):
            raise ValueError("shared feature calendar/schema mismatch")
        from stockagent.data.panel_cache import array_content_fingerprint
        self.base_identity = array_content_fingerprint(base) if base_identity is None else base_identity
        identity = {"contract":manifest.get("contract",CONTRACT),"manifest":manifest,"base":self.base_identity}
        if date_offset is not None:
            identity["physical_date_interval"] = [offset, offset + base.shape[0]]
        self.root_identity = _digest(identity)
        self._source_root_identity, self._row_offset = self.root_identity, offset
        self.content_fingerprint = {"present": True, "shape": list(self.shape), "dtype": "float32",
            "sha256": _digest({"root":self.root_identity,"symbols":self.symbol_indices.tolist()}),
            "fingerprint_kind": "factorized_source_and_base_contract_not_dense_byte_hash"}

    @property
    def nbytes(self):
        return int(np.prod(self.shape, dtype=np.int64)) * 4

    def __array__(self, dtype=None, copy=None):
        raise TypeError("do not materialize a whole factorized panel; request bounded date slabs")

    def astype(self, dtype, copy=False):
        if np.dtype(dtype) != self.dtype or copy:
            raise ValueError("factorized features keep immutable Float32 storage")
        return self

    def subset_symbols(self, indices: np.ndarray):
        subset=object.__new__(type(self));subset.__dict__=dict(self.__dict__)
        subset.symbol_indices=self.symbol_indices[indices]
        subset.shape=(self.shape[0],len(subset.symbol_indices),self.shape[2])
        subset.content_fingerprint={**self.content_fingerprint,"shape":list(subset.shape),
            "sha256":_digest({"root":self.root_identity,"symbols":subset.symbol_indices.tolist()})}
        return subset

    def slice_dates(self, start: int = 0, stop: int | None = None):
        """Keep a calendar interval without decoding individual feature blocks.

        Small base/common arrays stay views and the immutable block cache is
        shared. Physical block lookups use the retained source-row offset.
        """
        stop = self.shape[0] if stop is None else stop
        if not 0 <= start <= stop <= self.shape[0]:
            raise IndexError("factorized date interval outside the source calendar")
        if start == 0 and stop == self.shape[0]:
            return self
        subset = object.__new__(type(self))
        subset.__dict__ = dict(self.__dict__)
        subset.base, subset.common = self.base[start:stop], self.common[start:stop]
        subset.shape = (stop - start, *self.shape[1:])
        subset._row_offset = self._row_offset + start
        subset.root_identity = _digest({"source": self._source_root_identity,
            "start": subset._row_offset, "stop": self._row_offset + stop})
        subset.content_fingerprint = {**self.content_fingerprint, "shape": list(subset.shape),
            "sha256": _digest({"root": subset.root_identity, "symbols": subset.symbol_indices.tolist()})}
        return subset

    def prefix_dates(self, stop: int):
        return self.slice_dates(stop=stop)

    def __getitem__(self, key):
        keys = key if isinstance(key, tuple) else (key,)
        rows = np.arange(self.shape[0], dtype=np.int64)[keys[0]]
        scalar = np.ndim(rows) == 0
        rows = np.asarray(rows).reshape(-1)
        needed = int(len(rows)) * self.shape[1] * self.shape[2] * 4
        if needed > self.max_slab_bytes:
            raise MemoryError(f"factorized slab needs {needed:,} bytes; bound is {self.max_slab_bytes:,}")
        result = np.zeros((len(rows), self.shape[1], self.shape[2]), dtype=np.float32)
        base_end = self.base.shape[-1]
        asset_end = base_end + len(self.manifest["individual_channels"])
        result[..., :base_end] = self.base[rows[:, None], self.symbol_indices[None, :]]
        if asset_end > base_end and rows.size:
            source_rows = rows + self._row_offset
            blocks = np.searchsorted(self._starts, source_rows, side="right") - 1
            for block_id in np.unique(blocks):
                selected = np.flatnonzero(blocks == block_id)
                offsets = source_rows[selected] - self._starts[block_id]
                for cache_id,sstart,send in self._symbol_blocks[block_id]:
                    positions=np.flatnonzero((self.symbol_indices>=sstart)&(self.symbol_indices<send))
                    if not positions.size:continue
                    data=self._cache.get(cache_id)
                    source_stocks = self.symbol_indices[positions] - sstart
                    if isinstance(data, _ColumnBlock):
                        result[np.ix_(selected, positions, base_end + data.columns.astype(np.int64))] = data.values[
                            offsets[:, None], source_stocks[None, :]]
                    else:
                        result[selected[:,None],positions[None,:],base_end:asset_end]=data[
                            offsets[:,None],source_stocks[None,:]]
        result[..., asset_end:] = self.common[rows, None, :]
        if scalar:
            result = result[0]
        if len(keys) > 1:
            result = result[(slice(None), *keys[1:])] if not scalar else result[keys[1:]]
        return result

    def as_torch(self):
        return FactorizedFeatureTensor(self)

    def compact_statistics_rows(self, rows):
        """Read a lossless column union for statistics or an admitted stem.

        The logical model schema remains complete. PCA keeps
        the original logical observation count; omitted zeros contribute zero
        to its sums/products. RMS retains the full alive-cell denominator.
        """
        rows = np.asarray(rows, dtype=np.int64).reshape(-1)
        source_rows = rows + self._row_offset
        block_ids = np.searchsorted(self._starts, source_rows, side="right") - 1
        rectangles = []
        pieces = []
        individual_width = len(self.manifest["individual_channels"])
        for block_id in np.unique(block_ids):
            selected = np.flatnonzero(block_ids == block_id)
            offsets = source_rows[selected] - self._starts[block_id]
            for cache_id, sstart, send in self._symbol_blocks[block_id]:
                positions = np.flatnonzero((self.symbol_indices >= sstart) & (self.symbol_indices < send))
                if not positions.size:
                    continue
                data = self._cache.get(cache_id)
                columns = data.columns if isinstance(data, _ColumnBlock) else np.arange(individual_width)
                pieces.append(columns)
                rectangles.append((selected, offsets, positions, self.symbol_indices[positions] - sstart, data, columns))
        individual_columns = np.unique(np.concatenate(pieces)).astype(np.int64) if pieces else np.empty(0, dtype=np.int64)
        base_width = self.base.shape[-1]
        common_width = self.common.shape[-1]
        logical_columns = np.concatenate([np.arange(base_width), base_width + individual_columns,
            base_width + individual_width + np.arange(common_width)])
        needed = len(rows) * len(self.symbol_indices) * len(logical_columns) * 4
        if needed > self.max_slab_bytes:
            raise MemoryError("compact statistics slab exceeds the bounded host budget")
        result = np.zeros((len(rows), len(self.symbol_indices), len(logical_columns)), dtype=np.float32)
        result[..., :base_width] = self.base[rows[:, None], self.symbol_indices[None, :]]
        for selected, offsets, positions, stocks, data, columns in rectangles:
            values = data.values if isinstance(data, _ColumnBlock) else data
            output_columns = base_width + np.searchsorted(individual_columns, columns)
            result[np.ix_(selected, positions, output_columns)] = values[offsets[:, None], stocks[None, :]]
        if common_width:
            result[..., -common_width:] = self.common[rows, None, :]
        return logical_columns, result

    def compact_transfer_rectangles(self, rows):
        """Lossless storage rectangles, without a host-wide column union.

        This is transport, not sparsified model computation. Each rectangle
        owns distinct output coordinates; omitted columns are proven positive
        zeros by the verified codec. The caller reconstructs all channels.
        Contiguous source ranges remain views until the bounded pinned copy.
        """
        rows=np.asarray(rows,dtype=np.int64).reshape(-1)
        source_rows=rows+self._row_offset
        block_ids=np.searchsorted(self._starts,source_rows,side="right")-1
        for block_id in np.unique(block_ids):
            selected=np.flatnonzero(block_ids==block_id)
            offsets=source_rows[selected]-self._starts[block_id]
            for cache_id,sstart,send in self._symbol_blocks[block_id]:
                positions=np.flatnonzero((self.symbol_indices>=sstart)&(self.symbol_indices<send))
                if not positions.size:continue
                data=self._cache.get(cache_id)
                values=data.values if isinstance(data,_ColumnBlock) else data
                columns=data.columns if isinstance(data,_ColumnBlock) else np.arange(values.shape[-1])
                stocks=self.symbol_indices[positions]-sstart
                if not columns.size:continue
                if (np.all(np.diff(offsets)==1) and np.all(np.diff(stocks)==1)):
                    payload=values[offsets[0]:offsets[-1]+1,stocks[0]:stocks[-1]+1]
                else:payload=values[offsets[:,None],stocks[None,:]]
                yield selected,positions,np.asarray(columns,dtype=np.int64)+self.base.shape[-1],payload

    def iter_reduction_column_slabs(self, row_indices, *, symbol_rows=128):
        indices = np.asarray(row_indices, dtype=np.int64)
        block_ids = np.searchsorted(self._starts, indices + self._row_offset, side="right") - 1
        for block in np.unique(block_ids):
            selected = indices[block_ids == block]
            for symbol_start in range(0, self.shape[1], symbol_rows):
                stop = min(self.shape[1], symbol_start + symbol_rows)
                subset = self.subset_symbols(np.arange(symbol_start, stop))
                columns, values = subset.compact_statistics_rows(selected)
                yield selected, slice(symbol_start, stop), columns, values

    def iter_reduction_slabs(self,row_indices,*,symbol_rows=128,date_rows=32):
        """Read each bounded physical rectangle, not an enormous dense cube."""
        indices=np.asarray(row_indices,dtype=np.int64)
        block_ids=np.searchsorted(self._starts,indices+self._row_offset,side="right")-1
        for block in np.unique(block_ids):
            selected=indices[block_ids==block]
            for symbol_start in range(0,self.shape[1],symbol_rows):
                stop=min(self.shape[1],symbol_start+symbol_rows)
                yield selected,slice(symbol_start,stop),self.subset_symbols(np.arange(symbol_start,stop))[selected]


class FactorizedFeatureTensor:
    """CPU slab-source protocol consumed by canonical WindowedSplitTensors.

    This object stays outside torch.compile. Every model invocation still gets
    an ordinary contiguous torch.Tensor with the original model/loss ABI.
    """
    _stockagent_factorized_features = True
    device = torch.device("cpu")
    dtype = torch.float32

    def __init__(self, source: FactorizedPanelFeatures, *, pin_slabs=False):
        self.source, self.pin_slabs = source, pin_slabs

    @property
    def shape(self):
        return torch.Size(self.source.shape)

    @property
    def ndim(self):
        return 3

    def size(self, dim=None):
        return self.shape if dim is None else self.shape[dim]

    def dim(self):
        return 3

    def numel(self):
        return int(np.prod(self.shape, dtype=np.int64))

    def element_size(self):
        return 4

    def contiguous(self):
        return self

    def is_pinned(self):
        # Only bounded returned slabs are pinned; never lock the whole panel.
        return self.pin_slabs

    def pin_memory(self):
        return FactorizedFeatureTensor(self.source, pin_slabs=torch.cuda.is_available())

    def to(self, device=None, non_blocking=False, dtype=None, **kwargs):
        if (device is not None and torch.device(device).type != "cpu") or dtype not in (None, torch.float32):
            raise ValueError("factorized bases stay Float32 on CPU; transfer returned slabs only")
        return self

    def __getitem__(self, key):
        def cpu_index(item):
            return item.detach().cpu().numpy() if isinstance(item, torch.Tensor) else item
        key = tuple(cpu_index(x) for x in key) if isinstance(key, tuple) else cpu_index(key)
        value = torch.from_numpy(np.ascontiguousarray(self.source[key]))
        return value.pin_memory() if self.pin_slabs else value

    def narrow(self, dim, start, length):
        if dim != 0:
            raise ValueError("use subset_symbols for a factorized symbol selection")
        if start < 0 or length < 0 or start + length > self.shape[0]:
            raise IndexError("factorized date slab out of range")
        return self[start:start + length]

    def slab(self,start,length):
        return FactorizedPanelSlab(self.source,np.arange(start,start+length),pin_slabs=self.pin_slabs)

    def index_select(self, dim, index):
        if dim == 1:
            return FactorizedFeatureTensor(self.source.subset_symbols(index.detach().cpu().numpy()),
                                          pin_slabs=self.pin_slabs)
        if dim == 0:
            return self[index]
        raise ValueError("unsupported factorized feature selection")

    def new_empty(self, shape):
        return torch.empty(shape, dtype=self.dtype)


def _pack_transfer_payloads(values, *, pin_memory: bool, budget_bytes: int):
    """Pack exact value/coordinate bytes into one bounded staging allocation.

    Align every member to eight bytes so CUDA dtype views are valid. Nothing
    aliases an immutable source array. Padding is transport-only, never a model
    channel. Returning ordinary tensors keeps this operation outside compile.
    """
    layout=[]
    packet_bytes=0
    for value in values:
        if not isinstance(value,np.ndarray) or value.dtype not in (np.dtype("float32"),np.dtype("int64")):
            raise ValueError("compact transport requires Float32 values or Int64 coordinates")
        packet_bytes=(packet_bytes+7)//8*8
        dtype=torch.float32 if value.dtype==np.float32 else torch.int64
        layout.append((packet_bytes,int(value.nbytes),tuple(value.shape),dtype))
        packet_bytes+=int(value.nbytes)
    if packet_bytes>budget_bytes:
        raise MemoryError("factorized packet exceeds the bounded staging budget")
    packet=torch.empty(packet_bytes,dtype=torch.uint8,pin_memory=pin_memory)
    destination=packet.numpy()
    for value,(offset,_,shape,_) in zip(values,layout):
        view=np.ndarray(shape,dtype=value.dtype,buffer=destination,offset=offset)
        np.copyto(view,value,casting="no")
    return packet,layout


def _transfer_packet_views(packet, layout):
    return [packet.narrow(0,offset,length).view(dtype).view(shape)
            for offset,length,shape,dtype in layout]


def _reconstruct_transfer_packet(result, packet, layout, queued, base_width, common_start):
    """Reconstruct the same full-width FP32 tensor from immutable CUDA bytes."""
    if packet.device.type == "cuda":
        # Checkpoint recomputation may execute on a different autograd stream.
        packet.record_stream(torch.cuda.current_stream(packet.device))
    views = _transfer_packet_views(packet, layout)
    for operation, *arguments in queued:
        if operation == "base":
            result[..., :base_width].copy_(views[arguments[0]])
        elif operation == "common":
            width=views[arguments[0]].size(-1)
            result[..., common_start:common_start+width].copy_(views[arguments[0]][:, None, :])
        elif operation == "rectangle":
            rows, stocks, payload, indices = arguments
            result[rows[0]:rows[-1]+1, stocks[0]:stocks[-1]+1].index_copy_(
                -1, views[indices], views[payload])
        else:
            rows, stocks, payload, indices = arguments
            result.index_put_((views[rows][:, None, None], views[stocks][None, :, None],
                views[indices][None, None, :]), views[payload])


@dataclass(frozen=True)
class _PreparedHostPacket:
    packet: torch.Tensor
    layout: list
    queued: list

    @property
    def nbytes(self):
        # Coordinate metadata remains on CPU alongside the packed value bytes.
        return self.packet.numel() + sum(value.nbytes for op in self.queued
                                         for value in op if isinstance(value, np.ndarray))


def _live_host_packets_reusable(source):
    # Only the live attachment owns this private immutable base. Training or
    # externally mutable sources must always rebuild their exact current bytes.
    return (torch.is_inference_mode_enabled()
            and getattr(source, "_live_prepared_packet_owner", False)
            and not source.base.flags.writeable and not source.common.flags.writeable)


class FactorizedPanelSlab:
    """Lazy slab passed at the eager I/O boundary, never inside compiled math."""
    _stockagent_factorized_slab=True
    dtype=torch.float32
    def __init__(self,source,rows,*,pin_slabs=False,device=None,prepared_host_packets=False):
        self.source,self.rows,self.pin_slabs=source,np.asarray(rows,dtype=np.int64),pin_slabs
        self.device=torch.device("cpu") if device is None else torch.device(device)
        self.prepared_host_packets = prepared_host_packets
        # One forward/checkpoint lifetime only: no stale observations across
        # batches, devices, optimizer updates or folds. Store compact bytes,
        # not the much larger dense input or learned activations.
        self._gpu_packets = {}
        self._gpu_packet_bytes = 0
        self._gpu_packet_budget = None
        self._retain_gpu_packets = True

    def _remember_gpu_packet(self, key, packet, layout, queued):
        if self._gpu_packet_budget is None:
            free, _ = torch.cuda.mem_get_info(self.device)
            self._gpu_packet_budget = min(self.source.max_slab_bytes, 2 * 1024**3, free // 8)
        size = packet.numel() * packet.element_size()
        if key in self._gpu_packets or self._gpu_packet_bytes + size > self._gpu_packet_budget:
            return False
        self._gpu_packets[key] = (packet, layout, queued)
        self._gpu_packet_bytes += size
        stats = self.source.transfer_stats
        stats["payload_cache_admissions"] += 1
        stats["payload_cache_peak_bytes"] = max(stats["payload_cache_peak_bytes"], self._gpu_packet_bytes)
        return True
    @property
    def shape(self):return torch.Size((len(self.rows),*self.source.shape[1:]))
    def size(self,dim=None):return self.shape if dim is None else self.shape[dim]
    def dim(self):return 3
    def to(self,device=None,**kwargs):
        return FactorizedPanelSlab(self.source,self.rows,pin_slabs=self.pin_slabs,device=device or self.device,
                                   prepared_host_packets=self.prepared_host_packets)
    def pad_end(self,count):
        return FactorizedPanelSlab(self.source,np.concatenate([self.rows,np.repeat(self.rows[-1],count)]),
                                  pin_slabs=self.pin_slabs,device=self.device,
                                  prepared_host_packets=self.prepared_host_packets)
    def _full_host_packet(self, subset, start, end):
        # Only attach_factorized_live_features owns the private read-only base.
        # Training/public mutable sources never enter this inference cache.
        cache = self.source._cache
        reusable = self.prepared_host_packets and _live_host_packets_reusable(self.source)
        key = (("live-host-packet-v1", self.source.root_identity, tuple(self.rows.tolist()),
                tuple(self.source.symbol_indices[start:end].tolist()), bool(self.pin_slabs))
               if reusable else None)
        if key is not None:
            cached = cache.prepared(key)
            if cached is not None:
                return cached
        values, queued = [], []
        def queue(value):
            values.append(value)
            return len(values)-1
        if subset.base.shape[-1]:
            queued.append(("base", queue(subset.base[self.rows[:, None], subset.symbol_indices[None, :]])))
        if subset.common.shape[-1]:
            queued.append(("common", queue(subset.common[self.rows])))
        for rows, stocks, columns, value in subset.compact_transfer_rectangles(self.rows):
            payload, indices = queue(value), queue(columns)
            if np.all(np.diff(rows) == 1) and np.all(np.diff(stocks) == 1):
                queued.append(("rectangle", rows, stocks, payload, indices))
            else:
                queued.append(("indexed", queue(rows), queue(stocks), payload, indices))
        packet, layout = _pack_transfer_payloads(values, pin_memory=self.pin_slabs,
                                                budget_bytes=self.source.max_slab_bytes)
        result = _PreparedHostPacket(packet, layout, queued)
        if key is not None and cache._admit(key, result):
            cache.prepared_admissions += 1
        return result
    def _compact_column_packet(self,start,end):
        """Pack immutable rectangle views, not a large NumPy column scatter.

        Coordinates are remapped into one static-width column union. The
        ordinary shared rectangle decoder reconstructs that union on device.
        Keeping raw packets (rather than expanded unions) lets checkpoint
        recomputation reuse far more of the same bounded GPU cache.
        """
        subset=self.source.subset_symbols(np.arange(start,end))
        rectangles=list(subset.compact_transfer_rectangles(self.rows))
        base_width=subset.base.shape[-1]
        common_width=subset.common.shape[-1]
        common_logical_start=base_width+len(subset.manifest["individual_channels"])
        pieces=[np.arange(base_width,dtype=np.int64),
                np.arange(common_logical_start,common_logical_start+common_width,dtype=np.int64)]
        pieces.extend(columns for _,_,columns,_ in rectangles)
        columns=np.unique(np.concatenate(pieces))
        width=len(columns)
        bucket=min(self.size(2),1 << (max(1,width)-1).bit_length())
        if len(self.rows)*(end-start)*bucket*4>self.source.max_slab_bytes:
            raise MemoryError("compact column bucket exceeds the bounded device budget")
        if bucket==self.size(2):
            columns=np.arange(bucket,dtype=np.int64)
            common_start=common_logical_start
        else:
            common_start=width-common_width
            columns=np.pad(columns,(0,bucket-width),constant_values=self.size(2))
        values=[columns];queued=[]
        def queue(value):
            values.append(value)
            return len(values)-1
        if base_width:
            queued.append(("base",queue(subset.base[
                self.rows[:,None],subset.symbol_indices[None,:]])))
        if common_width:
            queued.append(("common",queue(subset.common[self.rows])))
        for rows,stocks,logical,value in rectangles:
            mapped=np.searchsorted(columns,logical).astype(np.int64)
            payload,indices=queue(value),queue(mapped)
            if np.all(np.diff(rows)==1) and np.all(np.diff(stocks)==1):
                queued.append(("rectangle",rows,stocks,payload,indices))
            else:
                queued.append(("indexed",queue(rows),queue(stocks),payload,indices))
        packet,layout=_pack_transfer_payloads(values,pin_memory=self.pin_slabs,
            budget_bytes=self.source.max_slab_bytes)
        return packet,layout,(queued,base_width,common_start,bucket)
    def compact_stock_chunk(self, start, end):
        """Return exact values/coordinates without reconstructing F-wide zeros.

        Only admitted full-affine contraction consumers may use this method.
        Cache lifetime and pin/H2D rules match stock_chunk; no optimizer state
        or transformed observations are cached. A union also handles slabs
        crossing physical date/symbol rectangles and padded/reordered rows.
        Power-of-two widths avoid variable-K compiler guards. Padding uses a
        sentinel F (never a model channel); an admitted consumer masks its
        affine weights. A full-width bucket reconstructs native dense rows.
        """
        key = ("compact_columns", start, end)
        cached = self._gpu_packets.get(key) if self.device.type == "cuda" else None
        if self.device.type=="cuda":
            if cached is not None:
                packet,layout,metadata=cached
                self.source.transfer_stats["payload_cache_hits"]+=1
            else:
                packet,layout,metadata=self._compact_column_packet(start,end)
                payload_bytes=packet.numel()
                packet=packet.to(device=self.device,non_blocking=self.pin_slabs)
                if self._retain_gpu_packets and torch.is_grad_enabled():
                    self._remember_gpu_packet(key,packet,layout,metadata)
                self.source.transfer_stats["host_payload_bytes"]+=payload_bytes
            queued,base_width,common_start,bucket=metadata
            result=torch.zeros((len(self.rows),end-start,bucket),dtype=torch.float32,device=self.device)
            _reconstruct_transfer_packet(result,packet,layout,queued,base_width,common_start)
            columns=_transfer_packet_views(packet,layout)[0]
            self.source.transfer_stats["chunks"]+=1
            self.source.transfer_stats["logical_dense_bytes"]+=len(self.rows)*(end-start)*self.size(2)*4
            return result,columns
        if cached is not None:
            packet, layout, queued = cached
            packet.record_stream(torch.cuda.current_stream(self.device))
            columns, values = _transfer_packet_views(packet, layout)
            self.source.transfer_stats["payload_cache_hits"] += 1
        else:
            subset = self.source.subset_symbols(np.arange(start, end))
            host_columns, host_values = subset.compact_statistics_rows(self.rows)
            width = len(host_columns)
            bucket = min(self.size(2), 1 << (max(1, width)-1).bit_length())
            if bucket != width:
                padded_bytes = len(self.rows)*(end-start)*bucket*4
                if padded_bytes > self.source.max_slab_bytes:
                    raise MemoryError("compact column bucket exceeds the bounded host budget")
                prepared = np.zeros((*host_values.shape[:-1], bucket), dtype=np.float32)
                if bucket == self.size(2):
                    prepared[..., host_columns] = host_values
                    host_columns = np.arange(bucket, dtype=np.int64)
                else:
                    prepared[..., :width] = host_values
                    host_columns = np.pad(host_columns, (0, bucket-width), constant_values=self.size(2))
                host_values = prepared
            packet, layout = _pack_transfer_payloads([host_columns, host_values],
                pin_memory=self.pin_slabs, budget_bytes=self.source.max_slab_bytes)
            payload_bytes = packet.numel()
            packet = packet.to(device=self.device, non_blocking=self.pin_slabs)
            columns, values = _transfer_packet_views(packet, layout)
            if (self.device.type == "cuda" and self._retain_gpu_packets
                    and torch.is_grad_enabled()):
                self._remember_gpu_packet(key, packet, layout, [])
            self.source.transfer_stats["host_payload_bytes"] += payload_bytes
        self.source.transfer_stats["chunks"] += 1
        self.source.transfer_stats["logical_dense_bytes"] += len(self.rows)*(end-start)*self.size(2)*4
        return values, columns
    def stock_chunk(self,start,end,*,destination=None):
        if destination is not None:
            # Only the live inference owner supplies this fresh output view.
            # Training/checkpoint callers retain their privately allocated slab.
            if not torch.is_inference_mode_enabled():
                raise RuntimeError("factorized destination requires inference mode")
            expected_device = (torch.device("cuda", torch.cuda.current_device())
                if self.device.type == "cuda" and self.device.index is None else self.device)
            if (self.device.type != "cuda" or destination.device != expected_device
                    or self.source.transfer_mode not in {"compact_cuda", "compact_cuda_packed", "compact_cuda_cached"}
                    or destination.dtype != torch.float32 or destination.requires_grad
                    or not 0 <= start < end <= self.size(1)
                    or tuple(destination.shape) != (len(self.rows), end-start, self.size(2))
                    or destination.stride(-1) != 1
                    or destination.stride(-2) != self.size(2)
                    or destination.stride(-3) < (end-start)*self.size(2)):
                raise ValueError("factorized destination must be a nonoverlapping full-width CUDA FP32 view")
        subset=self.source.subset_symbols(np.arange(start,end))
        logical_bytes=len(self.rows)*(end-start)*self.source.shape[2]*4
        if logical_bytes>self.source.max_slab_bytes:
            raise MemoryError("factorized transfer exceeds the bounded dense slab budget")
        if self.source.transfer_mode in {"compact_cuda","compact_cuda_packed","compact_cuda_cached"} and self.device.type=="cuda":
            # Storage omits only proven positive-zero columns, never a feature
            # selected from validation/test or a small-but-nonzero value.
            # Transfer this lossless representation, then reconstruct the same
            # contiguous full-width Float32 tensor before compiled model math.
            result=(torch.zeros((len(self.rows),end-start,self.source.shape[2]),
                dtype=torch.float32,device=self.device) if destination is None else destination.zero_())
            payload_bytes=0
            packed=self.source.transfer_mode in {"compact_cuda_packed", "compact_cuda_cached"}
            queued=[]
            if packed:
                base_width=subset.base.shape[-1]
                common_start=base_width+len(subset.manifest["individual_channels"])
                key = (start, end)
                cached = self._gpu_packets.get(key) if self.source.transfer_mode == "compact_cuda_cached" else None
                if cached is not None:
                    packet, layout, queued = cached
                    _reconstruct_transfer_packet(result, packet, layout, queued, base_width, common_start)
                    self.source.transfer_stats["chunks"] += 1
                    self.source.transfer_stats["logical_dense_bytes"] += logical_bytes
                    self.source.transfer_stats["payload_cache_hits"] += 1
                    return result
                host = self._full_host_packet(subset, start, end)
                packet, layout, queued = host.packet, host.layout, host.queued
                payload_bytes=packet.numel()
                if self.prepared_host_packets and _live_host_packets_reusable(self.source):
                    packet, hit = self.source._cache.live_device_packet(
                        host, self.device, non_blocking=self.pin_slabs)
                    self.source.transfer_stats["live_device_packet_hits"] = (
                        self.source.transfer_stats.get("live_device_packet_hits", 0) + int(hit))
                    if hit:
                        payload_bytes = 0
                else:
                    packet=packet.to(device=self.device,non_blocking=self.pin_slabs)
                if (self.source.transfer_mode == "compact_cuda_cached"
                        and self._retain_gpu_packets and torch.is_grad_enabled()):
                    self._remember_gpu_packet(key, packet, layout, queued)
                _reconstruct_transfer_packet(result, packet, layout, queued, base_width, common_start)
                self.source.transfer_stats["chunks"]+=1
                self.source.transfer_stats["logical_dense_bytes"]+=logical_bytes
                self.source.transfer_stats["host_payload_bytes"]+=payload_bytes
                return result
            def transfer(value):
                nonlocal payload_bytes
                # Copy once, straight into the bounded pinned allocation.
                # Do not alias immutable/read-only codec buffers or create an
                # intermediate contiguous array followed by a second copy.
                dtype=torch.float32 if value.dtype==np.float32 else torch.int64
                if value.dtype not in (np.dtype("float32"),np.dtype("int64")):
                    raise ValueError("compact transport requires Float32 values or Int64 coordinates")
                tensor=torch.empty(value.shape,dtype=dtype,pin_memory=self.pin_slabs)
                np.copyto(tensor.numpy(),value,casting="no")
                payload_bytes+=tensor.numel()*tensor.element_size()
                return tensor.to(device=self.device,non_blocking=self.pin_slabs)
            base_width=subset.base.shape[-1]
            if base_width:
                result[...,:base_width].copy_(transfer(subset.base[
                    self.rows[:,None],subset.symbol_indices[None,:]]))
            common_start=base_width+len(subset.manifest["individual_channels"])
            if subset.common.shape[-1]:
                result[...,common_start:].copy_(transfer(subset.common[self.rows])[:,None,:])
            for rows,stocks,columns,value in subset.compact_transfer_rectangles(self.rows):
                tensor=transfer(value);indices=transfer(columns)
                if np.all(np.diff(rows)==1) and np.all(np.diff(stocks)==1):
                    result[rows[0]:rows[-1]+1,stocks[0]:stocks[-1]+1].index_copy_(-1,indices,tensor)
                else:
                    row_indices=transfer(rows);stock_indices=transfer(stocks)
                    result.index_put_((row_indices[:,None,None],stock_indices[None,:,None],indices[None,None,:]),tensor)
            self.source.transfer_stats["chunks"]+=1
            self.source.transfer_stats["logical_dense_bytes"]+=logical_bytes
            self.source.transfer_stats["host_payload_bytes"]+=payload_bytes
            return result
        value=subset[self.rows]
        tensor=torch.from_numpy(np.ascontiguousarray(value))
        if self.pin_slabs and torch.cuda.is_available():tensor=tensor.pin_memory()
        return tensor.to(device=self.device,non_blocking=self.pin_slabs)


def factorized_member_proofs(manifest: dict) -> list[dict]:
    """One member inventory shared by attachment and incremental rebuilds."""
    proofs=[manifest["common"]]
    if manifest.get("feature_dictionary_sha256"):
        proofs.append({"path":"feature_dictionary.json","sha256":manifest["feature_dictionary_sha256"]})
    proofs.extend(manifest.get("observations",[]))
    proofs.extend(manifest.get("annual_events",[]))
    proofs.extend(manifest.get("normalized_sources", {}).values())
    for state in manifest.get("daily_incremental", {}).get("states", {}).values():
        proofs.append(state)
        proofs.extend(state["arrays"].values())
    for block in manifest["blocks"]:proofs.extend(block.get("symbol_blocks",[block]))
    return proofs


def verify_factorized_members(root: Path, manifest: dict, *, workers: int | None = None,
                              progress_callback=None) -> None:
    """Verify every immutable model/raw member without expanding its arrays.

    Parallelism is an operational opt-in, not a weaker receipt/cache policy.
    Each worker retains only one bounded SHA stream; every inventory member,
    including nullable raw observations, remains mandatory. The launcher's
    per-rank budget must also include these CPU/I/O workers.
    """
    root=root.resolve(strict=True)
    proofs=factorized_member_proofs(manifest)
    if workers is None:
        workers=int(os.environ.get("STOCKAGENT_FEATURE_VERIFY_THREADS", "1"))
    if workers < 1 or workers > 16:
        raise ValueError("factorized SHA workers must be in [1,16]")
    def progress(done):
        if progress_callback is not None:
            try:
                progress_callback("factorized_member_verify", done, len(proofs))
            except Exception:
                pass  # An observer cannot weaken validation or fail a good source.
    progress(0)
    def verify(proof):
        member = (root / proof["path"]).resolve(strict=True)
        if not member.is_relative_to(root) or file_sha256(member) != proof["sha256"]:
            raise ValueError(f"factorized member identity mismatch: {proof['path']}")
    if workers == 1:
        for done, proof in enumerate(proofs, 1):
            verify(proof)
            progress(done)
    else:
        with ThreadPoolExecutor(max_workers=workers,thread_name_prefix="factorized-sha") as pool:
            # Python 3.12 Executor.map eagerly submits the inventory, but only
            # the bounded workers open/read files. Consume every future so a
            # missing, escaped or corrupt member cannot hide in another task.
            for done, _ in enumerate(pool.map(verify,proofs), 1):
                progress(done)


def _factorized_date_slice_offset(source_dates: list[str], dates: list[str]) -> int:
    """Admit only an exact, contiguous interval of a verified source calendar."""
    from bisect import bisect_left

    if (not dates or source_dates != sorted(set(source_dates))
            or dates != sorted(set(dates))):
        raise ValueError("factorized feature universe/calendar differs from executable panel")
    offset = bisect_left(source_dates, dates[0])
    if source_dates[offset:offset + len(dates)] != dates:
        raise ValueError("factorized feature universe/calendar differs from executable panel")
    return offset


def verify_factorized_layout(manifest: dict, *, symbols: list[str], dates: list[str],
                             base_feature_names: list[str],
                             allow_contiguous_date_slice: bool = False) -> list[str]:
    """Shared full-calendar/schema admission without constructing model tensors."""
    if manifest.get("contract") not in SUPPORTED_CONTRACTS or manifest.get("status") != "complete":
        raise ValueError("factorized panel contract/build is not complete")
    if manifest.get("contract") == VALUE_ONLY_CONTRACT:
        if manifest.get("model_channel_policy") != "value_only":
            raise ValueError("value-only factorized panel requires its explicit channel policy")
        quantity_count = len(manifest["individual_channels"]) + len(manifest["common_channels"])
        if (quantity_count != manifest["value_features"]
                or manifest["logical_model_channels"] != len(manifest["base_feature_names"]) + quantity_count):
            raise ValueError("value-only factorized channel count differs from its ABI")
    if (manifest.get("historical_point_in_time") is not False
            or manifest.get("research_only") is not True
            or manifest.get("feature_lag") != 1):
        raise ValueError("factorized research/lag contract mismatch")
    if manifest["symbols"] != symbols:
        raise ValueError("factorized feature universe/calendar differs from executable panel")
    if manifest["dates"] != dates:
        if not allow_contiguous_date_slice:
            raise ValueError("factorized feature universe/calendar differs from executable panel")
        _factorized_date_slice_offset(manifest["dates"], dates)
    if manifest["base_feature_names"] != base_feature_names:
        raise ValueError("factorized base features differ from the declared base ABI")
    names = [*base_feature_names, *manifest["individual_channels"], *manifest["common_channels"]]
    if len(names) != len(set(names)):
        raise ValueError("factorized logical features are not unique")
    rows = 0
    for block in manifest["blocks"]:
        if block["start"] != rows or block["shape"][1:] != [len(symbols), len(manifest["individual_channels"])]:
            raise ValueError("factorized blocks are not a complete aligned partition")
        rows += block["shape"][0]
        if "symbol_blocks" in block:
            width=0
            for part in block["symbol_blocks"]:
                if part["symbol_start"]!=width or part["shape"][0]!=block["shape"][0] or part["shape"][2]!=len(manifest["individual_channels"]):
                    raise ValueError("factorized symbol blocks are not a complete aligned partition")
                width+=part["shape"][1]
            if width!=len(symbols):raise ValueError("factorized symbol blocks omit securities")
    if rows != len(manifest["dates"]):
        raise ValueError("factorized blocks do not cover the full executable calendar")
    return names


def _factorized_execution_clock(panel, execution_mode: str) -> str | None:
    if execution_mode == "tw_day_trade":
        return None
    if execution_mode != "tw_stock_context_futures_portfolio":
        raise ValueError("factorized research features require tw_day_trade or stock-context futures")
    # The lag-one stock panel puts session t's 09:00 opening gap on row t-1.
    # A futures decision at 08:45 cannot observe it. Inspect the small base
    # panel before attachment; never expand the factorized feature universe.
    name = "next_session_open_gap_logret"
    if name in panel.feature_names:
        values = panel.features[:, :, panel.feature_names.index(name)]
        if not np.isfinite(values).all() or np.any(values != 0):
            raise ValueError("08:45 futures require next_session_open_gap_logret to be explicitly zero-filled")
    return "prior_cash_session_before_0845_zero_open_gap_v1"


def attach_factorized_features(panel, manifest_path: str | Path, *, transfer_mode: str = "dense_cpu",
                               host_cache_bytes: int | None = None, progress_callback=None,
                               execution_mode: str = "tw_day_trade"):
    """Attach model-only storage after the ordinary price/rule cache load."""
    if host_cache_bytes is not None and host_cache_bytes < 1:
        raise ValueError("factorized host cache budget must be positive")
    clock = _factorized_execution_clock(panel, execution_mode)
    path = Path(manifest_path).resolve(strict=True)
    manifest = json.loads(path.read_text())
    dates = [str(d)[:10] for d in panel.dates]
    names = verify_factorized_layout(manifest, symbols=panel.symbols,
        dates=dates, base_feature_names=panel.feature_names, allow_contiguous_date_slice=True)
    date_offset = (None if manifest["dates"] == dates
                   else _factorized_date_slice_offset(manifest["dates"], dates))
    root = path.parent
    verify_factorized_members(root,manifest,progress_callback=progress_callback)
    features = FactorizedPanelFeatures(root, manifest, panel.features,
        cache_bytes=(int(manifest.get("host_cache_bytes", 512 * 1024**2))
                     if host_cache_bytes is None else int(host_cache_bytes)),
        max_slab_bytes=int(manifest.get("max_slab_bytes",2*1024**3)),transfer_mode=transfer_mode,
        date_offset=date_offset)
    if clock is not None:
        features.content_fingerprint = {**features.content_fingerprint, "execution_clock": clock}
    panel.features, panel.feature_names = features, names
    panel.content_fingerprints = {**(panel.content_fingerprints or {}), "features": features.content_fingerprint}
    # build_panel prints the executable base columns before this adapter runs.
    # Report the actual input width here, after all attachment checks succeed,
    # without dumping thousands of names or expanding the bounded storage.
    print(
        f"[panel-model] features ({len(names)}): "
        f"base={len(manifest['base_feature_names'])}, "
        f"individual={len(manifest['individual_channels'])}, "
        f"common={len(manifest['common_channels'])}; "
        f"factorized attachment complete, transfer={transfer_mode}, "
        f"host_cache_bytes_per_rank={features._cache.budget_bytes}, "
        f"research_only=True, historical_point_in_time=False",
        flush=True,
    )
    return panel


class FactorizedDateView:
    """Bounded live calendar projection of the same lossless trained feature ABI.

    Only source-backed dates are admitted. No forward-fill, interpolation or
    new feature selection occurs here; release state is built by the canonical
    causal sweep before this immutable view is published.
    """
    _stockagent_factorized_features = True
    dtype = np.dtype("float32")
    ndim = 3

    def __init__(self, source, rows):
        self.source = source
        self.rows = np.array(rows, dtype=np.int64, copy=True)
        self.rows.setflags(write=False)
        self.shape = (len(self.rows), *source.shape[1:])
        self.content_fingerprint = {**source.content_fingerprint,
            "shape": list(self.shape), "sha256": _digest({
                "source": source.content_fingerprint, "rows": self.rows.tolist()})}

    def __array__(self, *args, **kwargs):
        raise TypeError("request a bounded live feature window")

    def __getitem__(self, key):
        keys = key if isinstance(key, tuple) else (key,)
        return self.source[(self.rows[keys[0]], *keys[1:])]

    def subset_symbols(self, indices):
        return FactorizedDateView(self.source.subset_symbols(indices), self.rows)

    def prefix_dates(self, stop):
        return self.slice_dates(stop=stop)

    def slice_dates(self, start=0, stop=None):
        stop = self.shape[0] if stop is None else stop
        if not 0 <= start <= stop <= self.shape[0]:
            raise IndexError("factorized date interval outside the source calendar")
        return self if start == 0 and stop == self.shape[0] else FactorizedDateView(self.source, self.rows[start:stop])


class FactorizedLiveWindow:
    """Immutable bounded live input with an independent last-row quote overlay.

    Reuses the exact training transport codec; omitted positive-zero storage
    columns are reconstructed before the ordinary dense Candle Encoder. This
    is neither feature selection nor the opt-in compact affine model path.
    """
    _stockagent_factorized_live_window = True

    def __init__(self, features, start, stop, *, overlay=None):
        self.features = features
        self.start, self.stop = int(start), int(stop)
        if not 0 <= self.start < self.stop <= features.shape[0]:
            raise ValueError("factorized live window is outside the source calendar")
        self.shape = (self.stop-self.start, *features.shape[1:])
        self.overlay = overlay
        self.nbytes = 0 if overlay is None else overlay[1].nbytes
        self.transport_stats = {}
        self._reconstruction_events = None

    def with_last_feature(self, index, values):
        if not 0 <= int(index) < self.shape[-1]:
            raise ValueError("opening feature index is outside the model schema")
        values = np.asarray(values, dtype=np.float32)
        if values.shape != (self.shape[1],) or not np.isfinite(values).all():
            raise ValueError("opening feature overlay must be finite and symbol-aligned")
        values = values.copy()
        values.setflags(write=False)
        return type(self)(self.features, self.start, self.stop,
                          overlay=(int(index), values))

    def __getitem__(self, key):
        # Only the final row is needed by existing feature diagnostics. Never
        # materialize the full window through an accidental NumPy conversion.
        if key != -1:
            raise IndexError("bounded live feature diagnostics require the final row")
        value = np.nan_to_num(self.features[self.stop-1], nan=0., posinf=0., neginf=0.)
        if self.overlay is not None:
            value[:, self.overlay[0]] = self.overlay[1]
        return value

    def stock_chunks(self, device, *, chunk_stocks=128, destination=None, prepared_host_packets=False):
        if isinstance(self.features, FactorizedDateView):
            source = self.features.source
            rows = self.features.rows[self.start:self.stop]
        else:
            source = self.features
            rows = np.arange(self.start, self.stop)
        # Share the immutable verified block cache without modifying its
        # transport policy for other callers. Only bounded immutable raw
        # packets may survive requests; no model-dependent GPU value does.
        from copy import copy
        source = copy(source)
        source.transfer_stats = dict(source.transfer_stats)
        source.transfer_stats.update(logical_dense_bytes=0, host_payload_bytes=0,
                                     live_device_packet_hits=0)
        source.transfer_mode = "compact_cuda_packed" if device.type == "cuda" else "dense_cpu"
        slab = FactorizedPanelSlab(source, rows, pin_slabs=device.type == "cuda", device=device,
                                   prepared_host_packets=prepared_host_packets)
        # The quote vector is request-owned, symbol-aligned and only O(stocks).
        # Copy/transfer it ONCE, before enqueuing reconstruction. A blocking
        # .to(cuda) inside every chunk also waits for preceding reconstruction
        # kernels, needlessly serializing the host with the device 22 times on
        # a full market window. Slices below retain exactly the same FP32 bits;
        # no shared mutable full-window allocation or model value is cached.
        overlay = None
        if self.overlay is not None:
            column, values = self.overlay
            overlay = torch.from_numpy(values.copy()).to(device)
        self.transport_stats.update(
            opening_overlay_host_to_device_transfers=int(overlay is not None and device.type == "cuda"),
            opening_overlay_host_to_device_bytes=(self.overlay[1].nbytes
                if overlay is not None and device.type == "cuda" else 0))
        for begin in range(0, self.shape[1], chunk_stocks):
            end = min(self.shape[1], begin+chunk_stocks)
            raw = slab.stock_chunk(begin, end, **({} if destination is None else
                {"destination": destination[:, begin:end]}))
            # Same nan/inf sentinel and FP32 storage as the canonical host
            # normalizer. The freshly reconstructed tensor is privately owned.
            raw.nan_to_num_(nan=0., posinf=0., neginf=0.)
            if overlay is not None:
                raw[-1, :, column].copy_(overlay[begin:end])
            yield raw.unsqueeze(0)
        self.transport_stats.update({"logical_dense_bytes": source.transfer_stats["logical_dense_bytes"],
                                     "host_payload_bytes": source.transfer_stats["host_payload_bytes"],
                                     "live_device_packet_hits": source.transfer_stats["live_device_packet_hits"]})

    def materialize(self, device, *, direct_destination=False, prepared_host_packets=True):
        """Reuse bounded immutable live packets, preserving full-shape FP32 math."""
        import time
        if direct_destination and not (device.type == "cuda" and torch.is_inference_mode_enabled()):
            raise RuntimeError("direct live destination requires CUDA inference mode")
        started = time.perf_counter()
        source = self.features.source if isinstance(self.features, FactorizedDateView) else self.features
        cache = source._cache
        prepared = bool(prepared_host_packets and device.type == "cuda"
                        and _live_host_packets_reusable(source))
        self.transport_stats = {"layout": "lossless_packed_full_shape_owned_fp32_v1",
            "source_cache_misses_before": cache.misses,
            "source_cache_hits_before": cache.hits,
            "source_cache_budget_bytes": cache.budget_bytes}
        self.transport_stats.update(host_packet_cache_hits_before=cache.prepared_hits,
            host_packet_cache_misses_before=cache.prepared_misses,
            prepared_host_packets_requested=bool(prepared_host_packets),
            prepared_host_packets_active=prepared)
        result = torch.empty((1, *self.shape), dtype=torch.float32, device=device)
        self._reconstruction_events = None
        if device.type == "cuda":
            with torch.cuda.device(device):
                if not torch.cuda.is_current_stream_capturing():
                    stream = torch.cuda.current_stream(device)
                    begin_event = torch.cuda.Event(enable_timing=True)
                    end_event = torch.cuda.Event(enable_timing=True)
                    begin_event.record(stream)
                    self._reconstruction_events = (begin_event, end_event)
        # Direct destination assembly regressed in complete ABBA runs. Retain
        # private chunks unless explicitly comparing that experimental axis.
        direct = direct_destination
        self.transport_stats.update(destination_policy=("owned_full_window_slices_v1" if direct
            else "private_chunk_then_copy_v1"), avoided_dense_copy_bytes=(result.numel()*result.element_size()
            if direct else 0))
        begin = 0
        for raw in self.stock_chunks(device, prepared_host_packets=prepared,
                                     **({"destination": result[0]} if direct else {})):
            end = begin+raw.size(2)
            if not direct:
                result[:, :, begin:end].copy_(raw)
            begin = end
        if self._reconstruction_events is not None:
            self._reconstruction_events[1].record(torch.cuda.current_stream(device))
        self.transport_stats.update(source_cache_misses_after=cache.misses,
            source_cache_hits_after=cache.hits, source_cache_resident_bytes=cache.bytes)
        self.transport_stats.update(host_packet_cache_hits_after=cache.prepared_hits,
            host_packet_cache_misses_after=cache.prepared_misses,
            host_packet_cache_payload_bytes=sum(value.nbytes for value in cache.cache.values()
                                               if isinstance(value, _PreparedHostPacket)))
        self.transport_stats["live_device_packet_resident_bytes"] = cache._live_device_bytes
        self.transport_stats["input_reconstruct_enqueue_ms"] = round((time.perf_counter()-started)*1000, 3)
        return result

    def finish_reconstruction_timing(self):
        """Observe completed CUDA events after the caller's existing barrier.

        Never synchronize just for telemetry, and never label CPU enqueue time
        as device completion. Stream elapsed includes waits/host submission gaps;
        it is not a sum of GPU kernel durations or the whole input-prep latency.
        """
        events = self._reconstruction_events
        ready = events is not None and events[1].query()
        self.transport_stats.update(input_reconstruct_device_timing_complete=bool(ready),
            input_reconstruct_stream_ms=(round(events[0].elapsed_time(events[1]), 3) if ready else None),
            input_reconstruct_device_clock="cuda_stream_interval_not_host_enqueue_v1")


def attach_factorized_live_features(panel, manifest_path: str | Path, *, host_cache_bytes=None,
                                   progress_callback=None):
    """Attach a receipt-bound research-paper projection to a live base panel."""
    from copy import copy
    from stockagent.training.checkpoint_contract import subset_panel_symbols

    path = Path(manifest_path).resolve(strict=True)
    manifest = json.loads(path.read_text())
    receipt = manifest.get("paper_inference") or {}
    if (receipt.get("contract") != "factorized_paper_projection_lag1_v1"
            or receipt.get("status") != "verified"
            or receipt.get("raw_source_publication") is not False):
        raise ValueError("factorized paper inference projection receipt is missing")
    if (manifest.get("contract") not in SUPPORTED_CONTRACTS
            or manifest.get("status") != "complete"
            or manifest.get("research_only") is not True
            or manifest.get("historical_point_in_time") is not False
            or manifest.get("feature_lag") != 1):
        raise ValueError("factorized live projection changed the selected research ABI")
    dates = manifest["dates"]
    if len(dates) != len(set(dates)) or dates != sorted(dates):
        raise ValueError("factorized projection has duplicate or unordered dates")
    panel = subset_panel_symbols(panel, manifest["symbols"], allow_missing_masked=True)
    from stockagent.data.panel import slice_panel_start
    panel = slice_panel_start(panel, dates[0])
    source_rows = {day: i for i, day in enumerate(dates)}
    panel_days = [str(d)[:10] for d in panel.dates]
    if any(day not in source_rows for day in panel_days):
        raise ValueError("factorized projection does not cover the requested live calendar")
    # Reuse all partition/channel/member checks in the training attachment.
    # The six-column base remains tiny even with the longer immutable calendar.
    source_panel = copy(panel)
    source_panel.dates = np.asarray(dates, dtype="datetime64[D]")
    base = np.zeros((len(dates), panel.num_symbols, len(panel.feature_names)), dtype=np.float32)
    rows = np.asarray([source_rows[day] for day in panel_days], dtype=np.int64)
    base[rows] = panel.features
    source_panel.features = base
    source_panel = attach_factorized_features(source_panel, path, host_cache_bytes=host_cache_bytes,
        progress_callback=progress_callback)
    # This base was allocated above and has no external mutable owner. Keeping
    # it read-only permits preopen exact packet reuse; quote overlays are private.
    source_panel.features.base.setflags(write=False)
    source_panel.features._live_prepared_packet_owner = True
    result = copy(panel)
    result.features = FactorizedDateView(source_panel.features, rows)
    result.feature_names = source_panel.feature_names
    result.content_fingerprints = {**(panel.content_fingerprints or {}),
                                   "features": result.features.content_fingerprint}
    return result
