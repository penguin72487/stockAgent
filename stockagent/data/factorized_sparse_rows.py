"""Bounded GPU cache of immutable, full-schema normalized source rows.

Only proven positive-zero storage cells are omitted. LayerNorm's zero-column
affine contribution is contracted by the model; features and parameters are
not selected. The fold-fitted normalization buffers are part of cache identity.
No learned embedding, weight, optimizer state, or future aggregate is cached.
"""
from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import hashlib
import os
from time import perf_counter

import numpy as np
import torch

from stockagent.data.factorized_panel import _ColumnBlock


SPARSE_ROW_CONTRACT = "full_schema_csr_affine_stable_date_view_gpu_resident_v3"
_STREAMING_DEVICE_CACHE_BYTES = 2 * 1024**3
_CSR_FIELDS = ("crow", "columns", "values", "zero_value")


@dataclass
class _SparseRectangle:
    positions: np.ndarray
    counts: np.ndarray
    columns: np.ndarray
    values: np.ndarray

    @classmethod
    def from_source(cls, raw, logical_columns, positions):
        # Keep negative zero and subnormal source values. Each row already
        # follows logical feature order within the verified rectangle.
        raw = np.asarray(raw, dtype=np.float32)
        present = raw.view(np.uint32) != 0
        counts = np.count_nonzero(present, axis=-1).astype(np.int32)
        columns = np.asarray(logical_columns, dtype=np.int32)
        if columns.size == 0:
            return cls(positions, counts, columns, np.empty(0, dtype=np.float32))
        _, local_columns = np.nonzero(present.reshape(-1, columns.size))
        return cls(positions, counts, columns[local_columns], raw[present])

    def write(self, row_start, columns, values):
        counts = self.counts.ravel()
        tile_start = np.cumsum(counts, dtype=np.int32) - counts
        offset = np.repeat(row_start[:, self.positions].ravel() - tile_start, counts)
        offset += np.arange(self.values.size, dtype=np.int32)
        columns[offset] = self.columns
        values[offset] = self.values


@dataclass
class _SparseBlock:
    start: int
    stop: int
    symbols: int
    features: int
    host_date_offsets: np.ndarray
    crow: torch.Tensor
    columns: torch.Tensor
    values: torch.Tensor
    zero_value: torch.Tensor

    @property
    def nbytes(self):
        tensors = (self.crow, self.columns, self.values, self.zero_value)
        return sum(t.numel() * t.element_size() for t in tensors if t is not None)

    def slice_rows(self, start, stop):
        """Use views of resident CSR bytes, without raw input reconstruction."""
        first_day, last_day = start - self.start, stop - self.start
        first, last = first_day * self.symbols, last_day * self.symbols
        a, b = int(self.host_date_offsets[first_day]), int(self.host_date_offsets[last_day])
        crow = self.crow[first:last+1] - a
        columns = self.columns[a:b]
        values = self.values[a:b]
        # Torch 2.11 also requires the scoped policy acknowledgment; passing
        # only the constructor flag still emits its implicit-policy warning.
        with torch.sparse.check_sparse_tensor_invariants(False):
            matrix = torch.sparse_csr_tensor(crow, columns, values,
                size=(last-first, self.features), device=values.device, check_invariants=False)
        return matrix, self.zero_value[first:last]


class FactorizedSparseRowStore:
    """Cache physical date blocks; overlapping windows share source bytes."""

    def __init__(self, source, candle, device, *, budget_bytes):
        from torch import nn
        from stockagent.models.transformer_base_portfolio import PortfolioRMSNorm
        if not isinstance(candle.input_norm, (nn.LayerNorm, PortfolioRMSNorm)):
            raise ValueError("sparse rows require the full-schema LayerNorm/RMSNorm stem")
        if (not candle.projection_fp32 or candle.categorical_feature_indices
                or candle.feature_bottleneck_dim or candle.feature_svd_components
                or candle.extra_continuous_features
                or getattr(candle,"compact_projection_compute_dtype","fp32") != "fp32"
                or candle.causal_feature_window_rms_normalization
                or candle.causal_feature_compression != "none"):
            raise ValueError("sparse rows require immutable direct continuous FP32 input")
        if budget_bytes < 1:
            raise ValueError("sparse cache needs a positive bounded byte budget")
        self.source, self.device, self.budget_bytes = source, torch.device(device), int(budget_bytes)
        if self.device.type == "cuda" and (
            capacity := os.environ.get("STOCKAGENT_SPARSE_MAX_RESIDENT_CUDA_BYTES")
        ):
            limit = int(capacity)
            if limit < 1:
                raise ValueError("CUDA sparse residency limit must be positive")
            # Operational headroom for attention/backward. Cache size changes
            # lifetime and copies only, keeping the checkpoint input ABI.
            self.budget_bytes = min(self.budget_bytes, limit)
        if self.device.type == "cuda" and self.device.index is None:
            self.device = torch.device("cuda", torch.cuda.current_device())
        self.layernorm = isinstance(candle.input_norm, nn.LayerNorm)
        self.eps = float(candle.input_norm.eps)
        self.sanitize = candle.sanitize_inputs
        self.normalize = candle.causal_feature_rms_normalization
        self.scale = (candle.causal_feature_rms_scale.detach().float().cpu().numpy().copy()
            if self.normalize else np.ones(source.shape[-1], dtype=np.float32))
        self.active = (candle.causal_feature_active_mask.detach().cpu().numpy().copy()
            if self.normalize else np.ones(source.shape[-1], dtype=np.bool_))
        self.buffer_identity = self._buffer_identity(candle)
        self.source_identity = source.content_fingerprint["sha256"]
        self.entries = OrderedDict()
        self.bytes = 0
        self.hits = self.misses = self.host_payload_bytes = 0
        self.device_cache_policy = os.environ.get('STOCKAGENT_SPARSE_DEVICE_CACHE_POLICY', 'lru')
        if self.device_cache_policy not in {'lru', 'lfu'}:
            raise ValueError('sparse device cache policy must be lru or lfu')
        self.access_counts = {}
        self.device_evictions = self.device_evicted_bytes = 0
        self.host_budget_bytes = int(os.environ.get('STOCKAGENT_SPARSE_HOST_CACHE_BYTES', '0'))
        if self.host_budget_bytes < 0:
            raise ValueError('sparse host cache budget must be nonnegative')
        self.compact_host_columns = (
            os.environ.get('STOCKAGENT_SPARSE_COMPACT_HOST_COLUMNS', '0') == '1'
            and source.shape[-1] <= np.iinfo(np.int16).max + 1
        )
        self.host_entries = OrderedDict()
        self.host_bytes = self.host_hits = self.host_misses = self.host_capacity_skips = 0
        self.raw_budget_bytes = int(os.environ.get("STOCKAGENT_SPARSE_RAW_HOST_CACHE_BYTES", "0"))
        if self.raw_budget_bytes < 0:
            raise ValueError("sparse raw host cache budget must be nonnegative")
        self.raw_cache_hits = 0
        self.decode_workers = int(os.environ.get("STOCKAGENT_SPARSE_DECODE_WORKERS", "1"))
        if self.decode_workers < 1:
            raise ValueError("sparse decode workers must be positive")
        self.decode_pool = (ThreadPoolExecutor(max_workers=self.decode_workers, thread_name_prefix="sparse-decode")
                            if self.decode_workers > 1 else None)
        self.packed_host_transfer = (self.device.type == "cuda"
                                     and os.environ.get("STOCKAGENT_SPARSE_PACKED_HOST_TRANSFER") == "1")
        self.native_affine = self.native_pack = None
        self.profile_assembly = os.environ.get("STOCKAGENT_SPARSE_PROFILE_ASSEMBLY") == "1"
        if native_library := os.environ.get("STOCKAGENT_SPARSE_NATIVE_AFFINE_LIBRARY"):
            from stockagent.data.factorized_sparse_affine import native_sparse_affine

            self.native_affine = native_sparse_affine(
                native_library, os.environ["STOCKAGENT_SPARSE_NATIVE_AFFINE_SHA256"],
                int(os.environ.get("STOCKAGENT_SPARSE_NATIVE_AFFINE_WORKERS", "1")),
            )
            if os.environ.get("STOCKAGENT_SPARSE_NATIVE_PACK") == "1":
                from stockagent.data.factorized_sparse_affine import native_sparse_pack

                self.native_pack = native_sparse_pack(
                    native_library, os.environ["STOCKAGENT_SPARSE_NATIVE_AFFINE_SHA256"],
                    int(os.environ.get("STOCKAGENT_SPARSE_NATIVE_AFFINE_WORKERS", "1")),
                )
        self.raw_cache = (source._cache.__dict__.setdefault(
            "_immutable_cpu_sparse_rows", {"entries": OrderedDict(), "bytes": 0},
        ) if self.raw_budget_bytes else None)
        self.disk = None
        if disk_root := os.environ.get("STOCKAGENT_SPARSE_ROW_DISK_CACHE_DIR", ""):
            from stockagent.data.factorized_sparse_cache import NormalizedCSRDiskCache
            self.disk = NormalizedCSRDiskCache(disk_root, dict(
                row_contract=SPARSE_ROW_CONTRACT, source=self.source_identity,
                shape=list(source.shape), layernorm=self.layernorm, eps=self.eps,
                sanitize=bool(self.sanitize), normalize=bool(self.normalize),
                scale_sha256=hashlib.sha256(self.scale.tobytes()).hexdigest(),
                active_sha256=hashlib.sha256(self.active.tobytes()).hexdigest()))
        # The resident representation replaces expanded host cache entries.
        # This releases runtime arrays, never source files or their receipts.
        source._cache.cache.clear()
        source._cache.bytes = 0

    @staticmethod
    def _buffer_identity(candle):
        return tuple((id(value), value._version) if value is not None else None
            for value in (getattr(candle,"causal_feature_rms_scale",None),
                          getattr(candle,"causal_feature_active_mask",None)))

    def validate(self, source, candle):
        if candle.candle_query.device != self.device:
            raise RuntimeError("sparse source/normalizer changed; create a new fold-owned cache")
        self.validate_preprocessing(source, candle)

    def validate_preprocessing(self, source, candle):
        """Check immutable transformations for both compute and host-only history stores."""
        if (source.content_fingerprint["sha256"] != self.source_identity
                or float(candle.input_norm.eps) != self.eps
                or bool(candle.causal_feature_rms_normalization) != self.normalize):
            raise RuntimeError("sparse source/normalizer changed; create a new fold-owned cache")
        identity = self._buffer_identity(candle)
        if identity != self.buffer_identity:
            # DDP broadcasts and best-checkpoint reloads may copy identical
            # buffers. A version change is a prompt for content verification,
            # not evidence that the train-fitted normalization changed.
            scale = (candle.causal_feature_rms_scale.detach().float().cpu().numpy()
                     if self.normalize else self.scale)
            active = (candle.causal_feature_active_mask.detach().cpu().numpy()
                      if self.normalize else self.active)
            if (not np.array_equal(scale.view(np.uint32), self.scale.view(np.uint32))
                    or not np.array_equal(active, self.active)):
                raise RuntimeError("sparse source/normalizer changed; create a new fold-owned cache")
            self.buffer_identity = identity

    def _build(self, block_id, *, streaming=False):
        source = self.source
        block = source.manifest["blocks"][block_id]
        physical_start = int(block["start"])
        physical_count = (int(block["shape"][0]) if "shape" in block else
            (int(source._starts[block_id+1]) if block_id+1 < len(source._starts)
             else source._row_offset + source.shape[0]) - physical_start)
        # base/common use the visible calendar; compressed rectangles retain
        # their original physical dates. Intersect before translating either.
        offset = source._row_offset
        first = max(physical_start, offset)
        last = min(physical_start + physical_count, offset + source.shape[0])
        start, stop = first - offset, last - offset
        count = stop - start
        if count <= 0:
            raise ValueError("sparse physical block is outside the source date view")
        block_rows = slice(first - physical_start, last - physical_start)
        symbols, features = source.shape[1:]
        cache_block = dict(id=int(block_id), start=start, stop=stop,
                           shape=[count*symbols, features])
        host = self.host_entries.pop(block_id, None)
        if host is not None:
            self.host_entries[block_id] = host
            self.host_hits += 1
            return self._upload(start, stop, symbols, features, host['crow'], host['columns'],
                                host['values'], host['zero_value'], packet=host.get('packet'), origin='verified_host',
                                streaming=streaming)
        if self.host_budget_bytes:
            self.host_misses += 1
        cached = self.disk.load(cache_block) if self.disk is not None else None
        if cached is not None:
            if not streaming:
                cached = self._remember_host(block_id, cached)
            return self._upload(start, stop, symbols, features, cached['crow'],
                cached['columns'], cached['values'], cached['zero_value'], packet=cached.get('packet'), origin='verified_disk',
                streaming=streaming)
        build_started = perf_counter() if self.profile_assembly else 0.
        crow, columns, values = self._read_raw_csr(
            block_id, start, stop, block_rows, symbols, features,
        )
        affine_started = perf_counter() if self.profile_assembly else 0.
        if self.native_affine is not None:
            prepared, zero_value = self.native_affine(
                crow, columns, values, self.scale, self.active,
                eps=self.eps, normalize_rms=self.normalize, layernorm=self.layernorm,
                sanitize=self.sanitize,
            )
        else:
            prepared, zero_value = self._prepare_affine_numpy(
                crow, columns, values, (count * symbols, features),
            )
        if self.disk is not None:
            self.disk.save(cache_block, dict(crow=crow, columns=columns,
                                           values=prepared, zero_value=zero_value))
        stored = dict(crow=crow, columns=columns, values=prepared, zero_value=zero_value)
        staging_started = perf_counter() if self.profile_assembly else 0.
        if not streaming:
            stored = self._remember_host(block_id, stored)
        result = self._upload(start, stop, symbols, features, stored['crow'], stored['columns'],
                              stored['values'], stored['zero_value'], packet=stored.get('packet'),
                              origin="source_build", streaming=streaming)
        if self.profile_assembly:
            print(f"[sparse-assembly] dates={start}:{stop} native_pack={int(self.native_pack is not None)} "
                  f"raw_s={affine_started-build_started:.6f} affine_s={staging_started-affine_started:.6f} "
                  f"stage_submit_s={perf_counter()-staging_started:.6f}", flush=True)
        return result

    def _prepare_affine_numpy(self, crow, columns, values, shape):
        row_count, features = shape
        if self.sanitize:
            values = np.nan_to_num(values, nan=0., posinf=0., neginf=0.)
        if self.normalize:
            values = (values / self.scale[columns]) * self.active[columns]
        if not np.isfinite(values).all():
            raise ValueError("sparse source preprocessing produced nonfinite inputs")
        rows = np.repeat(np.arange(row_count, dtype=np.int32), np.diff(crow))
        raw64 = values.astype(np.float64)
        if self.layernorm:
            mean = np.bincount(rows, weights=raw64, minlength=row_count) / float(features)
            centered = raw64 - mean[rows]
            variance = (np.bincount(rows, weights=centered*centered, minlength=row_count)
                + (features - np.diff(crow)) * mean*mean) / float(features)
            inverse = 1. / np.sqrt(variance + self.eps)
            prepared64 = raw64 * inverse[rows]
            full_rows = np.diff(crow) == features
            full_entries = full_rows[rows]
            prepared64[full_entries] = centered[full_entries] * inverse[rows[full_entries]]
            prepared = prepared64.astype(np.float32)
            zero_value = (-mean * inverse).astype(np.float32)
            # If every logical column is stored, there is no omitted affine
            # term. Do not amplify tiny sum-schedule rounding by a huge mean
            # on nearly constant full rows.
            zero_value[full_rows] = 0.
            # For every other row, at least one logical zero contributes to
            # variance: |mean / std| <= sqrt(F / omitted_count). Therefore
            # the affine mean correction cannot diverge on a near-constant
            # row. Full rows use explicit centering before their GEMM.
        else:
            variance = np.bincount(rows, weights=raw64*raw64, minlength=row_count) / float(features)
            inverse = 1. / np.sqrt(variance + self.eps)
            prepared = (raw64 * inverse[rows]).astype(np.float32)
            zero_value = np.zeros(row_count, dtype=np.float32)
        return prepared, zero_value

    def _read_raw_csr(self, block_id, start, stop, block_rows, symbols, features):
        """Share lossless observed coordinates across fold-specific normalization."""
        source = self.source
        count = stop - start
        key = (self.source_identity, block_id)
        raw_cache = self.raw_cache
        if raw_cache is not None and key in raw_cache["entries"]:
            raw_cache["entries"].move_to_end(key)
            self.raw_cache_hits += 1
            return raw_cache["entries"][key]
        base_width = source.base.shape[-1]
        positions = np.arange(symbols, dtype=np.int64)
        base_values = source.base[start:stop, source.symbol_indices]
        common_start = base_width + len(source.manifest["individual_channels"])
        shared = source.common[start:stop]
        if self.native_pack is None:
            base = _SparseRectangle.from_source(base_values, np.arange(base_width), positions)
            shared = np.broadcast_to(shared[:, None, :], (count, symbols, shared.shape[-1]))
        common = _SparseRectangle.from_source(shared, np.arange(common_start, features), positions)
        shards = []
        for cache_id, sstart, send in source._symbol_blocks[block_id]:
            selected = np.flatnonzero((source.symbol_indices >= sstart) & (source.symbol_indices < send))
            if selected.size:
                shards.append((cache_id, sstart, selected))

        def process_shard(shard, data):
            _, sstart, selected = shard
            if isinstance(data, _ColumnBlock):
                raw, columns = data.values, data.columns
            else:
                raw, columns = data, np.arange(data.shape[-1])
            raw = raw[block_rows]
            stocks = source.symbol_indices[selected] - sstart
            # Keep a view when the source universe is contiguous.
            if stocks.size and np.all(np.diff(stocks) == 1):
                raw = raw[:, stocks[0]:stocks[-1]+1]
            else:
                raw = raw[:, stocks]
            logical_columns = np.asarray(columns, dtype=np.int32) + base_width
            if self.native_pack is not None:
                if raw.shape[-1] and raw.strides[-1] != raw.itemsize:
                    raw = np.ascontiguousarray(raw)
                return raw, logical_columns, selected
            return _SparseRectangle.from_source(raw, logical_columns, selected)

        individual = []
        if self.decode_pool is not None and len(shards) > 1:
            def decode_shard(shard):
                data, compressed_bytes = source._cache._decode_verified(shard[0])
                return process_shard(shard, data), compressed_bytes

            # Each worker owns only its decoded tile. Admit the compact
            # coordinates in source order and update counters on this thread.
            for rectangle, compressed_bytes in self.decode_pool.map(decode_shard, shards):
                individual.append(rectangle)
                source._cache.misses += 1
                source._cache.bytes_read += compressed_bytes
        else:
            for shard in shards:
                cache_id = shard[0]
                individual.append(process_shard(shard, source._cache.get(cache_id)))
                # The compact coordinates already own their source values.
                old = source._cache.cache.pop(cache_id, None)
                if old is not None:
                    source._cache.bytes -= old.nbytes
        if self.native_pack is not None:
            if base_values.shape[-1] and base_values.strides[-1] != base_values.itemsize:
                base_values = np.ascontiguousarray(base_values)
            result = self.native_pack(base_values, individual, common, features=features)
        else:
            result = self._assemble_rectangles(base, individual, common, count, symbols, features)
        limit = self.raw_budget_bytes
        if raw_cache is not None:
            size = sum(array.nbytes for array in result)
            entries = raw_cache["entries"]
            if size <= limit:
                while entries and raw_cache["bytes"] + size > limit:
                    _, removed = entries.popitem(last=False)
                    raw_cache["bytes"] -= sum(array.nbytes for array in removed)
                for array in result:
                    array.flags.writeable = False
                entries[key] = result
                raw_cache["bytes"] += size
        return result

    @staticmethod
    def _assemble_rectangles(base, individual, common, count, symbols, features):
        # The three bands already follow the full logical column order.
        individual_counts = np.zeros((count, symbols), dtype=np.int32)
        claimed = np.zeros(symbols, dtype=np.bool_)
        for rectangle in individual:
            if claimed[rectangle.positions].any():
                raise ValueError("sparse storage rectangles overlap logical cells")
            claimed[rectangle.positions] = True
            individual_counts[:, rectangle.positions] = rectangle.counts
        if not claimed.all():
            raise ValueError("sparse storage rectangles omit source symbols")
        counts = base.counts + individual_counts + common.counts
        nnz = sum(rectangle.values.size for rectangle in (base, *individual, common))
        if nnz > np.iinfo(np.int32).max or np.any(counts > features):
            raise ValueError("sparse storage exceeds its CSR coordinate bounds")
        crow = np.empty(counts.size + 1, dtype=np.int32)
        crow[0] = 0
        np.cumsum(counts.ravel(), dtype=np.int32, out=crow[1:])
        if crow[-1] != nnz:
            raise ValueError("sparse storage row counts differ from their source")
        columns = np.empty(nnz, dtype=np.int32)
        values = np.empty(nnz, dtype=np.float32)
        offsets = crow[:-1].reshape(count, symbols)
        base.write(offsets, columns, values)
        offsets = offsets + base.counts
        for rectangle in individual:
            rectangle.write(offsets, columns, values)
        common.write(offsets + individual_counts, columns, values)
        return crow, columns, values

    def _remember_host(self, block_id, arrays):
        """Own already verified bytes across GPU eviction; never cache learned state."""
        required = sum(array.nbytes for array in arrays.values())
        if self.compact_host_columns:
            required -= arrays['columns'].size * (arrays['columns'].itemsize - np.dtype(np.int16).itemsize)
        if not self.host_budget_bytes or required > self.host_budget_bytes:
            self.host_capacity_skips += bool(self.host_budget_bytes)
            return arrays
        while self.host_entries and self.host_bytes + required > self.host_budget_bytes:
            _, old = self.host_entries.popitem(last=False)
            self.host_bytes -= sum(old[name].nbytes for name in _CSR_FIELDS)
        owned = self._own_host_arrays(arrays)
        self.host_entries[block_id] = owned
        self.host_bytes += required
        return owned

    @staticmethod
    def _scalar_views(packet, ptr_len, entries):
        cut = ptr_len + entries
        return packet[:ptr_len].view(torch.int32), packet[ptr_len:cut], packet[cut:]

    def _own_host_arrays(self, arrays):
        owned = {}
        with torch.inference_mode(False), torch.no_grad():
            if self.packed_host_transfer:
                ptr_len, entries, rows = (arrays[key].size for key in ('crow', 'values', 'zero_value'))
                packet = torch.empty(ptr_len + entries + rows, dtype=torch.float32, device='cpu', pin_memory=True)
                views = self._scalar_views(packet, ptr_len, entries)
                owned.update(zip(('crow', 'values', 'zero_value'), views, strict=True))
                owned['packet'] = packet
            for name in _CSR_FIELDS:
                array = arrays[name]
                compact = name == 'columns' and self.compact_host_columns
                dtype = (torch.int16 if compact else torch.int32) if name in {'crow', 'columns'} else torch.float32
                value = owned.get(name)
                if value is None:
                    value = torch.empty(array.shape, dtype=dtype, device='cpu', pin_memory=self.device.type == 'cuda')
                # Read-only mmap arrays are copied into independent storage only
                # after their hashes/invariants passed; avoid a pageable copy and
                # a new pin allocation on every GPU-cache miss.
                # Verified matrix coordinates are always in [0, features).
                np.copyto(value.numpy(), array, casting='unsafe' if compact else 'no')
                owned[name] = value
        return owned

    def _trim_device_cache(self, limit_bytes, *, chronological):
        while self.entries and self.bytes > limit_bytes:
            if self.device_cache_policy == 'lfu' and not chronological:
                # Scan-like train/validation/test access can evict the whole
                # cyclic working set under LRU. Protect repeatedly reused
                # immutable rows; ties retain the existing oldest-first rule.
                victim = min(self.entries, key=lambda key: self.access_counts.get(key, 0))
                old = self.entries.pop(victim)
            else:
                _, old = self.entries.popitem(last=False)
            self.bytes -= old.nbytes
            self.device_evictions += 1
            self.device_evicted_bytes += old.nbytes

    def _upload(self, start, stop, symbols, features, crow, columns, prepared, zero_value, *, origin,
                streaming=False, packet=None):
        if self.packed_host_transfer and packet is None and not torch.is_tensor(crow):
            host = self._own_host_arrays(dict(crow=crow, columns=columns, values=prepared, zero_value=zero_value))
            crow, columns, prepared, zero_value = (host[name] for name in _CSR_FIELDS)
            packet = host['packet']
        if self.compact_host_columns and not torch.is_tensor(columns):
            # The one-shot chronological scan also submits compact indices,
            # without admitting long test-only blocks to the pinned cache.
            columns = columns.astype(np.int16, copy=False)
        payload = crow.nbytes + columns.nbytes + prepared.nbytes + zero_value.nbytes
        elements = columns.numel() if torch.is_tensor(columns) else columns.size
        required = payload - columns.nbytes + elements * np.dtype(np.int32).itemsize
        if required > self.budget_bytes:
            raise MemoryError("one immutable sparse date block exceeds the GPU cache budget")
        # A chronological one-shot replay only benefits from near-term overlap.
        # One large admitted physical block can still pass through by itself.
        budget = (min(self.budget_bytes, max(required, _STREAMING_DEVICE_CACHE_BYTES))
                  if streaming else self.budget_bytes)
        self._trim_device_cache(budget - required, chronological=streaming)

        def upload(array, *, dtype=None):
            # Evaluation may be the first consumer of a physical date block.
            # Resident constants must remain usable by a later training adjoint.
            with torch.inference_mode(False), torch.no_grad():
                if torch.is_tensor(array):
                    host = array
                else:
                    if not array.flags.writeable:
                        array = np.array(array, copy=True)
                    host = torch.from_numpy(array)
                    if self.device.type == "cuda":
                        host = host.pin_memory()
                return host.to(device=self.device, dtype=dtype, non_blocking=self.device.type == "cuda")

        # Slices start and stop at session boundaries. Keep just those offsets
        # so a resident block does not retain its full pinned upload storage.
        offsets = (crow.numpy() if torch.is_tensor(crow) else crow)[::symbols].copy()
        if packet is None:
            device_crow, device_columns = upload(crow), upload(columns, dtype=torch.int32)
            device_values, device_zero = upload(prepared), upload(zero_value)
        else:
            with torch.inference_mode(False), torch.no_grad():
                device_crow, device_values, device_zero = self._scalar_views(upload(packet), len(crow), len(prepared))
            device_columns = upload(columns, dtype=torch.int32)
        entry = _SparseBlock(start, stop, symbols, features, offsets,
            device_crow, device_columns, device_values, device_zero)
        self.bytes += entry.nbytes
        self.host_payload_bytes += payload
        print(f"[sparse-source] dates={start}:{stop} nnz={len(prepared)} origin={origin} "
              f"logical_cells={(stop-start)*symbols*features} resident_bytes={self.bytes} payload_bytes={payload} "
              f"contract={SPARSE_ROW_CONTRACT}", flush=True)
        return entry

    def slices(self, rows, *, streaming=False):
        """Chronological source rows, including the canonical repeated tail."""
        rows = np.asarray(rows, dtype=np.int64)
        if rows.ndim != 1 or not rows.size or np.any(rows < 0) or np.any(rows >= self.source.shape[0]):
            raise ValueError("sparse input requires valid nonempty source rows")
        # Split at repeated/reordered dates as well as physical date boundaries.
        blocks = np.searchsorted(self.source._starts,
                                 rows + self.source._row_offset, side="right") - 1
        if streaming:
            # Keep a requested oversized block if it is already the active
            # working set. Retire unrelated training blocks before growing it.
            active_bytes = max((self.entries[key].nbytes for key in np.unique(blocks)
                                if key in self.entries), default=0)
            self._trim_device_cache(max(active_bytes, _STREAMING_DEVICE_CACHE_BYTES), chronological=True)
        cuts = [0, *(np.flatnonzero((np.diff(rows) != 1) | (np.diff(blocks) != 0))+1), len(rows)]
        for a, b in zip(cuts[:-1], cuts[1:], strict=True):
            block_id = int(blocks[a])
            self.access_counts[block_id] = self.access_counts.get(block_id, 0) + 1
            entry = self.entries.pop(block_id, None)
            if entry is None:
                self.misses += 1
                entry = self._build(block_id, streaming=streaming)
            else:
                self.hits += 1
            self.entries[block_id] = entry
            yield entry.slice_rows(int(rows[a]), int(rows[b-1])+1)

