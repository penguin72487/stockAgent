"""Exact native row normalization for a verified full-schema CSR tile."""
from __future__ import annotations

import ctypes
from functools import lru_cache
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile

import numpy as np


_SOURCE = r"""
#include <math.h>
#include <stdint.h>

const char *stockagent_csr_affine_identity(void) {
    return STOCKAGENT_SOURCE_SHA256;
}

int stockagent_csr_affine(
    const int32_t *crow, const int32_t *columns, const float *values,
    const float *scale, const uint8_t *active, int32_t rows, int32_t features,
    double eps, int normalize, int layernorm, int sanitize, int workers,
    float *prepared, float *zero)
{
    int bad = 0;
    #pragma omp parallel for schedule(static) num_threads(workers) reduction(|:bad)
    for (int32_t row = 0; row < rows; row++) {
        int32_t start = crow[row], end = crow[row + 1];
        double first = 0;
        for (int32_t position = start; position < end; position++) {
            float value = values[position];
            if (sanitize && !isfinite(value)) value = 0;
            if (normalize) {
                const int32_t col = columns[position];
                value = value / scale[col] * (float)active[col];
            }
            bad |= !isfinite(value);
            prepared[position] = value;
            double widened = (double)value;
            first += layernorm ? widened : widened * widened;
        }
        double mean = layernorm ? first / (double)features : 0;
        double second = first;
        if (layernorm) {
            second = 0;
            for (int32_t position = start; position < end; position++) {
                double centered = (double)prepared[position] - mean;
                second += centered * centered;
            }
            second += (double)(features - (end - start)) * mean * mean;
        }
        double inverse = 1.0 / sqrt(second / (double)features + eps);
        int fully_stored = (end - start == features);
        zero[row] = layernorm && !fully_stored ? (float)(-mean * inverse) : 0.f;
        for (int32_t position = start; position < end; position++) {
            double value = (double)prepared[position];
            if (layernorm && fully_stored) value -= mean;
            prepared[position] = (float)(value * inverse);
        }
    }
    return bad;
}
"""
_SOURCE_SHA256 = hashlib.sha256(_SOURCE.encode()).hexdigest()

_PACK_SOURCE = r"""
#include <string.h>

struct tile {
    const float *values;
    const int32_t *columns;
    int64_t date_stride, symbol_stride;
    int32_t width;
};

const char *stockagent_csr_pack_identity(void) {
    return STOCKAGENT_PACK_SHA256;
}

static inline int present(const float *value) {
    uint32_t bits;
    memcpy(&bits, value, sizeof(bits));
    return bits != 0;
}

static inline const float *tile_row(const struct tile *tile, int32_t day, int32_t symbol) {
    if (tile->width == 0) return tile->values;
    return tile->values + day * tile->date_stride + symbol * tile->symbol_stride;
}

static inline int32_t count_row(const float *row, int32_t width) {
    int32_t count = 0;
    for (int32_t i = 0; i < width; ++i) count += present(row + i);
    return count;
}

static inline int32_t write_row(const struct tile *tile, const float *row,
                               int32_t *columns, float *values) {
    int32_t count = 0;
    for (int32_t i = 0; i < tile->width; ++i) {
        if (!present(row + i)) continue;
        columns[count] = tile->columns ? tile->columns[i] : i;
        memcpy(values + count, row + i, sizeof(float));
        ++count;
    }
    return count;
}

void stockagent_csr_pack_count(
    const struct tile *base, const struct tile *tiles, const int32_t *which,
    const int32_t *local, const int32_t *common_crow, int32_t rows, int32_t symbols,
    int workers, int32_t *counts)
{
    #pragma omp parallel for schedule(static) num_threads(workers)
    for (int32_t row = 0; row < rows; ++row) {
        int32_t day = row / symbols, symbol = row % symbols;
        const struct tile *tile = tiles + which[symbol];
        counts[row] = count_row(tile_row(base, day, symbol), base->width)
                    + count_row(tile_row(tile, day, local[symbol]), tile->width)
                    + common_crow[day + 1] - common_crow[day];
    }
}

void stockagent_csr_pack_write(
    const struct tile *base, const struct tile *tiles, const int32_t *which,
    const int32_t *local, const int32_t *common_crow, const int32_t *common_columns,
    const float *common_values, int32_t rows, int32_t symbols, int workers,
    const int32_t *crow, int32_t *columns, float *values)
{
    #pragma omp parallel for schedule(static) num_threads(workers)
    for (int32_t row = 0; row < rows; ++row) {
        if (crow[row] == crow[row + 1]) continue;
        int32_t day = row / symbols, symbol = row % symbols;
        const struct tile *tile = tiles + which[symbol];
        int32_t start = crow[row];
        start += write_row(base, tile_row(base, day, symbol), columns + start, values + start);
        start += write_row(tile, tile_row(tile, day, local[symbol]), columns + start, values + start);
        int32_t common_start = common_crow[day], count = common_crow[day + 1] - common_start;
        if (count) {
            memcpy(columns + start, common_columns + common_start, count * sizeof(int32_t));
            memcpy(values + start, common_values + common_start, count * sizeof(float));
        }
    }
}
"""
_PACK_SHA256 = hashlib.sha256(_PACK_SOURCE.encode()).hexdigest()


def build_sparse_affine_library(output: Path) -> str:
    """Build once in the measured release, before starting any DDP ranks."""
    output = Path(output)
    with tempfile.TemporaryDirectory(dir=output.parent) as folder:
        src = Path(folder) / "affine.c"
        library = Path(folder) / "affine.so"
        src.write_text(_SOURCE + _PACK_SOURCE)
        subprocess.run(
            ["cc", "-std=c17", "-O3", "-fPIC", "-shared", "-fopenmp", "-ffp-contract=off",
             f'-DSTOCKAGENT_SOURCE_SHA256="{_SOURCE_SHA256}"',
             f'-DSTOCKAGENT_PACK_SHA256="{_PACK_SHA256}"',
             str(src), "-lm", "-o", str(library)],
            check=True,
        )
        digest = hashlib.sha256(library.read_bytes()).hexdigest()
        _load_native(str(library), digest)
        os.replace(library, output)
        return digest


@lru_cache(maxsize=4)
def _verified_library(path: str, sha256: str):
    library = Path(path).resolve(strict=True)
    if hashlib.sha256(library.read_bytes()).hexdigest() != sha256:
        raise ValueError("sparse affine library differs from its measured binary")
    return ctypes.CDLL(str(library))


@lru_cache(maxsize=4)
def _load_native(path: str, sha256: str):
    native = _verified_library(path, sha256)
    identity = native.stockagent_csr_affine_identity
    identity.restype = ctypes.c_char_p
    if identity().decode() != _SOURCE_SHA256:
        raise ValueError("sparse affine library differs from its release source")
    normalize = native.stockagent_csr_affine
    pointer = ctypes.c_void_p
    integer = ctypes.c_int
    normalize.argtypes = (
        pointer, pointer, pointer, pointer, pointer, integer, integer,
        ctypes.c_double, integer, integer, integer, integer, pointer, pointer,
    )
    normalize.restype = integer
    return normalize


def native_sparse_affine(path: str, sha256: str, workers: int):
    if workers < 1:
        raise ValueError("sparse affine worker count must be positive")
    normalize = _load_native(path, sha256)

    def prepare(crow, columns, values, scale, active, *, eps, normalize_rms, layernorm, sanitize):
        # The CSR source has already checked canonical row bounds and dtype.
        # Require contiguous storage at the pointer boundary, including cached
        # and read-only panels, so views cannot silently reinterpret bytes.
        arrays = (crow, columns, values, scale, active)
        dtypes = (np.int32, np.int32, np.float32, np.float32, np.bool_)
        if any(a.dtype != dtype or a.ndim != 1 or not a.flags.c_contiguous
               for a, dtype in zip(arrays, dtypes, strict=True)):
            raise ValueError("native sparse affine requires contiguous typed arrays")
        prepared = np.empty_like(values)
        zero = np.empty(crow.size - 1, dtype=np.float32)
        addresses = [array.ctypes.data for array in arrays]
        if normalize(*addresses, zero.size, scale.size, eps, normalize_rms, layernorm,
                     sanitize, workers, prepared.ctypes.data, zero.ctypes.data):
            raise ValueError("sparse source preprocessing produced nonfinite inputs")
        return prepared, zero

    return prepare


class _Tile(ctypes.Structure):
    _fields_ = [
        ("values", ctypes.c_void_p),
        ("columns", ctypes.c_void_p),
        ("date_stride", ctypes.c_int64),
        ("symbol_stride", ctypes.c_int64),
        ("width", ctypes.c_int32),
    ]

    @classmethod
    def view(cls, data, columns=None):
        if (data.ndim != 3 or data.dtype != np.float32
                or (data.shape[-1] and data.strides[-1] != data.itemsize)
                or any(stride % data.itemsize for stride in data.strides)):
            raise ValueError("sparse assembly requires FP32 tiles with contiguous feature rows")
        return cls(data.ctypes.data, None if columns is None else columns.ctypes.data,
                   data.strides[0] // data.itemsize, data.strides[1] // data.itemsize,
                   data.shape[-1])


def native_sparse_pack(path: str, sha256: str, workers: int):
    if workers < 1:
        raise ValueError("sparse assembly worker count must be positive")
    native = _verified_library(path, sha256)
    identity = native.stockagent_csr_pack_identity
    identity.restype = ctypes.c_char_p
    if identity().decode() != _PACK_SHA256:
        raise ValueError("sparse assembly library differs from its release source")
    count_rows = native.stockagent_csr_pack_count
    write_rows = native.stockagent_csr_pack_write
    ptr, integer = ctypes.c_void_p, ctypes.c_int
    prefix = (ctypes.POINTER(_Tile), ctypes.POINTER(_Tile), ptr, ptr, ptr)
    count_rows.argtypes = (*prefix, integer, integer, integer, ptr)
    write_rows.argtypes = (*prefix, ptr, ptr, integer, integer, integer, ptr, ptr, ptr)
    count_rows.restype = write_rows.restype = None

    def assemble(base, shards, common, *, features):
        dates, symbols, base_width = base.shape
        rows = dates * symbols
        bound = np.iinfo(np.int32).max
        if not 0 < rows <= bound or not 0 < features <= bound // 2:
            raise ValueError("sparse assembly exceeds its index bounds")
        which = np.full(symbols, -1, dtype=np.int32)
        local = np.empty(symbols, dtype=np.int32)
        tiles = (_Tile * len(shards))()
        for number, (data, columns, positions) in enumerate(shards):
            if (data.shape != (dates, len(positions), len(columns))
                    or columns.dtype != np.int32 or not columns.flags.c_contiguous
                    or np.any(columns < base_width) or np.any(columns >= features)
                    or np.any(columns[1:] <= columns[:-1])):
                raise ValueError("sparse assembly tile differs from its verified layout")
            if (np.any(positions < 0) or np.any(positions >= symbols)
                    or np.any(positions[1:] <= positions[:-1]) or np.any(which[positions] >= 0)):
                raise ValueError("sparse storage rectangles overlap or escape their logical cells")
            which[positions] = number
            local[positions] = np.arange(len(positions), dtype=np.int32)
            tiles[number] = _Tile.view(data, columns)
        if np.any(which < 0):
            raise ValueError("sparse storage rectangles omit source symbols")
        common_crow = np.empty(dates + 1, dtype=np.int32)
        common_crow[0] = 0
        np.cumsum(common.counts, dtype=np.int32, out=common_crow[1:])
        counts = np.empty(rows, dtype=np.int32)
        args = (ctypes.byref(_Tile.view(base)), tiles, which.ctypes.data, local.ctypes.data,
                common_crow.ctypes.data)
        count_rows(*args, rows, symbols, workers, counts.ctypes.data)
        nnz = int(counts.sum(dtype=np.int64))
        if nnz > bound or np.any(counts > features):
            raise ValueError("sparse storage exceeds its CSR coordinate bounds")
        crow = np.empty(rows + 1, dtype=np.int32)
        crow[0] = 0
        np.cumsum(counts, dtype=np.int32, out=crow[1:])
        columns = np.empty(nnz, dtype=np.int32)
        values = np.empty(nnz, dtype=np.float32)
        write_rows(*args, common.columns.ctypes.data, common.values.ctypes.data,
                   rows, symbols, workers, crow.ctypes.data, columns.ctypes.data,
                   values.ctypes.data)
        return crow, columns, values

    return assemble
