"""Verified node-local derivatives of immutable normalized CSR observations."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import shutil
import time
import uuid

import numpy as np

from downloader.artifact_io import atomic_write_json
from stockagent.data.panel_cache import _cache_writer_lock
from stockagent.storage_layout import admit_output

NORMALIZED_CSR_DISK_ABI = "source_and_fold_normalizer_bound_csr_arrays_v1"
_NAMES = ("crow", "columns", "values", "zero_value")


def _sha256(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def _read_verified_array(directory, name, proof):
    path = (directory / proof["path"]).resolve(strict=True)
    if not path.is_relative_to(directory):
        raise ValueError("normalized CSR cache array escaped its block")
    before = path.stat()
    if before.st_size != proof["size"] or _sha256(path) != proof["sha256"]:
        raise ValueError(f"normalized CSR cache content changed: {name}")
    array = np.load(path, mmap_mode="r", allow_pickle=False)
    after = path.stat()
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
        raise ValueError(f"normalized CSR cache changed during read: {name}")
    if list(array.shape) != proof["shape"] or array.dtype.str != proof["dtype"]:
        raise ValueError(f"normalized CSR cache array ABI changed: {name}")
    return array


class NormalizedCSRDiskCache:
    def __init__(self, root, identity):
        self.identity = dict(contract=NORMALIZED_CSR_DISK_ABI,
                             numpy_version=np.__version__, **identity)
        digest = hashlib.sha256(json.dumps(self.identity, sort_keys=True,
            separators=(",", ":"), allow_nan=False).encode()).hexdigest()
        self.root = admit_output(Path(root), "cache") / digest
        verify_threads = int(os.environ.get("STOCKAGENT_SPARSE_CSR_VERIFY_THREADS", "1"))
        if not 1 <= verify_threads <= len(_NAMES):
            raise ValueError("normalized CSR verification threads must be within 1..4")
        self._verify_pool = (ThreadPoolExecutor(max_workers=verify_threads, thread_name_prefix="csr-verify")
                             if verify_threads > 1 else None)
        self.stats = dict(hits=0, misses=0, writes=0, rejected=0,
                          verified_bytes=0, capacity_skips=0, read_s=0., write_s=0.)

    def _read(self, directory, expected):
        ready = directory / "READY.json"
        if not ready.is_file():
            return None
        manifest = json.loads(ready.read_text())
        if manifest["identity"] != self.identity or manifest["block"] != expected:
            raise ValueError("normalized CSR cache identity changed")
        directory = directory.resolve()
        proofs = [manifest["arrays"][name] for name in _NAMES]
        if self._verify_pool is None:
            arrays = [_read_verified_array(directory, name, proof) for name, proof in zip(_NAMES, proofs)]
        else:
            arrays = list(self._verify_pool.map(_read_verified_array, (directory,) * len(_NAMES), _NAMES, proofs))
        result = dict(zip(_NAMES, arrays))
        self.stats["verified_bytes"] += sum(proof["size"] for proof in proofs)
        crow, columns, values, zero = (result[n] for n in _NAMES)
        rows, features = expected["shape"]
        if (crow.dtype != np.int32 or columns.dtype != np.int32
                or values.dtype != np.float32 or zero.dtype != np.float32
                or crow.shape != (rows + 1,) or zero.shape != (rows,)
                or columns.ndim != 1 or values.shape != columns.shape
                or crow[0] != 0 or crow[-1] != len(values)
                or np.any(np.diff(crow) < 0) or np.any(columns < 0)
                or np.any(columns >= features) or not np.isfinite(values).all()
                or not np.isfinite(zero).all()):
            raise ValueError("normalized CSR cache invariants failed")
        return result

    def load(self, block):
        started = time.perf_counter()
        directory = self.root / f"block_{block['id']:05d}"
        try:
            result = self._read(directory, block)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            # Retain the old generation and its rejection; rebuilding this
            # derivative never deletes a source observation or previous run.
            directory.mkdir(parents=True, exist_ok=True)
            atomic_write_json(directory / f"rejected-{uuid.uuid4().hex}.json",
                              dict(block=block, reason=f"{type(exc).__name__}: {exc}",
                                   observed_ready=(directory/'READY.json').read_text(errors='replace')))
            self.stats["rejected"] += 1
            result = None
        self.stats["hits" if result is not None else "misses"] += 1
        self.stats["read_s"] += time.perf_counter() - started
        return result

    def save(self, block, arrays):
        started = time.perf_counter()
        directory = self.root / f"block_{block['id']:05d}"
        directory.mkdir(parents=True, exist_ok=True)
        with _cache_writer_lock(directory):
            try:
                present = self._read(directory, block)
            except (OSError, ValueError, KeyError, TypeError):
                present = None
            if present is None:
                payload_bytes = sum(a.nbytes for a in arrays.values())
                if shutil.disk_usage(directory).free < payload_bytes + 10 * 1024**3:
                    self.stats["capacity_skips"] += 1
                    self.stats["write_s"] += time.perf_counter() - started
                    return
                generation = directory / f"generation-{uuid.uuid4().hex}"
                generation.mkdir()
                proofs = {}
                for name in _NAMES:
                    array = arrays[name]
                    path = generation / f"{name}.npy"
                    np.save(path, array, allow_pickle=False)
                    proofs[name] = dict(path=str(path.relative_to(directory)),
                        size=path.stat().st_size, sha256=_sha256(path),
                        shape=list(array.shape), dtype=array.dtype.str)
                atomic_write_json(directory / "READY.json", dict(
                    identity=self.identity, block=block, arrays=proofs))
                self.stats["writes"] += 1
        self.stats["write_s"] += time.perf_counter() - started
