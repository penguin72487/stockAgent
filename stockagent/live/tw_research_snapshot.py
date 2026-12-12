"""Bounded reuse of a fully authenticated, reader-local Parquet generation.

The same screen fans out columns, raw rows and profiles. Their logical path is
not a cache identity on its own: the canonical snapshot must recheck the
selected pointer and every immutable file signature before and after each use.
No array, file copy, trade state or persistent verification is fabricated.
"""
from collections import OrderedDict
from contextlib import contextmanager
from pathlib import Path
from threading import Lock


_LOCK = Lock()
_SOURCE_LOCKS = tuple(Lock() for _ in range(31))
_PROOFS = OrderedDict()
_BYTES = 0
_LIMIT = 40 * 1024**2


def _existing(key):
    with _LOCK:
        proof = _PROOFS.get(key)
        if proof is not None:
            _PROOFS.move_to_end(key)
    return proof


def _remove(key, value):
    global _BYTES
    with _LOCK:
        current = _PROOFS.get(key)
        if current is not None and current[0] is value:
            _BYTES -= _PROOFS.pop(key)[1]


def _remember(key, proof, size):
    global _BYTES
    with _LOCK:
        while _PROOFS and (_BYTES + size > _LIMIT or len(_PROOFS) >= 48):
            _BYTES -= _PROOFS.popitem(last=False)[1][1]
        _PROOFS[key] = (proof, size)
        _BYTES += size


@contextmanager
def verified_research_snapshot(path):
    from stockagent.data.partitioned_parquet import ParquetSource

    path = Path(path).absolute()
    lock = _SOURCE_LOCKS[hash(path) % len(_SOURCE_LOCKS)]
    with lock:
        cached = _existing(path)
        if cached is not None:
            proof = cached[0]
            try:
                proof.verify()
            except (OSError, ValueError):
                _remove(path, proof)
                cached = None
        if cached is None:
            proof = ParquetSource(path)
            if proof.manifest is not None:
                # Metadata is cheap compared with source data. Still cap it by
                # both count and estimated memory, not by arbitrary TTL.
                size = 8192 + sum(3 * f.serialized_size + 512 for f in proof.member_footers)
                if size <= _LIMIT:
                    _remember(path, proof, size)
    yield proof
    with lock:
        try:
            proof.verify()
        except (OSError, ValueError):
            _remove(path, proof)
            raise
