"""Invocation-local SHA reuse for stable ordinary paper-input files.

Nothing is persisted. Managed journals always use their canonical reader;
ordinary-file reuse is fenced by inode, size, mtime, ctime and link count.
The canonical promoter still rechecks every input under its writer locks.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import hashlib
from pathlib import Path
import stat

from stockagent.live.paper_journal import managed, open_paper_journal

_ACTIVE = ContextVar("paper_validation_hash_scope", default=None)
_MAX_ENTRIES = 4096


def _generation(path):
    if path.is_symlink() or managed(path):
        return None
    value = path.stat()
    if not stat.S_ISREG(value.st_mode):
        return None
    return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns,
            value.st_ctime_ns, value.st_nlink)


@contextmanager
def validation_hash_scope():
    """One promoter invocation only; never authorize a later attempt."""
    token = _ACTIVE.set({"digests": {}, "prefixes": {}})
    try:
        yield
    finally:
        _ACTIVE.reset(token)


def register_validation_prefix(path, count):
    scope = _ACTIVE.get()
    if scope is not None and type(count) is int and count >= 0:
        path = str(Path(path).absolute())
        scope["prefixes"].setdefault(path, set()).add(count)


def _remember(scope, key, digest):
    values = scope["digests"]
    if key not in values and len(values) >= _MAX_ENTRIES:
        # Retain the large histories whose re-read would lengthen cutover.
        smallest = min(values, key=lambda item: item[1][2])
        if smallest[1][2] > key[1][2]:
            return
        values.pop(smallest)
    values[key] = digest


def paper_input_sha256(path, count=None, *, offset=0):
    path = Path(path)
    scope = _ACTIVE.get()
    before = _generation(path) if scope is not None else None
    identity = str(path.absolute())
    key = (identity, before, count, offset)
    if before is not None and key in scope["digests"]:
        if _generation(path) == before:
            return scope["digests"][key]
        raise RuntimeError(f"paper validation input changed during cached read: {path}")
    limits = (sorted(value for value in scope["prefixes"].get(identity, ())
                     if value <= before[2])
              if before is not None and count is None and offset == 0 else [])
    digest, captured, consumed, index = hashlib.sha256(), {}, 0, 0
    if limits and limits[0] == 0:
        captured[0] = digest.hexdigest()
        index = 1
    with open_paper_journal(path) as stream:
        stream.seek(offset)
        remaining = count
        while remaining is None or remaining > 0:
            size = 1024**2 if remaining is None else min(1024**2, remaining)
            if index < len(limits):
                size = min(size, limits[index] - consumed)
            block = stream.read(size)
            if not block:
                if remaining:
                    raise ValueError(f"truncated retained ledger: {path}")
                break
            digest.update(block)
            consumed += len(block)
            if remaining is not None:
                remaining -= len(block)
            if index < len(limits) and consumed == limits[index]:
                captured[limits[index]] = digest.copy().hexdigest()
                index += 1
    result = digest.hexdigest()
    if before is not None:
        if _generation(path) != before:
            raise RuntimeError(f"paper validation input changed while hashing: {path}")
        _remember(scope, key, result)
        for limit, value in captured.items():
            _remember(scope, (identity, before, limit, 0), value)
    return result
