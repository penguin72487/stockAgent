"""Lossless, bounded-size attempt journal for opening source repair.

The current full receipt remains unchanged.  Only the append-only timing log
replaces a repeated official universe with a verified content-addressed object.
Older inline rows remain readable, and every compact row can be expanded back
to the same JSON values without consulting a mutable latest receipt.
"""
from __future__ import annotations

import hashlib
import json
import os
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping

from downloader.artifact_io import atomic_write_bytes

try:
    import msgspec as _native_json
except ImportError:  # The service remains usable without the analytics extra.
    _native_json = None


CONTRACT = "opening_repair_universe_reference_v1"
SOURCE_CONTRACT = "tw_official_current_regular_stock_etf_universe_v3"
REFERENCE_KEY = "official_trading_universe_ref"
OBJECT_DIRECTORY = "opening_source_repair_universe"


def _encoded_universe(universe: Mapping[str, Any]) -> bytes:
    if _native_json is not None:
        return _native_json.json.encode(universe, order="sorted")
    return json.dumps(
        universe, ensure_ascii=False, allow_nan=False, sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


@lru_cache(maxsize=128)
def _verified_object(path: str, generation: tuple[int, int, int, int], encoded: bytes) -> bool:
    # Re-read once per inode/generation, not once per observer attempt.  If a
    # file changes, the stat key changes and its full bytes are checked again.
    return Path(path).read_bytes() == encoded


def _universe_reference(state_dir: Path, universe: Mapping[str, Any]) -> dict[str, Any]:
    encoded = _encoded_universe(universe)
    digest = hashlib.sha256(encoded).hexdigest()
    object_path = state_dir / OBJECT_DIRECTORY / f"{digest}.json"
    if object_path.exists():
        # A name alone is not evidence that a previous writer completed.  A
        # truncated/corrupt object must never silently make history unreadable.
        info = object_path.stat()
        generation = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
        if info.st_size != len(encoded) or not _verified_object(str(object_path), generation, encoded):
            raise ValueError("opening repair universe object differs from its address")
    else:
        atomic_write_bytes(object_path, encoded, durable=True, mode=0o600)
    return {"contract": CONTRACT, "sha256": digest, "bytes": len(encoded)}


def append_attempt(path: Path, payload: Mapping[str, Any]) -> dict[str, Any]:
    """Append one durable observation; fall back to an inline full row on object failure."""
    path = Path(path)
    row = dict(payload)
    universe = row.get("official_trading_universe")
    # The native codec was measured faster on the actual official-stock scope.
    # An environment without it uses the original full-row ABI rather than a
    # slower stdlib-based reference writer.
    if (_native_json is not None and isinstance(universe, dict)
            and universe.get("contract") == SOURCE_CONTRACT):
        try:
            reference = _universe_reference(path.parent, universe)
        except (OSError, ValueError, TypeError) as exc:
            # The latest full receipt was already committed by the caller.
            # Keep this historical observation complete even if object storage
            # fails; the error type stays visible to operations.
            row["universe_reference_fallback_error"] = type(exc).__name__
        else:
            row.pop("official_trading_universe")
            row[REFERENCE_KEY] = reference
    line = json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    with path.open("a", encoding="utf-8") as handle:
        handle.write(line + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    return row


def expand_attempt(state_dir: Path, row: Mapping[str, Any]) -> dict[str, Any]:
    """Independently verify and restore old inline or new referenced observations."""
    expanded = dict(row)
    reference = expanded.pop(REFERENCE_KEY, None)
    if reference is None:
        return expanded
    if "official_trading_universe" in expanded or not isinstance(reference, dict):
        raise ValueError("ambiguous opening repair universe reference")
    digest = reference.get("sha256")
    if (reference.get("contract") != CONTRACT or not isinstance(digest, str)
            or len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest)
            or type(reference.get("bytes")) is not int or reference["bytes"] < 0):
        raise ValueError("invalid opening repair universe reference")
    encoded = (Path(state_dir) / OBJECT_DIRECTORY / f"{digest}.json").read_bytes()
    if len(encoded) != reference["bytes"] or hashlib.sha256(encoded).hexdigest() != digest:
        raise ValueError("opening repair universe object failed integrity check")
    universe = json.loads(encoded)
    if not isinstance(universe, dict):
        raise ValueError("opening repair universe object is not a JSON object")
    expanded["official_trading_universe"] = universe
    return expanded
