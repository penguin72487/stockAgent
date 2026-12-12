"""Atomic, bounded current-close ranks; one independently checked row per stock."""

import hashlib
import math
import os
from pathlib import Path
import re
import stat
import struct
from functools import lru_cache

from .score_attribution_store import generation, read_object, revision_directory, write_private_json

CONTRACT = "tw_score_native_rank_pack_v1"
PATH_ABI = "two_order_native_time_feature_replacement_v1"
_INDEX_LIMIT = 2 * 1024**2
_DATA_LIMIT = 128 * 1024**2
_SHA = re.compile(r"[0-9a-f]{64}")


def _paths(root, market, day, key):
    revision_directory(root, market, day, key)
    owner = root / "native_path_work" / market
    if owner.resolve() != owner:
        raise ValueError("redirected rank-pack root")
    return owner / "latest_close.f64", owner / "latest_close.json"


def publish_rank_pack(root: Path, job, reference, targets, expected, matrix):
    import numpy as np
    from downloader.artifact_io import atomic_write_bytes

    m, d, k = (job[q] for q in ("market", "day", "key"))
    payload, path = _paths(root, m, d, k)
    dates, features = len(job["window_dates"]), len(job["features"])
    if (not targets or len(set(targets)) != len(targets)
            or matrix.shape != (len(targets), dates, features)
            or matrix.dtype != np.float64 or not np.isfinite(matrix).all()
            or not 1 <= matrix.nbytes <= _DATA_LIMIT):
        raise ValueError("invalid complete individual rank matrix")
    data = np.ascontiguousarray(matrix, dtype="<f8")
    rows = {job["symbols"][col]: [i, float(expected[col]), hashlib.sha256(data[i]).hexdigest()]
            for i, col in enumerate(targets)}
    index = {"contract": CONTRACT, "method": PATH_ABI, "market": m, "day": d, "key": k,
             "input_receipt": job["receipt_id"], "reference_receipt": reference["receipt_id"],
             "dates": dates, "features": features, "size": data.nbytes, "rows": rows}
    try:
        if read_object(path, _INDEX_LIMIT) == {**index, "generation": list(_payload_stamp(payload, data.nbytes))}:
            # A previously committed manifest already refers to this immutable
            # value. The reader still checks the requested row's exact digest.
            return len(rows)
    except (OSError, ValueError):
        pass
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    atomic_write_bytes(payload, data.tobytes(), mode=0o600, durable=True)
    index["generation"] = list(_payload_stamp(payload, data.nbytes))
    write_private_json(path, index)
    return len(rows)


def _payload_stamp(path, size):
    entry = path.lstat()
    witness = entry.st_dev, entry.st_ino, entry.st_size, entry.st_mtime_ns, entry.st_ctime_ns
    if not stat.S_ISREG(entry.st_mode) or witness[2] != size or not 1 <= size <= _DATA_LIMIT:
        raise ValueError("unverified rank-pack payload")
    return witness


@lru_cache(maxsize=12)
def _index(path, witness):
    value = read_object(path, _INDEX_LIMIT)
    if generation(path) != witness:
        raise ValueError("rank index changed during read")
    return value


def read_rank_pack(root, *, market, day, key, symbol, input_receipt, reference_receipt, score, detail):
    payload, path = _paths(root, market, day, key)
    index = _index(path, generation(path))
    if (index.get("contract"), index.get("method"), index.get("market"), index.get("day"), index.get("key"),
        index.get("input_receipt"), index.get("reference_receipt")) != (
            CONTRACT, PATH_ABI, market, day, key, input_receipt, reference_receipt):
        raise ValueError("individual rank belongs to a different version")
    ordinal, expected, digest = index["rows"][symbol]
    dates, features, size = (index[k] for k in ("dates", "features", "size"))
    if (not all(type(v) is int for v in (ordinal, dates, features, size)) or not 0 <= ordinal < len(index["rows"])
            or not 1 <= dates <= 2048 or not 1 <= features <= 60_000
            or size != len(index["rows"]) * dates * features * 8 or type(expected) not in (float, int)
            or not math.isfinite(expected) or expected != score or not _SHA.fullmatch(digest)):
        raise ValueError("invalid individual rank row binding")
    witness = _payload_stamp(payload, size)
    if list(witness) != index["generation"]:
        raise ValueError("rank-pack generation changed")
    if not detail:
        return None
    fd = os.open(payload, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        entry = os.fstat(fd)
        if not stat.S_ISREG(entry.st_mode) or (entry.st_dev, entry.st_ino) != witness[:2]:
            raise ValueError("rank-pack descriptor changed")
        width = 8 * dates * features
        raw = os.pread(fd, width, ordinal * width)
        if len(raw) != width or hashlib.sha256(raw).hexdigest() != digest or _payload_stamp(payload, size) != witness:
            raise ValueError("invalid individual rank row content")
    finally:
        os.close(fd)
    fmt = "<" + "d" * features
    matrix = [list(row) for row in struct.iter_unpack(fmt, raw)]
    effects = [math.fsum(col) for col in zip(*matrix, strict=True)]
    return {"status": "verified", "contract": PATH_ABI, "orders": 2, "signed_time_matrix": matrix,
            "feature_effects": effects}
