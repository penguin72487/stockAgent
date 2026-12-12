"""Recover only original payloads that were flushed before a header interruption."""

import math
from pathlib import Path
import re
from time import time_ns

from .score_attribution_store import (CAPTURE_CONTRACT, INPUT_LIMIT, SCORE_FIELDS, digest_file, generation,
                                      read_object, revision_directory, write_private_json)

_SHA = re.compile(r"[0-9a-f]{64}")


def recover_capture_header(scope: Path, directory: Path, *, older_than_ns: int) -> bool:
    from .completed_inference_cache import identity_digest

    header = directory / "capture.json"
    payload = directory / "input.json"
    m, d, k = directory.parent.name, directory.parent.parent.name, directory.name
    if directory != revision_directory(scope, m, d, k) or directory.resolve() != directory:
        return False
    try:
        prior = read_object(header, 8192)
    except FileNotFoundError:
        prior = None
    if prior is not None and not (prior.get("status") == "waiting_original_files"
                                   and prior.get("failure_stage") == "commit_receipt"):
        return False
    witness = generation(payload)
    if witness[3] > older_than_ns:
        return False  # Do not race the producer's normal two-write commit.
    job = read_object(payload, INPUT_LIMIT)
    if (job.get("contract"), job.get("status"), job.get("market"), job.get("day"), job.get("key")) != (
            CAPTURE_CONTRACT, "captured", m, d, k) or job.get("score_field") not in SCORE_FIELDS:
        return False
    rid = job["receipt_id"]
    if rid != identity_digest({k: v for k, v in job.items() if k != "receipt_id"}):
        return False
    window = job["window"]
    if window["kind"] == "factorized_members":
        key = window["factorized"]
        if not _SHA.fullmatch(key):
            return False
        factor = read_object(scope / "factorized" / (key + ".json"), INPUT_LIMIT)
        if identity_digest(factor) != key:
            return False
        base = factor["base"]
    elif window["kind"] == "dense":
        base = window["base"]
    else:
        return False
    key = base["sha256"]
    if (not _SHA.fullmatch(key) or math.prod(base["shape"]) * 4 != base["bytes"]):
        return False
    member = scope / "input_bases" / (key + ".npy")
    if member.is_symlink() or member.stat().st_mode & 0o222 or generation(member)[2] < base["bytes"]:
        return False
    weights = Path(job["execution_weights_path"])
    stamp = generation(weights)
    if (not weights.is_absolute() or weights.name != "execution_weights.json"
            or digest_file(weights) != job["execution_weights_sha256"] or generation(weights) != stamp
            or generation(payload) != witness):
        return False
    # A recovered header proves the original input commit, not that current
    # members/ABI or scores passed replay. The regular scorer checks all three.
    write_private_json(header, {**{a: job[a] for a in ("contract", "status", "day", "market", "key",
                         "score_field", "receipt_id", "published_opening_artifact")},
                         **{a: job[a] for a in ("phase", "session_date") if a in job}})
    return True


def recover_capture_headers(root: Path, *, limit=32, clock=None, deadline=None) -> int:
    from contextlib import nullcontext
    from time import perf_counter
    from .tw_signal_versions import close_input_use, rolling_input_root

    cutoff = (clock or time_ns)() - 120 * 10**9

    def scopes():
        for h in sorted((root / "close_latest").glob("*.json")):
            try:
                meta = read_object(h, 8192)
                market, day, key = (meta[k] for k in ("market", "day", "key"))
                scope = rolling_input_root(root, market, day, key)
                yield scope, revision_directory(scope, market, day, key), close_input_use(root, market, day, key)
            except (OSError, ValueError, KeyError, TypeError):
                continue
        for payload in (root / "revisions").glob("*/*/*/input.json"):
            yield root, payload.parent, nullcontext(True)

    count = 0
    for scope, directory, lease in scopes():
        if count >= limit or deadline is not None and perf_counter() >= deadline:
            break
        try:
            with lease as current:
                if current and recover_capture_header(scope, directory, older_than_ns=cutoff):
                    count += 1
        except (OSError, ValueError, KeyError, TypeError, OverflowError):
            continue
    return count
