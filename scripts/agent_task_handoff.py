"""A rebuildable per-task view. Never read by launch, completion or resolution.

The original task lock serializes refreshes with task writers. A hit checks the
local file generation and card checksum. Explicit next-action requests also
rehash the task itself. Evidence references are inert, never opened or accepted.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat

from downloader.artifact_io import atomic_write_bytes
from scripts.agent_status_index import _identity
from scripts.agent_workflow import Workflow

CARD = "task-handoff-v1.json"
MAX_CARD = 8192
MAX_TASK = 32 << 20
MAX_PROOFS = 8
MAX_NEXT = 4096
_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
_STATES = ("active", "paused", "blocked", "failed", "complete")


def _require(valid):
    if not valid:
        raise ValueError("invalid handoff")


def _encode(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False
    ).encode()


def _unique(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result)
        result[key] = value
    return result


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _digest(value):
    _require(type(value) is str and re.fullmatch("[0-9a-f]{64}", value))
    return value


def _generation(info):
    _require(
        stat.S_ISREG(info.st_mode)
        and info.st_nlink == 1
        and info.st_uid == os.geteuid()
        and stat.S_IMODE(info.st_mode) == 0o600
    )
    return [
        info.st_dev,
        info.st_ino,
        info.st_ctime_ns,
        info.st_mtime_ns,
        info.st_size,
        info.st_mode,
        info.st_uid,
        info.st_gid,
        info.st_nlink,
    ]


@contextmanager
def _held(directory, name):
    fd = os.open(name, _FLAGS, dir_fd=directory)
    try:
        stamp = _generation(os.fstat(fd))

        def unchanged():
            current = os.stat(name, dir_fd=directory, follow_symlinks=False)
            _require(stamp == _generation(os.fstat(fd)) == _generation(current))

        unchanged()
        yield fd, stamp, unchanged
        unchanged()
    finally:
        os.close(fd)


def _read(fd, size, limit):
    _require(0 < size <= limit)
    with os.fdopen(fd, "rb", closefd=False) as stream:
        raw = stream.read(size + 1)
    _require(len(raw) == size)
    return raw


def _timestamp(value):
    _require(type(value) is str and len(value) <= 40)
    when = datetime.fromisoformat(value)
    _require(when.utcoffset() is not None and when.utcoffset().total_seconds() == 0)
    return when.isoformat()


def _reference(row):
    size = row["size_bytes"]
    _require(type(size) is int and 0 < size <= (16 << 20))
    return {"sha256": _digest(row["sha256"]), "size_bytes": size}


def _project(workflow, path, source, stamp, binding):
    raw = _read(source, stamp[4], MAX_TASK)
    task = workflow._require_local_receipt(
        path, json.loads(raw, object_pairs_hook=_unique)
    )
    _require(
        type(task["schema_version"]) is int and task["task_id"] == path.parent.name
    )
    state, action = task["state"], task["next_action"]
    _require(state in _STATES and type(action) is str and action.strip())
    history = task["history"]
    _require(type(history) is list)
    last = history[-1] if history else task
    _require(last["state"] == state and last["next_action"] == action)
    resolution = "run_resolution" in last
    proofs = (last["run_resolution"] if resolution else last)["evidence"]
    _require(type(proofs) is list and not (resolution and "evidence" in last))
    # A path is neither dereferenced nor returned. Only local lexical references
    # are eligible for an advisory hash. Original acceptance rechecks the files.
    for proof in proofs:
        name = Path(proof["path"])
        _require(
            name != workflow.root
            and name.is_relative_to(workflow.root)
            and ".." not in name.parts
            and "\0" not in str(name)
        )
        _reference(proof)
    updated = _timestamp(task["updated_at_utc"])
    summary = {
        "binding": binding,
        "generation": stamp,
        "task_sha256": _sha(raw),
        "state": state,
        "updated_at_utc": updated,
        "milestone": len(history),
        "milestone_at_utc": _timestamp(last["at_utc"]) if history else updated,
        "kind": "resolution" if resolution else "update" if history else "start",
        "next_action_sha256": _sha(action.encode()),
        "evidence_count": len(proofs),
        "evidence": [_reference(row) for row in proofs[-MAX_PROOFS:]],
    }
    return summary, action


def _cached(raw, stamp, binding):
    """Allowlist what may be shown, even if a local card was edited."""
    envelope = json.loads(raw, object_pairs_hook=_unique)
    _require(
        type(envelope) is dict
        and set(envelope) == {"body", "sha256"}
        and _encode(envelope) == raw
    )
    body = envelope["body"]
    _require(_sha(_encode(body)) == envelope["sha256"])
    count, milestone = body["evidence_count"], body["milestone"]
    _require(
        type(count) is int and count >= 0 and type(milestone) is int and milestone >= 0
    )
    _require(
        body["state"] in _STATES and body["kind"] in ("start", "update", "resolution")
    )
    _require(
        type(body["evidence"]) is list
        and len(body["evidence"]) == min(count, MAX_PROOFS)
    )
    valid = {
        "binding": binding,
        "generation": stamp,
        "task_sha256": _digest(body["task_sha256"]),
        "state": body["state"],
        "updated_at_utc": _timestamp(body["updated_at_utc"]),
        "milestone": milestone,
        "milestone_at_utc": _timestamp(body["milestone_at_utc"]),
        "kind": body["kind"],
        "next_action_sha256": _digest(body["next_action_sha256"]),
        "evidence_count": count,
        "evidence": [_reference(row) for row in body["evidence"]],
    }
    _require(_encode(valid) == _encode(body))
    return valid


def _load(directory, stamp, binding):
    try:
        with _held(directory, CARD) as (fd, info, _):
            try:
                return _cached(_read(fd, info[4], MAX_CARD), stamp, binding)
            except (ValueError, KeyError, TypeError, RecursionError, OverflowError):
                return None  # Only the cache contents are disposable.
    except FileNotFoundError:
        return None


def handoff(
    workflow: Workflow, task_id: str, *, refresh=False, include_next=False
) -> dict:
    """Read one generation. No implicit index refresh or execution authority."""
    try:
        path = workflow.task_path(task_id)
        folder = path.parent
        _require(folder.resolve(strict=True) == folder)
        directory = os.open(folder, _FLAGS | os.O_DIRECTORY)
        try:
            root = os.fstat(directory)
            _require(root.st_uid == os.geteuid() and root.st_mode & 0o022 == 0)

            def same_dir():
                _require(
                    folder.resolve(strict=True) == folder
                    and os.path.samestat(root, folder.lstat())
                )

            same_dir()
            binding = _sha(_encode([CARD, _identity(workflow), task_id]))
            with _held(directory, "task.lock") as (lock_fd, _, check_lock):
                fcntl.flock(
                    lock_fd,
                    (fcntl.LOCK_EX if refresh else fcntl.LOCK_SH) | fcntl.LOCK_NB,
                )
                with _held(directory, "task.json") as (fd, stamp, check_task):
                    body = _load(directory, stamp, binding)
                    rebuilt = body is None
                    if rebuilt and not refresh:
                        raise ValueError("missing or stale handoff")
                    # An explicit refresh reprojects the canonical receipt even
                    # for a generation hit. Avoid rewriting an identical card.
                    if refresh or include_next:
                        verified, action = _project(workflow, path, fd, stamp, binding)
                        if not rebuilt and body != verified:
                            _require(refresh)
                            rebuilt = True
                        body = verified
                        if include_next:
                            _require(len(action.encode()) <= MAX_NEXT)
                    if rebuilt:
                        check_task()
                        check_lock()
                        same_dir()
                        data = _encode({"body": body, "sha256": _sha(_encode(body))})
                        _require(len(data) <= MAX_CARD)
                        # Anchor rename to the held private directory on Linux.
                        atomic_write_bytes(
                            Path(f"/proc/self/fd/{directory}") / CARD, data, mode=0o600
                        )
                    same_dir()
            return {
                **body,
                "task_id": task_id,
                "rebuilt": rebuilt,
                "snapshot_only": True,
                "authority": "advisory only; original task and run checks required",
                "evidence_verified": False,
                "runs_checked": False,
                **({"next_action": action} if include_next else {}),
            }
        finally:
            os.close(directory)
    except (OSError, KeyError, TypeError, ValueError, RecursionError, OverflowError):
        raise ValueError(
            "task handoff unavailable. Check local receipts and retry with --refresh"
        ) from None
