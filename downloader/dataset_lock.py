"""Bounded, fail-closed exclusive locks for canonical downloader workspaces."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import errno
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from typing import Iterator

try:
    import fcntl
except ImportError:  # pragma: no cover - exercised by the unavailable-backend test
    fcntl = None


DEFAULT_LOCK_TIMEOUT_SECONDS = 180.0


class DatasetLockTimeout(TimeoutError):
    """The existing writer did not release its lock within the allowed wait."""


class DatasetLockPathChanged(DatasetLockTimeout):
    """The path was replaced while waiting; retry on the canonical inode."""


@dataclass(frozen=True)
class DatasetLockAcquisition:
    wait_seconds: float


def parse_lock_timeout_seconds(value: str | float) -> float:
    seconds = float(value)
    if not math.isfinite(seconds) or seconds < 0:
        raise ValueError("lock timeout must be finite and nonnegative")
    return seconds


@contextmanager
def exclusive_dataset_lock(
    path: Path,
    *,
    provider: str,
    timeout_seconds: float = DEFAULT_LOCK_TIMEOUT_SECONDS,
    poll_interval_seconds: float = 0.25,
    kernel_wait: bool = False,
    storage_maintenance: bool = True,
) -> Iterator[DatasetLockAcquisition]:
    """Hold one writer lock for the entire body, including error unwinding.

    The lock file is never deleted: replacing its inode would let a second
    writer acquire a different lock. Only this coordination file (and its
    parent when new) is created before acquisition; callers publish no source
    artifacts until this context yields.

    Explicit maintenance waiters may queue in the kernel rather than repeatedly
    missing a busy collector's very short unlocked boundary. util-linux flock
    waits on the SAME inherited open file description, with its own deadline;
    the parent retains the acquired lock after that helper exits. Normal
    collector polling and zero-timeout admission stay unchanged.
    """

    timeout_seconds = parse_lock_timeout_seconds(timeout_seconds)
    if type(kernel_wait) is not bool:
        raise ValueError('kernel_wait must be boolean')
    if type(storage_maintenance) is not bool:
        raise ValueError('storage_maintenance must be boolean')
    poll_interval_seconds = float(poll_interval_seconds)
    if not math.isfinite(poll_interval_seconds) or poll_interval_seconds <= 0:
        raise ValueError("lock polling interval must be finite and positive")
    started = time.monotonic()
    deadline = started + timeout_seconds

    def emit(state: str, reason: str) -> float:
        waited = max(0.0, time.monotonic() - started)
        print(
            json.dumps({
                "event": "dataset_lock", "provider": provider,
                "state": state, "reason": reason, "path": str(path),
                "lock_wait_seconds": round(waited, 6),
                "lock_timeout_seconds": timeout_seconds,
            }, sort_keys=True),
            file=sys.stderr,
            flush=True,
        )
        return waited

    def timed_out() -> None:
        waited = emit("timeout", "dataset_writer_lock_timeout")
        raise DatasetLockTimeout(
            f"{provider} dataset writer lock timed out after {waited:.3f}s: {path}"
        )

    if fcntl is None:
        emit("unsupported", "exclusive_file_lock_unavailable")
        raise RuntimeError("Exclusive dataset locking is unavailable; refusing to write")

    path.parent.mkdir(parents=True, exist_ok=True)
    emit("waiting", "acquiring_exclusive_dataset_lock")
    with path.open("a+", encoding="utf-8") as handle:
        first_attempt = True
        next_report = started + 30.0
        while True:
            if not first_attempt and time.monotonic() >= deadline:
                timed_out()
            first_attempt = False
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError as exc:
                if exc.errno not in {errno.EACCES, errno.EAGAIN}:
                    emit("error", "exclusive_file_lock_failed")
                    raise
            now = time.monotonic()
            remaining = deadline - now
            if remaining <= 0:
                timed_out()
            if kernel_wait:
                executable = shutil.which('flock')
                if executable is None:
                    raise RuntimeError('Kernel lock waiting requires util-linux flock')
                helper = subprocess.Popen(
                    [executable, '--exclusive', '--timeout', str(remaining), str(handle.fileno())],
                    pass_fds=(handle.fileno(),), stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                try:
                    while True:
                        try:
                            code = helper.wait(timeout=min(30.0, max(0.05, deadline-time.monotonic())+1))
                            break
                        except subprocess.TimeoutExpired:
                            if time.monotonic() >= deadline + 1:
                                timed_out()
                            emit('waiting', 'dataset_writer_lock_kernel_wait')
                    if code == 1:
                        timed_out()
                    if code != 0:
                        raise RuntimeError('Kernel lock helper failed; refusing source work')
                finally:
                    if helper.poll() is None:
                        helper.terminate()
                        try:
                            helper.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            helper.kill()
                            helper.wait()
                break
            if now >= next_report:
                emit("waiting", "dataset_writer_lock_busy")
                next_report = now + 30.0
            time.sleep(min(poll_interval_seconds, remaining))
        try:
            # A namespace handoff can replace the path while this open file
            # description waits on the old inode. Never treat that old lock as
            # ownership of the new workspace.
            try:
                held, current = os.fstat(handle.fileno()), path.stat()
            except OSError as error:
                emit("error", "dataset_lock_path_changed")
                raise DatasetLockPathChanged(f"{provider} lock path disappeared; retry on its owner") from error
            if (held.st_dev, held.st_ino) != (current.st_dev, current.st_ino):
                emit("error", "dataset_lock_path_changed")
                raise DatasetLockPathChanged(f"{provider} lock path changed; retry on its owner")
            waited = emit("acquired", "exclusive_dataset_lock_acquired")
            yield DatasetLockAcquisition(wait_seconds=waited)
            if not storage_maintenance:
                return  # Metadata fences and explicit maintenance own their work.
            # Storage-only maintenance follows the completed acquisition
            # batch under the SAME lock; no parallel writer is introduced.
            from stockagent.data.source_working_inventory import migrate_after_collector
            try:
                migration = migrate_after_collector(path.parent,provider)
            except (OSError,ValueError,KeyError,TypeError) as error:
                migration = {'migrated':[],'issues':[{'error_type':type(error).__name__}]}
            if migration is not None and (migration['migrated'] or migration['issues']):
                print(json.dumps({'event':'source_working_migration','provider':provider,
                    'provider_calls':0,'migrated':len(migration['migrated']),
                    'issues':len(migration['issues'])},sort_keys=True),file=sys.stderr,flush=True)
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
