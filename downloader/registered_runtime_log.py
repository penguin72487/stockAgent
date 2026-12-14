"""Current log heads for the two canonical registered downloaders.

Each producer publishes under its existing writer lock. Normal readers open
only that exact inode and a bounded tail; they never select by directory scan.
Only explicit bootstrap can perform the legacy latest-mtime census.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import re
import stat

from downloader.artifact_io import atomic_write_bytes

SCOPES = ("daily", "intraday")
HEAD = ".runtime-progress-head-v1.json"
CONTRACT = "registered_runtime_progress_head_v1"
TAIL_BYTES = 2 * 1024 * 1024
_OPEN = os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC


def paths(root: Path, scope: str) -> tuple[Path, Path]:
    if scope not in SCOPES:
        raise ValueError("unknown registered log scope")
    parent = root / "artifacts/daily_downloader"
    return parent / f"registered_{scope}", parent / f"registered_{scope}.lock"


def _basename(name: object, scope: str) -> bool:
    return isinstance(name, str) and re.fullmatch(
        rf"registered-{scope}-[A-Za-z0-9_-]{{1,96}}\.log", name) is not None


def _regular(stream):
    info = os.fstat(stream.fileno())
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("registered log is not an unaliased regular file")
    return info


def _read_regular(path, flags=os.O_RDONLY):
    return os.fdopen(os.open(path, flags | _OPEN, 0o600), "rb")


def _head(directory, scope):
    with _read_regular(directory / HEAD) as stream:
        info = _regular(stream)
        body = stream.read(513)
        if len(body) > 512 or os.fstat(stream.fileno()).st_mtime_ns != info.st_mtime_ns:
            raise ValueError("changed or oversized registered progress head")
    row = json.loads(body)
    if (not isinstance(row, dict) or set(row) != {"contract", "name", "device", "inode"}
            or row["contract"] != CONTRACT or not _basename(row["name"], scope)
            or type(row["device"]) is not int or type(row["inode"]) is not int):
        raise ValueError("invalid registered progress head")
    return row


def read_tail(root: Path, scope: str) -> str | None:
    directory, _ = paths(root, scope)
    try:
        if directory.resolve(strict=True) != directory:
            return None
        head = _head(directory, scope)
        with _read_regular(directory / head["name"]) as stream:
            info = _regular(stream)
            if (info.st_dev, info.st_ino) != (head["device"], head["inode"]):
                return None
            stream.seek(max(0, info.st_size - TAIL_BYTES))
            body = stream.read(TAIL_BYTES)
            current = (directory / head["name"]).lstat()
            if (not os.path.samestat(info, current) or os.fstat(stream.fileno()).st_size < info.st_size
                    or _head(directory, scope) != head):
                return None
    except (OSError, ValueError, TypeError):
        return None
    return body.decode("utf-8", errors="replace")


def legacy_latest(directory: Path) -> Path | None:
    try:
        with os.scandir(directory) as entries:
            latest = max((e for e in entries if e.name.endswith(".log") and e.is_file(follow_symlinks=False)),
                         key=lambda entry: entry.stat(follow_symlinks=False).st_mtime_ns, default=None)
        return directory / latest.name if latest is not None else None
    except OSError:
        return None


def _publish(directory: Path, scope: str, log: Path, *, create: bool) -> None:
    if log.parent != directory or not _basename(log.name, scope):
        raise ValueError("log is outside its registered scope")
    if directory.resolve(strict=True) != directory:
        raise ValueError("redirected registered log directory")
    flags = os.O_RDONLY | (os.O_CREAT if create else 0)
    with _read_regular(log, flags) as stream:
        info = _regular(stream)
        current = log.lstat()
        if not os.path.samestat(info, current):
            raise ValueError("registered log replaced before publication")
        payload = {"contract": CONTRACT, "name": log.name, "device": info.st_dev, "inode": info.st_ino}
        atomic_write_bytes(directory / HEAD, (json.dumps(payload, sort_keys=True) + "\n").encode(),
                           durable=True, mode=0o600)


def _require_writer(root, scope, lock_fd):
    directory, lock = paths(root, scope)
    info = os.fstat(lock_fd)
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not os.path.samestat(info, lock.lstat())):
        raise ValueError("registered log writer lock differs")
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return directory


def publish_from_writer(root: Path, scope: str, log: Path, lock_fd: int) -> None:
    directory = _require_writer(root, scope, lock_fd)
    try:
        _publish(directory, scope, log, create=True)
    except (OSError, ValueError):
        # Never leave an older run selected after the current owner attempted
        # to establish a new log. The monitor will report no progress head.
        (directory / HEAD).unlink(missing_ok=True)
        raise


def bootstrap(root: Path, scope: str) -> str:
    directory, lock = paths(root, scope)
    if not directory.is_dir() or directory.resolve(strict=True) != directory:
        return "no_log_directory"
    try:
        # This uses the existing per-scope lock, not a new downloader owner.
        fd = os.open(lock, os.O_RDWR | os.O_CREAT | _OPEN, 0o600)
        with os.fdopen(fd, "rb+") as owner:
            info = _regular(owner)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if not os.path.samestat(info, lock.lstat()):
                raise ValueError("registered writer lock replaced")
            if read_tail(root, scope) is not None:
                return "head_already_ready"
            latest = legacy_latest(directory)
            if latest is None:
                return "no_legacy_log"
            _publish(directory, scope, latest, create=False)
            return "bootstrapped"
    except BlockingIOError:
        return "writer_busy"


_RESUMABLE_DAILY = {
    "frankfurter": "frankfurter_forex_incremental",
    "crypto_etf_history": "crypto_etf_history_update",
    "coinmetrics_community": "coinmetrics_community_update",
}


def _deferred_daily_plan(root, run_id, lock_fd, *, now=None):
    """Only resume a closed, still-current daily cycle with exclusively retriable groups."""
    directory = _require_writer(root, "daily", lock_fd)
    now = now or datetime.now(timezone.utc)
    if (not re.fullmatch(r"registered-daily-\d{8}T\d{15}Z", run_id)
            or directory.resolve(strict=True) != directory
            or _head(directory, "daily")["name"] != run_id + ".log"):
        return ()
    log = directory / (run_id + ".log")
    with _read_regular(log) as stream:
        info = _regular(stream)
        head = _head(directory, "daily")
        if (info.st_dev, info.st_ino) != (head["device"], head["inode"]):
            return ()
    with _read_regular(directory.parent / "registered_daily_runs.tsv") as stream:
        # The append-only cycle log can also be linked by the local backup
        # owner. It is a read-only hint, independently matched to the current
        # log inode and two unaliased step receipts under the runner lock.
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            return ()
        size = info.st_size
        stream.seek(max(0, size - 8192))
        tail = stream.read(8192)
        after = os.fstat(stream.fileno())
        if (size, info.st_mtime_ns, info.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            return ()
    if not tail.endswith(b"\n"):
        return ()
    fields = tail.splitlines()[-1].decode().split("\t")
    if (len(fields) != 8 or fields[1:5] != [run_id, "once", "1", "deferred"]
            or fields[7] != str(log)):
        return ()
    # The parallel coordinator records group names, while its serial retry
    # records the individual steps. Normalize before checking uniqueness.
    aliases = {step: group for group, step in _RESUMABLE_DAILY.items()}
    groups = [aliases.get(item, item) for item in fields[6].split(",")]
    if len(set(groups)) != len(groups) or not set(groups) <= _RESUMABLE_DAILY.keys():
        return ()
    ages = []
    for group in groups:
        step = _RESUMABLE_DAILY[group]
        receipts = []
        for name in (run_id, "latest"):
            path = directory / "step_receipts" / name / (step + ".json")
            if path.resolve(strict=True) != path:
                return ()
            with _read_regular(path) as stream:
                if _regular(stream).st_size > 16384:
                    return ()
                receipts.append(json.loads(stream.read(16385)))
        receipt, latest = receipts
        if (not isinstance(receipt, dict) or receipt != latest or receipt.get("schema_version") != 1
                or receipt.get("run_id") != run_id or receipt.get("run_mode") != "once"
                or receipt.get("step") != step or receipt.get("state") != "deferred"
                or receipt.get("exit_code") != 75):
            return ()
        ended = datetime.fromisoformat(receipt["ended_at_utc"])
        if ended.tzinfo is None or not 0 <= (now - ended).total_seconds() < 86400:
            return ()
        ages.append((now-ended).total_seconds())
    delay = max(0, math.ceil(300-min(ages)))
    if max(ages) + delay >= 86400:
        return ()
    return tuple(groups), delay


def deferred_daily_groups(root, run_id, lock_fd, *, now=None):
    plan = _deferred_daily_plan(root, run_id, lock_fd, now=now)
    return plan[0] if plan and plan[1] == 0 else ()


def retry_delay(root, run_id, *, now=None):
    # This is only a wake-up hint. Drop the lock before the wait. The actual
    # follow-up rechecks the head, both receipts and the age under FD 9.
    with _read_regular(paths(root, "daily")[1]) as owner:
        plan = _deferred_daily_plan(root, run_id, owner.fileno(), now=now)
    return plan[1] if plan else None


def _main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scope", choices=SCOPES)
    parser.add_argument("--writer-log", type=Path)
    retry = parser.add_mutually_exclusive_group()
    retry.add_argument("--deferred-of")
    retry.add_argument("--retry-delay-of")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    if args.retry_delay_of is not None:
        if args.scope != "daily" or args.writer_log is not None:
            parser.error("retry delay requires a closed daily run")
        try:
            delay = retry_delay(root, args.retry_delay_of)
        except (OSError, ValueError, TypeError, KeyError):
            delay = None
        if delay is None:
            raise SystemExit(75)
        print(delay)
    elif args.deferred_of is not None:
        if args.scope != "daily" or args.writer_log is not None:
            parser.error("deferred groups require the daily runner before log publication")
        try:
            groups = deferred_daily_groups(root, args.deferred_of, 9)
        except (OSError, ValueError, TypeError, KeyError):
            groups = ()
        if not groups:
            raise SystemExit(75)
        print(" ".join(groups))
    elif args.writer_log is None:
        print(json.dumps({"scope": args.scope, "state": bootstrap(root, args.scope)}), flush=True)
    else:
        publish_from_writer(root, args.scope, args.writer_log, 9)


if __name__ == "__main__":
    _main()
