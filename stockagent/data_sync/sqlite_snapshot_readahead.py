"""Sequentially warm an enrolled E SQLite snapshot while its original owner runs quick_check."""
from __future__ import annotations

import ctypes
from contextlib import closing
import hashlib
import os
from pathlib import Path
import re
import stat
import time

from stockagent.data_sync import packed_object_placement as placement, packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

GIB = 1024**3
WINDOW = 128 * 1024**2


def _active_snapshot():
    from stockagent.data_sync import dataset_migration as versions
    from stockagent.data_sync.workspace_volume import check

    root = versions.MIGRATION_OPERATIONS
    current = placement.regular_document(root.parent / "current.json")
    op = Path(current["operation_directory"])
    if op.parent != root or op.resolve(strict=True) != op or not re.fullmatch(r"[0-9a-f]{16}-[0-9a-f]{32}", op.name):
        return None
    progress = placement.regular_document(op / "progress.json", limit=16*1024**2)
    owner = progress["runtime_owner"]
    name, attempt = owner.get("active_dataset"), owner.get("active_attempt_id")
    if (not isinstance(name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,159}", name)
            or progress.get("plan_sha256") != current.get("plan_sha256")
            or progress["datasets"][name].get("attempt_id") != attempt):
        return None
    process = versions.migration_process_identity(owner["pid"])
    if any(owner.get(k) != v for k, v in process.items()):
        return None
    heartbeat = op / "publication" / (name + ".json")
    status = placement.regular_document(heartbeat)
    if status.get("stage") != "checking_sqlite_snapshot" or status.get("attempt_id") != attempt:
        return None
    from datetime import datetime
    if not 0 <= time.time()-datetime.fromisoformat(status["observed_at_utc"]).timestamp() <= 45:
        return None
    control = versions._source_refresh_control_root(op, name, progress['datasets'][name].get('freshness_refresh'))
    prep = placement.regular_document(control / 'preparations' / (name + '.json'), limit=16*1024**2)
    rows = prep["sqlite_states"]
    index = status["sqlite_state_index"]
    if (type(index) is not int or not 1 <= index <= len(rows) or prep.get("dataset") != name
            or prep.get("contract") != versions.CONTRACT or prep.get("state") != "preparing"):
        return None
    row = rows[index-1]
    logical = row["source_relative"]
    if hashlib.sha256(logical.encode()).hexdigest() != status.get("sqlite_state_identity"):
        return None
    stage = Path(row["retained_snapshot_staging"])
    if (stage.parent != placement.WORKSPACE / "migration/dataset-versions" / op.name / "sqlite-snapshots"
            or re.fullmatch(r"sqlite-[0-9a-f]{32}", stage.name) is None or stage.resolve(strict=True) != stage):
        return None
    check()
    path = stage / "snapshot.sqlite3"
    st = path.lstat()
    if (not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_uid != os.geteuid()
            or st.st_dev != placement.WORKSPACE.stat().st_dev or st.st_size < 256*1024**2):
        return None
    # A closed or replaced snapshot cannot be inferred from a stale progress row.
    for descriptor in (Path("/proc") / str(process["pid"]) / "fd").iterdir():
        try:
            if os.path.samestat(st, descriptor.stat()):
                return path, st, heartbeat, attempt, status["sqlite_state_identity"]
        except FileNotFoundError:
            continue
    return None


def _resident(fd, offset, length):
    """Linux mincore observes the page cache without faulting or modifying file pages."""
    lib = ctypes.CDLL(None, use_errno=True)
    lib.mmap.restype = ctypes.c_void_p
    lib.mmap.argtypes = (ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long)
    addr = lib.mmap(None, length, 0, 1, fd, offset)  # PROT_NONE, MAP_SHARED
    if addr in (None, ctypes.c_void_p(-1).value):
        raise OSError(ctypes.get_errno(), "snapshot residency map failed")
    page = os.sysconf("SC_PAGE_SIZE")
    pages = (length+page-1)//page
    vector = ctypes.create_string_buffer(pages)
    try:
        if lib.mincore(ctypes.c_void_p(addr), ctypes.c_size_t(length), vector) != 0:
            raise OSError(ctypes.get_errno(), "snapshot residency unavailable")
        return sum(b & 1 for b in vector.raw) * page
    finally:
        lib.munmap(ctypes.c_void_p(addr), ctypes.c_size_t(length))


def _memory_headroom():
    available = next(int(line.split()[1])*1024 for line in Path("/proc/meminfo").read_text().splitlines()
                     if line.startswith("MemAvailable:"))
    group = next(line[3:] for line in Path("/proc/self/cgroup").read_text().splitlines() if line.startswith("0::"))
    base = Path("/sys/fs/cgroup")
    current = base / group.lstrip("/")
    while current.is_relative_to(base):
        for name in ("memory.high", "memory.max"):
            limit = current / name
            if limit.is_file() and (raw := limit.read_text().strip()) != "max":
                available = min(available, int(raw)-int((current/"memory.current").read_text()))
        current = current.parent
    return available


def prime(state, *, seconds=3):
    """Bounded read-only hint. Its cursor cannot certify integrity or release any storage."""
    if not 0 < seconds <= 120:
        raise ValueError("invalid snapshot read-ahead interval")
    try:
        with packed._try_publication_lock(state / "sqlite-readahead.lock"):
            active = _active_snapshot()
            if active is None:
                return None
            path, original, heartbeat, attempt, database = active
            signature = [original.st_dev, original.st_ino, original.st_size, original.st_mtime_ns, original.st_ctime_ns]
            receipt = state / "sqlite-readahead.json"
            prior = placement.regular_document(receipt) if receipt.exists() else {}
            if prior.get("attempt") != attempt or prior.get("generation") != signature:
                prior = {}
            offset = prior.get("next_offset", 0)
            size = original.st_size
            if offset == size or _memory_headroom() < size*2 + GIB:
                return prior or None
            if type(offset) is not int or not 0 <= offset < size or offset % WINDOW:
                raise SnapshotError("invalid snapshot read-ahead cursor")
            until = time.monotonic()+seconds
            streamed = prior.get("streamed_bytes", 0)
            cached = prior.get("already_cached_bytes", 0)
            buffer = bytearray(2*1024**2)
            with closing(os.fdopen(os.open(path, os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC), "rb", buffering=0)) as source:
                fd = source.fileno()
                os.posix_fadvise(fd, offset, 0, os.POSIX_FADV_SEQUENTIAL)
                while offset < size and time.monotonic() < until:
                    observed = placement.regular_document(heartbeat)
                    if (observed.get("stage") != "checking_sqlite_snapshot" or observed.get("attempt_id") != attempt
                            or observed.get("sqlite_state_identity") != database):
                        break
                    st = os.fstat(fd)
                    if ([st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns] != signature
                            or not os.path.samestat(st, path.lstat())):
                        break
                    length = min(WINDOW, size-offset)
                    if _resident(fd, offset, length) >= length:
                        cached += length
                    else:
                        pos = offset
                        while pos < offset+length:
                            count = os.preadv(fd, [memoryview(buffer)[:min(len(buffer), offset+length-pos)]], pos)
                            if not count:
                                raise SnapshotError("short snapshot read-ahead")
                            pos += count
                        streamed += length
                    offset += length
            result = dict(contract="stockagent.local_sqlite_readahead.v1", attempt=attempt, generation=signature,
                          next_offset=offset, size=size, streamed_bytes=streamed, already_cached_bytes=cached,
                          observed_at_epoch=time.time(), integrity_verified=False)
            atomic_write_json(receipt, result, durable=False)
            return result
    except (OSError, KeyError, ValueError, TypeError, IndexError, AttributeError, StopIteration, SnapshotError):
        return None  # A cache hint cannot delay the original lock waiter or authorize publication.
