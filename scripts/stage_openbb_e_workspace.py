#!/usr/bin/env python3
"""Stage the enrolled OpenBB working root using its existing writers' locks.

Preparation only: no live mount, database maintenance, publication, source
deletion or service restart. Keep canonical workspace_relocation readback.
"""
from contextlib import ExitStack, closing, contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys
from threading import Lock
import time

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import workspace_relocation as relocation, workspace_volume as volume
from stockagent.data_sync.completed_forward_capacity import reserve_capacity
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.materialized_cache import process_references_many

ROOT = Path(__file__).resolve().parents[1]
SCOPE = 'openbb-e-primary-20261120-v1'
SOURCE = ROOT / 'data_openBB'
MARKER = Path('_state/archive_end_date.txt')
MANIFEST = Path('_state/openbb_archive.sqlite3')
LOCK_NAMES = ('supervisor.lock', 'openbb_l1_compaction.lock', 'public_priority.lock')
METADATA_HEADROOM = 16 * 1024**3
COPY_EXTRA_HEADROOM = 2 * 1024**3
OPENBB_DEFAULT_SAFE_FREE = 100 * 1024**3


@contextmanager
def original_writer_locks(source):
    state = source / '_state'
    if state.resolve(strict=True) != state or not state.is_dir():
        raise ValueError('OpenBB original state path was redirected')
    with ExitStack() as locks:
        for name in LOCK_NAMES:
            path = state / name
            fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
            locks.callback(os.close, fd)
            held = os.fstat(fd)
            if (not stat.S_ISREG(held.st_mode) or held.st_dev != source.stat().st_dev or
                    held.st_uid != os.geteuid() or held.st_nlink != 1):
                raise ValueError('OpenBB writer lock is not its original local file')
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            current = path.lstat()
            if (current.st_dev, current.st_ino) != (held.st_dev, held.st_ino):
                raise ValueError('OpenBB writer lock changed while acquiring ownership')
        yield


def verify_manifest(root):
    path = root / MANIFEST
    if path.resolve(strict=True) != path or not path.is_file():
        raise ValueError('OpenBB E manifest is redirected or missing')
    # Use the real read-only view, not immutable=1 which would omit any WAL.
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
        db.execute('PRAGMA query_only=ON')
        if db.execute('PRAGMA quick_check(1)').fetchall() != [('ok',)]:
            raise ValueError('OpenBB E manifest quick_check did not pass')


def stage():
    if (os.geteuid() != 0 or SOURCE.resolve(strict=True) != SOURCE or not SOURCE.is_dir() or
            SOURCE.stat().st_dev != Path('/').stat().st_dev or SOURCE.is_mount()):
        raise ValueError('OpenBB staging requires the enrolled C ext4 root')
    workspace = Path(volume.configuration()['mount_point'])
    volume.check()
    destination = volume.path('downloads') / SCOPE / 'data_openBB'
    evidence = volume.path('migration') / SCOPE
    report = volume.path('verify') / (SCOPE+'.json')
    leases = workspace / 'migration/provider-state-temporary-20261103/capacity-leases'
    stage_key = hashlib.sha256(SCOPE.encode()).hexdigest()
    minimum = volume.configuration()['minimum_free_bytes']
    reserve_options = {'key': stage_key, 'capacity_bytes': 2**63-1, 'minimum_free_bytes': minimum}
    with original_writer_locks(SOURCE):
        if process_references_many([SOURCE], limit=100):
            raise BlockingIOError('OpenBB source is in use; keep its current mount')
        marker_sha = relocation.digest(SOURCE / MARKER, no_follow=True)
        with reserve_capacity(leases, maximum_growth_bytes=METADATA_HEADROOM, **reserve_options) as lease:
            initial = volume.admit_relocation(METADATA_HEADROOM + lease['other_reserved_growth_bytes'])
            if (destination.parent.resolve() != destination.parent or evidence.resolve() != evidence
                    or report.is_symlink()):
                raise ValueError('OpenBB E staging namespace was redirected')
            with closing(relocation.index(SOURCE, destination, evidence)):
                pass
        # The retained index tells us how many NEW ext4 blocks are still needed.
        # Do not reserve the entire logical archive again on a resumed copy.
        bound = relocation.remaining_copy_growth(evidence / 'files.sqlite')
        required = bound['maximum_growth_bytes'] + COPY_EXTRA_HEADROOM
        print(json.dumps({'scope': SCOPE, 'state':'inventory_complete', **bound}), flush=True)
        budget = required + max(0, OPENBB_DEFAULT_SAFE_FREE-minimum)
        with reserve_capacity(leases, maximum_growth_bytes=budget, **reserve_options) as lease:
            admitted = volume.admit_relocation(budget + lease['other_reserved_growth_bytes'])
            atomic_write_json(evidence / 'capacity-admission.json', {**admitted, **bound,
                              'total_growth_budget_bytes': budget}, durable=True)
            checked_at = time.monotonic()
            check_lock = Lock()
            def guard(*_args):
                nonlocal checked_at
                now = time.monotonic()
                if now-checked_at >= 30 and check_lock.acquire(blocking=False):
                    try:
                        if now-checked_at >= 30:
                            volume.admit_relocation()
                            checked_at = time.monotonic()
                    finally:
                        check_lock.release()
            proof = relocation.copy(SOURCE, destination, evidence, workers=8, verify_workers=4,
                                    sync_batch_files=512, progress=guard)
        if (not proof['all_source_sha256_and_destination_readback_verified'] or
                relocation.digest(SOURCE / MARKER, no_follow=True) != marker_sha or
                relocation.digest(destination / MARKER, no_follow=True) != marker_sha):
            raise ValueError('OpenBB source/archive identity changed during relocation')
        verify_manifest(destination)
        result = {'scope': SCOPE, 'state':'verified_e_working_copy', 'source':str(SOURCE),
                  'e_destination':str(destination), 'source_marker_relative': str(MARKER),
                  'source_marker_sha256':marker_sha, 'copy_result_sha256':relocation.digest(evidence/'copy-result.json'),
                  'files':proof['files'], 'logical_bytes':proof['logical_bytes'], 'initial_capacity':initial,
                  'manifest_quick_check':'ok', 'source_alias_changed':False, 'source_files_deleted':0,
                  'observed_at_epoch':time.time()}
        atomic_write_json(report, result, durable=True)
        print(json.dumps(result), flush=True)


if __name__ == '__main__':
    try:
        stage()
    except (BlockingIOError, SnapshotError) as exc:
        print(json.dumps({'scope': SCOPE, 'state':'deferred', 'reason':str(exc),
                          'source_files_deleted':0}), file=sys.stderr, flush=True)
        raise SystemExit(75) from None
