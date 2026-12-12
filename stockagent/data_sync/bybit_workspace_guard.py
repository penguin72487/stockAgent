"""Fence known Bybit writers during a reviewed C-to-E handoff.

Unenrolled sources and custom roots are unchanged. The shared root lock
preserves concurrent writers and allows the existing handoff owner to acquire
an exclusive fence. An E staging path is never a writer workspace on its own.
"""
from __future__ import annotations

from contextlib import contextmanager
import json
import math
import os
import stat
from pathlib import Path

from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.yahoo_workspace_guard import _uses_root, _writer_guard

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / 'service_data/stockagent-live/data_bybit'
ALIASES = (ROOT / 'data_bybit', Path('/srv/stockagent-live/data_bybit'))
DESTINATION = (Path('/srv/stockagent-workspace/downloads') /
               'bybit-source-stream-e-20261108-v1/service_data/stockagent-live/data_bybit')
DATASET_LOCK_CONTRACT = 'bybit_native_dataset_locks_v1'
DATASET_LOCK_MARKER = '.dataset-lock-enrollment-v1.json'
DATASET_SCOPES = frozenset({'1m','15m','daily','funding','perpetual_daily','public_features'})


def _dataset_scope(path):
    path=Path(os.path.abspath(path))
    for root in (*ALIASES,SOURCE,DESTINATION):
        if path==root or path.is_relative_to(root):
            relative=path.relative_to(root)
            return relative.parts[0] if relative.parts and relative.parts[0] in DATASET_SCOPES else ''
    return None


def _scope_lock(scope):
    return SOURCE/(scope+'/.download.lock' if scope else '.dataset-writer.lock')


def _enrollment(scope):
    from stockagent.data_sync.workspace_source_handoff import guard_path
    guard_path(SOURCE)
    marker=SOURCE/DATASET_LOCK_MARKER
    if not marker.exists():return None
    if marker.is_symlink() or not marker.is_file() or marker.stat().st_size>16384:
        raise SnapshotError('Bybit dataset lock enrollment is redirected or unbounded')
    try:record=json.loads(marker.read_bytes())
    except (OSError,ValueError):return None
    if (record.get('contract')!=DATASET_LOCK_CONTRACT or record.get('root_inode')!=SOURCE.stat().st_ino
            or not isinstance(record.get('locks'),dict)):
        return None
    lock=_scope_lock(scope)
    if lock.parent.is_symlink():raise SnapshotError('Bybit output folder is redirected')
    if lock.is_symlink():raise SnapshotError('Bybit dataset writer lock is redirected')
    try:
        if record['locks'].get(lock.relative_to(SOURCE).as_posix())!=lock.stat().st_ino:return None
    except FileNotFoundError:return None
    return record


def ensure_dataset_locks(scope='',*,timeout_seconds=0):
    """Adopt finer fences only after every legacy shared writer has drained.

    This is a small metadata transaction on the original handoff lock, not a
    source download or another account owner. Existing lock inodes survive.
    """
    from downloader.dataset_lock import exclusive_dataset_lock
    from downloader.artifact_io import atomic_write_json,atomic_write_bytes
    from stockagent.data_sync.workspace_source_handoff import guard_path,guard_locked_path
    from datetime import UTC,datetime
    import hashlib
    if scope not in DATASET_SCOPES|{''}:raise ValueError('unknown Bybit output lock scope')
    if _enrollment(scope) is not None:return
    guard_path(SOURCE)
    if (SOURCE/'.download.lock').is_symlink() or not (SOURCE/'.download.lock').is_file():
        raise SnapshotError('Bybit requires its existing workspace handoff fence')
    with exclusive_dataset_lock(SOURCE/'.download.lock',provider='bybit-lock-adoption',
            timeout_seconds=timeout_seconds,kernel_wait=True,storage_maintenance=False):
        guard_path(SOURCE)
        with (SOURCE/'.download.lock').open('r+b') as fence:
            guard_locked_path(SOURCE,fence)
        if _enrollment(scope) is not None:return
        locks={}
        for name in sorted(DATASET_SCOPES|{''}):
            folder=SOURCE/name
            if name==scope and not folder.exists():folder.mkdir()
            if folder.is_symlink():raise SnapshotError('Bybit output folder is redirected')
            if not folder.is_dir():continue
            path=_scope_lock(name)
            fd=os.open(path,os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW|os.O_CLOEXEC,0o600)
            try:
                observed=path.lstat()
                if not stat.S_ISREG(observed.st_mode) or not os.path.samestat(observed,os.fstat(fd)):
                    raise SnapshotError('Bybit output fence changed during adoption')
                locks[path.relative_to(SOURCE).as_posix()]=observed.st_ino
            finally:os.close(fd)
        if _scope_lock(scope).relative_to(SOURCE).as_posix() not in locks:
            raise SnapshotError('Bybit output folder must exist before lock adoption')
        marker=SOURCE/DATASET_LOCK_MARKER
        if marker.exists():
            previous=marker.read_bytes();archive=SOURCE/'.dataset-lock-history'/(hashlib.sha256(previous).hexdigest()+'.json')
            if not archive.exists():atomic_write_bytes(archive,previous,durable=True)
        atomic_write_json(marker,{'contract':DATASET_LOCK_CONTRACT,'root_inode':SOURCE.stat().st_ino,
            'locks':locks,'legacy_shared_writers_drained':True,'provider_calls':0,
            'observed_at_utc':datetime.now(UTC).isoformat()},durable=True)


@contextmanager
def dataset_writer_guard(output,*,timeout_seconds=180.,adoption_timeout_seconds=None,kernel_wait=False):
    """The original writer's exclusive output fence plus shared handoff fence."""
    from downloader.dataset_lock import exclusive_dataset_lock
    from stockagent.data_sync import workspace_source_handoff as handoff
    scope=_dataset_scope(output)
    enrolled=scope is not None and handoff.BYBIT_NAME in handoff.registered_names()
    if enrolled:
        normalized=Path(os.path.abspath(output))
        _validate_aliases([root for root in ALIASES if normalized==root or normalized.is_relative_to(root)])
        # Do not open a shared root FD before requesting its exclusive adoption.
        ensure_dataset_locks(scope,timeout_seconds=(timeout_seconds if adoption_timeout_seconds is None
                                                   else adoption_timeout_seconds))
    with writer_guard(output,timeout_seconds=timeout_seconds):
        Path(output).mkdir(parents=True,exist_ok=True)
        if enrolled:
            if _enrollment(scope) is None:raise SnapshotError('Bybit dataset lock generation changed')
            lock=_scope_lock(scope)
        else:
            lock=Path(output)/'.download.lock'
        with exclusive_dataset_lock(lock,provider='bybit',timeout_seconds=timeout_seconds,
                                    kernel_wait=kernel_wait,storage_maintenance=False) as acquisition:
            if enrolled and _enrollment(scope) is None:
                raise SnapshotError('Bybit dataset lock generation changed while waiting')
            yield acquisition


def _validate_aliases(aliases):
    for alias in aliases:
        try:
            if alias.resolve(strict=True) != SOURCE:
                raise SnapshotError('Bybit canonical alias no longer identifies its registered source')
        except OSError as error:
            raise SnapshotError('Bybit canonical alias is unavailable') from error


@contextmanager
def writer_guard(*paths, timeout_seconds: float = 180.0):
    """Guard only the canonical alias, its physical root, or exact E stage."""
    from stockagent.data_sync import workspace_source_handoff as handoff

    if not math.isfinite(timeout_seconds) or timeout_seconds < 0:
        raise ValueError('Bybit handoff lock timeout must be finite and nonnegative')
    normalized = [Path(os.path.abspath(os.fspath(path))) for path in paths if path is not None]
    used_aliases = [alias for alias in ALIASES if any(path == alias or path.is_relative_to(alias)
                                                       for path in normalized)]
    source = bool(used_aliases) or _uses_root(normalized, SOURCE)
    destination = _uses_root(normalized, DESTINATION)
    if not source and not destination:
        yield
        return
    if handoff.BYBIT_NAME not in handoff.registered_names():
        if destination:
            raise SnapshotError('Bybit E staging generation is not an active writer workspace')
        yield
        return
    _validate_aliases(used_aliases)
    with _writer_guard(SOURCE, timeout_seconds):
        _validate_aliases(used_aliases)
        if destination:
            with handoff.selected_source(handoff.BYBIT_NAME):
                journal = handoff.read_journal()
                if (not journal or journal.get('state') != 'active'
                        or Path(journal['destination']) != DESTINATION
                        or not handoff.provider_workspace.exact_mount(SOURCE, DESTINATION)):
                    raise SnapshotError('Bybit E staging generation is not an active writer workspace')
        yield
