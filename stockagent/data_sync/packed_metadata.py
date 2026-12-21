"""Disposable, bounded-RAM metadata indexes for the canonical packed pipeline.

The index is never a recovery authority: manifests/inventories/CAS retain that
role. Small releases keep the cheap in-memory path. Large ones spill to a
private local temporary directory instead of retaining millions of Python
objects (and swapping them to disk in an uncontrolled access pattern).
"""
from __future__ import annotations

import json
import hashlib
import os
import shutil
import sqlite3
import stat
import tempfile
import time
import uuid
from contextlib import closing, contextmanager
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from typing import Any, Generic, TypeVar

T = TypeVar("T")
DEFAULT_METADATA_MEMORY_ROWS = 32768
METADATA_SCRATCH_ROOT = Path('/var/tmp')


class MetadataWorkspaceCapacity(OSError):
    """Keep the observed E shortfall available to the scheduling owner."""

    def __init__(self, available_bytes: int, minimum_free_bytes: int, allocated_bytes: int, *,
                 checkpoint_bytes: int = 0):
        super().__init__("packed metadata scratch is below its free-space reserve")
        self.available_bytes = available_bytes
        self.minimum_free_bytes = minimum_free_bytes
        self.requested_growth_bytes = allocated_bytes + 4096
        self.checkpoint_bytes = checkpoint_bytes


def _metadata_scratch_location() -> tuple[Path, int, bool]:
    """Use enrolled E for future spills; never fall back after enrollment.

    Other nodes without an E enrollment keep their existing local scratch.
    This selects only a new disposable index, never relocates a live one.
    """
    from stockagent.data_sync import workspace_volume
    enrollment = workspace_volume.ENROLLMENT
    if enrollment.exists() or enrollment.is_symlink():
        config = workspace_volume.configuration()
        try:
            workspace_volume.admit(0, c=config)
        except workspace_volume.WorkspaceHeadroom as error:
            raise MetadataWorkspaceCapacity(min(error.physical_available_bytes, error.guest_available_bytes),
                error.minimum_free_bytes, 0) from error
        return (workspace_volume.path('verify', create=True),
                workspace_volume.scratch_write_reserve(config), True)
    return METADATA_SCRATCH_ROOT, 256 * 1024**2, False


def _canonical_scratch_parent(parent: Path) -> bool:
    # Old C indexes retain their exact retirement contract. An E index must
    # still be on the enrolled volume, but deletion must not demand free space.
    if parent == METADATA_SCRATCH_ROOT:
        return True
    from stockagent.data_sync import workspace_volume
    enrollment = workspace_volume.ENROLLMENT
    return ((enrollment.exists() or enrollment.is_symlink())
            and parent == workspace_volume.path('verify'))


def _scratch_document(path: Path) -> tuple[dict, str]:
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash
    info = payload_info(path)
    if (path.resolve(strict=True) != path.absolute() or info['uid'] != os.geteuid()
            or info['size'] > 16 * 1024**2 or info['mode'] & 0o022):
        raise ValueError('scratch provenance is not bounded owned metadata')
    digest = stable_payload_hash(path, info)
    value = json.loads(path.read_bytes())
    if payload_info(path) != info or not isinstance(value, dict):
        raise ValueError('scratch provenance changed during inspection')
    return value, digest


def _scratch_index_hash(path, expected, *, committed_bytes=None):
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash
    if committed_bytes is None:
        return stable_payload_hash(path, expected)
    if type(committed_bytes) is not int or not 0 < committed_bytes <= min(expected['size'], 65536):
        raise ValueError('empty metadata commitment exceeds the initial SQLite bound')
    if payload_info(path) != expected:
        raise ValueError('empty metadata index changed before commitment')
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    with os.fdopen(descriptor, 'rb') as stream:
        opened = os.fstat(stream.fileno())
        if (opened.st_dev, opened.st_ino) != (expected['device'], expected['inode']):
            raise ValueError('empty metadata index changed while opening')
        raw = stream.read(committed_bytes)
    if len(raw) != committed_bytes or payload_info(path) != expected:
        raise ValueError('empty metadata index changed during commitment')
    return hashlib.sha256(raw).hexdigest()


def plan_failed_metadata_scratch(scratch: Path, failed_attempt: Path | None = None, *, empty_index: bool = False,
                                 committed_only: bool = False) -> dict:
    """Explicit failed-operation indexes only; never discover/delete by prefix.

    These SQLite rows are disposable census/reuse metadata, not original
    observations, manifests or CAS. A retained canonical failed attempt must
    name this exact directory, and its activity must have been replaced. The
    existing producer never reopens an old TemporaryDirectory. Unknown roots,
    active/changed/shared files and other SQLite schemas remain protected.
    """
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash
    from stockagent.data_sync.materialized_cache import process_references_many
    import re

    if type(empty_index) is not bool or (empty_index and failed_attempt is not None):
        raise ValueError('select one explicit metadata retirement provenance')
    if type(committed_only) is not bool or committed_only and not empty_index:
        raise ValueError('committed metadata scope requires a proved empty initial database')
    if not empty_index and failed_attempt is None:
        raise ValueError('a superseded failure or explicit empty-index proof is required')
    scratch = scratch.absolute()
    if (not _canonical_scratch_parent(scratch.parent) or scratch.resolve(strict=True) != scratch
            or re.fullmatch(r'stockagent-packed-metadata-[a-z0-9_]{8}', scratch.name) is None):
        raise ValueError('not an explicit canonical metadata scratch directory')
    before = scratch.lstat()
    if (not stat.S_ISDIR(before.st_mode) or stat.S_IMODE(before.st_mode) != 0o700
            or before.st_uid != os.geteuid()):
        raise ValueError('metadata scratch is not an owned private directory')
    provenance = {}
    if not empty_index:
        failed_attempt = failed_attempt.absolute()
        attempt, attempt_sha = _scratch_document(failed_attempt)
        operation = failed_attempt.parent.parent.parent
        plan, plan_sha = _scratch_document(operation / 'plan.json')
        progress, _ = _scratch_document(operation / 'progress.json')
        dataset = failed_attempt.parent.name
        if (failed_attempt.parent.parent.name != 'attempts' or failed_attempt.suffix != '.json'
                or attempt.get('attempt_id') != failed_attempt.stem
                or plan.get('contract') != 'all_catalog_incremental_migration_v1'
                or progress.get('plan_sha256') != plan.get('plan_sha256')
                or dataset not in {row['dataset'] for row in plan['catalog']}
                or attempt.get('state') != 'waiting_retry' or attempt.get('error_type') != 'OSError'
                or attempt.get('error') != f"[Errno 24] Too many open files: '{scratch}'"
                or not attempt.get('finished_at_utc') or not attempt.get('owner_activity_id')
                or not progress.get('runtime_owner', {}).get('activity_id')
                or progress['runtime_owner']['activity_id'] == attempt['owner_activity_id']):
            raise ValueError('scratch has no exact superseded canonical failure provenance')
        provenance = {'failed_attempt': str(failed_attempt), 'failed_attempt_sha256': attempt_sha,
                      'operation_plan_sha256': plan_sha}
    if {p.name for p in scratch.iterdir()} != {'index.sqlite'}:
        raise ValueError('retain unknown metadata scratch members')
    database = scratch / 'index.sqlite'
    info = payload_info(database)
    # Older sqlite3-created files inherited 0644 inside the already-required
    # root-owned 0700 directory. That is equally private; never permit a
    # group/other writer, shared inode, or broaden populated-index provenance.
    modes = {0o600, 0o644} if empty_index else {0o600}
    if info['uid'] != os.geteuid() or info['nlink'] != 1 or info['mode'] not in modes or info['xattrs']:
        raise ValueError('metadata scratch index is shared or not private')
    keys = {(info['device'], info['inode'])}
    if process_references_many([scratch], inode_keys=keys, include_current_process=True):
        raise ValueError('metadata scratch still has a process reference')
    with closing(sqlite3.connect(database.as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
        schema = db.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name").fetchall()
        expected_table = ('CREATE TABLE entries (path BLOB PRIMARY KEY, kind TEXT NOT NULL, '
                          'size INTEGER NOT NULL, object_sha TEXT, bucket INTEGER, data TEXT NOT NULL) WITHOUT ROWID')
        expected = {('table', 'entries', 'entries', expected_table),
                    ('table', 'portable_walk', 'portable_walk',
                     'CREATE TABLE portable_walk (sort_key BLOB PRIMARY KEY, path BLOB NOT NULL) WITHOUT ROWID'),
                    ('index', 'changed_entries', 'entries',
                     'CREATE INDEX changed_entries ON entries(bucket,path) WHERE bucket IS NOT NULL'),
                    ('index', 'object_entries', 'entries',
                     'CREATE INDEX object_entries ON entries(object_sha,path)')}
        if (not schema or any(tuple(row) not in expected for row in schema)
                or ('table', 'entries', 'entries', expected_table) not in schema
                or db.execute('PRAGMA quick_check(1)').fetchall() != [('ok',)]
                or db.execute("SELECT 1 FROM entries WHERE kind NOT IN ('file','directory','symlink') LIMIT 1").fetchone()):
            raise ValueError('scratch is not an intact producer metadata index')
        if empty_index:
            # Interrupted, uncommitted spills can leave GB of trailing pages
            # behind an intact, empty initial SQLite database. Prove this exact
            # logical state, not emptiness by name, mtime or file size. A populated
            # index still needs its original superseded-operation provenance.
            committed = db.execute('PRAGMA page_count').fetchone()[0] * db.execute('PRAGMA page_size').fetchone()[0]
            if (db.execute('SELECT 1 FROM entries LIMIT 1').fetchone() is not None
                    or db.execute('PRAGMA freelist_count').fetchone()[0] != 0
                    or db.execute('PRAGMA user_version').fetchone()[0] != 0
                    or db.execute('PRAGMA application_id').fetchone()[0] != 0
                    or not 0 < committed <= min(info['size'], 65536)):
                raise ValueError('explicit empty-index proof requires the intact empty initial database')
            provenance = {'empty_index_reconstruction': {
                'schema': [list(row) for row in schema], 'logical_rows': 0,
                'committed_database_bytes': committed, 'trailing_bytes': info['size'] - committed}}
    hash_bytes = committed if committed_only else None
    digest = _scratch_index_hash(database, info, committed_bytes=hash_bytes)
    after = scratch.lstat()
    if (before.st_dev, before.st_ino, before.st_mtime_ns) != (after.st_dev, after.st_ino, after.st_mtime_ns):
        raise ValueError('metadata scratch directory changed during inspection')
    result = {'contract': ('empty_metadata_index_retirement_v2' if committed_only else
                          'empty_metadata_index_retirement_v1' if empty_index else 'failed_metadata_index_retirement_v1'),
              'state': 'eligible', 'scratch': str(scratch), **provenance,
              'directory_identity': [before.st_dev, before.st_ino],
              'index': {**info, 'sha256': digest}, 'source_data_files_deleted': 0,
              'cold_objects_deleted': 0}
    if committed_only:
        result.update(hash_scope='committed_empty_sqlite_pages', hash_bytes=hash_bytes,
                      uncommitted_tail_payload_verified=False)
    result['plan_sha256'] = hashlib.sha256(json.dumps(result, sort_keys=True).encode()).hexdigest()
    return result


def retire_failed_metadata_scratch(plan: dict, receipt: Path) -> dict:
    """Revalidate the exact plan, quarantine, recheck, then unlink one index."""
    from downloader.artifact_io import atomic_write_json
    from stockagent.data_sync.desync_snapshots import _fsync_directory
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash
    from stockagent.data_sync.materialized_cache import process_references_many

    if receipt.exists() or receipt.is_symlink():
        raise ValueError('retain the original metadata retirement receipt')
    scratch = Path(plan['scratch'])
    if receipt.absolute().is_relative_to(scratch):
        raise ValueError('retirement evidence must remain outside its disposable index')
    committed_only = plan.get('contract') == 'empty_metadata_index_retirement_v2'
    if plan.get('contract') in {'empty_metadata_index_retirement_v1', 'empty_metadata_index_retirement_v2'}:
        current_plan = plan_failed_metadata_scratch(scratch, empty_index=True, committed_only=committed_only)
    else:
        current_plan = plan_failed_metadata_scratch(scratch, Path(plan['failed_attempt']))
    if current_plan != plan:
        raise ValueError('metadata scratch retirement plan changed')
    quarantine = scratch.with_name('.retired-packed-metadata-' + uuid.uuid4().hex)
    result = {**plan, 'state': 'quarantine_planned', 'quarantine': str(quarantine),
              'allocated_bytes_reclaimed': 0, 'recoverability': 'rebuild_disposable_index_from_original_sources'}
    atomic_write_json(receipt, result, durable=True)
    scratch.rename(quarantine)
    _fsync_directory(scratch.parent)
    database = quarantine / 'index.sqlite'
    expected = plan['index']
    current = payload_info(database)
    # Rename can change directory timestamps, but not the index's own bytes.
    if ({p.name for p in quarantine.iterdir()} != {'index.sqlite'}
            or [quarantine.stat().st_dev, quarantine.stat().st_ino] != plan['directory_identity']
            or current != {k: v for k, v in expected.items() if k != 'sha256'}
            or _scratch_index_hash(database, current,
                committed_bytes=plan['hash_bytes'] if committed_only else None) != expected['sha256']
            or process_references_many([scratch, quarantine], inode_keys={(current['device'], current['inode'])},
                                       include_current_process=True)):
        raise ValueError('quarantined metadata changed or gained a reference; retained')
    if payload_info(database) != current:
        raise ValueError('metadata index changed before unlink; retained')
    database.unlink()
    _fsync_directory(quarantine)
    quarantine.rmdir()
    _fsync_directory(scratch.parent)
    result.update(state='retired', allocated_bytes_reclaimed=current['allocated'])
    atomic_write_json(receipt, result, durable=True)
    return result


def maintain_empty_metadata_scratch(root: Path, state: Path, *, apply=False, now=None,
                                    maximum_items=4, minimum_age_seconds=3600) -> dict:
    """Bounded discovery through the original empty-index plan/apply owner.

    A name/age only selects candidates. The complete original schema, empty
    committed state, full hash, inode and process-reference gates still decide
    retirement. Populated or unknown indexes remain untouched.
    """
    from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
    import re
    now = time.time() if now is None else now
    root, state = Path(root).absolute(), Path(state).absolute()
    if (not _canonical_scratch_parent(root) or root.resolve(strict=True) != root
            or type(maximum_items) is not int or not 1 <= maximum_items <= 16
            or type(minimum_age_seconds) is not int or minimum_age_seconds < 3600
            or type(apply) is not bool or state.is_relative_to(root)):
        raise ValueError('empty metadata maintenance scope differs')
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    if state.resolve(strict=True) != state:
        raise ValueError('metadata maintenance state redirected')
    candidates = []
    for path in root.iterdir():
        if not re.fullmatch(r'stockagent-packed-metadata-[a-z0-9_]{8}', path.name) or path.is_symlink():
            continue
        try:
            info = (path/'index.sqlite').lstat()
            if (stat.S_ISREG(info.st_mode) and now-max(info.st_mtime, info.st_ctime) >= minimum_age_seconds
                    and info.st_size > 65536):
                candidates.append((info.st_size, path))
        except FileNotFoundError:
            continue  # A live producer normally cleans its own temporary tree.
    candidates.sort(key=lambda row: (-row[0], str(row[1])))
    result = {'contract': 'stockagent.empty_metadata_maintenance.v1', 'state': 'checking',
        'observed_at_epoch': now, 'candidate_count': len(candidates), 'apply': apply,
        'source_data_files_deleted': 0, 'cold_objects_deleted': 0, 'results': []}
    for _, path in candidates[:maximum_items]:
        result.update(active_candidate=path.name, observed_at_epoch=time.time())
        atomic_write_json(state/'status.json', result, durable=False)
        try:
            plan = plan_failed_metadata_scratch(path, empty_index=True, committed_only=True)
            plan_path = state/(plan['plan_sha256']+'.plan.json')
            if plan_path.exists() or plan_path.is_symlink():
                if _scratch_document(plan_path)[0] != plan:
                    raise ValueError('existing metadata maintenance plan differs')
            else:
                atomic_write_json(plan_path, plan, durable=True)
            done = retire_failed_metadata_scratch(plan, state/(plan['plan_sha256']+'.result.json')) if apply else plan
            result['results'].append({'candidate': path.name, 'state': done['state'],
                'allocated_bytes_reclaimed': done.get('allocated_bytes_reclaimed', 0),
                'plan_sha256': plan['plan_sha256']})
        except (OSError, ValueError, sqlite3.Error, SnapshotError) as error:
            result['results'].append({'candidate': path.name, 'state': 'retained',
                'reason': str(error)[:240], 'error_type': type(error).__name__, 'allocated_bytes_reclaimed': 0})
    result.pop('active_candidate', None)
    retired = {}
    for receipt in state.glob('*.result.json'):
        value, _ = _scratch_document(receipt)
        if (value.get('contract') in {'empty_metadata_index_retirement_v1', 'empty_metadata_index_retirement_v2'}
                and value.get('state') == 'retired' and value.get('plan_sha256') == receipt.name[:-len('.result.json')]
                and value.get('source_data_files_deleted') == 0 and value.get('cold_objects_deleted') == 0
                and type(value.get('allocated_bytes_reclaimed')) is int and value['allocated_bytes_reclaimed'] >= 0):
            retired[value['plan_sha256']] = value['allocated_bytes_reclaimed']
    result.update(state='checked', observed_at_epoch=time.time(),
        allocated_bytes_reclaimed=sum(row['allocated_bytes_reclaimed'] for row in result['results']),
        cumulative_allocated_bytes_reclaimed=sum(retired.values()), retired_indexes_total=len(retired))
    atomic_write_json(state/'status.json', result, durable=True)
    return result


def volatile_growth_bytes(tmpfs: Path | None = None) -> int:
    """Additional bytes, never a total index size or a reservation.

    The kernel already charges resident pages, tmpfs files and other jobs.
    Re-sample at batch boundaries. Retain the codec's margin between samples.
    """
    from stockagent.data_sync.packed_sqlite_delta import BLOCK, resident_memory_headroom
    try:
        free = resident_memory_headroom()
        if tmpfs is not None:
            free = min(free, shutil.disk_usage(tmpfs).free)
        return max(0, (free - 16 * BLOCK) // 2)
    except (OSError, ValueError, IndexError):
        return 0


class MetadataRows(Generic[T]):
    def __init__(self, encode: Callable[[T], dict], decode: Callable[[dict], T], *,
                 memory_rows: int = DEFAULT_METADATA_MEMORY_ROWS,
                 memory_guard: Callable[[], bool] | None = None, volatile_index_bytes: int = 0,
                 elastic_volatile: bool = False):
        if type(memory_rows) is not int or memory_rows < 1:
            raise ValueError("metadata memory bound must be positive")
        if type(volatile_index_bytes) is not int or volatile_index_bytes < 0:
            raise ValueError("invalid volatile metadata index limit")
        self._encode, self._decode = encode, decode
        self._limit = memory_rows
        self._memory_guard = memory_guard
        self._volatile_index_bytes = volatile_index_bytes
        # Explicit limits on general-purpose readers remain strict. Only the
        # publisher can request measured growth for a disposable RAM index.
        self._elastic = bool(volatile_index_bytes and elastic_volatile)
        self._next_update_check = 0
        self._next_upsert_check = 0
        self._resume_decision = None
        self._rows: list[T] = []
        self._buckets: dict[str, int] = {}
        self._hints: dict[str, T] | None = None
        self._positions: dict[str, int] | None = None
        self._groups: dict[int, list[T]] | None = None
        self._objects: dict[str, list[T]] | None = None
        self._db: sqlite3.Connection | None = None
        self._scratch: tempfile.TemporaryDirectory | None = None
        self._scratch_root = METADATA_SCRATCH_ROOT
        self._scratch_reserve = 256 * 1024**2
        self._workspace_scratch = False
        self._next_physical_check = 0.0
        self._count = 0
        self._work_index = self._object_index = False
        self._tracking_changes = False
        self._change_tracking_budget = 0
        self._cursors: set[sqlite3.Cursor] = set()

    @property
    def spilled(self) -> bool:
        return self._db is not None

    @property
    def large_publication(self) -> bool:
        """The bounded index is large enough to amortize buffered routing."""
        return self.spilled and self._count >= max(256, 4 * self._limit)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self._rows.clear()
        self._positions = None
        self._buckets.clear()
        self._groups = self._objects = None
        if self._hints is not None:
            self._hints.clear()
        if self._db is not None:
            for cursor in self._cursors:
                cursor.close()
            self._cursors.clear()
            self._db.close()
            self._db = None
        if self._scratch is not None:
            self._scratch.cleanup()
            self._scratch = None

    @staticmethod
    def _key(path: str) -> bytes:
        # UTF-8 preserves Python's codepoint ordering, including a surrogate
        # escape in a Linux filename. SQLite TEXT cannot represent surrogates.
        return path.encode("utf-8", errors="surrogatepass")

    def _record(self, value: T, bucket: int | None = None):
        row = self._encode(value)
        path = row["path"]
        if path.isascii() and path.isprintable() and '"' not in path and '\\' not in path:
            # SQLite's BLOB key already holds this exact path. Keep escaped
            # paths in the JSON so the UTF-8 output bound remains inexpensive.
            row = row.copy()
            del row['path']
        storage = row.get("storage") or {}
        return (self._key(path), row["kind"], int(row.get("size", 0)),
                storage.get("object_sha256"), bucket,
                json.dumps(row, ensure_ascii=True, separators=(",", ":")))

    def _decode_record(self, key: bytes, payload: str) -> T:
        row = json.loads(payload)
        # Sealed checkpoints made before this layout still carry the path in
        # their JSON. Their database schema and exact SHA remain valid.
        if 'path' not in row:
            row['path'] = key.decode('utf-8', errors='surrogatepass')
        return self._decode(row)

    def _spill(self, *, allow_volatile=True):
        # mkdtemp creates mode 0700. Only reconstructible metadata lives here;
        # no source file or authoritative cold object is copied or removed.
        # /tmp is tmpfs on penguin. E is the enrolled native SSD workspace;
        # retain /var/tmp only on nodes without this enrollment.
        if allow_volatile and self._volatile_index_bytes:
            self._open_index(volatile=True)
        else:
            self._scratch_root, self._scratch_reserve, self._workspace_scratch = _metadata_scratch_location()
            self._next_physical_check = time.monotonic() + 60
            self._check_space()
            self._scratch = tempfile.TemporaryDirectory(prefix="stockagent-packed-metadata-", dir=self._scratch_root)
            self._open_index()
        self._db.execute("CREATE TABLE entries (path BLOB PRIMARY KEY, kind TEXT NOT NULL, "
                         "size INTEGER NOT NULL, object_sha TEXT, bucket INTEGER, data TEXT NOT NULL) "
                         "WITHOUT ROWID")
        self._db.executemany("INSERT INTO entries VALUES (?,?,?,?,?,?)",
                             (self._record(row) for row in self._rows))
        self._rows.clear()
        self._positions = None

    def use_publisher_headroom(self):
        """Opt in before collecting the first disposable retry hint only."""
        if self._db is not None or self._rows or self._count or not self._volatile_index_bytes:
            raise ValueError("requires a new volatile publisher index")
        self._elastic = True

    def _set_volatile_window(self):
        pages = self._db.execute("PRAGMA page_count").fetchone()[0]
        extra = volatile_growth_bytes() // self._page_size
        if not extra:
            error = sqlite3.OperationalError("volatile index exhausted live memory headroom")
            error.sqlite_errorcode = sqlite3.SQLITE_FULL
            error.sqlite_errorname = "SQLITE_FULL"
            raise error
        limit = min(4294967294, pages + extra)  # SQLite's physical page ceiling
        self._db.execute(f"PRAGMA max_page_count={limit}").fetchone()
        self._next_update_check = self._db.total_changes + 8192

    def _open_index(self, *, volatile=False):
        self._db = sqlite3.connect(':memory:' if volatile else str(Path(self._scratch.name) / 'index.sqlite'))
        if volatile:
            self._page_size = self._db.execute("PRAGMA page_size").fetchone()[0]
            if self._elastic:
                self._set_volatile_window()
            else:
                self._db.execute(f"PRAGMA max_page_count={max(1, self._volatile_index_bytes // self._page_size)}")
        self._db.execute("PRAGMA journal_mode=OFF")
        self._db.execute("PRAGMA synchronous=OFF")
        self._db.execute("PRAGMA temp_store=FILE")
        self._db.execute("PRAGMA cache_size=-8192")

    def census_index(self):
        """Return the current committed disposable index before routing mutates it."""
        if self._db is None or self._scratch is None:
            return None
        self._db.commit()
        return Path(self._scratch.name)/'index.sqlite'

    def serialized_rows_bound(self):
        """Bound the smaller publication JSON rows using the stored superset."""
        index = self.census_index()
        if index is not None:
            stored = index.stat().st_size
        elif self._db is not None:
            stored = (self._db.execute("PRAGMA page_count").fetchone()[0]
                      * self._db.execute("PRAGMA page_size").fetchone()[0])
        else:
            stored = sum(len(key) + len(payload) for key, _, _, _, _, payload
                         in map(self._record, self._rows))
        # The key covers the path bytes. Budget JSON field syntax and newline
        # for every row, including any rows restored from legacy checkpoints.
        return stored + 11 * self._count

    def volatile_census_bytes(self):
        if self._db is None or self._scratch is not None:
            return 0
        self._db.commit()
        return (self._db.execute('PRAGMA page_count').fetchone()[0]
                * self._db.execute('PRAGMA page_size').fetchone()[0])

    def backup_volatile_census(self, target: Path, progress):
        if self._db is None or self._scratch is not None:
            raise ValueError('a volatile census index is required')
        with closing(sqlite3.connect(target)) as output:
            self._db.backup(output, pages=4096, progress=progress)

    def can_resume_volatile_census(self, size):
        if self._elastic:
            # Checkpoint calls twice for one image. Do not change routing
            # between those calls: RAM-only images must never spill to E.
            if self._resume_decision is None or self._resume_decision[0] != size:
                self._resume_decision = size, 0 < size <= volatile_growth_bytes()
            return self._resume_decision[1]
        return 0 < size <= self._volatile_index_bytes

    def resume_volatile_census(self, count, source: Path, progress):
        if self._count or self._db is not None:
            raise ValueError('a census index may only restore into an empty collector')
        self._open_index(volatile=True)
        with closing(sqlite3.connect(source.as_uri() + '?mode=ro&immutable=1', uri=True)) as index:
            if self._elastic:
                page = index.execute("PRAGMA page_size").fetchone()[0]
                def checked(status, remaining, pages):
                    if remaining * page > volatile_growth_bytes():
                        error = sqlite3.OperationalError("census restore exhausted live memory headroom")
                        error.sqlite_errorcode = sqlite3.SQLITE_FULL
                        error.sqlite_errorname = "SQLITE_FULL"
                        raise error
                    if progress is not None:
                        progress(status, remaining, pages)
                index.backup(self._db, pages=4096, progress=checked)
                self._page_size = page
                self._set_volatile_window()
            else:
                index.backup(self._db, pages=4096, progress=progress)
        self._count = count

    def resume_census_index(self, count, copy):
        if self._count or self._db is not None:
            raise ValueError('a census index may only restore into an empty collector')
        self._spill(allow_volatile=False)
        path = Path(self._scratch.name)/'index.sqlite'
        self._db.close()
        self._db = None
        copy(path)
        self._open_index()
        self._count = count

    def _check_space(self):
        if self._db is not None and self._scratch is None:
            if self._elastic:
                self._set_volatile_window()
            return  # A volatile index has a SQLite page limit and no persistent scratch bytes.
        # A local statvfs check per 8192 rows is cheap. Recheck native backing
        # and enrollment at most once per minute, not once per database row.
        if self._workspace_scratch and time.monotonic() >= self._next_physical_check:
            from stockagent.data_sync.workspace_volume import WorkspaceHeadroom, admit
            try:
                admit(0)
            except WorkspaceHeadroom as error:
                allocated = (Path(self._scratch.name)/'index.sqlite').stat().st_blocks * 512
                raise MetadataWorkspaceCapacity(min(error.physical_available_bytes, error.guest_available_bytes),
                    error.minimum_free_bytes, allocated) from error
            self._next_physical_check = time.monotonic() + 60
        available = shutil.disk_usage(self._scratch_root).free
        if available < self._scratch_reserve:
            if self._workspace_scratch:
                allocated = ((Path(self._scratch.name) / "index.sqlite").stat().st_blocks * 512
                             if self._scratch is not None else 0)
                raise MetadataWorkspaceCapacity(available, self._scratch_reserve, allocated)
            raise OSError("packed metadata scratch is below its free-space reserve")

    def append(self, value: T):
        if (self._db is None and self._memory_guard is not None
                and self._count % 8192 == 0 and not self._memory_guard()):
            self._spill()
        if self._db is None and len(self._rows) == self._limit:
            self._spill()
        if self._db is None:
            if self._positions is not None:
                self._positions[self._encode(value)["path"]] = len(self._rows)
            self._rows.append(value)
        else:
            if self._count % 8192 == 0:
                self._check_space()
            self._db.execute("INSERT INTO entries VALUES (?,?,?,?,?,?)", self._record(value))
        self._count += 1
        self._groups = self._objects = None

    def upsert(self, value: T):
        """Last donor wins by logical path, without a whole-inventory dict.

        Use before consuming file hints. Only the bounded in-memory branch
        needs a second key index; spilled rows use their existing primary key.
        """
        if self._hints is not None:
            raise ValueError("metadata hints have already been consumed")
        if self._db is None:
            if self._positions is None:
                self._positions = {self._encode(row)["path"]: index
                                   for index, row in enumerate(self._rows)}
            position = self._positions.get(self._encode(value)["path"])
            if position is None:
                self.append(value)
            else:
                self._rows[position] = value
        else:
            # Input seals can contain the same path repeatedly. Unique row
            # count may stall exactly on a sampling boundary (or one short).
            # Count writes, including replacements, on this private database.
            writes = self._db.total_changes
            if writes >= self._next_upsert_check:
                self._check_space()
                self._next_upsert_check = writes + 8192
            record = self._record(value)
            inserted = self._db.execute("INSERT OR IGNORE INTO entries VALUES (?,?,?,?,?,?)", record)
            if inserted.rowcount:
                self._count += 1
            else:
                path, kind, size, digest, _bucket, payload = record
                self._db.execute("UPDATE entries SET kind=?,size=?,object_sha=?,data=? WHERE path=?",
                                 (kind, size, digest, payload, path))
        self._groups = self._objects = None

    def lookup(self, path: str) -> T | None:
        """Non-consuming indexed lookup for reusable immutable content hints."""
        if self._hints is not None:
            raise ValueError('non-consuming lookup must precede hint consumption')
        if self._db is not None:
            key = self._key(path)
            found = self._db.execute('SELECT data FROM entries WHERE path=?', (key,)).fetchone()
            return self._decode_record(key, found[0]) if found else None
        if self._positions is None:
            self._positions = {self._encode(row)['path']: index for index, row in enumerate(self._rows)}
        position = self._positions.get(path)
        return self._rows[position] if position is not None else None

    def extend(self, values: Iterable[T]):
        values = iter(values)
        for value in values:
            self.append(value)
            if self._db is not None:
                break
        else:
            return
        # One cursor/SQLite call for the remaining stream. Keep incremental
        # insertion semantics on a duplicate or encoder failure: successful
        # preceding rows remain visible and the count matches those rows.
        before = self._db.total_changes
        start = self._count
        def records():
            for number, value in enumerate(values, start):
                if number % 8192 == 0:
                    self._check_space()
                yield self._record(value)
                self._count += 1
        try:
            with closing(self._db.cursor()) as cursor:
                cursor.executemany("INSERT INTO entries VALUES (?,?,?,?,?,?)", records())
        finally:
            self._count = start + self._db.total_changes - before
            self._groups = self._objects = None

    def sort(self, *, key):
        if self._db is None:
            self._rows.sort(key=key)
            self._positions = None

    def __len__(self):
        return self._count

    def confirm_resumed_count(self, physical: int, retained: int) -> None:
        """Require an exact streamed count or a legacy receipt including retained history."""
        if self._count == physical:
            return
        if self._db is None or retained < 1 or self._count != physical + retained:
            raise ValueError('resumed physical census row count changed')
        self._count = physical

    def _query(self, clause: str = "", parameters=()) -> Iterator[T]:
        return self._query_rows("SELECT path,data FROM entries " + clause + " ORDER BY path", parameters)

    def _query_rows(self, sql, parameters) -> Iterator[T]:
        cursor = self._db.execute(sql, parameters)
        self._cursors.add(cursor)
        try:
            for key, payload in cursor:
                yield self._decode_record(key, payload)
        finally:
            if cursor in self._cursors:
                self._cursors.remove(cursor)
                cursor.close()

    def __iter__(self) -> Iterator[T]:
        if self._db is None:
            yield from self._rows
        else:
            yield from self._query()

    def ordered_path_kinds(self) -> Iterator[tuple[str, str]]:
        """Read just the ordered keys for a frozen workspace coverage check."""
        if self._db is None:
            for value in self._rows:
                row = self._encode(value)
                yield row['path'], row['kind']
            return
        cursor = self._db.execute('SELECT path,kind FROM entries ORDER BY path')
        self._cursors.add(cursor)
        try:
            for key, kind in cursor:
                yield key.decode('utf-8', errors='surrogatepass'), kind
        finally:
            if cursor in self._cursors:
                self._cursors.remove(cursor)
                cursor.close()

    def in_publication_order(self) -> Iterator[T]:
        """Bounded sorted batches for updating only already-yielded members.

        The publisher keeps every path fixed during routing. Reading a short
        batch before those updates avoids repeatedly repositioning SQLite's
        active table cursor after each row/page rewrite. General iteration
        retains its existing visibility semantics.
        """
        if self._db is None:
            yield from self._rows
            return
        cursor = self._db.execute('SELECT path,data FROM entries ORDER BY path')
        self._cursors.add(cursor)
        try:
            while True:
                batch, size = [], 0
                while len(batch) < 256 and size < 4 * 1024**2:
                    row = cursor.fetchone()
                    if row is None:
                        break
                    batch.append(row)
                    size += len(row[0]) + len(row[1])
                if not batch:
                    break
                for key, payload in batch:
                    yield self._decode_record(key, payload)
        finally:
            if cursor in self._cursors:
                self._cursors.remove(cursor)
                cursor.close()

    @contextmanager
    def ordered_file_hints(self):
        """Merge a dense sorted source against immutable hints in O(N+M)."""
        if self._hints is not None:
            raise ValueError('ordered hints must precede consuming hints')
        def file_rows():
            if self._db is None:
                for value in self._rows:
                    row = self._encode(value)
                    if row['kind'] == 'file':
                        yield self._key(row['path']), value
                return
            cursor = self._db.execute("SELECT path,data FROM entries WHERE kind='file' ORDER BY path")
            self._cursors.add(cursor)
            try:
                yield from cursor
            finally:
                if cursor in self._cursors:
                    self._cursors.remove(cursor)
                    cursor.close()

        decode = self._decode_record if self._db is not None else lambda key, value: value
        with closing(file_rows()) as iterator:
            current, last = next(iterator, None), None

            def lookup(path):
                nonlocal current, last
                key = self._key(path)
                if last is not None and key <= last:
                    raise ValueError('ordered hint requests must be strictly increasing')
                last = key
                while current is not None and current[0] < key:
                    current = next(iterator, None)
                if current is not None and current[0] == key:
                    value = decode(*current)
                    current = next(iterator, None)
                    return value
                return None

            yield lookup

    def portable_census_columns(self):
        """Sort the sealed projection only. Never put pack addresses in the portable digest.

        Legacy rows carrying explicit paths and links retain their normal decoder.
        The ordinal and storage columns come from the same SQLite snapshot.
        """
        if self._db is None:
            for row in self.in_census_order():
                yield row.census_order, row.kind, row.path, row.size, row.target
            return
        self._db.commit()
        cursor = self._db.execute("""
            SELECT json_extract(data,'$.census_order') AS ordinal, kind, path, size,
                   CASE WHEN kind IN ('file','directory')
                          AND json_type(data,'$.census_order')='integer'
                          AND json_type(data,'$.path') IS NULL
                          AND json_type(data,'$.target') IS NULL
                          AND json_extract(data,'$.kind')=kind
                          AND json_type(data,'$.size')='integer'
                          AND json_extract(data,'$.size')=size
                        THEN NULL ELSE data END
            FROM entries ORDER BY ordinal
        """)
        self._cursors.add(cursor)
        try:
            for order, kind, key, size, payload in cursor:
                if payload is None:
                    yield order, kind, key.decode("utf-8", errors="surrogatepass"), size, None
                else:
                    row = self._decode_record(key, payload)
                    yield row.census_order, row.kind, row.path, row.size, row.target
        finally:
            if cursor in self._cursors:
                self._cursors.remove(cursor)
                cursor.close()

    def in_census_order(self) -> Iterator[T]:
        """Original portable scan order without retaining a second inventory.

        Used only by explicitly observed private controls whose sealed sizes
        can differ from the earlier census. SQLite's bounded FILE sorter keeps
        this pass independent of source mutations and Python row count.
        """
        if self._db is None:
            yield from sorted(self._rows, key=lambda value: self._encode(value)['census_order'])
        else:
            self._db.commit()
            cursor = self._db.execute("SELECT path,data FROM entries "
                                      "ORDER BY CAST(json_extract(data,'$.census_order') AS INTEGER)")
            self._cursors.add(cursor)
            try:
                for key, payload in cursor:
                    yield self._decode_record(key, payload)
            finally:
                if cursor in self._cursors:
                    self._cursors.remove(cursor)
                    cursor.close()

    def checked_census_rows(self):
        """Validate the discarded physical permutation during normal binding.

        A virtual union later computes the portable digest over every logical
        row. Physical census numbers still have to be a complete permutation.
        One bit per row replaces a second sorted decode solely for that check.
        """
        from stockagent.data_sync.desync_snapshots import SnapshotError
        expected = len(self)
        seen = bytearray((expected + 7) // 8)
        total = 0
        for total, row in enumerate(self, 1):
            order = row.census_order
            if type(order) is not int or not 0 <= order < expected:
                raise SnapshotError('observed cohort lost its complete census order')
            slot, bit = order >> 3, 1 << (order & 7)
            if seen[slot] & bit:
                raise SnapshotError('observed cohort lost its complete census order')
            seen[slot] |= bit
            yield row
        if total != expected:
            raise SnapshotError('observed cohort lost its complete census order')
        if self._db is not None:
            self._db.commit()

    def portable_union_summary(self) -> dict:
        """Fingerprint an immutable, merged SQLite tree without reading storage addresses.

        Consecutive siblings already have the right order in the path index.
        Sort bounded runs, not full paths plus back-pointers for every leaf.
        The private workspace, growth checks and portable walk ABI are unchanged.
        """
        import zlib

        db = self._db
        if db is None:
            raise ValueError("portable union requires a spilled index")
        counts = dict(files=0, directories=0, symlinks=0, logical_bytes=0)
        # payload path is present in older rows and for nontrivial names.
        # For those, compare against the original decoder rather than relying on
        # SQLite text conversion of escaped or surrogate code points.
        scan = """
            SELECT path,kind,size,
                   CASE WHEN json_type(data,'$.path') IS NULL
                          AND json_extract(data,'$.kind')=kind
                          AND json_type(data,'$.size')='integer'
                          AND json_extract(data,'$.size')=size
                        THEN NULL ELSE data END
            FROM entries ORDER BY path
        """

        def runs():
            parents = {}
            last = None
            body = bytearray()
            total = 0
            with closing(db.execute(scan)) as cursor:
                for total, (key, kind, size, payload) in enumerate(cursor, 1):
                    if total % 8192 == 0:
                        self._check_space()
                    if (not isinstance(key, bytes) or not key or b'\0' in key
                            or key.startswith(b'/') or key.endswith(b'/') or b'//' in key
                            or kind not in ('file', 'directory') or type(size) is not int or size < 0):
                        raise ValueError('invalid portable union row')
                    if payload is not None:
                        row = self._decode_record(key, payload)
                        if (self._key(row.path), row.kind, row.size) != (key, kind, size):
                            raise ValueError('portable union projection differs from its row')
                    parent, _, leaf = key.rpartition(b'/')
                    if leaf in (b'.', b'..') or (parent and parent not in parents):
                        raise ValueError('logical inventory parent is not a directory')
                    if kind == 'directory':
                        # All children begin with the parent's bytes. Once the
                        # sorted scan leaves a prefix it can never return. Keep
                        # prefixes even across punctuation siblings (a!, a/, a0).
                        while parents and not key.startswith(next(reversed(parents))):
                            parents.popitem()
                        parents[key] = None
                        counts['directories'] += 1
                        flag, tag, size = b'\0', b'D\0', 0
                    else:
                        counts['files'] += 1
                        counts['logical_bytes'] += size
                        flag, tag = b'\1', b'F\0'
                    if last != (parent, flag) or len(body) >= 64 * 1024:
                        if body:
                            yield rank, start, zlib.compress(body, 1) if len(body) >= 1024 else bytes(body), len(body)
                            body.clear()
                        # NUL separates components and ranks before all child
                        # bytes. Directories, files, then sorted subtrees.
                        rank = (b'\2' + parent.replace(b'/', b'\0\2') + b'\0' if parent else b'') + flag
                        last, start = (parent, flag), total
                    name = key if key.isascii() else key.decode('utf-8', 'surrogatepass').encode('utf-8', 'surrogateescape')
                    body.extend(tag + name + b'\0' + str(size).encode('ascii') + b'\0\n')
                if body:
                    yield rank, start, bytes(body), 0
            if total != len(self):
                raise ValueError('portable union row count changed')

        digest = hashlib.sha256()
        db.execute('CREATE TABLE portable_runs (rank BLOB, start INTEGER, body BLOB NOT NULL, '
                   'raw_length INTEGER NOT NULL, PRIMARY KEY(rank,start)) WITHOUT ROWID')
        try:
            with closing(db.cursor()) as write:
                write.executemany('INSERT INTO portable_runs VALUES (?,?,?,?)', runs())
            with closing(db.execute('SELECT body,raw_length FROM portable_runs ORDER BY rank,start')) as cursor:
                for chunk, length in cursor:
                    if length >= 1024:
                        chunk = zlib.decompress(chunk)
                        if len(chunk) != length:
                            raise ValueError('invalid portable union block')
                    digest.update(chunk)
        except BaseException as failure:
            # SQLITE_FULL can invalidate this journal_mode=OFF scratch DB.
            # Preserve the first exception for the owner's capacity policy.
            try:
                db.execute('DROP TABLE portable_runs')
            except sqlite3.Error as cleanup:
                failure.add_note(f"portable_runs cleanup failed ({getattr(cleanup, 'sqlite_errorname', type(cleanup).__name__)})")
            raise
        db.execute('DROP TABLE portable_runs')
        return dict(counts, portable_fingerprint_sha256=digest.hexdigest())

    def in_portable_walk_order(self) -> Iterator[T]:
        """Order a link-free tree as os.walk without holding it in Python RAM.

        The SQLite sorter spills to the enrolled metadata workspace.  Paths
        are BLOB keys so unusual Linux names keep Python's string ordering.
        This is a disposable ordering, not a new authoritative index.
        """
        def walk_key(path, kind):
            if kind not in ('file', 'directory'):
                raise ValueError('portable virtual union does not support symlinks')
            parts = path.split('/')
            encode = lambda part: part.encode('utf-8', errors='surrogatepass') + b'\0'
            return b''.join(b'\2' + encode(part) for part in parts[:-1]) + (
                b'\0' if kind == 'directory' else b'\1') + encode(parts[-1])

        if self._db is None:
            def memory_key(value):
                row = self._encode(value)
                return walk_key(row['path'], row['kind'])
            yield from sorted(self._rows, key=memory_key)
        else:
            # Keep the sort index inside the already admitted E workspace
            # database. SQLite's generic ORDER BY sorter may otherwise put
            # its temporary file on the small WSL/C filesystem.
            self._db.execute('CREATE TABLE portable_walk (sort_key BLOB PRIMARY KEY, '
                             'path BLOB NOT NULL) WITHOUT ROWID')
            try:
                def records():
                    with closing(self._db.execute('SELECT path,kind FROM entries ORDER BY path')) as read:
                        for index, (path, kind) in enumerate(read, 1):
                            if index % 8192 == 0:
                                self._check_space()
                            yield walk_key(path.decode('utf-8', errors='surrogatepass'), kind), path
                self._db.executemany('INSERT INTO portable_walk VALUES (?,?)', records())
                cursor = self._db.execute('SELECT e.path,e.data FROM portable_walk AS w '
                    'CROSS JOIN entries AS e ON e.path=w.path ORDER BY w.sort_key')
                self._cursors.add(cursor)
                try:
                    for key, payload in cursor:
                        yield self._decode_record(key, payload)
                finally:
                    if cursor in self._cursors:
                        self._cursors.remove(cursor)
                        cursor.close()
            finally:
                self._db.execute('DROP TABLE portable_walk')

    def require_directory_parents(self):
        """Reject a logical path whose parent was replaced or omitted."""
        if self._db is None:
            kinds = {self._encode(value)['path']: self._encode(value)['kind'] for value in self._rows}
            for path in kinds:
                parent = path.rpartition('/')[0]
                if parent and kinds.get(parent) != 'directory':
                    raise ValueError(f'logical inventory parent is not a directory: {parent}')
            return
        self._db.create_function('stockagent_parent', 1,
            lambda path: bytes(path).rpartition(b'/')[0], deterministic=True)
        row = self._db.execute("SELECT e.path FROM entries AS e LEFT JOIN entries AS p "
            "ON p.path=stockagent_parent(e.path) WHERE stockagent_parent(e.path) != X'' "
            "AND (p.path IS NULL OR p.kind != 'directory') LIMIT 1").fetchone()
        if row is not None:
            raise ValueError('logical inventory parent is not a directory: '
                             + bytes(row[0]).decode('utf-8', errors='surrogatepass'))

    def update(self, value: T, *, changed_bucket: int | None = None):
        if self._db is None:
            # In-memory entries retain object identity and are mutated by the
            # caller. Only the bounded changed-file routing needs an index.
            if changed_bucket is not None:
                self._buckets[self._encode(value)["path"]] = changed_bucket
                self._groups = None
            self._objects = None
        else:
            if self._elastic and self._scratch is None and self._db.total_changes >= self._next_update_check:
                self._set_volatile_window()
            path, kind, size, digest, bucket, payload = self._record(value, changed_bucket)
            if changed_bucket is None:
                # Merely naming bucket in SET makes SQLite maintain the large
                # changed_entries index, even when COALESCE retains its value.
                # Packing changes storage, not the already selected grouping.
                result = self._db.execute("UPDATE entries SET kind=?,size=?,object_sha=?,data=? WHERE path=?",
                                          (kind, size, digest, payload, path))
            else:
                if self._tracking_changes:
                    self._change_tracking_budget -= 1
                    if self._change_tracking_budget < 0:
                        # Dense revisions are faster with the ordinary bulk-built
                        # index. The authoritative bucket is updated in both paths.
                        self._db.execute("DROP TRIGGER track_publication_bucket")
                        self._db.execute("DROP TRIGGER track_publication_size")
                        self._tracking_changes = False
                result = self._db.execute("UPDATE entries SET kind=?,size=?,object_sha=?,bucket=?,data=? WHERE path=?",
                                          (kind, size, digest, bucket, payload, path))
            if result.rowcount != 1:
                raise ValueError("metadata update does not identify one census member")

    def update_many(self, values: Iterable[T]):
        """Update an already-routed group without touching its bucket index.

        Consume records one at a time in SQLite's existing transaction; no
        second inventory, commit or durability authority is introduced. A
        missing path still rejects the publication, as individual updates do.
        """
        if self._db is None:
            for value in values:
                self.update(value)
            return
        count = 0
        def records():
            nonlocal count
            for value in values:
                if self._elastic and self._scratch is None and self._db.total_changes >= self._next_update_check:
                    self._set_volatile_window()
                path, kind, size, digest, _, payload = self._record(value)
                count += 1
                yield kind, size, digest, payload, path
        result = self._db.executemany("UPDATE entries SET kind=?,size=?,object_sha=?,data=? WHERE path=?",
                                      records())
        if result.rowcount != count:
            raise ValueError("metadata updates do not identify every census member")

    def clear_changed_groups(self):
        """A resumed routing pass selects its changed groups from current objects."""
        self._buckets.clear()
        self._groups = None
        if self._db is not None:
            self._db.execute('UPDATE entries SET bucket=NULL WHERE bucket IS NOT NULL')

    def begin_incremental_routing(self):
        """Track this pass's changed keys as they are assigned on a spilled census."""
        if self._db is None or self._work_index or self._tracking_changes:
            return
        if self._db.execute("SELECT 1 FROM sqlite_schema WHERE type='index' AND name='changed_entries'").fetchone():
            self._work_index = True  # An older census already paid for the full index.
            return
        # Keep reconstruction metadata in the admitted database (E or capped
        # SQLite RAM). A restored census can contain a previous pass's work.
        self._db.execute("DROP TABLE IF EXISTS publication_changes")
        self._db.execute("CREATE TABLE publication_changes (bucket INTEGER NOT NULL,path BLOB NOT NULL,"
                         "size INTEGER NOT NULL,PRIMARY KEY(bucket,path)) WITHOUT ROWID")
        self._db.execute("""CREATE TEMP TRIGGER track_publication_bucket AFTER UPDATE OF bucket ON main.entries BEGIN
            DELETE FROM publication_changes WHERE OLD.bucket IS NOT NEW.bucket AND bucket=OLD.bucket AND path=OLD.path;
            INSERT OR REPLACE INTO publication_changes SELECT NEW.bucket,NEW.path,NEW.size WHERE NEW.bucket IS NOT NULL;
        END""")
        self._db.execute("""CREATE TEMP TRIGGER track_publication_size AFTER UPDATE OF size ON main.entries
            WHEN NEW.bucket IS NOT NULL AND OLD.size != NEW.size BEGIN
            UPDATE publication_changes SET size=NEW.size WHERE bucket=NEW.bucket AND path=NEW.path;
        END""")
        self._change_tracking_budget = max(128, self._count // 16)
        self._tracking_changes = True

    def changed_groups(self) -> list[tuple[int, int, int]]:
        if self._db is not None:
            if self._tracking_changes:
                return list(self._db.execute("SELECT bucket,COUNT(*),SUM(size) FROM publication_changes "
                                             "GROUP BY bucket ORDER BY bucket"))
            if not self._work_index:
                self._db.execute("CREATE INDEX IF NOT EXISTS changed_entries ON entries(bucket,path) "
                                 "WHERE bucket IS NOT NULL")
                self._work_index = True
            return list(self._db.execute("SELECT bucket,COUNT(*),SUM(size) FROM entries "
                                         "WHERE bucket IS NOT NULL GROUP BY bucket ORDER BY bucket"))
        if self._groups is None:
            self._groups = {}
            for value in self._rows:
                bucket = self._buckets.get(self._encode(value)["path"])
                if bucket is not None:
                    self._groups.setdefault(bucket, []).append(value)
        return [(bucket, len(group), sum(int(self._encode(row).get("size", 0)) for row in group))
                for bucket, group in sorted(self._groups.items())]

    def changed(self, bucket: int) -> Iterator[T]:
        if self._tracking_changes:
            yield from self._query_rows("SELECT w.path,e.data FROM publication_changes AS w "
                "CROSS JOIN entries AS e ON e.path=w.path WHERE w.bucket=? ORDER BY w.path", (bucket,))
        elif self._db is not None:
            yield from self._query("WHERE bucket=?", (bucket,))
        elif self._groups is not None:
            yield from self._groups.get(bucket, ())
        else:
            for value in self._rows:
                if self._buckets.get(self._encode(value)["path"]) == bucket:
                    yield value

    def take_file_hint(self, path: str) -> T | None:
        if self._db is not None:
            # Source paths are unique. The disk index is an immutable hint,
            # not a second RAM inventory: no N DELETEs/page rewrites required.
            key = self._key(path)
            found = self._db.execute("SELECT data FROM entries WHERE path=? AND kind='file'", (key,)).fetchone()
            return self._decode_record(key, found[0]) if found else None
        if self._hints is None:
            self._hints = {self._encode(row)["path"]: row for row in self._rows
                           if self._encode(row)["kind"] == "file"}
            self._rows.clear()
            self._positions = None
        return self._hints.pop(path, None)

    def object_rows(self, digest: str) -> Iterator[T]:
        if self._db is not None:
            if not self._object_index:
                self._db.execute("CREATE INDEX object_entries ON entries(object_sha,path)")
                self._object_index = True
            yield from self._query("WHERE object_sha=?", (digest,))
        else:
            if self._objects is None:
                self._objects = {}
                for value in self._rows:
                    object_sha = (self._encode(value).get("storage") or {}).get("object_sha256")
                    if object_sha is not None:
                        self._objects.setdefault(object_sha, []).append(value)
            yield from self._objects.get(digest, ())

    def object_paths(self, digest: str) -> Iterator[str]:
        """Read names from the covering index, not full JSON payload rows.

        ZIP membership checks need only ordered names. Decoding every complete
        inventory row here, then again for full original recovery, needlessly
        doubles row reads/JSON work on multi-million-file releases. The same
        disposable index and exact UTF-8/surrogate ordering remain authoritative
        only for this pass; original SHA/CRC recovery is unchanged.
        """
        if self._db is None:
            for value in self.object_rows(digest):
                yield self._encode(value)['path']
            return
        if not self._object_index:
            self._db.execute("CREATE INDEX object_entries ON entries(object_sha,path)")
            self._object_index = True
        cursor = self._db.execute("SELECT path FROM entries WHERE object_sha=? ORDER BY path", (digest,))
        self._cursors.add(cursor)
        try:
            for (path,) in cursor:
                yield path.decode('utf-8', errors='surrogatepass')
        finally:
            if cursor in self._cursors:
                self._cursors.remove(cursor)
                cursor.close()

    def chunked_rows(self) -> Iterator[T]:
        rows = self._query("WHERE kind='file' AND object_sha IS NULL") if self._db is not None else iter(self)
        for value in rows:
            if (self._encode(value).get("storage") or {}).get("kind") == "chunks":
                yield value


class _PathKindRows(MetadataRows[dict]):
    """Internal coverage projection; source metadata retains the full JSON path."""

    def _record(self, value, bucket=None):
        return (self._key(value['path']), value['kind'], 0, None, bucket, '')

    def lookup(self, path):
        if self._db is None:
            return super().lookup(path)
        row = self._db.execute('SELECT kind FROM entries WHERE path=?', (self._key(path),)).fetchone()
        return {'path': path, 'kind': row[0]} if row is not None else None


class PathKindIndex:
    """Bounded, disposable path/type membership for original history coverage.

    Reuse the same spill storage, uniqueness, Unicode keys and capacity guards,
    without encoding a second copy of every path as JSON. This narrow interface
    cannot be used as a full source inventory, publication or recovery proof.
    """

    def __init__(self, *, memory_rows=DEFAULT_METADATA_MEMORY_ROWS, memory_guard=None):
        self._rows = _PathKindRows(dict, dict, memory_rows=memory_rows, memory_guard=memory_guard)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self._rows.close()

    def extend(self, values):
        def projection():
            for row in values:
                if (not isinstance(row, dict) or len(row) != 2
                        or not isinstance(row.get('path'), str)
                        or row.get('kind') not in {'file', 'directory', 'symlink'}):
                    raise ValueError('path/type coverage requires its exact projection')
                yield row
        self._rows.extend(projection())

    def lookup(self, path):
        return self._rows.lookup(path)

    def __len__(self):
        return len(self._rows)
