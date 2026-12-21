from __future__ import annotations

import contextlib
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import dataclasses
import errno
import fcntl
from functools import partial
import gzip
import hashlib
import io
import itertools
import json
import os
import re
import shutil
import stat
import tempfile
import threading
import time
import uuid
import zipfile
import zlib
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Iterable, Mapping

from stockagent.data_sync.immutable_replication import open_readonly_no_symlinks
from stockagent.data_sync.packed_metadata import DEFAULT_METADATA_MEMORY_ROWS, MetadataRows, volatile_growth_bytes

from stockagent.data_sync.desync_snapshots import (
    DEFAULT_MAX_CLOCK_SKEW_SECONDS,
    HLC,
    ResolvedSnapshot,
    SnapshotError,
    _contains_git_metadata,
    _exclusive_lock,
    _fsync_directory,
    _git_state,
    _load_json,
    _path_under,
    _paths_overlap,
    _safe_relative_path,
    _utc_iso_from_ns,
    atomic_write_bytes,
    atomic_write_json,
    default_node_id,
    next_hlc,
    scan_tree,
    sha256_file,
    validate_slug,
    write_immutable_json,
)


PACKED_SNAPSHOT_SCHEMA_VERSION = 1
PACKED_HEAD_SCHEMA_VERSION = 1
DEFAULT_LOOSE_FILE_THRESHOLD_BYTES = 8 * 1024 * 1024


class UnsafeSnapshotSymlink(SnapshotError):
    """An unchanged source link cannot become snapshot-safe by retrying I/O."""

    def __init__(self, path: str, target: str):
        super().__init__(f"absolute symlink is not snapshot-safe: {path} -> {target}")
        self.relative_path = path
        self.target = target


# Exact prior release and retirement by the Yahoo owner on 2026-11-26.
# Later heads fall back to the ordinary complete-workspace contract.
_FX_OLD = ('yahoo-market-20261120T124723932222807Z-l0-penguin-9f907ee7921a0c3f',
           '8d3f77e51a927d747bd58c031b1efe63699a78810ecec13fc2d71b466fddd1ab')
_FX_ROOT = Path('/root/stockAgent/data_yahoo')
_FX_COLD = Path('/srv/stockagent-packed')
_FX_CONTROL = _FX_ROOT.parent / 'artifacts/operations/cross_source_download_inventory_2026-11-25'
_FX_PIN = (Path('/var/lib/stockagent-packed-retention/research-pins/yahoo-fx-baseline-retirement')
           / (_FX_OLD[1] + '.pin.json'))
_FX_GRAPH = 'ab1aa19edf9ba46c3d3f45ac0b76a4c6ddd6e93b2b310242125b0e7a45c49c38'


# A successful OpenBB writer removes one exhausted task's HTTP resume folder.
# Reinstating its old response would poison a later request for the same URL.
# Keep the old snapshot intact. Only the first request of a completed bill
# is eligible here. Other subrequests and partial folders require their own proof.
_OPENBB_RESUME_COLD = Path('/srv/stockagent-packed/.local-state/private-history')
_OPENBB_RESUME_ROOT = Path('/root/stockAgent/data_openBB')
_OPENBB_REQUEST = re.compile(
    r'_state/request_checkpoints/congress_gov/([0-9a-f]{64})(?:/([0-9a-f]{64})\.json)?')


def _openbb_finished_request(cold, source, dataset, expected, name, kind, *, published_ns=0):
    """A positive named hint. Only the full inventory can consume this result."""
    if (dataset != 'local-openbb' or source != _OPENBB_RESUME_ROOT
            or cold != _OPENBB_RESUME_COLD or not isinstance(expected, tuple)
            or len(expected) != 2 or not isinstance(expected[0], str)
            or not expected[0].startswith('local-openbb-') or not isinstance(expected[1], str)
            or not re.fullmatch('[0-9a-f]{64}', expected[1])):
        return None
    match = _OPENBB_REQUEST.fullmatch(name)
    if not match or kind != ('file' if match[2] else 'directory'):
        return None
    import sqlite3
    from datetime import datetime

    task = match[1]
    folder = name.rpartition('/')[0] if match[2] else name
    database = source / '_state/openbb_archive.sqlite3'
    def stable_db():
        if (database.resolve(strict=True) != database
                or not stat.S_ISREG(database.lstat().st_mode)
                or any(os.path.lexists(str(database) + ext) for ext in ('-wal', '-shm', '-journal'))):
            return None
        return _source_stat(database.lstat())
    try:
        directory = source / folder
        if (directory.parent.resolve(strict=True) != directory.parent
                or os.path.lexists(directory)):
            return None
        stamp = stable_db()
        if not stamp:
            return None
        # The PK probe uses no WAL/SHM creation, recovery, or write transaction.
        with contextlib.closing(sqlite3.connect(database.as_uri() + '?mode=ro&immutable=1',
                                               uri=True, timeout=0)) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('PRAGMA trusted_schema=OFF')
            result = db.execute(
                "SELECT scope_key,kwargs_json,output_path,updated_at FROM tasks WHERE task_id=? "
                "AND endpoint='uscongress.bill_info' AND selected_provider='congress_gov' "
                "AND active=1 AND status='success' AND rows=1", (task,)).fetchone()
        if stamp != stable_db() or not result:
            return None
        scope, args, output, updated = result
        if not re.fullmatch(r'https://api\.congress\.gov/v3/bill/[0-9]+/[a-z]+/[0-9]+\?format=json', scope):
            return None
        kwargs = {'bill_url': scope}
        identity = {'schema': 1, 'endpoint': 'uscongress.bill_info', 'scope': scope, 'kwargs': kwargs}
        if (json.loads(args) != kwargs or hashlib.sha256(json.dumps(
                identity, sort_keys=True, separators=(',', ':')).encode()).hexdigest() != task):
            return None
        request = hashlib.sha256(scope.encode()).hexdigest()
        if match[2] and request != match[2]:
            return None
        component = re.sub(r'[^A-Za-z0-9._=-]+', '_', scope).strip('._')[:100]
        rel = f'data/uscongress/bill_info/{task[:2]}/{component}-{task[:16]}.parquet'
        path = source / rel
        if output not in (str(path), source.name + '/' + rel):
            return None
        with os.fdopen(open_readonly_no_symlinks(path), 'rb') as stream:
            st = os.fstat(stream.fileno())
            if not stat.S_ISREG(st.st_mode) or not 0 < st.st_size <= DEFAULT_LOOSE_FILE_THRESHOLD_BYTES:
                return None
            raw = stream.read(st.st_size + 1)
            if len(raw) != st.st_size or _source_stat(st) != _source_stat(path.lstat()):
                return None
        from pyarrow.parquet import ParquetFile
        page = ParquetFile(io.BytesIO(raw))
        if page.metadata.num_rows != 1:
            return None
        row, = page.read(columns=['_scope_key', '_provider', '_openbb_endpoint', '_query_json',
                                  '_retrieved_at', 'source_url', 'congress', 'type', 'number'],
                         use_threads=False).to_pylist()
        url = (f"https://api.congress.gov/v3/bill/{row['congress']}/"
               f"{str(row['type']).lower()}/{row['number']}?format=json")
        captured = datetime.fromisoformat(row['_retrieved_at'])
        completed = datetime.fromisoformat(updated)
        if (not (url == scope == row['_scope_key'] == row['source_url'])
                or row['_openbb_endpoint'] != identity['endpoint'] or row['_provider'] != 'congress_gov'
                or json.loads(row['_query_json']) != kwargs or not captured.tzinfo or not completed.tzinfo
                or captured > completed or captured.timestamp() <= published_ns / 1e9):
            return None
        return {'first': folder + '/' + request + '.json', 'path': rel,
                'sha256': hashlib.sha256(raw).hexdigest(), 'source_stat': _source_stat(st)}
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, OverflowError, ImportError):
        return None


def _guard_openbb_requests(source, requests, entries=None):
    """The result must be a real member of this exact census and packed generations."""
    for folder, proof in requests.items():
        path = source / proof['path']
        if ('prior_sha256' not in proof or os.path.lexists(source / folder)
                or path.resolve(strict=True) != path or _source_stat(path.lstat()) != proof['source_stat']):
            raise SnapshotError('OpenBB completed request result changed')
        if entries is not None:
            row = entries.lookup(proof['path'])
            if (row is None or row.kind != 'file' or row.read_path is not None or row.virtual_base_member
                    or row.source_stat != proof['source_stat'] or row.sha256 != proof['sha256'] or not row.storage):
                raise SnapshotError('OpenBB completed request lacks an exact packed result')


def _fx_control(path, digest):
    from stockagent.data_sync.partitioned_publication_heads import _read
    body, _ = _read(path, require_readonly=False, maximum=2**21)
    if hashlib.sha256(body).hexdigest() != digest:
        raise SnapshotError('Yahoo FX retirement control changed')
    return body


def _fx_pin_guard():
    _fx_control(_FX_PIN, '2004a846b8c465f61fc176a16cc58725eb73efe2be6646e0949dd64048c0c980')


def _fx_retirement(cold, source, dataset, expected):
    if (dataset != 'yahoo-market' or expected != _FX_OLD or source != _FX_ROOT or cold != _FX_COLD):
        return {}
    try:
        _fx_pin_guard()
        _fx_control(_FX_CONTROL / 'fx-baseline-retirement.json',
                    '38001cda3399a2ec16776748e16a0b71580ff3cbbb783b60e8d82b4104775275')
        _fx_control(_FX_CONTROL / 'fx-post-retirement-readback.json',
                    '3fcafce7ecf0dc1dfee338e8f23ad34cb125daab36b55fd027834268c957a9c0')
        return json.loads(_fx_control(_FX_CONTROL / 'fx-baseline-retirement-plan.json',
                          '9ce6d06e6f1f09316ec5b5d0f5bc04aaf831615e1d14ab67e9b583ae229ca50c'))['old_files']
    except (OSError, SnapshotError):
        return {}


def _fx_omission(old, retired):
    row = retired.get(old['path'])
    return (row is not None and old.get('kind') == 'file' and old.get('sha256') == row['sha256']
            and old.get('size') == row['stat']['size'])


def _fx_verify_inventory(source, retired, entries):
    """Bind both the original incremental generations and today's selected generations."""
    from stockagent.data_sync.partitioned_publication_heads import _read, _verify_generation

    fixed = set()
    try:
        for name, old in retired.items():
            table = PurePosixPath(name).name
            baseline = Path(old['generation']).relative_to(source).as_posix()
            fixed.add(baseline)
            fixed.update(Path(p).relative_to(source).as_posix() for p, _ in old['members'])
            logical = name + '.source.json'
            pointer = entries.lookup(logical)
            raw, _ = _read(source / logical, require_readonly=False, maximum=16384)
            record = json.loads(raw)
            previous = record['preserved_legacy']
            target = record['source_path']
            if (pointer is None or pointer.kind != 'file' or not pointer.storage
                    or pointer.sha256 != hashlib.sha256(raw).hexdigest() or pointer.size != len(raw)
                    or record['contract'] != 'provider_working_parquet_reference_v1'
                    or record['logical_name'] != table or previous['path'] != table
                    or previous['sha256'] != old['sha256'] or previous['bytes'] != old['stat']['size']
                    or not re.fullmatch(r'_working_incremental_v1/[a-f0-9]{24}/' + re.escape(table)
                                        + r'\.manifest\.json\.parts/generation_[a-f0-9]{64}\.json', target)):
                raise SnapshotError('Yahoo FX working reference differs from the sealed inventory')
            archive = 'forex/' + target
            if archive == baseline:
                if (record['rows'] != old['rows'] or record['source_sha256'] != entries.lookup(archive).sha256
                        or record['source_identity'] != dict(provider='yahoo', contract='local_working_migration_v1',
                                                             migration_original_sha256=old['sha256'])):
                    raise SnapshotError('Yahoo FX original generation differs from its reference')
                continue
            # A native writer may advance a working pointer. Keep the older
            # migration generation, then verify the newer closure independently.
            body, _ = _read(source / archive)
            value = json.loads(body)
            identity = dict(contract='provider_native_working_table_v1', root='data_yahoo', logical_name=table)
            head = archive.split('.parts/')[0]
            sha = hashlib.sha256(body).hexdigest()
            canonical = hashlib.sha256(json.dumps({k: v for k, v in value.items() if k != 'manifest_sha256'},
                sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()
            if (record['source_identity'] != identity or value['source_identity'] != identity
                    or value['contract'] != 'ordered_row_parts_parquet_v1' or not value['members']
                    or sha != record['source_sha256'] or record['rows'] != value['rows']
                    or sum(member['rows'] for member in value['members']) != value['rows']
                    or value['manifest_sha256'] != canonical or not archive.endswith('generation_' + canonical + '.json')
                    or any(not re.fullmatch(re.escape(table) + r'\.manifest\.json\.parts/p_[0-9a-f]{64}_[0-9a-f]{32}\.parquet',
                                            proof['path']) for proof in value['members'])):
                raise SnapshotError('Yahoo FX successor generation is not bound to the native producer')
            _verify_generation(value, head, archive, sha, len(body), entries)
        proof = hashlib.sha256()
        for name in sorted(fixed):
            item = entries.lookup(name)
            if (item is None or item.kind != 'file' or not item.storage or item.mode & 0o222):
                raise SnapshotError('Yahoo FX migration member is absent or mutable')
            proof.update(json.dumps([name, item.size, item.sha256], separators=(',', ':')).encode() + b'\n')
        if proof.hexdigest() != _FX_GRAPH:
            raise SnapshotError('Yahoo FX migration member graph changed')
    except (OSError, AttributeError, KeyError, TypeError, ValueError) as exc:
        raise SnapshotError('Yahoo FX retirement no longer has a complete inventory') from exc


class IncompleteIncrementalWorkspace(SnapshotError):
    """A few exact missing names are retry hints, not publication proof."""

    def __init__(self, members: list[tuple[str, str]]):
        self.members = tuple(members)
        super().__init__('incremental workspace omits previously published files: '
                         + ', '.join(path for path, _ in members))
DEFAULT_PACK_BUCKETS = 64
DEFAULT_COMPRESSION_LEVEL = 6
MAX_INCLUDED_ROOT_FILES = 4096
MAX_PACKED_PIN_BYTES = 16 * 1024 * 1024
MAX_IN_MEMORY_PACK_VERIFY_BYTES = 64 * 1024 * 1024
MAX_PACK_MEMBERS = 32768
PATH_HASH_PACK_LAYOUT = "path-hash-v1"
SOURCE_DIRECTORY_PACK_LAYOUT = "source-directory-v1"
SOURCE_DATASET_PACK_LAYOUT = "source-dataset-v1"
SOURCE_PACK_LAYOUTS = frozenset({SOURCE_DIRECTORY_PACK_LAYOUT, SOURCE_DATASET_PACK_LAYOUT})
DEFAULT_SOURCE_PACK_TARGET_BYTES = 512 * 1024**2
LEGACY_DATASET_PACK_TARGET_BYTES = 4 * 1024**3
# Zero means no byte-driven split. Dataset/directory and metadata bounds remain.
DEFAULT_DATASET_PACK_TARGET_BYTES = 0
MAX_SOURCE_PACK_TARGET_BYTES = 2**63 - 1
CHUNKED_LARGE_FILE_LAYOUT = "chunked-v1"
WHOLE_LARGE_FILE_LAYOUT = "whole-file-v1"
PACK_WRITE_BUFFER_BYTES = 8 * 1024 * 1024
METADATA_MEMORY_ROWS = DEFAULT_METADATA_MEMORY_ROWS
# The census and routing share a table. Loaded hashes and storage descriptors
# expand the same SQLite rows considerably after the source scan.
FINMIND_CENSUS_RAM_BYTES = 24 * 1024**3
FINMIND_PREVIOUS_INVENTORY_RAM_BYTES = 12 * 1024**3
FINMIND_METADATA_RAM_BYTES = FINMIND_CENSUS_RAM_BYTES + FINMIND_PREVIOUS_INVENTORY_RAM_BYTES
FINMIND_RETAINED_SPOOL_ALLOCATION_VERSION = 2
FINMIND_METADATA_ALLOCATION_VERSION = 3
# Planning estimate for sealed retry hints. The publisher samples actual
# headroom after loading the source and previous inventories.
FINMIND_SEALED_HINTS_RAM_BYTES = 8 * 1024**3
# A caller may still impose an explicit codec limit. Normally admit a first
# buffer and grow with measured tmpfs space instead of encoding twice at 4 GiB.
FINMIND_ENCODED_INVENTORY_RAM_BYTES = None
VOLATILE_SOURCE_PACK_BYTES = 256 * 1024**2
VOLATILE_PRIVATE_PACK_ROOTS = {
    'finmind-free': 'data_finmind', 'finlab-research': 'data_finlab',
    'news-fulltext-local': 'data_news_fulltext',
    'local-tw-public': 'data_tw_public',
}
LOCAL_MIGRATION_INDEX_RAM_BYTES = 4 * 1024**3
# Bybit's public census has over four million entries. Allow for routing
# descriptors in its initial RAM/E placement estimate.
BYBIT_PUBLIC_CENSUS_RAM_BYTES = 8 * 1024**3
# These catalog owners can restore their disposable indexes in memory before
# applying the existing E payload admission. The sealed census stays on E.
LOCAL_MIGRATION_RAM_DATASETS = frozenset({
    'binance', 'bybit', 'okx', 'local-tw-index-derivatives-ticks', 'finlab-research', 'local-tw-public',
    'local-tw-minute', 'local-openbb',
})
FINMIND_RETAINED_INVENTORY_RAM_BYTES = 8 * 1024**3
BYBIT_CENSUS_RAM_BYTES = 5 * 1024**3
BYBIT_PREVIOUS_INVENTORY_RAM_BYTES = 3 * 1024**3
MATERIALIZE_FSYNC_WORKERS = 4
MIN_PARALLEL_FSYNC_FILES = 128
OBJECT_PRESENCE_WORKERS = 32
MIN_PARALLEL_OBJECT_REFERENCES = 128
OBJECT_PRESENCE_BATCH_REFERENCES = 128
MATERIALIZED_VERIFY_BATCH_ROWS = 64
PACKED_ARCHIVE_FORMAT = "stockagent-path-bucket-zip-v1"
CHUNKED_SNAPSHOT_SCHEMA_VERSION = 2
CHUNKED_ARCHIVE_FORMAT = "stockagent-chunked-path-bucket-zip-v2"
ALIAS_SNAPSHOT_SCHEMA_VERSION = 3
ALIAS_ARCHIVE_FORMAT = "stockagent-content-alias-zip-v3"
DEFAULT_FILE_CHUNK_BYTES = 8 * 1024 * 1024
MAX_FILE_CHUNK_BYTES = 64 * 1024 * 1024
MIN_NATIVE_CHUNK_STREAM_BYTES = 64 * 1024 * 1024
MIN_NATIVE_MATERIALIZED_STAGE_BYTES = 64 * 1024 * 1024
MAX_NATIVE_MATERIALIZED_STAGE_BYTES = 8 * 1024**3
MAX_NATIVE_HASH_MEMBER_BYTES = 8 * 1024**3
MAX_NATIVE_HASH_BATCH_BYTES = 16 * 1024**3
MAX_NATIVE_SOURCE_HASH_FILES = 16
INVENTORY_FORMAT = "jsonl-gzip-v1"
_HASH_RE = re.compile(r"^[0-9a-f]{64}$")
_PRIVATE_STAGING_RULES = frozenset({"artifact_io_atomic_sibling_v1", "finmind_parquet_promote_v1",
                                    "openbb_l1_atomic_sibling_v1", "openbb_operational_atomic_sibling_v1",
                                    "finlab_atomic_sibling_v1", "finlab_research_atomic_sibling_v1",
                                    "paper_cas_pending_v1", "shioaji_minute_summary_sibling_v1"})
_SHIOAJI_MINUTE_SUMMARIES = frozenset({'shioaji_1m/download_summary.json', 'shioaji_1m/latest_run_summary.json'})


class PackedPublicationBusy(SnapshotError):
    """An existing publisher owns this transaction; retry without blocking peers."""

    def __init__(self, message, *, lock_path=None, lock_identity=None, shared=False):
        super().__init__(message)
        self.lock_path = lock_path
        self.lock_identity = lock_identity
        self.shared = shared

def _read_object_path(root: Path, relative: str, label: str = 'object relpath') -> Path:
    """Resolve an immutable payload; publication/retirement paths stay logical."""
    logical = _path_under(root, relative, label)
    if str(relative).startswith('objects/'):
        from stockagent.data_sync.packed_object_placement import resolve_read
        return resolve_read(root, str(relative))
    return logical


@contextlib.contextmanager
def _try_publication_lock(path: Path, *, shared: bool = False, blocking: bool = False):
    path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_NOFOLLOW | os.O_CLOEXEC
    if shared:
        try:
            descriptor = os.open(path, os.O_RDONLY | flags)
        except FileNotFoundError:
            descriptor = os.open(path, os.O_RDWR | os.O_CREAT | flags, 0o600)
    else:
        descriptor = os.open(path, os.O_RDWR | os.O_CREAT | flags, 0o600)
    try:
        opened = os.fstat(descriptor)
        if not stat.S_ISREG(opened.st_mode):
            raise SnapshotError("publication lock is not regular")
        try:
            operation = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
            fcntl.flock(descriptor, operation | (0 if blocking else fcntl.LOCK_NB))
        except BlockingIOError:
            raise PackedPublicationBusy(f"publication owner busy: {path.name}", lock_path=path,
                                        lock_identity=(opened.st_dev, opened.st_ino), shared=shared) from None
        if not os.path.samestat(opened, path.lstat()) or path.is_symlink():
            raise SnapshotError("publication lock changed during acquisition")
        yield
    finally:
        os.close(descriptor)


@contextlib.contextmanager
def _source_publication_boundary(retention_lock: Path, dataset_lock: Path, *,
                                 nonblocking: bool, waiting=None, yield_turn=None, wait_seconds=240):
    """Keep an already prepared census while the original publish locks drain."""
    deadline = time.monotonic() + wait_seconds if waiting is not None else None
    with contextlib.ExitStack() as locks:
        while True:
            with contextlib.ExitStack() as candidate:
                try:
                    candidate.enter_context(_try_publication_lock(retention_lock, shared=True))
                    candidate.enter_context(_try_publication_lock(dataset_lock))
                except PackedPublicationBusy as error:
                    if ((nonblocking and deadline is None)
                            or (deadline is not None and time.monotonic() >= deadline)):
                        raise
                    contended = error.lock_path
                else:
                    locks.enter_context(candidate.pop_all())
                    break
            if yield_turn is not None:
                yield_turn()
            if deadline is None:
                # A same-dataset writer can take minutes. Sleep in the kernel
                # on that inode alone so unrelated D retirement can proceed.
                with _try_publication_lock(contended, shared=contended == retention_lock, blocking=True):
                    pass
            else:
                waiting()
                time.sleep(min(2, max(0, deadline-time.monotonic())))
        yield


_PACK_STORED_SUFFIXES = {
    ".7z",
    ".bz2",
    ".feather",
    ".gif",
    ".gz",
    ".jpeg",
    ".jpg",
    ".lz4",
    ".npy",
    ".npz",
    ".orc",
    ".parquet",
    ".png",
    ".tar",
    ".webp",
    ".xz",
    ".zip",
    ".zst",
}
_STIGNORE = """// Node-local transactional state must never be replicated.
(?d).local-state
(?d).local-state/**
(?d).stignore-edge
#include .stignore-edge
"""
_EMPTY_EDGE_STIGNORE = """// Full-replica mode: no packed payload objects are ignored.
"""


@dataclasses.dataclass(slots=True)
class _SourceEntry:
    path: str
    kind: str
    mode: int
    size: int = 0
    target: str | None = None
    source_stat: tuple[int, int, int, int, int] | None = None
    sha256: str | None = None
    storage: dict[str, Any] | None = None
    # A private observation cohort may freeze a small mutable control file (or
    # use SQLite's backup API). Its logical name and mode remain unchanged.
    # Never serialized into a portable inventory.
    read_path: Path | None = None
    atomic_json_control: bool = False
    # Only the named FinMind row-parts head: read an existing sealed generation
    # and bind all required members before commit. Never a raw JSON exemption.
    partitioned_head: bool = False
    census_order: int | None = None
    # Scratch-index hint only: old immutable inventory member, not a path in
    # this physical E workspace. It is never serialized into the inventory.
    virtual_base_member: bool = False
    # Scratch-only edge. The portable inventory still contains the unmodified receipt bytes.
    finmind_report: tuple[str, int, str] | None = None

    def inventory_row(self) -> dict[str, Any]:
        row: dict[str, Any] = {
            "kind": self.kind,
            "mode": self.mode,
            "path": self.path,
        }
        if self.kind == "file":
            row.update(
                {
                    "sha256": self.sha256,
                    "size": self.size,
                    "storage": self.storage,
                }
            )
        elif self.kind == "symlink":
            row["target"] = self.target
        return row


@dataclasses.dataclass(frozen=True, slots=True)
class RetainedSourceFiles:
    """An explicit same-dataset fixed history, never a moving source head.

    The publisher revalidates these originals, their inventory and generations.
    Constructing this request does not grant source-retirement permission.
    """

    release: ResolvedSnapshot
    names: tuple[str, ...]
    maximum_bytes: int
    maximum_object_bytes: int
    # Only a live decoder result can avoid repeating that same read. It is
    # never serialized, accepted from disk or substituted by storage hints.
    _verified_read: _VerifiedPackedFiles | None = dataclasses.field(default=None, repr=False, compare=False)


def _entry_record(entry: _SourceEntry) -> dict:
    row = entry.inventory_row()
    if entry.kind == "file" and entry.sha256 is None:
        del row["sha256"]
    if entry.kind == "file" and entry.storage is None:
        del row["storage"]
    return {**row, "size": entry.size,
            **({'source_stat': entry.source_stat} if entry.source_stat is not None else {}),
            **({'atomic_json_control': True} if entry.atomic_json_control else {}),
            **({'partitioned_head': True} if entry.partitioned_head else {}),
            **({'census_order': entry.census_order} if entry.census_order is not None else {}),
            **({'virtual_base_member': True} if entry.virtual_base_member else {}),
            **({'finmind_report': entry.finmind_report} if entry.finmind_report else {}),
            **({'read_path': str(entry.read_path)} if entry.read_path is not None else {})}


def _entry_from_record(row: dict) -> _SourceEntry:
    return _SourceEntry(path=row["path"], kind=row["kind"], mode=row["mode"],
                        size=row.get("size", 0), target=row.get("target"),
                        source_stat=tuple(row["source_stat"]) if row.get("source_stat") else None,
                        sha256=row.get("sha256"), storage=row.get("storage"),
                        atomic_json_control=row.get("atomic_json_control", False),
                        partitioned_head=row.get("partitioned_head", False),
                        census_order=row.get('census_order'),
                        virtual_base_member=row.get('virtual_base_member', False),
                        finmind_report=tuple(row['finmind_report']) if row.get('finmind_report') else None,
                        read_path=Path(row["read_path"]) if row.get("read_path") is not None else None)


def _canonical_json_bytes(value: Any) -> bytes:
    return (
        json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")


def _validate_hash(value: Any, label: str) -> str:
    text = str(value)
    if not _HASH_RE.fullmatch(text):
        raise SnapshotError(f"{label} must be a lowercase SHA-256; got {value!r}")
    return text


def _storage_extents(storage: Mapping[str, Any], size: int) -> list[tuple[str, int]]:
    """Ordered object references; repeated chunks count as repeated extents.

    The manifest still describes a complete tree, not a chain of deltas. This
    helper is also used by subset restore and object accounting, so no caller
    accidentally treats one chunk as the checksum of the complete file.
    """
    if storage.get('kind') == 'zlib-blocks-v1':
        from stockagent.data_sync.packed_sqlite_delta import reference_bytes
        return list(reference_bytes(storage,size).items())
    if storage.get("kind") != "chunks":
        return [(_validate_hash(storage.get("object_sha256"), "storage SHA-256"), size)]
    chunks = storage.get("chunks")
    if not isinstance(chunks, list) or not chunks:
        raise SnapshotError("chunked storage requires a nonempty ordered chunk list")
    result = []
    for chunk in chunks:
        if not isinstance(chunk, Mapping) or type(chunk.get("bytes")) is not int:
            raise SnapshotError("invalid chunk descriptor")
        count = chunk["bytes"]
        if not 1 <= count <= MAX_FILE_CHUNK_BYTES:
            raise SnapshotError("chunk size exceeds its bounded storage contract")
        result.append((_validate_hash(chunk.get("object_sha256"), "chunk SHA-256"), count))
    if sum(count for _, count in result) != size:
        raise SnapshotError("chunk extents differ from the complete file size")
    return result


def _source_stat(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        int(info.st_dev),
        int(info.st_ino),
        int(info.st_size),
        int(info.st_mtime_ns),
        int(info.st_ctime_ns),
    )


def _ensure_source_stat(path: Path, expected: _SourceEntry) -> None:
    try:
        info = path.lstat()
    except OSError as exc:
        raise SnapshotError(f"source entry disappeared while packing: {path}") from exc
    if not stat.S_ISREG(info.st_mode) or _source_stat(info) != expected.source_stat:
        raise SnapshotError(f"source file changed while packing: {path}")


@contextlib.contextmanager
def _open_source_entry(source: Path, entry: _SourceEntry):
    """Fuse the first path lookup with open, without trusting a stale census.

    The actual no-follow descriptor must match every original stat field.
    Recheck the path after reading so atomic replacement is still rejected.
    NONBLOCK makes a FIFO substituted after census reject instead of hanging.
    """
    path = _entry_read_path(source, entry)
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
    except OSError as error:
        raise SnapshotError(f"source entry disappeared or redirected while packing: {path}") from error
    try:
        opened = os.fstat(descriptor)
        if not stat.S_ISREG(opened.st_mode) or _source_stat(opened) != entry.source_stat:
            raise SnapshotError(f"source file changed while packing: {path}")
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            yield stream
    finally:
        os.close(descriptor)
    _ensure_source_stat(path, entry)


def _validate_symlink_target(path: str, target: str) -> None:
    target_path = PurePosixPath(target)
    if target_path.is_absolute():
        raise UnsafeSnapshotSymlink(path, target)
    depth = len(PurePosixPath(path).parent.parts)
    for part in target_path.parts:
        if part in {"", "."}:
            continue
        if part == "..":
            depth -= 1
            if depth < 0:
                raise SnapshotError(
                    f"symlink escapes the snapshot root: {path} -> {target}"
                )
        else:
            depth += 1


def _normalize_excluded_subtrees(values: Iterable[str]) -> tuple[str, ...]:
    selected: list[str] = []
    for value in sorted(set(values)):
        relative = _safe_relative_path(value, "excluded subtree").as_posix()
        if any(
            relative == parent or relative.startswith(f"{parent}/")
            for parent in selected
        ):
            continue
        selected.append(relative)
    return tuple(selected)


def _is_excluded(relative: str, excluded_subtrees: tuple[str, ...]) -> bool:
    return any(
        relative == prefix or relative.startswith(f"{prefix}/")
        for prefix in excluded_subtrees
    )


def _normalize_included_root_files(values: Iterable[str] | None) -> tuple[str, ...] | None:
    """An explicit, bounded set of root regular files, never a tree/glob.

    Per-key cache publication must not copy a staging tree or traverse unrelated
    generations. Keep this opt-in selection distinct from a full source census.
    """
    if values is None:
        return None
    if isinstance(values, (str, bytes, Mapping)):
        raise SnapshotError("included root files must be an explicit nonempty collection")
    try:
        iterator = iter(values)
    except TypeError as error:
        raise SnapshotError("included root files must be an explicit nonempty collection") from error
    selected = set()
    for index, name in enumerate(iterator):
        if index >= MAX_INCLUDED_ROOT_FILES:
            raise SnapshotError("included root file selection exceeds its bound")
        if (not isinstance(name, str) or name in {"", ".", "..", ".git"}
                or PurePosixPath(name).name != name or "\\" in name
                or any(ord(char) < 32 or ord(char) == 127 for char in name)):
            raise SnapshotError(f"unsafe included root file: {name!r}")
        if name in selected:
            raise SnapshotError(f"duplicate included root file: {name!r}")
        selected.add(name)
    if not selected:
        raise SnapshotError("included root files must not be empty")
    return tuple(sorted(selected))


def _normalize_private_staging_rules(values: Iterable[str]) -> tuple[str, ...]:
    if isinstance(values, (str, bytes, Mapping)):
        raise SnapshotError("private staging rules must be an explicit collection")
    try:
        iterator = iter(values)
    except TypeError as error:
        raise SnapshotError("private staging rules must be an explicit collection") from error
    selected = []
    for index, value in enumerate(iterator):
        if (index >= len(_PRIVATE_STAGING_RULES) or not isinstance(value, str)
                or value not in _PRIVATE_STAGING_RULES):
            raise SnapshotError("unknown or excessive private writer staging rules")
        selected.append(value)
    return tuple(sorted(set(selected)))


def _is_private_writer_staging(relative: str, rules: tuple[str, ...]) -> bool:
    """Only canonical writers' uncommitted temporary names, never observations.

    artifact_io publishes its sibling after closing/fsyncing it. FinMind's
    complement writer then promotes latest.parquet to its SHA filename BEFORE
    publishing a receipt. Either transient name may normally disappear while a
    long private observation cohort is being read; no such name is a release.
    """
    name = relative.rpartition('/')[2]
    finmind_promote = 'finmind_parquet_promote_v1' in rules and name == 'latest.parquet'
    if not (finmind_promote or '.tmp' in name or name.startswith(('.pending-', '.raw-'))):
        return False
    if ('shioaji_minute_summary_sibling_v1' in rules and relative.endswith('.tmp')
            and relative[:-4] in _SHIOAJI_MINUTE_SUMMARIES):
        return True
    parts = PurePosixPath(relative).parts
    if ('paper_cas_pending_v1' in rules and len(parts) == 1
            and re.fullmatch(r'\.pending-[0-9a-f]{32}', parts[0])):
        return True
    if ("artifact_io_atomic_sibling_v1" in rules
            and re.fullmatch(r"\..+\.[0-9]+\.[0-9]+\.tmp", parts[-1])):
        return True
    if 'finlab_atomic_sibling_v1' in rules:
        # Original history/intraday writers close and validate these temporary
        # siblings before promoting content-addressed objects or JSON receipts.
        # Match the producer directory AND tempfile's eight-character token;
        # neither final files nor arbitrary .tmp/raw observations are omitted.
        parent, name = parts[:-1], parts[-1]
        if (parent == ('datasets',)
                and re.fullmatch(r'\.finlab-[a-z0-9_]{8}\.parquet\.tmp', name)):
            return True
        if (parent == ('intraday', 'objects') and re.fullmatch(
                r'\.finlab-(?:intraday|unit|derived)-[a-z0-9_]{8}\.parquet\.tmp', name)):
            return True
        json_parent = (parent in {(), ('attempts',), ('catalog',), ('receipts',), ('runs',),
                                 ('intraday',), ('intraday', 'batch_receipts')}
            or (len(parent) == 2 and parent[0] == 'versions')
            or (len(parent) == 3 and parent[:2] in {('intraday', 'receipts'), ('intraday', 'attempts')})
            or (len(parent) == 4 and parent[:2] == ('intraday', 'versions'))
            or (len(parent) == 4 and parent[:3] == ('intraday', 'derived_minute', 'receipts'))
            or (len(parent) == 5 and parent[:3] == ('intraday', 'derived_minute', 'versions')))
        if json_parent and re.fullmatch(r'\.finlab-[a-z0-9_]{8}\.json\.tmp', name):
            return True
        # finlab_arrow_history preserves signed/downloaded Feather originals
        # and null evidence only after validating their closed temporary copy.
        if parent == ('raw',) and re.fullmatch(r'tmp[a-z0-9_]{8}\.feather\.tmp', name):
            return True
        if parent == ('empty_evidence',) and re.fullmatch(r'tmp[a-z0-9_]{8}\.tmp', name):
            return True
        if (parent in {('raw_receipts',), ('empty_evidence',)}
                and re.fullmatch(r'\.raw-[a-z0-9_]{8}', name)):
            return True
    if 'finlab_research_atomic_sibling_v1' in rules:
        parent, name = parts[:-1], parts[-1]
        if (parent == ('normalized',)
                and re.fullmatch(r'[0-9a-f]{24}\.parquet\.tmp', name)):
            return True
        if (len(parent) == 3 and parent[:2] == ('normalized', 'builds')
                and re.fullmatch(r'[0-9a-f]{24}', parent[2])
                and re.fullmatch(r'part-[0-9]{4}\.parquet\.tmp', name)):
            return True
    if "openbb_l1_atomic_sibling_v1" in rules:
        # compact_openbb_l1 closes/validates these private siblings before
        # replace. Do not generalize to .tmp observations or other providers.
        match = re.fullmatch(r'\.(.+)\.[0-9]+\.tmp', parts[-1])
        if match and ((len(parts) == 1 and match[1] == 'openbb_l1.duckdb')
                      or (parts[0] == '_state' and match[1].endswith('.json'))
                      or (len(parts) == 2 and parts[0] == 'catalog'
                          and match[1] == 'l1_compaction_status.parquet')):
            return True
    if 'openbb_operational_atomic_sibling_v1' in rules:
        # The supervisor rotates via copy -> replace -> truncate. The monitor
        # closes catalog projections before replace. These exact temporaries
        # are not observations; migration freezes their reviewed final names.
        if relative == 'logs/supervisor.log.1.tmp':
            return True
        if (len(parts) == 2 and parts[0] == '_state'
                and re.fullmatch(r'archive_end_date\.txt\.tmp\.[0-9]+', parts[-1])):
            return True
        match = re.fullmatch(r'\.(.+)\.[0-9]+\.tmp', parts[-1])
        if (match and len(parts) == 2 and parts[0] == 'catalog'
                and match[1] in {'l1_compaction_status.parquet', 'l1_compaction_audit.parquet',
                    'provider_eta.parquet', 'category_eta.parquet', 'provider_endpoint_eta.parquet',
                    'coverage.parquet', 'equity_universe.parquet', 'currency_universe.parquet',
                    'configured_credentials.parquet', 'provider_rate_limits.parquet',
                    'completeness_contract_audit.parquet', 'compaction_summary.parquet',
                    'compaction_audit.parquet'}):
            return True
    if finmind_promote:
        if parts[:4] == ('complement', 'working_incremental_v1', 'parquet', 'USStockPriceMinute'):
            parts = parts[2:]
        if parts[0] in {"complement", "sponsor"}:
            parts = parts[1:]
        return (len(parts) == 5 and parts[0] == "parquet" and parts[-1] == "latest.parquet"
                and re.fullmatch(r"(?:[0-9a-f]{12}|all)", parts[2]) is not None)
    return False


def _collect_entries(
    source: Path,
    *,
    excluded_subtrees: tuple[str, ...] = (),
    maximum_file_bytes: int | None = None,
    included_root_files: tuple[str, ...] | None = None,
    file_overrides: Mapping[str, Path] | None = None,
    atomic_json_controls: bool = False,
    partitioned_head_observations: str | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
    private_staging_file_rules: tuple[str, ...] = (),
    close_links: Mapping[str, str] | None = None,
    retain_entries: bool = True,
    entry_sink: MetadataRows[_SourceEntry] | None = None,
) -> tuple[list[_SourceEntry], dict[str, Any]]:
    """Census every admitted path; optionally retain its publication record.

    The final stability fence needs the same complete walk and fingerprints,
    not a second millions-of-record working set alongside the first inventory.
    """
    entries = entry_sink if entry_sink is not None else []
    buffer = [] if entry_sink is not None else None

    def append(entry):
        if buffer is None:
            entries.append(entry)
        else:
            buffer.append(entry)
            if len(buffer) == 4096:
                entries.extend(buffer)
                buffer.clear()
    portable = hashlib.sha256()
    stability = hashlib.sha256()
    files = directories = symlinks = logical_bytes = 0
    omitted_files = omitted_bytes = 0
    omitted_staging_files = 0
    used_overrides = set()
    capture_head = matches_head = uncommitted_working_file = None
    cex_writer_temporary = None
    if partitioned_head_observations:
        from stockagent.data_sync.partitioned_publication_heads import CEX_PUBLIC_CONTRACT, capture, matches, uncommitted_working_file
        capture_head, matches_head = capture, matches
        if partitioned_head_observations == CEX_PUBLIC_CONTRACT:
            from stockagent.data_sync.partitioned_publication_heads import cex_writer_temporary
    last_progress = time.monotonic()
    if progress is not None:
        progress({"stage": "censusing_source", "files_completed": 0, "files_total": None,
                  "logical_bytes_processed": 0, "logical_bytes_total": None, "acceptance": False})

    def update_summary(
        relative: str, kind: str, info: os.stat_result, extra: str
    ) -> None:
        nonlocal files, directories, symlinks, logical_bytes, last_progress
        path_bytes = relative.encode("utf-8", errors="surrogateescape")
        extra_bytes = extra.encode("utf-8", errors="surrogateescape")
        portable_size = info.st_size if kind == "F" else 0
        portable.update(kind.encode("ascii") + b"\0" + path_bytes + b"\0")
        portable.update(
            str(portable_size).encode("ascii") + b"\0" + extra_bytes + b"\n"
        )
        stability.update(kind.encode("ascii") + b"\0" + path_bytes + b"\0")
        stability.update(
            (
                f"{info.st_size}:{info.st_mode}:{info.st_mtime_ns}:"
                f"{info.st_ctime_ns}:{info.st_dev}:{info.st_ino}:"
            ).encode("ascii")
            + extra_bytes
            + b"\n"
        )
        if kind == "F":
            files += 1
            logical_bytes += info.st_size
        elif kind == "D":
            directories += 1
        elif kind == "L":
            symlinks += 1
        if (progress is not None and (files + directories + symlinks) % 1024 == 0
                and time.monotonic() - last_progress >= 5):
            last_progress = time.monotonic()
            progress({"stage": "censusing_source", "files_completed": files, "files_total": None,
                      "logical_bytes_processed": logical_bytes, "logical_bytes_total": None,
                      "acceptance": False})

    if included_root_files is not None:
        root_before = source.lstat()
        if not stat.S_ISDIR(root_before.st_mode):
            raise SnapshotError("selected snapshot source must be a real directory")
        for name in included_root_files:
            path = source / name
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode):
                raise SnapshotError(f"included root file is not regular: {path}")
            update_summary(name, "F", info, "")
            if retain_entries:
                append(_SourceEntry(path=name, kind="file", mode=stat.S_IMODE(info.st_mode),
                                            size=int(info.st_size), source_stat=_source_stat(info),
                                            census_order=files + directories + symlinks - 1 if atomic_json_controls else None))
        root_after = source.lstat()
        if ((root_before.st_dev, root_before.st_ino, root_before.st_mode)
                != (root_after.st_dev, root_after.st_ino, root_after.st_mode)):
            raise SnapshotError("selected snapshot source directory changed during census")
        walks = ()
    else:
        def walk_error(error):
            raise error
        walks = os.walk(source, topdown=True, followlinks=False, onerror=walk_error)

    for current, dir_names, file_names in walks:
        dir_names.sort()
        file_names.sort()
        current_path = Path(current)
        # os.walk yields names within this directory. Resolve the lexical
        # source-relative prefix once per directory instead of reconstructing
        # and relativizing a Path for every source file.
        directory_relative = current_path.relative_to(source).as_posix()
        relative_prefix = "" if directory_relative == "." else directory_relative + "/"
        for name in list(dir_names):
            path = os.path.join(current, name)
            relative = relative_prefix + name
            if _is_excluded(relative, excluded_subtrees):
                dir_names.remove(name)
                continue
            info = os.lstat(path)
            if stat.S_ISLNK(info.st_mode):
                dir_names.remove(name)
                target = os.readlink(path)
                if close_links and relative in close_links:
                    from stockagent.data_sync.private_source_links import portable_close_target
                    portable_target = portable_close_target(source, relative, target)
                    if close_links[relative] != target or portable_target is None:
                        raise SnapshotError('staged close link changed during census')
                    target = portable_target
                _validate_symlink_target(relative, target)
                update_summary(relative, "L", info, target)
                if retain_entries:
                    append(
                        _SourceEntry(
                            path=relative,
                            kind="symlink",
                            mode=stat.S_IMODE(info.st_mode),
                            target=target,
                            census_order=files + directories + symlinks - 1 if atomic_json_controls else None,
                        )
                    )
            elif stat.S_ISDIR(info.st_mode):
                update_summary(relative, "D", info, "")
                if retain_entries:
                    append(
                        _SourceEntry(
                            path=relative,
                            kind="directory",
                            mode=stat.S_IMODE(info.st_mode),
                            census_order=files + directories + symlinks - 1 if atomic_json_controls else None,
                        )
                    )
            else:
                raise SnapshotError(f"unsupported directory entry type: {path}")
        for name in file_names:
            path = os.path.join(current, name)
            relative = relative_prefix + name
            if _is_excluded(relative, excluded_subtrees):
                continue
            if ((private_staging_file_rules and _is_private_writer_staging(relative, private_staging_file_rules))
                    or (cex_writer_temporary is not None and cex_writer_temporary(relative))
                    or (uncommitted_working_file is not None and name.endswith('.tmp')
                        and uncommitted_working_file(relative, 0, contract=partitioned_head_observations))):
                omitted_staging_files += 1
                continue
            info = os.lstat(path)
            if stat.S_ISREG(info.st_mode):
                if (uncommitted_working_file is not None and (info.st_mode & 0o222 or name.endswith('.tmp'))
                        and uncommitted_working_file(relative, info.st_mode, contract=partitioned_head_observations)):
                    omitted_staging_files += 1
                    continue
                override = (file_overrides or {}).get(relative)
                if override is not None:
                    used_overrides.add(relative)
                partitioned_head = False
                if (capture_head is not None and override is None
                        and name.endswith('.parquet.manifest.json') and matches_head(relative, partitioned_head_observations)):
                    override, payload_info = capture_head(source, relative, contract=partitioned_head_observations)
                    partitioned_head = True
                else:
                    payload_info = override.lstat() if override is not None else info
                if not stat.S_ISREG(payload_info.st_mode):
                    raise SnapshotError(f"frozen control payload is not regular: {relative}")
                if maximum_file_bytes is not None and info.st_size > maximum_file_bytes:
                    omitted_files += 1
                    omitted_bytes += int(info.st_size)
                    continue
                update_summary(relative, "F", payload_info, "")
                if retain_entries:
                    append(
                        _SourceEntry(
                            path=relative,
                            kind="file",
                            mode=stat.S_IMODE(info.st_mode),
                            size=int(payload_info.st_size),
                            source_stat=_source_stat(payload_info),
                            read_path=override,
                            partitioned_head=partitioned_head,
                            atomic_json_control=(atomic_json_controls and override is None
                                                 and _is_atomic_json_control(source, relative)),
                            census_order=files + directories + symlinks - 1 if atomic_json_controls else None,
                        )
                    )
            elif stat.S_ISLNK(info.st_mode):
                target = os.readlink(path)
                _validate_symlink_target(relative, target)
                update_summary(relative, "L", info, target)
                if retain_entries:
                    append(
                        _SourceEntry(
                            path=relative,
                            kind="symlink",
                            mode=stat.S_IMODE(info.st_mode),
                            target=target,
                            census_order=files + directories + symlinks - 1 if atomic_json_controls else None,
                        )
                    )
            else:
                raise SnapshotError(f"special files are not snapshot-safe: {path}")
    if used_overrides != set(file_overrides or {}):
        raise SnapshotError('frozen observation paths disappeared or were excluded before the cohort census')
    if buffer:
        entries.extend(buffer)
    entries.sort(key=lambda entry: entry.path)
    return entries, {
        "files": files,
        "directories": directories,
        "symlinks": symlinks,
        "logical_bytes": logical_bytes,
        "omitted_files_above_maximum": omitted_files,
        "omitted_bytes_above_maximum": omitted_bytes,
        **({"omitted_uncommitted_staging_files": omitted_staging_files}
           if private_staging_file_rules or cex_writer_temporary is not None else {}),
        "portable_fingerprint_sha256": portable.hexdigest(),
        "stability_fingerprint_sha256": stability.hexdigest(),
    }


def _entry_read_path(source: Path, entry: _SourceEntry) -> Path:
    # Logical names are already validated POSIX paths by the census/manifest
    # reader. Path.joinpath parses the whole name once; splitting into another
    # PurePosixPath and reparsing every component adds no containment check.
    return entry.read_path or source.joinpath(entry.path)


FINMIND_WORKING_STORAGE_STATUS = 'complement/local_storage_migration.json'
_SHIOAJI_FUTURES_DAY_RECEIPT = re.compile(
    r'shioaji_history/[A-Z0-9]+/receipts/trading_date=[0-9]{4}-[0-9]{2}-[0-9]{2}\.json')
_TW_REVISED_ATOMIC_JSON_ROOTS = frozenset({'data_tw_public', 'data_tw_futures', 'data_tw_index_futures', 'data_tw_minute'})
_ATOMIC_RECEIPT_PREFIXES = {
    'data_finlab': ('receipts/', 'raw_receipts/', 'attempts/', 'intraday/receipts/',
                   'intraday/attempts/', 'intraday/derived_minute/receipts/'),
    'data_finmind': ('receipts/', 'complement/receipts/', 'sponsor/receipts/',
                    'complement/working_incremental_v1/receipts/USStockPriceMinute/'),
    'data_crypto_reference': ('state/providers/', 'state/datasets/'),
}


_FINMIND_REPORT_PREFIX = 'sponsor/report_files/receipts/'
_FINMIND_REPORT = re.compile(
    r'sponsor/report_files/receipts/([1-9][0-9]{3}|9[0-9]{5})/'
    r'([2-9][0-9]{3})Q([1-4])-(financial_report|annual_report)\.json')


def _finmind_report_identity(path):
    # downloader.finmind_report_files._receipt and seed. Revisions are immutable.
    match = _FINMIND_REPORT.fullmatch(path)
    if match and int(match[2]) >= 2013 and (match[4] == 'financial_report' or match[3] == '4'):
        return match
    return None


@dataclasses.dataclass(frozen=True)
class _ReportRetry:
    operation: Path
    failure: tuple
    member: str
    anchor: str
    binding: str
    disk: str
    routed: str | None


def _finmind_report_retry(operation, source, failure, checkpoint):
    """Recognize only the native failed attempt that superseded this exact census.

    This proof never edits a record. It can permit the normal checksum-verified
    checkpoint reader to reopen a rejected selection, never to publish one.
    """
    from datetime import datetime
    from stockagent.data_sync.packed_object_placement import regular_document

    if (not isinstance(failure, dict) or failure.get('error_type') != 'SnapshotError'
            or not isinstance(operation, Path) or not operation.is_absolute()
            or set(failure) != {'error', 'error_type', 'attempt_id', 'attempts', 'started_at_utc'}
            or not isinstance(failure['attempt_id'], str)
            or not re.fullmatch('[0-9a-f]{32}', failure['attempt_id'])
            or type(failure['attempts']) is not int or failure['attempts'] < 1
            or not isinstance(failure['error'], str) or source.name != 'data_finmind'
            or checkpoint is None or checkpoint.volatile_scope is not None):
        return None
    prefix = 'source file changed while packing: ' + str(source) + '/'
    member = failure['error'].removeprefix(prefix)
    if not failure['error'].startswith(prefix) or not _finmind_report_identity(member):
        return None
    try:
        receipt = regular_document(operation/'attempts/finmind-free'/(failure['attempt_id']+'.json'), limit=128*1024)
        if (receipt.get('source') != str(source) or receipt.get('state') != 'waiting_retry'
                or receipt.get('domain') != 'host_private'
                or not all(receipt.get(k) == v for k,v in failure.items())
                or not re.fullmatch('[0-9a-f]{64}', str(receipt.get('reader_publication_turn_sha256')))):
            return None
        start = datetime.fromisoformat(receipt['started_at_utc'])
        end = datetime.fromisoformat(receipt['finished_at_utc'])
        if start.tzinfo is None or end.tzinfo is None:
            return None

        def inspect(store):
            if store is None or not store.record.exists() or not store.index.exists():
                return None
            marker = store._metadata(store.record)
            index = store._metadata(store.index)
            value = store._read_record()
            if (not value or value.get('state') != 'superseded'
                    or not start.timestamp() <= index.st_mtime <= marker.st_mtime <= end.timestamp()
                    or not isinstance(value.get('summary'), dict)
                    or type(value.get('bytes')) is not int or value['bytes'] != index.st_size
                    or any(not re.fullmatch('[0-9a-f]{64}', str(field)) for field in
                           (value.get('binding'), value.get('sha256'),
                            value['summary'].get('stability_fingerprint_sha256')))
                    or _source_stat(marker) != _source_stat(store.record.lstat())):
                return None
            return value

        disk = inspect(checkpoint)
        if not disk or disk['summary'].get('routed_source_hashes'):
            return None
        ram = inspect(checkpoint.memory_checkpoint)
        cached = None
        if (ram and checkpoint.memory_checkpoint.volatile_scope == str(checkpoint.root)
                and ram['binding'] == checkpoint._memory_binding(disk['binding'])
                and ram['summary'].get('routed_source_hashes') is True
                and ram['summary']['stability_fingerprint_sha256'] == disk['summary']['stability_fingerprint_sha256']):
            cached = ram['sha256']
        return _ReportRetry(operation, tuple(sorted(failure.items())), member,
                            receipt['reader_publication_turn_sha256'], disk['binding'], disk['sha256'], cached)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, SnapshotError):
        return None


def _resume_finmind_report(rows, checkpoint, proof, source, binding, anchor, progress):
    """Use the original guarded reader, first routed RAM, then the frozen E inventory."""
    if (binding != proof.binding or anchor != proof.anchor or
            _finmind_report_retry(proof.operation, source, dict(proof.failure), checkpoint) != proof):
        raise SnapshotError('FinMind report retry identity changed')
    summary = None
    if proof.routed:
        memory = checkpoint.memory_checkpoint
        summary = memory.load(rows, checkpoint._memory_binding(binding),
                              progress('reading_cached_source_census'), repair_replaced_control=True)
        if summary is not None:
            if memory.receipt.get('sha256') != proof.routed or not summary.get('routed_source_hashes'):
                raise SnapshotError('FinMind routed report proof changed')
            checkpoint.receipt = checkpoint._read_record()
    if summary is None:
        summary = checkpoint.load(rows, binding, progress('reading_source_census_checkpoint'),
                                  repair_replaced_control=True)
    if summary is None or not checkpoint.receipt or checkpoint.receipt.get('sha256') != proof.disk:
        raise SnapshotError('FinMind report checkpoint identity changed')
    # No invented path, missing data, overrides, or inherited historical aliases.
    member = rows.lookup(proof.member)
    if (member is None or member.kind != 'file' or member.path != proof.member
            or member.read_path is not None or member.partitioned_head or member.virtual_base_member
            or not member.source_stat or not 0 < member.size <= 64 * 1024**2):
        raise SnapshotError('FinMind failed receipt is outside its source census')
    return summary


def _physical_report_rows(rows, entries, before, prefixes, retained):
    """Account once, while routing. Never relabel a retained member as a physical input."""
    files = directories = size = 0
    initial = before['logical_bytes']
    outside = tuple(prefix + '/' for prefix in prefixes)
    paths = frozenset(prefixes)
    for entry in rows:
        if entry.virtual_base_member or entry.path in paths or entry.path.startswith(outside):
            raise SnapshotError('FinMind retry contains retained history in its source census')
        if entry.kind == 'file':
            files += 1
            size += entry.size
        elif entry.kind == 'directory':
            directories += 1
        else:
            raise SnapshotError('FinMind retry has an unexpected physical member')
        yield entry
    try:
        entries.confirm_resumed_count(files + directories, retained)
    except ValueError as error:
        raise SnapshotError(str(error)) from error
    # Account for controls already observed by the bounded routing pipeline.
    before.update(files=files, directories=directories, symlinks=0,
                  logical_bytes=size + (before['logical_bytes'] - initial))


def _finmind_report_binding(path, payload):
    """Bind one stable-FD observation to its immutable report inside this publication."""
    identity = _finmind_report_identity(path)
    if not identity or not isinstance(payload, dict):
        raise SnapshotError('invalid FinMind report observation')
    ticker, year, quarter, category = identity.groups()
    dataset = 'TaiwanStockFinancialReportFile'
    digest = payload.get('sha256')
    extension = payload.get('media_type')
    size = payload.get('bytes')
    if (payload.get('contract') != 'finmind_private_report_originals_v1'
            or payload.get('state') != 'complete' or payload.get('dataset') != dataset
            or payload.get('raw_source_publish') is not False
            or payload.get('request') != {'dataset': dataset, 'data_id': ticker, 'year': int(year),
                                          'quarter': int(quarter), 'report_category': category}
            or type(payload['request']['year']) is not int or type(payload['request']['quarter']) is not int
            or not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest)
            or extension not in ('pdf', 'doc') or type(size) is not int or not 100 <= size <= 96 * 1024**2
            or payload.get('object_path') != f'report_files/objects/{digest[:2]}/{digest}.{extension}'):
        raise SnapshotError('invalid FinMind report observation')
    return digest, size, extension


def _verify_finmind_report(source, entry, entries):
    if not entry.finmind_report or not _finmind_report_identity(entry.path):
        raise SnapshotError('FinMind report observation has no binding')
    digest, size, extension = entry.finmind_report
    item = entries.lookup(f'sponsor/report_files/objects/{digest[:2]}/{digest}.{extension}')
    path = Path(entry.path)
    revision = entries.lookup((path.parent / 'revisions' / f'{path.stem}-{digest}.json').as_posix())
    if (not all(e and e.kind == 'file' and not e.atomic_json_control and not e.read_path
                and e.storage and e.sha256 and e.size > 0 for e in (item, revision))
            or item.sha256 != digest or item.size != size):
        # A successful revision can postdate the name census. The existing
        # checkpoint error contract requires a new census before publication.
        raise SnapshotError('source file changed while packing: FinMind report outside observed cohort')
    # A revision can have an older check clock. Bind its exact bytes to the
    # routed immutable member, then require the same request and report.
    if revision.size > 64 * 1024**2:
        raise SnapshotError('FinMind report revision exceeds its bound')
    with _open_source_entry(source, revision) as handle:
        raw = handle.read(revision.size + 1)
    if (len(raw) != revision.size or hashlib.sha256(raw).hexdigest() != revision.sha256
            or _finmind_report_binding(entry.path, json.loads(raw)) != entry.finmind_report):
        raise SnapshotError('FinMind report revision differs from its selected object')


def _is_atomic_json_control(source: Path, logical: str) -> bool:
    """Exact existing producer receipt/state scopes, never raw JSON by basename."""
    if not logical.endswith('.json'):
        return False
    name = source.name
    if name == 'data_tw_index_derivatives_ticks':
        # EventSink publishes these live-book projections via atomic replace.
        # The separately stored raw tick/book parts keep their normal fences.
        return re.fullmatch(r'shioaji_fop_captures/runtime/worker_[0-9]{2,4}\.json', logical) is not None
    if name == 'data_finlab' and re.fullmatch(r'intraday/priority_status_(tw_minute|tw_tick)\.json', logical):
        # The finite-priority collector atomically replaces these two status
        # projections. They are not the underlying market observations.
        return True
    if name == 'data_finmind' and logical == FINMIND_WORKING_STORAGE_STATUS:
        # finmind_working_storage atomically publishes the storage cursor.
        # The Parquet payload and dated provider evidence use their own fences.
        return True
    if name == 'data_tw_public':
        # The MOF archive writer atomically replaces this status summary.
        return logical == 'state/mof_original_release_archive.json'
    if name == 'data_tw_minute':
        return logical in _SHIOAJI_MINUTE_SUMMARIES
    if name in {'data_tw_futures', 'data_tw_index_futures'}:
        # The tick collector replaces individual day receipts on a retry.
        # Data shards and the receipt's recorded payload SHA remain intact.
        return _SHIOAJI_FUTURES_DAY_RECEIPT.fullmatch(logical) is not None
    if name == 'data_tej':
        return PurePosixPath(logical).parent.as_posix() == 'progress'
    if name == 'data_finmind' and logical.startswith(_FINMIND_REPORT_PREFIX):
        return _finmind_report_identity(logical) is not None
    return logical.startswith(_ATOMIC_RECEIPT_PREFIXES.get(name, ()))


def _reclassify_resumed_atomic_json(source, ordered):
    """Adopt reviewed writer semantics during the already-required routing pass."""
    for entry in ordered:
        if (entry.kind == 'file' and entry.read_path is None and not entry.atomic_json_control
                and _is_atomic_json_control(source, entry.path)):
            entry.atomic_json_control = True
        yield entry


def _resume_finmind_census_entries(source, ordered, entries, staging_rules, partitioned_contract,
                                  checkpoint, on_size_change):
    """Upgrade a precisely bound pre-namespace checkpoint during normal routing."""
    from stockagent.data_sync.partitioned_publication_heads import capture, matches, uncommitted_working_file

    for entry in ordered:
        if entry.kind == 'file' and entry.read_path is None:
            name = entry.path
            working_staging = name.endswith('.tmp') or (
                entry.mode & 0o222 and '.manifest.json.parts/' in name)
            if (_is_private_writer_staging(name, staging_rules) or working_staging and
                    uncommitted_working_file(name, entry.mode, contract=partitioned_contract)):
                checkpoint.invalidate()
                raise SnapshotError('FinMind previous census contains newly excluded writer staging')
            if name.endswith('.parquet.manifest.json') and matches(name, partitioned_contract):
                archived, info = capture(source, name, contract=partitioned_contract)
                if entries.lookup(archived.relative_to(source).as_posix()) is None:
                    checkpoint.invalidate()
                    raise SnapshotError('FinMind resumed census lacks the current sealed partition generation')
                entry.read_path = archived
                entry.partitioned_head = True
                on_size_change(info.st_size - entry.size)
                entry.size = info.st_size
                entry.source_stat = _source_stat(info)
            elif _is_atomic_json_control(source, name):
                entry.atomic_json_control = True
        yield entry


def _same_routed_finmind_receipt(source: Path, entry: _SourceEntry) -> bool:
    """Reuse only a previously parsed and hashed receipt in the sealed census.

    A replacement is an ordinary miss, not a reason to discard a whole
    checkpoint. An unreadable or redirected source must still fail closed.
    The observed generation belongs to the opened descriptor, even if the
    collector next replaces the name. Pack writes always read their input.
    """
    if (source.name != 'data_finmind' or entry.kind != 'file' or not entry.atomic_json_control
            or entry.read_path is not None or entry.partitioned_head or entry.virtual_base_member
            or not entry.path.startswith(_ATOMIC_RECEIPT_PREFIXES['data_finmind'])
            or not entry.path.endswith('.json') or not entry.source_stat
            or not 0 < entry.size <= 64*1024**2
            or not isinstance(entry.sha256, str) or not re.fullmatch('[a-f0-9]{64}', entry.sha256)):
        return False
    fd = open_readonly_no_symlinks(_entry_read_path(source, entry))
    try:
        info = os.fstat(fd)
        return (stat.S_ISREG(info.st_mode) and info.st_size == entry.size
                and stat.S_IMODE(info.st_mode) == entry.mode and _source_stat(info) == entry.source_stat)
    finally:
        os.close(fd)


def _read_atomic_json_control(source: Path, entry: _SourceEntry) -> bytes:
    """Observe one complete JSON from its stable FD, not a global-time snapshot.

    No additional file, omitted fsync or mutable-source hardlink is created.
    Cold ZIP installation and full independent reconstruction remain required.
    An atomic replacement after open cannot change the held observation; an
    in-place write must pass the bounded FD/size/JSON fences or be retried.
    """
    path = _entry_read_path(source, entry)
    if entry.read_path is not None or not _is_atomic_json_control(source, entry.path):
        raise SnapshotError('atomic JSON observation is outside its named source scope')
    for attempt in range(3):
        descriptor = open_readonly_no_symlinks(path)
        try:
            stream = os.fdopen(descriptor, 'rb')
        except BaseException:
            os.close(descriptor)
            raise
        with stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_size > 64 * 1024**2:
                raise SnapshotError('atomic JSON control exceeds its bounded regular-file scope')
            # BufferedReader allocates for its requested size, even for a tiny
            # receipt. Millions of bounded controls do not each need a 64 MiB
            # allocation. One extra byte detects growth; the unchanged FD/size
            # fences below still reject an append, truncation or in-place edit.
            raw = stream.read(before.st_size + 1)
            after = os.fstat(stream.fileno())
        if _source_stat(before)[:4] == _source_stat(after)[:4] and len(raw) == before.st_size:
            try:
                control = json.loads(raw)
            except ValueError:
                if attempt == 2:
                    raise
                continue
            if source.name == 'data_finmind' and entry.path.startswith(_FINMIND_REPORT_PREFIX):
                entry.finmind_report = _finmind_report_binding(entry.path, control)
            entry.size = len(raw)
            entry.mode = stat.S_IMODE(before.st_mode)
            entry.source_stat = _source_stat(before)
            return raw
        if attempt == 2:
            raise SnapshotError(f'atomic JSON control changed during bounded observation: {entry.path}')
    raise AssertionError('bounded JSON observation did not finish')


def _guard_observation_cohort(source: Path, entries: Iterable[_SourceEntry], root_identity, *,
                              progress=None, close_links=None) -> None:
    """Additions are the next version; changes to selected bytes still fail.

    This is not an atomic workspace/database snapshot and grants no shared
    publication or source-retirement authority. A sealed producer SHA can
    stand in for rehashing the same readonly generation. Pre-frozen controls/known published mutable
    outputs use read_path. Named JSON controls explicitly opt into stable-FD
    observations at read time; unknown selected payload mutations still fail.
    """
    if _source_stat(source.lstat())[:2] != root_identity:
        raise SnapshotError("observation cohort root was replaced")
    completed = 0
    for completed, entry in enumerate(entries, 1):
        if entry.kind == "file":
            if entry.atomic_json_control:
                # These exact bytes were observed and completely hashed during
                # routing/packing, not promised to remain today's current head.
                if not entry.sha256 or not entry.storage:
                    raise SnapshotError('atomic JSON observation has no sealed storage')
            else:
                _ensure_source_stat(_entry_read_path(source, entry), entry)
        elif entry.kind == "directory":
            path = _entry_read_path(source, entry)
            info = path.lstat()
            if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != entry.mode:
                raise SnapshotError(f"selected cohort directory changed: {path}")
        else:
            path = _entry_read_path(source, entry)
            original = (close_links or {}).get(entry.path, entry.target)
            if not path.is_symlink() or os.readlink(path) != original:
                raise SnapshotError(f"selected cohort symlink changed: {path}")
        if progress is not None and completed % 4096 == 0:
            progress(completed)
    if progress is not None:
        progress(completed)


def _guard_merged_observation_cohort(source, entries, root_identity, physical_total, report):
    """Recheck only the original physical rows after merging fixed history."""
    def pulse(done, *, force=False):
        report("rechecking_merged_physical_source", force=force,
               phase_completed=done, phase_total=physical_total)

    def physical_rows():
        checked = 0
        for scanned, entry in enumerate(entries, 1):
            if not entry.virtual_base_member:
                yield entry
                # The guard has consumed and validated this row.
                checked += 1
            # History-only spans can also take minutes. The existing reporter
            # throttles writes, without counting a skipped row as completed.
            if scanned % 1024 == 0:
                pulse(checked)
        if checked != physical_total:
            raise SnapshotError("physical cohort size changed during inventory merge")

    pulse(0, force=True)
    _guard_observation_cohort(source, physical_rows(), root_identity)
    pulse(physical_total, force=True)


def _copy_and_hash(source: Path, destination: Path, *, progress=None, source_reader=None) -> str:
    digest = hashlib.sha256()
    completed, next_report = 0, 0.0
    opened = contextlib.nullcontext(source_reader) if source_reader is not None else source.open("rb")
    with opened as input_stream, destination.open("xb") as output_stream:
        while block := input_stream.read(8 * 1024 * 1024):
            digest.update(block)
            output_stream.write(block)
            completed += len(block)
            if progress is not None and time.monotonic() >= next_report:
                progress(completed)
                next_report = time.monotonic() + 2.0
        output_stream.flush()
        os.fsync(output_stream.fileno())
    return digest.hexdigest()


_E_FIRST_8G_SOURCE_DIR = Path('/srv/stockagent-workspace/migration/stream-source-repack-v1/binance/'
                              'ce0f8747ca4da7b6f18184711a702d2a67e0fd81549f4384fc86e56aa77e28b8')


def _native_copy_and_hash(source: Path, destination: Path, *, progress=None, reserve_bytes=None,
                          on_created=None, source_reader=None) -> str:
    """Durable C-to-D stream with independent Linux and Windows full SHA."""
    from stockagent.data_sync.windows_cold_io import BinaryWriter

    if reserve_bytes is not None:
        if type(reserve_bytes) is not int or not 8 * 1024**3 <= reserve_bytes <= 64 * 1024**3:
            raise SnapshotError('native immutable write reserve is outside the bounded migration range')
        if reserve_bytes < 12 * 1024**3:
            # Only the user's exact E-only Binance generation may borrow this
            # extra backup margin. Neither an arbitrary caller nor a changed
            # stage can lower the original bound for another dataset.
            from stockagent.data_sync import workspace_volume
            source = Path(source).absolute()
            if (reserve_bytes != 8 * 1024**3 or source.parent != _E_FIRST_8G_SOURCE_DIR
                    or re.fullmatch(r'(?:pack-[a-f0-9]{64}\.zip|inventory-[a-f0-9]{64}\.jsonl\.gz)', source.name) is None
                    or source.is_symlink() or not source.is_file() or source.resolve(strict=True) != source):
                raise SnapshotError('native immutable write reserve is outside its exact E-first scope')
            workspace_volume.check()
    digest = hashlib.sha256()
    writer = (BinaryWriter(destination) if reserve_bytes is None
              else BinaryWriter(destination, reserve_bytes=reserve_bytes))
    completed, next_report = 0, 0.0
    try:
        if on_created is not None:
            # The native writer has exclusively created the empty name and
            # has not received any input. Bind its inode before streaming.
            on_created(destination)
        with (contextlib.nullcontext(source_reader) if source_reader is not None else source.open("rb")) as stream:
            while block := stream.read(8 * 1024 * 1024):
                digest.update(block)
                writer.write(block)
                completed += len(block)
                if progress is not None and time.monotonic() >= next_report:
                    progress(completed)
                    next_report = time.monotonic() + 2.0
        result = writer.finish()
        if result.get("sha256") != digest.hexdigest():
            raise SnapshotError("native durable copy checksum differs; partial retained")
        return digest.hexdigest()
    finally:
        writer.close()


def _publication_staging_root(sync_root: Path, *, allow_existing: bool = False) -> Path:
    """Keep new public and private D builds on the enrolled E workspace."""
    primary, private = _PUBLIC_CEX_AUTHORITY, _NATIVE_PARTITIONED_AUTHORITY
    if sync_root in (primary, private):
        from stockagent.data_sync.workspace_volume import ENROLLMENT, WorkspaceHeadroom, admit, path as workspace_path
        if ENROLLMENT.exists() or ENROLLMENT.is_symlink():
            # Enrolled E missing or identity drift fails closed. Small durable
            # control journals and all committed objects keep their old owners.
            name = 'packed' if sync_root == primary else 'private-packed'
            try:
                admit(0)
            except WorkspaceHeadroom:
                if not allow_existing:
                    raise
                # Looking up a closed landing does not allocate space. Its
                # caller must admit every new scratch or payload write.
                root = workspace_path('build') / name
                if root.resolve(strict=True) != root or not root.is_dir():
                    raise SnapshotError('the enrolled E publication staging directory is unavailable')
                return root
            return workspace_path('build', create=True) / name
    return sync_root / '.local-state/staging'


def _copy_publication_blob(source: Path, temporary: Path, *, size: int, native_d: bool) -> str:
    # Native FileStream accepts D paths only. E ext4 staging must use Linux
    # I/O; the later cross-volume immutable install performs its own D write.
    if (native_d and size >= 512 * 1024**2
            and temporary.is_relative_to(Path('/srv/stockagent-packed'))):
        return _native_copy_and_hash(source, temporary)
    return _copy_and_hash(source, temporary)


def _check_encoded_seal(sealed: Path, digest: str, size: int) -> None:
    before = sealed.lstat()
    if (not stat.S_ISREG(before.st_mode) or before.st_size != size
            or sha256_file(sealed) != digest or _source_stat(before) != _source_stat(sealed.lstat())):
        raise SnapshotError('sealed SSD input differs from its content address')


def _seal_encoded_landing(temporary: Path, sealed: Path, digest: str, size: int):
    """One durable retry name under the original per-dataset publisher lock."""
    if os.path.lexists(sealed):
        _check_encoded_seal(sealed, digest, size)
    else:
        with temporary.open('rb') as stream:
            os.fsync(stream.fileno())
        os.link(temporary, sealed, follow_symlinks=False)
        _fsync_directory(sealed.parent)
    temporary.unlink()
    return sealed


def _land_external_blob(staging: Path, dataset: str, path: Path, entry: _SourceEntry,
                        digest: str, *, admission=None) -> tuple[Path, int | None]:
    """Keep one sealed SSD input per dataset/content when a cold install must retry.

    The caller owns that dataset's publication lock. Incomplete work has a
    separate name. Only the expected complete bytes can enter a D transaction.
    """
    sealed = staging / f'{dataset}-{digest}.sealed-blob'
    growth = 0
    if os.path.lexists(sealed):
        # Already allocated on E. Validate exactly this generation without
        # asking another writer to surrender capacity for a nonexistent copy.
        # A disappearance or mismatch fails the read, never writes unadmitted.
        _check_encoded_seal(sealed, digest, entry.size)
    else:
        space = admission(staging, entry.size) if admission is not None else contextlib.nullcontext()
        with space as growth:
            temporary = staging / f'blob-{uuid.uuid4().hex}.partial'
            if _copy_publication_blob(path, temporary, size=entry.size, native_d=False) != digest:
                raise SnapshotError(f'source file changed during SSD landing: {path}')
            _ensure_source_stat(path, entry)
            _seal_encoded_landing(temporary, sealed, digest, entry.size)
    _ensure_source_stat(path, entry)
    return sealed, growth


_NATIVE_PARTITIONED_AUTHORITY = Path('/srv/stockagent-packed/.local-state/private-history')
_PUBLIC_CEX_AUTHORITY = Path('/srv/stockagent-packed')
_NATIVE_IMMUTABLE_ROOTS = frozenset((
    Path('/srv/stockagent-packed'),
    Path('/srv/stockagent-packed/.local-state/private-history'),
))
MIN_NATIVE_IMMUTABLE_HASH_BYTES = 64 * 1024**2


def _installed_object_sha256(sync_root: Path, destination: Path) -> str:
    """Hash every byte; avoid returning large D objects through the WSL bridge.

    Small/portable objects keep their existing streaming reader. The native
    adapter retains fresh authority, exact path, full SHA and generation gates;
    a failed startup or refused buffer can be recovered by hashing the same enrolled D inode.
    """
    info = destination.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise SnapshotError(f'content-addressed object is not regular: {destination}')
    if (sync_root in _NATIVE_IMMUTABLE_ROOTS
            and destination.is_relative_to(sync_root / 'objects')
            and MIN_NATIVE_IMMUTABLE_HASH_BYTES <= info.st_size):
        from stockagent.data_sync.windows_cold_io import NativeReadStartupUnavailable, hash_many, native_hash_member_limit, windows_path
        native = windows_path(destination) if info.st_size > MAX_NATIVE_HASH_MEMBER_BYTES else None
        if info.st_size <= native_hash_member_limit(native):
            _check_native_pack_read_authority(sync_root)
            try:
                proofs = hash_many([destination])
            except NativeReadStartupUnavailable:
                pass
            except OSError as error:
                if error.errno != errno.ENOMEM:
                    raise
            else:
                if set(proofs) != {destination}:
                    raise SnapshotError('native immutable hash omitted or added an exact member')
                return proofs[destination]
            from stockagent.data_sync.cold_primary import hash_mounted_d_file
            return hash_mounted_d_file(destination, info.st_size)
    return sha256_file(destination)


def _mounted_immutable_copy(sync_root, source, incoming, expected_sha256, reserve, *,
                            progress=None, source_reader=None, on_created=None):
    """Use the enrolled D inode after a confirmed pre-input native failure."""
    from stockagent.data_sync.cold_primary import d_primary_incoming_alias, hash_mounted_d_file

    size = source.stat().st_size
    if shutil.disk_usage(sync_root).free < reserve + size:
        raise SnapshotError('D source copy lost its admitted allocation before mounted fallback')
    with incoming.open('xb'):
        if on_created is not None:
            on_created(incoming)
    alias = d_primary_incoming_alias(incoming)
    original = incoming.lstat()
    alias_original = alias.lstat()
    digest = hashlib.sha256()
    copied = 0
    opened = contextlib.nullcontext(source_reader) if source_reader is not None else source.open('rb')
    with opened as reader, os.fdopen(os.open(alias, os.O_RDWR|os.O_NOFOLLOW|os.O_CLOEXEC), 'r+b') as writer:
        opened_D = os.fstat(writer.fileno())
        if (not os.path.samestat(alias_original, opened_D) or opened_D.st_ino != original.st_ino
                or opened_D.st_size != 0 or opened_D.st_nlink != 1 or not stat.S_ISREG(opened_D.st_mode)):
            raise SnapshotError('mounted source copy inode differs')
        while block := reader.read(8*1024**2):
            if copied + len(block) > size or shutil.disk_usage(sync_root).free < reserve + size - copied:
                raise SnapshotError('D source copy exceeded its reserved allocation')
            writer.write(block)
            digest.update(block)
            copied += len(block)
            if progress is not None:
                progress(copied)
        writer.flush()
        os.fsync(writer.fileno())
        check = _source_stat(os.fstat(writer.fileno()))
        actual = hash_mounted_d_file(incoming, size, incoming=True)
        if (copied != size or actual != expected_sha256 or digest.hexdigest() != actual
                or check != _source_stat(os.fstat(writer.fileno())) or check != _source_stat(alias.lstat())
                or not os.path.samestat(original, incoming.lstat()) or d_primary_incoming_alias(incoming) != alias):
            raise SnapshotError('mounted source copy did not pass independent full D readback')
    return actual


def _install_immutable_object(
    sync_root: Path,
    temporary: Path,
    destination: Path,
    *,
    expected_sha256: str,
    pending_directories: set[Path] | None = None,
    retain_source: bool = False,
    on_copy=None,
    native_reserve_bytes=None,
    on_incoming=None,
    source_reader=None,
    write_admission=None,
) -> bool:
    if type(retain_source) is not bool:
        raise SnapshotError('immutable install source retention must be an explicit boolean')
    _ensure_shared_packed_directory(sync_root, destination.parent)
    reused = False
    if destination.exists():
        if destination.is_symlink() or _installed_object_sha256(sync_root, destination) != expected_sha256:
            raise SnapshotError(f"content-addressed object is corrupt: {destination}")
        reused = True
    else:
        # Persist bytes BEFORE exposing the immutable name to another publisher.
        # Include ZIP payloads, not just already-fsynced blobs/inventories.
        with (contextlib.nullcontext(source_reader) if source_reader is not None else temporary.open("rb")) as stream:
            os.fsync(stream.fileno())
        # E builds closed objects on SSD; D receives one sequential immutable
        # write. Hardlinks cannot cross volumes. Keep E bytes until a durable,
        # fully hashed D incoming object has been installed without replacing
        # another publisher's winner.
        install_source = temporary
        if retain_source or temporary.stat().st_dev != destination.parent.stat().st_dev:
            incoming = sync_root / '.local-state' / 'incoming'
            incoming.mkdir(parents=True, exist_ok=True)
            install_source = incoming / ('object-' + uuid.uuid4().hex + '.partial')
            copy = _native_copy_and_hash if sync_root in _NATIVE_IMMUTABLE_ROOTS else _copy_and_hash
            options = {'progress': on_copy} if on_copy is not None else {}
            if source_reader is not None:
                options['source_reader'] = source_reader
            if copy is _native_copy_and_hash and native_reserve_bytes is not None:
                options['reserve_bytes'] = native_reserve_bytes
            if copy is _native_copy_and_hash and on_incoming is not None:
                options['on_created'] = on_incoming
            # The encoded object's exact size is known on E. An enrolled
            # publisher can acquire the physical D turn and admit the whole
            # incoming allocation before the native writer creates anything.
            with contextlib.ExitStack() as admission:
                reserve = None
                if write_admission is not None:
                    size = temporary.stat().st_size
                    try:
                        reserve = admission.enter_context(write_admission(size))
                    except SnapshotError as error:
                        if getattr(error,'encoded_bytes',None) == size:
                            error.encoded_sha256 = expected_sha256
                        raise
                try:
                    actual = copy(temporary, install_source, **options, **(
                        {'reserve_bytes':reserve} if copy is _native_copy_and_hash and type(reserve) is int
                        and 32*1024**3 <= reserve <= 64*1024**3 and 'reserve_bytes' not in options else {}))
                except SnapshotError as error:
                    from stockagent.data_sync.windows_cold_io import NativeWriterNotStarted, _NO_INTEROP_MESSAGE
                    if (copy is not _native_copy_and_hash or type(reserve) is not int or reserve < 32*1024**3
                            or not (isinstance(error, NativeWriterNotStarted) or str(error) == _NO_INTEROP_MESSAGE)
                            or os.path.lexists(install_source) or os.path.lexists(destination)):
                        raise
                    actual = _mounted_immutable_copy(sync_root, temporary, install_source, expected_sha256, reserve,
                                                    progress=on_copy, source_reader=source_reader, on_created=on_incoming)
            if actual != expected_sha256:
                raise SnapshotError('cross-volume immutable copy differs; original E bytes retained')
        # Link never replaces a retained object's inode under a live reader.
        try:
            os.link(install_source, destination, follow_symlinks=False)
        except FileExistsError:
            if destination.is_symlink() or _installed_object_sha256(sync_root, destination) != expected_sha256:
                raise SnapshotError(f"content-addressed object is corrupt: {destination}") from None
            reused = True
        if install_source != temporary:
            install_source.unlink()
    if not retain_source:
        temporary.unlink()
    # Even a reused winner may belong to a concurrent publisher that has not
    # flushed its directories yet. Our head must not depend on its later fsync.
    if pending_directories is None:
        _fsync_directory(destination.parent)
    else:
        parent = destination.parent
        while parent != sync_root:
            pending_directories.add(parent)
            parent = parent.parent
        pending_directories.add(sync_root)
    return reused


def _flush_object_directories(directories: set[Path]) -> None:
    """Persist every rename before any manifest/head or transport notification.

    Multiple immutable objects in a shard share one directory fsync, never a
    weaker data verification. An error must block the publication, not hide it.
    """
    for directory in sorted(directories, key=lambda p: (-len(p.parts), str(p))):
        descriptor = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def _bucket_for_path(path: str, bucket_count: int) -> int:
    digest = hashlib.sha256(path.encode("utf-8", errors="surrogateescape")).digest()
    return int.from_bytes(digest[:8], "big") % bucket_count


def _source_pack_directory(path: str) -> str:
    """Keep root members together and preserve the first source directory."""
    first, separator, _ = path.partition("/")
    return first if separator else ""


SPARSE_PACK_MINIMUM_BYTES = 8 * 1024**2
SPARSE_PACK_MAX_LIVE_BYTES = 512 * 1024
SPARSE_PACK_MAX_MEMBERS = 128


def sparse_pack_reference(item):
    return (item.get('kind') == 'pack'
            and type(item.get('bytes')) is int and item['bytes'] >= SPARSE_PACK_MINIMUM_BYTES
            and type(item.get('logical_bytes')) is int and 0 <= item['logical_bytes'] <= SPARSE_PACK_MAX_LIVE_BYTES
            and type(item.get('file_count')) is int and 0 < item['file_count'] <= SPARSE_PACK_MAX_MEMBERS)


class _SparsePackMembers:
    """Recognise a large old ZIP held in the new head by a few tiny live files."""

    def __init__(self, objects):
        self.members = {digest: [] for digest, item in objects.items()
                        if item['kind'] == 'pack' and item['bytes'] >= SPARSE_PACK_MINIMUM_BYTES}
        self.sizes = {}

    def observe(self, entry):
        if entry.storage['kind'] != 'pack':
            return
        digest = entry.storage['object_sha256']
        group = self.members.get(digest)
        if group is None:
            return
        total = self.sizes.get(digest, 0) + entry.size
        # Every referenced member must be available from the stable physical
        # source. Bound both metadata and the extra source bytes per old pack.
        if (entry.atomic_json_control or entry.virtual_base_member
                or len(group) >= SPARSE_PACK_MAX_MEMBERS or total > SPARSE_PACK_MAX_LIVE_BYTES):
            del self.members[digest]
            self.sizes.pop(digest, None)
            return
        self.sizes[digest] = total
        group.append(entry)

    def reroute(self, entries):
        selected = [group for group in self.members.values() if group]
        for group in selected:
            for entry in group:
                entry.storage = None
                entries.update(entry, changed_bucket=0)
        return sum(map(len, selected))


def _changed_pack_batches(entries: Iterable[_SourceEntry], *, layout: str,
                          target_bytes: int | None, wave_bytes: int | None = None,
                          staging_budget=None) -> Iterable[list[_SourceEntry]]:
    """Bound new packs without splitting files or mixing source datasets.

    The legacy path retains its exact count-only grouping. The source-local
    target is a logical-byte target, not a promise about compressed ZIP size.
    A single larger member is allowed and kept whole. Entries arrive in the
    publisher's path order, including when its metadata index has spilled.
    """
    iterator = iter(entries)
    if layout == PATH_HASH_PACK_LAYOUT and wave_bytes is None and staging_budget is None:
        while batch := list(itertools.islice(iterator, MAX_PACK_MEMBERS)):
            yield batch
        return
    if wave_bytes is not None:
        target_bytes = min(target_bytes or wave_bytes, wave_bytes)
    batch: list[_SourceEntry] = []
    group = None
    size = staged = 0
    budget = None
    for entry in iterator:
        cost = _pack_staging_bytes(entry) if staging_budget is not None else 0
        directory = _source_pack_directory(entry.path) if layout == SOURCE_DIRECTORY_PACK_LAYOUT else ""
        if batch and (directory != group or len(batch) >= MAX_PACK_MEMBERS
                      or (target_bytes not in (None, 0) and size + entry.size > target_bytes)
                      or (budget is not None and staged + cost > budget)):
            yield batch
            batch, size, staged = [], 0, 0
        if not batch:
            group = directory
            budget = staging_budget() if staging_budget is not None else None
        batch.append(entry)
        size += entry.size
        staged += cost
    if batch:
        yield batch


def _pack_staging_bytes(entry):
    return entry.size + 512 + 2 * len(os.fsencode(entry.path))


def _zip_info(entry: _SourceEntry) -> zipfile.ZipInfo:
    info = zipfile.ZipInfo(entry.path, date_time=(1980, 1, 1, 0, 0, 0))
    info.create_system = 3
    info.external_attr = (stat.S_IFREG | entry.mode) << 16
    info.compress_type = (
        zipfile.ZIP_STORED
        if Path(entry.path).suffix.lower() in _PACK_STORED_SUFFIXES
        else zipfile.ZIP_DEFLATED
    )
    return info


class _SeekablePackBuffer:
    """Coalesce ZIP header backpatches without changing a single ZIP byte.

    BufferedWriter flushes on every seek. ZIP revisits each member's header,
    making millions of small cold-drive writes despite a large write buffer.
    Keep one bounded dirty window instead. Seeks within it only move a logical
    cursor; a seek outside it first drains all bytes to the original file.
    Large members retain ordinary seek/backpatch behavior. This is not a new
    archive encoding, a source cache, or a relaxed durability boundary.
    """

    def __init__(self, stream, *, capacity: int = PACK_WRITE_BUFFER_BYTES,
                 digest_writes: bool = True):
        if type(capacity) is not int or capacity < 1:
            raise ValueError("pack write buffer must be positive")
        self._stream = stream
        self._capacity = capacity
        self._position = self._start = stream.tell()
        self._buffer = bytearray()
        # Hash only finalized sequential windows. ZIP may backpatch a member
        # header after its window was drained (e.g. a large stored member).
        # In that case the caller must retain the original complete-file read;
        # never return a digest of superseded bytes or a partial prefix.
        self._digest = hashlib.sha256()
        self._hashed_bytes = 0
        self._hash_valid = digest_writes and self._start == 0

    def tell(self):
        return self._position

    def seek(self, offset, whence=os.SEEK_SET):
        if whence == os.SEEK_SET:
            target = offset
        elif whence == os.SEEK_CUR:
            target = self._position + offset
        else:
            raise io.UnsupportedOperation("ZIP output only supports absolute/current seeks")
        if target < 0:
            raise ValueError("negative pack output position")
        if self._start <= target <= self._start + len(self._buffer):
            self._position = target
        else:
            self.flush()
            self._stream.seek(target)
            self._position = self._start = target
        return self._position

    def write(self, block):
        view = memoryview(block)
        length = len(view)
        while view:
            offset = self._position - self._start
            available = self._capacity - offset
            if not available:
                self.flush()
                continue
            count = min(available, len(view))
            self._buffer[offset:offset + count] = view[:count]
            self._position += count
            view = view[count:]
        return length

    def reserve_member(self, size_hint: int) -> None:
        """Drain between members before a likely header backpatch crosses a window.

        The hint only chooses a buffer boundary; it is never a size or SHA
        proof. A member which outgrows the window still takes the established
        complete-file hash fallback. ZIP bytes and the memory bound stay the
        same. Without this, even tiny members eventually straddle a window,
        invalidating the fused digest for almost every multi-window pack.
        """
        if (self._buffer and self._position == self._start + len(self._buffer)
                and size_hint > self._capacity - len(self._buffer)):
            self.flush()

    def flush(self):
        if self._buffer:
            self._stream.seek(self._start)
            if self._start != self._hashed_bytes:
                self._hash_valid = False
            view = memoryview(self._buffer)
            try:
                while view:
                    written = self._stream.write(view)
                    if type(written) is not int or not 0 < written <= len(view):
                        raise OSError("short pack write; retain uncommitted staging")
                    if self._hash_valid:
                        self._digest.update(view[:written])
                        self._hashed_bytes += written
                    view = view[written:]
            finally:
                view.release()
            self._buffer.clear()
        self._start = self._position
        self._stream.flush()

    def complete_sha256(self) -> str | None:
        """A producer digest, not fsync, immutable-install or cold-recovery proof."""
        if self._hash_valid and not self._buffer and self._position == self._hashed_bytes:
            return self._digest.hexdigest()
        return None


_PACK_PREFETCH_MAX_MEMBER_BYTES = 8 * 1024 * 1024


@contextlib.contextmanager
def _pack_source_inputs(source: Path, entries: Iterable[_SourceEntry], workers: int):
    """Read a bounded number of small files concurrently, in archive order.

    Each read retains the original descriptor and source-generation checks.
    The caller rechecks the source path after writing each prefetched member.
    Large files and atomic control observations keep the streaming path.
    """
    if workers == 1:
        yield ((entry, None) for entry in entries)
        return

    def read_exact(entry):
        with _open_source_entry(source, entry) as stream:
            payload = stream.read(entry.size + 1)
            if len(payload) != entry.size:
                raise SnapshotError(f"source file length changed while packing: {_entry_read_path(source, entry)}")
        return payload, hashlib.sha256(payload).hexdigest()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending = deque()
        iterator = iter(entries)

        def enqueue(entry):
            eligible = (not entry.atomic_json_control
                        and 0 <= entry.size <= _PACK_PREFETCH_MAX_MEMBER_BYTES)
            return entry, pool.submit(read_exact, entry) if eligible else None

        def ordered():
            for _ in range(workers):
                try:
                    pending.append(enqueue(next(iterator)))
                except StopIteration:
                    break
            while pending:
                entry, future = pending.popleft()
                yield entry, None if future is None else future.result()
                try:
                    pending.append(enqueue(next(iterator)))
                except StopIteration:
                    pass

        yield ordered()


def _write_pack(
    source: Path,
    entries: Iterable[_SourceEntry],
    temporary: Path,
    *,
    compression_level: int,
    on_entry: Callable[[_SourceEntry], None] | None = None,
    on_read: Callable[[int], None] | None = None,
    source_workers: int = 1,
    read_member=None,
) -> str | None:
    if type(source_workers) is not int or not 1 <= source_workers <= 16:
        raise ValueError("pack source workers must be an integer from 1 through 16")
    if read_member is not None and source_workers != 1:
        raise ValueError("custom pack readers require serial member admission")
    open_member = _open_source_entry if read_member is None else read_member
    with temporary.open("xb", buffering=0) as stream, _pack_source_inputs(source, entries, source_workers) as inputs:
        buffered = _SeekablePackBuffer(stream)
        with zipfile.ZipFile(
            buffered,
            mode="x",
            compression=zipfile.ZIP_DEFLATED,
            compresslevel=compression_level,
            allowZip64=True,
        ) as archive:
            for entry, prefetched in inputs:
                source_path = _entry_read_path(source, entry)
                raw = _read_atomic_json_control(source, entry) if entry.atomic_json_control else None
                member_size = len(raw) if raw is not None else entry.size
                # Leave room for a local/ZIP64 header, encoded name and likely
                # deflate expansion. The buffer itself detects all out-of-window
                # patches, including unexpectedly larger compressed members.
                buffered.reserve_member(member_size + member_size // 10
                                        + len(entry.path.encode('utf-8')) + 128)
                # ZipFile.open(ZipInfo, 'w') uses the member's level, not the
                # ZipFile constructor's level.  Explicitly bind it so capacity
                # planning and the caller's speed/ratio choice match the bytes
                # actually written.  Python 3.12 exposes only _compresslevel;
                # 3.13 adds the public spelling for the same field.
                info = _zip_info(entry)
                if hasattr(info, 'compress_level'):
                    info.compress_level = compression_level
                else:
                    info._compresslevel = compression_level
                if entry.atomic_json_control:
                    with archive.open(info, mode='w', force_zip64=True) as output_stream:
                        output_stream.write(raw)
                    entry.sha256 = hashlib.sha256(raw).hexdigest()
                    if on_entry is not None:
                        on_entry(entry)
                    continue
                if prefetched is None:
                    digest = hashlib.sha256()
                    with (
                        open_member(source, entry) as input_stream,
                        archive.open(info, mode="w", force_zip64=True) as output_stream,
                    ):
                        count = 0
                        while block := input_stream.read(8 * 1024 * 1024):
                            digest.update(block)
                            output_stream.write(block)
                            count += len(block)
                            if on_read is not None:
                                on_read(len(block))
                        if count != member_size:
                            raise SnapshotError(f"pack source member length differs: {source_path}")
                    observed_digest = digest.hexdigest()
                else:
                    payload, observed_digest = prefetched
                    with archive.open(info, mode="w", force_zip64=True) as output_stream:
                        output_stream.write(payload)
                    _ensure_source_stat(source_path, entry)
                if entry.sha256 is not None and entry.sha256 != observed_digest:
                    raise SnapshotError(f"source file changed while packing: {source_path}")
                entry.sha256 = observed_digest
                if on_entry is not None:
                    on_entry(entry)
        return buffered.complete_sha256()


def _hash_source_entry(source: Path, entry: _SourceEntry, *, native_d_io: bool = False) -> str:
    if entry.atomic_json_control:
        return hashlib.sha256(_read_atomic_json_control(source, entry)).hexdigest()
    source_path = _entry_read_path(source, entry)
    if native_d_io:
        _ensure_source_stat(source_path, entry)
        from stockagent.data_sync.windows_cold_io import hash_file
        digest = hash_file(source_path)
        _ensure_source_stat(source_path, entry)
    else:
        value = hashlib.sha256()
        with _open_source_entry(source, entry) as stream:
            # Most routed FinLab originals are only a few KiB. A buffered
            # read reserves the requested length even when it returns less.
            # Read to EOF and keep the usual descriptor + pathname fences.
            window = max(8192, min(entry.size + 1, 8 * 1024 * 1024))
            while block := stream.read(window):
                value.update(block)
        digest = value.hexdigest()
    return digest


def _hash_source_batch(source: Path, batch: list[_SourceEntry]) -> None:
    """Hash complete originals through one native child, then accept the batch.

    Keep every no-follow Linux descriptor until native EOF/exit, physical
    authority and both source generations pass. No partial batch can supply a
    reuse proof. This retains the original bytes; it is not a content cache.
    """
    if len(batch) == 1:
        batch[0].sha256 = _hash_source_entry(source, batch[0], native_d_io=True)
        return
    from stockagent.data_sync.windows_cold_io import binary_reader_many
    digests = []
    with contextlib.ExitStack() as opened:
        members = []
        for entry in batch:
            opened.enter_context(_open_source_entry(source, entry))
            members.append((_entry_read_path(source, entry), entry.size))
        with binary_reader_many(members) as stream:
            for path, count in members:
                digest = hashlib.sha256()
                remaining = count
                while remaining:
                    block = stream.read(min(8 * 1024**2, remaining))
                    if not block:
                        raise SnapshotError(f"truncated native source batch: {path}")
                    remaining -= len(block)
                    digest.update(block)
                digests.append(digest.hexdigest())
            if stream.read(1):
                raise SnapshotError("native source batch has excess bytes")
    for entry, digest in zip(batch, digests, strict=True):
        entry.sha256 = digest


def _reusable_storage(hint, entry, objects):
    if hint is None or entry.sha256 is None or int(hint.get('size', -1)) != entry.size or hint.get('sha256') != entry.sha256:
        return None
    storage = hint.get('storage')
    if isinstance(storage, Mapping) and all(digest in objects for digest, _ in _storage_extents(storage, entry.size)):
        return storage
    return None


class _AdaptiveHashReader:
    """Use the original reads to sample SSD stalls, without rereading any member."""

    def __init__(self, pool):
        self.pool = pool
        self.parallel_batches = 0
        self.overlapped_members = self.serial_members = 0

    def map(self, read, members):
        if self.parallel_batches and len(members) > 1:
            self.parallel_batches -= 1
            self.overlapped_members += len(members)
            return self.pool.map(read, members)
        self.serial_members += len(members)
        started, cpu = time.monotonic(), time.thread_time()
        results = list(map(read, members))
        wait = time.monotonic() - started - (time.thread_time() - cpu)
        # Cached small files cost less to hash inline than to send to a
        # thread pool. Periodically resample as the ordered source changes.
        if len(members) >= 8 and wait > len(members) * 0.00015:
            self.parallel_batches = 31
        return results


def _finlab_epoch(source):
    """A local optimization only. Reboots and source remounts require cold matching."""
    root = source.lstat()
    if (not stat.S_ISDIR(root.st_mode) or source.resolve(strict=True) != source or
            root.st_uid != os.geteuid() or root.st_mode & 0o022):
        raise ValueError('FinLab generation root is redirected or shared')
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    if not re.fullmatch('[0-9a-f-]{36}', boot):
        raise ValueError('FinLab boot id')
    value = ['finlab.generation.v1', boot, str(source), root.st_dev, root.st_ino]
    return hashlib.sha256(json.dumps(value, separators=(',', ':')).encode()).digest(), root.st_dev


def _finlab_token(entry, digest, root_device):
    if entry.mode & 0o222:
        return None
    return _local_generation_token(entry, digest, root_device)


def _openbb_token(entry, digest, root_device):
    # Apply the fully routed OpenBB cache's generation check to exactly
    # these two data trees. Never treat a mutable control as a data file.
    if entry.mode & 0o222:
        name = entry.path
        if (entry.mode not in (0o600, 0o644) or entry.kind != 'file'
                or not name.startswith(('data/', '_quarantine/')) or not name.endswith('.parquet')
                or '\\' in name or '\x00' in name or any(s in ('', '.', '..') for s in name.split('/'))):
            return None
    return _local_generation_token(entry, digest, root_device)


def _local_generation_token(entry, digest, root_device):
    """An exact proof needs both a stable local generation and the pinned prior byte SHA."""
    if (entry.atomic_json_control or entry.partitioned_head
            or entry.read_path is not None or entry.virtual_base_member or not entry.source_stat
            or entry.source_stat[0] != root_device or entry.source_stat[2] != entry.size
            or not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest)):
        return None
    import struct
    signature = struct.pack('<QQQqqH', *entry.source_stat, entry.mode)
    return hashlib.sha256(signature + bytes.fromhex(digest) + entry.path.encode("utf-8", errors="surrogatepass")).digest()


def _finlab_frame(epoch, next_tokens):
    value = epoch + bytes(next_tokens)
    return value + hashlib.sha256(value).digest()


def _finlab_unframe(epoch, data):
    if (len(data) < 96 or len(data) % 32 or data[:32] != epoch or
            hashlib.sha256(memoryview(data)[:-32]).digest() != data[-32:]):
        raise ValueError('FinLab generation data changed')
    return frozenset(data[i:i + 32] for i in range(32, len(data) - 32, 32))


class _FinLabGenerationHints:
    """One replacement file under the FinLab tmpfs owner, no history and no storage authority."""
    def __init__(self, source, checkpoint):
        self.source = source
        self.checkpoint = checkpoint
        self.index = checkpoint.root / 'generation-hints-v1.bin'
        self.epoch, self.device = _finlab_epoch(source)
        self.pending = bytearray()
        self.last_frame = None
        self.tokens = frozenset()
        self.reused = self.reused_bytes = 0
        try:
            info = checkpoint._metadata(self.index)
            if info.st_size * 6 > volatile_growth_bytes() or stat.S_IMODE(info.st_mode) != 0o600:
                return
            with os.fdopen(os.open(self.index, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK), 'rb') as handle:
                if not os.path.samestat(info, os.fstat(handle.fileno())):
                    return
                value = handle.read(info.st_size + 1)
                if len(value) != info.st_size or _source_stat(self.index.lstat()) != _source_stat(info):
                    return
            self.tokens = _finlab_unframe(self.epoch, value)
            self.last_frame = value[-32:]
        except (OSError, ValueError, SnapshotError, MemoryError):
            pass

    def match(self, entry, prior):
        return self._match_token(entry, prior, _finlab_token)

    def _match_token(self, entry, prior, token):
        if not self.tokens or prior is None or prior.get('size') != entry.size:
            return False
        digest = prior.get('sha256')
        if token(entry, digest, self.device) not in self.tokens:
            return False
        # Check the live inode at use. The ordinary end-of-cohort fence still runs.
        try:
            info = (self.source / entry.path).lstat()
        except OSError:
            return False
        if (not stat.S_ISREG(info.st_mode) or _source_stat(info) != entry.source_stat
                or stat.S_IMODE(info.st_mode) != entry.mode or info.st_uid != os.geteuid()
                or info.st_nlink != 1):
            return False
        entry.sha256 = digest
        self.reused += 1
        self.reused_bytes += entry.size
        return True

    def checked_rows(self, entries):
        for entry in entries:
            yield entry
            if entry.kind == 'file':
                self.observe(entry)

    def observe(self, entry):
        if self.pending is None:
            return
        try:
            token = _finlab_token(entry, entry.sha256, self.device)
            if token is not None:
                if len(self.pending) % (512 * 1024) == 0 and volatile_growth_bytes() < 512 * 1024:
                    self.pending = None
                    return
                self.pending.extend(token)
        except (ValueError, OSError, MemoryError):
            self.pending = None

    def finish(self):
        self.tokens = frozenset()
        if not self.pending:
            return
        try:
            size = len(self.pending) + 64
            if _finlab_epoch(self.source)[0] != self.epoch or 3 * size > volatile_growth_bytes():
                return
            if os.path.lexists(self.index):
                self.checkpoint._metadata(self.index)
            frame = _finlab_frame(self.epoch, self.pending)
            if frame[-32:] != self.last_frame:
                with self.checkpoint.admit(self.checkpoint.root, size):
                    atomic_write_bytes(self.index, frame, mode=0o600, durable=False)
        except (ValueError, OSError, SnapshotError, MemoryError):
            pass
        finally:
            self.pending = None


def _openbb_route_root():
    return Path('/dev/shm') / f'stockagent-openbb-source-census-{os.geteuid()}'


class _OpenBBRouteBlocks:
    """Bounded, restartable hash hints. Never a census, a donor or a publication.

    The private tmpfs census owner serializes writers. Committed blocks have
    fixed names (no per-attempt history), and a replacement is atomic. A
    different ordering can only lower the hit rate. The prior SHA, path and
    exact live generation are always checked before reusing a digest.
    """
    width = 8192

    def __init__(self, source, checkpoint, dataset, base):
        self.source, self.checkpoint = source, checkpoint
        if (dataset != 'local-openbb' or source != _OPENBB_RESUME_ROOT
                or not checkpoint.volatile_scope
                or checkpoint.root != _openbb_route_root()
                or not isinstance(base, tuple) or len(base) != 2
                or not isinstance(base[0], str) or not base[0].startswith('local-openbb-')
                or not isinstance(base[1], str) or not re.fullmatch('[0-9a-f]{64}', base[1])):
            raise ValueError('not a pinned OpenBB checkpoint')
        self.root_epoch, self.device = _finlab_epoch(source)
        scope = json.dumps(['openbb.route.v2', dataset, base, checkpoint.volatile_scope,
                            self.width], separators=(',', ':')).encode()
        self.epoch = hashlib.sha256(self.root_epoch + scope).digest()
        self.pending = bytearray()
        self.tokens = frozenset()
        self.reused = self.reused_bytes = self.visited = self.completed = 0
        self.frames = {}
        self.disabled = False

    def _block(self, index):
        key = hashlib.sha256(self.epoch + index.to_bytes(8, 'big')).digest()
        return self.checkpoint.root / f'openbb-route-{index:08x}.bin', key

    def match(self, entry, prior):
        index, offset = divmod(self.visited, self.width)
        self.visited += 1
        if not offset:
            self.tokens = frozenset()
            path, key = self._block(index)
            try:
                info = self.checkpoint._metadata(path)
                if (96 <= info.st_size <= self.width * 32 + 64
                        and stat.S_IMODE(info.st_mode) == 0o600):
                    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
                    with os.fdopen(os.open(path, flags), 'rb') as handle:
                        if not os.path.samestat(info, os.fstat(handle.fileno())):
                            return False
                        value = handle.read(info.st_size + 1)
                    if len(value) == info.st_size and _source_stat(path.lstat()) == _source_stat(info):
                        self.tokens = _finlab_unframe(key, value)
                        self.frames[index] = value[-32:]
            except (OSError, ValueError, SnapshotError, MemoryError):
                pass
        return _FinLabGenerationHints._match_token(self, entry, prior, _openbb_token)

    def record(self, entry):
        """Called only after ordinary routing verified or hashed this row."""
        if self.disabled:
            return
        index, offset = divmod(self.completed, self.width)
        self.completed += 1
        try:
            token = _openbb_token(entry, entry.sha256, self.device)
            if token is not None:
                self.pending.extend(token)
            if offset == self.width - 1:
                self._seal(index)
        except (OSError, ValueError, SnapshotError, MemoryError):
            self.disabled = True
            self.pending.clear()

    def _seal(self, index):
        if not self.pending:
            return
        path, key = self._block(index)
        frame = _finlab_frame(key, self.pending)
        self.pending.clear()
        if self.frames.pop(index, None) == frame[-32:]:
            return
        if _finlab_epoch(self.source)[0] != self.root_epoch:
            raise ValueError('OpenBB root changed')
        if os.path.lexists(path):
            self.checkpoint._metadata(path)
        with self.checkpoint.admit(self.checkpoint.root, len(frame)):
            atomic_write_bytes(path, frame, mode=0o600, durable=False)

    def finish(self):
        # Only the normal end of the routing loop may commit the tail.
        if not self.disabled and self.visited == self.completed and self.pending:
            try:
                self._seal(self.completed // self.width)
            except (OSError, ValueError, SnapshotError, MemoryError):
                self.disabled = True
        self.tokens = frozenset()


def _publication_file_routes(source, entries, previous_files, *, previous,
                             file_chunk_bytes, file_chunking, loose_file_threshold_bytes,
                             native_d_io, content_reuse_sizes=frozenset(), previous_hint_lookup=None,
                             retry_hint_lookup=None, source_seals=None, local_hash_pool=None, verified_sha=None,
                             generation_hints=None, finlab_summary=None, openbb_blocks=None):
    """Consume hints once, batching only files which require a complete hash.

    First-baseline small files still hash once while packing. Chunked files
    still use their existing one-pass writer, and atomic controls retain their
    original snapshot semantics. Other namespaces keep the portable reader.
    """
    pending, pending_bytes, pending_mode = [], 0, None

    def hashed_routes():
        members = [route[0] for route in pending]
        if pending_mode == "native":
            _hash_source_batch(source, members)
        else:
            # Wait for the whole bounded batch before accepting its hints.
            # A failed open or changed source still rejects the publication.
            # Atomic FinLab receipts can be replaced between census and open.
            # Count their observed sizes once, on the one routing thread.
            before = sum(e.size for e in members) if finlab_summary is not None else 0
            digests = list(local_hash_pool.map(partial(_hash_source_entry, source), members))
            if finlab_summary is not None:
                finlab_summary['logical_bytes'] += sum(e.size for e in members) - before
            for entry, digest in zip(members, digests, strict=True):
                entry.sha256 = digest
        yield from (row[:4] + (True, row[4]) for row in pending)

    hint = previous_files.take_file_hint if previous_hint_lookup is None else previous_hint_lookup
    for entry in entries:
        if entry.kind != "file":
            continue
        prior = hint(entry.path)
        retry = retry_hint_lookup(entry.path) if retry_hint_lookup is not None else None
        if ((openbb_blocks is not None and openbb_blocks.match(entry, prior))
                or (verified_sha is not None and verified_sha(entry))
                or generation_hints is not None and generation_hints.match(entry, prior)
                or source_seals is not None and (source_seals.match(entry, prior)
                    or retry is not None and retry is not prior and source_seals.match(entry, retry))):
            # A previous attempt can already own a sealed pack for this same
            # readonly producer generation, even before the D head advances.
            if pending:
                yield from hashed_routes()
                pending, pending_bytes = [], 0
            yield entry, prior, False, False, True, retry
            continue
        prior_storage = prior.get("storage") if prior else None
        possible_content_reuse = content_reuse_sizes is None or entry.size in content_reuse_sizes
        one_pass = (not possible_content_reuse and not entry.atomic_json_control and file_chunk_bytes is not None and entry.size > file_chunk_bytes
            and entry.size >= loose_file_threshold_bytes
            and (prior is None or int(prior.get("size", -1)) != entry.size
                 or (isinstance(prior_storage, Mapping) and prior_storage.get("kind") == "chunks"
                     and previous is not None
                     and previous.manifest["archive"].get("file_chunking", "fixed-v1") == file_chunking
                     and previous.manifest["archive"].get("file_chunk_bytes") == file_chunk_bytes)))
        new_small_file = (not possible_content_reuse and prior is None and retry is None
                          and (entry.atomic_json_control or entry.size < loose_file_threshold_bytes))
        route = (entry, prior, new_small_file, one_pass, retry)
        mode = None
        if (finlab_summary is not None and local_hash_pool is not None and not native_d_io
                and entry.atomic_json_control and not new_small_file and prior is not None
                and entry.read_path is None and entry.size <= 1024**2
                and entry.path.startswith(('intraday/receipts/', 'intraday/attempts/',
                                           'intraday/derived_minute/receipts/'))):
            # The existing bounded JSON observer still opens, validates and
            # parses every mutable receipt. No metadata-only acceptance.
            mode = "local"
        elif not new_small_file and not one_pass and not entry.atomic_json_control:
            if native_d_io and 0 <= entry.size <= MAX_NATIVE_HASH_MEMBER_BYTES:
                from stockagent.data_sync.windows_cold_io import windows_path
                if windows_path(_entry_read_path(source, entry)) is not None:
                    mode = "native"
            if (mode is None and local_hash_pool is not None and not native_d_io
                    and entry.size < loose_file_threshold_bytes and 0 <= entry.size <= 1024**2):
                mode = "local"
        batch_limit = 64 if mode == "local" else MAX_NATIVE_SOURCE_HASH_FILES
        if pending and (mode != pending_mode or len(pending) == batch_limit
                        or pending_bytes + entry.size > MAX_NATIVE_HASH_BATCH_BYTES):
            yield from hashed_routes()
            pending, pending_bytes = [], 0
        if mode is not None:
            pending.append(route)
            pending_bytes += entry.size
            pending_mode = mode
        else:
            yield (*route[:4], False, retry)
    if pending:
        yield from hashed_routes()


def _is_ordered_subset(selected: list[str], available: list[str]) -> bool:
    iterator = iter(available)
    return all(any(candidate == expected for candidate in iterator) for expected in selected)


class _InventoryStagingLimit(SnapshotError):
    """The encoded inventory did not fit in its transient RAM stage."""


class _InventoryWindow:
    """Recheck real headroom as compressed batches arrive, never per input row."""

    def __init__(self, tmpfs=None):
        self.tmpfs = tmpfs
        self.remaining = self.until_sample = 0
        self.next_sample = 0.0

    def consume(self, size):
        if not size:
            return
        if size > min(self.remaining, self.until_sample) or time.monotonic() >= self.next_sample:
            self.remaining = volatile_growth_bytes(self.tmpfs)
            self.until_sample = 16 * 1024**2
            self.next_sample = time.monotonic() + 1
        if size > self.remaining:
            raise _InventoryStagingLimit("inventory staging exceeds live memory or tmpfs headroom")
        self.remaining -= size
        self.until_sample -= size


def _encoded_inventory_stage():
    from stockagent.data_sync.packed_sqlite_delta import BLOCK, tmpfs_stage
    limit = FINMIND_ENCODED_INVENTORY_RAM_BYTES
    return tmpfs_stage(16 * BLOCK if limit is None else limit)


class _InventoryDigestWriter:
    """Hash the sequential compressed bytes, including the gzip header/trailer.

    This avoids rereading the newly written inventory on the cold drive. A
    failed/zero-length write must not yield a usable digest or installed object.
    Durability and subsequent independent object verification stay with callers.
    """

    def __init__(self, stream, maximum_bytes=None):
        self.stream = stream
        self.digest = hashlib.sha256()
        self.remaining = maximum_bytes

    def write(self, block):
        view = memoryview(block)
        length = len(view)
        if isinstance(self.remaining, _InventoryWindow):
            self.remaining.consume(length)
        elif self.remaining is not None:
            if length > self.remaining:
                raise _InventoryStagingLimit("encoded inventory exceeds its admitted RAM staging size")
            self.remaining -= length
        while view:
            written = self.stream.write(view)
            if type(written) is not int or not 0 < written <= len(view):
                raise OSError("short inventory write; retain uncommitted staging")
            self.digest.update(view[:written])
            view = view[written:]
        return length

    def flush(self):
        self.stream.flush()


PAPER_JOURNAL_OBJECT = re.compile(r'([a-f0-9]{64})\.(?:json|zst)')


def _write_inventory(temporary: Path, entries: Iterable[_SourceEntry], *, progress=None,
                     maximum_encoded_bytes=None, verify_journal_addresses=False) -> str:
    with temporary.open("xb") as raw_stream:
        observed = _InventoryDigestWriter(raw_stream, maximum_encoded_bytes)
        # Coalesce small canonical rows before entering the Python gzip writer.
        # Keep its original compression level, header, row order and exact bytes.
        # The buffer is bounded; a large row can pass directly to the compressor.
        with io.BufferedWriter(gzip.GzipFile(
            filename="",
            mode="wb",
            compresslevel=6,
            fileobj=observed,
            mtime=0,
        ), buffer_size=1024 * 1024) as stream:
            completed = 0
            for completed, entry in enumerate(entries, 1):
                if verify_journal_addresses and (match := PAPER_JOURNAL_OBJECT.fullmatch(entry.path)):
                    if entry.kind != 'file' or entry.sha256 != match[1]:
                        raise SnapshotError('paper journal object differs from its content address')
                stream.write(_canonical_json_bytes(entry.inventory_row()))
                if progress is not None and completed % 4096 == 0:
                    progress(completed)
        raw_stream.flush()
        os.fsync(raw_stream.fileno())
    if progress is not None:
        progress(completed)
    return observed.digest.hexdigest()


class _InventoryReferenceCounts:
    """Accumulate the final logical tree only, once per codec attempt."""

    __slots__ = ("objects", "rows", "files", "logical", "complete")

    def __init__(self):
        self.objects: dict[str, dict[str, int]] = {}
        self.rows = self.files = self.logical = 0
        self.complete = False

    def _add(self, digest, count):
        usage = self.objects.get(digest)
        if usage is None:
            self.objects[digest] = {"file_count": 1, "logical_bytes": count}
        else:
            usage["file_count"] += 1
            usage["logical_bytes"] += count

    def observe(self, entries):
        if self.complete or self.rows:
            raise SnapshotError("inventory reference collector cannot be reused")
        for entry in entries:
            self.rows += 1
            if entry.kind == "file":
                if not entry.storage or not entry.sha256:
                    raise SnapshotError(f"file was not assigned to a packed object: {entry.path}")
                self.files += 1
                self.logical += entry.size
                extents = _storage_extents(entry.storage, entry.size)
                if len(extents) == 1:
                    self._add(*extents[0])
                else:
                    # Repeated chunk digests count once per file, but all bytes
                    # remain visible to the manifest's positive object edges.
                    per_file: dict[str, int] = {}
                    for digest, count in extents:
                        per_file[digest] = per_file.get(digest, 0) + count
                    for digest, count in per_file.items():
                        self._add(digest, count)
            yield entry
        self.complete = True

    def require_complete(self, total):
        if not self.complete or self.rows != total:
            raise SnapshotError("incomplete inventory reference count")


def _write_publication_inventory(temporary, entries, *, collect, **options):
    # Never carry a partial count from the RAM attempt into a disk retry.
    # This wraps the immutable codec after retained/virtual base merging.
    refs = _InventoryReferenceCounts() if collect else None
    rows = refs.observe(entries) if refs is not None else entries
    digest = _write_inventory(temporary, rows, **options)
    if refs is not None:
        refs.require_complete(len(entries))
    return digest, refs


def _object_relpath(kind: str, digest: str, suffix: str) -> PurePosixPath:
    return PurePosixPath("objects") / kind / digest[:2] / f"{digest}{suffix}"


def _ensure_shared_packed_directory(sync_root: Path, directory: Path) -> None:
    """Create one public packed directory with cooperative writer permissions.

    Most nodes run the publisher and Syncthing as the same Unix user. Vast
    containers deliberately run Syncthing as ``user`` while root-owned cron
    publishes releases. When the packed root explicitly opts into group-write,
    retain that policy and setgid inheritance below ``heads``, ``manifests``,
    and ``objects``. A normal 0755 single-user root is left unchanged.
    """

    sync_root = sync_root.resolve()
    directory = directory.resolve(strict=False)
    try:
        relative = directory.relative_to(sync_root)
    except ValueError as exc:
        raise SnapshotError(
            f"packed directory escapes sync root: {directory}"
        ) from exc
    if not relative.parts or relative.parts[0] not in {
        "heads",
        "manifests",
        "objects",
    }:
        directory.mkdir(parents=True, exist_ok=True)
        return
    directory.mkdir(parents=True, exist_ok=True)
    root_mode = stat.S_IMODE(sync_root.stat().st_mode)
    if not root_mode & stat.S_IWGRP:
        return
    inherited = stat.S_IWGRP | stat.S_IXGRP
    if root_mode & stat.S_ISGID:
        inherited |= stat.S_ISGID
    current = sync_root
    for component in relative.parts:
        current /= component
        info = current.stat(follow_symlinks=False)
        if not stat.S_ISDIR(info.st_mode):
            raise SnapshotError(f"packed path component is not a directory: {current}")
        mode = stat.S_IMODE(info.st_mode)
        if mode | inherited != mode:
            current.chmod(mode | inherited)


def repair_shared_packed_directory_modes(sync_root: Path) -> int:
    """Repair public directory modes for a group-writable packed root."""

    sync_root = sync_root.resolve()
    if not sync_root.exists():
        return 0
    root_mode = stat.S_IMODE(sync_root.stat().st_mode)
    if not root_mode & stat.S_IWGRP:
        return 0
    changed = 0
    inherited = stat.S_IWGRP | stat.S_IXGRP
    if root_mode & stat.S_ISGID:
        inherited |= stat.S_ISGID
    for top in ("heads", "manifests", "objects"):
        public_root = sync_root / top
        if not public_root.exists():
            continue
        for directory, dirnames, _filenames in os.walk(public_root, followlinks=False):
            dirnames.sort()
            path = Path(directory)
            info = path.stat(follow_symlinks=False)
            if not stat.S_ISDIR(info.st_mode):
                continue
            mode = stat.S_IMODE(info.st_mode)
            if mode | inherited != mode:
                path.chmod(mode | inherited)
                changed += 1
    return changed


def initialize_packed_layout(
    sync_root: Path,
    *,
    node_id: str | None = None,
    replace_ignore: bool = False,
    replace_node_id: bool = False,
) -> str:
    sync_root = sync_root.resolve()
    if (sync_root / ".stockagent-d-mount-required").exists():
        raise SnapshotError(
            f"D-backed cold volume is not mounted at {sync_root}; "
            "refusing to recreate the packed store on the fallback filesystem"
        )
    if git_root := _contains_git_metadata(sync_root):
        raise SnapshotError(
            f"sync root {sync_root} is inside Git worktree {git_root}; "
            "use a separate data-only directory"
        )
    resolved_node_id = validate_slug(node_id or default_node_id(), "node_id")
    for relative in (
        "heads",
        "manifests",
        "objects/blobs",
        "objects/packs",
        "objects/inventories",
    ):
        _ensure_shared_packed_directory(sync_root, sync_root / relative)
    for relative in (".local-state/locks", ".local-state/staging"):
        (sync_root / relative).mkdir(parents=True, exist_ok=True)
    repair_shared_packed_directory_modes(sync_root)
    ignore_path = sync_root / ".stignore"
    edge_ignore_path = sync_root / ".stignore-edge"
    if not edge_ignore_path.exists():
        atomic_write_bytes(edge_ignore_path, _EMPTY_EDGE_STIGNORE.encode("utf-8"))
    if replace_ignore or not ignore_path.exists():
        atomic_write_bytes(ignore_path, _STIGNORE.encode("utf-8"))
    node_path = sync_root / ".local-state" / "node-id"
    if node_path.exists():
        existing = validate_slug(
            node_path.read_text(encoding="utf-8").strip(), "stored node_id"
        )
        if node_id is None:
            return existing
        if existing != resolved_node_id and not replace_node_id:
            raise SnapshotError(
                f"node_id is already {existing}; refusing to change it to "
                f"{resolved_node_id} without --replace-node-id"
            )
    atomic_write_bytes(node_path, f"{resolved_node_id}\n".encode(), mode=0o600)
    return resolved_node_id


def _resolve_node_id(sync_root: Path, explicit: str | None = None) -> str:
    requested = validate_slug(explicit, "node_id") if explicit else None
    if from_env := os.environ.get("STOCKAGENT_SYNC_NODE_ID"):
        env_node = validate_slug(from_env, "STOCKAGENT_SYNC_NODE_ID")
        if requested is not None and requested != env_node:
            raise SnapshotError(
                f"--node-id {requested} disagrees with STOCKAGENT_SYNC_NODE_ID "
                f"{env_node}"
            )
        requested = env_node
    node_path = sync_root / ".local-state" / "node-id"
    try:
        stored = validate_slug(
            node_path.read_text(encoding="utf-8").strip(), "stored node_id"
        )
    except OSError as exc:
        raise SnapshotError(
            f"packed sync root is not initialized: {sync_root}"
        ) from exc
    if requested is not None and requested != stored:
        raise SnapshotError(
            f"requested node_id {requested} disagrees with initialized node_id {stored}"
        )
    return stored


def _validate_manifest(manifest: Mapping[str, Any], *,
                       object_validation_cache: set[tuple[str, str, str, int]] | None = None) -> HLC:
    schema = int(manifest.get("schema_version", -1))
    from stockagent.data_sync import packed_sqlite_delta as delta
    if schema not in {PACKED_SNAPSHOT_SCHEMA_VERSION, CHUNKED_SNAPSHOT_SCHEMA_VERSION,
                       ALIAS_SNAPSHOT_SCHEMA_VERSION, delta.SCHEMA}:
        raise SnapshotError("unsupported packed snapshot manifest schema")
    dataset = validate_slug(str(manifest.get("dataset", "")), "manifest dataset")
    snapshot_id = validate_slug(
        str(manifest.get("snapshot_id", "")), "manifest snapshot_id"
    )
    publisher = manifest.get("publisher")
    archive = manifest.get("archive")
    source = manifest.get("source")
    if not all(isinstance(value, Mapping) for value in (publisher, archive, source)):
        raise SnapshotError(f"manifest {snapshot_id} is incomplete")
    expected_format = (delta.FORMAT if schema == delta.SCHEMA else
                       ALIAS_ARCHIVE_FORMAT if schema == ALIAS_SNAPSHOT_SCHEMA_VERSION else
                       CHUNKED_ARCHIVE_FORMAT if schema == CHUNKED_SNAPSHOT_SCHEMA_VERSION
                       else PACKED_ARCHIVE_FORMAT)
    if archive.get("format") != expected_format:
        raise SnapshotError(f"manifest {snapshot_id} has unsupported archive format")
    if schema == delta.SCHEMA and not delta.eligible(dataset,manifest.get('metadata')):
        raise SnapshotError('SQLite frame release is outside its private dataset')
    if schema == CHUNKED_SNAPSHOT_SCHEMA_VERSION:
        count = archive.get("file_chunk_bytes")
        if type(count) is not int or not 1 <= count <= MAX_FILE_CHUNK_BYTES:
            raise SnapshotError(f"manifest {snapshot_id} has invalid chunk policy")
    publisher_node = validate_slug(
        str(publisher.get("node_id", "")), "publisher node_id"
    )
    stamp = HLC.from_mapping(manifest.get("hlc", {}))
    if stamp.node_id != publisher_node:
        raise SnapshotError(f"manifest {snapshot_id} has inconsistent publisher HLC")
    inventory = archive.get("inventory")
    objects = archive.get("objects")
    if not isinstance(inventory, Mapping) or not isinstance(objects, list):
        raise SnapshotError(f"manifest {snapshot_id} has invalid inventory/objects")
    _safe_relative_path(str(inventory.get("relpath", "")), "inventory relpath")
    _validate_hash(inventory.get("sha256"), "inventory SHA-256")
    seen_hashes: set[str] = set()
    for item in objects:
        if not isinstance(item, Mapping):
            raise SnapshotError(f"manifest {snapshot_id} contains an invalid object")
        cache_key = None
        if (object_validation_cache is not None
                and type(item.get("sha256")) is str and type(item.get("relpath")) is str
                and type(item.get("kind")) is str and type(item.get("bytes")) is int):
            cache_key = (item["sha256"], item["relpath"], item["kind"], item["bytes"])
        if cache_key is not None and cache_key in object_validation_cache:
            digest = item["sha256"]
        else:
            digest = _validate_hash(item.get("sha256"), "object SHA-256")
            _safe_relative_path(str(item.get("relpath", "")), "object relpath")
            if item.get("kind") not in {"blob", "pack"}:
                raise SnapshotError(f"manifest {snapshot_id} has invalid object kind")
            if type(item.get("bytes")) is not int or item["bytes"] < 0:
                raise SnapshotError(f"manifest {snapshot_id} has invalid object size")
            if cache_key is not None:
                object_validation_cache.add(cache_key)
        if digest in seen_hashes:
            raise SnapshotError(f"manifest {snapshot_id} repeats object {digest}")
        seen_hashes.add(digest)
    fingerprint = str(source.get("portable_fingerprint_sha256", ""))
    _validate_hash(fingerprint, "source fingerprint")
    if not dataset:
        raise SnapshotError("manifest dataset is empty")
    return stamp


def _collect_object_signatures(paths, *, progress=None, stage='capture-cold-object-generations'):
    """Read every before/after generation with bounded, ordered metadata I/O."""
    paths = tuple(paths)
    signatures = {}

    def capture(path):
        return path, path.lstat()

    def report():
        if progress is not None:
            progress({'stage': stage, 'completed_items': len(signatures),
                      'total_items': len(paths), 'completed_bytes': 0,
                      'total_bytes': 0, 'metadata_only': True})

    report()
    if len(paths) < MIN_PARALLEL_OBJECT_REFERENCES:
        signatures.update(map(capture, paths))
        report()
        return signatures

    pending = iter(paths)
    with ThreadPoolExecutor(
        max_workers=OBJECT_PRESENCE_WORKERS, thread_name_prefix='packed-signature'
    ) as pool:
        while batch := tuple(itertools.islice(pending, OBJECT_PRESENCE_BATCH_REFERENCES)):
            signatures.update(pool.map(capture, batch))
            report()
    return signatures


def _validate_object_presence(sync_root: Path, manifest: Mapping[str, Any]) -> None:
    archive = manifest["archive"]
    references = itertools.chain((archive["inventory"],), archive["objects"])

    def validate(item: Mapping[str, Any]) -> None:
        path = _read_object_path(sync_root, str(item["relpath"]), "object relpath")
        try:
            size = path.stat().st_size
        except OSError as exc:
            raise SnapshotError(
                f"snapshot object is not locally complete: {path}"
            ) from exc
        if size != int(item["bytes"]):
            raise SnapshotError(
                f"snapshot object size mismatch for {path}: "
                f"expected {item['bytes']}, got {size}"
            )

    if len(archive["objects"]) + 1 < MIN_PARALLEL_OBJECT_REFERENCES:
        for item in references:
            validate(item)
        return

    # DrvFs metadata calls spend most of their time waiting for the host. Keep
    # a bounded window of read-only checks and consume errors in manifest order.
    # This preflight never replaces the subsequent full payload SHA/recovery.
    with ThreadPoolExecutor(
        max_workers=OBJECT_PRESENCE_WORKERS, thread_name_prefix="packed-presence"
    ) as pool:
        while batch := tuple(itertools.islice(references, OBJECT_PRESENCE_BATCH_REFERENCES)):
            for _ in pool.map(validate, batch):
                pass


def _head_candidates(
    sync_root: Path,
    dataset: str,
    *,
    now_ns: int,
    max_clock_skew_seconds: int,
    require_objects: bool = True,
) -> tuple[list[ResolvedSnapshot], list[str], list[tuple[HLC | None, str]]]:
    candidates: list[ResolvedSnapshot] = []
    diagnostics: list[str] = []
    incomplete: list[tuple[HLC | None, str]] = []
    future_limit_ns = int(max_clock_skew_seconds) * 1_000_000_000
    for head_path in sorted((sync_root / "heads" / dataset).glob("*.json")):
        head_stamp: HLC | None = None
        canonical = False
        try:
            head = _load_json(head_path)
            if int(head.get("schema_version", -1)) != PACKED_HEAD_SCHEMA_VERSION:
                raise SnapshotError("unsupported packed head schema")
            if validate_slug(str(head.get("dataset", "")), "head dataset") != dataset:
                raise SnapshotError("head dataset differs from requested dataset")
            node_id = validate_slug(str(head.get("node_id", "")), "head node_id")
            canonical = head_path.name == f"{node_id}.json"
            if not canonical:
                raise SnapshotError("head filename does not match its node_id")
            head_stamp = HLC.from_mapping(head.get("hlc", {}))
            if head_stamp.physical_ns - now_ns > future_limit_ns:
                raise SnapshotError(
                    f"head from {node_id} is in the future; repair clock synchronization"
                )
            manifest_path = _path_under(
                sync_root, str(head.get("manifest_relpath", "")), "manifest relpath"
            )
            manifest_sha = _validate_hash(
                head.get("manifest_sha256"), "manifest SHA-256"
            )
            if sha256_file(manifest_path) != manifest_sha:
                raise SnapshotError("manifest checksum mismatch")
            manifest = _load_json(manifest_path)
            manifest_stamp = _validate_manifest(manifest)
            if manifest_stamp != head_stamp:
                raise SnapshotError("head and manifest HLC differ")
            if manifest.get("snapshot_id") != head.get("snapshot_id"):
                raise SnapshotError("head and manifest snapshot IDs differ")
            if require_objects:
                _validate_object_presence(sync_root, manifest)
            candidates.append(
                ResolvedSnapshot(
                    manifest=manifest,
                    manifest_path=manifest_path,
                    manifest_sha256=manifest_sha,
                    head_path=head_path,
                )
            )
        except (OSError, SnapshotError, TypeError, ValueError) as exc:
            message = f"{head_path.name}: {exc}"
            diagnostics.append(message)
            if canonical or (
                head_stamp is None and ".sync-conflict-" not in head_path.name
            ):
                incomplete.append((head_stamp, message))
    return candidates, diagnostics, incomplete


def resolve_latest_packed(
    sync_root: Path,
    dataset: str,
    *,
    max_clock_skew_seconds: int = DEFAULT_MAX_CLOCK_SKEW_SECONDS,
    now_ns: int | None = None,
    require_objects: bool = True,
) -> ResolvedSnapshot:
    sync_root = sync_root.resolve()
    dataset = validate_slug(dataset, "dataset")
    current_ns = time.time_ns() if now_ns is None else int(now_ns)
    candidates, diagnostics, incomplete = _head_candidates(
        sync_root,
        dataset,
        now_ns=current_ns,
        max_clock_skew_seconds=max_clock_skew_seconds,
        require_objects=require_objects,
    )
    if not candidates:
        detail = "; ".join(diagnostics) if diagnostics else "no per-node heads found"
        raise SnapshotError(f"no valid packed snapshot for {dataset}: {detail}")
    winner = max(
        candidates,
        key=lambda item: (
            HLC.from_mapping(item.manifest["hlc"]),
            str(item.manifest["snapshot_id"]),
        ),
    )
    winner_stamp = HLC.from_mapping(winner.manifest["hlc"])
    blocking = [
        message
        for stamp, message in incomplete
        if stamp is None or stamp >= winner_stamp
    ]
    if blocking:
        raise SnapshotError(
            "newest canonical packed head is not locally complete; refusing to fall "
            f"back to {winner.manifest['snapshot_id']}: {'; '.join(blocking)}"
        )
    return dataclasses.replace(winner, diagnostics=tuple(diagnostics))


def resolve_packed_snapshot_id(
    sync_root: Path,
    dataset: str,
    snapshot_id: str,
    *,
    require_objects: bool = True,
) -> ResolvedSnapshot:
    sync_root = sync_root.resolve()
    dataset = validate_slug(dataset, "dataset")
    snapshot_id = validate_slug(snapshot_id, "snapshot_id")
    manifest_path = sync_root / "manifests" / dataset / f"{snapshot_id}.json"
    manifest_sha = sha256_file(manifest_path)
    manifest = _load_json(manifest_path)
    _validate_manifest(manifest)
    if manifest.get("dataset") != dataset or manifest.get("snapshot_id") != snapshot_id:
        raise SnapshotError(f"manifest identity mismatch: {manifest_path}")
    if require_objects:
        _validate_object_presence(sync_root, manifest)
    return ResolvedSnapshot(
        manifest=manifest,
        manifest_path=manifest_path,
        manifest_sha256=manifest_sha,
        head_path=None,
    )


def _observed_stamps(
    sync_root: Path,
    dataset: str,
    *,
    now_ns: int,
    max_clock_skew_seconds: int,
    require_objects: bool = True,
) -> list[HLC]:
    candidates, diagnostics, incomplete = _head_candidates(
        sync_root,
        dataset,
        now_ns=now_ns,
        max_clock_skew_seconds=max_clock_skew_seconds,
        require_objects=require_objects,
    )
    blocking = [message for _, message in incomplete]
    blocking.extend(item for item in diagnostics if "in the future" in item)
    if blocking:
        raise SnapshotError("; ".join(dict.fromkeys(blocking)))
    return [HLC.from_mapping(item.manifest["hlc"]) for item in candidates]


def _packed_version_identity(sync_root,dataset,node,inventory_sha,*,max_clock_skew_seconds,require_objects):
    now = time.time_ns()
    stamp = next_hlc(_observed_stamps(sync_root,dataset,now_ns=now,max_clock_skew_seconds=max_clock_skew_seconds,
                                     require_objects=require_objects),node_id=node,now_ns=now)
    seconds, nanos = divmod(stamp.physical_ns, 1_000_000_000)
    clock = time.strftime("%Y%m%dT%H%M%S", time.gmtime(seconds)) + f"{nanos:09d}Z"
    name = validate_slug(f"{dataset[:40]}-{clock}-l{stamp.logical}-{node[:40]}-{inventory_sha[:16]}", "snapshot_id")
    return now, stamp, name


def _archive_d_primary_head(sync_root: Path, head_path: Path) -> str | None:
    """Preserve the replaced head bytes when D is the only cold history."""

    if not (sync_root / ".stockagent-d-primary").exists() or not head_path.exists():
        return None
    if head_path.is_symlink():
        raise SnapshotError("D primary head is redirected")
    from stockagent.data_sync.cold_primary import _check_d_primary_mount

    _check_d_primary_mount(sync_root)
    previous = head_path.read_bytes()
    digest = hashlib.sha256(previous).hexdigest()
    relative = Path("head-history") / head_path.relative_to(sync_root).with_suffix("") / f"{digest}.json"
    archived = sync_root / relative
    _ensure_shared_packed_directory(sync_root, archived.parent)
    if archived.is_symlink():
        raise SnapshotError("D primary head history is redirected")
    if archived.exists():
        if archived.read_bytes() != previous:
            raise SnapshotError("D primary head history checksum collision")
    else:
        atomic_write_bytes(archived, previous)
    return relative.as_posix()


MIN_NATIVE_CHUNK_REUSE_BYTES = 64 * 1024**2
NATIVE_CHUNK_REUSE_BATCH_BYTES = 512 * 1024**2


class _PipelinedChunkReuse:
    """One D reader overlaps source work; only the publisher admits proofs.

    Bound both the pending and in-flight batches by the adapter's byte and
    member limits. No source buffers or additional HDD readers are retained.
    """

    def __init__(self, created_objects, *, native_only=False):
        from stockagent.data_sync.windows_cold_io import MAX_HASH_BATCH_BYTES, MAX_HASH_BATCH_MEMBERS

        self.created_objects = created_objects
        self.native_only = native_only
        self.max_members = MAX_HASH_BATCH_MEMBERS if native_only else 16
        self.max_bytes = NATIVE_CHUNK_REUSE_BATCH_BYTES if native_only else MAX_HASH_BATCH_BYTES
        self.pending = {}
        self.pending_bytes = 0
        self.inflight = None
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix='packed-chunk-proof')

    def __enter__(self):
        return self

    def __exit__(self, kind, value, traceback):
        try:
            if kind is None:
                self.finish()
        finally:
            # The fixed native adapter bounds its own process lifetime. Drain
            # even on a source failure; no detached verifier can outlive owner.
            self.executor.shutdown(wait=True, cancel_futures=True)

    def contains(self, digest):
        return digest in self.pending or (self.inflight is not None and digest in self.inflight[0])

    def _read(self, batch):
        from stockagent.data_sync.windows_cold_io import (
            NativeHashDeadlineExceeded, NativeReadStartupUnavailable, hash_file, hash_many,
        )
        items = list(batch.values())
        if self.native_only:
            # The mounted D byte reader can sleep indefinitely in 9p even if
            # the exact NTFS object is healthy. Keep retries in native I/O.
            def hash_window(window, *, split=True):
                length = sum(item[1].st_size for item in window)
                timeout = 120 + (length + 8 * 1024**2 - 1) // (8 * 1024**2)
                try:
                    return hash_many([item[0] for item in window], read_timeout_seconds=timeout)
                except NativeReadStartupUnavailable:
                    # The metadata batch returned no file proof. The independent
                    # native byte stream has its own launch protocol and an idle
                    # deadline. Keep the completed source census in this activity.
                    return {path: hash_file(path, read_idle_timeout=120) for path, _, _ in window}
                except NativeHashDeadlineExceeded:
                    if split and len(window) > 1:
                        mid = len(window) // 2
                        return hash_window(window[:mid], split=False) | hash_window(window[mid:], split=False)
                    # The batch protocol returns a proof only after a complete
                    # object. A slow HDD can exceed wall time while advancing.
                    # Read each exact object once through the native pipe; only
                    # inactivity expires. The publisher still checks SHA and inode.
                    return {path:hash_file(path, read_idle_timeout=120) for path, _, _ in window}

            return hash_window(items)
        paths = [item[0] for item in items]
        size = sum(item[1].st_size for item in items)
        if size >= MIN_NATIVE_CHUNK_REUSE_BYTES:
            return hash_many(paths)
        return {path: sha256_file(path) for path in paths}

    def _collect(self):
        if self.inflight is None:
            return
        batch, future = self.inflight
        proofs = future.result()
        if set(proofs) != {item[0] for item in batch.values()}:
            raise SnapshotError('native chunk reuse omitted or added an exact member')
        for digest, (path, before, descriptor) in batch.items():
            if proofs[path] != digest or _source_stat(path.lstat()) != _source_stat(before):
                raise SnapshotError(f'content-addressed chunk is corrupt: {path}')
        # A worker returns hashes, never updates shared object/SQLite state or
        # progress. Admit the whole batch only after fresh parent-side fences.
        self.created_objects.update((digest, item[2]) for digest, item in batch.items())
        self.inflight = None

    def _submit(self):
        self._collect()
        if self.pending:
            batch, self.pending = self.pending, {}
            self.pending_bytes = 0
            self.inflight = (batch, self.executor.submit(self._read, batch))

    def add(self, digest, path, before, descriptor):
        if self.pending_bytes + before.st_size > self.max_bytes:
            self._submit()
        self.pending[digest] = (path, before, descriptor)
        self.pending_bytes += before.st_size
        if len(self.pending) == self.max_members:
            self._submit()

    def finish(self):
        self._submit()
        self._collect()


def _append_base(prior, objects, entry, *, maximum):
    if not prior or not maximum or not 1024**2 <= prior['size'] < entry.size:
        return None
    storage = prior.get('storage') or {}
    if storage.get('kind') == 'blob' and prior['size'] > MAX_FILE_CHUNK_BYTES:
        return None
    if storage.get('kind') not in {'blob', 'chunks'}:
        return None
    extents = _storage_extents(storage, prior['size'])
    if any(objects.get(digest, {}).get('kind') != 'blob' or objects[digest]['bytes'] != size
           for digest, size in extents):
        return None
    return extents, prior['sha256']


def _matching_prior_chunk(source, entry, extents):
    """Look for an exact reusable extent before promoting a whole-file write to a delta."""
    # All final extents are hashed again by the writer. These bounds only
    # choose an encoding, including for a legacy variable-size extent list.
    positions = sorted({0, len(extents)//2, len(extents)-1})
    offset = 0
    with _open_source_entry(source, entry) as stream:
        for i,(digest, size) in enumerate(extents):
            if i in positions and size >= 1024**2 and offset+size <= entry.size:
                stream.seek(offset)
                if hashlib.sha256(stream.read(size)).hexdigest() == digest:
                    return True
            offset += size
    return False


def _aligned_source_blocks(stream, extents, chunk_bytes, chunking):
    for _,size in extents:
        block = stream.read(size)
        if not block:
            return
        yield block
        if len(block) < size:
            return
    yield from _source_blocks(stream, chunk_bytes, chunking)


def _verified_append_prefix(stream, base, maximum, complete_hash):
    """Read the real source prefix before reusing any old extent; leave an open tail."""
    extents, old_file_sha = base
    frozen = len(extents)
    if frozen > 1 and extents[-1][1] < maximum:
        frozen -= 1  # A small daily suffix grows into one sequential object.
    prefix_bytes = 0
    for i, (expected, size) in enumerate(extents):
        whole = complete_hash if i < frozen else complete_hash.copy()
        chunk = hashlib.sha256()
        remaining = size
        while remaining:
            block = stream.read(min(remaining, 8*1024**2))
            if not block:
                return None
            chunk.update(block)
            whole.update(block)
            remaining -= len(block)
        if chunk.hexdigest() != expected:
            return None
        if i < frozen:
            prefix_bytes += size
    if whole.hexdigest() != old_file_sha:
        return None
    if frozen < len(extents):
        stream.seek(prefix_bytes)
    return [{'object_sha256': digest, 'bytes': size} for digest,size in extents[:frozen]], prefix_bytes


def _store_chunked_source(
    sync_root: Path,
    source: Path,
    entry: _SourceEntry,
    *,
    chunk_bytes: int,
    created_objects: dict[str, dict[str, Any]],
    newly_installed_hashes: set[str],
    install_options: Mapping[str, Any],
    chunking: str = "fixed-v1",
    native_existing_chunks: bool = False,
    existing_chunk_verifier: _PipelinedChunkReuse | None = None,
    on_progress: Callable[[int], None] | None = None,
    staging_root: Path | None = None,
    append_base=None,
    aligned_extents=(),
    staging_dataset=None,
    staging_admission=None,
    install_sealed=None,
) -> int:
    """Store exact bounded extents in the existing blob CAS, not another pool."""
    path = _entry_read_path(source, entry)
    _ensure_source_stat(path, entry)
    staging = staging_root if staging_root is not None else sync_root / ".local-state" / "staging"
    chunks = []
    complete_hash = hashlib.sha256()
    total = 0
    pending_existing: dict[str, tuple[Path, os.stat_result, dict]] = {}

    def verify_existing() -> None:
        if not pending_existing:
            return
        from stockagent.data_sync.windows_cold_io import hash_many
        paths = [item[0] for item in pending_existing.values()]
        # Native startup has a fixed cost. Small tails keep their original
        # complete Linux hash instead of launching a process for a few bytes.
        proofs = (hash_many(paths)
                  if sum(item[1].st_size for item in pending_existing.values()) >= MIN_NATIVE_CHUNK_REUSE_BYTES
                  else {destination: sha256_file(destination) for destination in paths})
        if set(proofs) != {item[0] for item in pending_existing.values()}:
            raise SnapshotError("native chunk reuse omitted or added an exact member")
        for digest, (destination, before, descriptor) in pending_existing.items():
            if (proofs[destination] != digest
                    or _source_stat(destination.lstat()) != _source_stat(before)):
                raise SnapshotError(f"content-addressed chunk is corrupt: {destination}")
        # No unverified member enters the admitted object set, even when a
        # preceding batch succeeded and a later member fails. The original
        # publisher still owns commit and independent complete cold recovery.
        created_objects.update((digest, item[2]) for digest, item in pending_existing.items())
        pending_existing.clear()

    prefix_bytes = 0
    with _open_source_entry(source, entry) as stream:
        if append_base is not None:
            prefix = _verified_append_prefix(stream, append_base, chunk_bytes, complete_hash)
            if prefix is None:
                return 0
            chunks, prefix_bytes = prefix
            total = prefix_bytes
        for block in _aligned_source_blocks(stream, aligned_extents, chunk_bytes, chunking):
            total += len(block)
            if total > entry.size:
                raise SnapshotError(f"source file grew while chunking: {path}")
            complete_hash.update(block)
            digest = hashlib.sha256(block).hexdigest()
            chunks.append({"object_sha256": digest, "bytes": len(block)})
            if on_progress is not None:
                on_progress(total)
            if (digest in created_objects or digest in pending_existing
                    or (existing_chunk_verifier is not None and existing_chunk_verifier.contains(digest))):
                continue
            relpath = _object_relpath("blobs", digest, ".blob")
            destination = sync_root.joinpath(*relpath.parts)
            descriptor = {
                "bytes": len(block), "file_count": 1, "kind": "blob",
                "logical_bytes": len(block), "relpath": relpath.as_posix(), "sha256": digest,
            }
            _ensure_shared_packed_directory(sync_root, destination.parent)
            if destination.is_symlink():
                raise SnapshotError(f"content-addressed object is redirected: {destination}")
            if destination.exists():
                before = destination.lstat()
                if not stat.S_ISREG(before.st_mode) or before.st_size != len(block):
                    raise SnapshotError(f"content-addressed chunk is corrupt: {destination}")
                if native_existing_chunks:
                    if existing_chunk_verifier is not None:
                        existing_chunk_verifier.add(digest, destination, before, descriptor)
                        continue
                    pending_existing[digest] = (destination, before, descriptor)
                    if len(pending_existing) == 16:
                        verify_existing()
                    continue
                if (sha256_file(destination) != digest
                        or _source_stat(destination.lstat()) != _source_stat(before)):
                    raise SnapshotError(f"content-addressed chunk is corrupt: {destination}")
            else:
                seal = staging/f'{staging_dataset}-{digest}.sealed-chunk' if staging_dataset else None
                if seal is not None and os.path.lexists(seal):
                    _check_encoded_seal(seal, digest, len(block))
                    temporary = seal
                else:
                    temporary = staging / f"chunk-{uuid.uuid4().hex}.partial"
                    space = staging_admission(staging, len(block)) if staging_admission is not None else contextlib.nullcontext()
                    with space, temporary.open("xb") as output:
                        output.write(block)
                        output.flush()
                        if seal is None:
                            os.fsync(output.fileno())
                    if seal is not None:
                        temporary = _seal_encoded_landing(temporary, seal, digest, len(block))
                if seal is not None and install_sealed is not None:
                    present = install_sealed(temporary, descriptor)
                else:
                    present = _install_immutable_object(
                        sync_root, temporary, destination, expected_sha256=digest, **install_options
                    )
                if not present:
                    newly_installed_hashes.add(digest)
            created_objects[digest] = descriptor
    verify_existing()
    _ensure_source_stat(path, entry)
    actual_hash = complete_hash.hexdigest()
    if total != entry.size or (entry.sha256 is not None and actual_hash != entry.sha256):
        raise SnapshotError(f"source file changed while chunking: {path}")
    entry.sha256 = actual_hash
    entry.storage = {"kind": "chunks", "chunks": chunks}
    return prefix_bytes


def _source_blocks(stream, maximum: int, chunking: str):
    if chunking == "fixed-v1":
        while block := stream.read(maximum):
            yield block
        return
    if chunking != "fastcdc-v1" or maximum < 1024:
        raise SnapshotError("invalid bounded content-defined chunking policy")
    try:
        from fastcdc import fastcdc
        from importlib.metadata import version
    except ImportError as error:
        raise SnapshotError("fastcdc-v1 writer requires the declared native fastcdc dependency") from error
    if version("fastcdc") != "1.7.0" or fastcdc.__module__ != "fastcdc.fastcdc_cy":
        raise SnapshotError("fastcdc-v1 requires the pinned native implementation, not a Python fallback")
    # Do not mmap a mutable/huge source. Keep at most two maximum chunks plus
    # the yielded block; retaining the final cut until EOF avoids artificial
    # stream-buffer boundaries and preserves CDC's insertion resilience.
    pending = b""
    while True:
        incoming = stream.read(2 * maximum - len(pending))
        pending += incoming
        if not pending:
            return
        cuts = list(fastcdc(pending, min_size=maximum // 16,
                            avg_size=maximum // 4, max_size=maximum, fat=False))
        emitted = cuts if not incoming else cuts[:-1]
        consumed = 0
        for chunk in emitted:
            if chunk.offset != consumed or not 0 < chunk.length <= maximum:
                raise SnapshotError("native CDC emitted a discontinuous or unbounded extent")
            consumed += chunk.length
            yield pending[chunk.offset:consumed]
        pending = pending[consumed:]
        if not incoming:
            if pending:
                raise SnapshotError("native CDC did not consume the final source bytes")
            return


def _observe_previous_inventory_rows(rows, *, stage, previous_source, source_summary, progress, count=None):
    """Report this read/validation pass without making it an acceptance proof."""
    values = [previous_source.get(key) for key in ("files", "directories", "symlinks")]
    total = count if count is not None else (
        sum(values) if all(type(value) is int and value >= 0 for value in values) else None)
    completed = 0
    last_progress = time.monotonic()

    def report():
        progress({"stage": stage, "files_completed": 0, "files_total": source_summary["files"],
                  "logical_bytes_processed": 0, "logical_bytes_total": source_summary["logical_bytes"],
                  "source_files_censused": source_summary["files"],
                  "phase_completed_items": completed, "phase_total_items": total,
                  "phase_unit": "previous_inventory_entries", "acceptance": False})

    report()
    for row in rows:
        yield row
        completed += 1
        if completed % 1024 == 0 and time.monotonic() - last_progress >= 5:
            last_progress = time.monotonic()
            report()
    report()


def _metadata_ram_ready(required: int) -> bool:
    from stockagent.data_sync.packed_sqlite_delta import resident_memory_headroom

    # These indexes are SQLite :memory: databases. The independently mounted
    # /dev/shm limit applies only to actual tmpfs files, such as codec output.
    try:
        return resident_memory_headroom() >= 2 * required
    except (OSError, ValueError):
        return False


def finmind_metadata_ram_ready() -> bool:
    return _metadata_ram_ready(FINMIND_METADATA_RAM_BYTES)


def _finmind_retained_stage():
    from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage

    return tmpfs_stage(FINMIND_RETAINED_INVENTORY_RAM_BYTES)


def _finmind_index_budgets():
    if finmind_metadata_ram_ready():
        return FINMIND_CENSUS_RAM_BYTES, FINMIND_PREVIOUS_INVENTORY_RAM_BYTES
    if _metadata_ram_ready(FINMIND_CENSUS_RAM_BYTES):
        # A census checkpoint and a previous inventory are independent
        # SQLite databases. The latter can spill to E under its own floor.
        return FINMIND_CENSUS_RAM_BYTES, 0
    return 0, 0


def bybit_metadata_ram_ready() -> bool:
    return _metadata_ram_ready(BYBIT_CENSUS_RAM_BYTES + BYBIT_PREVIOUS_INVENTORY_RAM_BYTES)


def local_migration_metadata_plan(dataset: str) -> tuple[int, int]:
    if dataset == 'local-openbb':
        # The 8.47M member census grows as routes are assigned. Its previous
        # inventory alone measured 5.17 GB, beyond the small-source budget.
        return 12 * 1024**3, 8 * 1024**3
    census = BYBIT_PUBLIC_CENSUS_RAM_BYTES if dataset == 'bybit' else LOCAL_MIGRATION_INDEX_RAM_BYTES
    return census, LOCAL_MIGRATION_INDEX_RAM_BYTES


def local_migration_metadata_ram_ready(dataset: str) -> bool:
    return dataset in LOCAL_MIGRATION_RAM_DATASETS and _metadata_ram_ready(sum(local_migration_metadata_plan(dataset)))


def publish_packed_snapshot(
    sync_root: Path,
    dataset: str,
    source: Path,
    *,
    node_id: str | None = None,
    loose_file_threshold_bytes: int = DEFAULT_LOOSE_FILE_THRESHOLD_BYTES,
    pack_buckets: int = DEFAULT_PACK_BUCKETS,
    pack_layout: str | None = None,
    prefer_source_packs: bool = False,
    pack_target_bytes: int | None = None,
    large_file_layout: str | None = None,
    compression_level: int = DEFAULT_COMPRESSION_LEVEL,
    max_clock_skew_seconds: int = DEFAULT_MAX_CLOCK_SKEW_SECONDS,
    metadata: Mapping[str, str] | None = None,
    excluded_subtrees: Iterable[str] = (),
    maximum_file_bytes: int | None = None,
    included_root_files: Iterable[str] | None = None,
    repo_root: Path | None = None,
    recover_missing_base_objects: bool = False,
    source_guard: Callable[[], None] | None = None,
    defer_scan: bool = False,
    batch_directory_fsync: bool = False,
    d_primary_native_blob_reads: bool = False,
    d_primary_native_blob_writes: bool = False,
    d_primary_native_chunk_reuse: bool = False,
    d_primary_native_chunk_reuse_pipeline: bool = False,
    pack_source_workers: int = 1,
    file_chunk_bytes: int | None = None,
    publication_lock_nonblocking: bool = False,
    file_chunking: str | None = None,
    bootstrap_file_storage: Mapping[str, Mapping[str, Any]] | MetadataRows[dict] | None = None,
    bootstrap_objects: Mapping[str, Mapping[str, Any]] | None = None,
    private_observation_cohort: bool = False,
    private_atomic_json_controls: bool = False,
    private_partitioned_heads: bool = False,
    public_cex_observation: bool = False,
    file_overrides: Mapping[str, Path] | None = None,
    verified_file_overrides: Mapping[str, dict] | None = None,
    progress: Callable[[dict[str, Any]], None] | None = None,
    private_staging_file_rules: Iterable[str] = (),
    sealed_pack_hints: Any | None = None,
    retained_source_files: RetainedSourceFiles | None = None,
    repack_exact_manifest_sha256: str | None = None,
    repack_sparse_members_only: bool = False,
    allow_content_alias_v3: bool = False,
    require_previous_files_present: bool = False,
    merge_previous_missing_files: bool = False,
    finmind_history_anchor_sha256: str | None = None,
    expected_incremental_base: tuple[str, str] | None = None,
    reviewed_metadata_in_ram: bool = False,
    paper_range_in_ram: bool = False,
    write_admission=None,
    staging_admission=None,
    staging_pack_budget=None,
    local_census_turn=None,
    journal_preparation=None,
    census_checkpoint=None,
    volatile_finmind_metadata: bool = False,
    volatile_bybit_metadata: bool = False,
    volatile_migration_metadata: bool = False,
    bybit_census_replaced_control: str | None = None,
    finmind_report_retry: _ReportRetry | None = None,
    recovered_sqlite_sha256: str | None = None,
) -> ResolvedSnapshot:
    requested_file_chunk_bytes = file_chunk_bytes
    automatic_source_grouping = prefer_source_packs and pack_layout is None
    sync_root = sync_root.resolve()
    source = source.resolve()
    dataset = validate_slug(dataset, "dataset")
    if recovered_sqlite_sha256 is not None:
        from stockagent.data_sync.frozen_sqlite_workspace import require_recovery_publication
        require_recovery_publication(sync_root, dataset, source, metadata, recovered_sqlite_sha256)
    if type(reviewed_metadata_in_ram) is not bool:
        raise SnapshotError('reviewed metadata scratch requires an explicit boolean')
    if type(paper_range_in_ram) is not bool:
        raise SnapshotError('volatile paper fragment staging requires an explicit boolean')
    direct_fixed_paper = {}
    if paper_range_in_ram:
        from stockagent.data_sync.paper_candidate_stream import require_bounded_publisher
        direct_fixed_paper = require_bounded_publisher(sync_root,dataset,source,metadata,write_admission,
                                                       overrides=file_overrides)
        if direct_fixed_paper and (large_file_layout != WHOLE_LARGE_FILE_LAYOUT or loose_file_threshold_bytes != 1
                or not private_observation_cohort or source_guard is None or d_primary_native_blob_reads
                or file_chunk_bytes is not None or file_chunking is not None or pack_layout is not None
                or prefer_source_packs or bootstrap_file_storage is not None or bootstrap_objects is not None
                or maximum_file_bytes is not None or included_root_files is not None or excluded_subtrees
                or private_atomic_json_controls or private_partitioned_heads or recover_missing_base_objects
                or reviewed_metadata_in_ram or sealed_pack_hints is not None or retained_source_files is not None):
            raise SnapshotError('fixed paper carrier requires a whole, unfiltered, direct D publication')
        _check_native_pack_read_authority(sync_root)
    if reviewed_metadata_in_ram:
        if (sync_root != Path('/srv/stockagent-packed/.local-state/private-history')
                or (metadata or {}).get('source_mode') != 'stockagent.staged_content_review.v1'
                or not dataset.startswith('retained-objects-')):
            raise SnapshotError('volatile metadata staging is restricted to reviewed private archives')
        _check_native_pack_read_authority(sync_root)
    if type(allow_content_alias_v3) is not bool:
        raise SnapshotError('v3 reader capability must be an explicit boolean')
    if type(require_previous_files_present) is not bool:
        raise SnapshotError('previous-file preservation must be an explicit boolean')
    if type(merge_previous_missing_files) is not bool:
        raise SnapshotError('incremental base merge must be an explicit boolean')
    if merge_previous_missing_files and not require_previous_files_present:
        raise SnapshotError('incremental base merge requires previous-file preservation')
    frozen_prefixes = ()
    if finmind_history_anchor_sha256 is not None:
        from stockagent.data_sync.finmind_history_reader import SCOPES

        _validate_hash(finmind_history_anchor_sha256, 'FinMind frozen history anchor')
        if (dataset != 'finmind-free' or source.name != 'data_finmind' or not private_partitioned_heads
                or repack_exact_manifest_sha256 is not None or retained_source_files is not None
                or included_root_files is not None or maximum_file_bytes is not None):
            raise SnapshotError('FinMind frozen history requires its private incremental publisher')
        frozen_prefixes = SCOPES
    if expected_incremental_base is not None:
        if (not isinstance(expected_incremental_base, tuple) or len(expected_incremental_base) != 2
                or not require_previous_files_present):
            raise SnapshotError('incremental publication requires an exact guarded base binding')
        validate_slug(expected_incremental_base[0], 'incremental base snapshot')
        _validate_hash(expected_incremental_base[1], 'incremental base manifest')
    if type(batch_directory_fsync) is not bool:
        raise SnapshotError("batch_directory_fsync must be an explicit boolean")
    if type(publication_lock_nonblocking) is not bool:
        raise SnapshotError("publication_lock_nonblocking must be an explicit boolean")
    if type(private_atomic_json_controls) is not bool or (private_atomic_json_controls and not private_observation_cohort):
        raise SnapshotError('atomic JSON observations require an explicit private cohort')
    if type(private_partitioned_heads) is not bool:
        raise SnapshotError('partitioned head observations must be an explicit boolean')
    partitioned_contract = None
    working_reference_verifier = None
    if type(public_cex_observation) is not bool:
        raise SnapshotError('public CEX observation must be an explicit boolean')
    if public_cex_observation:
        from stockagent.data_sync import partitioned_publication_heads as working_heads
        from stockagent.data_sync.workspace_source_handoff import public_cex_publication_source

        name = working_heads.CEX_PUBLIC_ROOTS.get(dataset)
        alias = repo_root / name if name is not None and repo_root is not None else None
        if (sync_root != _PUBLIC_CEX_AUTHORITY or alias is None
                or alias.resolve(strict=True) != source or source.name != name
                or private_observation_cohort or private_partitioned_heads or not file_overrides
                or included_root_files is not None or maximum_file_bytes is not None):
            raise SnapshotError('public observation requires the enrolled CEX catalog and frozen controls')
        _check_packed_read_authority(sync_root)
        if public_cex_publication_source(alias, dataset) != source:
            raise SnapshotError('public observation requires the original CEX workspace enrollment')
        if any(not working_heads.cex_control(name, legacy=True) for name in file_overrides):
            raise SnapshotError('frozen CEX control is outside the original producer scope')
        partitioned_contract = working_heads.CEX_PUBLIC_CONTRACT
        working_reference_verifier = working_heads.verify_working_reference
    if private_partitioned_heads:
        from stockagent.data_sync import partitioned_publication_heads as working_heads

        partitioned_contract = {
            ('finmind-free', 'data_finmind'): working_heads.CONTRACT,
            ('finlab-research', 'data_finlab'): working_heads.FINLAB_CONTRACT,
            ('local-taifex-public-history', 'data_taifex_public_history'): working_heads.TAIFEX_CONTRACT,
            ('local-bybit', 'data_bybit'): working_heads.BYBIT_CONTRACT,
            ('local-tw-public', 'data_tw_public'): working_heads.TW_DAILY_CONTRACT,
            ('local-tw-index-futures', 'data_tw_index_futures'): working_heads.TW_INDEX_FUTURES_CONTRACT,
        }.get((dataset, source.name))
        if (partitioned_contract is None or not private_observation_cohort or not private_atomic_json_controls
                or included_root_files is not None or maximum_file_bytes is not None):
            raise SnapshotError('partitioned head observations require a complete enrolled private cohort')
        if partitioned_contract not in (working_heads.CONTRACT, working_heads.FINLAB_CONTRACT):
            working_reference_verifier = working_heads.verify_working_reference
    if local_census_turn is not None and partitioned_contract is None:
        from stockagent.data_sync.archive_schedule import PRIVATE_CENSUS_ROOTS
        if (PRIVATE_CENSUS_ROOTS.get(dataset) != source.name or not private_observation_cohort
                or included_root_files is not None or maximum_file_bytes is not None):
            raise SnapshotError('a released census turn requires a named private source')
    if census_checkpoint is not None and local_census_turn is None:
        raise SnapshotError('a census checkpoint requires the original split census turn')
    volatile_scope = census_checkpoint.volatile_scope if census_checkpoint is not None else None
    if volatile_scope is not None and (dataset != 'finlab-research' or source.name != 'data_finlab'
            or not private_observation_cohort or not private_atomic_json_controls
            or repack_exact_manifest_sha256 is not None or retained_source_files is not None):
        raise SnapshotError('volatile source restart requires the enrolled FinLab observation cohort')
    if census_checkpoint is not None and census_checkpoint.memory_checkpoint is not None:
        finmind_cache = dataset == 'finmind-free' and source.name == 'data_finmind' and private_partitioned_heads
        openbb_cache = (dataset == 'local-openbb' and source.name == 'data_openBB'
                        and private_observation_cohort and volatile_migration_metadata
                        and census_checkpoint.durable_census)
        if (not (finmind_cache or openbb_cache) or repack_exact_manifest_sha256 is not None
                or retained_source_files is not None):
            raise SnapshotError('alternate census restart requires the enrolled FinMind or OpenBB observation cohort')
    cache_routed_hashes = census_checkpoint is not None and census_checkpoint.caches_routed_hashes
    if type(volatile_finmind_metadata) is not bool or (volatile_finmind_metadata and (
            dataset != 'finmind-free' or not private_partitioned_heads or local_census_turn is None)):
        raise SnapshotError('volatile metadata is scoped to the FinMind private census')
    if type(volatile_bybit_metadata) is not bool or (volatile_bybit_metadata and (
            dataset != 'local-bybit' or source.name != 'data_bybit' or
            not private_partitioned_heads or local_census_turn is None)):
        raise SnapshotError('volatile metadata is scoped to the Bybit private census')
    if type(volatile_migration_metadata) is not bool or (volatile_migration_metadata and (
            dataset not in LOCAL_MIGRATION_RAM_DATASETS or sync_root not in _NATIVE_IMMUTABLE_ROOTS
            or staging_admission is None or write_admission is None)):
        raise SnapshotError('volatile migration metadata needs the enrolled local publication owner')
    if finmind_report_retry is not None and (
            not isinstance(finmind_report_retry, _ReportRetry) or dataset != 'finmind-free'
            or source.name != 'data_finmind' or not private_partitioned_heads or not private_atomic_json_controls
            or not private_observation_cohort or local_census_turn is None or census_checkpoint is None
            or not finmind_history_anchor_sha256 or bybit_census_replaced_control is not None):
        raise SnapshotError('FinMind report retry requires the enrolled private publisher')
    if bybit_census_replaced_control is not None:
        from stockagent.data_sync.partitioned_publication_heads import BYBIT_ATOMIC_CSV_ADDITIONS
        if (dataset != 'local-bybit' or source.name != 'data_bybit' or not private_partitioned_heads
                or census_checkpoint is None or bybit_census_replaced_control not in BYBIT_ATOMIC_CSV_ADDITIONS):
            raise SnapshotError('Bybit checkpoint repair requires its enrolled replaced control')
    census_ram = previous_ram = 0
    if volatile_finmind_metadata:
        census_ram, previous_ram = _finmind_index_budgets()
    elif volatile_bybit_metadata and bybit_metadata_ram_ready():
        census_ram, previous_ram = BYBIT_CENSUS_RAM_BYTES, BYBIT_PREVIOUS_INVENTORY_RAM_BYTES
    elif (volatile_scope or volatile_migration_metadata) and local_migration_metadata_ram_ready(dataset):
        census_ram, previous_ram = local_migration_metadata_plan(dataset)
    from stockagent.data_sync.archive_schedule import SOURCE_PUBLICATION_RUNWAY
    source_wave_bytes = SOURCE_PUBLICATION_RUNWAY.get(dataset) if write_admission is not None else None
    if type(d_primary_native_blob_reads) is not bool:
        raise SnapshotError("d_primary_native_blob_reads must be an explicit boolean")
    if type(pack_source_workers) is not int or not 1 <= pack_source_workers <= 16:
        raise SnapshotError("pack source workers must be an integer from 1 through 16")
    if d_primary_native_blob_reads and sync_root != Path("/srv/stockagent-packed"):
        raise SnapshotError("native D blob reads require the canonical enrolled D store")
    if type(d_primary_native_chunk_reuse) is not bool:
        raise SnapshotError("d_primary_native_chunk_reuse must be an explicit boolean")
    if type(d_primary_native_chunk_reuse_pipeline) is not bool:
        raise SnapshotError('d_primary_native_chunk_reuse_pipeline must be an explicit boolean')
    if d_primary_native_chunk_reuse_pipeline and not d_primary_native_chunk_reuse:
        raise SnapshotError('native chunk pipeline requires explicit native chunk reuse')
    if d_primary_native_chunk_reuse:
        _check_native_pack_read_authority(sync_root)
    if type(d_primary_native_blob_writes) is not bool:
        raise SnapshotError("d_primary_native_blob_writes must be an explicit boolean")
    if d_primary_native_blob_writes:
        if sync_root != Path("/srv/stockagent-packed"):
            raise SnapshotError("native D blob writes require the canonical enrolled D store")
        from stockagent.data_sync.cold_primary import _check_d_primary_mount
        _check_d_primary_mount(sync_root)
    if _paths_overlap(sync_root, source):
        raise SnapshotError("snapshot source and packed sync root must not overlap")
    if loose_file_threshold_bytes < 1:
        raise SnapshotError("loose_file_threshold_bytes must be positive")
    if not 1 <= pack_buckets <= 4096:
        raise SnapshotError("pack_buckets must be between 1 and 4096")
    if type(prefer_source_packs) is not bool:
        raise SnapshotError("catalog source grouping must be an explicit boolean")
    if pack_layout is not None and (not isinstance(pack_layout, str)
                                    or pack_layout not in {PATH_HASH_PACK_LAYOUT, *SOURCE_PACK_LAYOUTS}):
        raise SnapshotError("unknown packed source layout")
    if pack_target_bytes is not None and (
            type(pack_target_bytes) is not int or not 0 <= pack_target_bytes <= MAX_SOURCE_PACK_TARGET_BYTES):
        raise SnapshotError("source pack target must be zero or a positive integer byte count")
    if pack_target_bytes is not None and pack_layout not in SOURCE_PACK_LAYOUTS:
        raise SnapshotError("source pack target requires a source-local layout")
    if large_file_layout is not None and (not isinstance(large_file_layout, str)
            or large_file_layout not in {CHUNKED_LARGE_FILE_LAYOUT, WHOLE_LARGE_FILE_LAYOUT}):
        raise SnapshotError("unknown new large-file layout")
    if not 0 <= compression_level <= 9:
        raise SnapshotError("compression_level must be between 0 and 9")
    if maximum_file_bytes is not None and maximum_file_bytes < 0:
        raise SnapshotError("maximum_file_bytes must be non-negative")
    if file_chunk_bytes is not None and (
        type(file_chunk_bytes) is not int or not 1 <= file_chunk_bytes <= MAX_FILE_CHUNK_BYTES
    ):
        raise SnapshotError("file_chunk_bytes must be an integer between 1 and 64 MiB")
    if file_chunking not in {None, "fixed-v1", "fastcdc-v1"}:
        raise SnapshotError("unknown file chunking policy")
    if file_chunking == "fastcdc-v1" and (file_chunk_bytes is None or file_chunk_bytes < 1024):
        raise SnapshotError("fastcdc-v1 requires a bounded maximum of at least 1024 bytes")
    if (bootstrap_file_storage is None) != (bootstrap_objects is None):
        raise SnapshotError("initial storage reuse requires both file and object bindings")
    if (type(repack_sparse_members_only) is not bool or repack_sparse_members_only
            and (repack_exact_manifest_sha256 is None or pack_layout != SOURCE_DATASET_PACK_LAYOUT)):
        raise SnapshotError('sparse ZIP compaction requires an exact source-dataset release')
    if repack_exact_manifest_sha256 is not None:
        _validate_hash(repack_exact_manifest_sha256, 'exact repack original manifest')
        if (bootstrap_file_storage is not None or retained_source_files is not None
                or private_observation_cohort or included_root_files is not None
                or maximum_file_bytes is not None or recover_missing_base_objects):
            raise SnapshotError('exact repack requires one complete unfiltered public source')
    if type(private_observation_cohort) is not bool:
        raise SnapshotError("private_observation_cohort must be an explicit boolean")
    observed_cohort = private_observation_cohort or public_cex_observation
    staging_rules = _normalize_private_staging_rules(private_staging_file_rules)
    if staging_rules and not private_observation_cohort:
        raise SnapshotError("writer staging rules require a private observation cohort")
    if file_overrides and not observed_cohort:
        raise SnapshotError("file overrides require an enrolled observation cohort")
    if sealed_pack_hints is not None:
        from stockagent.data_sync.packing_checkpoint import SealedPackHints, CONTRACT as HINT_CONTRACT
        if (not isinstance(sealed_pack_hints, SealedPackHints)
                or sealed_pack_hints.binding != {'contract': HINT_CONTRACT, 'cold': str(sync_root),
                                               'source': str(source), 'dataset': dataset}):
            raise SnapshotError("sealed-pack hints require their original source/authority")
    if private_observation_cohort:
        marker = sync_root / "private-history.json"
        if (sync_root.name != "private-history" or sync_root.parent.name != ".local-state"
                or marker.is_symlink() or not marker.is_file()):
            raise SnapshotError("observation cohorts are restricted to the ignored private history")
        private_policy = _load_json(marker)
        if any(private_policy.get(name) is not False for name in (
                "shared_export", "nas_export", "source_retirement")):
            raise SnapshotError("observation cohort has no local-only privacy boundary")
    if observed_cohort:
        for name, path in (file_overrides or {}).items():
            _safe_relative_path(name, "frozen control name")
            if (not isinstance(path, Path) or path.absolute() != path or path.resolve() != path
                    or not path.is_file() or path.is_relative_to(sync_root)
                    or path.is_relative_to(source)):
                raise SnapshotError("frozen controls must be real staging files outside source/cold")
    if verified_file_overrides is not None:
        if (dataset != 'finlab-research' or source.name != 'data_finlab' or not private_observation_cohort
                or set(verified_file_overrides) != set(file_overrides or {})):
            raise SnapshotError('verified control generations require the enrolled FinLab preparation')
        for proof in verified_file_overrides.values():
            _validate_hash(proof.get('sha256'), 'prepared control SHA-256')
            generation = proof.get('generation')
            if (not isinstance(generation, list) or len(generation) != 5
                    or any(type(field) is not int for field in generation)):
                raise SnapshotError('invalid prepared control generation')
    excluded = _normalize_excluded_subtrees(excluded_subtrees)
    included = _normalize_included_root_files(included_root_files)
    if retained_source_files is not None and (
            not isinstance(retained_source_files, RetainedSourceFiles)
            or included is not None or maximum_file_bytes is not None
            or recover_missing_base_objects):
        raise SnapshotError("retained originals require an explicit complete source without omission/recovery filters")
    if included is not None and (excluded or maximum_file_bytes is not None):
        raise SnapshotError("explicit root files cannot be combined with omission filters")
    selected_options = {"included_root_files": included} if included is not None else {}
    close_links = {}
    if private_partitioned_heads and dataset == 'local-tw-index-futures':
        from stockagent.data_sync.private_source_links import close_link_bindings, portable_close_target
        close_links = close_link_bindings(source)
        if close_links:
            selected_options['close_links'] = close_links
            metadata = {**(metadata or {}), 'staged_close_links_v1': json.dumps(close_links, sort_keys=True)}
    node_identity = sync_root / ".local-state" / "node-id"
    initialize_packed_layout(
        sync_root,
        node_id=node_id if not node_identity.exists() else None,
    )
    publisher_node = _resolve_node_id(sync_root, node_id)
    lock_path = sync_root / ".local-state" / "locks" / f"publish-{dataset}.lock"
    retention_lock = (
        sync_root / ".local-state" / "locks" / "publish-retention-global.lock"
    )

    def census_progress(stage):
        last = 0.
        def update(done, total, reserved):
            nonlocal last
            if progress is not None and (done == total or time.monotonic()-last >= 5):
                last = time.monotonic()
                field = 'reclaimed_allocated_bytes' if stage == 'reclaiming_superseded_source_census' else 'batch_E_growth_bytes'
                progress({'stage':stage, 'completed_bytes':done, 'total_bytes':total,
                          field:reserved, 'acceptance':False})
        return update

    def census(stack):
        selected_root = _source_stat(source.lstat())[:2] if included is not None or observed_cohort else None
        rows = stack.enter_context(MetadataRows(_entry_record, _entry_from_record,
            memory_rows=METADATA_MEMORY_ROWS, volatile_index_bytes=census_ram, elastic_volatile=True))
        if census_checkpoint is not None:
            options = {
                'contract':'source_census_checkpoint_v1','dataset':dataset,'source':str(source),
                'root':selected_root,'staging_rules':staging_rules,'partitioned_contract':partitioned_contract,
                'excluded':(*excluded, *frozen_prefixes),'overrides':{name:str(path) for name,path in (file_overrides or {}).items()},
            }
            if verified_file_overrides:
                options['verified_override_sha256'] = {name: proof['sha256']
                                                       for name, proof in verified_file_overrides.items()}
            if close_links:
                options['staged_close_links_v1'] = close_links
            finmind = (private_atomic_json_controls and dataset == 'finmind-free' and source.name == 'data_finmind')
            legacy = hashlib.sha256(_canonical_json_bytes(options)).hexdigest()
            if finmind:
                options['finmind_incremental_namespace_observation'] = 1
            if volatile_scope is not None:
                options['volatile_census_scope'] = volatile_scope
            binding = hashlib.sha256(_canonical_json_bytes(options)).hexdigest() if finmind or volatile_scope else legacy
            if finmind_report_retry is not None:
                summary = _resume_finmind_report(rows, census_checkpoint, finmind_report_retry, source,
                                                 binding, finmind_history_anchor_sha256, census_progress)
            else:
                summary = census_checkpoint.load(rows, binding, census_progress(
                    'reading_cached_source_census' if cache_routed_hashes else 'reading_source_census_checkpoint'))
            if summary is None and finmind:
                summary = census_checkpoint.load(rows,legacy,census_progress('reading_source_census_checkpoint'))
                if summary is not None:
                    summary = {**summary, 'resume_legacy_finmind_census': True}
            if summary is None and dataset == 'local-bybit' and source.name == 'data_bybit' and partitioned_contract:
                from stockagent.data_sync.partitioned_publication_heads import BYBIT_ATOMIC_CSV_ADDITIONS

                additions = {name:Path(options['overrides'][name]) for name in BYBIT_ATOMIC_CSV_ADDITIONS
                             if name in options['overrides']}
                if additions:
                    old_options = {**options, 'overrides':{name:path for name,path in options['overrides'].items()
                                                          if name not in additions}}
                    old_binding = hashlib.sha256(_canonical_json_bytes(old_options)).hexdigest()
                    summary = census_checkpoint.load(rows,old_binding,census_progress('reading_source_census_checkpoint'),
                        repair_replaced_control=bybit_census_replaced_control in additions)
                    if summary is not None:
                        updated = []
                        for name, capture in additions.items():
                            original = rows.lookup(name)
                            info = capture.lstat()
                            if (original is None or original.kind != 'file' or original.read_path is not None
                                    or original.atomic_json_control or original.partitioned_head
                                    or not stat.S_ISREG(info.st_mode)):
                                break
                            updated.append(dataclasses.replace(original, read_path=capture, size=info.st_size,
                                mode=stat.S_IMODE(info.st_mode), source_stat=_source_stat(info)))
                        if len(updated) != len(additions):
                            # A new logical path needs an original walk and
                            # ordinal. Never invent it from a control capture.
                            rows.close()
                            rows = stack.enter_context(MetadataRows(_entry_record, _entry_from_record,
                                memory_rows=METADATA_MEMORY_ROWS, volatile_index_bytes=census_ram, elastic_volatile=True))
                            summary = None
                        else:
                            for entry in updated:
                                summary['logical_bytes'] += entry.size - rows.lookup(entry.path).size
                                rows.update(entry)
                            # Publish the repaired binding before D admission so
                            # a later capacity/owner retry has no census to redo.
                            census_checkpoint.save(rows, binding, summary,
                                census_progress('sealing_source_census_checkpoint'))
            if summary is not None:
                if cache_routed_hashes and summary.get('routed_source_hashes') is True:
                    rows.clear_changed_groups()
                if private_atomic_json_controls and source.name == 'data_finmind':
                    # Older checkpoint rows treated this producer status as
                    # a data file. Upgrade that option in place while reusing
                    # the original immutable names and already sealed packs.
                    status_entry = rows.lookup(FINMIND_WORKING_STORAGE_STATUS)
                    if (status_entry is not None and status_entry.kind == 'file' and status_entry.read_path is None
                            and not status_entry.atomic_json_control):
                        status_entry.atomic_json_control = True
                        rows.update(status_entry)
                return selected_root, rows, summary, binding
            if bybit_census_replaced_control is not None:
                census_checkpoint.retire_superseded(progress=census_progress('reclaiming_superseded_source_census'))
        rows, summary = _collect_entries(
            source,
            excluded_subtrees=(*excluded, *frozen_prefixes),
            maximum_file_bytes=maximum_file_bytes,
            **({"file_overrides": file_overrides} if file_overrides else {}),
            **({'atomic_json_controls': True} if private_atomic_json_controls else {}),
            **({'partitioned_head_observations': partitioned_contract} if partitioned_contract else {}),
            **({"progress": progress} if progress is not None else {}),
            **({"private_staging_file_rules": staging_rules} if staging_rules else {}),
            entry_sink=rows,
            **selected_options,
        )
        if census_checkpoint is not None:
            retirement = {}
            if finmind and frozen_prefixes:
                def covered_predecessor(candidate):
                    # Keep every option, root generation and prepared override
                    # fixed except the three newly anchored historical prefixes.
                    full_options = {**options, 'excluded':excluded}
                    if hashlib.sha256(_canonical_json_bytes(full_options)).hexdigest() == candidate:
                        return True
                    full_options.pop('finmind_incremental_namespace_observation')
                    return hashlib.sha256(_canonical_json_bytes(full_options)).hexdigest() == candidate
                retirement = {'covered_predecessor':covered_predecessor,
                              'retirement_progress':census_progress('reclaiming_superseded_source_census')}
            census_checkpoint.save(rows,binding,summary,census_progress('saving_cached_source_census' if cache_routed_hashes
                                                                        else 'sealing_source_census_checkpoint'), **retirement)
        return selected_root, rows, summary, binding if census_checkpoint is not None else None

    # Retention is exclusive; independent publishers share its existing inode.
    # Same-dataset heads remain exclusive. Hours of packing one source must not
    # block every other dataset. CAS promotion below never overwrites a winner.
    private_volatile_pack = (
        VOLATILE_PRIVATE_PACK_ROOTS.get(dataset) == source.name
        # A Taiwan daily publisher also needs its head contract and checkpoint.
        and (private_atomic_json_controls or (dataset == 'news-fulltext-local'
            and private_observation_cohort and census_checkpoint is not None))
        and (dataset != 'local-tw-public' or (private_observation_cohort
            and private_partitioned_heads and census_checkpoint is not None))
        and local_census_turn is not None and sync_root == _NATIVE_PARTITIONED_AUTHORITY
        and sealed_pack_hints is not None and write_admission is not None
    )
    bounded_volatile_packs = (public_cex_observation or private_volatile_pack) and (
        staging_admission is not None and staging_pack_budget is not None)
    with (contextlib.ExitStack() as catalog_turn, contextlib.ExitStack() as publication_locks,
          contextlib.ExitStack() as retirement_admission):
        waiting = lambda: progress({'stage': 'waiting_D_publication_turn', 'acceptance': False}) if progress else None
        before_head = None
        if journal_preparation is not None:
            if local_census_turn is not None:
                raise SnapshotError('duplicate catalog preparation owner')
            # Ordinary whole roots use the same durable journal without
            # opting into resumable census, alias or generation privileges.
            before_head = catalog_turn.enter_context(journal_preparation(waiting))
        public_catalog_turn = public_cex_observation and local_census_turn is not None
        if public_catalog_turn:
            # The per-operation journal is still exclusive. Leave the catalog
            # lease available during the source census and publish admission.
            before_head = catalog_turn.enter_context(local_census_turn(waiting))
        census_before_D = private_partitioned_heads or local_census_turn is not None
        if census_before_D:
            # The census reads source data and temporary metadata. Every
            # D base and dependency is still checked under the original locks.
            with (local_census_turn(waiting) if local_census_turn is not None and not public_catalog_turn
                  else contextlib.nullcontext()):
                selected_root, entries, before, census_binding = census(publication_locks)
                if sync_root == _NATIVE_PARTITIONED_AUTHORITY:
                    from stockagent.data_sync import retirement_turn, workspace_volume
                    retirement_root = workspace_volume.path('migration')/'source-local-exact-repack'
                    if os.path.lexists(retirement_root):
                        turn = (retirement_turn.wait_for_writer(retirement_root, waiting=waiting)
                                if local_census_turn is not None else retirement_turn.turn(retirement_root, retirement=False))
                        # Resumable writers have a physical D lease for every
                        # new object. Use the cross-domain turn for admission
                        # only, then retain this source's actual owner locks.
                        turn_owner = (retirement_admission if local_census_turn is not None and write_admission is not None
                                      else publication_locks)
                        turn_owner.enter_context(turn)
        if sync_root == _PUBLIC_CEX_AUTHORITY:
            from stockagent.data_sync import retirement_turn, workspace_volume

            workspace = Path(workspace_volume.configuration()['mount_point'])
            queue_name = 'source-local-exact-repack'
            if os.path.lexists(workspace / 'migration' / queue_name):
                retirement_root = workspace_volume.path('migration') / queue_name
                # Public publishers must also yield before taking their shared D
                # lock. The existing owner's exclusive turn can then proceed
                # after admitted publications finish, even with a busy queue.
                turn = (retirement_turn.turn(retirement_root, retirement=False) if publication_lock_nonblocking
                        else retirement_turn.wait_for_writer(retirement_root, waiting=waiting))
                retirement_admission.enter_context(turn)
        prepared_census = local_census_turn is not None and write_admission is not None
        publication_locks.enter_context(_source_publication_boundary(retention_lock, lock_path,
            nonblocking=publication_lock_nonblocking, waiting=waiting if prepared_census else None,
            yield_turn=retirement_admission.close))
        retirement_admission.close()
        if prepared_census and not public_catalog_turn:
            # This operation still owns its journal, this dataset's head and
            # the private retention domain. Public D capacity work can proceed
            # while millions of local names are routed. Release the domain
            # locks before reacquiring the catalog turn and checking its identity.
            before_head = catalog_turn.enter_context(local_census_turn(waiting))
        has_previous_head = any((sync_root / "heads" / dataset).glob("*.json"))
        guarded_previous = None
        if expected_incremental_base is not None:
            if not has_previous_head:
                raise SnapshotError('incremental base head is missing; keep the previous binding')
            guarded_previous = resolve_latest_packed(sync_root, dataset,
                max_clock_skew_seconds=max_clock_skew_seconds, require_objects=True)
            if ((guarded_previous.manifest['snapshot_id'], guarded_previous.manifest_sha256)
                    != expected_incremental_base):
                raise SnapshotError('incremental base head changed; retain the previous binding for reconciliation')
        alias_mode = False
        if has_previous_head:
            guarded_previous = guarded_previous or resolve_latest_packed(
                sync_root, dataset, max_clock_skew_seconds=max_clock_skew_seconds,
                require_objects=not recover_missing_base_objects and repack_exact_manifest_sha256 is None)
            if guarded_previous.manifest['schema_version'] == 4:
                raise SnapshotError('a frozen SQLite block head requires its registered delta publisher')
            if guarded_previous.manifest['schema_version'] == ALIAS_SNAPSHOT_SCHEMA_VERSION:
                # These failures depend only on the locked immutable head and
                # requested policy. Reject before traversing millions of files.
                if not allow_content_alias_v3:
                    raise SnapshotError('v3 content-alias head requires explicit v3 reader capability')
                if (retained_source_files is not None or repack_exact_manifest_sha256 is not None
                        or recover_missing_base_objects):
                    raise SnapshotError('v3 content-alias head does not support retained, exact-repack or missing-object repair')
                alias_mode = True
        pending_directories: set[Path] | None = set() if batch_directory_fsync else None
        install_options = {"pending_directories": pending_directories} if batch_directory_fsync else {}
        if write_admission is not None:
            install_options['write_admission'] = write_admission
        if not census_before_D:
            selected_root, entries, before, census_binding = census(publication_locks)
        # Keep the physical checkpoint immutable even if the full logical
        # inventory or an observed control changes before a later failure.
        before = dict(before)
        # Unrelated key creation must not invalidate this deliberately narrow
        # release, but replacing the actual source directory must never escape
        # the selected-file stability check.
        if selected_root is not None and _source_stat(source.lstat())[:2] != selected_root:
            raise SnapshotError("selected snapshot source directory was replaced")
        if source_guard is not None:
            source_guard()
        retained = None
        if retained_source_files is not None:
            retained = _prepare_retained_source_files(sync_root, dataset, source,
                retained_source_files, entries, excluded_subtrees=excluded)
        ram_sparse = False
        if (repack_sparse_members_only and sync_root in _NATIVE_IMMUTABLE_ROOTS
                and (metadata or {}).get('role')=='private_consistent_sqlite_state'):
            from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage
            ram = tmpfs_stage(2*1024**2)
            ram_sparse = ram is not None
        if recovered_sqlite_sha256 is not None and sync_root in _NATIVE_IMMUTABLE_ROOTS:
            from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage
            logical = before['logical_bytes']
            ram = tmpfs_stage(logical + logical // 100 + 16 * 1024**2)
            if ram is None:
                raise SnapshotError('frozen SQLite recovery lacks bounded RAM for a sequential pack')
            staging_root = Path(publication_locks.enter_context(
                tempfile.TemporaryDirectory(dir=ram, prefix='retained-sqlite-')))
        elif reviewed_metadata_in_ram or paper_range_in_ram:
            from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage
            # Only the three-member inventory and publisher controls are
            # encoded here. The fixed blobs go directly from their sealed
            # descriptors into D; no archive-sized scratch is admitted.
            logical_bytes = (1<<20) if direct_fixed_paper else before['logical_bytes']
            if not 0 < logical_bytes <= 512*1024**2 or len(entries) > 256:
                raise SnapshotError('reviewed metadata exceeds volatile scratch admission')
            ram = tmpfs_stage(logical_bytes+16*1024**2)
            if ram is None:
                raise SnapshotError('reviewed metadata needs admitted volatile scratch')
            staging_root=Path(publication_locks.enter_context(
                tempfile.TemporaryDirectory(dir=ram,prefix='reviewed-archive-')))
        elif ram_sparse:
            staging_root=Path(publication_locks.enter_context(tempfile.TemporaryDirectory(dir=ram,prefix='sqlite-controls-')))
        elif bounded_volatile_packs or (volatile_migration_metadata and census_ram):
            staging_root = _publication_staging_root(sync_root, allow_existing=True)
        else:
            staging_root = _publication_staging_root(sync_root)
        staging_root.mkdir(parents=True, exist_ok=True)
        # A source already on the admitted SSD is itself a sequential input.
        # The installer always copies it to an independent, verified cold
        # inode. On portable/same-device stores retain the normal staging ABI.
        staging_device = staging_root.stat().st_dev
        external_staging_device = staging_device if staging_device != sync_root.stat().st_dev else None
        previous: ResolvedSnapshot | None = None
        content_hints = publication_locks.enter_context(MetadataRows(
            lambda row: row, lambda row: row, memory_rows=METADATA_MEMORY_ROWS))
        content_reuse_sizes = set()
        if volatile_finmind_metadata and census_ram and not previous_ram:
            # The live memory sample now accounts for the pages of this census
            # already resident. Budget only its remaining growth and the base
            # inventory, or a borderline sample unnecessarily spills to E.
            census_remaining = max(0, census_ram - entries.volatile_census_bytes())
            if _metadata_ram_ready(census_remaining + FINMIND_PREVIOUS_INVENTORY_RAM_BYTES):
                previous_ram = FINMIND_PREVIOUS_INVENTORY_RAM_BYTES

        split_frozen = bool(frozen_prefixes and guarded_previous and guarded_previous.manifest['schema_version'] in (
            PACKED_SNAPSHOT_SCHEMA_VERSION, CHUNKED_SNAPSHOT_SCHEMA_VERSION))
        dense_prior = (split_frozen and volatile_finmind_metadata and census_ram
                and entries.large_publication and not alias_mode and not recover_missing_base_objects
                and len(entries) * 4 >= sum(guarded_previous.manifest['source'][k]
                                           for k in ('files', 'directories', 'symlinks')))
        if dense_prior and not previous_ram:
            # The routed census is already resident. While consuming the prior,
            # charge the actual compressed frames, not the future growth of
            # a different SQLite index. Both refresh their own live windows.
            if (volatile_growth_bytes() >= FINMIND_PREVIOUS_INVENTORY_RAM_BYTES
                    and _finmind_retained_stage() is not None):
                previous_ram = FINMIND_PREVIOUS_INVENTORY_RAM_BYTES
        retained_ram = FINMIND_RETAINED_INVENTORY_RAM_BYTES if split_frozen and previous_ram else 0
        if split_frozen:
            # These two indexes partition the same prior inventory. Charge
            # both to its one admitted RAM budget.
            previous_ram -= retained_ram
        retained_stage = _finmind_retained_stage() if retained_ram else None
        # The dense publisher uses a single ordered routing scan after validation.
        # Keep random-access SQLite for cold or sparse lookups.
        if dense_prior and previous_ram and retained_stage is not None:
            previous_files = publication_locks.enter_context(_DensePreviousInventory(previous_ram, elastic=True))
        else:
            previous_files = publication_locks.enter_context(MetadataRows(
                lambda row: row, lambda row: row, memory_rows=METADATA_MEMORY_ROWS,
                volatile_index_bytes=previous_ram, elastic_volatile=True))
        if retained_stage is not None:
            retained_stream = publication_locks.enter_context(tempfile.TemporaryFile(dir=retained_stage))
            virtual_base = _FrozenHistorySpool(retained_stream, retained_ram, tmpfs=retained_stage)
        else:
            virtual_base = publication_locks.enter_context(MetadataRows(
                _entry_record, _entry_from_record, memory_rows=METADATA_MEMORY_ROWS,
                volatile_index_bytes=retained_ram, elastic_volatile=True))
        previous_objects: dict[str, dict[str, Any]] = {}
        missing_base_objects: list[dict[str, Any]] = []
        previous_cex_staging = 0
        retired_fx = {}
        consumed_bills = {}
        if frozen_prefixes:
            from stockagent.data_sync.finmind_history_reader import carries_fixed_history
            if not has_previous_head or not carries_fixed_history(sync_root, guarded_previous, finmind_history_anchor_sha256):
                raise SnapshotError('FinMind previous inventory lacks the fixed historical read scope')
        if has_previous_head:
            previous = guarded_previous
            previous_rows = _iter_inventory(sync_root, previous.manifest)
            if alias_mode:
                def remember_contents(rows):
                    nonlocal content_reuse_sizes
                    for row in rows:
                        if row.get('kind') == 'file':
                            key = _validate_hash(row.get('sha256'), 'previous content SHA')
                            donor = content_hints.lookup(key)
                            if donor is not None and donor['size'] != row['size']:
                                raise SnapshotError('one content SHA has inconsistent original lengths')
                            if donor is None:
                                content_hints.append({'path': key, 'kind': 'file', 'size': row['size'],
                                    'sha256': key, 'storage': row['storage']})
                                if content_reuse_sizes is not None:
                                    content_reuse_sizes.add(row['size'])
                                    if len(content_reuse_sizes) > 131072:
                                        content_reuse_sizes = None  # bounded hints; never a false negative
                        yield row
                previous_rows = remember_contents(previous_rows)
            if progress is not None:
                previous_rows = _observe_previous_inventory_rows(previous_rows,
                    stage="loading_previous_inventory", previous_source=previous.manifest["source"],
                    source_summary=before, progress=progress)
            if previous.manifest['schema_version'] in (PACKED_SNAPSHOT_SCHEMA_VERSION, CHUNKED_SNAPSHOT_SCHEMA_VERSION):
                # Validate the already-authenticated inventory while filling
                # the routing index. No routing can use it before the final
                # row, object counts and byte totals have all passed.
                if split_frozen:
                    # Only the unfrozen partition is required on the live volume.
                    # Compare while each row is already decoded for validation.
                    if require_previous_files_present:
                        with contextlib.closing(entries.ordered_path_kinds()) as live:
                            prior_missing = _index_frozen_previous(
                                previous.manifest, previous_rows, previous_files, virtual_base,
                                frozen_prefixes, live=live)
                    else:
                        _index_frozen_previous(previous.manifest, previous_rows, previous_files,
                                               virtual_base, frozen_prefixes)
                else:
                    _validate_and_index_inventory(previous.manifest, previous_rows, previous_files)
            else:
                previous_files.extend(previous_rows)
                validation_rows = previous_files
                if progress is not None:
                    validation_rows = _observe_previous_inventory_rows(previous_files,
                        stage="validating_previous_inventory", previous_source=previous.manifest["source"],
                        source_summary=before, progress=progress)
                _validate_inventory(previous.manifest, validation_rows, retain_object_members=False)
            if require_previous_files_present or frozen_prefixes:
                # Daily workspace refresh must never turn a partial E staging
                # tree into a newer, apparently complete cold release. Reuse
                # the already loaded ordered inventories: this is metadata
                # comparison, not a second payload read or restore. Explicit
                # retained originals are already bound by their own contract.
                retained_names = set(retained_source_files.names) if retained_source_files is not None else set()
                if (dataset == 'yahoo-market' and not merge_previous_missing_files and not excluded
                        and included is None and maximum_file_bytes is None and retained is None
                        and repack_exact_manifest_sha256 is None and not recover_missing_base_objects):
                    retired_fx = _fx_retirement(sync_root, source, dataset, expected_incremental_base)
                # The whole-root daily refresh may combine the immutable old
                # inventory with new E files, without reading the old payload.
                # Unsupported contracts still use the strict previous-file
                # check instead of inventing equivalent logical names.
                selection = previous.manifest['source'].get('selection', {})
                allow_union = ((merge_previous_missing_files or frozen_prefixes) and retained is None
                    and included is None and maximum_file_bytes is None
                    and repack_exact_manifest_sha256 is None and not recover_missing_base_objects
                    and previous.manifest['source'].get('excluded_subtrees', []) == list(excluded)
                    and selection.get('maximum_file_bytes') is None
                    and selection.get('included_root_files') is None
                    and selection.get('retained_source_contract') is None
                    and selection.get('private_observation_cohort', False) == private_observation_cohort
                    and selection.get('private_staging_file_rules', []) == list(staging_rules)
                    and previous.manifest['source'].get('snapshot_root_name') == source.name)
                if frozen_prefixes and not allow_union:
                    raise SnapshotError('FinMind historical prefixes do not match the enrolled previous inventory')
                missing = prior_missing if split_frozen and require_previous_files_present else []
                consumed_scope = (dataset == 'local-openbb' and private_observation_cohort
                    and require_previous_files_present and not merge_previous_missing_files
                    and not alias_mode and not frozen_prefixes and retained is None and included is None
                    and maximum_file_bytes is None and repack_exact_manifest_sha256 is None
                    and not recover_missing_base_objects and expected_incremental_base is not None
                    and previous.manifest['source'].get('snapshot_root_name') == source.name
                    and previous.manifest['source'].get('selection', {}).get('private_observation_cohort') is True)
                base_has_links = bool(previous.manifest['source']['symlinks']) if split_frozen else False
                # A partial compare may finish before the last live row. Close
                # its SQLite cursor before the portable inventory sort uses DDL.
                if not split_frozen:
                    with (contextlib.closing(iter(entries)) as current_iter,
                          contextlib.closing(iter(previous_files)) as indexed_previous):
                        comparison = indexed_previous
                        if progress is not None and not alias_mode:
                            comparison = _observe_previous_inventory_rows(indexed_previous,
                                stage='validating_previous_inventory', previous_source=previous.manifest['source'],
                                source_summary=before, progress=progress, count=len(previous_files))
                        current_entry = next(current_iter, None)
                        for old in comparison:
                            old_path = old['path']
                            if (public_cex_observation and old['kind'] == 'file'
                                    and working_heads.cex_writer_temporary(old_path)):
                                # Keep the original snapshot readable and omit
                                # only the old uncommitted writer sibling.
                                previous_cex_staging += 1
                                continue
                            while current_entry is not None and current_entry.path < old_path:
                                current_entry = next(current_iter, None)
                            same_path = current_entry is not None and current_entry.path == old_path
                            if consumed_scope and not same_path:
                                # Only a fully consumed folder and its single original request.
                                # An extra child, an unmatched directory or an arbitrary JSON stays blocked.
                                if old['kind'] == 'directory':
                                    proof = _openbb_finished_request(sync_root, source, dataset,
                                        expected_incremental_base, old_path, 'directory',
                                        published_ns=previous.manifest['hlc']['physical_ns'])
                                    if proof:
                                        consumed_bills[old_path] = proof
                                        continue
                                elif old['kind'] == 'file':
                                    proof = consumed_bills.get(old_path.rpartition('/')[0])
                                    if proof and proof['first'] == old_path and old['size'] > 0:
                                        proof['prior_sha256'] = old['sha256']
                                        continue
                            if retired_fx and not same_path and _fx_omission(old, retired_fx):
                                continue
                            if same_path and current_entry.kind != old['kind'] and allow_union:
                                raise SnapshotError('incremental workspace changes a previous path type: ' + old_path)
                            base_has_links = base_has_links or old.get('kind') == 'symlink'
                            use_previous = allow_union and (not frozen_prefixes or any(
                                old_path == prefix or old_path.startswith(prefix + '/') for prefix in frozen_prefixes))
                            if not same_path and old_path not in retained_names and use_previous:
                                virtual_base.append(_retained_inventory_entry(old))
                            if (require_previous_files_present and old_path not in retained_names
                                    and not (use_previous and not same_path)
                                    and (not same_path or current_entry.kind != old.get('kind'))
                                    and len(missing) < 3):
                                missing.append((old_path, old['kind']))
                if len(virtual_base) and (base_has_links or before['symlinks']):
                    raise SnapshotError('incremental base merge with symlinks needs its own restore contract')
                for folder, proof in consumed_bills.items():
                    if len(missing) < 3 and ('prior_sha256' not in proof or entries.lookup(proof['path']) is None):
                        missing.append((folder, 'directory'))
                if missing:
                    raise IncompleteIncrementalWorkspace(missing)
            if (previous.manifest['source'].get('selection', {}).get('retained_source_contract')
                    and retained is None):
                raise SnapshotError('retained history cannot be dropped by a physical-workspace-only publication')
            previous_objects = {
                str(item["sha256"]): dict(item)
                for item in previous.manifest["archive"]["objects"]
            }
            # Once this dataset has entered v2, ordinary scheduled publications
            # must keep using its extent policy. Omitting an opt-in flag on the
            # next run is not a request to resume whole-file history copies.
            if (file_chunk_bytes is None
                    and previous.manifest["schema_version"] in {
                        CHUNKED_SNAPSHOT_SCHEMA_VERSION, ALIAS_SNAPSHOT_SCHEMA_VERSION}):
                file_chunk_bytes = int(previous.manifest["archive"].get("file_chunk_bytes")
                                       or DEFAULT_FILE_CHUNK_BYTES)
            if file_chunking is None:
                file_chunking = previous.manifest["archive"].get("file_chunking", "fixed-v1")
            previous_layout = previous.manifest["archive"].get("new_pack_layout", PATH_HASH_PACK_LAYOUT)
            if (not isinstance(previous_layout, str)
                    or previous_layout not in {PATH_HASH_PACK_LAYOUT, *SOURCE_PACK_LAYOUTS}):
                raise SnapshotError("previous packed source layout is unknown")
            if previous_layout in SOURCE_PACK_LAYOUTS:
                previous_target = previous.manifest["archive"].get("new_pack_target_bytes")
                if type(previous_target) is not int or not 0 <= previous_target <= MAX_SOURCE_PACK_TARGET_BYTES:
                    raise SnapshotError("previous source pack target is invalid")
            if pack_layout is None:
                pack_layout = (SOURCE_DATASET_PACK_LAYOUT if prefer_source_packs and previous_layout == PATH_HASH_PACK_LAYOUT
                               else previous_layout)
            if pack_target_bytes is None and pack_layout == previous_layout and previous_layout in SOURCE_PACK_LAYOUTS:
                pack_target_bytes = (DEFAULT_DATASET_PACK_TARGET_BYTES
                    if previous_layout == SOURCE_DATASET_PACK_LAYOUT and previous_target == LEGACY_DATASET_PACK_TARGET_BYTES
                    else previous_target)
            previous_large_layout = previous.manifest["archive"].get(
                "new_large_file_layout", CHUNKED_LARGE_FILE_LAYOUT
                if previous.manifest["schema_version"] == CHUNKED_SNAPSHOT_SCHEMA_VERSION
                else WHOLE_LARGE_FILE_LAYOUT)
            if (not isinstance(previous_large_layout, str)
                    or previous_large_layout not in {CHUNKED_LARGE_FILE_LAYOUT, WHOLE_LARGE_FILE_LAYOUT}):
                raise SnapshotError("previous new large-file layout is unknown")
            if large_file_layout is None:
                # An explicit v1 -> v2 enrollment is a request for chunked
                # new files, not an inherited v1 whole-file policy.
                large_file_layout = (CHUNKED_LARGE_FILE_LAYOUT
                    if previous.manifest["schema_version"] == PACKED_SNAPSHOT_SCHEMA_VERSION
                    and requested_file_chunk_bytes is not None else previous_large_layout)
            if recover_missing_base_objects:
                # Reuse only objects which still exist. Missing base objects
                # make ALL their current source members changed files. The
                # regular content-addressed writer creates fresh objects; it
                # never puts new bytes under a missing old digest. Old
                # manifests/inventories are retained as recovery evidence.
                for digest, item in list(previous_objects.items()):
                    object_path = sync_root.joinpath(*PurePosixPath(item["relpath"]).parts)
                    if not object_path.is_file():
                        missing_base_objects.append(dict(item))
                        del previous_objects[digest]

        if previous is None and bootstrap_file_storage is not None:
            # Hints are not integrity evidence. Every current source is still
            # fully hashed below and every reused extent must be present in
            # this same authority; independent reconstruction follows commit.
            if isinstance(bootstrap_file_storage, MetadataRows):
                # Transfer this disposable index, not N decoded rows into a
                # second index. Its caller must not reuse it after publishing;
                # ExitStack closes it on success AND every failure path.
                previous_files.close()
                previous_files = publication_locks.enter_context(bootstrap_file_storage)
                hints = ((row.get("path"), row) for row in previous_files)
            else:
                hints = bootstrap_file_storage.items()
            for name, row in hints:
                if (_safe_relative_path(name, "bootstrap path").as_posix() != name
                        or row.get("kind") != "file" or row.get("path") != name):
                    raise SnapshotError("invalid initial file storage hint")
                if not isinstance(bootstrap_file_storage, MetadataRows):
                    previous_files.append(dict(row))
            previous_objects = {str(key): dict(value) for key, value in bootstrap_objects.items()}
            for digest, item in previous_objects.items():
                if (digest != _validate_hash(item.get("sha256"), "bootstrap object")
                        or not _read_object_path(sync_root, item["relpath"], "bootstrap object").is_file()):
                    raise SnapshotError("initial storage object is missing or mismatched")
        if repack_exact_manifest_sha256 is not None:
            if previous is None or previous.manifest_sha256 != repack_exact_manifest_sha256:
                raise SnapshotError('exact repack original head changed or is missing')
            # Check the namespace and bind the old member digests before any
            # archive is installed on D. The ZIP writer then compares each
            # digest while consuming its one necessary source read; a changed
            # source cannot silently create a usable replacement release.
            for entry, old in itertools.zip_longest(entries, previous_files):
                if entry is None or old is None:
                    raise SnapshotError('exact repack source has a different member set')
                current = (entry.path, entry.kind, entry.mode,
                    entry.size if entry.kind == 'file' else None,
                    entry.target if entry.kind == 'symlink' else None)
                expected = (old['path'], old['kind'], old['mode'],
                    old.get('size') if old['kind'] == 'file' else None,
                    old.get('target') if old['kind'] == 'symlink' else None)
                if current != expected:
                    raise SnapshotError('exact repack source content or metadata differs from fixed release')
                if entry.kind == 'file':
                    entry.sha256 = _validate_hash(old.get('sha256'), 'original source member')
                    entries.update(entry)
            # Force new storage only for this explicit fixed release. Preserve
            # all old manifests/objects; compare every original metadata/hash
            # before a new manifest or moving head is committed below.
            if not repack_sparse_members_only:
                previous_files.close()
                previous_files = publication_locks.enter_context(MetadataRows(
                    lambda row: row, lambda row: row, memory_rows=METADATA_MEMORY_ROWS))
                previous_objects = {}
        file_chunking = file_chunking or "fixed-v1"
        pack_layout = pack_layout or (SOURCE_DATASET_PACK_LAYOUT if prefer_source_packs else PATH_HASH_PACK_LAYOUT)
        if pack_layout in SOURCE_PACK_LAYOUTS:
            if pack_target_bytes is None:
                pack_target_bytes = (DEFAULT_DATASET_PACK_TARGET_BYTES if pack_layout == SOURCE_DATASET_PACK_LAYOUT
                                     else DEFAULT_SOURCE_PACK_TARGET_BYTES)
            if type(pack_target_bytes) is not int or not 0 <= pack_target_bytes <= MAX_SOURCE_PACK_TARGET_BYTES:
                raise SnapshotError("previous source pack target is invalid")
        elif pack_target_bytes is not None:
            raise SnapshotError("source pack target requires a source-local layout")
        large_file_layout = large_file_layout or (
            CHUNKED_LARGE_FILE_LAYOUT if file_chunk_bytes is not None else WHOLE_LARGE_FILE_LAYOUT)
        if large_file_layout == CHUNKED_LARGE_FILE_LAYOUT and file_chunk_bytes is None:
            raise SnapshotError("chunked new files require an enrolled chunk size")
        # V2 manifests may reference both existing chunks and whole blobs.
        # This controls NEW large files only; it never rewrites prior objects.
        new_file_chunk_bytes = file_chunk_bytes if large_file_layout == CHUNKED_LARGE_FILE_LAYOUT else None
        retry_files = None
        if sealed_pack_hints is not None:
            # Only incomplete first-baseline work needs uncommitted hints.
            # Never replace an existing committed inventory's preferred rows.
            def hint_progress(completed, total):
                progress({'stage': 'loading_sealed_pack_hints', 'files_completed': 0,
                          'files_total': before['files'], 'logical_bytes_processed': 0,
                          'logical_bytes_total': before['logical_bytes'], 'phase_completed_items': completed,
                          'phase_total_items': total, 'phase_unit': 'sealed_pack_hints', 'acceptance': False})

            report_hints = hint_progress if progress is not None else None
            if local_census_turn is not None or public_cex_observation:
                hint_budget = (FINMIND_SEALED_HINTS_RAM_BYTES if volatile_finmind_metadata
                               else LOCAL_MIGRATION_INDEX_RAM_BYTES)
                retry_files = publication_locks.enter_context(
                    sealed_pack_hints.publication_member_index(min(census_ram, hint_budget)))
                sealed_pack_hints.load_into(retry_files, previous_objects, staging=staging_root, progress=report_hints)
            else:
                sealed_pack_hints.load_into(previous_files if previous is None else None, previous_objects,
                                            progress=report_hints)

        reused_files = 0
        changed_file_count = 0
        changed_file_bytes = 0
        sparse = (_SparsePackMembers(previous_objects) if previous is not None
                  and pack_layout == SOURCE_DATASET_PACK_LAYOUT and retained is None and not len(virtual_base)
                  and not alias_mode and (repack_exact_manifest_sha256 is None or repack_sparse_members_only) else None)
        relocated_members = 0
        reused_prefix_bytes = 0
        sealed_chunk_dataset = dataset if external_staging_device is not None else None
        # Previously referenced objects were checked for presence/length by
        # resolution. Reusing one after independently hashing the corresponding
        # source extent is the same contract as whole-file no-op reuse. Full
        # cold-byte recovery verification remains a separate required gate.
        created_objects: dict[str, dict[str, Any]] = dict(previous_objects)
        if retained is not None:
            for digest, item in retained.objects.items():
                existing = created_objects.get(digest)
                if existing is not None and any(existing[key] != item[key]
                        for key in ('kind', 'relpath', 'bytes')):
                    raise SnapshotError('retained original object disagrees with the previous authority')
                created_objects.setdefault(digest, dict(item))
        newly_installed_hashes: set[str] = set()
        chunk_verifier = (publication_locks.enter_context(_PipelinedChunkReuse(
                              created_objects, native_only=sync_root in _NATIVE_IMMUTABLE_ROOTS))
                          if d_primary_native_chunk_reuse_pipeline else None)
        completed_files = completed_bytes = routed_files = inflight_bytes = 0
        loose_work = None
        small_pack_work = None
        source_seals = None
        generation_hints = None
        openbb_blocks = None
        if (dataset == 'local-openbb' and previous is not None and private_observation_cohort
                and sync_root == _OPENBB_RESUME_COLD and not d_primary_native_blob_reads
                and repack_exact_manifest_sha256 is None and local_census_turn is not None
                and census_checkpoint is not None and census_checkpoint.memory_checkpoint is not None
                and not before.get('routed_source_hashes') and expected_incremental_base):
            try:
                openbb_blocks = _OpenBBRouteBlocks(source, census_checkpoint.memory_checkpoint,
                                                   dataset, expected_incremental_base)
            except (AttributeError, ValueError, OSError, SnapshotError, MemoryError):
                pass
        local_hash_pool = finlab_summary = None
        if (volatile_scope is not None and source == Path(__file__).resolve().parents[2] / 'data_finlab'
                and census_checkpoint.root == Path('/dev/shm') / f'stockagent-finlab-source-census-{os.geteuid()}'
                and sync_root in _NATIVE_IMMUTABLE_ROOTS and previous is not None):
            try:
                generation_hints = _FinLabGenerationHints(source, census_checkpoint)
            except (AttributeError, OSError, ValueError, SnapshotError, MemoryError):
                pass  # A cache miss always falls back to the native reader.
        source_hash_reused_files = source_hash_reused_bytes = 0
        routed_receipts_reused = 0
        last_progress = 0.0
        batch_E_growth = None
        def report(stage, *, force=False, phase_completed=None, phase_total=None, item=None, D_copied=None):
            nonlocal last_progress
            if progress is not None and (force or time.monotonic() - last_progress >= 5):
                last_progress = time.monotonic()
                progress({"stage": stage, "files_completed": completed_files,
                          "files_total": before["files"], "logical_bytes_processed": completed_bytes + inflight_bytes,
                          "logical_bytes_total": before["logical_bytes"],
                          "files_routed": routed_files, "files_hashed": completed_files,
                          "phase_completed_items": phase_completed, "phase_total_items": phase_total,
                          **({'loose_file_work': dict(loose_work)} if loose_work is not None and
                             stage == 'packing_changed_loose_files' else {}),
                          **({'small_pack_work':dict(small_pack_work)}
                             if small_pack_work is not None and stage in {'packing_changed_small_files',
                                 'installing_sealed_source_batch','waiting_D_source_capacity','waiting_D_publication_turn'} else {}),
                          **({'batch_E_growth_bytes': 0} if item is not None else
                             {'batch_E_growth_bytes': batch_E_growth} if batch_E_growth is not None and stage in {
                                 'packing_changed_small_files', 'committing_complete_inventory'} else {}),
                          **({'batch_D_encoded_bytes':item['bytes'], 'completed_bytes':D_copied,
                              'total_bytes':item['bytes'], 'batch_D_generation':item['sha256']}
                             if item is not None else {}),
                          **({"sealed_pack_hints": dict(sealed_pack_hints.statistics)}
                             if sealed_pack_hints is not None else {}),
                          **({'producer_seal_reused_files': source_seals.reused_members,
                              'producer_seal_reused_bytes': source_seals.reused_bytes}
                             if source_seals is not None else {}),
                          **({'routed_receipts_reused': routed_receipts_reused} if routed_receipts_reused else {}),
                          **({'generation_reused_files': generation_hints.reused,
                              'generation_reused_bytes': generation_hints.reused_bytes}
                             if generation_hints is not None else {}),
                          **({'finlab_loaded_generation_tokens': len(generation_hints.tokens),
                              'finlab_serial_hash_reads': local_hash_pool.serial_members,
                              'finlab_overlapped_hash_reads': local_hash_pool.overlapped_members}
                             if finlab_summary is not None else {}),
                          **({'source_hash_reused_files': source_hash_reused_files + (generation_hints.reused if generation_hints else 0)
                                                         + (openbb_blocks.reused if openbb_blocks else 0),
                              'source_hash_reused_bytes': source_hash_reused_bytes + (generation_hints.reused_bytes if generation_hints else 0)
                                                         + (openbb_blocks.reused_bytes if openbb_blocks else 0)}
                             if cache_routed_hashes or verified_file_overrides else {}),
                          "new_objects": len(newly_installed_hashes), "acceptance": False})
        def install_pack(temporary, item, *, source_reader=None, volatile_pack=False):
            options = install_options
            if write_admission is not None:
                def copied(count):
                    report('installing_sealed_source_batch', item=item, D_copied=count,
                           force=count in (0, item['bytes']))
                copied(0)
                options = {**install_options, 'on_copy':copied}
            if source_reader is not None:
                options = {**options, 'source_reader':source_reader, 'retain_source':True}
            if sealed_pack_hints is not None and item.get('kind') in ('pack','blob') and write_admission is not None:
                return sealed_pack_hints.install(temporary, item, **({'volatile_pack':True} if volatile_pack else {}), **options)
            return _install_immutable_object(sync_root, temporary, sync_root/item['relpath'],
                                             expected_sha256=item['sha256'], **options)
        if previous is not None and entries.large_publication:
            entries.begin_incremental_routing()
        report("routing_and_hashing", force=True)
        # A whole-source census usually overlaps most of its prior version.
        # Two ordered streams avoid millions of independent B-tree searches.
        # Sparse selections keep the cheap indexed lookup instead.
        previous_hint_lookup = (publication_locks.enter_context(previous_files.ordered_file_hints())
            if entries.large_publication and previous_files.spilled and len(entries) * 4 >= len(previous_files)
            else None)
        retry_hint_lookup = retry_files.take_file_hint if retry_files is not None else None
        if (retry_files is not None and entries.large_publication and retry_files.spilled
                and len(entries) * 4 >= len(retry_files)):
            retry_hint_lookup = publication_locks.enter_context(retry_files.ordered_file_hints())
        if (previous is not None and sync_root in _NATIVE_IMMUTABLE_ROOTS
                and repack_exact_manifest_sha256 is None and retained is None):
            from stockagent.data_sync.source_seals import open_source_seals
            source_seals = open_source_seals(publication_locks, source)
        if (private_partitioned_heads and dataset == "finmind-free" and previous is not None
                and repack_exact_manifest_sha256 is None and not d_primary_native_blob_reads):
            # Overlap ext4 reads for already-routed small files. New files
            # still hash once in the pack writer, with no second payload pass.
            local_hash_pool = publication_locks.enter_context(
                ThreadPoolExecutor(max_workers=4, thread_name_prefix="finmind-source-hash"))
        elif (dataset == 'local-openbb' and source.name == 'data_openBB' and local_census_turn is not None
              and private_observation_cohort and previous is not None and entries.large_publication
              and repack_exact_manifest_sha256 is None and not d_primary_native_blob_reads):
            local_hash_pool = _AdaptiveHashReader(publication_locks.enter_context(
                ThreadPoolExecutor(max_workers=4, thread_name_prefix='openbb-source-hash')))
        elif (dataset == 'finlab-research' and source.name == 'data_finlab'
              and generation_hints is not None and private_observation_cohort
              and entries.large_publication and repack_exact_manifest_sha256 is None
              and not d_primary_native_blob_reads and retained is None):
            # Ordered merge and commit stay single-owner. Only unresolved
            # local reads overlap, and only after real I/O stalls are measured.
            finlab_summary = before
            local_hash_pool = _AdaptiveHashReader(publication_locks.enter_context(
                ThreadPoolExecutor(max_workers=4, thread_name_prefix='finlab-source-hash')))
        retry_installs = set()
        ordered = entries.in_publication_order() if entries.large_publication else entries
        if before.get('resume_legacy_finmind_census'):
            def adjust_resumed_original_size(delta):
                before['logical_bytes'] += delta

            ordered = _resume_finmind_census_entries(source, ordered, entries, staging_rules,
                partitioned_contract, census_checkpoint, adjust_resumed_original_size)
        elif (census_checkpoint is not None and private_atomic_json_controls
              and (source.name in _TW_REVISED_ATOMIC_JSON_ROOTS
                   or (dataset == 'finmind-free' and source.name == 'data_finmind'))):
            ordered = _reclassify_resumed_atomic_json(source, ordered)
        if finmind_report_retry is not None:
            ordered = _physical_report_rows(ordered, entries, before, frozen_prefixes, len(virtual_base))
        resume_hashes = cache_routed_hashes and before.get('routed_source_hashes') is True

        def verified_sha(entry):
            nonlocal source_hash_reused_files, source_hash_reused_bytes, routed_receipts_reused
            digest = None
            observed_receipt = False
            if resume_hashes:
                # Cached rows prove source bytes. Storage must be resolved
                # anew from the pinned D head and the current sealed objects.
                entry.storage = None
                if entry.read_path is None and not entry.atomic_json_control:
                    digest = entry.sha256
                elif (dataset == 'finmind-free' and private_atomic_json_controls
                        and private_partitioned_heads and entry.atomic_json_control
                        and not before.get('resume_legacy_finmind_census')
                        and _same_routed_finmind_receipt(source, entry)):
                    digest = entry.sha256
                    observed_receipt = True
                entry.sha256 = None
            if verified_file_overrides and (proof := verified_file_overrides.get(entry.path)):
                generation = tuple(proof['generation'])
                if entry.read_path != file_overrides[entry.path] or entry.size != generation[2]:
                    raise SnapshotError(f'source file changed after prepared control validation: {entry.path}')
                # E pressure may replace a capture by an exact readonly hardlink.
                # The bound digest is unchanged and preparation just verified
                # the new generation, so the rest of the census is still valid.
                entry.source_stat = generation
                digest = proof['sha256']
            if digest is None:
                return False
            if observed_receipt:
                routed_receipts_reused += 1
            else:
                _ensure_source_stat(_entry_read_path(source, entry), entry)
            entry.sha256 = digest
            source_hash_reused_files += 1
            source_hash_reused_bytes += entry.size
            return True

        for entry, prior, new_small_file, one_pass, source_hashed, retry_hint in _publication_file_routes(
                source, ordered,
                previous_files, previous=previous,
                file_chunk_bytes=new_file_chunk_bytes, file_chunking=file_chunking,
                loose_file_threshold_bytes=loose_file_threshold_bytes,
                native_d_io=d_primary_native_blob_reads,
                content_reuse_sizes=content_reuse_sizes if alias_mode else frozenset(),
                previous_hint_lookup=previous_hint_lookup,
                retry_hint_lookup=retry_hint_lookup,
                source_seals=source_seals, local_hash_pool=local_hash_pool,
                generation_hints=generation_hints, finlab_summary=finlab_summary, openbb_blocks=openbb_blocks,
                verified_sha=verified_sha if resume_hashes or verified_file_overrides else None):
            censused_size = entry.size
            # Paths are unique and each hint is consumed once. Release its old
            # row as we go instead of retaining two full file inventories until
            # the final source has been hashed (which can force HDD swap).
            prior_storage = prior.get("storage") if prior else None
            appended = 0
            aligned = ()
            if (not (source_hashed and prior and entry.sha256 == prior.get('sha256'))
                    and not new_small_file and not one_pass and not entry.atomic_json_control
                    and repack_exact_manifest_sha256 is None and not alias_mode
                    and large_file_layout == WHOLE_LARGE_FILE_LAYOUT and file_chunking == 'fixed-v1'
                    and entry.size >= loose_file_threshold_bytes):
                base = _append_base(prior, previous_objects, entry, maximum=file_chunk_bytes)
                if base is not None:
                    appended = _store_chunked_source(sync_root, source, entry, chunk_bytes=file_chunk_bytes,
                        created_objects=created_objects, newly_installed_hashes=newly_installed_hashes,
                        install_options=install_options, staging_root=staging_root, append_base=base,
                        staging_dataset=sealed_chunk_dataset, staging_admission=staging_admission, install_sealed=install_pack,
                        native_existing_chunks=d_primary_native_chunk_reuse,
                        existing_chunk_verifier=chunk_verifier)
                    reused_prefix_bytes += appended
                if (not appended and file_chunk_bytes and prior_storage and prior_storage.get('kind')=='chunks'):
                    extents = _storage_extents(prior_storage, prior['size'])
                    if _matching_prior_chunk(source, entry, extents):
                        aligned = extents
            # A first baseline (or a size-changing file / already-chunked
            # version) need not read its entire source twice. Hash the complete
            # original AND every extent while installing missing bytes in one
            # bounded pass. Keep unchanged legacy blobs/packs unchanged.
            if new_small_file:
                # No donor exists, so reading this file now cannot discover
                # reuse. Its ONE complete SHA/read happens while writing ZIP,
                # under the same before/after source-stat fences below.
                pass
            elif one_pass or aligned:
                def chunk_progress(done):
                    nonlocal inflight_bytes
                    inflight_bytes = done
                    report("routing_and_hashing", force=done == entry.size)
                _store_chunked_source(sync_root, source, entry, chunk_bytes=new_file_chunk_bytes or file_chunk_bytes,
                    created_objects=created_objects, newly_installed_hashes=newly_installed_hashes,
                    install_options=install_options, chunking=file_chunking, staging_root=staging_root,
                    aligned_extents=aligned, staging_dataset=sealed_chunk_dataset, install_sealed=install_pack,
                    staging_admission=staging_admission,
                    native_existing_chunks=d_primary_native_chunk_reuse,
                    existing_chunk_verifier=chunk_verifier,
                    on_progress=chunk_progress if progress is not None else None)
                inflight_bytes = 0
            elif not source_hashed and not appended:
                observed_sha = _hash_source_entry(source, entry, native_d_io=d_primary_native_blob_reads)
                if (repack_exact_manifest_sha256 is not None and entry.sha256 is not None
                        and entry.sha256 != observed_sha):
                    raise SnapshotError('exact repack source content or metadata differs from fixed release')
                entry.sha256 = observed_sha
            if direct_fixed_paper and direct_fixed_paper.get(entry.path) != entry.sha256:
                raise SnapshotError('fixed paper member SHA does not match its sealed control')
            if entry.atomic_json_control:
                before["logical_bytes"] += entry.size - censused_size
            # The first confirmed donor wins. In particular, validate chunk
            # extents once even if this path was present in several retries.
            prior_storage = _reusable_storage(prior, entry, previous_objects)
            if prior_storage is None and retry_hint is not None:
                prior = retry_hint
                prior_storage = _reusable_storage(prior, entry, previous_objects)
            if prior_storage is None and alias_mode and entry.sha256 is not None:
                prior = content_hints.lookup(entry.sha256)
                prior_storage = _reusable_storage(prior, entry, previous_objects)
            reused = prior_storage is not None
            if reused:
                entry.storage = dict(prior_storage)
                if retry_hint is not None and prior is retry_hint:
                    digest = prior_storage['object_sha256']
                    if digest in sealed_pack_hints.landings:
                        retry_installs.add(digest)
                reused_files += 1
                if sparse is not None and (sealed_pack_hints is None
                                           or prior_storage.get('object_sha256') not in sealed_pack_hints.landings):
                    sparse.observe(entry)
            else:
                changed_file_count += 1
                changed_file_bytes += entry.size
            entries.update(entry, changed_bucket=(
                (-1 if entry.size >= loose_file_threshold_bytes and not entry.atomic_json_control
                 else 0 if pack_layout == SOURCE_DATASET_PACK_LAYOUT
                 else _bucket_for_path(
                     _source_pack_directory(entry.path) if pack_layout == SOURCE_DIRECTORY_PACK_LAYOUT
                     else entry.path, pack_buckets))
                if not reused else None))
            if openbb_blocks is not None:
                openbb_blocks.record(entry)
            routed_files += 1
            if not new_small_file:
                completed_files += 1
                completed_bytes += entry.size
            report("routing_and_hashing")
        if openbb_blocks is not None:
            openbb_blocks.finish()
        report("routing_and_hashing", force=True, phase_completed=routed_files, phase_total=before['files'])
        if sparse is not None and (repack_sparse_members_only or changed_file_count
                                   or before['files'] != previous.manifest['source']['files']):
            # Only repackage as part of a real revision. Physical relocation
            # changes neither the source delta counters nor any old manifest.
            relocated_members = sparse.reroute(entries)
        del sparse
        if ram_sparse and (len(entries)>3 or sum(e.size for e in entries if e.storage is None)>512*1024):
            raise SnapshotError('SQLite control rewrite exceeds its bounded memory staging')

        # Every current entry owns its selected storage mapping. Old per-file
        # hints are no longer needed while packing and validating the new one.
        previous_files.close()
        content_hints.close()
        if retry_files is not None:
            retry_files.close()
        if cache_routed_hashes and not resume_hashes:
            census_checkpoint.save(entries, census_binding, {**before, 'routed_source_hashes': True},
                                   census_progress('saving_cached_source_hashes'))
        for digest in sorted(retry_installs):
            item = previous_objects[digest]
            seal = sealed_pack_hints.landings[digest]
            _check_encoded_seal(seal, digest, item['bytes'])
            if not install_pack(seal, item):
                newly_installed_hashes.add(digest)

        report('grouping_changed_files', force=True)
        groups = entries.changed_groups()
        loose_files, loose_bytes = next(((count, size) for bucket, count, size in groups if bucket == -1), (0, 0))
        loose_work = {'total_bytes': loose_bytes, 'processed_bytes': 0}
        if loose_files:
            report('packing_changed_loose_files', force=True, phase_completed=0, phase_total=loose_files)
        verified_loose_objects = {}
        last_size = 0
        for index, entry in enumerate(entries.changed(-1)):
            loose_work['processed_bytes'] += last_size
            last_size = entry.size
            report('packing_changed_loose_files', phase_completed=index, phase_total=loose_files)
            if entry.storage is not None:
                continue
            if new_file_chunk_bytes is not None and entry.size > new_file_chunk_bytes:
                _store_chunked_source(sync_root, source, entry, chunk_bytes=new_file_chunk_bytes,
                    created_objects=created_objects, newly_installed_hashes=newly_installed_hashes,
                    install_options=install_options, chunking=file_chunking, staging_root=staging_root,
                    staging_dataset=sealed_chunk_dataset, install_sealed=install_pack,
                    staging_admission=staging_admission,
                    native_existing_chunks=d_primary_native_chunk_reuse,
                    existing_chunk_verifier=chunk_verifier)
                entries.update(entry)
                continue
            source_path = _entry_read_path(source, entry)
            _ensure_source_stat(source_path, entry)
            digest = str(entry.sha256)
            relpath = _object_relpath("blobs", digest, ".blob")
            destination = sync_root.joinpath(*relpath.parts)
            descriptor = {
                'bytes': entry.size, 'file_count': 1, 'kind': 'blob', 'logical_bytes': entry.size,
                'relpath': relpath.as_posix(), 'sha256': digest,
            }
            pending_proof = False
            _ensure_shared_packed_directory(sync_root, destination.parent)
            if destination.is_symlink():
                raise SnapshotError(f"content-addressed object is redirected: {destination}")
            if destination.exists():
                # The source has already been fully hashed under its stability
                # signature. Verify the existing immutable bytes BEFORE reuse;
                # copying an identical blob to D scratch only to unlink it
                # afterwards adds no recovery proof and wastes a full write.
                observed = destination.lstat()
                if not stat.S_ISREG(observed.st_mode) or observed.st_size != entry.size:
                    raise SnapshotError(f"content-addressed object is corrupt: {destination}")
                read_path = destination
                if d_primary_native_blob_reads:
                    from stockagent.data_sync.cold_primary import d_primary_read_alias
                    read_path = d_primary_read_alias(destination)
                # A one-shot, closed D preservation payload may already be the
                # very same NTFS inode as its installed object. _hash_source_entry
                # has just hashed every byte under the source signature; the
                # canonical D alias/volume/file-ID check and final signature
                # rechecks prove that hashing this inode again adds no evidence.
                same_verified_inode = d_primary_native_blob_reads and os.path.samestat(
                    source_path.lstat(), read_path.lstat())
                generation = _source_stat(observed)
                repeat = digest in verified_loose_objects
                if repeat and verified_loose_objects[digest] != generation:
                    raise SnapshotError(f"content-addressed object changed during reuse: {destination}")
                if not same_verified_inode and not repeat:
                    use_native = chunk_verifier is not None and chunk_verifier.native_only
                    if use_native and entry.size <= MAX_NATIVE_HASH_MEMBER_BYTES:
                        if not chunk_verifier.contains(digest):
                            chunk_verifier.add(digest, destination, observed, descriptor)
                        pending_proof = True
                    else:
                        if d_primary_native_blob_reads or use_native:
                            from stockagent.data_sync.windows_cold_io import hash_file
                            observed_sha = hash_file(read_path, read_idle_timeout=120)
                        else:
                            observed_sha = sha256_file(read_path)
                        if observed_sha != digest:
                            raise SnapshotError(f"content-addressed object is corrupt: {destination}")
                if _source_stat(destination.lstat()) != generation:
                    raise SnapshotError(f"content-addressed object changed during reuse: {destination}")
                # A queued proof is joined before commit. Repeated paths still
                # check the cold inode and the independently hashed source.
                verified_loose_objects[digest] = generation
                if repeat and chunk_verifier is not None and chunk_verifier.contains(digest):
                    pending_proof = True
                _ensure_source_stat(source_path, entry)
                already_present = True
            elif direct_fixed_paper:
                if source_guard is not None:
                    source_guard()
                with _open_source_entry(source, entry) as reader:
                    already_present = install_pack(source_path, descriptor, source_reader=reader)
                _ensure_source_stat(source_path, entry)
            elif entry.source_stat is not None and entry.source_stat[0] == external_staging_device:
                from stockagent.data_sync.dataset_migration import _PublicationObjectCapacity
                try:
                    with _open_source_entry(source, entry) as reader:
                        already_present = install_pack(source_path, descriptor, source_reader=reader)
                except (PackedPublicationBusy, _PublicationObjectCapacity) as error:
                    # Keep the direct read fast path. Fund a verified SSD handoff
                    # only when the original D writer actually refuses the blob.
                    writer_lock = getattr(error, 'lock_path', None)
                    if (sealed_pack_hints is not None and staging_admission is not None
                            and (isinstance(error, _PublicationObjectCapacity)
                                 or writer_lock is not None and writer_lock.name == 'cold-install-write-owner.lock')):
                        from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
                        from stockagent.data_sync.workspace_volume import WorkspaceHeadroom
                        try:
                            _land_external_blob(staging_root, dataset, source_path, entry, digest,
                                                admission=staging_admission)
                        except (CapacityDeferred, WorkspaceHeadroom):
                            pass  # The source and the original D admission evidence remain available.
                    raise
            elif external_staging_device is not None:
                sealed, batch_E_growth = _land_external_blob(
                    staging_root, dataset, source_path, entry, digest, admission=staging_admission)
                already_present = install_pack(sealed, descriptor)
            else:
                temporary = staging_root / f"blob-{uuid.uuid4().hex}.partial"
                # Interleaved real C-to-D write/full-readback measurements on
                # penguin favor DrvFs at 64 MiB and native FileStream at 512 MiB.
                # Keep process startup off smaller copies; other callers keep
                # the established default unless they explicitly enable it.
                space = staging_admission(staging_root, entry.size) if staging_admission is not None else contextlib.nullcontext()
                with space as batch_E_growth:
                    copied_digest = _copy_publication_blob(source_path, temporary, size=entry.size,
                                                           native_d=d_primary_native_blob_writes)
                _ensure_source_stat(source_path, entry)
                if copied_digest != digest:
                    raise SnapshotError(f"source file changed while packing: {source_path}")
                already_present = install_pack(temporary, descriptor)
            if not already_present:
                newly_installed_hashes.add(digest)
            entry.sha256 = digest
            entry.storage = {
                "kind": "blob",
                "object_sha256": digest,
            }
            if not pending_proof:
                created_objects[digest] = descriptor
            entries.update(entry)

        # No queued or in-flight cold proof may escape into packing/commit.
        # Source SHA, original inventory, independent full recovery and CAS
        # installation remain with the existing synchronous publisher owner.
        if chunk_verifier is not None:
            chunk_verifier.finish()
        if loose_files:
            loose_work['processed_bytes'] += last_size
            report('packing_changed_loose_files', force=True, phase_completed=loose_files, phase_total=loose_files)
        buckets = [(bucket, count, size) for bucket, count, size in groups if bucket >= 0]
        small_pack_work = {'completed_items':0, 'total_items':sum(count for _,count,_ in buckets),
                           'completed_bytes':0, 'total_bytes':sum(size for _,_,size in buckets)}
        pack_budget = staging_pack_budget
        volatile_pack_dir = None
        volatile_batch = False
        from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

        if bounded_volatile_packs:
            from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage
            volatile_limit = VOLATILE_SOURCE_PACK_BYTES

            def pack_budget():
                nonlocal volatile_batch, volatile_pack_dir
                budget = staging_pack_budget()
                volatile_batch = False
                if budget is not None and budget < volatile_limit:
                    ram = tmpfs_stage(volatile_limit)
                    if ram is not None:
                        if volatile_pack_dir is None:
                            volatile_pack_dir = Path(publication_locks.enter_context(
                                tempfile.TemporaryDirectory(dir=ram, prefix='stockagent-source-pack-')))
                        volatile_batch = True
                        return volatile_limit
                return budget

        report("packing_changed_small_files", force=True, phase_completed=0, phase_total=len(buckets))
        for bucket_index, (bucket, _, _) in enumerate(buckets, start=1):
            bucket_rows = entries.changed(bucket)
            for bucket_entries in _changed_pack_batches(bucket_rows, layout=pack_layout,
                                                        target_bytes=pack_target_bytes, wave_bytes=source_wave_bytes,
                                                        staging_budget=pack_budget):
                # In an exact repack, SHA is an expected digest before the
                # first source read; it has not yet contributed to progress.
                unhashed = {entry.path for entry in bucket_entries
                            if entry.sha256 is None or repack_exact_manifest_sha256 is not None and not repack_sparse_members_only}
                observed_sizes = {entry.path: entry.size for entry in bucket_entries
                                  if entry.atomic_json_control}
                def report_read(count):
                    nonlocal inflight_bytes
                    inflight_bytes += count
                    report('packing_changed_small_files')

                def packed_entry(entry):
                    nonlocal completed_files, completed_bytes, changed_file_bytes, inflight_bytes
                    inflight_bytes = 0
                    if (recovered_sqlite_sha256 is not None and entry.path == 'snapshot.sqlite3'
                            and entry.sha256 != recovered_sqlite_sha256):
                        raise SnapshotError('recovered SQLite source differs from its original backup receipt')
                    size_delta = entry.size - observed_sizes.get(entry.path, entry.size)
                    small_pack_work['completed_items'] += 1
                    small_pack_work['completed_bytes'] += entry.size
                    small_pack_work['total_bytes'] += size_delta
                    changed_file_bytes += size_delta
                    before["logical_bytes"] += size_delta
                    if entry.path in unhashed:
                        completed_files += 1
                        completed_bytes += entry.size
                    else:
                        completed_bytes += size_delta
                    report("packing_changed_small_files", phase_completed=bucket_index - 1,
                           phase_total=len(buckets))
                pack_bytes = sum(map(_pack_staging_bytes, bucket_entries)) if staging_admission is not None else 0
                # Only one bounded codec buffer per publisher. The immutable D install
                # still acquires its normal capacity lease and proves every byte.
                use_ram = (volatile_batch and pack_bytes <= volatile_limit
                           and tmpfs_stage(pack_bytes) is not None)
                pack_directory = volatile_pack_dir if use_ram else staging_root
                temporary = pack_directory / f"pack-{bucket:04d}-{uuid.uuid4().hex}.partial"
                reservation = contextlib.nullcontext()
                if use_ram:
                    reservation = contextlib.nullcontext(0)
                    small_pack_work['volatile_packs'] = small_pack_work.get('volatile_packs', 0) + 1
                elif staging_admission is not None:
                    # Raw payload plus ZIP local/central headers and names.
                    # The workspace admission also leaves encoding overhead.
                    reservation = staging_admission(staging_root, pack_bytes)
                try:
                    with reservation as batch_E_growth:
                        digest = _write_pack(source, bucket_entries, temporary, compression_level=compression_level,
                                             on_entry=packed_entry, source_workers=pack_source_workers,
                                             **({'on_read': report_read} if recovered_sqlite_sha256 is not None else {}))
                except CapacityDeferred as error:
                    if private_volatile_pack and pack_bytes <= VOLATILE_SOURCE_PACK_BYTES:
                        error.details['workspace_phase'] = 'packing_changed_small_files'
                    raise
                if digest is None:
                    digest = sha256_file(temporary)
                relpath = _object_relpath("packs", digest, ".zip")
                destination = sync_root.joinpath(*relpath.parts)
                size = temporary.stat().st_size
                logical_bytes = sum(entry.size for entry in bucket_entries)
                for entry in bucket_entries:
                    entry.storage = {"kind": "pack", "member": entry.path, "object_sha256": digest}
                descriptor = {
                    "bucket": bucket,
                    "bytes": size,
                    "file_count": len(bucket_entries),
                    "kind": "pack",
                    "logical_bytes": logical_bytes,
                    "relpath": relpath.as_posix(),
                    "sha256": digest,
                }
                hinted_before_seal = False
                if not use_ram and (external_staging_device is not None or local_census_turn is not None):
                    seal = staging_root/f'{dataset}-{digest}.sealed-pack'
                    if os.path.lexists(seal) or not destination.exists():
                        if sealed_pack_hints is not None:
                            # A recoverable hint precedes the E ready name.
                            hinted_before_seal = sealed_pack_hints.record(descriptor, bucket_entries) is not None
                        temporary = _seal_encoded_landing(temporary, seal, digest, size)
                already_present = install_pack(temporary, descriptor, volatile_pack=use_ram and private_volatile_pack)
                if not already_present:
                    newly_installed_hashes.add(digest)
                entries.update_many(bucket_entries)
                created_objects[digest] = descriptor
                # A volatile private pack records its members in the original C
                # journal once its durable D name exists.
                if ((not use_ram or private_volatile_pack) and sealed_pack_hints is not None and not hinted_before_seal
                        and (previous is None or local_census_turn is not None or public_cex_observation)):
                    # File bytes were fsynced on CAS install. Persist names as
                    # well BEFORE advertising a sealed pack in the journal.
                    if pending_directories:
                        _flush_object_directories(pending_directories)
                        pending_directories.clear()
                    sealed_pack_hints.record(created_objects[digest], bucket_entries)
                # A bucket can contain many bounded packs. Installing one of
                # them does not finish this bucket or the source publication.
                report("packing_changed_small_files", phase_completed=bucket_index - 1,
                       phase_total=len(buckets))
            report("packing_changed_small_files", force=True,
                   phase_completed=bucket_index, phase_total=len(buckets))

        report("verifying_complete_file_storage", force=True,
               phase_completed=0, phase_total=len(entries))
        observed_controls = 0
        observed_heads = 0
        observed_heads_digest = hashlib.sha256()
        observed_digest = hashlib.sha256()
        observed_logical_bytes = 0
        # The frozen FinMind union below replaces the intermediate digest.
        # Keep census integrity, the physical fences and the final digest.
        joined_fingerprint = (private_atomic_json_controls and frozen_prefixes
                              and len(virtual_base) and entries.spilled)
        sealed_rows = entries.checked_census_rows() if joined_fingerprint else entries
        for entry_index, entry in enumerate(sealed_rows, 1):
            if entry.kind == "file" and (not entry.sha256 or not entry.storage):
                raise SnapshotError(
                    f"file was not assigned to a packed object: {entry.path}"
                )
            if entry.kind == 'file':
                observed_logical_bytes += entry.size
            if entry.atomic_json_control:
                if source.name == 'data_finmind' and entry.path.startswith(_FINMIND_REPORT_PREFIX):
                    _verify_finmind_report(source, entry, entries)
                observed_controls += 1
                observed_digest.update(json.dumps({'path': entry.path, 'mode': entry.mode,
                    'size': entry.size, 'sha256': entry.sha256}, sort_keys=True,
                    separators=(',', ':')).encode() + b'\n')
            if entry.partitioned_head:
                from stockagent.data_sync.partitioned_publication_heads import verify_inventory
                generation = verify_inventory(source, entry, entries, contract=partitioned_contract)
                observed_heads += 1
                observed_heads_digest.update(_canonical_json_bytes({
                    'path': entry.path, 'generation': generation, 'sha256': entry.sha256}))
            elif working_reference_verifier is not None and entry.path.endswith('.parquet.source.json'):
                working_reference_verifier(source, entry, entries, contract=partitioned_contract)
            elif (private_partitioned_heads and dataset == 'finmind-free' and entry.path.endswith('/plan.json')):
                working_heads.verify_finmind_option_checkpoint(entry, entries)
            if entry_index % 1024 == 0:
                report("verifying_complete_file_storage", phase_completed=entry_index,
                       phase_total=len(entries))
        if consumed_bills:
            _guard_openbb_requests(source, consumed_bills, entries)
            observed = sorted((p['first'], p['prior_sha256'], p['path'], p['sha256'])
                              for p in consumed_bills.values())
            metadata = {**(metadata or {}), 'openbb_completed_bill_requests_v1': json.dumps({
                'previous': previous.manifest_sha256, 'requests': len(observed),
                'sha256': hashlib.sha256(_canonical_json_bytes(observed)).hexdigest()}, sort_keys=True)}
        if retired_fx:
            _fx_verify_inventory(source, retired_fx, entries)
        if recovered_sqlite_sha256 is not None:
            image = entries.lookup('snapshot.sqlite3')
            if image is None or image.sha256 != recovered_sqlite_sha256:
                raise SnapshotError('recovered SQLite source differs from its original backup receipt')
        if joined_fingerprint:
            before['logical_bytes'] = observed_logical_bytes
        elif private_atomic_json_controls:
            # Retain the ORIGINAL portable scan_tree ABI, including its walk
            # order. A metadata-only ordered pass uses sealed sizes/targets,
            # never a second current-source observation or a weaker fingerprint.
            before['logical_bytes'] = observed_logical_bytes
            portable = hashlib.sha256()
            report("computing_portable_cohort_fingerprint", force=True,
                   phase_completed=0, phase_total=len(entries))
            for ordinal, (seal_order, seal_kind, seal_path, seal_size, seal_target) in enumerate(entries.portable_census_columns()):
                if type(seal_order) is not int or seal_order != ordinal:
                    raise SnapshotError('observed cohort lost its complete census order')
                seal_tag = {'file': 'F', 'directory': 'D', 'symlink': 'L'}[seal_kind]
                seal_extra = seal_target or ''
                portable.update(seal_tag.encode('ascii') + b'\0' + seal_path.encode('utf-8', errors='surrogateescape') + b'\0')
                portable.update(str(seal_size if seal_kind == 'file' else 0).encode('ascii')
                                + b'\0' + seal_extra.encode('utf-8', errors='surrogateescape') + b'\n')
                if (ordinal + 1) % 1024 == 0:
                    report("computing_portable_cohort_fingerprint", phase_completed=ordinal + 1,
                           phase_total=len(entries))
            report("computing_portable_cohort_fingerprint", force=True,
                   phase_completed=len(entries), phase_total=len(entries))
            before['portable_fingerprint_sha256'] = portable.hexdigest()

        if repack_exact_manifest_sha256 is not None:
            original = _iter_inventory(sync_root, previous.manifest)
            for entry, old in itertools.zip_longest(entries, original):
                if entry is None or old is None:
                    raise SnapshotError('exact repack source has a different member set')
                new_fields = (entry.path, entry.kind, entry.mode,
                    entry.size if entry.kind == 'file' else None,
                    entry.sha256 if entry.kind == 'file' else None,
                    entry.target if entry.kind == 'symlink' else None)
                old_fields = (old['path'], old['kind'], old['mode'],
                    old.get('size') if old['kind'] == 'file' else None,
                    old.get('sha256') if old['kind'] == 'file' else None,
                    old.get('target') if old['kind'] == 'symlink' else None)
                if new_fields != old_fields:
                    raise SnapshotError('exact repack source content or metadata differs from fixed release')

        def commit_inventory():
            nonlocal batch_E_growth
            report("committing_complete_inventory", force=True,
                   phase_completed=0, phase_total=len(entries))
            def inventory_progress(completed):
                report("committing_complete_inventory", phase_completed=completed, phase_total=len(entries))
            def install_inventory(temporary, digest, refs):
                relative = _object_relpath("inventories", digest, ".jsonl.gz")
                size = temporary.stat().st_size
                present = _install_immutable_object(sync_root, temporary, sync_root / relative,
                                                    expected_sha256=digest, **install_options)
                return digest, relative, size, present, refs

            options = {'progress': inventory_progress} if progress is not None else {}
            # The common unchanged publication exits before building a manifest.
            # Avoid creating a digest table for it. Metadata-only changes with
            # unchanged payload totals are counted after the no-op decision.
            options['collect'] = (
                previous is None or bool(changed_file_count)
                or before['files'] != previous.manifest['source']['files']
                or before['logical_bytes'] != previous.manifest['source']['logical_bytes']
            )
            if dataset == 'tw-paper-journal-objects' and 'paper_cas_pending_v1' in staging_rules:
                options['verify_journal_addresses'] = True
            can_stage_in_ram = bool(census_ram or (staging_admission is not None and entries.spilled))
            ram_limit_reached = False
            if can_stage_in_ram:
                ram = _encoded_inventory_stage()
                if ram is not None:
                    limit = FINMIND_ENCODED_INVENTORY_RAM_BYTES
                    if limit is None:
                        limit = _InventoryWindow(ram)
                    with tempfile.TemporaryDirectory(dir=ram, prefix='stockagent-source-inventory-') as directory:
                        temporary = Path(directory)/'inventory.gz'
                        try:
                            digest, refs = _write_publication_inventory(temporary, entries, maximum_encoded_bytes=limit, **options)
                        except _InventoryStagingLimit:
                            ram_limit_reached = True
                        except OSError as error:
                            if error.errno not in {errno.ENOSPC, errno.EDQUOT}:
                                raise
                            ram_limit_reached = True
                        else:
                            return install_inventory(temporary, digest, refs)
                    report("committing_complete_inventory", force=True,
                           phase_completed=0, phase_total=len(entries))

            temporary = staging_root/f'inventory-{uuid.uuid4().hex}.partial'
            try:
                try:
                    space = (staging_admission(staging_root, entries.serialized_rows_bound())
                             if staging_admission is not None else contextlib.nullcontext())
                    with space as batch_E_growth:
                        digest, refs = _write_publication_inventory(temporary, entries, **options)
                except CapacityDeferred as error:
                    if can_stage_in_ram and not ram_limit_reached:
                        error.details['workspace_phase'] = 'committing_complete_inventory'
                    raise
                return install_inventory(temporary, digest, refs)
            finally:
                temporary.unlink(missing_ok=True)

        if retained is None and not len(virtual_base):
            inventory_sha, inventory_relpath, inventory_bytes, inventory_already_present, refs = commit_inventory()

        if observed_cohort:
            report("verifying_observation_cohort_stability", force=True,
                   phase_completed=0, phase_total=len(entries))
            def cohort_progress(completed):
                report("verifying_observation_cohort_stability", phase_completed=completed, phase_total=len(entries))
            # Fold next-run evidence into the final authoritative generation check.
            physical_rows = generation_hints.checked_rows(entries) if generation_hints is not None else entries
            _guard_observation_cohort(source, physical_rows, selected_root,
                **({'close_links': close_links} if close_links else {}),
                **({'progress': cohort_progress} if progress is not None else {}))
            for name, original in close_links.items():
                link = entries.lookup(name)
                target = entries.lookup(Path(original).relative_to(source).as_posix())
                if (link is None or link.kind != 'symlink' or not link.target
                        or link.target != portable_close_target(source, name, original)
                        or target is None or target.kind != 'directory'):
                    raise SnapshotError('staged close link requires its original directory in this inventory')
            after = before
        else:
            report("verifying_source_stability", force=True,
                   phase_completed=0, phase_total=before["files"])
            def stability_progress(event):
                report("verifying_source_stability", phase_completed=event["files_completed"],
                       phase_total=before["files"])
            _, after = _collect_entries(
                source,
                excluded_subtrees=excluded,
                maximum_file_bytes=maximum_file_bytes,
                retain_entries=False,
                **({"progress": stability_progress} if progress is not None else {}),
                **selected_options,
            )
        if selected_root is not None and _source_stat(source.lstat())[:2] != selected_root:
            raise SnapshotError("selected snapshot source directory was replaced")
        if (
            before["stability_fingerprint_sha256"]
            != after["stability_fingerprint_sha256"]
        ):
            raise SnapshotError(
                "source tree changed while it was being packed; publish from a frozen "
                "snapshot or under the downloader's dataset lock"
            )
        # An optional producer proof binds these fully hashed source bytes to
        # the inputs used to build their derived tables. It supplements, never
        # replaces, the complete inventory and source-stability checks above.
        if source_guard is not None:
            source_guard()
        if retained is not None:
            physical_counts = {key: before[key] for key in ('files', 'directories', 'symlinks', 'logical_bytes')}
            _merge_retained_source_files(entries, before, retained)
            inventory_sha, inventory_relpath, inventory_bytes, inventory_already_present, refs = commit_inventory()
            # The merge changes only the logical inventory. Check the original
            # physical cohort again after metadata commit, plus its cold base.
            if observed_cohort:
                _guard_observation_cohort(source, retained.physical_entries, selected_root)
            else:
                _, current_physical = _collect_entries(source, excluded_subtrees=excluded, retain_entries=False)
                if current_physical['stability_fingerprint_sha256'] != before['stability_fingerprint_sha256']:
                    raise SnapshotError('physical source changed during retained-inventory commit')
            retained.check_generation()
            if source_guard is not None:
                source_guard()
        if len(virtual_base):
            # The previous fixed head and current physical source are protected
            # by the existing publication/retention locks and source fences.
            # Combine metadata only, preserving every old object reference.
            physical_counts = {key: before[key] for key in ('files', 'directories', 'symlinks', 'logical_bytes')}
            physical_total = len(entries)
            _merge_virtual_base(entries, before, virtual_base)
            if isinstance(virtual_base, _FrozenHistorySpool):
                virtual_base.close()
            inventory_sha, inventory_relpath, inventory_bytes, inventory_already_present, refs = commit_inventory()
            if observed_cohort:
                _guard_merged_observation_cohort(source, entries, selected_root, physical_total, report)
            else:
                _, current_physical = _collect_entries(source, excluded_subtrees=excluded,
                    maximum_file_bytes=maximum_file_bytes, retain_entries=False, **selected_options)
                if current_physical['stability_fingerprint_sha256'] != before['stability_fingerprint_sha256']:
                    raise SnapshotError('physical source changed during incremental inventory commit')
            if source_guard is not None:
                source_guard()
        report("source_fences_verified", force=True)

        if pending_directories:
            _flush_object_directories(pending_directories)

        # The immutable inventory is the semantic dataset identity.  Reusing
        # the previous release when it is identical prevents a no-op publish
        # from advancing the head and forcing every consumer to materialize the
        # same 100k+ files under a fresh timestamp-only snapshot ID.
        if (
            previous is not None
            # Explicit reader enrollment is a real format transition, even
            # when every payload is reused. Commit only the new manifest once
            # so ordinary scheduled runs inherit v2 thereafter.
            and previous.manifest["schema_version"] == (
                ALIAS_SNAPSHOT_SCHEMA_VERSION if alias_mode else
                CHUNKED_SNAPSHOT_SCHEMA_VERSION if file_chunk_bytes is not None
                else PACKED_SNAPSHOT_SCHEMA_VERSION)
            and previous.manifest["source"].get("selection", {}).get("included_root_files")
            == (list(included) if included is not None else None)
            and previous.manifest["source"].get("selection", {}).get("private_observation_cohort", False)
            == private_observation_cohort
            and previous.manifest["source"].get("selection", {}).get("public_cex_observation", False)
            == public_cex_observation
            and previous.manifest['source'].get('selection', {}).get('atomic_json_observation_contract')
            == ('named_stable_fd_json_v2' if private_atomic_json_controls else None)
            and previous.manifest['source'].get('selection', {}).get('partitioned_head_observation_contract')
            == partitioned_contract
            and previous.manifest['source'].get('selection', {}).get('finmind_history_anchor_sha256')
            == finmind_history_anchor_sha256
            and previous.manifest["source"].get("selection", {}).get("private_staging_file_rules", [])
            == list(staging_rules)
            and previous.manifest['source'].get('selection', {}).get('retained_source_contract')
            == ('bounded_raw_history_v1' if retained is not None else None)
            and (included is None or previous.manifest.get("metadata", {}) == dict(metadata or {}))
            and previous.manifest.get("metadata", {}).get("version_dependencies_sha256")
            == (metadata or {}).get("version_dependencies_sha256")
            and all(previous.manifest.get("metadata", {}).get(key) == (metadata or {}).get(key)
                    for key in ("catalog_publication_contract", "catalog_entry_sha256", "staged_close_links_v1"))
            and previous.manifest["archive"].get("file_chunking", "fixed-v1") == file_chunking
            and ((automatic_source_grouping and previous_layout == PATH_HASH_PACK_LAYOUT)
                 or (previous_layout == pack_layout and (pack_layout not in SOURCE_PACK_LAYOUTS
                     or previous.manifest["archive"].get("new_pack_target_bytes") == pack_target_bytes)))
            and previous.manifest["archive"].get("new_large_file_layout",
                CHUNKED_LARGE_FILE_LAYOUT if previous.manifest["schema_version"] == CHUNKED_SNAPSHOT_SCHEMA_VERSION
                else WHOLE_LARGE_FILE_LAYOUT) == large_file_layout
            and str(previous.manifest["archive"]["inventory"]["sha256"])
            == inventory_sha
        ):
            if recover_missing_base_objects:
                verify_packed_snapshot(sync_root, previous)
            # Transport does not read mutable source bytes. A no-op must not
            # retain global publication locks through external scan requests.
            publication_locks.close()
            if generation_hints is not None:
                generation_hints.finish()
            _notify_packed_publication(sync_root, dataset, defer_scan=defer_scan, retry_full=True)
            return previous

        wall_time_ns, stamp, snapshot_id = _packed_version_identity(sync_root,dataset,publisher_node,inventory_sha,
            max_clock_skew_seconds=max_clock_skew_seconds,require_objects=not recover_missing_base_objects)
        # Counts are provisional through every source fence and the no-op
        # decision. Only then may the complete set drive reference publication.
        report("counting_inventory_object_references", force=True,
               phase_completed=0, phase_total=len(entries))
        if refs is None:
            refs = _InventoryReferenceCounts()
            for entry_index, _ in enumerate(refs.observe(entries), 1):
                if entry_index % 1024 == 0:
                    report("counting_inventory_object_references", phase_completed=entry_index,
                           phase_total=len(entries))
        refs.require_complete(len(entries))
        if (refs.files, refs.logical) != (before["files"], before["logical_bytes"]):
            raise SnapshotError("inventory file totals changed before reference commitment")
        object_usage = refs.objects
        report("counting_inventory_object_references", force=True,
               phase_completed=refs.rows, phase_total=len(entries))
        unique_objects: dict[str, dict[str, Any]] = {}
        for digest, usage in object_usage.items():
            original = created_objects.get(digest) or previous_objects.get(digest)
            if original is None:
                raise SnapshotError(
                    f"inventory references an unavailable packed object: {digest}"
                )
            item = dict(original)
            stored_file_count = int(
                item.get("stored_file_count", item.get("file_count", -1))
            )
            stored_logical_bytes = int(
                item.get("stored_logical_bytes", item.get("logical_bytes", -1))
            )
            item["file_count"] = usage["file_count"]
            item["logical_bytes"] = usage["logical_bytes"]
            if item["kind"] == "pack" and (
                alias_mode or item.get("member_selection") == "subset"
                or usage["file_count"] != stored_file_count
            ):
                item["member_selection"] = "subset"
                item["stored_file_count"] = stored_file_count
                item["stored_logical_bytes"] = stored_logical_bytes
            unique_objects[digest] = item
        objects = sorted(
            unique_objects.values(),
            key=lambda item: (str(item["kind"]), str(item["sha256"])),
        )
        # Keep the declared policy even when the current release has only small
        # files (or is empty). Otherwise deleting the last large file would
        # silently reset the next scheduled batch to whole-file v1 storage.
        chunked = file_chunk_bytes is not None
        manifest: dict[str, Any] = {
            "schema_version": (ALIAS_SNAPSHOT_SCHEMA_VERSION if alias_mode else
                               CHUNKED_SNAPSHOT_SCHEMA_VERSION if chunked else PACKED_SNAPSHOT_SCHEMA_VERSION),
            "dataset": dataset,
            "snapshot_id": snapshot_id,
            "published_at": _utc_iso_from_ns(wall_time_ns),
            "hlc": stamp.to_dict(),
            "publisher": {"node_id": publisher_node},
            "source": {
                "snapshot_root_name": (previous.manifest['source']['snapshot_root_name']
                    if repack_exact_manifest_sha256 is not None else source.name),
                "excluded_subtrees": list(excluded),
                "selection": {
                    "maximum_file_bytes": maximum_file_bytes,
                    "symlinks": "included" if included is None else "excluded",
                    **({"included_root_files": list(included)} if included is not None else {}),
                    **({"private_observation_cohort": True,
                        "consistency": "fixed_observed_files_not_atomic_workspace",
                        "frozen_control_files": sorted(file_overrides or {})}
                       if private_observation_cohort else {}),
                    **({"public_cex_observation": True,
                        "consistency": "fixed_observed_files_not_atomic_workspace",
                        "frozen_control_files": sorted(file_overrides or {}),
                        "legacy_uncommitted_files_excluded": previous_cex_staging}
                       if public_cex_observation else {}),
                    **({'atomic_json_observation_contract': 'named_stable_fd_json_v2',
                        'atomic_json_observed_files': observed_controls,
                        'atomic_json_observations_sha256': observed_digest.hexdigest()}
                       if private_atomic_json_controls else {}),
                    **({'partitioned_head_observation_contract': partitioned_contract,
                        'partitioned_heads_observed_files': observed_heads,
                        'partitioned_head_observations_sha256': observed_heads_digest.hexdigest()}
                       if partitioned_contract is not None else {}),
                    **({'finmind_history_anchor_sha256': finmind_history_anchor_sha256} if frozen_prefixes else {}),
                    **({"private_staging_file_rules": list(staging_rules)} if staging_rules and not public_cex_observation else {}),
                    **({'retained_source_contract': 'bounded_raw_history_v1',
                        'retained_source_base': {
                            'dataset': retained_source_files.release.manifest['dataset'],
                            'snapshot_id': retained_source_files.release.manifest['snapshot_id'],
                            'manifest_sha256': retained_source_files.release.manifest_sha256,
                            'names_sha256': hashlib.sha256(_canonical_json_bytes(
                                sorted(retained_source_files.names))).hexdigest(),
                            'files': len(retained.entries)},
                        'physical_workspace_counts': physical_counts}
                       if retained is not None else {}),
                    **({'incremental_base_union_contract': 'immutable_inventory_append_only_v1',
                        'incremental_base': {'dataset': dataset,
                            'snapshot_id': previous.manifest['snapshot_id'],
                            'manifest_sha256': previous.manifest_sha256,
                            'retained_members': len(virtual_base)},
                        'physical_workspace_counts': physical_counts}
                       if len(virtual_base) else {}),
                },
                **{
                    key: value
                    for key, value in before.items()
                    if key != "stability_fingerprint_sha256"
                },
            },
            "archive": {
                "format": (ALIAS_ARCHIVE_FORMAT if alias_mode else
                           CHUNKED_ARCHIVE_FORMAT if chunked else PACKED_ARCHIVE_FORMAT),
                **({"alias_policy": "incremental-shared-v1"} if alias_mode else {}),
                "inventory": {
                    "bytes": inventory_bytes,
                    "format": INVENTORY_FORMAT,
                    "relpath": inventory_relpath.as_posix(),
                    "sha256": inventory_sha,
                },
                "loose_file_threshold_bytes": loose_file_threshold_bytes,
                **({"file_chunk_bytes": file_chunk_bytes} if chunked else {}),
                **({"file_chunking": file_chunking} if chunked else {}),
                **({"new_large_file_layout": large_file_layout}
                   if chunked and large_file_layout == WHOLE_LARGE_FILE_LAYOUT else {}),
                "pack_buckets": pack_buckets,
                **({"new_pack_layout": pack_layout, "new_pack_target_bytes": pack_target_bytes}
                   if pack_layout in SOURCE_PACK_LAYOUTS else {}),
                "compression": "deflate-or-store-by-extension",
                "compression_level": compression_level,
                "objects": objects,
                "object_count": len(objects),
                "stored_bytes": sum(int(item["bytes"]) for item in objects)
                + inventory_bytes,
                "base_snapshot_id": (
                    previous.manifest["snapshot_id"] if previous else None
                ),
                **({"base_missing_objects_repacked_from_current_source": missing_base_objects}
                   if missing_base_objects else {}),
                "reused_files": reused_files,
                "changed_files": changed_file_count,
                **({'unchanged_files_repacked': relocated_members} if relocated_members else {}),
                **({'verified_append_prefix_bytes': reused_prefix_bytes} if reused_prefix_bytes else {}),
                **({'daily_source_delta': {'contract': 'stockagent.published_working_delta.v1',
                    'base_manifest_sha256': expected_incremental_base[1],
                    'changed_file_logical_bytes': changed_file_bytes}}
                   if expected_incremental_base is not None else {}),
                **({'producer_seal_reuse': {'files': source_seals.reused_members,
                                           'logical_bytes': source_seals.reused_bytes}}
                   if source_seals is not None and source_seals.reused_members else {}),
                "new_object_count": len(newly_installed_hashes)
                + (0 if inventory_already_present else 1),
                "new_stored_bytes": sum(
                    int(created_objects[digest]["bytes"])
                    for digest in newly_installed_hashes
                )
                + (0 if inventory_already_present else inventory_bytes),
            },
            "metadata": dict(sorted((metadata or {}).items())),
        }
        if git_state := _git_state(repo_root):
            manifest["git"] = git_state
        manifest_relpath = PurePosixPath("manifests") / dataset / f"{snapshot_id}.json"
        manifest_path = sync_root.joinpath(*manifest_relpath.parts)
        _ensure_shared_packed_directory(sync_root, manifest_path.parent)
        manifest_sha = write_immutable_json(manifest_path, manifest)
        if recover_missing_base_objects:
            # Recovery must independently verify every selected object and
            # member BEFORE replacing this node's head, including intact
            # objects reused from the damaged release. Fail closed on any
            # checksum mismatch; do not overwrite corrupted existing bytes.
            verify_packed_snapshot(sync_root, ResolvedSnapshot(
                manifest=manifest, manifest_path=manifest_path,
                manifest_sha256=manifest_sha,
                head_path=sync_root / "heads" / dataset / f"{publisher_node}.json"))
        head = {
            "schema_version": PACKED_HEAD_SCHEMA_VERSION,
            "dataset": dataset,
            "node_id": publisher_node,
            "snapshot_id": snapshot_id,
            "hlc": stamp.to_dict(),
            "updated_at": _utc_iso_from_ns(wall_time_ns),
            "manifest_relpath": manifest_relpath.as_posix(),
            "manifest_sha256": manifest_sha,
        }
        head_path = sync_root / "heads" / dataset / f"{publisher_node}.json"
        _ensure_shared_packed_directory(sync_root, head_path.parent)
        # Immutable objects and their manifest may be staged off the
        # activity gate. Rejoin before archiving. The source and pin
        # fences must still be checked after archival, just before replace.
        if before_head is not None:
            before_head()
        archived_head = _archive_d_primary_head(sync_root, head_path)
        if selected_root is not None and _source_stat(source.lstat())[:2] != selected_root:
            raise SnapshotError("selected snapshot source directory was replaced before commit")
        if source_guard is not None:
            source_guard()
        if consumed_bills:
            _guard_openbb_requests(source, consumed_bills)
        if retired_fx:
            _fx_pin_guard()
        atomic_write_json(head_path, head)
        published = ResolvedSnapshot(
            manifest=manifest,
            manifest_path=manifest_path,
            manifest_sha256=manifest_sha,
            head_path=head_path,
        )
        scan_paths = tuple(
            str(created_objects[digest]["relpath"])
            for digest in sorted(newly_installed_hashes)
        ) + (() if inventory_already_present else (inventory_relpath.as_posix(),))
        if archived_head is not None:
            scan_paths += (archived_head,)
    if generation_hints is not None:
        generation_hints.finish()
    _notify_packed_publication(sync_root, dataset, new_object_paths=scan_paths,
                               new_manifest_paths=(manifest_relpath.as_posix(),), defer_scan=defer_scan)
    return published


def _notify_packed_publication(
    sync_root: Path, dataset: str, *, new_object_paths: tuple[str, ...] = (),
    new_manifest_paths: tuple[str, ...] | None = None,
    defer_scan: bool = False, retry_full: bool = False,
) -> None:
    from stockagent.data_sync.syncthing_scan import queue_after_publish, scan_after_publish
    from stockagent.data_sync.cold_tiers import enqueue

    # Physical tiering is an independently scheduled consumer of immutable
    # objects. Only a private local Penguin enrollment enables this metadata
    # intent; publication never compresses or rewrites a historical object.
    enqueue(sync_root, dataset, new_object_paths)

    if defer_scan:
        # The caller can release its source lease only after this durable
        # notification and the unique commit receipt have both succeeded.
        if not queue_after_publish(sync_root, dataset, new_object_paths=new_object_paths,
                                   **({"new_manifest_paths": new_manifest_paths} if new_manifest_paths else {})):
            raise SnapshotError("publication committed but durable scan intent was not queued")
    else:
        acknowledged = scan_after_publish(
            sync_root, dataset, new_object_paths=new_object_paths, retry_full=retry_full,
            **({"new_manifest_paths": new_manifest_paths} if new_manifest_paths else {}),
        )
        if not acknowledged and (sync_root / ".local-state/scan-pending" / f"{dataset}.json").exists():
            raise SnapshotError("publication committed but a newer scan notification remains pending")


def _load_inventory(
    sync_root: Path, manifest: Mapping[str, Any]
) -> list[dict[str, Any]]:
    return list(_iter_inventory(sync_root, manifest))


def _iter_inventory(sync_root: Path, manifest: Mapping[str, Any]):
    descriptor = manifest["archive"]["inventory"]
    path = _read_object_path(sync_root, str(descriptor["relpath"]), "inventory relpath")
    expected_sha = _validate_hash(descriptor["sha256"], "inventory SHA-256")
    authority = Path('/srv/stockagent-packed')
    native = (sync_root in {authority, authority / '.local-state/private-history'}
              and (authority / '.stockagent-d-primary').is_file()
              and int(descriptor['bytes']) >= 8 * 1024**2)
    size = int(descriptor['bytes'])
    if 0 <= size <= 1024**2:
        # Authenticate before yielding even the first row. Decode those exact
        # bytes without reopening the HDD/SSD name for the gzip pass.
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, 'rb') as stream:
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode) or before.st_size != size:
                raise SnapshotError(f"inventory size or type mismatch: {path}")
            raw = stream.read(size + 1)
            if (len(raw) != size or hashlib.sha256(raw).hexdigest() != expected_sha
                    or _source_stat(before) != _source_stat(os.fstat(fd))
                    or _source_stat(before) != _source_stat(path.lstat())):
                raise SnapshotError(f"inventory checksum mismatch: {path}")
        source = io.BytesIO(raw)
    elif native:
        source = _native_pack_source(path, {'bytes': size, 'sha256': expected_sha}, enabled=True)
    else:
        if sha256_file(path) != expected_sha:
            raise SnapshotError(f"inventory checksum mismatch: {path}")
        source = contextlib.nullcontext(path)
    previous_path = ""
    try:
        with source as compressed, gzip.open(compressed, mode="rt", encoding="utf-8") as stream:
            for line_number, line in enumerate(stream, start=1):
                row = json.loads(line)
                if not isinstance(row, dict):
                    raise SnapshotError(f"inventory row {line_number} is not an object")
                relative = str(row.get("path", ""))
                parts = relative.split("/")
                if not all(parts) or "." in parts or ".." in parts:
                    # Retain legacy normalization and the same unsafe-path
                    # rejection. Canonical rows keep their original string.
                    relative = _safe_relative_path(relative, f"inventory row {line_number} path").as_posix()
                if relative <= previous_path:
                    raise SnapshotError("inventory paths are duplicated or not sorted")
                previous_path = relative
                row["path"] = relative
                yield row
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SnapshotError(f"cannot read packed inventory {path}: {exc}") from exc


def _inventory_memory_policy(manifest):
    """Admit a read-only inventory from current node/ancestor headroom.

    This changes only a disposable index. It neither skips source/object
    checks nor caches a recovery proof. Keep the portable spill fallback when
    observation is missing or another process consumes the admitted memory.
    """
    count = sum(int(manifest['source'][key]) for key in ('files', 'directories', 'symlinks'))
    reserve = 4 * min(MAX_NATIVE_PACK_BUFFER_BYTES,
        max((int(item['bytes']) for item in manifest['archive']['objects']
             if item['kind'] == 'pack'), default=0)) + 512 * 1024**2
    estimate = count * 4096 + int(manifest['archive']['inventory']['bytes']) * 32
    def headroom():
        try:
            from stockagent.remote_build import observe_node
            available = observe_node(Path('/var/tmp'), Path('/var/tmp'))['limits']['memory_headroom_bytes']
            return available if type(available) is int and available >= 0 else 0
        except (ImportError, OSError, ValueError, KeyError, TypeError):
            return 0
    if headroom() < estimate + reserve:
        return METADATA_MEMORY_ROWS, None
    return max(METADATA_MEMORY_ROWS, count + 1), lambda: headroom() >= reserve + 64 * 1024**2


def _retained_inventory_entry(row):
    return _SourceEntry(path=row['path'],kind=row['kind'],mode=row['mode'],size=row.get('size',0),
                        target=row.get('target'),sha256=row.get('sha256'),storage=row.get('storage'),
                        virtual_base_member=True)


class _DensePreviousInventory:
    """Ordered, immutable scratch for routing after a dense private refresh.

    The original full validation and ordering checks run before exposing any hints.
    Charge the frames to the existing previous-inventory allowance. Only one decoded
    batch per active iterator is needed and a stopped partial comparison can close.
    """
    spilled=True
    def __init__(self,budget,*,elastic=False):
        if type(budget) is not int or budget<=0:raise ValueError('invalid inventory budget')
        self._growth = _InventoryWindow() if elastic else None
        try:
            from msgspec import json as codec
        except ImportError:
            codec = None
        self._codec = codec
        self.budget=budget;self.pages=[];self.allocated=self.count=0
        self.previous='';self.reading=self.closed=False
    def __enter__(self):return self
    def __exit__(self,*_):self.close()
    def close(self):
        self.pages.clear()
        self.closed=True
    def __len__(self):return self.count
    def extend(self,rows):
        # The full validator feeds batches of at most 8192 rows, each sorted strictly by path.
        if self.closed or self.reading:raise ValueError('not collecting')
        if not isinstance(rows,list) or len(rows)>8192:raise ValueError('unexpected batch size')
        if not rows:return
        last=self.previous
        for row in rows:
            path=row['path']
            if type(path) is not str or path<=last:raise ValueError('invalid previous order')
            last=path
        try:
            usefast=self._codec is not None
            data=self._codec.encode(rows) if usefast else None
        except (TypeError,ValueError,OverflowError,UnicodeError):
            usefast=False
        if not usefast:
            data=json.dumps(rows,ensure_ascii=True,separators=(',',':'),allow_nan=False).encode('ascii')
        encoded=zlib.compress(data,1)
        charge=len(encoded)+512
        if self._growth is not None:
            self._growth.consume(charge)
        elif self.allocated+charge>self.budget:
            raise _InventoryStagingLimit('dense previous inventory exceeds its admitted RAM staging size')
        self.pages.append((len(rows),len(data),hashlib.sha256(data).digest(),usefast,encoded))
        self.allocated+=charge;self.count+=len(rows);self.previous=last
    def __iter__(self):
        if self.closed:raise ValueError('closed')
        self.reading=True
        total=0
        for count,size,sha,quick,frame in self.pages:
            d=zlib.decompressobj()
            data=d.decompress(frame,size+1)
            if not d.eof or d.unused_data or d.unconsumed_tail or len(data)!=size or hashlib.sha256(data).digest()!=sha:
                raise ValueError('previous inventory frame identity')
            group=self._codec.decode(data) if quick else json.loads(data)
            if len(group)!=count:raise ValueError('previous inventory frame length')
            total+=count
            yield from group
        if total!=self.count:raise ValueError('previous inventory not complete')
    @contextlib.contextmanager
    def ordered_file_hints(self):
        if self.closed:raise ValueError('closed')
        with contextlib.closing(iter(self)) as source:
            files=(r for r in source if r['kind']=='file')
            current=next(files,None);previous=''
            def lookup(path):
                nonlocal previous,current
                if path<=previous:raise ValueError('ordered hint requests must be strictly increasing')
                previous=path
                while current is not None and current['path']<path:current=next(files,None)
                if current is not None and current['path']==path:
                    row=current;current=next(files,None);return row
                return None
            yield lookup
    def take_file_hint(self,*_):raise ValueError('only for dense prior publication')


class _FrozenHistorySpool:
    """The frozen side of the inventory only needs one ordered read."""

    def __init__(self, stream, limit, *, tmpfs=None):
        self._stream, self._limit = stream, limit
        self._growth = _InventoryWindow(tmpfs) if tmpfs is not None else None
        self._encoder = zlib.compressobj(level=1, wbits=31)
        self._count = 0

    def _write(self, payload):
        if not payload:
            return
        if self._growth is not None:
            self._growth.consume(len(payload))
        elif len(payload) + self._stream.tell() > self._limit:
            raise _InventoryStagingLimit('frozen inventory exceeds its admitted RAM staging size')
        try:
            if self._stream.write(payload) != len(payload):
                raise OSError('short transient frozen inventory write')
        except OSError as error:
            if error.errno in {errno.ENOSPC, errno.EDQUOT}:
                raise _InventoryStagingLimit('frozen inventory RAM staging became full') from error
            raise

    def extend(self, rows):
        for row in rows:
            data = json.dumps(_entry_record(row), separators=(',', ':')).encode('utf-8')
            self._write(self._encoder.compress(data + b'\n'))
            self._count += 1

    def __len__(self):
        return self._count

    def __iter__(self):
        self._write(self._encoder.flush())
        self._stream.seek(0)
        with gzip.GzipFile(fileobj=self._stream) as stream:
            for row in stream:
                yield _entry_from_record(json.loads(row))

    def close(self):
        self._stream.close()


def _index_frozen_previous(manifest, rows, current, retained, prefixes, *, live=None):
    """Validate one full ordered stream and record each previous path once."""
    roots = frozenset(prefixes)
    children = tuple(prefix+'/' for prefix in prefixes)
    batch = []
    missing = []
    mismatch = None
    entry = next(live, None) if live is not None else None

    def route(row):
        nonlocal entry, mismatch
        name = row['path']
        if name in roots or name.startswith(children):
            batch.append(_retained_inventory_entry(row))
            if len(batch) == 8192:
                retained.extend(batch)
                batch.clear()
            return False
        if live is not None:
            while entry is not None and entry[0] < name:
                entry = next(live, None)
            if entry is None or entry[0] != name:
                if len(missing) < 3:
                    missing.append((name, row['kind']))
            elif entry[1] != row['kind'] and mismatch is None:
                mismatch = name
        return True

    _validate_and_index_inventory(manifest, rows, current, select=route)
    retained.extend(batch)
    # A corrupt final row or count must still abort before any routing.
    if mismatch is not None:
        raise SnapshotError('incremental workspace changes a previous path type: ' + mismatch)
    return missing


def _validate_and_index_inventory(manifest, values, index, *, select=None):
    pending = []

    def indexed_values():
        for row in values:
            if select is None or select(row):
                pending.append(row)
                if len(pending) == 8192:
                    index.extend(pending)
                    pending.clear()
            yield row

    _validate_inventory(manifest, indexed_values(), retain_object_members=False)
    index.extend(pending)


@contextlib.contextmanager
def _open_inventory(sync_root: Path, manifest: Mapping[str, Any], *, progress=None,
                    adaptive_memory=False, validate=False, select=None):
    """Build one bounded index, optionally validating the incoming stream.

    Fusing validation with ingestion avoids reading and decoding every spilled
    SQLite row a second time. The original validator still consumes every row
    and checks aggregate counts before the index is exposed to its caller.
    """
    if type(validate) is not bool:
        raise SnapshotError('inventory validation must be an explicit boolean')
    if select is not None and (not validate or not callable(select)):
        raise SnapshotError('partial inventory indexing requires complete fixed-release validation')
    limit, guard = (_inventory_memory_policy(manifest) if adaptive_memory
                    else (METADATA_MEMORY_ROWS, None))
    total = sum(int(manifest['source'][key]) for key in ('files', 'directories', 'symlinks'))
    with MetadataRows(lambda row: row, lambda row: row, memory_rows=limit, memory_guard=guard) as rows:
        def report(completed):
            if progress is not None:
                progress({'stage': 'load-packed-inventory', 'completed_items': completed,
                          'total_items': total, 'completed_bytes': None, 'total_bytes': None,
                          'metadata_spilled': rows.spilled, 'acceptance': False})
        report(0)
        def values():
            for number, row in enumerate(_iter_inventory(sync_root, manifest), 1):
                yield row
                if progress is not None and number % 8192 == 0:
                    report(number)
        if validate:
            _validate_and_index_inventory(manifest, values(), rows, select=select)
            if progress is not None:
                progress({'stage': 'validate-packed-inventory', 'completed_items': total,
                          'total_items': total, 'completed_bytes': None, 'total_bytes': None,
                          'acceptance': False})
        else:
            rows.extend(values())
        report(total if select is not None else len(rows))
        yield rows


def _validate_inventory(
    manifest: Mapping[str, Any], entries: Iterable[dict[str, Any]], *,
    retain_object_members: bool = True,
    progress=None,
) -> dict[str, Any]:
    if manifest.get('schema_version') == 4:
        from stockagent.data_sync.packed_sqlite_delta import validate_inventory
        return validate_inventory(manifest, entries)
    if manifest.get('schema_version') == ALIAS_SNAPSHOT_SCHEMA_VERSION:
        from stockagent.data_sync.packed_alias_v3 import validate_inventory
        return validate_inventory(manifest, entries, retain_object_members=retain_object_members, progress=progress)
    object_by_hash = {
        str(item["sha256"]): item for item in manifest["archive"]["objects"]
    }
    counts = {"files": 0, "directories": 0, "symlinks": 0, "logical_bytes": 0}
    keep_members = retain_object_members and not isinstance(entries, MetadataRows)
    object_members: dict[str, Any] = {digest: [] for digest in object_by_hash} if keep_members else {}
    member_counts = dict.fromkeys(object_by_hash, 0)
    object_logical_bytes = dict.fromkeys(object_by_hash, 0)
    chunk_objects, direct_blob_objects = set(), set()
    chunked_files = chunked_logical_bytes = 0
    expected = manifest["source"]
    selection = expected.get("selection", {})
    if not isinstance(selection, Mapping):
        raise SnapshotError("invalid snapshot source selection")
    staging_rules = ()
    if "private_staging_file_rules" in selection:
        staging_rules = _normalize_private_staging_rules(selection["private_staging_file_rules"])
        if (selection.get("private_observation_cohort") is not True
                or list(staging_rules) != selection["private_staging_file_rules"]):
            raise SnapshotError("inventory differs from its private writer staging boundary")
    included = None
    included_paths = []
    if "included_root_files" in selection:
        if not isinstance(selection["included_root_files"], list):
            raise SnapshotError("included root file inventory requires a list")
        included = _normalize_included_root_files(selection["included_root_files"])
        if (list(included) != selection["included_root_files"]
                or selection.get("symlinks") != "excluded"
                or selection.get("maximum_file_bytes") is not None or expected.get("excluded_subtrees")):
            raise SnapshotError("inventory differs from its explicit root-file selection")
    total = sum(int(expected[key]) for key in ('files', 'directories', 'symlinks'))
    for number, row in enumerate(entries, 1):
        if progress is not None and number % 8192 == 0:
            progress({'stage': 'validate-packed-inventory', 'completed_items': number,
                      'total_items': total, 'completed_bytes': None, 'total_bytes': None,
                      'acceptance': False})
        kind = row.get("kind")
        if staging_rules and kind != "directory" and _is_private_writer_staging(row["path"], staging_rules):
            raise SnapshotError("inventory differs from its private writer staging boundary")
        if included is not None:
            if kind != "file" or len(included_paths) >= len(included):
                raise SnapshotError("inventory differs from its explicit root-file selection")
            included_paths.append(row["path"])
        mode = int(row.get("mode", -1))
        if not 0 <= mode <= 0o7777:
            raise SnapshotError(f"invalid mode for inventory path {row['path']}")
        if kind == "directory":
            counts["directories"] += 1
            continue
        if kind == "symlink":
            target = str(row.get("target", ""))
            _validate_symlink_target(str(row["path"]), target)
            counts["symlinks"] += 1
            continue
        if kind != "file":
            raise SnapshotError(f"invalid inventory kind for {row['path']}: {kind!r}")
        size = int(row.get("size", -1))
        digest = _validate_hash(row.get("sha256"), "file SHA-256")
        storage = row.get("storage")
        if size < 0 or not isinstance(storage, Mapping):
            raise SnapshotError(f"invalid file inventory row for {row['path']}")
        storage_kind = storage.get("kind")
        if storage_kind == "pack" and storage.get("member") != row["path"]:
            raise SnapshotError(f"pack member/path mismatch for {row['path']}")
        if storage_kind not in {"pack", "blob", "chunks"}:
            raise SnapshotError(f"invalid storage kind for {row['path']}")
        if storage_kind == "chunks" and manifest["schema_version"] != CHUNKED_SNAPSHOT_SCHEMA_VERSION:
            raise SnapshotError("chunked files require the v2 archive contract")
        if storage_kind == "chunks":
            chunked_files += 1
            chunked_logical_bytes += size
        seen = set()
        for object_sha, count in _storage_extents(storage, size):
            if object_sha not in object_by_hash:
                raise SnapshotError(f"inventory references an unknown object: {object_sha}")
            item = object_by_hash[object_sha]
            if item["kind"] != ("blob" if storage_kind == "chunks" else storage_kind):
                raise SnapshotError(f"inventory/object kind mismatch for {row['path']}")
            if storage_kind == "blob" and digest != object_sha:
                raise SnapshotError(f"blob/file checksum mismatch for {row['path']}")
            if storage_kind in {"blob", "chunks"} and count != item["bytes"]:
                raise SnapshotError(f"blob extent size mismatch for {row['path']}")
            if storage_kind == "chunks":
                chunk_objects.add(object_sha)
            elif storage_kind == "blob":
                direct_blob_objects.add(object_sha)
            if object_sha not in seen:
                member_counts[object_sha] += 1
                if keep_members:
                    object_members[object_sha].append(str(row["path"]))
                seen.add(object_sha)
            object_logical_bytes[object_sha] += count
        counts["files"] += 1
        counts["logical_bytes"] += size
        row["sha256"] = digest
    if included is not None and sorted(included_paths) != list(included):
        raise SnapshotError("inventory differs from its explicit root-file selection")
    for key, value in counts.items():
        if int(expected.get(key, -1)) != value:
            raise SnapshotError(
                f"inventory {key} mismatch: expected {expected.get(key)}, got {value}"
            )
    for digest, item in object_by_hash.items():
        members = member_counts[digest]
        if members != int(item["file_count"]):
            raise SnapshotError(f"object file count mismatch: {digest}")
        if object_logical_bytes[digest] != int(item["logical_bytes"]):
            raise SnapshotError(f"object logical byte count mismatch: {digest}")
        if item.get("member_selection") == "subset":
            stored_file_count = int(item.get("stored_file_count", -1))
            if item["kind"] != "pack" or not members <= stored_file_count:
                raise SnapshotError(f"invalid subset pack descriptor: {digest}")
        if item["kind"] == "blob" and not members:
            raise SnapshotError(f"blob object has no inventory references: {digest}")
    if retain_object_members and isinstance(entries, MetadataRows):
        def paths_for_object(digest):
            return entries.object_paths(digest)
        object_members = {digest: paths_for_object(digest) for digest, item in object_by_hash.items()
                          if item["kind"] == "pack"}
    if progress is not None:
        progress({'stage': 'validate-packed-inventory', 'completed_items': total,
                  'total_items': total, 'completed_bytes': None, 'total_bytes': None,
                  'acceptance': False})
    return {"counts": counts, "object_members": object_members,
            "chunked_files": chunked_files, "chunked_logical_bytes": chunked_logical_bytes,
            "chunk_only_objects": chunk_objects - direct_blob_objects}


# Keep one context-owned pack with observed host AND ancestor headroom of
# 4x its bytes plus 512 MiB. The current derivative-tick release has 32 packs
# around 1.9 GB; their previous 1 GiB memory bound forced extra SSD writes.
# One fixed 1,912,555,133-byte / 65,901-member pack's complete SHA/CRC/member
# parity ABBA measured 46.24s via SSD versus 31.82s in memory (1.45x).
# This is transient RAM, never another raw tree or a cached acceptance proof.
MAX_NATIVE_PACK_BUFFER_BYTES = 2 * 1024**3


def _native_pack_buffer_allowed(path: Path, count: int) -> bool:
    """Use observed host AND visible ancestor cgroup headroom, or keep streaming.

    The allowance covers native read buffers, BytesIO growth and the decoder;
    only one pack is retained. Missing capacity/dependency metadata is not RAM.
    """
    if not 1024**2 < count <= MAX_NATIVE_PACK_BUFFER_BYTES:
        return False
    try:
        from stockagent.remote_build import observe_node
        available = observe_node(path.parent, path.parent)['limits']['memory_headroom_bytes']
        return type(available) is int and available >= 4 * count + 512 * 1024**2
    except (ImportError, OSError, ValueError, KeyError, TypeError):
        return False


@contextlib.contextmanager
def _mounted_immutable_pack_reader(path: Path, expected_bytes: int):
    root = next((root for root in _NATIVE_IMMUTABLE_ROOTS
                 if any(path.is_relative_to(root/'objects'/kind) for kind in ('packs','inventories'))), None)
    if root is None or path.is_symlink() or path.resolve(strict=True) != path:
        raise SnapshotError('mounted pack fallback requires the original immutable D object')
    _check_native_pack_read_authority(root)
    before = path.lstat()
    with os.fdopen(os.open(path, os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC), 'rb') as stream:
        opened = os.fstat(stream.fileno())
        if (not stat.S_ISREG(opened.st_mode) or opened.st_size != expected_bytes
                or _source_stat(before) != _source_stat(opened) or before.st_nlink != opened.st_nlink):
            raise SnapshotError('mounted pack fallback changed before read')
        yield stream
        after = os.fstat(stream.fileno())
        current = path.lstat()
        if (any(_source_stat(info) != _source_stat(opened) or info.st_nlink != opened.st_nlink
                for info in (after,current)) or path.resolve(strict=True) != path):
            raise SnapshotError('mounted pack fallback changed during read')
        _check_native_pack_read_authority(root)


@contextlib.contextmanager
def _immutable_pack_stream(path: Path, expected_bytes: int):
    from stockagent.data_sync.windows_cold_io import _NO_INTEROP_MESSAGE, binary_reader

    with contextlib.ExitStack() as stack:
        try:
            source = stack.enter_context(binary_reader(path, expected_bytes=expected_bytes))
        except SnapshotError as error:
            if str(error) != _NO_INTEROP_MESSAGE:
                raise
            source = stack.enter_context(_mounted_immutable_pack_reader(path, expected_bytes))
        yield source


@contextlib.contextmanager
def _native_pack_scratch(path, expected_bytes, *, enabled):
    """Hold the original E write lease until anonymous decode scratch closes."""
    if not enabled:
        yield None
        return
    from stockagent.data_sync import workspace_volume
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
    from stockagent.data_sync.windows_cold_io import _NO_INTEROP_MESSAGE, admit_workspace, WorkspaceCapacityDeferred

    enrolled = workspace_volume.ENROLLMENT.exists() or workspace_volume.ENROLLMENT.is_symlink()
    scratch_root = Path('/var/lib')
    required = expected_bytes + 32 * 1024**3
    if not enrolled and shutil.disk_usage(scratch_root).free < required:
        yield None
        return
    with contextlib.ExitStack() as lease:
        try:
            if enrolled:
                scratch_root = workspace_volume.path('verify', create=True)
                key = hashlib.sha256(f'packed-readback\0{path}'.encode()).hexdigest()
                lease.enter_context(workspace_volume.reserve_write(expected_bytes, key=key, timeout_seconds=0.25))
            else:
                admit_workspace(scratch_root, required)
        except CapacityDeferred as error:
            if error.details['reason'] not in {'filesystem_headroom_exhausted',
                    'source_workspace_backing_headroom_exhausted', 'namespace_lock_busy'}:
                raise
            yield None
            return
        except WorkspaceCapacityDeferred:
            yield None
            return
        except SnapshotError as error:
            if str(error) != _NO_INTEROP_MESSAGE:
                raise
            yield None
            return
        with tempfile.TemporaryFile(dir=scratch_root) as scratch:
            yield scratch


@contextlib.contextmanager
def _native_pack_source(path: Path, item: Mapping[str, Any], *, enabled: bool,
                        prefer_memory: bool = True, allow_disk_scratch: bool = True):
    """Read one fully verified immutable pack with bounded optional staging.

    Only the guarded canonical-D callers enable this adapter. Every byte is
    hashed against its object ID before ZIP access; no tree/current/lease is
    hydrated. Small packs may use bounded memory; when SSD reserve is not
    available, verify the complete D object before portable ZIP seeks instead.
    Anonymous scratch is removed when this read context closes.
    """
    if type(prefer_memory) is not bool:
        raise SnapshotError("pack read preference requires an explicit boolean")
    if not enabled:
        yield path
        return
    from stockagent.data_sync.packed_object_placement import is_archive_path
    if is_archive_path(path):
        # An E archive is already on the fast filesystem. Hash/fence it in
        # place, rather than copying it to another E scratch file to seek it.
        before = path.lstat()
        stable = lambda value: (_source_stat(value), value.st_mode, value.st_nlink)
        if (not stat.S_ISREG(before.st_mode) or before.st_size != int(item['bytes'])
                or sha256_file(path) != item['sha256'] or stable(path.lstat()) != stable(before)):
            raise SnapshotError('placed pack checksum or generation differs')
        yield path
        if stable(path.lstat()) != stable(before):
            raise SnapshotError('placed pack changed during decoding')
        return
    from stockagent.data_sync.windows_cold_io import _NO_INTEROP_MESSAGE, hash_file
    before = path.lstat()
    expected_bytes = int(item["bytes"])
    if (not stat.S_ISREG(before.st_mode) or path.is_symlink() or before.st_size != expected_bytes):
        raise SnapshotError("native pack input is redirected or its size changed")
    fingerprint = (_source_stat(before), before.st_nlink)
    # Complete recovery of a real 876 kB / 67-member legacy pack measured
    # medians of 0.888s in memory, 1.078s via DrvFs ZIP seeks, and 3.093s via
    # native SSD scratch. Keep this choice bounded to one MiB / 128 members;
    # unknown counts, larger packs and larger stored subsets stay native.
    # See docs/vastai1t_storage_cleanup_2026-10-06.md for the interleaved runs.
    stored_members = int(item.get('stored_file_count', item.get('file_count', 129)))
    if prefer_memory and expected_bytes <= 1024**2 and 1 <= stored_members <= 128:
        with path.open('rb') as source:
            payload = source.read(expected_bytes + 1)
        if (len(payload) != expected_bytes or hashlib.sha256(payload).hexdigest() != item['sha256']
                or (_source_stat(path.lstat()), path.lstat().st_nlink) != fingerprint):
            raise SnapshotError('native pack checksum or immutable source signature differs')
        with io.BytesIO(payload) as source:
            yield source
        if (_source_stat(path.lstat()), path.lstat().st_nlink) != fingerprint:
            raise SnapshotError('native pack changed during reconstruction')
        return
    if prefer_memory and _native_pack_buffer_allowed(path, expected_bytes):
        # A real 73 MiB / 405-original pack measured 5.94 -> 3.00 seconds in
        # complete SHA/size reconstruction ABBA on the shared penguin host.
        # Native sequential I/O avoids low-SSD fallback's repeated DrvFS ZIP
        # seeks. This is bounded transient RAM, never C staging or a cache.
        with io.BytesIO() as buffer:
            digest, total = hashlib.sha256(), 0
            with _immutable_pack_stream(path, expected_bytes) as source:
                while block := source.read(8 * 1024**2):
                    total += len(block)
                    if total > expected_bytes:
                        raise SnapshotError('native pack changed while reading')
                    digest.update(block)
                    buffer.write(block)
            # Native child exit, EOF and source identity must pass BEFORE
            # exposing even an apparently valid buffer to a ZIP consumer.
            if (total != expected_bytes or digest.hexdigest() != item['sha256']
                    or (_source_stat(path.lstat()), path.lstat().st_nlink) != fingerprint):
                raise SnapshotError('native pack checksum or immutable source signature differs')
            buffer.seek(0)
            yield buffer
            if (_source_stat(path.lstat()), path.lstat().st_nlink) != fingerprint:
                raise SnapshotError('native pack changed during reconstruction')
        return
    with _native_pack_scratch(path, expected_bytes, enabled=allow_disk_scratch) as scratch:
        if scratch is None:
            # On pressure verify all bytes first, then seek directly on D.
            try:
                digest = hash_file(path)
            except SnapshotError as error:
                if str(error) != _NO_INTEROP_MESSAGE:
                    raise
                with _mounted_immutable_pack_reader(path, expected_bytes) as source:
                    digest = hashlib.file_digest(source, 'sha256').hexdigest()
            source = path
        else:
            sha, total = hashlib.sha256(), 0
            with _immutable_pack_stream(path, expected_bytes) as native:
                while block := native.read(8 * 1024 * 1024):
                    total += len(block)
                    if total > expected_bytes:
                        raise SnapshotError("native pack changed while reading")
                    sha.update(block)
                    scratch.write(block)
            if total != expected_bytes:
                raise SnapshotError("native pack size changed while reading")
            digest = sha.hexdigest()
            # Anonymous decoder input is never published or kept across a crash.
            scratch.flush()
            scratch.seek(0)
            source = scratch
        if digest != item["sha256"] or (_source_stat(path.lstat()), path.lstat().st_nlink) != fingerprint:
            raise SnapshotError("native pack checksum or immutable source signature differs")
        yield source
        if (_source_stat(path.lstat()), path.lstat().st_nlink) != fingerprint:
            raise SnapshotError("native pack changed during reconstruction")


def _native_blob_hash_batches(members):
    from stockagent.data_sync.windows_cold_io import MAX_HASH_BATCH_MEMBERS
    batch, total = [], 0
    for path, count in members:
        if not 0 <= count <= MAX_NATIVE_HASH_MEMBER_BYTES:
            continue  # the caller keeps its full streaming SHA path
        if batch and (len(batch) == MAX_HASH_BATCH_MEMBERS or total + count > MAX_NATIVE_HASH_BATCH_BYTES):
            yield batch
            batch, total = [], 0
        batch.append(path)
        total += count
    if batch:
        yield batch


def verify_packed_snapshot(
    sync_root: Path,
    resolved: ResolvedSnapshot,
    *,
    materialized_path: Path | None = None,
    reconstruct_paths: Iterable[str] | None = None,
    reconstruct_all: bool = False,
    d_primary_native_blob_reads: bool = False,
    d_primary_native_pack_reads: bool = False,
    d_primary_native_chunk_reads: bool = False,
    d_primary_native_original_hashes: bool = False,
    progress: Callable[[dict[str, Any]], None] | None = None,
    materialized_file_workers: int = 1,
    adaptive_inventory_memory: bool = False,
    pack_verification: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    with _verified_packed_inventory(sync_root, resolved, materialized_path=materialized_path,
            reconstruct_paths=reconstruct_paths, reconstruct_all=reconstruct_all,
            d_primary_native_blob_reads=d_primary_native_blob_reads,
            d_primary_native_pack_reads=d_primary_native_pack_reads,
            d_primary_native_chunk_reads=d_primary_native_chunk_reads, progress=progress,
            d_primary_native_original_hashes=d_primary_native_original_hashes,
            materialized_file_workers=materialized_file_workers,
            adaptive_inventory_memory=adaptive_inventory_memory,
            pack_verification=pack_verification) as (_, proof):
        return proof


@contextlib.contextmanager
def _verified_packed_inventory(sync_root, resolved, *, materialized_path=None,
                                reconstruct_paths=None, reconstruct_all=False,
                                d_primary_native_blob_reads=False, d_primary_native_pack_reads=False,
                                progress=None, d_primary_native_chunk_reads=False,
                                d_primary_native_original_hashes=False,
                                materialized_file_workers=1, adaptive_inventory_memory=False,
                                pack_verification=None):
    sync_root = sync_root.resolve()
    if type(reconstruct_all) is not bool or (reconstruct_all and reconstruct_paths is not None):
        raise SnapshotError("choose either all-file or explicit-path reconstruction")
    if type(adaptive_inventory_memory) is not bool:
        raise SnapshotError('inventory memory admission requires an explicit boolean')
    if pack_verification is not None and (not isinstance(pack_verification, Mapping) or not reconstruct_all):
        raise SnapshotError('pack compute lanes require complete original reconstruction')
    if (type(d_primary_native_blob_reads) is not bool or type(d_primary_native_pack_reads) is not bool
            or type(d_primary_native_chunk_reads) is not bool
            or type(d_primary_native_original_hashes) is not bool):
        raise SnapshotError('native D verification requires an explicit boolean')
    if d_primary_native_original_hashes and not reconstruct_all:
        raise SnapshotError('native original hashes require complete reconstruction')
    if (d_primary_native_blob_reads or d_primary_native_pack_reads or d_primary_native_chunk_reads
            or d_primary_native_original_hashes):
        _check_native_pack_read_authority(sync_root)
    manifest = resolved.manifest
    _validate_manifest(manifest)
    if sha256_file(resolved.manifest_path) != resolved.manifest_sha256:
        raise SnapshotError(
            f"manifest changed after resolution: {resolved.manifest_path}"
        )
    _validate_object_presence(sync_root, manifest)
    with _open_inventory(sync_root, manifest, progress=progress,
                         adaptive_memory=adaptive_inventory_memory) as entries:
        proof = _verify_packed_inventory(sync_root, resolved, entries,
            materialized_path=materialized_path, reconstruct_paths=reconstruct_paths,
            reconstruct_all=reconstruct_all, d_primary_native_blob_reads=d_primary_native_blob_reads,
            d_primary_native_pack_reads=d_primary_native_pack_reads,
            d_primary_native_chunk_reads=d_primary_native_chunk_reads, progress=progress,
            d_primary_native_original_hashes=d_primary_native_original_hashes,
            materialized_file_workers=materialized_file_workers,
            pack_verification=pack_verification)
        yield entries, proof


def _check_native_pack_read_authority(sync_root: Path) -> None:
    """The same D authority, including its already enrolled local-only history.

    This enables only verified pack reads into anonymous bounded SSD scratch
    and bounded full-SHA blob/chunk streams from the same enrolled authority;
    private publication, export, NAS and source-retirement rights do not change.
    Reuse the migration owner's exact marker/permission/ignore checks rather
    than treating every directory below .local-state as an authorized history.
    """
    primary = Path('/srv/stockagent-packed')
    if sync_root == primary:
        from stockagent.data_sync.cold_primary import _check_d_primary_mount
        _check_d_primary_mount(primary)
        return
    if sync_root != primary / '.local-state/private-history':
        raise SnapshotError('native D verification is restricted to canonical D authority')
    from stockagent.data_sync.dataset_migration import private_history_root
    policy = {"private_history": {"enabled": True, "relative_root": ".local-state/private-history",
        "shared_export": False, "nas_export": False, "source_retirement": False}}
    if private_history_root(primary, policy, initialize=False) != sync_root:
        raise SnapshotError('native private pack read authority differs')


def _verify_packed_inventory(sync_root, resolved, entries, *, materialized_path,
                             reconstruct_paths, reconstruct_all,
                             d_primary_native_blob_reads, d_primary_native_pack_reads, progress,
                             d_primary_native_chunk_reads=False, materialized_file_workers=1,
                             pack_verification=None, d_primary_native_original_hashes=False):
    manifest = resolved.manifest
    if manifest.get('schema_version') == 4:
        from stockagent.data_sync.packed_sqlite_delta import verify
        if d_primary_native_original_hashes:
            raise SnapshotError('SQLite block originals require the streamed full-file hash contract')
        return verify(sync_root,resolved,entries,materialized_path=materialized_path,
                      reconstruct_all=reconstruct_all,reconstruct_paths=reconstruct_paths,
                      materialized_file_workers=materialized_file_workers,progress=progress)
    if manifest.get('schema_version') == ALIAS_SNAPSHOT_SCHEMA_VERSION:
        if d_primary_native_original_hashes:
            raise SnapshotError('v3 content-alias verification does not use the native original-hash contract')
        from stockagent.data_sync.packed_alias_v3 import verify_inventory
        return verify_inventory(sync_root, resolved, entries, materialized_path=materialized_path,
            reconstruct_paths=reconstruct_paths, reconstruct_all=reconstruct_all,
            native_pack_reads=d_primary_native_pack_reads, native_blob_reads=d_primary_native_blob_reads,
            native_chunk_reads=d_primary_native_chunk_reads, progress=progress,
            materialized_file_workers=materialized_file_workers, pack_verification=pack_verification)
    if progress is not None:
        progress({'stage': 'validate-packed-inventory', 'completed_items': 0,
                  'total_items': len(entries), 'completed_bytes': None, 'total_bytes': None,
                  'acceptance': False})
    inventory_result = _validate_inventory(manifest, entries, progress=progress)
    object_count = len(manifest['archive']['objects'])
    object_bytes = sum(int(item['bytes']) for item in manifest['archive']['objects'])
    if progress is not None:
        progress({'stage': 'verify-cold-objects', 'completed_items': 0,
                  'total_items': object_count, 'completed_bytes': 0, 'total_bytes': object_bytes})
    selected_paths = set(reconstruct_paths) if reconstruct_paths is not None else None
    file_rows = (
        {row["path"]: row for row in entries if row["kind"] == "file" and row["path"] in selected_paths}
        if selected_paths is not None else {}
    )
    if selected_paths is not None and not selected_paths.issubset(file_rows):
        raise SnapshotError(
            "reconstruction request contains a non-file or unknown inventory path"
        )
    selected_by_object: dict[str, list[dict[str, Any]]] = {}
    chunked_rows = entries.chunked_rows() if selected_paths is None else []
    for relative in sorted(selected_paths or ()):
        row = file_rows[relative]
        if row["storage"]["kind"] == "chunks":
            chunked_rows.append(row)
        else:
            selected_by_object.setdefault(row["storage"]["object_sha256"], []).append(row)
    native_blob_digests: dict[Path, str] = {}
    native_blob_signatures = {}
    # Full original reconstruction already reads and hashes every chunk. Fuse
    # that read with its object proof instead of doing another cold-volume pass.
    # Objects also serving a direct blob retain the existing first-pass proof.
    deferred_objects = inventory_result['chunk_only_objects'] if reconstruct_all else set()
    pending_objects = set(deferred_objects)
    # Capture all deferred generations before any payload is exposed. Parallel
    # metadata I/O does not admit a chunk: each full SHA and the final seven-field
    # generation comparison below remain required for reconstruction acceptance.
    deferred_signatures = _collect_object_signatures(
        [_read_object_path(sync_root, str(item['relpath']), 'object relpath')
         for item in manifest['archive']['objects'] if item['sha256'] in deferred_objects],
        progress=progress, stage='capture-cold-chunk-generations')
    if d_primary_native_blob_reads:
        from stockagent.data_sync.windows_cold_io import hash_many, _stable
        blob_members = [(_read_object_path(sync_root, str(item['relpath']), 'object relpath'), int(item['bytes']))
                        for item in manifest['archive']['objects']
                        if item['kind'] == 'blob' and item['sha256'] not in deferred_objects]
        blob_paths = [path for path, count in blob_members if count <= MAX_NATIVE_HASH_MEMBER_BYTES]
        native_blob_signatures = _collect_object_signatures(
            blob_paths, progress=progress, stage='capture-cold-blob-generations')
        hashed_bytes = 0
        hash_bytes = sum(count for _, count in blob_members if count <= MAX_NATIVE_HASH_MEMBER_BYTES)
        # Keep every full object hash and native before/after signature gate;
        # amortize the Windows process start across a bounded set of objects.
        for batch in _native_blob_hash_batches(blob_members):
            from stockagent.data_sync.packed_object_placement import is_archive_path
            native_paths = [path for path in batch if not is_archive_path(path)]
            if native_paths:
                native_blob_digests.update(hash_many(native_paths))
            native_blob_digests.update({path: sha256_file(path) for path in batch if path not in native_paths})
            hashed_bytes += sum(native_blob_signatures[path].st_size for path in batch)
            if progress is not None:
                progress({'stage': 'hash-cold-blobs', 'completed_items': len(native_blob_digests),
                          'total_items': len(blob_paths), 'completed_bytes': hashed_bytes,
                          'total_bytes': hash_bytes})
    pack_proofs, pack_execution = {}, None
    if pack_verification is not None:
        if pack_verification.get('completed_evidence'):
            from stockagent.data_sync.packed_verification_reuse import reuse_pack_jobs
            run_packs = reuse_pack_jobs
        else:
            from stockagent.data_sync.packed_verification import verify_pack_jobs
            run_packs = verify_pack_jobs
        pack_proofs, pack_execution = run_packs(
            sync_root, resolved, entries, pack_verification,
            native=d_primary_native_pack_reads, progress=progress)
    # Joined pack proofs are already complete. Keep their progress when the
    # remaining blob/chunk phase starts instead of displaying a reset to zero.
    reconstructed_files = sum(proof['files'] for proof in pack_proofs.values())
    reconstructed_bytes = sum(proof['logical_bytes'] for proof in pack_proofs.values())
    verified_bytes = sum(proof['object_bytes'] for proof in pack_proofs.values())
    verified_objects = len(pack_proofs)
    for item in manifest["archive"]["objects"]:
        path = _read_object_path(sync_root, str(item["relpath"]), "object relpath")
        if item['sha256'] in deferred_objects:
            continue  # Not counted as verified until _iter_chunked_file accepts it.
        if item['kind'] == 'pack' and item['sha256'] in pack_proofs:
            continue  # Same exact originals were reconstructed by the joined pool.
        # Packs are already size-checked above.  For a bounded pack, use the
        # same immutable bytes for SHA-256 and ZIP CRC instead of reading the
        # cold volume twice.  Large packs and blobs keep the streaming path.
        pack_bytes = (
            path.read_bytes()
            if item["kind"] == "pack"
            and not d_primary_native_pack_reads
            and int(item["bytes"]) <= MAX_IN_MEMORY_PACK_VERIFY_BYTES
            else None
        )
        if d_primary_native_pack_reads and item['kind'] == 'pack':
            # _native_pack_source performs the complete object SHA before ZIP
            # access, under before/after immutable source signatures.
            actual = item['sha256']
        elif path in native_blob_digests and item['kind'] == 'blob':
            actual = native_blob_digests[path]
            if not _stable(native_blob_signatures[path], path.lstat()):
                raise SnapshotError('native cold blob changed after full batch hashing')
        else:
            actual = (
                hashlib.sha256(pack_bytes).hexdigest()
                if pack_bytes is not None else sha256_file(path)
            )
        if actual != item["sha256"]:
            raise SnapshotError(
                f"packed object checksum mismatch: expected {item['sha256']}, got {actual}"
            )
        if item["kind"] == "pack":
            expected_names = list(inventory_result["object_members"][str(item["sha256"])])
            try:
                source = io.BytesIO(pack_bytes) if pack_bytes is not None else path
                with _native_pack_source(path, item, enabled=d_primary_native_pack_reads) as native_source, \
                        zipfile.ZipFile(native_source if d_primary_native_pack_reads else source, mode="r") as archive:
                    names = archive.namelist()
                    if item.get("member_selection") == "subset":
                        if not _is_ordered_subset(expected_names, names):
                            raise SnapshotError(f"ZIP members do not contain inventory subset: {path}")
                    elif names != expected_names:
                        raise SnapshotError(f"ZIP member list differs from inventory: {path}")
                    if reconstruct_all:
                        # One decompression pass provides both ZIP CRC for
                        # EVERY stored member (including old subset members)
                        # and the independent full-file SHA for every current
                        # original. Do not run testzip() then decode again.
                        current = iter(entries.object_rows(str(item["sha256"])))
                        row = next(current, None)
                        for member_number, name in enumerate(names, 1):
                            selected = row is not None and row["path"] == name
                            digest, decoded_size = hashlib.sha256(), 0
                            with archive.open(name, mode="r") as stream:
                                while block := stream.read(8 * 1024 * 1024):
                                    if selected:
                                        digest.update(block)
                                        decoded_size += len(block)
                            if selected:
                                if decoded_size != row["size"] or digest.hexdigest() != row["sha256"]:
                                    raise SnapshotError(f"exact cold reconstruction failed: {row['path']}")
                                reconstructed_files += 1
                                reconstructed_bytes += decoded_size
                                row = next(current, None)
                            if progress is not None and member_number % 4096 == 0:
                                progress({'stage': 'reconstruct-original-pack-files',
                                    'completed_items': reconstructed_files,
                                    'total_items': int(manifest['source']['files']),
                                    'completed_bytes': reconstructed_bytes,
                                    'total_bytes': int(manifest['source']['logical_bytes']),
                                    'pack_members_completed': member_number, 'pack_members_total': len(names),
                                    'verified_objects': verified_objects, 'total_objects': object_count,
                                    'verified_object_bytes': verified_bytes, 'total_object_bytes': object_bytes})
                        if row is not None:
                            raise SnapshotError("not every original pack member was reconstructed")
                        bad_member = None  # CRC already checked by ZipExtFile
                    else:
                        bad_member = archive.testzip()
                    # Reuse these already-hashed immutable pack bytes, rather
                    # than reopen a DrvFs/HDD pack per small cached file.
                    for row in selected_by_object.get(str(item["sha256"]), ()):
                        digest = hashlib.sha256()
                        decoded_size = 0
                        with archive.open(
                            str(row["storage"]["member"]), mode="r"
                        ) as stream:
                            while chunk := stream.read(8 * 1024 * 1024):
                                decoded_size += len(chunk)
                                digest.update(chunk)
                        if (
                            decoded_size != int(row["size"])
                            or digest.hexdigest() != row["sha256"]
                        ):
                            raise SnapshotError(
                                f"exact cold reconstruction failed: {row['path']}"
                            )
                        reconstructed_files += 1
                        reconstructed_bytes += int(row["size"])
            except (OSError, KeyError, zipfile.BadZipFile) as exc:
                raise SnapshotError(f"invalid ZIP pack {path}: {exc}") from exc
            if bad_member is not None:
                raise SnapshotError(f"ZIP CRC check failed for {bad_member} in {path}")
        else:
            rows = (entries.object_rows(str(item["sha256"])) if reconstruct_all
                    else selected_by_object.get(str(item["sha256"]), ()))
            for row in rows:
                if actual != row["sha256"] or int(item["bytes"]) != int(row["size"]):
                    raise SnapshotError(
                        f"exact cold blob reconstruction failed: {row['path']}"
                    )
                reconstructed_files += 1
                reconstructed_bytes += int(row["size"])
        # An object is complete only after the native read context's fences,
        # all ZIP CRCs and requested original-file hashes passed, not on entry.
        verified_bytes += int(item["bytes"])
        verified_objects += 1
        if progress is not None:
            progress({'stage': 'verify-cold-objects', 'completed_items': verified_objects,
                      'total_items': object_count, 'completed_bytes': verified_bytes,
                      'total_bytes': object_bytes})
    objects = {str(item["sha256"]): item for item in manifest["archive"]["objects"]}
    chunked_count = (len(chunked_rows) if selected_paths is not None else inventory_result["chunked_files"])
    reconstruction_total = (int(manifest["source"]["logical_bytes"]) if reconstruct_all else
                            sum(int(file_rows[name]["size"]) for name in selected_paths)
                            if selected_paths is not None else inventory_result["chunked_logical_bytes"])
    reconstruction_items = (int(manifest["source"]["files"]) if reconstruct_all else
                            len(selected_paths) if selected_paths is not None else chunked_count)
    def verified_extent(digest):
        nonlocal verified_bytes, verified_objects
        if digest in pending_objects:
            pending_objects.remove(digest)
            verified_objects += 1
            verified_bytes += int(objects[digest]['bytes'])
    if progress is not None:
        progress({'stage': 'reconstruct-original-files', 'completed_items': reconstructed_files,
                  'total_items': reconstruction_items, 'completed_bytes': reconstructed_bytes,
                  'total_bytes': reconstruction_total})
    native_original_files = native_original_bytes = 0
    if d_primary_native_original_hashes:
        from stockagent.data_sync import windows_chunk_hash
        chunk_jobs = windows_chunk_hash.verified_chunk_rows(sync_root, objects, chunked_rows)
    else:
        chunk_jobs = ((row, None) for row in chunked_rows)
    for row, native_extents in chunk_jobs:
        complete = hashlib.sha256()
        decoded_size = 0
        native_chunks = d_primary_native_blob_reads or (
            d_primary_native_chunk_reads and int(row['size']) >= MIN_NATIVE_CHUNK_STREAM_BYTES)
        if native_extents is not None:
            decoded_size = row['size']
            native_original_files += 1
            native_original_bytes += decoded_size
            for digest, _ in native_extents:
                verified_extent(digest)
        blocks = (() if native_extents is not None else
                  _iter_chunked_file(sync_root, objects, row, native=native_chunks,
                      **({'verified_extent': verified_extent} if deferred_objects else {})))
        for block in blocks:
            decoded_size += len(block)
            complete.update(block)
            if progress is not None:
                progress({'stage': 'reconstruct-original-files', 'completed_items': reconstructed_files,
                          'total_items': reconstruction_items,
                          'completed_bytes': reconstructed_bytes + decoded_size,
                          'native_chunk_batch_reads': native_chunks,
                          'total_bytes': reconstruction_total,
                          'verified_objects': verified_objects, 'total_objects': object_count,
                          'verified_object_bytes': verified_bytes, 'total_object_bytes': object_bytes})
        if decoded_size != row["size"] or (native_extents is None and complete.hexdigest() != row["sha256"]):
            raise SnapshotError(f"exact cold chunk reconstruction failed: {row['path']}")
        reconstructed_files += 1
        reconstructed_bytes += decoded_size
        if progress is not None:
            progress({'stage': 'reconstruct-original-files', 'completed_items': reconstructed_files,
                      'total_items': reconstruction_items, 'completed_bytes': reconstructed_bytes,
                      'total_bytes': reconstruction_total,
                      'native_original_sha_without_payload_pipe': native_extents is not None,
                      'verified_objects': verified_objects, 'total_objects': object_count,
                      'verified_object_bytes': verified_bytes, 'total_object_bytes': object_bytes})
    if pending_objects or verified_objects != object_count or verified_bytes != object_bytes:
        raise SnapshotError('not every cold object was independently verified')
    from stockagent.data_sync.windows_cold_io import _stable
    if deferred_signatures:
        after = _collect_object_signatures(deferred_signatures, progress=progress,
                                          stage='recheck-cold-chunk-generations')
        if any(not _stable(before, after[path]) for path, before in deferred_signatures.items()):
            raise SnapshotError('cold chunk changed during fused original reconstruction')
    if deferred_objects and progress is not None:
        progress({'stage': 'verify-cold-objects', 'completed_items': verified_objects,
                  'total_items': object_count, 'completed_bytes': verified_bytes, 'total_bytes': object_bytes})
    result: dict[str, Any] = {
        "snapshot_id": manifest["snapshot_id"],
        "manifest_sha256": resolved.manifest_sha256,
        "inventory_sha256": manifest["archive"]["inventory"]["sha256"],
        "objects": len(manifest["archive"]["objects"]),
        "verified_object_bytes": verified_bytes,
        "materialized_verified": False,
        "chunked_files_verified": chunked_count,
    }
    if selected_paths is not None or reconstruct_all:
        if reconstructed_files != reconstruction_items or reconstructed_bytes != reconstruction_total:
            raise SnapshotError("not every requested file was reconstructed")
        result["independently_reconstructed_files"] = reconstructed_files
        result["independently_reconstructed_bytes"] = reconstructed_bytes
    if deferred_objects:
        result['chunk_object_hash_fusion'] = {
            'contract': 'full_chunk_sha_and_original_sha_single_read_v1',
            'objects': len(deferred_objects),
            'redundant_cold_read_bytes_avoided': sum(int(objects[digest]['bytes']) for digest in deferred_objects),
        }
    if pack_execution is not None:
        result['pack_reconstruction_execution'] = pack_execution
    if native_original_files:
        result['native_original_reconstruction'] = {
            'contract': 'full_chunk_and_ordered_original_sha_native_v1',
            'files': native_original_files, 'bytes': native_original_bytes,
            'payload_bytes_piped_to_wsl': 0,
            'implementation_sha256': windows_chunk_hash.SOURCE_SHA256,
            'native_script_sha256': windows_chunk_hash.SCRIPT_SHA256,
        }
    if materialized_path is not None:
        if progress is None:
            _verify_materialized(materialized_path, manifest, entries,
                                 file_workers=materialized_file_workers)
        else:
            _verify_materialized(materialized_path, manifest, entries, progress=progress,
                                 file_workers=materialized_file_workers)
        result["materialized_verified"] = True
    if any(not _stable(before, path.lstat()) for path, before in native_blob_signatures.items()):
        raise SnapshotError('native cold blob changed during release verification')
    return result


def _iter_chunked_file(
    sync_root: Path,
    objects: Mapping[str, Mapping[str, Any]],
    row: Mapping[str, Any],
    *,
    native: bool = False,
    verified_extent: Callable[[str], None] | None = None,
):
    """Yield bounded exact bytes while verifying each extent, including repeats."""
    extents = iter(_storage_extents(row["storage"], int(row["size"])))
    while batch := list(itertools.islice(extents, 16)):
        paths = [_read_object_path(sync_root, str(objects[digest]["relpath"]), "chunk object relpath")
                 for digest, _ in batch]
        if native and len(batch) > 1:
            from stockagent.data_sync.windows_cold_io import binary_reader_many, windows_path
            if all(windows_path(path) is not None for path in paths):
                with binary_reader_many([(path, size) for path, (_, size) in zip(paths, batch, strict=True)]) as stream:
                    for path, (digest, expected_size) in zip(paths, batch, strict=True):
                        chunk_hash = hashlib.sha256()
                        remaining = expected_size
                        while remaining:
                            block = stream.read(min(8 * 1024 * 1024, remaining))
                            if not block:
                                raise SnapshotError(f"truncated chunk object: {path}")
                            remaining -= len(block)
                            chunk_hash.update(block)
                            yield block
                        if chunk_hash.hexdigest() != digest:
                            raise SnapshotError(f"chunk object checksum/size mismatch: {path}")
                    if stream.read(1):
                        raise SnapshotError('chunk batch has excess bytes')
                # Do not count an extent until all batch lifecycle guards pass.
                if verified_extent is not None:
                    for digest, _ in batch:
                        verified_extent(digest)
                continue
        for path, (digest, expected_size) in zip(paths, batch, strict=True):
            yield from _iter_single_chunk(path, digest, expected_size, native=native)
            if verified_extent is not None:
                verified_extent(digest)


def _iter_single_chunk(path: Path, digest: str, expected_size: int, *, native: bool):
    """Portable/single-member fallback; retain the exact per-object EOF check."""
    if native:
        from stockagent.data_sync.windows_cold_io import binary_reader
        reader = binary_reader(path)
    else:
        reader = path.open("rb")
    chunk_hash = hashlib.sha256()
    remaining = expected_size
    with reader as stream:
        while remaining:
            block = stream.read(min(8 * 1024 * 1024, remaining))
            if not block:
                raise SnapshotError(f"truncated chunk object: {path}")
            remaining -= len(block)
            chunk_hash.update(block)
            yield block
        if stream.read(1) or chunk_hash.hexdigest() != digest:
            raise SnapshotError(f"chunk object checksum/size mismatch: {path}")


class _ChunkedFileReader:
    """A bounded read adapter for the common verified extraction engine."""

    def __init__(self, blocks):
        self.blocks = iter(blocks)
        self.pending = b""

    def read(self, size: int) -> bytes:
        if not 1 <= size <= 8 * 1024 * 1024:
            raise SnapshotError("chunk reconstruction requires bounded reads")
        result = bytearray()
        while len(result) < size:
            if not self.pending:
                self.pending = next(self.blocks, b"")
                if not self.pending:
                    break
            take = min(size - len(result), len(self.pending))
            result.extend(self.pending[:take])
            self.pending = self.pending[take:]
        return bytes(result)

    def close(self):
        self.blocks.close()


class _FileDurabilityQueue:
    """Bounded overlapping file barriers; publication still waits for ALL.

    Each job owns one duplicated descriptor to the already flushed, chmod'ed
    original inode. No path reopen, omitted fsync or premature READY is used.
    """
    def __init__(self, workers):
        if type(workers) is not int or not 0 <= workers <= 8:
            raise SnapshotError("file durability concurrency must be between zero and eight")
        self.workers = workers
        self.pending = deque()
        self.pool = None

    def __enter__(self):
        if self.workers:
            self.pool = ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="packed-fsync")
        return self

    @staticmethod
    def _sync_owned(descriptor):
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def submit(self, descriptor):
        if self.pool is None:
            os.fsync(descriptor)
            return
        if len(self.pending) >= self.workers * 2:
            self.pending.popleft().result()
        duplicate = os.dup(descriptor)
        try:
            future = self.pool.submit(self._sync_owned, duplicate)
        except BaseException:
            os.close(duplicate)
            raise
        self.pending.append(future)

    def __exit__(self, exc_type, *_):
        failure = None
        try:
            while self.pending:
                try:
                    self.pending.popleft().result()
                except BaseException as error:
                    if failure is None:
                        failure = error
        finally:
            if self.pool is not None:
                self.pool.shutdown(wait=True)
        if exc_type is None and failure is not None:
            raise failure


def _verified_member_blocks(input_stream: Any, expected_size: int, expected_sha256: str, *, label=None):
    """One bounded original-byte/SHA oracle for memory reads and extraction."""
    digest = hashlib.sha256()
    copied = 0
    while block := input_stream.read(min(8 * 1024 * 1024, expected_size - copied + 1)):
        copied += len(block)
        if copied > expected_size:
            raise SnapshotError("extracted file exceeds admitted size" + (f": {label}" if label is not None else ""))
        digest.update(block)
        yield block
    if copied != expected_size or digest.hexdigest() != expected_sha256:
        raise SnapshotError("extracted file checksum mismatch" + (f": {label}" if label is not None else ""))


def _copy_member_and_verify(
    input_stream: Any,
    destination: Path,
    *,
    expected_size: int,
    expected_sha256: str,
    mode: int,
    durable: bool = True,
    durability_queue: _FileDurabilityQueue | None = None,
) -> None:
    if type(durable) is not bool:
        raise SnapshotError("member durability requires an explicit boolean")
    with destination.open("xb") as output_stream:
        # A source that grows after verification must not exceed the caller's
        # admitted growth. Probe at most one extra byte, never write it.
        for block in _verified_member_blocks(input_stream, expected_size, expected_sha256, label=destination):
            output_stream.write(block)
        output_stream.flush()
        # Persist bytes and their final mode with ONE barrier, not a second
        # fsync after path-based chmod. Failed members are never committed.
        os.fchmod(output_stream.fileno(), mode)
        if durable:
            if durability_queue is None:
                os.fsync(output_stream.fileno())
            else:
                durability_queue.submit(output_stream.fileno())


def _materialize_regular_files(
    sync_root: Path,
    manifest: Mapping[str, Any],
    entries: Iterable[dict[str, Any]],
    destination_for: Callable[[dict[str, Any]], Path],
    *,
    d_primary_native_blob_reads: bool,
    d_primary_native_pack_reads: bool,
    durable: bool,
    on_copy: Callable[[dict[str, Any]], None] | None = None,
) -> None:
    workers = (MATERIALIZE_FSYNC_WORKERS
               if durable and int(manifest["source"]["files"]) >= MIN_PARALLEL_FSYNC_FILES else 0)
    with _FileDurabilityQueue(workers) as barriers:
        _materialize_indexed_files(sync_root, manifest, entries, destination_for,
            d_primary_native_blob_reads=d_primary_native_blob_reads,
            d_primary_native_pack_reads=d_primary_native_pack_reads,
            durable=durable, on_copy=on_copy, durability_queue=barriers)


def _materialize_indexed_files(sync_root, manifest, entries, destination_for, *,
                                d_primary_native_blob_reads, d_primary_native_pack_reads,
                                durable, on_copy, durability_queue, consume_file=None, receipt_directory=None):
    """One byte-copy engine for complete trees and bounded flat staging.

    Callers first validate the entire fixed release and prepare their own path
    mapping. Every logical file still receives its own full streamed checksum;
    identical blobs may use an already verified private copy as their reader.
    """
    if manifest.get('schema_version') == 4:
        from stockagent.data_sync.packed_sqlite_delta import materialize
        return materialize(sync_root,manifest,entries,destination_for,durable=durable,on_copy=on_copy,
                           durability_queue=durability_queue,consume_file=consume_file)
    if manifest.get('schema_version') == ALIAS_SNAPSHOT_SCHEMA_VERSION:
        from stockagent.data_sync.packed_alias_v3 import materialize
        return materialize(sync_root, manifest, entries, destination_for,
            native_pack_reads=d_primary_native_pack_reads, native_blob_reads=d_primary_native_blob_reads, durable=durable,
            on_copy=on_copy, durability_queue=durability_queue, consume_file=consume_file)
    objects = {str(item["sha256"]): item for item in manifest["archive"]["objects"]}
    blobs: dict[str, list[dict[str, Any]]] = {}
    packs: dict[str, list[dict[str, Any]]] = {}

    def consume(input_stream, row):
        if consume_file is None:
            _copy_member_and_verify(input_stream, destination_for(row),
                                    expected_size=int(row["size"]),
                                    expected_sha256=str(row["sha256"]), mode=int(row["mode"]),
                                    durable=durable, durability_queue=durability_queue)
        else:
            consume_file(input_stream, row)
        if on_copy is not None:
            on_copy(row)

    for row in entries.chunked_rows() if isinstance(entries, MetadataRows) else entries:
        if row["kind"] == "file":
            if row["storage"]["kind"] == "chunks":
                with contextlib.closing(_ChunkedFileReader(_iter_chunked_file(
                    sync_root, objects, row, native=d_primary_native_blob_reads
                ))) as input_stream:
                    consume(input_stream, row)
                continue
            if not isinstance(entries, MetadataRows):
                groups = blobs if row["storage"]["kind"] == "blob" else packs
                groups.setdefault(str(row["storage"]["object_sha256"]), []).append(row)
    # The same index used for SHA/CRC verification also groups extraction;
    # do not construct another complete file-row dictionary just to open each
    # pack once. Legacy bounded list callers retain their existing path.
    if isinstance(entries, MetadataRows):
        blobs = {digest: entries.object_rows(digest) for digest, item in objects.items() if item["kind"] == "blob"}
        packs = {digest: entries.object_rows(digest) for digest, item in objects.items() if item["kind"] == "pack"}
    for object_sha, rows in blobs.items():
        if isinstance(entries, MetadataRows):
            rows = iter(rows)
            first = next(rows, None)
            if first is None:
                continue
            rows = itertools.chain((first,), rows)
        object_path = _read_object_path(sync_root, str(objects[object_sha]["relpath"]), "object relpath")
        verified_source = None
        for row in rows:
            path = destination_for(row) if consume_file is None else None
            if verified_source is not None:
                reader = verified_source.open("rb")
            elif d_primary_native_blob_reads:
                from stockagent.data_sync.windows_cold_io import binary_reader
                reader = binary_reader(object_path)
            else:
                reader = object_path.open("rb")
            with reader as input_stream:
                consume(input_stream, row)
            if path is not None and verified_source is None and int(row["mode"]) & stat.S_IRUSR:
                verified_source = path
    for object_sha, rows in packs.items():
        if isinstance(entries, MetadataRows):
            rows = iter(rows)
            first = next(rows, None)
            if first is None:
                continue
            rows = itertools.chain((first,), rows)
        item = objects[object_sha]
        object_path = _read_object_path(sync_root, str(item["relpath"]), "object relpath")
        with _native_pack_source(object_path, item, enabled=d_primary_native_pack_reads) as source, \
                (receipt_directory or zipfile.ZipFile)(source, mode="r") as archive:
            if (manifest['archive'].get('new_pack_layout') == SOURCE_DATASET_PACK_LAYOUT
                    and int(item.get('file_count', MAX_PACK_MEMBERS + 1)) <= MAX_PACK_MEMBERS):
                # Streaming repacks group old reads for HDD efficiency. Their
                # ZIP central directory is path-sorted for the existing ABI,
                # but payload bytes may be in another order. Extract by local
                # header offset so the staged SSD buffer is read sequentially.
                selected = {}
                for row in rows:
                    name = str(row['storage']['member'])
                    if name in selected:
                        raise SnapshotError('duplicate selected pack member')
                    selected[name] = row
                for info in sorted(archive.infolist(), key=lambda member: member.header_offset):
                    row = selected.pop(info.filename, None)
                    if row is not None:
                        with archive.open(info, mode='r') as input_stream:
                            consume(input_stream, row)
                if selected:
                    raise SnapshotError('selected pack member is missing from the archive')
            else:
                for row in rows:
                    with archive.open(str(row["storage"]["member"]), mode="r") as input_stream:
                        consume(input_stream, row)


def _materialized_file_sha256(path: Path, expected_bytes: int) -> str:
    """Hash large reviewed D scratch natively, retaining the held Linux inode.

    All bytes are still hashed on every verification. Other namespaces and
    sizes keep their existing reader; the adapter admits only the two fixed
    read-only staging prefixes and checks the real D backing mount itself.
    """
    if MIN_NATIVE_MATERIALIZED_STAGE_BYTES <= expected_bytes <= MAX_NATIVE_MATERIALIZED_STAGE_BYTES:
        from stockagent.data_sync.windows_cold_io import (
            READ_ONLY_STAGE_PREFIXES, hash_file, windows_path,
        )
        native = windows_path(path)
        if native is not None and native.startswith(READ_ONLY_STAGE_PREFIXES):
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
            try:
                opened = os.fstat(fd)
                if not stat.S_ISREG(opened.st_mode) or opened.st_size != expected_bytes:
                    raise SnapshotError('materialized native input type or size differs')
                signature = (_source_stat(opened), opened.st_mode, opened.st_nlink)
                digest = hash_file(path)
                for current in (os.fstat(fd), path.lstat()):
                    if (_source_stat(current), current.st_mode, current.st_nlink) != signature:
                        raise SnapshotError('materialized native input generation changed')
                return digest
            finally:
                os.close(fd)
    return sha256_file(path)


def _verify_materialized(
    materialized_path: Path,
    manifest: Mapping[str, Any],
    entries: Iterable[dict[str, Any]],
    *,
    progress: Callable[[dict[str, Any]], None] | None = None,
    stage: str = 'verify-materialized',
    file_workers: int = 1,
) -> None:
    if type(file_workers) is not int or not 1 <= file_workers <= 4:
        raise ValueError('materialized verification workers must be between 1 and 4')
    source = manifest['source']
    total_files = source.get('files')
    total_bytes = source.get('logical_bytes')
    if type(total_files) is not int or total_files < 0:
        total_files = None
    if type(total_bytes) is not int or total_bytes < 0:
        total_bytes = None
    entry_counts = [source.get(key) for key in ('files', 'directories', 'symlinks')]
    total_entries = sum(entry_counts) if all(type(count) is int and count >= 0 for count in entry_counts) else None
    completed_files = completed_bytes = 0
    last_progress = time.monotonic() if progress is not None else None
    large_file_lock = threading.Lock()

    def report_files():
        progress({'stage': f'{stage}-files', 'completed_items': completed_files,
                  'total_items': total_files, 'completed_bytes': completed_bytes,
                  'total_bytes': total_bytes, 'item_scope': 'regular_files_hashed',
                  'acceptance_proof': False})

    def report_tree(value, *, matched=False):
        observed = value['files'] + value['directories'] + value['symlinks']
        # An unexpected entry or byte count is evidence of drift, not 100%.
        progress({'stage': f'{stage}-tree', 'completed_items': observed,
                  'total_items': total_entries if total_entries is not None and observed <= total_entries else None,
                  'completed_bytes': value['logical_bytes'],
                  'total_bytes': total_bytes if total_bytes is not None and value['logical_bytes'] <= total_bytes else None,
                  'item_scope': 'filesystem_entries_observed', 'metadata_only': True,
                  'fingerprint_matched': matched, 'acceptance_proof': False})

    if progress is not None:
        report_files()
    def verify_row(row):
        path = materialized_path.joinpath(*PurePosixPath(row["path"]).parts)
        kind = row["kind"]
        if kind == "directory" and not path.is_dir():
            raise SnapshotError(f"materialized directory is missing: {path}")
        if kind == "symlink":
            if not path.is_symlink() or os.readlink(path) != row["target"]:
                raise SnapshotError(f"materialized symlink differs: {path}")
        if kind == "file":
            try:
                info = path.stat()
            except OSError as error:
                raise SnapshotError(f"materialized file differs: {path}") from error
            if not stat.S_ISREG(info.st_mode) or info.st_size != int(row["size"]):
                raise SnapshotError(f"materialized file differs: {path}")
            expected_size = int(row["size"])
            # The measured win is small-file 9p latency. Do not multiply native
            # large-file subprocesses without a separate throughput benchmark.
            with large_file_lock if expected_size >= MIN_NATIVE_MATERIALIZED_STAGE_BYTES else contextlib.nullcontext():
                digest = _materialized_file_sha256(path, expected_size)
            if digest != row["sha256"]:
                raise SnapshotError(f"materialized file checksum mismatch: {path}")
            return expected_size
        return None

    def verified_rows():
        if file_workers == 1:
            for row in entries:
                yield verify_row(row)
            return
        # MetadataRows may be backed by a single-threaded SQLite connection.
        # Consume it only here, and bound both queued rows and concurrent file
        # opens. Report successful checks in inventory order; an error never
        # becomes 100% progress or a completed full-tree proof.
        iterator = iter(entries)
        with ThreadPoolExecutor(max_workers=file_workers) as executor:
            while batch := list(itertools.islice(iterator, MATERIALIZED_VERIFY_BATCH_ROWS)):
                yield from executor.map(verify_row, batch)

    for size in verified_rows():
        if size is not None:
            completed_files += 1
            completed_bytes += size
        if progress is not None:
            now = time.monotonic()
            if now - last_progress >= 5:
                report_files()
                last_progress = now
    if progress is not None:
        report_files()
        report_tree({'files': 0, 'directories': 0, 'symlinks': 0, 'logical_bytes': 0})
        inventory = scan_tree(materialized_path, progress=report_tree, file_workers=file_workers)
    else:
        inventory = scan_tree(materialized_path, file_workers=file_workers)
    expected = source["portable_fingerprint_sha256"]
    if inventory["portable_fingerprint_sha256"] != expected:
        raise SnapshotError(
            f"materialized fingerprint mismatch: expected {expected}, "
            f"got {inventory['portable_fingerprint_sha256']}"
        )
    if progress is not None:
        report_tree(inventory, matched=True)


@contextlib.contextmanager
def _subtree_entries(sync_root: Path, manifest: Mapping[str, Any], subtree: PurePosixPath):
    """Validate the entire fixed inventory, retaining only the requested working set."""
    prefix = subtree.as_posix()
    child_prefix = prefix + "/"

    def select(row):
        if row["path"] != prefix and not row["path"].startswith(child_prefix):
            return False
        if row.get("kind") == "symlink":
            relative_link = PurePosixPath(row["path"]).relative_to(subtree).as_posix()
            _validate_symlink_target(relative_link, row["target"])
        return True

    with _open_inventory(sync_root, manifest, validate=True, select=select) as selected:
        root = next(iter(selected), None)
        if root is None:
            raise SnapshotError(f"packed snapshot subtree is missing: {prefix}")
        if root["path"] != prefix or root["kind"] != "directory":
            raise SnapshotError(f"packed snapshot subtree is not a directory: {prefix}")
        yield selected


def _subtree_destination(
    root: Path, subtree: PurePosixPath, row: Mapping[str, Any]
) -> Path:
    relative = PurePosixPath(str(row["path"])).relative_to(subtree)
    return root.joinpath(*relative.parts)


def _verify_materialized_subtree(
    materialized_path: Path,
    subtree: PurePosixPath,
    entries: Iterable[dict[str, Any]],
) -> dict[str, int]:
    expected_counts = {"files": 0, "directories": 0, "symlinks": 0, "logical_bytes": 0}
    for row in entries:
        path = _subtree_destination(materialized_path, subtree, row)
        kind = row["kind"]
        info = path.lstat()
        if kind == "directory":
            if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != row["mode"]:
                raise SnapshotError(
                    f"materialized subtree directory is missing: {path}"
                )
            if row["path"] != subtree.as_posix():
                expected_counts["directories"] += 1
        elif kind == "symlink":
            if not path.is_symlink() or os.readlink(path) != row["target"]:
                raise SnapshotError(f"materialized subtree symlink differs: {path}")
            expected_counts["symlinks"] += 1
        elif kind == "file":
            if (not stat.S_ISREG(info.st_mode) or info.st_size != int(row["size"])
                    or stat.S_IMODE(info.st_mode) != row["mode"]):
                raise SnapshotError(f"materialized subtree file differs: {path}")
            if sha256_file(path) != row["sha256"]:
                raise SnapshotError(
                    f"materialized subtree file checksum mismatch: {path}"
                )
            expected_counts["files"] += 1
            expected_counts["logical_bytes"] += int(row["size"])
        else:  # pragma: no cover - full inventory validation owns this guard.
            raise SnapshotError(f"invalid materialized subtree kind: {kind!r}")
    actual = scan_tree(materialized_path)
    for key, expected in expected_counts.items():
        if int(actual[key]) != expected:
            raise SnapshotError(
                f"materialized subtree {key} mismatch: expected {expected}, "
                f"got {actual[key]}"
            )
    return expected_counts


def fetch_packed_subtree(
    sync_root: Path,
    materialized_root: Path,
    resolved: ResolvedSnapshot,
    subtree: str,
    *,
    _workspace_budget_root: Path | None = None,
) -> Path:
    """Atomically materialize one verified directory from a packed snapshot.

    Large migration snapshots can contain many unrelated datasets.  This keeps
    the same manifest, inventory, object, and per-file checksum authority as a
    full fetch while avoiding extraction of unrelated bytes.
    """
    sync_root = sync_root.resolve()
    materialized_root = materialized_root.resolve()
    if _paths_overlap(sync_root, materialized_root):
        raise SnapshotError("materialized root must be outside the packed sync root")
    relative_subtree = _safe_relative_path(subtree, "subtree")
    manifest = resolved.manifest
    _validate_manifest(manifest)
    if sha256_file(resolved.manifest_path) != resolved.manifest_sha256:
        raise SnapshotError(
            f"manifest changed after resolution: {resolved.manifest_path}"
        )
    _validate_object_presence(sync_root, manifest)
    with _subtree_entries(sync_root, manifest, relative_subtree) as selected:
        return _materialize_verified_subtree(sync_root, materialized_root, resolved, relative_subtree, selected,
                                             _workspace_budget_root)


def _materialize_verified_subtree(sync_root, materialized_root, resolved, relative_subtree, selected, budget_root):
    from stockagent.data_sync.cache_capacity import reserve_cache_write

    manifest = resolved.manifest
    dataset = validate_slug(str(manifest["dataset"]), "dataset")
    snapshot_id = validate_slug(str(manifest["snapshot_id"]), "snapshot_id")
    target = materialized_root / dataset / snapshot_id
    target = target.joinpath(*relative_subtree.parts)
    if target.resolve() != target:
        raise SnapshotError("materialized subtree has a redirected destination")
    ready_name = hashlib.sha256(relative_subtree.as_posix().encode()).hexdigest()[:16]
    ready_path = target.parent / f".{target.name}.{ready_name}.READY.json"
    lock_path = (
        materialized_root
        / ".locks"
        / f"fetch-{dataset}-{snapshot_id}-subtree-{ready_name}.lock"
    )
    growth = (sum(int(row["size"]) + 8192 for row in selected if row["kind"] == "file")
              + len(selected) * 4096 + 1024**2)
    with _exclusive_lock(lock_path), reserve_cache_write(
            budget_root or materialized_root, key=f"{materialized_root}:{resolved.manifest_sha256}:{ready_name}",
            maximum_growth_bytes=growth, family="materialized", enabled=not target.exists()):
        if target.exists():
            counts = _verify_materialized_subtree(target, relative_subtree, selected)
            if not ready_path.exists():
                atomic_write_json(
                    ready_path,
                    {
                        "snapshot_id": snapshot_id,
                        "manifest_sha256": resolved.manifest_sha256,
                        "subtree": relative_subtree.as_posix(),
                        "counts": counts,
                        "verified_at": _utc_iso_from_ns(time.time_ns()),
                    },
                )
            return target

        target.parent.mkdir(parents=True, exist_ok=True)
        staging = target.parent / f".{target.name}.partial.{uuid.uuid4().hex}"
        staging.mkdir()
        try:
            object_by_hash = {
                str(item["sha256"]): item for item in manifest["archive"]["objects"]
            }
            selected_object_hashes = {
                digest
                for row in selected
                if row["kind"] == "file"
                for digest, _ in _storage_extents(row["storage"], int(row["size"]))
            }
            for object_sha in sorted(selected_object_hashes):
                item = object_by_hash[object_sha]
                object_path = _read_object_path(
                    sync_root, str(item["relpath"]), "object relpath"
                )
                if _installed_object_sha256(sync_root, object_path) != object_sha:
                    raise SnapshotError(
                        f"packed object checksum mismatch: expected {object_sha}, "
                        f"got corrupt object {object_path}"
                    )
            for row in selected:
                if row["kind"] == "directory":
                    path = _subtree_destination(staging, relative_subtree, row)
                    path.mkdir(parents=True, exist_ok=True)
                    path.chmod(int(row["mode"]))
            for row in selected:
                path = _subtree_destination(staging, relative_subtree, row)
                path.parent.mkdir(parents=True, exist_ok=True)
                if row["kind"] == "symlink":
                    path.symlink_to(str(row["target"]))
            _materialize_regular_files(sync_root, manifest, selected,
                lambda row: _subtree_destination(staging, relative_subtree, row),
                d_primary_native_blob_reads=False, d_primary_native_pack_reads=False, durable=True)
            counts = _verify_materialized_subtree(staging, relative_subtree, selected)
            os.replace(staging, target)
            _fsync_directory(target.parent)
        except Exception:
            # Keep the partial tree for diagnosis; it is never treated as ready.
            raise
        atomic_write_json(
            ready_path,
            {
                "snapshot_id": snapshot_id,
                "manifest_sha256": resolved.manifest_sha256,
                "inventory_sha256": manifest["archive"]["inventory"]["sha256"],
                "subtree": relative_subtree.as_posix(),
                "counts": counts,
                "verified_at": _utc_iso_from_ns(time.time_ns()),
            },
        )
        return target


@contextlib.contextmanager
def use_packed_subtree(sync_root: Path, resolved: ResolvedSnapshot, subtree: str):
    """Keep one verified working directory on E for the lifetime of its consumer."""
    from stockagent.data_sync.workspace_volume import demand_archive_root

    cold = sync_root.absolute()
    workspace = demand_archive_root(cold, create=True)
    if workspace is None:
        raise SnapshotError("automatic subtree reads require an enrolled D archive and E workspace")
    dataset = validate_slug(resolved.manifest["dataset"], "dataset")
    snapshot_id = validate_slug(resolved.manifest["snapshot_id"], "snapshot_id")
    if cold == Path('/srv/stockagent-packed'):
        from scripts.run_drive_migration_spool import return_for_reader
        return_for_reader(cold, dataset, snapshot_id)
    with tempfile.TemporaryDirectory(dir=workspace, prefix=".subtree-") as temporary:
        with contextlib.ExitStack() as readers:
            for name in ("publish-retention-global.lock", f"publish-{dataset}.lock"):
                readers.enter_context(_try_publication_lock(cold/".local-state/locks"/name, shared=True))
            fixed = resolve_packed_snapshot_id(cold, dataset, snapshot_id, require_objects=False)
            if fixed.manifest_sha256 != resolved.manifest_sha256:
                raise SnapshotError("fixed subtree manifest changed before the demand read")
            target = fetch_packed_subtree(cold, Path(temporary), fixed, subtree, _workspace_budget_root=workspace)
        yield target


def fetch_packed_snapshot(
    sync_root: Path,
    materialized_root: Path,
    resolved: ResolvedSnapshot,
    *,
    d_primary_native_blob_reads: bool = False,
    d_primary_native_pack_reads: bool = False,
    verification_only: bool = False,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> Path:
    from stockagent.data_sync.cache_capacity import reserve_cache_write

    if type(verification_only) is not bool:
        raise SnapshotError("private verification reconstruction requires an explicit boolean")
    if verification_only:
        parent = materialized_root.absolute()
        before = parent.lstat()
        if (parent.resolve() != parent or not stat.S_ISDIR(before.st_mode)
                or before.st_uid != os.geteuid() or stat.S_IMODE(before.st_mode) != 0o700
                or any(parent.iterdir())):
            raise SnapshotError("verification reconstruction requires a fresh private scratch directory")
    sync_root = sync_root.resolve()
    materialized_root = materialized_root.resolve()
    if _paths_overlap(sync_root, materialized_root):
        raise SnapshotError("materialized root must be outside the packed sync root")
    manifest = resolved.manifest
    dataset = validate_slug(str(manifest["dataset"]), "dataset")
    snapshot_id = validate_slug(str(manifest["snapshot_id"]), "snapshot_id")
    dataset_root = materialized_root / dataset
    target = dataset_root / snapshot_id
    ready_path = dataset_root / f".{snapshot_id}.READY.json"
    lock_path = materialized_root / ".locks" / f"fetch-{dataset}-{snapshot_id}.lock"
    growth = (int(manifest["source"]["logical_bytes"])
              + sum(int(manifest["source"][name]) for name in ("files", "directories", "symlinks"))
              * 8192 + 1024**2)
    with _exclusive_lock(lock_path), reserve_cache_write(
            materialized_root, key=resolved.manifest_sha256,
            maximum_growth_bytes=growth, family="materialized",
            enabled=not target.exists()), _verified_packed_inventory(sync_root, resolved,
            d_primary_native_blob_reads=d_primary_native_blob_reads,
            d_primary_native_pack_reads=d_primary_native_pack_reads,
            progress=progress) as (entries, verification):
        if target.exists():
            _verify_materialized(target, manifest, entries,
                                 **({'progress': progress} if progress is not None else {}))
            if not ready_path.exists():
                atomic_write_json(
                    ready_path,
                    {
                        "snapshot_id": snapshot_id,
                        "manifest_sha256": resolved.manifest_sha256,
                        "verified_at": _utc_iso_from_ns(time.time_ns()),
                    },
                )
            return target
        dataset_root.mkdir(parents=True, exist_ok=True)
        staging = dataset_root / f".{snapshot_id}.partial.{uuid.uuid4().hex}"
        staging.mkdir()
        copied_files = copied_bytes = 0
        def report_copy(row):
            nonlocal copied_files, copied_bytes
            copied_files += 1
            copied_bytes += int(row['size'])
            if progress is not None:
                progress({'stage': 'materialize-cold-archive', 'completed_items': copied_files,
                          'total_items': manifest['source']['files'], 'completed_bytes': copied_bytes,
                          'total_bytes': manifest['source']['logical_bytes']})
        if progress is not None:
            progress({'stage': 'materialize-cold-archive', 'completed_items': 0,
                      'total_items': manifest['source']['files'], 'completed_bytes': 0,
                      'total_bytes': manifest['source']['logical_bytes']})
        try:
            for row in entries:
                if row["kind"] == "directory":
                    path = staging.joinpath(*PurePosixPath(row["path"]).parts)
                    path.mkdir(parents=True, exist_ok=True)
                    path.chmod(int(row["mode"]))
            for row in entries:
                path = staging.joinpath(*PurePosixPath(row["path"]).parts)
                path.parent.mkdir(parents=True, exist_ok=True)
                if row["kind"] == "symlink":
                    path.symlink_to(str(row["target"]))
            _materialize_regular_files(
                sync_root, manifest, entries,
                lambda row: staging.joinpath(*PurePosixPath(row["path"]).parts),
                d_primary_native_blob_reads=d_primary_native_blob_reads,
                d_primary_native_pack_reads=d_primary_native_pack_reads,
                durable=not verification_only, on_copy=report_copy,
            )
            _verify_materialized(staging, manifest, entries,
                                 **({'progress': progress} if progress is not None else {}))
            if verification_only:
                # This is an ephemeral, fully SHA-verified reconstruction,
                # never a managed target/READY. The caller must still decode
                # and validate all originals before persisting its cold proof.
                return staging
            os.replace(staging, target)
            _fsync_directory(dataset_root)
        except Exception:
            # Keep the partial tree for diagnosis; it is never treated as ready.
            raise
        atomic_write_json(
            ready_path,
            {
                "snapshot_id": snapshot_id,
                "manifest_sha256": resolved.manifest_sha256,
                "inventory_sha256": verification["inventory_sha256"],
                "verified_at": _utc_iso_from_ns(time.time_ns()),
            },
        )
        return target


def _check_packed_read_authority(sync_root: Path) -> None:
    if (sync_root / ".stockagent-d-mount-required").exists():
        raise SnapshotError("D-backed cold volume is not mounted; cannot recreate its authority")
    if sync_root in {Path("/srv/stockagent-packed"), Path("/srv/stockagent-packed/.local-state/private-history")}:
        from stockagent.data_sync.cold_primary import check_packed_read_mount
        check_packed_read_mount(Path("/srv/stockagent-packed"))


@contextlib.contextmanager
def _existing_packed_publication_owner(sync_root: Path, *, shared: bool = False):
    """Borrow, never recreate, the publisher/retention owner's exact inode."""
    owner = sync_root / ".local-state/locks/publish-retention-global.lock"
    try:
        before = owner.lstat()
        if (owner.resolve(strict=True) != owner or not stat.S_ISREG(before.st_mode)
                or before.st_nlink != 1):
            raise SnapshotError("flat restore requires the existing canonical publication owner")
        descriptor = os.open(owner, os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as error:
        raise SnapshotError("flat restore cannot open its existing publication owner") from error

    def check_owner():
        try:
            current, held = owner.lstat(), os.fstat(descriptor)
            if (owner.resolve(strict=True) != owner or not stat.S_ISREG(current.st_mode)
                    or held.st_nlink != 1 or current.st_nlink != 1
                    or _source_stat(current) != _source_stat(before)
                    or _source_stat(held) != _source_stat(before)):
                raise SnapshotError("flat restore publication owner changed")
        except OSError as error:
            raise SnapshotError("flat restore publication owner disappeared") from error

    try:
        check_owner()
        fcntl.flock(descriptor, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
        check_owner()  # A replaced pathname is not serialized by this old FD.
        _check_packed_read_authority(sync_root)
        yield
        check_owner()
        _check_packed_read_authority(sync_root)
    finally:
        os.close(descriptor)


@dataclasses.dataclass(frozen=True, slots=True)
class _VerifiedPackedFiles:
    data: dict[str, bytes]
    entries: tuple[dict[str, Any], ...]
    objects: dict[str, dict[str, Any]]
    check_generation: Callable[[], None]
    transfer_identity: tuple | None = None


def _packed_read_identity(sync_root, resolved, names, maximum_bytes, maximum_object_bytes):
    return (str(sync_root), resolved.manifest_sha256,
        hashlib.sha256(_canonical_json_bytes(resolved.manifest)).hexdigest(),
        tuple(sorted(names)), maximum_bytes, maximum_object_bytes)


def _bounded_read_metadata_digest(entries, objects):
    # Use the native JSON encoder for this bounded metadata, not a Python
    # fragment iterator on every generation fence. The canonical bytes/digest
    # are identical; oversized metadata never grants a transferable read proof.
    raw = json.dumps({'entries': entries, 'objects': objects},
        ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(raw).hexdigest() if len(raw) <= 8 * 1024**2 else None


def read_packed_files(
    sync_root: Path,
    resolved: ResolvedSnapshot,
    *,
    names: Iterable[str],
    maximum_bytes: int,
    maximum_object_bytes: int,
) -> dict[str, bytes]:
    """Read bounded exact originals without creating a hot materialization.

    The fixed inventory, selected objects and each requested original are fully
    verified. This does not prove recovery of unselected files in the release.
    """
    return _read_packed_files_verified(sync_root, resolved, names=names,
        maximum_bytes=maximum_bytes, maximum_object_bytes=maximum_object_bytes).data


def _read_packed_files_verified(
    sync_root: Path,
    resolved: ResolvedSnapshot,
    *,
    names: Iterable[str],
    maximum_bytes: int,
    maximum_object_bytes: int,
    capture_read_proof: bool = False,
) -> _VerifiedPackedFiles:
    """Read bounded exact originals without creating a hot materialization.

    Validate the fixed complete inventory, then hash only the selected encoded
    objects once and consume requested originals through the normal extraction
    engine. A shared lease on the existing publication/retention inode excludes
    GC while admitting immutable publishers. This proves the requested bytes,
    never availability or recovery of unselected files in the full release.
    """
    if (type(maximum_bytes) is not int or not 0 < maximum_bytes <= 64 * 1024**2
            or type(maximum_object_bytes) is not int or not 0 < maximum_object_bytes <= 4 * 1024**3
            or isinstance(names, (str, bytes))):
        raise SnapshotError("packed memory read requires explicit bounded byte and name selections")
    selected_names = set()
    for name in names:
        if not isinstance(name, str):
            raise SnapshotError("packed memory read requires literal relative names")
        relative = _safe_relative_path(name, "packed memory read").as_posix()
        if relative != name or relative in selected_names or len(selected_names) >= 4096:
            raise SnapshotError("packed memory read names are noncanonical, duplicated or exceed the bound")
        selected_names.add(relative)
    if not selected_names:
        raise SnapshotError("packed memory read needs at least one original file")
    sync_root = sync_root.absolute()
    _check_packed_read_authority(sync_root)
    sync_root = sync_root.resolve()
    _check_packed_read_authority(sync_root)

    directories = {}
    placed_boundaries = {}

    def placed_object(relative, label='object relpath'):
        path = _read_object_path(sync_root, relative, label)
        if not path.is_relative_to(sync_root):
            from stockagent.data_sync.packed_object_placement import WORKSPACE
            if not path.is_relative_to(WORKSPACE/'archives'):
                raise SnapshotError('packed memory read placed path is not an E archive')
            placed_boundaries[path] = WORKSPACE
        return path

    def directory_signature(path):
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise SnapshotError("packed memory read ancestor is redirected or not a directory")
        # Legitimate immutable publishers may add siblings; directory clocks
        # and link counts therefore are not generation identities here.
        return (info.st_dev, info.st_ino, info.st_mode)

    def signature(path):
        boundary = placed_boundaries.get(path, sync_root)
        try:
            relative = path.relative_to(boundary).as_posix()
        except ValueError as error:
            raise SnapshotError("packed memory read path is outside cold authority") from error
        _safe_relative_path(relative, "packed memory read metadata/object")
        parent = path.parent
        while parent not in directories:
            directories[parent] = directory_signature(parent)
            if parent == boundary:
                break
            parent = parent.parent
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise SnapshotError("packed memory read metadata/object is redirected or not regular")
        return (_source_stat(info), info.st_mode, info.st_nlink)

    with _existing_packed_publication_owner(sync_root, shared=True):
        owner_path = sync_root / '.local-state' / 'locks' / 'publish-retention-global.lock'
        owner_before = signature(owner_path)
        manifest_path = resolved.manifest_path.absolute()
        manifest_before = signature(manifest_path)
        if not 0 < manifest_before[0][2] <= 16 * 1024**2:
            raise SnapshotError("packed memory read manifest exceeds its metadata bound")
        descriptor = os.open(manifest_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
        with os.fdopen(descriptor, "rb") as handle:
            opened = os.fstat(handle.fileno())
            if (_source_stat(opened), opened.st_mode, opened.st_nlink) != manifest_before:
                raise SnapshotError("packed memory read manifest changed while opening")
            manifest_bytes = handle.read(16 * 1024**2 + 1)
            closed = os.fstat(handle.fileno())
            if (len(manifest_bytes) != manifest_before[0][2]
                    or (_source_stat(closed), closed.st_mode, closed.st_nlink) != manifest_before):
                raise SnapshotError("packed memory read manifest changed while reading")
        if (signature(manifest_path) != manifest_before
                or hashlib.sha256(manifest_bytes).hexdigest() != resolved.manifest_sha256):
            raise SnapshotError("packed memory read manifest changed after resolution")
        manifest = json.loads(manifest_bytes)
        _validate_manifest(manifest)
        if manifest != resolved.manifest:
            raise SnapshotError("packed memory read resolved manifest differs from its fixed bytes")
        expected_manifest = _path_under(sync_root,
            f'manifests/{manifest["dataset"]}/{manifest["snapshot_id"]}.json', "manifest relpath")
        if manifest_path != expected_manifest:
            raise SnapshotError("packed memory read manifest is outside its fixed cold namespace")
        inventory_path = placed_object(manifest["archive"]["inventory"]["relpath"], "inventory relpath")
        inventory_before = signature(inventory_path)
        if inventory_before[0][2] != int(manifest["archive"]["inventory"]["bytes"]):
            raise SnapshotError("packed memory read inventory size differs")
        with _open_inventory(sync_root, manifest) as entries:
            _validate_inventory(manifest, entries, retain_object_members=False)
            selected = [row for row in entries if row["path"] in selected_names]
        if (len(selected) != len(selected_names) or any(row["kind"] != "file" for row in selected)
                or sum(int(row["size"]) for row in selected) > maximum_bytes):
            raise SnapshotError("packed memory read selection is missing, non-file or exceeds admitted bytes")
        objects = {str(row["sha256"]): row for row in manifest["archive"]["objects"]}
        if manifest['schema_version'] == 4:
            from stockagent.data_sync.packed_sqlite_delta import object_ids
            required = set().union(*(object_ids(row) for row in selected))
        else:
            required = {digest for row in selected for digest, _ in _storage_extents(row["storage"], int(row["size"]))}
        if (len(required) > 256
                or sum(int(objects[digest]["bytes"]) for digest in required) > maximum_object_bytes):
            raise SnapshotError("packed memory read selected encoded objects exceed admitted bytes/count")
        observed = {}
        for digest in sorted(required):
            item = objects[digest]
            path = placed_object(item["relpath"], "object relpath")
            before = signature(path)
            if before[0][2] != int(item["bytes"]) or sha256_file(path) != digest or signature(path) != before:
                raise SnapshotError("packed memory read selected object checksum/size/generation mismatch")
            observed[path] = before
        result = {}

        def consume(input_stream, row):
            with io.BytesIO() as output:
                for block in _verified_member_blocks(input_stream, int(row["size"]), str(row["sha256"]), label=row["path"]):
                    output.write(block)
                result[row["path"]] = output.getvalue()

        try:
            _materialize_indexed_files(sync_root, manifest, selected, None,
                d_primary_native_blob_reads=False, d_primary_native_pack_reads=False,
                durable=False, on_copy=None, durability_queue=None, consume_file=consume)
        except (zipfile.BadZipFile, EOFError) as error:
            raise SnapshotError("packed memory read selected original failed decoding") from error
        selected_objects = {digest: dict(objects[digest]) for digest in required}
        metadata_digest = (_bounded_read_metadata_digest(selected, selected_objects) if capture_read_proof else None)
        def check_generation():
            _check_packed_read_authority(sync_root)
            if metadata_digest is not None and _bounded_read_metadata_digest(selected, selected_objects) != metadata_digest:
                raise SnapshotError('packed original read proof metadata changed')
            if signature(owner_path) != owner_before:
                raise SnapshotError('packed memory read publication owner changed')
            if (signature(manifest_path) != manifest_before
                    or signature(inventory_path) != inventory_before
                    or any(signature(path) != before for path, before in observed.items())
                    or any(directory_signature(path) != before for path, before in directories.items())):
                raise SnapshotError("packed memory read generation changed during original reconstruction")

        if set(result) != selected_names:
            raise SnapshotError('packed memory read did not reconstruct the exact selection')
        check_generation()
        return _VerifiedPackedFiles(result, tuple(selected), selected_objects, check_generation,
            _packed_read_identity(sync_root, resolved, selected_names, maximum_bytes, maximum_object_bytes)
            if metadata_digest is not None else None)


@dataclasses.dataclass(slots=True)
class _PreparedRetainedSource:
    entries: tuple[dict[str, Any], ...]
    objects: dict[str, dict[str, Any]]
    check_generation: Callable[[], None]
    physical_entries: tuple[_SourceEntry, ...] = ()


def _prepare_retained_source_files(sync_root, dataset, source, request, physical_entries, *, excluded_subtrees):
    """Validate the bounded raw union before hashing any current-source payload.

    This initial contract retains regular raw files only. Their directories
    remain real directories in the workspace; missing parents and symlinks are
    rejected rather than guessed into a new source tree.
    """
    if (request.release.manifest.get('dataset') != dataset
            or len(physical_entries) > MAX_PACK_MEMBERS
            or not isinstance(request.names, tuple)
            or type(request.maximum_bytes) is not int or not 0 < request.maximum_bytes <= 64 * 1024**2
            or type(request.maximum_object_bytes) is not int or not 0 < request.maximum_object_bytes <= 4 * 1024**3
            or any(not isinstance(name, str) or not name.startswith('raw/')
                   or _is_excluded(name, excluded_subtrees) for name in request.names)):
        raise SnapshotError('retained raw history requires the same dataset and a bounded complete workspace')
    physical = {entry.path: entry.kind for entry in physical_entries}
    if 'symlink' in physical.values():
        raise SnapshotError('bounded retained raw workspaces cannot contain symlinks')
    for name in request.names:
        relative = _safe_relative_path(name, 'retained original name')
        if name in physical and physical[name] != 'file':
            raise SnapshotError('retained raw name collides with a non-file current entry')
        if any(physical.get(parent.as_posix()) != 'directory'
               for parent in relative.parents if parent != PurePosixPath('.')):
            raise SnapshotError('retained raw parent directories must remain in the physical workspace')
    if len(set(physical).union(request.names)) > MAX_PACK_MEMBERS:
        raise SnapshotError('retained raw logical inventory exceeds its metadata bound')
    verified = request._verified_read
    if verified is not None:
        if (not isinstance(verified, _VerifiedPackedFiles)
                or verified.transfer_identity != _packed_read_identity(sync_root, request.release,
                    request.names, request.maximum_bytes, request.maximum_object_bytes)):
            raise SnapshotError('retained source original read proof has a different fixed identity/admission')
        # The publisher already holds its original retention lease. Recheck all
        # leaf/ancestor generations and the sealed metadata before reuse, then
        # again after inventory commit. This is not persistent cached acceptance.
        verified.check_generation()
    else:
        verified = _read_packed_files_verified(sync_root, request.release, names=request.names,
            maximum_bytes=request.maximum_bytes, maximum_object_bytes=request.maximum_object_bytes)
    # Keep only storage mappings/guard here. An independent read's temporary
    # payload dictionary naturally expires; never clear the collector's dict.
    return _PreparedRetainedSource(verified.entries, verified.objects, verified.check_generation)


def _merge_virtual_base(entries, summary, virtual_base):
    """Create a complete logical tree from an immutable base and E delta.

    Only prior inventory rows and already sealed object references are reused;
    no old payload is decompressed or read back.  The caller holds the original
    dataset/retention locks and separately fences the current physical source.
    """
    entries.extend(virtual_base)
    entries.sort(key=lambda entry: entry.path)
    try:
        if entries.spilled:
            summary.update(entries.portable_union_summary())
            return
        entries.require_directory_parents()
    except ValueError as error:
        raise SnapshotError(str(error)) from error
    portable = hashlib.sha256()
    counts = {'files': 0, 'directories': 0, 'symlinks': 0, 'logical_bytes': 0}
    for entry in entries.in_portable_walk_order():
        if entry.kind == 'file':
            counts['files'] += 1
            counts['logical_bytes'] += entry.size
            kind = b'F'
        elif entry.kind == 'directory':
            counts['directories'] += 1
            kind = b'D'
        else:
            raise SnapshotError('incremental logical base contains an unsupported symlink')
        portable.update(kind + b'\0' + entry.path.encode('utf-8', errors='surrogateescape') + b'\0'
                        + str(entry.size if entry.kind == 'file' else 0).encode('ascii') + b'\0\n')
    summary.update(counts, portable_fingerprint_sha256=portable.hexdigest())


def _merge_retained_source_files(entries, summary, retained):
    # Capture the final fully hashed physical cohort, including frozen/atomic
    # controls, before adding virtual originals. Its stability fence stays exact.
    retained.physical_entries = tuple(entries)
    complete = {entry.path: entry for entry in retained.physical_entries}
    for row in retained.entries:
        if row['path'] not in complete:
            original = _SourceEntry(path=row['path'], kind='file', mode=row['mode'],
                size=row['size'], sha256=row['sha256'], storage=dict(row['storage']))
            entries.append(original)
            complete[original.path] = original
    entries.sort(key=lambda entry: entry.path)
    children = {}
    for name, entry in complete.items():
        parent = PurePosixPath(name).parent.as_posix()
        children.setdefault(parent, []).append(entry)
    portable = hashlib.sha256()
    pending = ['.']
    seen = 0
    while pending:
        parent = pending.pop()
        siblings = children.get(parent, ())
        directories = sorted((entry for entry in siblings if entry.kind == 'directory'), key=lambda entry: entry.path)
        files = sorted((entry for entry in siblings if entry.kind == 'file'), key=lambda entry: entry.path)
        # Match scan_tree/os.walk: child directories, then files, then visit
        # sorted child directories depth first. Sorted inventory order differs.
        for entry in itertools.chain(directories, files):
            portable.update(('D' if entry.kind == 'directory' else 'F').encode('ascii')
                + b'\0' + entry.path.encode('utf-8', errors='surrogateescape') + b'\0'
                + str(entry.size if entry.kind == 'file' else 0).encode('ascii') + b'\0\n')
            seen += 1
        pending.extend(entry.path for entry in reversed(directories))
    if seen != len(complete):
        raise SnapshotError('retained raw logical inventory is not a complete regular-file tree')
    summary['portable_fingerprint_sha256'] = portable.hexdigest()
    summary['files'] = sum(entry.kind == 'file' for entry in complete.values())
    summary['directories'] = sum(entry.kind == 'directory' for entry in complete.values())
    summary['symlinks'] = 0
    summary['logical_bytes'] = sum(entry.size for entry in complete.values() if entry.kind == 'file')


def stage_packed_root_files(
    sync_root: Path,
    destination_root: Path,
    resolved: ResolvedSnapshot,
    *,
    expected_names: Iterable[str],
    maximum_bytes: int,
    d_primary_native_blob_reads: bool = False,
    d_primary_native_pack_reads: bool = False,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Restore an entire small root-file release without a second hot tree.

    Files get fresh, exclusive temporary names in the consumer's namespace;
    existing files and unknown names are untouched. The caller must own its
    original key lock and reserve the complete growth BEFORE calling, then
    validate its ABI and commit or retire only these exact temporary files.
    Failed stages are retained and remain visible to namespace byte accounting.
    No managed materialization, READY, cold binding or consumer commit is made.
    """
    names = _normalize_included_root_files(expected_names)
    if names is None or type(maximum_bytes) is not int or not 0 < maximum_bytes < 2**63:
        raise SnapshotError("flat restore requires explicit root names and a positive byte bound")
    sync_root, root = sync_root.absolute(), destination_root.absolute()
    _check_packed_read_authority(sync_root)
    requested_root, sync_root = sync_root, sync_root.resolve()
    if sync_root != requested_root:
        _check_packed_read_authority(sync_root)
    if root.resolve(strict=True) != root or _paths_overlap(sync_root, root):
        raise SnapshotError("flat restore destination must be real and outside cold authority")
    before = root.lstat()
    if (not stat.S_ISDIR(before.st_mode) or before.st_uid != os.geteuid()
            or before.st_mode & 0o022):
        raise SnapshotError("flat restore requires a private-owner destination")

    def check_root():
        after = root.lstat()
        if (root.resolve(strict=True) != root
                or (after.st_dev, after.st_ino, after.st_mode, after.st_uid)
                != (before.st_dev, before.st_ino, before.st_mode, before.st_uid)):
            raise SnapshotError("flat restore destination directory changed")

    manifest = resolved.manifest
    _validate_manifest(manifest)
    source = manifest["source"]
    selection = source.get("selection", {})
    if (not isinstance(selection, Mapping) or selection.get("included_root_files") != list(names)
            or type(source.get("files")) is not int or source["files"] != len(names)
            or type(source.get("logical_bytes")) is not int
            or not 0 <= source["logical_bytes"] <= maximum_bytes
            or sum(int(item["bytes"]) for item in manifest["archive"]["objects"])
            > 2 * maximum_bytes + 1024**2):
        raise SnapshotError("flat restore requires the complete bounded root-file release")
    prefix = f".packed-stage-{uuid.uuid4().hex}-"
    name_max = os.pathconf(root, "PC_NAME_MAX")
    if any(len(os.fsencode(prefix + name)) > name_max for name in names):
        raise SnapshotError("flat restore temporary name exceeds the destination bound")
    paths = {name: root / (prefix + name) for name in names}
    # Retention cannot retire an object between fixed-release verification and
    # its streamed reconstruction. Do not create a new lock or moving head.
    with _existing_packed_publication_owner(sync_root):
        check_root()
        verification = verify_packed_snapshot(
            sync_root, resolved, d_primary_native_blob_reads=d_primary_native_blob_reads,
            d_primary_native_pack_reads=d_primary_native_pack_reads,
            **({"progress": progress} if progress is not None else {}))
        entries = _load_inventory(sync_root, manifest)
        _validate_inventory(manifest, entries)
        if sorted(row["path"] for row in entries) != list(names):
            raise SnapshotError("flat restore inventory differs from requested complete scope")
        check_root()
        _materialize_regular_files(
            sync_root, manifest, entries, lambda row: paths[row["path"]],
            d_primary_native_blob_reads=d_primary_native_blob_reads,
            d_primary_native_pack_reads=d_primary_native_pack_reads, durable=True,
        )
        for row in entries:
            path = paths[row["path"]]
            info = path.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_size != int(row["size"])
                    or stat.S_IMODE(info.st_mode) != int(row["mode"])
                    or info.st_nlink != 1 or info.st_uid != os.geteuid()
                    or sha256_file(path) != row["sha256"]
                    or _source_stat(path.lstat()) != _source_stat(info)):
                raise SnapshotError(f"flat reconstructed file differs: {path}")
        check_root()
        _fsync_directory(root)
        return {"contract": "packed_explicit_root_file_stage_v1", "files": paths,
                "snapshot_id": manifest["snapshot_id"], "manifest_sha256": resolved.manifest_sha256,
                "inventory_sha256": verification["inventory_sha256"],
                "logical_bytes": source["logical_bytes"], "managed_materialization_created": False,
                "consumer_commit": False, "failure_policy": "retain_exact_private_stages"}


def resolve_packed_pin(
    sync_root: Path,
    pin_path: Path,
    *,
    expected_dataset: str | None = None,
    maximum_pin_bytes: int = MAX_PACKED_PIN_BYTES,
    require_objects: bool = True,
) -> ResolvedSnapshot:
    """Read the standard pin's exact release, never the current/moving head.

    A pin is a fixed binding, not source/consumer acceptance or permission to
    evict. Validate its bounded bytes and immutable manifest independently;
    subsequent staging still checks every object and reconstructed file.
    """
    if type(maximum_pin_bytes) is not int or not 0 < maximum_pin_bytes <= MAX_PACKED_PIN_BYTES:
        raise SnapshotError("packed pin needs a positive bounded metadata size")
    if type(require_objects) is not bool:
        raise SnapshotError('packed pin object presence policy must be an explicit boolean')
    if expected_dataset is not None:
        if not isinstance(expected_dataset, str):
            raise SnapshotError("expected pin dataset must be explicit")
        validate_slug(expected_dataset, "expected pin dataset")
    pin_path = pin_path.absolute()
    try:
        before = pin_path.lstat()
        if (pin_path.resolve(strict=True) != pin_path or not stat.S_ISREG(before.st_mode)
                or before.st_nlink != 1 or not 0 < before.st_size <= maximum_pin_bytes):
            raise SnapshotError("untrusted or oversized packed pin")
        descriptor = os.open(pin_path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            raw = os.read(descriptor, maximum_pin_bytes + 1)
            if (_source_stat(os.fstat(descriptor)) != _source_stat(before)
                    or _source_stat(pin_path.lstat()) != _source_stat(before)
                    or len(raw) != before.st_size):
                raise SnapshotError("packed pin changed during read")
        finally:
            os.close(descriptor)

        def unique_fields(pairs):
            value = {}
            for key, item in pairs:
                if key in value:
                    raise SnapshotError("duplicate packed pin field")
                value[key] = item
            return value

        pin = json.loads(raw, object_pairs_hook=unique_fields)
        if (not isinstance(pin, dict)
                or set(pin) != {"schema_version", "resolved_at", "manifest_sha256", "manifest"}
                or type(pin["schema_version"]) is not int or pin["schema_version"] != 1
                or not isinstance(pin["resolved_at"], str) or not 0 < len(pin["resolved_at"]) <= 64
                or not isinstance(pin["manifest"], dict)):
            raise SnapshotError("unsupported packed pin schema")
        _validate_manifest(pin["manifest"])
        wanted_sha = _validate_hash(pin["manifest_sha256"], "pin manifest SHA-256")
        dataset = pin["manifest"]["dataset"]
        if expected_dataset is not None and dataset != expected_dataset:
            raise SnapshotError("packed pin belongs to another dataset")
        sync_root = sync_root.absolute()
        _check_packed_read_authority(sync_root)
        requested_root, sync_root = sync_root, sync_root.resolve()
        if sync_root != requested_root:
            _check_packed_read_authority(sync_root)
        fixed = resolve_packed_snapshot_id(sync_root, dataset, pin["manifest"]["snapshot_id"],
                                          require_objects=require_objects)
        if fixed.manifest_sha256 != wanted_sha or fixed.manifest != pin["manifest"]:
            raise SnapshotError("packed pin differs from its exact immutable manifest")
        if _source_stat(pin_path.lstat()) != _source_stat(before):
            raise SnapshotError("packed pin changed during fixed resolution")
        return fixed
    except (OSError, ValueError, TypeError, KeyError, RecursionError) as error:
        raise SnapshotError(f"cannot resolve exact packed pin: {error}") from error


def write_packed_pin(path: Path, resolved: ResolvedSnapshot, *, exclusive: bool = False) -> None:
    if type(exclusive) is not bool:
        raise SnapshotError("exclusive packed pin creation must be an explicit boolean")
    value = {
        "schema_version": 1,
        "resolved_at": _utc_iso_from_ns(time.time_ns()),
        "manifest_sha256": resolved.manifest_sha256,
        "manifest": resolved.manifest,
    }
    if not exclusive:
        atomic_write_json(path, value)
        return
    # Preserve the existing standard pin format and durable writer. link(2)
    # installs its complete inode without replacing an unexpected existing
    # binding; the cooperating consumer still owns its original key lock.
    temporary = path.with_name(f".{path.name}-{uuid.uuid4().hex}.pending")
    atomic_write_json(temporary, value)
    try:
        os.link(temporary, path, follow_symlinks=False)
        _fsync_directory(path.parent)
    finally:
        temporary.unlink()
        _fsync_directory(path.parent)


def referenced_packed_objects(sync_root: Path) -> set[Path]:
    """Return objects referenced by valid immutable manifests without deleting any."""

    sync_root = sync_root.resolve()
    referenced: set[Path] = set()
    for manifest_path in sorted((sync_root / "manifests").glob("*/*.json")):
        try:
            manifest = _load_json(manifest_path)
            _validate_manifest(manifest)
        except (OSError, SnapshotError):
            continue
        inventory = manifest["archive"]["inventory"]
        referenced.add(
            _path_under(sync_root, str(inventory["relpath"]), "inventory relpath")
        )
        for item in manifest["archive"]["objects"]:
            referenced.add(
                _path_under(sync_root, str(item["relpath"]), "object relpath")
            )
    return referenced


def audit_packed_store(
    sync_root: Path,
    *,
    progress: Callable[[int, int], None] | None = None,
) -> dict[str, Any]:
    """Hash every stored object and validate every immutable manifest.

    This is deliberately read-only. Unreferenced content-addressed objects are
    reported but retained because fleet-wide reachability is a separate proof.
    """

    sync_root = sync_root.resolve()
    expected: dict[Path, tuple[str, int]] = {}
    manifests = sorted((sync_root / "manifests").glob("*/*.json"))
    datasets: set[str] = set()
    for manifest_path in manifests:
        manifest = _load_json(manifest_path)
        _validate_manifest(manifest)
        dataset = str(manifest["dataset"])
        snapshot_id = str(manifest["snapshot_id"])
        if manifest_path.parent.name != dataset or manifest_path.stem != snapshot_id:
            raise SnapshotError(f"manifest path does not match identity: {manifest_path}")
        datasets.add(dataset)
        archive = manifest["archive"]
        for item in [archive["inventory"], *archive["objects"]]:
            path = _read_object_path(sync_root, str(item["relpath"]), "object relpath")
            descriptor = (_validate_hash(item["sha256"], "object SHA-256"), int(item["bytes"]))
            previous = expected.setdefault(path, descriptor)
            if previous != descriptor:
                raise SnapshotError(f"conflicting object descriptor: {path}")

    for dataset in sorted(datasets):
        resolve_latest_packed(sync_root, dataset)

    stored: list[Path] = []
    for kind in ("inventories", "blobs", "packs"):
        parent = sync_root / "objects" / kind
        if not parent.exists():
            continue
        for path in sorted(item for item in parent.rglob("*") if item.is_file()):
            relative = path.relative_to(parent)
            if len(relative.parts) != 2 or relative.parts[0] != path.name[:2]:
                raise SnapshotError(f"non-canonical packed object path: {path}")
            _validate_hash(path.name.split(".", 1)[0], "stored object SHA-256")
            stored.append(path.resolve())

    # The portable manifest still names the same CAS objects; the local
    # operator index may keep their physical bytes on E.
    stored.extend(path for path in expected if not path.is_relative_to(sync_root) and path.is_file())
    stored = sorted(set(stored))
    stored_set = set(stored)
    missing = sorted(path for path in expected if path not in stored_set)
    if missing:
        raise SnapshotError(f"referenced packed object is missing: {missing[0]}")

    verified_bytes = 0
    for index, path in enumerate(stored, start=1):
        digest = path.name.split(".", 1)[0]
        if sha256_file(path) != digest:
            raise SnapshotError(f"stored packed object checksum mismatch: {path}")
        size = path.stat().st_size
        if path in expected and expected[path] != (digest, size):
            raise SnapshotError(f"stored packed object descriptor mismatch: {path}")
        verified_bytes += size
        if progress is not None and (index % 100 == 0 or index == len(stored)):
            progress(index, verified_bytes)

    referenced_set = set(expected)
    return {
        "schema_version": 1,
        "root": str(sync_root),
        "valid_manifests": len(manifests),
        "resolved_datasets": len(datasets),
        "stored_objects": len(stored_set),
        "referenced_objects": len(referenced_set),
        "unreferenced_objects": len(stored_set - referenced_set),
        "unreferenced_bytes": sum(
            path.stat().st_size for path in stored_set - referenced_set
        ),
        "verified_bytes": verified_bytes,
        "all_stored_object_sha256_valid": True,
        "deleted": 0,
    }
