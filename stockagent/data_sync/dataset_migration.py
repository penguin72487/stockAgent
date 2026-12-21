"""Resumable all-catalog rollout using the existing packed publisher and verifier.

This operation owns only its journal. Source locks, cold transactions, private
boundaries and NAS delivery remain with their original owners. A completed
attempt is never confused with a reconstructible version or a deletion proof.
"""
from __future__ import annotations

from contextlib import ExitStack, closing, contextmanager, nullcontext
from datetime import UTC, datetime
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import time
from types import SimpleNamespace
from urllib.parse import quote
import uuid
import zipfile

from stockagent.data_sync.desync_snapshots import (
    SnapshotError, _safe_relative_path, atomic_write_bytes, atomic_write_json, sha256_file, validate_slug,
)
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
from stockagent.data_sync.local_migration_window import COMMITTED_STATES
from stockagent.data_sync.sealed_install_evidence import archived_refresh_held, archived_root_held
from stockagent.data_sync.packed_snapshots import (
    IncompleteIncrementalWorkspace, PackedPublicationBusy, UnsafeSnapshotSymlink, _check_packed_read_authority, _iter_inventory,
    _source_stat, _storage_extents, PAPER_JOURNAL_OBJECT,
    initialize_packed_layout, publish_packed_snapshot, resolve_latest_packed,
    resolve_packed_snapshot_id, verify_packed_snapshot,
)
from stockagent.data_sync.packed_metadata import MetadataRows, MetadataWorkspaceCapacity
from stockagent.data_sync.archive_schedule import (MIGRATION_COMMIT_CONTRACT,
    migration_identity as _identity, refresh_previous_record as _refresh_previous_record,
    pending_local_preparation as _pending_local_preparation, source_refresh_control_root as _source_refresh_control_root)

CONTRACT = "all_catalog_incremental_migration_v1"
PRIVATE_RELATIVE = ".local-state/private-history"
CONTROL_SCOPE = "recursive_mutable_controls_v27"
TW_PUBLIC_CONTROL_SCOPE = "tw_public_working_tables_v29"
FROZEN_CONTROLS_INLINE_LIMIT = 4096
FINLAB_ANNUAL_PART = re.compile(r'normalized/builds/[0-9a-f]{24}/part-[0-9]{4}\.parquet')
MIGRATION_OPERATIONS = Path('/var/lib/stockagent/lakehouse-control/dataset-versions/operations')
RECOVERY_PAUSE_CONTRACT = 'stockagent.dataset_recovery_migration_pause.v1'
LOCAL_CAPTURE_STATES = frozenset({'preparing_local_sqlite', 'preparing_local_controls'})


class _LocalSnapshotScheduled(Exception):
    """The original activity will capture local inputs after releasing its cold catalog lease."""

    def __init__(self, state="preparing_local_sqlite"):
        self.state = state


class _PublicationObjectCapacity(SnapshotError):
    def __init__(self, encoded_bytes, available, reserve):
        self.encoded_bytes = encoded_bytes
        self.available = available
        self.reserve = reserve
        super().__init__('D space is reserved before the next sealed object write')


class _ScratchOutsideOperation(SnapshotError):
    """A committed source may still reference scratch from a prior operation."""


def _local_preparation_path(operation, source, staging, directory, prefix):
    from stockagent.data_sync import workspace_volume

    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    workspace = Path(config["mount_point"])
    expected = workspace / "migration/dataset-versions" / operation.name / directory
    return (operation.parent == MIGRATION_OPERATIONS and staging.parent == expected
            and re.fullmatch(prefix + r"-[0-9a-f]{32}", staging.name) is not None
            and staging.resolve() == staging and source.resolve(strict=True) == source
            and source.stat().st_dev in {workspace.stat().st_dev, Path("/").stat().st_dev})


def _local_snapshot_path(operation, source, staging):
    return _local_preparation_path(operation, source, staging, "sqlite-snapshots", "sqlite")


def _local_control_path(operation, source, staging):
    return _local_preparation_path(operation, source, staging, "controls", "controls")


def _local_control_mounts(source: Path) -> tuple[tuple[Path, int, int], ...]:
    """Bind the root and exact provider-overlay children for one capture."""
    from stockagent.data_sync import provider_workspace, workspace_source_handoff as handoff, workspace_volume

    roots = [source]
    for name in provider_workspace.PROVIDERS:
        if source != provider_workspace.ROOT / ('data_' + name):
            continue
        entry = provider_workspace.load()['providers'].get(name)
        if entry is not None:
            if provider_workspace.MIGRATION_FENCE.exists():
                raise SnapshotError('provider control capture waits for the E migration handoff')
            provider_workspace.check_entry(name, entry)
            roots.extend(source / child['relative'] for child in entry.get('external_subtrees', ()))
        break
    workspace_checked = False
    for name in handoff.registered_names():
        scope = handoff._registered_scope(name)
        if scope.source == source or not scope.source.is_relative_to(source):
            continue
        with handoff.selected_source(name):
            installed = handoff.read_journal()
        if installed is None or installed['state'] != 'active':
            continue
        if not workspace_checked:
            workspace_volume.check()
            workspace_checked = True
        destination = Path(installed['destination'])
        if (not provider_workspace.exact_mount(scope.source, destination)
                or destination.stat().st_ino != installed.get('destination_inode')):
            raise SnapshotError('registered E source subtree differs from its active handoff')
        roots.append(scope.source)

    def identity(root):
        info = root.lstat()
        return root, info.st_dev, info.st_ino
    return tuple(identity(root) for root in sorted(set(roots), key=lambda path: (-len(path.parts), path)))


def _record_e_capture_wait(row, error):
    from stockagent.data_sync.workspace_volume import WorkspaceHeadroom

    if (isinstance(error, CapacityDeferred) and 'requested_growth_bytes' in error.details
            and error.details['reason'] in {'filesystem_headroom_exhausted',
                                           'source_workspace_backing_headroom_exhausted'}):
        row['E_capacity_wait'] = {key:error.details[key] for key in (
            'available_bytes', 'minimum_free_bytes', 'reserved_and_requested_growth_bytes',
            'requested_growth_bytes')}
        row['E_capacity_wait']['observed_at_utc'] = _now()
        if 'workspace_phase' in error.details:
            row['E_capacity_wait']['workspace_phase'] = error.details['workspace_phase']
    elif isinstance(error, WorkspaceHeadroom) and error.minimum_free_bytes == error.guest_minimum_free_bytes:
        row['E_capacity_wait'] = {
            'available_bytes': min(error.physical_available_bytes, error.guest_available_bytes),
            'minimum_free_bytes': error.minimum_free_bytes,
            'requested_growth_bytes': error.requested_growth_bytes,
            'reserved_and_requested_growth_bytes': error.requested_growth_bytes,
            'observed_at_utc': _now(),
        }


def _run_local_snapshot(operation, preparation, expected, attempt, dataset, capture, retry,
                        *, state="preparing_local_sqlite"):
    """Only the fixed operation's C journal and E scratch may change in this phase."""
    try:
        with _catalog_journal(operation, scoped=operation.parent == MIGRATION_OPERATIONS, wait_seconds=120) as journal:
            original = _progress_generation(operation) if journal else None
            current = json.loads((operation.parent.parent / "current.json").read_bytes())
            progress_path = operation / "progress.json"
            progress = json.loads(progress_path.read_bytes())
            status = progress["datasets"].get(dataset, {})
            if (current.get("operation_directory") != str(operation)
                    or current.get("plan_sha256") != progress.get("plan_sha256")
                    or status.get("attempt_id") != attempt or status.get("state") != state
                    or json.loads(preparation.read_bytes()) != expected):
                return 0
            try:
                from stockagent.data_sync.workspace_volume import migration_scratch

                with (migration_scratch(_historical_scratch_scope(dataset, status, Path('/srv/stockagent-packed'))
                                        and operation.parent == MIGRATION_OPERATIONS),
                      journal.prepare() if journal else nullcontext()):
                    capture()
            except (OSError, ValueError, SnapshotError, sqlite3.Error) as error:
                status.update(state="waiting_retry", error_type=type(error).__name__, error=str(error),
                              retry_at_unix=time.time()+retry)
                _record_e_capture_wait(status, error)
            else:
                status.update(state="pending", retry_at_unix=0)
            progress["updated_at_utc"] = _now()
            if journal:
                journal.check()
                if _progress_generation(operation) != original:
                    raise _MigrationOwnerBusy('local capture lost its exact progress generation')
            atomic_write_json(progress_path, progress)
    except PackedPublicationBusy:
        return 3
    return 0


def _recovery_paused(path) -> bool:
    """Read the explicit private user-migration pause, without changing it."""
    if path is None:
        return False
    path = Path(path)
    if not os.path.lexists(path):
        return False
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    with os.fdopen(descriptor, 'rb') as source:
        info = os.fstat(source.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077 or info.st_size > 4096 or info.st_nlink != 1):
            raise SnapshotError('dataset recovery pause is not a private local file')
        value = json.loads(source.read(4097))
    if (not isinstance(value, dict) or value.get('contract') != RECOVERY_PAUSE_CONTRACT
            or value.get('paused') is not True):
        raise SnapshotError('dataset recovery pause identity differs')
    return True




def _now():
    return datetime.now(UTC).isoformat()


def _require_capture_headroom(directory: Path, payload_bytes: int) -> None:
    """Admit new preparation writes against the existing free-space policy.

    Per-file size bounds do not bound the total of thousands of frozen tables.
    Existing complete captures remain readable; this never evicts any bytes.
    Other writers still need their own admission, so this is not a disk quota.
    """
    from stockagent.data_sync.cache_capacity import load_capacity_policy
    minimum = max(5 * 1024**3, load_capacity_policy()['minimum_free_bytes'])
    growth = (payload_bytes * 6 + 4) // 5 + 1024**2
    available = shutil.disk_usage(directory).free
    # The enrolled data VHD is backed by E:. Its guest free space alone does
    # not guarantee that the Windows volume can grow. This inexpensive 9p
    # capacity query avoids starting PowerShell once per captured control file;
    # the workspace identity is independently admitted before creating a stage.
    from stockagent.data_sync.workspace_volume import ENROLLMENT, configuration, scratch_write_reserve
    if ENROLLMENT.exists() or ENROLLMENT.is_symlink():
        config = configuration()
        if directory.absolute().is_relative_to(Path(config['mount_point'])):
            physical = Path('/mnt/e')
            if physical.is_symlink() or not physical.is_mount():
                raise SnapshotError('E workspace physical capacity mount is unavailable')
            minimum = scratch_write_reserve(config)
            physical_available = shutil.disk_usage(physical).free
            if min(available, physical_available) < minimum + growth:
                reason = ('source_workspace_backing_headroom_exhausted'
                          if physical_available <= available else 'filesystem_headroom_exhausted')
                raise CapacityDeferred(reason, available_bytes=min(available, physical_available),
                    minimum_free_bytes=minimum, reserved_and_requested_growth_bytes=growth,
                    requested_growth_bytes=growth)
            return
    if available < minimum + growth:
        raise SnapshotError(
            f'migration capture scratch headroom insufficient: available={available}, '
            f'required_growth={growth}, minimum_free={minimum}; retain preparation and retry')


def _source_workspace_growth(payload_bytes):
    return (payload_bytes * 6 + 4)//5 + 1024**2


def _historical_scratch_scope(dataset, row, cold):
    from stockagent.data_sync.archive_schedule import RESUMABLE_SOURCE_PUBLICATIONS

    return (cold == Path('/srv/stockagent-packed') and dataset in RESUMABLE_SOURCE_PUBLICATIONS
            and not row.get('freshness_refresh') and not row.get('snapshot_id'))


def source_pack_runway(*, e_free, e_floor, reserved, d_writable=None):
    """Estimate one new pack, independently of any speculative E-only work."""
    from stockagent.data_sync.completed_forward_capacity import CONTROL_HEADROOM_BYTES

    if (any(type(n) is not int or n < 0 for n in (e_free, e_floor, reserved))
            or d_writable is not None and (type(d_writable) is not int or d_writable < 0)):
        raise ValueError('invalid source pack runway')
    headroom = max(0, e_free - e_floor - reserved - CONTROL_HEADROOM_BYTES)
    # Invert _source_workspace_growth, including the fixed scratch allocation.
    staged = max(0, (headroom - _source_workspace_growth(0)) * 5 // 6)
    rounded = None if d_writable is None else d_writable // 65536 * 65536
    funded = None if rounded is None else min(staged, max(0, rounded - rounded // 2048 - 65536))
    return {'E_pack_staging_bytes': staged, 'D_writable_bytes': rounded,
            'funded_pack_bytes': funded}


def _source_workspace_pack_budget():
    """Size the next contiguous pack before requesting its actual E lease."""
    from stockagent.data_sync import workspace_volume
    from stockagent.data_sync.completed_forward_capacity import capacity_status
    from stockagent.data_sync.packed_snapshots import VOLATILE_SOURCE_PACK_BYTES

    config = workspace_volume.configuration()
    workspace, physical = Path(config['mount_point']), Path('/mnt/e')
    if not workspace.is_mount() or not physical.is_mount() or physical.is_symlink():
        return None  # The existing write admission still rejects missing mounts.
    control = workspace / workspace_volume.CAPACITY_LEASE_DIRECTORY
    try:
        reserved = capacity_status(control, timeout_seconds=0.25)['reserved_growth_bytes']
        available = min(shutil.disk_usage(workspace).free, shutil.disk_usage(physical).free)
    except CapacityDeferred as exc:
        if exc.details['reason'] != 'namespace_lock_busy':
            raise
        # A short ledger collision must not turn off batch sizing. The real
        # reservation below is still mandatory for writes to the workspace.
        return VOLATILE_SOURCE_PACK_BYTES
    except (OSError, SnapshotError):
        return None
    floor = workspace_volume.scratch_write_reserve(config)
    cold = Path(config.get('cold_root', ''))
    writable = None
    if cold == Path('/srv/stockagent-packed') and cold.is_mount():
        try:
            writable = max(0, shutil.disk_usage(cold).free - _source_cold_minimum(cold))
        except OSError:
            pass  # Final publication rechecks the mounted D authority.
    runway = source_pack_runway(e_free=available, e_floor=floor, reserved=reserved, d_writable=writable)
    e_budget = max(1, runway['E_pack_staging_bytes'])
    # A permanently full disk can still receive a sealed E checkpoint later.
    # Bound speculative output to one sequential buffer until D has runway.
    # Keep whole members intact and let the native writer admit actual bytes.
    if writable is None:
        return e_budget
    return min(e_budget, max(VOLATILE_SOURCE_PACK_BYTES, runway['funded_pack_bytes']))


@contextmanager
def _source_workspace_write(directory, payload_bytes):
    """Reserve a single encode/census copy alongside the existing E users."""
    from stockagent.data_sync import workspace_volume

    config = workspace_volume.configuration()
    workspace = Path(config['mount_point'])
    if not directory.is_relative_to(workspace) or directory.resolve() != directory:
        raise SnapshotError('scoped publication stage is outside the enrolled E workspace')
    growth = _source_workspace_growth(payload_bytes)
    token = hashlib.sha256(f'source-publication\0{directory}'.encode()).hexdigest()
    with workspace_volume.reserve_write(growth, key=token, c=config):
        yield growth


def _active_workspace_relief(directory, shortfall, dataset=None):
    """Only a fresh, independent E reclaim with enough measured candidates can fund this wait."""
    from stockagent.data_sync.packed_object_placement import regular_document
    if not Path(directory).is_relative_to('/srv/stockagent-workspace') or shortfall <= 0:
        return False
    now = time.time()
    for filename, contract, state in (
            ('finlab-capture-sharing.json', 'stockagent.finlab_capture_sharing.v1', 'sharing'),
            ('replaced-finmind-census.json', 'stockagent.replaced_finmind_census.v1', 'checking_successor')):
        if dataset == 'finlab-research' and state == 'sharing':
            continue  # This relief needs the FinLab publication lock held by that encoder.
        try:
            value = regular_document(Path('/var/lib/stockagent-storage-pressure')/filename)
        except (OSError, ValueError, SnapshotError):
            continue
        stamp, size, done = (value.get('observed_at_epoch'), value.get('candidate_bytes'), value.get('released_allocation_bytes'))
        if (value.get('contract') == contract and value.get('state') == state and type(stamp) in (int, float)
                and 0 <= now - stamp <= 90 and type(size) is int and type(done) is int
                and 0 <= done <= size and shortfall <= size-done):
            return True
    return False


@contextmanager
def _catalog_staging_turn(directory, payload_bytes, *, wait_seconds, stopped, progress, dataset=None):
    """Preserve a live encoder when the E write fits once another reservation ends."""
    deadline = time.monotonic() + min(180, max(0, wait_seconds))
    delay = 1
    with ExitStack() as lease:
        while True:
            if stopped():
                raise InterruptedError('original worker stopped before staging admission')
            try:
                admitted = lease.enter_context(_source_workspace_write(directory, payload_bytes))
                break
            except CapacityDeferred as error:
                details = error.details
                free, floor, own, reserved = (details.get(key) for key in ('available_bytes','minimum_free_bytes',
                    'requested_growth_bytes','reserved_and_requested_growth_bytes'))
                remaining = deadline - time.monotonic()
                if remaining > 0 and details['reason'] == 'namespace_lock_busy':
                    # No capacity was granted and no payload writer has run.
                    # Retry this same cohort, never a partially executed body.
                    if progress:
                        progress({'stage': 'waiting_E_reservation_lock', 'acceptance': False,
                                  'batch_E_growth_bytes': _source_workspace_growth(payload_bytes)})
                    time.sleep(min(delay, remaining))
                    delay = min(delay * 2, 5)
                    continue
                if (remaining <= 0 or details['reason'] not in
                        {'filesystem_headroom_exhausted','source_workspace_backing_headroom_exhausted'}
                        or any(type(n) is not int or n < 0 for n in (free,floor,own,reserved))):
                    raise
                another_reservation = 0 < own < reserved and floor + own <= free < floor + reserved
                if not another_reservation and not (details['reason'] == 'filesystem_headroom_exhausted'
                        and _active_workspace_relief(directory, floor + reserved - free, dataset)):
                    raise
                if progress:
                    progress({'stage':'waiting_E_staging_turn','available_bytes':free,'minimum_free_bytes':floor,
                              'requested_growth_bytes':own,'reserved_and_requested_growth_bytes':reserved,
                              'acceptance':False})
                time.sleep(min(delay, remaining))
                delay = min(delay * 2, 5)
        # Errors raised while writing are returned to the publisher. Only an
        # unsuccessful admission can be retried here; the body runs once.
        yield admitted


def migration_process_identity(pid=None):
    """Fence reused PIDs and rebooted workers without a time-based liveness guess."""
    pid = os.getpid() if pid is None else pid
    if type(pid) is not int or pid < 1:
        raise ValueError('invalid migration owner PID')
    fields = Path(f'/proc/{pid}/stat').read_text().rpartition(') ')[2].split()
    return {'pid': pid, 'start_ticks': int(fields[19]),
            'boot_id': Path('/proc/sys/kernel/random/boot_id').read_text().strip()}


def _same_migration_process(owner):
    try:
        return migration_process_identity(owner['pid']) == {key:owner[key] for key in ('pid','start_ticks','boot_id')}
    except (OSError, TypeError, ValueError, KeyError, IndexError):
        return False


def migration_owner_observation(directory, owner):
    """Read-only owner check; never create, replace or unlock the owner inode."""
    path = directory / 'owner.lock'
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return {'lock_held': False, 'process_matches': False}
    try:
        held = False
        try:
            fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            held = True
        if os.fstat(descriptor).st_ino != path.lstat().st_ino:
            raise ValueError('migration owner lock inode changed during status')
        matches = _same_migration_process(owner)
        if not held and os.path.lexists(directory/'progress-writer.lock'):
            writer = _progress_writer_pid(directory)
            held = writer is not None
            matches = matches and (not held or writer == owner['pid'])
        return {'lock_held': held, 'process_matches': matches}
    finally:
        os.close(descriptor)


def migration_entries(repo: Path, catalog: list[dict], policy: dict) -> list[dict]:
    """Do not confuse catalogued subtrees/exclusions with full data-root coverage."""
    from scripts.publish_data_releases import _source_path
    entries = [dict(entry) for entry in catalog if "publication_family" not in entry]
    for name in policy["roots"]:
        root = (repo / name).resolve()
        bindings = [entry for entry in entries
                    if _source_path(entry).resolve() == root
                    or _source_path(entry).resolve().is_relative_to(root)]
        if not bindings:
            raise SnapshotError(f"data root lacks an original source owner: {name}")
        if any(_source_path(entry).resolve() == root and not entry.get("excluded_subtrees")
               and not entry.get("included_root_files") for entry in bindings):
            continue
        # A whole-root private observation uses this host's reader capability.
        # An unrelated v3 subtree does not enroll the entire containing root.
        reader_contract = ('packed-v3-content-alias' if any(
            _source_path(entry).resolve() == root
            and entry.get('reader_contract') == 'packed-v3-content-alias'
            for entry in bindings) else 'packed-v2-chunks')
        entries.append({"dataset": "local-" + name[5:].replace("_", "-").lower(), "source": str(root),
            "publish": False, "role": "host-private-whole-root-preservation",
            "note": "Includes original catalog omissions locally only; no export or retirement grant.",
            "pack_buckets": 64, "loose_threshold_mib": 8,
            "reader_contract": reader_contract, "file_chunk_bytes": policy["file_chunk_bytes"],
            "active_process_substrings": sorted({pattern for entry in bindings
                                                 for pattern in entry.get("active_process_substrings", [])}),
            "migration_root": name})
    ids = [entry["dataset"] for entry in entries]
    if len(ids) != len(set(ids)):
        raise SnapshotError("migration root identity collides with the existing catalog")
    return entries


def _bootstrap_public_storage(repo: Path, entry: dict, parent: Path, cold: Path, catalog: list[dict],
                              *, file_sink: MetadataRows[dict] | None = None, progress=None):
    """Link already-public exact objects into the ignored security domain.

    Only public -> private is allowed, never the reverse. Existing immutable D
    objects keep their original names; no bytes or heads are removed. Missing,
    incompatible or cross-filesystem donors simply remain unused.
    """
    from scripts.publish_data_releases import _source_path
    files = file_sink if file_sink is not None else {}
    if (cold / "heads" / entry["dataset"]).is_dir():
        return files, {}, []
    source = _source_path(entry).resolve()
    objects, proofs = {}, []
    examined, last_progress = 0, time.monotonic()
    def report():
        if progress is not None:
            progress({"stage": "bootstrapping_public_objects", "acceptance": False,
                      "files_completed": 0, "files_total": None,
                      "logical_bytes_processed": 0, "logical_bytes_total": None,
                      "donor_rows_examined": examined, "file_hints_indexed": len(files),
                      "public_objects_available": len(objects),
                      "metadata_spilled": isinstance(files, MetadataRows) and files.spilled})
    report()
    for donor in catalog:
        root = _source_path(donor).resolve()
        if donor.get("publish") is not True or not root.is_relative_to(source):
            continue
        if not (parent / "heads" / donor["dataset"]).is_dir():
            continue
        selected = resolve_latest_packed(parent, donor["dataset"], require_objects=False)
        prefix = root.relative_to(source)
        descriptors = {obj["sha256"]: obj for obj in selected.manifest["archive"]["objects"]}
        admitted = {}
        for row in _iter_inventory(parent, selected.manifest):
            examined += 1
            if examined % 1024 == 0 and time.monotonic() - last_progress >= 5:
                last_progress = time.monotonic()
                report()
            if row["kind"] != "file" or (prefix.parts and row["storage"]["kind"] == "pack"):
                continue  # embedded member names must not be relabelled
            extents = _storage_extents(row["storage"], row["size"])
            ready = True
            for digest, _size in extents:
                if digest in admitted:
                    continue
                obj = descriptors[digest]
                original, alias = parent / obj["relpath"], cold / obj["relpath"]
                if original.is_symlink() or not original.is_file():
                    ready = False
                    break
                if not alias.exists():
                    before = original.lstat()
                    if before.st_size != obj["bytes"] or sha256_file(original) != digest:
                        raise SnapshotError("public bootstrap object is corrupt; preserve and repair through its owner")
                    alias.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        os.link(original, alias, follow_symlinks=False)
                    except FileExistsError:
                        pass
                    except OSError:
                        ready = False
                        break
                    after = original.lstat()
                    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
                            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
                        raise SnapshotError("public bootstrap source object changed")
                    # Persist the new name before a private manifest can refer to it.
                    descriptor = os.open(alias.parent, os.O_RDONLY | os.O_DIRECTORY)
                    try:
                        os.fsync(descriptor)
                    finally:
                        os.close(descriptor)
                if alias.is_symlink() or alias.stat().st_size != obj["bytes"]:
                    raise SnapshotError("private bootstrap object alias differs")
                admitted[digest] = obj
            if ready:
                name = (prefix / row["path"]).as_posix()
                hint = {**row, "path": name}
                if isinstance(files, MetadataRows):
                    files.upsert(hint)
                else:
                    files[name] = hint
                objects.update({digest: admitted[digest] for digest, _ in extents})
        proofs.append({"dataset": donor["dataset"], "snapshot_id": selected.manifest["snapshot_id"],
                       "manifest_sha256": selected.manifest_sha256})
    report()
    return files, objects, proofs


def private_history_root(parent: Path, policy: dict, *, initialize: bool = True) -> Path:
    """Keep restricted bytes below the already ignored original owner's state."""
    requested = parent.absolute()
    _check_packed_read_authority(requested)
    if requested.resolve() != requested:
        raise SnapshotError("private history parent must be the original non-redirected authority")
    settings = policy.get("private_history", {})
    if settings != {"enabled": True, "relative_root": PRIVATE_RELATIVE, "shared_export": False,
                    "nas_export": False, "source_retirement": False}:
        raise SnapshotError("private history needs its explicit local-only policy")
    ignore = (parent / ".stignore").read_text(encoding="utf-8").splitlines()
    if "(?d).local-state" not in ignore or "(?d).local-state/**" not in ignore:
        raise SnapshotError("original local-state Syncthing exclusion is not installed")
    root = parent / PRIVATE_RELATIVE
    if root.is_symlink() or root.resolve() != root:
        raise SnapshotError("private history is redirected")
    marker = {"contract": CONTRACT, "parent_authority": str(parent), "shared_export": False,
              "nas_export": False, "source_retirement": False}
    if not root.exists():
        if not initialize:
            raise SnapshotError("private history has not been initialized")
        root.mkdir(mode=0o700)
        atomic_write_json(root / "private-history.json", marker)
    info = root.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o700
            or json.loads((root / "private-history.json").read_text()) != marker):
        raise SnapshotError("private history owner/permissions/marker differs")
    return root


class _MigrationOwnerBusy(PackedPublicationBusy):
    """The original catalog or operation journal is occupied."""


@contextmanager
def _operation_owner(directory: Path, *, wait_seconds=0, _shared=False):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.resolve() != directory:
        raise SnapshotError("migration journal must not be redirected")
    lock = directory / "owner.lock"
    descriptor = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(descriptor, (fcntl.LOCK_SH if _shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
        except BlockingIOError:
            if wait_seconds <= 0:
                raise _MigrationOwnerBusy("the original migration operation is still active") from None
            # flock(1) blocks on this same open file description. The grant
            # survives the child and stays with this transaction until close.
            code = subprocess.run(['/usr/bin/flock','--shared' if _shared else '--exclusive',
                                   '--timeout',str(wait_seconds),str(descriptor)],
                                  pass_fds=(descriptor,), timeout=wait_seconds+3, check=False).returncode
            if code == 1:
                raise _MigrationOwnerBusy("the original migration operation is still active") from None
            if code or not os.path.samestat(os.fstat(descriptor), lock.lstat()):
                raise SnapshotError('migration retirement did not receive its original lock')
        yield descriptor
    finally:
        os.close(descriptor)


def _progress_generation(operation):
    from stockagent.data_sync.packed_object_placement import signature

    return tuple(tuple(signature(path)) for path in
                 (operation.parent.parent/'current.json', operation/'plan.json', operation/'progress.json'))


def _journal_inode(path, descriptor=None):
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid()
            or info.st_mode & 0o077 or (descriptor is not None and not os.path.samestat(info, os.fstat(descriptor)))):
        raise SnapshotError('catalog journal lock changed')
    return info


def _progress_writer_pid(operation):
    from stockagent.data_sync.kernel_locks import exclusive_flock_owner, whole_file_locks

    path = operation/'progress-writer.lock'
    info = _journal_inode(path)
    owner = _journal_inode(operation/'owner.lock')
    locks = Path('/proc/locks').read_text(encoding='ascii')
    if (not os.path.samestat(info, _journal_inode(path))
            or not os.path.samestat(owner, _journal_inode(operation/'owner.lock'))):
        raise SnapshotError('progress writer changed')
    pid = exclusive_flock_owner(locks, (os.major(info.st_dev), os.minor(info.st_dev)), info.st_ino)
    if pid is not None and ('FLOCK', 'READ', pid, False) in whole_file_locks(
            locks, (os.major(owner.st_dev), os.minor(owner.st_dev)), owner.st_ino):
        return pid
    return None


def _journal_lock(stack, path, *, create=False, shared=False):
    flags = os.O_CREAT | os.O_RDWR if create else os.O_RDONLY
    fd = os.open(path, flags | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    stack.callback(os.close, fd)
    _journal_inode(path, fd)
    try:
        fcntl.flock(fd, (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
    except BlockingIOError:
        raise _MigrationOwnerBusy('catalog journal busy') from None
    _journal_inode(path, fd)
    return fd


class _ProgressWriter:
    """Keep one writer and exclude every original EX owner, even during a handoff."""

    def __init__(self, operation, stack, owner):
        self.operation = operation
        self.owner = owner
        self.gate = _journal_lock(stack, operation/'journal-turn.lock', create=True)
        # Close admission before assuming a reused PID/attempt. ExitStack
        # drops the writer first, including during interrupted acquisition.
        self.writer = _journal_lock(stack, operation/'progress-writer.lock', create=True)
        self.open = False
        self.check()

    def check(self):
        if self.open:
            raise SnapshotError('journal write during scoped preparation')
        for name, fd in (('owner', self.owner), ('progress-writer', self.writer), ('journal-turn', self.gate)):
            _journal_inode(self.operation/(name+'.lock'), fd)

    @contextmanager
    def prepare(self):
        self.check()
        # A fresh nonce for *each* window rejects stale tickets even if the
        # progress file has not moved. Never convert a live EX flock to SH.
        if os.pwrite(self.gate, os.urandom(32), 0) != 32:
            raise SnapshotError('short journal turn token')
        fcntl.flock(self.gate, fcntl.LOCK_UN)
        self.open = True

        def close():
            if self.open:
                # Only a short cut may hold this gate, never a process
                # waiting for publication locks, capacity, hashing or copies.
                fcntl.flock(self.gate, fcntl.LOCK_EX)
                self.open = False
                self.check()
        try:
            yield close
        finally:
            close()

    def wrap(self, original):
        @contextmanager
        def turn(waiting):
            with original(waiting) as join, self.prepare() as close:
                def commit():
                    close()
                    if join is not None:
                        join()
                yield commit
        return turn


@contextmanager
def _catalog_journal(operation, *, scoped, wait_seconds=0):
    # Original readers and writers take owner.lock EX. SH pins that same
    # inode without an upgrade gap. Only the new sole writer can lend a turn.
    with (_operation_owner(operation, wait_seconds=wait_seconds, _shared=scoped) as owner,
          ExitStack() as stack):
        yield _ProgressWriter(operation, stack, owner) if scoped else None


@contextmanager
def migration_retirement_turn(operation, plan_sha256, targets, *, control=None, expected=None, version_fd=None):
    """Short nonblocking gate for a positive, unrelated set of dataset heads.

    Take the original publication/retention locks before this gate. Never
    write the journal here. This is not authority to delete any object.
    A None digest is reserved for the local prepared SQLite child path.
    """
    from stockagent.data_sync.packed_object_placement import regular_document, signature

    def require(value):
        if not value:
            raise _MigrationOwnerBusy('unproven or expired catalog turn')

    require(operation.parent == MIGRATION_OPERATIONS and operation.resolve(strict=True) == operation
            and bool(re.fullmatch('[a-f0-9]{16}-[a-f0-9]{32}', operation.name))
            and operation.name.startswith(plan_sha256[:16]+'-') and bool(targets))
    with ExitStack() as stack:
        # Freeze operation selection too. A caller that already holds the
        # version EX must prove that exact descriptor rather than relock it.
        version_path = operation.parent.parent/'owner.lock'
        owns_version = version_fd is None
        if owns_version:
            version_fd = _journal_lock(stack, version_path, shared=True)

        def check_version():
            from stockagent.data_sync.kernel_locks import whole_file_locks
            st = _journal_inode(version_path, version_fd)
            fields = Path('/proc/self/fdinfo', str(version_fd)).read_text(encoding='ascii').splitlines()
            records = '\n'.join(line[5:].strip() for line in fields if line.startswith('lock:'))
            mode = 'READ' if owns_version else 'WRITE'
            require(('FLOCK', mode, os.getpid(), False) in whole_file_locks(
                records, (os.major(st.st_dev), os.minor(st.st_dev)), st.st_ino))
        check_version()
        pin = _journal_lock(stack, operation/'owner.lock', shared=True)
        gate = _journal_lock(stack, operation/'journal-turn.lock')
        token = os.pread(gate, 32, 0)
        require(len(token) == 32)
        current = operation.parent.parent/'current.json'
        generation = _progress_generation(operation)
        selection = regular_document(current, limit=16*1024**2)
        plan = regular_document(operation/'plan.json', limit=16*1024**2)
        state = regular_document(operation/'progress.json', limit=16*1024**2)
        require(selection.get('operation_directory') == str(operation)
                and selection.get('contract') == plan.get('contract') == state.get('contract') == CONTRACT
                and selection.get('plan_sha256') == state.get('plan_sha256') == plan.get('plan_sha256') == plan_sha256
                and _identity({'catalog':plan['catalog'], 'policy':plan['policy']}) == plan_sha256)
        owner = state['runtime_owner']
        rows = state['datasets']
        busy = [(name, row) for name, row in rows.items()
                if row['state'] in LOCAL_CAPTURE_STATES or row['state'] in {'processing', 'recovery'}]
        registry = {entry['dataset']: entry for entry in plan['catalog']}
        require(len(busy) == 1 and rows.keys() == registry.keys() and len(registry) == len(plan['catalog']))
        name, active = busy[0]
        require(name not in targets and active.get('owner_activity_id') == owner.get('activity_id')
                and bool(owner.get('activity_id')) and bool(active.get('attempt_id')))
        if active['state'] in LOCAL_CAPTURE_STATES:
            require(owner.get('active_dataset') is None and owner.get('active_attempt_id') is None)
        else:
            require(active['state'] == 'processing' and owner.get('active_dataset') == name
                    and owner.get('active_attempt_id') == active['attempt_id'])
        fixed, witnesses = {}, {}
        for target, digest in targets.items():
            require(target in rows and re.fullmatch('[a-z0-9][a-z0-9-]{0,127}', target))
            row = rows[target]
            require(row.get('domain') == ('shared' if registry[target]['publish'] else 'host_private'))
            head = row
            if head['state'] not in COMMITTED_STATES:
                require(head['state'] == 'waiting_retry')
                previous = _refresh_previous_record(operation, target, row)
                require(previous is not None)
                path, head = previous
                witnesses[path] = signature(path)
            actual = head.get('manifest_sha256')
            require(head['state'] in COMMITTED_STATES and isinstance(actual, str)
                    and re.fullmatch('[a-f0-9]{64}', actual))
            if control is not None:
                require(len(targets) == 1 and target == control.stem and row.get('domain') == 'host_private'
                        and control.resolve(strict=True) == control and control.parent in {
                            operation/'preparations',
                            _source_refresh_control_root(operation, target, row.get('freshness_refresh'))/'preparations'})
                witnesses[control] = signature(control)
            require(actual == digest or (control is not None and digest is None))
            fixed[target] = actual
        ticket = (token, generation, fixed, witnesses, owner['pid'], owner['start_ticks'], owner['boot_id'])
        require(expected is None or ticket == expected)

        def fence():
            check_version()
            require(_progress_generation(operation) == generation and os.pread(gate, 32, 0) == token
                    and _same_migration_process(owner) and _progress_writer_pid(operation) == owner['pid']
                    and all(signature(path) == stamp for path, stamp in witnesses.items()))
            _journal_inode(operation/'owner.lock', pin)
            _journal_inode(operation/'journal-turn.lock', gate)
        fence()
        yield ticket, fence


@contextmanager
def _preparation_retirement_owner(operation, control, active, plan, wait):
    # Preserve the old exclusive protocol for idle and historical operations.
    # When the active writer offers a scope, do all expensive checks outside
    # that scope; reacquire it for the exact original generation at commit.
    with ExitStack() as stack:
        try:
            stack.enter_context(_operation_owner(operation))
        except _MigrationOwnerBusy:
            if operation != active or not (operation/'journal-turn.lock').exists():
                if not wait:
                    raise
            else:
                targets = {control.stem: None}
                try:
                    with migration_retirement_turn(operation, plan, targets, control=control) as (ticket, _):
                        pass
                except _MigrationOwnerBusy:
                    if not wait:
                        raise
                else:
                    yield lambda: migration_retirement_turn(
                        operation, plan, targets, control=control, expected=ticket)
                    return
            stack.enter_context(_operation_owner(operation, wait_seconds=wait))
        yield None


@contextmanager
def _local_census_turn(descriptor, current_path, binding, *, stopped, waiting, activity_prepare=None):
    """Retain the per-operation owner while offering D maintenance its own turn."""
    lock = current_path.parent/'owner.lock'
    original = os.fstat(descriptor)
    def validate():
        current = json.loads(current_path.read_bytes())
        if (not os.path.samestat(original, lock.lstat()) or lock.is_symlink()
                or (current.get('operation_directory'), current.get('plan_sha256')) != binding):
            raise PackedPublicationBusy('original operation changed while the local census ran')
    fcntl.flock(descriptor, fcntl.LOCK_UN)
    try:
        with (activity_prepare() if activity_prepare is not None else nullcontext()) as rejoin:
            def commit():
                if rejoin is not None:
                    rejoin()
                if stopped():
                    raise PackedPublicationBusy('original operation stopped before head commit')
                validate()
            yield commit
    finally:
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if stopped():
                    raise InterruptedError('original worker stopped waiting for the D publication turn') from None
                waiting()
                time.sleep(2)
        validate()


def _openbb_audit_scratch_paths(source: Path) -> list[str]:
    """The file audit builds disposable owners.sqlite3 outside its durable manifest."""
    state = source / '_state'
    if source.name != 'data_openBB' or not state.is_dir() or state.is_symlink():
        return []
    with os.scandir(state) as entries:
        return sorted('_state/' + entry.name for entry in entries
                      if re.fullmatch(r'file-audit-[a-z0-9_]{8}', entry.name)
                      and entry.is_dir(follow_symlinks=False))


_DATABASE_EXTENSIONS = (".db", ".sqlite", ".sqlite3")
_SCAN_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW


def _sqlite_header(name, *, parent=None, device=None):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    with os.fdopen(os.open(name, flags, dir_fd=parent), "rb") as file:
        info = os.fstat(file.fileno())
        if device is not None and info.st_dev != device:
            raise SnapshotError("SQLite discovery crossed outside its fixed source mounts")
        return stat.S_ISREG(info.st_mode) and file.read(16) == b"SQLite format 3\x00"


def _finmind_sqlite_hints(source, excluded, previous_states):
    """Prior names accelerate *positive* enrollment only. Never infer completeness."""
    databases = []
    for relative in previous_states:
        if not isinstance(relative, str) or not relative.lower().endswith(_DATABASE_EXTENSIONS):
            continue
        path = _safe_relative_path(relative, "previous SQLite location")
        if (path.as_posix() != relative or any(relative == name or relative.startswith(name + '/')
                                               for name in excluded)):
            continue
        # Probe only the precise previous relative names. Walk each component
        # without following links. An absent candidate still has to pass the
        # complete independent directory census before preparation is closed.
        try:
            with ExitStack() as owner:
                parent = os.open(source, _SCAN_DIRECTORY)
                owner.callback(os.close, parent)
                for part in path.parts[:-1]:
                    parent = os.open(part, _SCAN_DIRECTORY, dir_fd=parent)
                    owner.callback(os.close, parent)
                if (stat.S_ISREG(os.stat(path.name, dir_fd=parent, follow_symlinks=False).st_mode)
                        and _sqlite_header(path.name, parent=parent)):
                    databases.append(source / path)
        except (FileNotFoundError, NotADirectoryError):
            continue
    return sorted(databases, key=lambda path: (path.relative_to(source).parts[:-1], path.name))


def _sqlite_databases(source: Path, excluded: list[str], *, progress=None) -> list[Path]:
    """Walk each directory once. Only candidate databases require file reads."""
    ignored = {str(source / name) for name in excluded}
    databases = []
    examined = directories = 0
    last_report = time.monotonic()

    def report():
        nonlocal last_report
        if progress is not None:
            progress({"stage": "discovering_sqlite_states", "acceptance": False,
                      "files_completed": 0, "files_total": None, "logical_bytes_processed": 0,
                      "logical_bytes_total": None, "files_examined": examined,
                      "sqlite_states_discovered": len(databases)})
            last_report = time.monotonic()

    report()
    pending = [str(source)]
    while pending:
        directory = pending.pop()
        directories += 1
        if directories % 512 == 0 and time.monotonic() - last_report >= 5:
            report()
        with os.scandir(directory) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    if entry.path not in ignored:
                        pending.append(entry.path)
                    continue
                examined += 1
                if examined % 1024 == 0 and time.monotonic() - last_report >= 5:
                    report()
                if not entry.name.lower().endswith(_DATABASE_EXTENSIONS) or entry.path in ignored:
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                if _sqlite_header(entry.path):
                    databases.append(Path(entry.path))
    report()
    # Keep the original parent-first order without sorting millions of unrelated file names.
    return sorted(databases, key=lambda path: (path.relative_to(source).parts[:-1], path.name))


def _new_wal_growth(size):
    """The pinned online backup creates one empty destination, not a copy of its WAL."""
    if type(size) is not int or not 0 < size < 2**61:
        raise SnapshotError('invalid native page footprint')
    # Round the payload and include two extra 32 MiB extents for the empty
    # destination journal, metadata and allocation rounding at either end.
    quantum = 32 * 1024**2
    return ((size + quantum - 1) // quantum + 2) * quantum


def _empty_wal_stage(staging):
    return (staging.resolve(strict=True) == staging
            and {p.name for p in staging.iterdir()} == {'backup-intent.json'}
            and not (staging/'backup-intent.json').is_symlink())


def _pending_native_growth(operation, row, workspace):
    """One small scheduling hint. Only the pinned transaction can admit bytes."""
    if (operation.parent != MIGRATION_OPERATIONS or not row.get('freshness_refresh')
            or row.get('error_type') != 'CapacityDeferred'):
        return None
    from stockagent.data_sync.packed_object_placement import regular_document
    try:
        control = _source_refresh_control_root(operation, 'local-openbb', row['freshness_refresh'])
        doc = regular_document(control/'preparations/local-openbb.json')
        source = Path(row['source'])
        if (doc['dataset'] != 'local-openbb' or doc['source'] != str(source)
                or source != Path(__file__).resolve().parents[2]/'data_openBB'):
            return None
        pending = next(x for x in doc['sqlite_states'] if 'snapshot_id' not in x)
        stage = Path(pending['retained_snapshot_staging'])
        if (pending['native_backup_state'] != 'pending' or 'consistent_state' in pending
                or pending['source_relative'] != '_state/openbb_archive.sqlite3'
                or stage.parent != workspace/'migration/dataset-versions'/operation.name/'sqlite-snapshots'
                or not re.fullmatch(r'sqlite-[0-9a-f]{32}', stage.name) or not _empty_wal_stage(stage)):
            return None
        database = source/pending['source_relative']
        marker = regular_document(stage/'backup-intent.json')
        if (marker != dict(contract='owned_sqlite_backup_intent_v1',source=str(database),
                           source_relative=pending['source_relative'],target='snapshot.sqlite3')
                or database.resolve(strict=True) != database or not database.is_file()):
            return None
        with database.open('rb') as stream:
            if stream.read(20)[18:] != b'\x02\x02':
                return None
            return _new_wal_growth(os.fstat(stream.fileno()).st_size)
    except (OSError, ValueError, KeyError, TypeError, StopIteration, SnapshotError):
        return None


@contextmanager
def _wal_workspace(original, staging):
    from stockagent.data_sync.workspace_volume import reserve_write
    if not original.in_transaction or not _empty_wal_stage(staging):
        raise SnapshotError('new WAL backup lost its private stage or pinned source')
    count = original.execute('PRAGMA page_count').fetchone()[0]
    width = original.execute('PRAGMA page_size').fetchone()[0]
    growth = _new_wal_growth(count * width)
    token = hashlib.sha256(('native-sqlite-pages:' + str(staging)).encode()).hexdigest()
    with reserve_write(growth, key=token):
        if not _empty_wal_stage(staging):
            raise SnapshotError('new WAL backup destination appeared during admission')
        # Never permit replacement of an existing backup in the reduced budget.
        fd = os.open(staging/'snapshot.sqlite3', os.O_CREAT|os.O_EXCL|os.O_RDONLY|os.O_NOFOLLOW, 0o600)
        try:
            yield count * width, fd
        finally:
            os.close(fd)


_WAL_LOCALITY_MIN = 1 << 30


def _wal_hint_room(workspace, size):
    from stockagent.data_sync import workspace_volume
    from stockagent.data_sync.packed_sqlite_delta import resident_memory_headroom
    import shutil
    for name, cap in (('memory', 4), ('io', 22)):
        reading = Path('/proc/pressure', name).read_text().split('full avg10=')[1].split()[0]
        if not 0 <= float(reading) < cap:
            return False
    floor = workspace_volume.configuration()['minimum_free_bytes']
    return (resident_memory_headroom() > size * 2 and floor > 0
            and all(p.is_mount() and shutil.disk_usage(p).free > floor
                    for p in (workspace, Path('/mnt/e'))))


def _wal_resident(fd, offset, length):
    import ctypes as c
    import mmap
    vec = (c.c_ubyte * (length // mmap.PAGESIZE))()
    # The private mapping only furnishes an address for mincore. Never touch its pages.
    with mmap.mmap(fd, length, access=mmap.ACCESS_COPY, offset=offset) as buf:
        address = c.addressof(c.c_char.from_buffer(buf))
        if c.CDLL(None).mincore(c.c_void_p(address), c.c_size_t(length), vec):
            raise OSError('unsupported mincore')
    return bytes(vec)


def _wal_populate(fd, offset, length):
    import mmap
    with mmap.mmap(fd, length, access=mmap.ACCESS_READ, offset=offset) as buf:
        buf.madvise(getattr(mmap, 'MADV_POPULATE_READ', 22))  # Linux 5.14+


def _wal_locality(target, fd, expected, workspace, heartbeat):
    """Best effort only on a newly created, standalone, owned OpenBB backup."""
    if expected < _WAL_LOCALITY_MIN:
        return
    for offset in range(0, expected, 8 << 20):
        try:
            import sys
            import mmap
            length = min(8 << 20, expected - offset)
            if sys.platform != 'linux' or length % mmap.PAGESIZE:
                return
            if offset % (64 << 20) == 0 and not _wal_hint_room(workspace, expected):
                return
            st = os.fstat(fd)
            if (not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_size != expected
                    or st.st_uid != os.geteuid() or stat.S_IMODE(st.st_mode) != 0o600
                    or target.resolve(strict=True) != target or not os.path.samestat(st, target.lstat())):
                return
            pages = _wal_resident(fd, offset, length)
            hinted = False
            for miss in re.finditer(b'\x00{32,}', pages):
                _wal_populate(fd, offset + miss.start() * mmap.PAGESIZE,
                              (miss.end() - miss.start()) * mmap.PAGESIZE)
                hinted = True
            if hinted:
                time.sleep(0.008)
        except (OSError, MemoryError, BufferError, OverflowError, RuntimeError, ImportError,
                AttributeError, ValueError, TypeError, LookupError, StopIteration):
            return
        heartbeat('checking_sqlite_snapshot')


def _snapshot_sqlite(database: Path, staging: Path, logical_path: str, *, progress=None) -> dict:
    """SQLite's own read transaction, never copy a live main/WAL/SHM trio."""
    last_report, last_stage = 0.0, None
    def report(stage, *, force=False, **counters):
        nonlocal last_report, last_stage
        now = time.monotonic()
        if progress is not None and (force or stage != last_stage or now-last_report >= 5):
            last_report, last_stage = now, stage
            progress({'stage': stage, 'acceptance': False, **counters})

    def hash_snapshot(path):
        total, done = path.stat().st_size, 0
        digest = hashlib.sha256()
        report('hashing_sqlite_snapshot', force=True, logical_bytes_processed=0, logical_bytes_total=total)
        with path.open('rb') as stream:
            while chunk := stream.read(8 * 1024**2):
                digest.update(chunk)
                done += len(chunk)
                report('hashing_sqlite_snapshot', logical_bytes_processed=done, logical_bytes_total=total)
        if done != total or path.stat().st_size != total:
            raise SnapshotError('owned SQLite snapshot changed while hashing')
        report('hashing_sqlite_snapshot', force=True, logical_bytes_processed=done, logical_bytes_total=total)
        return digest.hexdigest()

    staging.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    marker = {"contract": "owned_sqlite_backup_intent_v1", "source": str(database),
              "source_relative": logical_path, "target": "snapshot.sqlite3"}
    if staging.exists():
        # A crash between mkdir and its first durable marker leaves no data.
        # Only that exact empty, owned directory may finish initialization.
        if (not staging.is_symlink() and staging.resolve() == staging and not any(staging.iterdir())
                and staging.stat().st_uid == os.geteuid() and stat.S_IMODE(staging.stat().st_mode) == 0o700):
            atomic_write_json(staging / "backup-intent.json", marker)
        if (staging.is_symlink() or staging.resolve() != staging
                or json.loads((staging / "backup-intent.json").read_text()) != marker
                or set(path.name for path in staging.iterdir()) - {
                    "backup-intent.json", "snapshot.sqlite3", "snapshot.sqlite3-journal",
                    "snapshot.sqlite3-wal", "snapshot.sqlite3-shm", "snapshot.json"}):
            raise SnapshotError("native SQLite staging differs from its durable owned intent")
        if (staging / "snapshot.json").exists():
            proof = json.loads((staging / "snapshot.json").read_text())
            from stockagent.data_sync.frozen_sqlite_workspace import materialized
            with materialized(staging, proof) as complete:
                payload = complete / "snapshot.sqlite3"
                if (payload.is_symlink() or payload.stat().st_size != proof["snapshot_bytes"]
                        or hash_snapshot(payload) != proof["snapshot_sha256"]):
                    raise SnapshotError("completed native SQLite backup changed")
            return proof
    else:
        staging.mkdir(mode=0o700)
        atomic_write_json(staging / "backup-intent.json", marker)
    target = staging / "snapshot.sqlite3"
    native_pages = False
    if (logical_path == '_state/openbb_archive.sqlite3' and _empty_wal_stage(staging)
            and database == Path(__file__).resolve().parents[2]/'data_openBB'/logical_path):
        from stockagent.data_sync import workspace_volume
        if workspace_volume.ENROLLMENT.is_file():
            workspace = Path(workspace_volume.configuration()['mount_point'])
            native_pages = (staging.parent.name == 'sqlite-snapshots'
                            and staging.parents[2] == workspace/'migration/dataset-versions'
                            and re.fullmatch(r'sqlite-[0-9a-f]{32}',staging.name) is not None
                            and database.resolve(strict=True) == database)
    if not native_pages:
        _require_capture_headroom(staging.parent, database.stat().st_size)
    if any(path.is_symlink() for path in staging.iterdir()):
        raise SnapshotError("native SQLite scratch is redirected")
    from stockagent.data_sync.materialized_cache import process_references_many
    if process_references_many([staging]):
        raise SnapshotError("native SQLite scratch is still used by another process")
    started = time.monotonic()
    report('snapshotting_sqlite_state', force=True)
    def sqlite_progress(_status, remaining, total):
        if time.monotonic() - started > 900:
            raise SnapshotError("consistent SQLite snapshot exceeded its bounded attempt")
        counters = ({'phase_completed_items': max(0, total-remaining), 'phase_total_items': total}
                    if type(total) is int and type(remaining) is int and total > 0 else {})
        report('snapshotting_sqlite_state', **counters)
    with closing(sqlite3.connect("file:" + quote(str(database), safe="/") + "?mode=ro", uri=True,
                                 timeout=5)) as original, ExitStack() as held:
        journal_mode = original.execute("PRAGMA journal_mode").fetchone()[0]
        if journal_mode == "wal":
            # Pin one WAL end mark before incremental backup. Otherwise busy
            # collectors can restart the entire copy after every 1024 pages.
            # WAL readers do not block writers; never hold this long read
            # transaction on a rollback-journal source.
            original.execute("BEGIN")
            original.execute("SELECT rootpage FROM sqlite_schema LIMIT 1").fetchall()
        expected_size = None
        if native_pages and journal_mode == "wal":
            expected_size, owned_fd = held.enter_context(_wal_workspace(original, staging))
        elif native_pages:
            _require_capture_headroom(staging.parent, database.stat().st_size)
        snapshot = held.enter_context(closing(sqlite3.connect(target)))
        original.backup(snapshot, pages=1024, progress=sqlite_progress, sleep=0.05)
        if expected_size is not None:
            if target.stat().st_size != expected_size:
                raise SnapshotError('native backup differs from its pinned SQLite page count')
            original.rollback()  # No source WAL pin during destination integrity checks.
        # Only the owned backup destination is normalized. A portable closed
        # backup must not depend on live destination WAL/SHM files, and a
        # connection context manager alone does NOT close its connection.
        report('finalizing_sqlite_snapshot', force=True)
        snapshot.commit()
        if snapshot.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
            raise SnapshotError("native SQLite backup did not become a standalone database")
        report('checking_sqlite_snapshot', force=True)
        if expected_size is not None and not snapshot.in_transaction:
            _wal_locality(target, owned_fd, expected_size, workspace, report)
        if progress is not None:
            def sqlite_check_heartbeat():
                report('checking_sqlite_snapshot')
                return 0
            snapshot.set_progress_handler(sqlite_check_heartbeat, 100000)
        try:
            if snapshot.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                raise SnapshotError("consistent SQLite snapshot failed its own integrity check")
        finally:
            if progress is not None:
                snapshot.set_progress_handler(None, 0)
    with target.open("rb") as stream:
        os.fsync(stream.fileno())
    proof = {"contract": "sqlite_backup_api_consistent_state_v1", "source_relative": logical_path,
             "snapshot_sha256": hash_snapshot(target), "snapshot_bytes": target.stat().st_size,
             "source_journal_mode": journal_mode,
             "source_read_snapshot_pinned": journal_mode == "wal",
             "destination_connections_closed": True,
             "raw_main_wal_shm_byte_copy": False}
    atomic_write_json(staging / "snapshot.json", proof)
    return proof


def _mutable_published_locations(source: Path) -> dict[str, tuple[str, ...] | None]:
    """Known closed/atomically replaced outputs, never arbitrary raw payloads.

    None means the direct Parquet children of this exact writer directory.
    OpenBB closes/checkpoints/validates its temporary catalog before replace;
    it is not a live in-place DuckDB backup. Native SQLite uses its own API.
    """
    if source.name in {'data_binance', 'data_bybit', 'data_okx'}:
        return {grain + '/_hot_tail': None for grain in ('1m', '15m', 'daily')}
    if source.name == 'data_taifex_public_history':
        return {'rules/normalized': None}
    if source.name == 'rules' and source.parent.name == 'data_taifex_public_history':
        # The existing rule-only catalog is a separate source from its whole
        # root complement. Both refer to the same original atomic publisher.
        return {'normalized': None}
    if source.name == 'data_finlab':
        # finlab_research_overlay closes and atomically replaces these exact
        # deterministic-token outputs, including existing build partitions.
        # A token is not immutable-inode evidence: later overlays can rewrite
        # it during a multi-hour baseline. Never probe raw descendants here.
        locations = {}
        normalized = source / 'normalized'
        if normalized.exists() or normalized.is_symlink():
            if normalized.resolve() != normalized or not normalized.is_dir():
                raise SnapshotError('FinLab normalized writer directory is redirected')
            locations['normalized'] = tuple(sorted(member.name for member in normalized.iterdir()
                if re.fullmatch(r'[0-9a-f]{24}\.parquet', member.name)))
        builds = normalized / 'builds'
        if builds.exists() or builds.is_symlink():
            if builds.resolve() != builds or not builds.is_dir():
                raise SnapshotError('FinLab normalized build directory is redirected')
            for directory in sorted(builds.iterdir()):
                if not re.fullmatch(r'[0-9a-f]{24}', directory.name):
                    continue
                if directory.resolve() != directory or not directory.is_dir():
                    raise SnapshotError('FinLab normalized build identity is redirected')
                locations['normalized/builds/' + directory.name] = tuple(sorted(
                    member.name for member in directory.iterdir()
                    if re.fullmatch(r'part-[0-9]{4}\.parquet', member.name)))
        return locations
    if source.name == 'data_openBB':
        # Reviewed catalog/monitor writers publish closed outputs. Arbitrary
        # raw/provider Parquet files do not inherit their mutable semantics.
        return {'.': ('openbb_l1.duckdb',), 'catalog': (
            'l1_compaction_status.parquet', 'l1_compaction_audit.parquet',
            'provider_eta.parquet', 'category_eta.parquet', 'provider_endpoint_eta.parquet',
            'coverage.parquet', 'equity_universe.parquet', 'currency_universe.parquet',
            'configured_credentials.parquet', 'provider_rate_limits.parquet',
            'completeness_contract_audit.parquet', 'compaction_summary.parquet',
            'compaction_audit.parquet')}
    if source.name == 'data_tw_public':
        # build_tw_public_training_features closes its temporary table and
        # checks source identities before os.replace. This is not permission
        # to copy arbitrary feature/raw Parquet files that change in place.
        locations = {'features': ('tw_public_stock_daily.parquet',
                                  'tw_public_research_wide_2014_v1.parquet')}
        daily = source / 'shioaji/daily'
        if daily.exists() or daily.is_symlink():
            if daily.resolve() != daily or not daily.is_dir():
                raise SnapshotError('Shioaji daily writer directory is redirected')
            # download_shioaji_tw_kbars closes and atomically replaces these
            # exact per-symbol tables. Other raw Parquet trees remain strict.
            locations['shioaji/daily'] = tuple(sorted(member.name for member in daily.iterdir()
                if re.fullmatch(r'[A-Za-z0-9]+\.parquet', member.name)))
        return locations
    return {}


def _mutable_control_file_locations(source: Path) -> dict[str, tuple[str, ...]]:
    """Exact operational filenames owned by the existing collectors.

    Lock *contents* can hold a changing storage epoch; capturing those bytes
    never replaces/unlinks the live lock inode or claims a source read lease.
    Probe only contract directories on an upgrade, not their raw descendants.
    """
    locations = {name: ('download_report.csv',) for name in ('shioaji', 'shioaji_1m')}
    if source.name in {'shioaji', 'shioaji_1m'}:
        locations['.'] = ('download_report.csv',)
    if source.name in {'data_binance', 'data_bybit', 'data_okx'}:
        locations.update({grain: ('.download.lock', 'download_report.csv', 'download_summary.json',
                                   'acquisition_capacity.json')
                          for grain in ('1m', '15m', 'daily')})
    if source.name == 'data_bybit':
        from stockagent.data_sync.partitioned_publication_heads import (
            BYBIT_ATOMIC_CSV_ADDITIONS, BYBIT_CONTRACT, working_reference,
        )

        locations['1m'] += ('symbols.csv',)
        # The funding owner replaces each complete coverage report atomically.
        locations['funding'] = ('funding_coverage.csv', 'funding_summary.json')
        for path in BYBIT_ATOMIC_CSV_ADDITIONS:
            directory, name = path.split('/')
            locations[directory] += (name,)
        for grain in ('1m', '15m', 'daily'):
            scope = grain+'/_hot_tail'
            directory = source/scope
            if directory.exists():
                if directory.resolve() != directory or not directory.is_dir():
                    raise SnapshotError('Bybit hot-tail reference directory is redirected')
                locations[scope] = tuple(member.name for member in directory.iterdir()
                    if working_reference(scope+'/'+member.name, BYBIT_CONTRACT))
    if source.name == 'data_taifex_public_history':
        from stockagent.data_sync.partitioned_publication_heads import TAIFEX_TABLES

        locations['rules/normalized'] = tuple(f'{name}.parquet.source.json' for name in TAIFEX_TABLES)
    if source.name in {'data_tw_futures', 'data_tw_index_futures'}:
        history = source / 'shioaji_history'
        if history.is_dir() and not history.is_symlink():
            for contract in sorted(history.iterdir()):
                if not contract.is_symlink() and contract.is_dir():
                    locations['shioaji_history/' + contract.name] = ('download.lock',)
    if source.name == 'data_tw_index_futures':
        from stockagent.data_sync.partitioned_publication_heads import TW_INDEX_FUTURES_TABLES

        locations['.'] = tuple(name+'.parquet.source.json' for name in TW_INDEX_FUTURES_TABLES)
    if source.name == 'data_tw_public':
        # The daily collector atomically replaces this run summary alongside
        # its CSV. Bind the named file to the current preparation only.
        locations['shioaji'] += ('download_summary.json',)
        # Both original builders atomically publish these exact companions.
        # They are separate fixed observations, not a globally atomic pair.
        from stockagent.data_sync.partitioned_publication_heads import (
            TW_DAILY_CONTRACT, TW_DAILY_TABLES, TW_RESEARCH_TABLE, working_reference,
        )

        locations['features'] = ('tw_public_stock_daily.summary.json',
                                 'tw_public_research_wide_2014_v1.research.json', TW_RESEARCH_TABLE+'.source.json')
        # _finish_historical_coverage_state uses _write_json and os.replace for
        # these exact market coverage records; data rows remain separate.
        locations['state'] = tuple(sorted(name + '.json' for name in TW_DAILY_TABLES))
        # Use the producer's closed reference names without importing a
        # downloader or walking the immutable historical partition trees.
        references = {name+'.parquet.source.json' for name in TW_DAILY_TABLES}
        with os.scandir(source) as files:
            references.update(item.name for item in files if item.name.endswith('.parquet.source.json')
                              and working_reference(item.name,TW_DAILY_CONTRACT))
        locations['.'] = tuple(sorted(references))
        daily = source / 'shioaji/daily'
        if daily.exists() or daily.is_symlink():
            if daily.resolve() != daily or not daily.is_dir():
                raise SnapshotError('Shioaji daily writer directory is redirected')
            locations['shioaji/daily'] = tuple(sorted(member.name for member in daily.iterdir()
                if re.fullmatch(r'[A-Za-z0-9]+\.summary\.json', member.name)))
        metadata = source / 'metadata'
        if metadata.is_dir() and not metadata.is_symlink():
            locations['metadata'] = tuple(member.name for member in metadata.iterdir()
                                          if member.name.endswith('_versions.jsonl'))
        journals = source / 'state/journals'
        if journals.is_dir() and not journals.is_symlink():
            # download_tw_public_data and download_tw_taiex_ohlc append these
            # exact per-dataset query receipts. Capture a complete stable file,
            # not a moving path or a truncated-to-last-newline prefix.
            locations['state/journals'] = tuple(member.name for member in journals.iterdir()
                                                if member.name.endswith('.jsonl'))
    if source.name == 'data_finlab':
        # download_finlab_history publishes this control before each API key.
        # Dated/raw response records must not inherit its mutable semantics.
        locations['runs'] = ('latest.json',)
        locations['catalog'] = ('discovery.json',)
        # The market collector atomically replaces its two queue frontiers,
        # shared provider backoff and bounded batch index. Calibration rewrites
        # the seed from original service/quota evidence. Dated batch_receipts
        # remain immutable payloads; none of these names imply a global clock.
        locations['intraday'] = ('minute_cursor.json', 'market_cursor.json',
                                 'source_backoff.json', 'batch_metrics.json',
                                 'batch_metrics_seed.json')
        # capture_empty_evidence rewrites the observation clock under the same
        # raw-content digest. Only these two reviewed producers are controls;
        # their immutable Feather evidence and arbitrary JSON remain strict.
        evidence = source / 'empty_evidence'
        if evidence.exists() or evidence.is_symlink():
            if evidence.resolve() != evidence or not evidence.is_dir():
                raise SnapshotError('FinLab empty evidence directory is redirected')
            from stockagent.data.finlab_acquisition_contract import safe_stem
            stems = tuple(safe_stem(key) + '-' for key in (
                'dividend_otc:權息', 'management_change_events:變更交易開始日'))
            locations['empty_evidence'] = tuple(sorted(member.name for member in evidence.iterdir()
                if any(member.name.startswith(stem)
                       and re.fullmatch(r'[0-9a-f]{64}\.json', member.name[len(stem):])
                       for stem in stems)))
    if source.name == 'data_finmind':
        # finmind_json_pipeline.run_cycle atomically replaces this bounded
        # summary after a batch. It is not one of the raw response records.
        locations.update({root: ('json_pipeline_last.json',)
                          for root in ('.', 'complement', 'sponsor')})
        # The announcement watcher replaces these two heads, while snapshots/
        # and checks/ retain the original dated evidence. They are not raw
        # financial observations or permission to freeze arbitrary plan files.
        locations['announcements'] = ('head.json', 'repair_plan.json')
        from stockagent.data_sync.partitioned_publication_heads import FINMIND_OPTION_WINDOWS

        options = source / FINMIND_OPTION_WINDOWS
        if options.exists() or options.is_symlink():
            if options.resolve() != options or not options.is_dir():
                raise SnapshotError('FinMind option checkpoint directory is redirected')
            for directory in options.iterdir():
                if not re.fullmatch(r'[a-f0-9]{64}', directory.name):
                    continue
                if directory.is_symlink() or not directory.is_dir():
                    raise SnapshotError('FinMind option task directory is redirected')
                locations[FINMIND_OPTION_WINDOWS+'/'+directory.name] = ('plan.json',)
    if source.name == 'data_openBB':
        # The priority queue and L1 compactor own these atomic control heads.
        # Probe exact names on retry instead of rescanning millions of shards.
        locations['_state'] = ('public_priority_cursors.json',
                               'public_priority_queue_event.json', 'public_priority_plan.json',
                               'l1_compaction_attempt_latest.json', 'l1_compaction_latest.json',
                               'last_run_summary.json', 'downloader_phase.json',
                               'catalog_followup_repair_latest.json', 'provider_scheduler.json',
                               'provider_cooldowns.json', 'monitor_latest.json', 'audit_latest.json',
                               'archive_end_date.txt', 'supervisor.pid', 'supervisor.lock',
                               'openbb_l1_compaction.lock', 'public_priority.lock')
        locations['catalog'] = ('completeness_contract_summary.json',)
    return locations


def _mutable_streamed_control_locations(source: Path) -> dict[str, tuple[str, ...]]:
    """Reviewed producer logs may exceed the small JSON control size bound.

    These are whole stable observations, not permissive append prefixes. An
    append/truncate during the bounded copy must retry before packing. Source
    logs remain intact and full original-byte recovery still gates acceptance.
    """
    if source.name == 'data_openBB':
        return {'logs': ('supervisor.log', 'supervisor.log.1',
                         'supervisor_launcher.log', 'supervisor-launch.log'),
                '_state': ('monitor_history.jsonl', 'monitor_dashboard_history.jsonl')}
    return {}


def _mutable_json_control_locations(source: Path) -> frozenset[str]:
    """Direct, named operational outputs; immutable article JSON is not a control.

    NewsHTTP atomically replaces provider cooldowns and per-origin robots
    policy caches under these directories. Their arbitrary provider/hash
    names cannot be recognized by generic status/progress filename suffixes.
    """
    if source.name == 'data_news_fulltext':
        return frozenset({'cooldowns', 'robots'})
    if source.name == 'data_tw_public':
        # The canonical collector atomically writes Data.gov catalog metadata
        # here; financial observations/raw responses are separate payloads.
        return frozenset({'metadata'})
    return frozenset()


def _validate_frozen_control(raw: bytes, *, json_control: bool, json_lines: bool) -> None:
    if json_control:
        json.loads(raw)
    elif json_lines:
        # Preserve the complete selected journal, never truncate a partial row
        # or substitute values. The collector appends complete JSON + newline.
        if raw and not raw.endswith(b'\n'):
            raise SnapshotError('public source journal has an incomplete final record')
        for line in raw.splitlines():
            json.loads(line)


def _finlab_part_donor_root(source):
    from stockagent.data_sync import provider_workspace
    if source == provider_workspace.ROOT / 'data_finlab':
        placement = provider_workspace.check_path(source)
        if placement is not None:
            return Path(placement['destination'])
    return source


def _share_sealed_finlab_part(source, target, logical, *, captured=None, donor_root=None):
    """Keep one inode for an exact, producer-sealed annual part and its private capture."""
    from stockagent.data_sync.desync_snapshots import _fsync_directory, rename_without_overwrite
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash

    if source.name != 'data_finlab' or FINLAB_ANNUAL_PART.fullmatch(logical) is None:
        return None
    original = (donor_root or source) / logical
    if (original.resolve(strict=True) != original or target.parent.resolve(strict=True) != target.parent
            or not original.samefile(source / logical)):
        raise SnapshotError('FinLab annual capture path is redirected')
    donor = payload_info(original)
    if (donor['mode'] != 0o444 or donor['uid'] != os.geteuid() or donor['gid'] != os.getegid()
            or donor['xattrs'] or donor['device'] != target.parent.stat().st_dev):
        return None
    old = None
    if captured is not None:
        old = payload_info(target)
        if (old['device'], old['inode']) == (donor['device'], donor['inode']):
            return None
        if (captured.get('capture_kind') != 'closed_atomic_published_payload' or captured.get('path') != str(target)
                or old['mode'] != 0o600 or old['uid'] != os.geteuid() or old['gid'] != os.getegid()
                or old['nlink'] != 1 or old['xattrs'] or old['size'] != captured['bytes']
                or donor['size'] != old['size']):
            return None
    temporary = target.with_name('.capture-' + uuid.uuid4().hex + '.partial')
    try:
        # Linking through the enrolled E path also works when the producer
        # path is a separate bind mount of the same ext4 filesystem.
        try:
            os.link(original, temporary, follow_symlinks=False)
        except OSError as error:
            import errno
            if error.errno in (errno.EXDEV, errno.ENOENT, errno.EMLINK, errno.EOPNOTSUPP):
                return None
            raise
        linked = payload_info(temporary)
        if any(linked[k] != donor[k] for k in ('device', 'inode', 'size', 'mtime_ns', 'mode', 'uid', 'gid', 'xattrs')):
            return None
        digest = stable_payload_hash(temporary, linked)
        if old is None:
            rename_without_overwrite(temporary, target)
        else:
            if digest != captured['sha256'] or stable_payload_hash(target, old) != digest:
                return None
            if payload_info(target) != old:
                raise SnapshotError('FinLab frozen capture changed before sharing')
            os.replace(temporary, target)
        _fsync_directory(target.parent)
        return {'path': str(target), 'sha256': digest, 'bytes': linked['size'],
                'capture_kind': 'closed_atomic_published_payload'}
    finally:
        temporary.unlink(missing_ok=True)


def share_prepared_finlab_parts(*, apply, guard, progress):
    """Coalesce closed FinLab captures in the existing pressure owner's turn."""
    from scripts.run_private_subset_reuse_queue import _current_operation
    from stockagent.data_sync import packed_snapshots as packed, workspace_volume
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    from stockagent.data_sync.packed_object_placement import regular_document

    config = workspace_volume.configuration()
    workspace = Path(workspace_volume.check(c=config)['mount_point'])
    cold = Path(config['cold_root'])
    _check_d_primary_mount(cold)
    floor = workspace_volume.catalog_write_reserve(config)
    operation, catalog = _current_operation(MIGRATION_OPERATIONS.parent)
    target_bytes = workspace_volume.catalog_reclaim_target(floor, datasets=catalog['datasets'])
    source = Path(__file__).resolve().parents[2] / 'data_finlab'
    donor = _finlab_part_donor_root(source)
    report = {'shared_files': 0, 'released_allocation_bytes': 0, 'target_bytes': target_bytes}
    def sample(state):
        return {**report, 'state': state, 'available_bytes': shutil.disk_usage(workspace).free}
    if shutil.disk_usage(workspace).free >= target_bytes:
        return sample('target_met')
    if (catalog['datasets'].get('finlab-research', {}).get('state') != 'waiting_retry'
            or donor == source or not donor.is_relative_to(workspace)):
        return sample('waiting_source_owner')
    prep_path = operation / 'preparations/finlab-research.json'
    prep = regular_document(prep_path, limit=16 * 1024**2)
    staging = Path(prep['controls_staging'])
    if (prep.get('source') != str(source) or prep.get('dataset') != 'finlab-research'
            or staging.parent != _migration_scratch_root(operation, create=False) / 'controls'
            or not re.fullmatch('controls-[a-f0-9]{32}', staging.name)
            or staging.resolve(strict=True) != staging or stat.S_IMODE(staging.stat().st_mode) != 0o700
            or staging.stat().st_uid != os.geteuid() or staging.stat().st_dev != workspace.stat().st_dev
            or regular_document(staging.with_suffix('.intent.json')).get('source') != str(source)):
        raise SnapshotError('FinLab preparation differs from the enrolled private workspace')
    candidates = []
    for logical, proof in prep['controls'].items():
        if not re.fullmatch(r'normalized/builds/[0-9a-f]{24}/part-[0-9]{4}\.parquet', logical):
            continue
        target = staging / logical
        if proof.get('path') != str(target) or proof.get('capture_kind') != 'closed_atomic_published_payload':
            continue
        try:
            current, saved = (donor / logical).lstat(), target.lstat()
        except FileNotFoundError:
            continue
        if (stat.S_ISREG(current.st_mode) and stat.S_IMODE(current.st_mode) == 0o444
                and stat.S_ISREG(saved.st_mode) and stat.S_IMODE(saved.st_mode) == 0o600
                and saved.st_nlink == 1 and current.st_size == saved.st_size == proof.get('bytes')):
            candidates.append((saved.st_blocks * 512, logical, proof))
    candidates.sort(key=lambda entry: -entry[0])
    report.update(candidate_files=len(candidates), candidate_bytes=sum(row[0] for row in candidates), examined_files=0)
    if not apply:
        return sample('planned')
    # The private publisher takes this dataset lock before using any census.
    # Yield it between groups, including when a new catalog turn selects FinLab.
    lock = cold / PRIVATE_RELATIVE / '.local-state/locks/publish-finlab-research.lock'
    prep_identity = prep_path.stat()
    for start in range(0, len(candidates), 8):
        guard()
        try:
            with packed._try_publication_lock(lock):
                observed, status = _current_operation(MIGRATION_OPERATIONS.parent)
                if (observed != operation or status['datasets']['finlab-research'].get('state') != 'waiting_retry'
                        or not os.path.samestat(prep_identity, prep_path.stat())):
                    return sample('waiting_source_owner')
                for size, logical, proof in candidates[start:start+8]:
                    if _share_sealed_finlab_part(source, staging / logical, logical, captured=proof, donor_root=donor):
                        report['shared_files'] += 1
                        report['released_allocation_bytes'] += size
                    report['examined_files'] += 1
        except PackedPublicationBusy:
            return sample('waiting_source_owner')
        progress(sample('sharing'))
        if shutil.disk_usage(workspace).free >= target_bytes:
            return sample('target_met')
    return sample('checked')


def retire_replaced_finmind_census(*, apply, guard, progress):
    """Retire only a previous operation's disposable index after checking its successor."""
    from scripts.run_private_subset_reuse_queue import _current_operation
    from stockagent.data_sync import workspace_volume
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash
    from stockagent.data_sync.packing_checkpoint import SourceCensusCheckpoint
    from stockagent.data_sync.packed_object_placement import regular_document

    dataset = 'finmind-free'
    config = workspace_volume.configuration()
    workspace = Path(workspace_volume.check(c=config)['mount_point'])
    floor = workspace_volume.catalog_write_reserve(config)
    active, current = _current_operation(MIGRATION_OPERATIONS.parent)
    row = current['datasets'].get(dataset, {})
    scope = Path('source-census-checkpoints') / dataset / _identity({
        'dataset':dataset, 'previous_refresh_receipt':(row.get('freshness_refresh') or {}).get('previous_receipt')})
    result = {'state':'no_candidate', 'target_bytes':floor, 'released_allocation_bytes':0}
    if row.get('domain') != 'host_private' or row.get('source') != str(Path(__file__).resolve().parents[2] / 'data_finmind'):
        return result
    successor = _migration_scratch_root(active, create=False) / scope
    if not (successor / 'census.sqlite').is_file():
        return result
    new = SourceCensusCheckpoint(successor, None)
    keep = new._read_record()
    if not keep or keep.get('state') != 'sealed':
        return result
    root = workspace / 'migration/dataset-versions'
    available = shutil.disk_usage(workspace).free
    for directory in sorted(root.iterdir()):
        previous = MIGRATION_OPERATIONS / directory.name
        if (previous == active or not re.fullmatch('[a-f0-9]{16}-[a-f0-9]{32}', directory.name)
                or not (directory / scope / 'census.json').is_file() or not previous.is_dir()):
            continue
        with _operation_owner(previous):
            guard()
            if directory != _migration_scratch_root(previous, create=False):
                raise SnapshotError('previous census is outside its operation')
            old_progress = regular_document(previous/'progress.json', limit=16*1024**2)
            old_row = old_progress.get('datasets', {}).get(dataset, {})
            try:
                old_update = datetime.fromisoformat(old_progress['updated_at_utc'])
                active_start = datetime.fromisoformat(current['created_at_utc'])
            except (TypeError, ValueError, KeyError):
                continue
            if (old_progress.get('contract') != CONTRACT or old_row.get('source') != row['source']
                    or old_row.get('domain') != row['domain'] or _same_migration_process(old_progress.get('runtime_owner'))
                    or old_update.tzinfo is None or active_start.tzinfo is None or old_update >= active_start
                    or not re.fullmatch('[a-f0-9]{64}', str(old_progress.get('plan_sha256')))
                    or not previous.name.startswith(old_progress['plan_sha256'][:16]+'-')
                    or _current_operation(MIGRATION_OPERATIONS.parent)[0] != active):
                continue
            prior = SourceCensusCheckpoint(directory / scope, None)
            old = prior._read_record()
            if not old or old.get('state') not in ('sealed', 'superseded'):
                continue
            if not os.path.lexists(prior.index):
                # A crash after the original unlink can leave a planned receipt.
                # Its recovery closes the journal without claiming bytes a second time.
                if apply and old['state'] == 'superseded':
                    prior.retire_superseded()
                continue
            if available >= floor and old['state'] != 'superseded':
                return {**result, 'state':'target_met', 'available_bytes':available}
            info = payload_info(prior.index)
            if (info['size'] != old.get('bytes') or info['nlink'] != 1 or info['xattrs']
                    or info['device'] != workspace.stat().st_dev):
                raise SnapshotError('previous FinMind census identity differs')
            if not apply:
                return {**result, 'state':'planned', 'candidate_bytes':info['allocated']}
            progress({**result, 'state':'checking_successor', 'candidate_bytes':info['allocated']})
            successor_info = payload_info(new.index)
            if (successor_info['size'] != keep.get('bytes') or stable_payload_hash(new.index, successor_info) != keep.get('sha256')
                    or new._read_record() != keep):
                raise SnapshotError('FinMind census checksum differs')
            if (_current_operation(MIGRATION_OPERATIONS.parent)[0] != active or prior._read_record() != old
                    or new._read_record() != keep or payload_info(new.index) != successor_info):
                raise SnapshotError('FinMind census selection changed during verification')
            guard()
            prior.retire_superseded(replaced_receipt=old)
            retired = regular_document(prior.root / ('census-retirement-' + old['sha256'] + '.json'))
            if (prior.index.exists() or retired.get('state') != 'retired'
                    or retired.get('allocated_bytes_reclaimed') != info['allocated']):
                raise SnapshotError('previous FinMind census retirement has no matching receipt')
            result.update(state='retired', released_allocation_bytes=info['allocated'],
                          successor_sha256=keep['sha256'], retired_sha256=old['sha256'],
                          available_bytes=shutil.disk_usage(workspace).free)
            return result
    return {**result, 'available_bytes':available}


def _freeze_streamed_observation(original: Path, target: Path, logical: str, *,
                                 capture_kind='closed_atomic_published_payload', json_lines=False,
                                 allow_growing_log_prefix=False) -> dict:
    """One bounded-memory stable-FD copy of a reviewed output or operational log."""
    from stockagent.data_sync.desync_snapshots import _fsync_directory, rename_without_overwrite
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash

    if allow_growing_log_prefix and (json_lines or logical != 'logs/supervisor.log'
                                     or original.parent.parent.name != 'data_openBB'):
        raise SnapshotError('growing log capture is not an enrolled producer')
    if target.exists():
        # Only a complete fsynced capture can acquire this final name. A crash
        # before saving the preparation must retain that observation, not copy
        # today's new catalog/tail over it.
        info = payload_info(target)
        return {'path': str(target), 'sha256': stable_payload_hash(target, info),
                'bytes': info['size'], 'capture_kind': capture_kind}
    signature = lambda info: (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
    for attempt in range(3):
        temporary = target.with_name('.capture-' + uuid.uuid4().hex + '.partial')
        try:
            descriptor = os.open(original, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
            with os.fdopen(descriptor, 'rb') as source:
                before = os.fstat(source.fileno())
                if not stat.S_ISREG(before.st_mode):
                    raise SnapshotError(f'published mutable source is not regular: {logical}')
                _require_capture_headroom(target.parent, before.st_size)
                if original.name == 'openbb_l1.duckdb' and original.with_suffix('.duckdb.wal').exists():
                    raise SnapshotError('OpenBB published catalog has a WAL; native owner recovery required')
                digest, copied, oversized = hashlib.sha256(), 0, False
                output_fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600)
                with os.fdopen(output_fd, 'wb') as output:
                    while block := (source.readline(64 * 1024**2 + 1) if json_lines else
                                    source.read(min(8 * 1024**2, before.st_size - copied
                                                    + (0 if allow_growing_log_prefix else 1)))):
                        if copied + len(block) > before.st_size:
                            oversized = True
                            break  # A growing in-place writer cannot make this copy unbounded.
                        if json_lines:
                            if len(block) > 64 * 1024**2 or not block.endswith(b'\n'):
                                raise SnapshotError(f'operational journal has an incomplete or oversized record: {logical}')
                            json.loads(block)
                        digest.update(block)
                        output.write(block)
                        copied += len(block)
                    after = os.fstat(source.fileno())
                    stable = not oversized and signature(before) == signature(after) and copied == before.st_size
                    captured_kind = capture_kind
                    if (not stable and allow_growing_log_prefix and not oversized and copied == before.st_size
                            and (before.st_dev, before.st_ino) == (after.st_dev, after.st_ino)
                            and after.st_size > before.st_size):
                        # This exact producer uses O_APPEND with copy/truncate
                        # rotation. Re-read the originally observed length to
                        # reject a concurrent truncate or in-place rewrite.
                        source.seek(0)
                        recheck, remaining = hashlib.sha256(), before.st_size
                        while remaining:
                            block = source.read(min(8 * 1024**2, remaining))
                            if not block:
                                break
                            remaining -= len(block)
                            recheck.update(block)
                        final = os.fstat(source.fileno())
                        current = original.lstat()
                        stable = (remaining == 0 and recheck.digest() == digest.digest()
                            and (before.st_dev, before.st_ino) == (final.st_dev, final.st_ino)
                            == (current.st_dev, current.st_ino) and stat.S_ISREG(current.st_mode)
                            and final.st_size >= before.st_size and current.st_size >= before.st_size)
                        if stable:
                            captured_kind = 'verified_operational_log_prefix'
                    if stable:
                        output.flush()
                        os.fsync(output.fileno())
            if not stable:
                if attempt == 2:
                    raise SnapshotError(f'published mutable source changed during capture: {logical}')
                continue
            rename_without_overwrite(temporary, target)
            _fsync_directory(target.parent)
            return {'path': str(target), 'sha256': digest.hexdigest(), 'bytes': copied,
                    'capture_kind': captured_kind}
        finally:
            temporary.unlink(missing_ok=True)  # This call's exact owned work file, never a source.
    raise AssertionError('bounded published capture did not return or reject')


def _freeze_futures_contract_catalog(source, staging, frozen, excluded):
    """Freeze the code table and the producer receipt that commits exactly those bytes."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes

    csv_name = 'taifex_contract_codes.csv'
    manifest_name = 'taifex_contract_codes.manifest.json'
    if {csv_name, manifest_name}.intersection(excluded):
        return
    previous = frozen.get(manifest_name)
    previous_raw = None
    if previous is not None:
        pinned = Path(previous['path'])
        if not pinned.is_relative_to(staging):
            raise SnapshotError('fixed TAIFEX catalog receipt is outside its preparation')
        previous_raw = read_stable_bytes(pinned, maximum=64*1024)
        if len(previous_raw) != previous['bytes'] or hashlib.sha256(previous_raw).hexdigest() != previous['sha256']:
            raise SnapshotError('fixed TAIFEX catalog receipt changed')

    def matches(raw, digest, size):
        body = json.loads(raw)
        return (isinstance(body, dict) and body.get('dataset') == 'taifex_contract_codes'
                and body.get('sha256') == digest and type(body.get('size')) is int and body['size'] == size)

    csv_row = frozen.get(csv_name)
    if csv_row is not None:
        if previous_raw is not None and matches(previous_raw, csv_row['sha256'], csv_row['bytes']):
            return
        raise SnapshotError('fixed TAIFEX catalog CSV lacks its matching receipt')
    csv_path, manifest_path = source/csv_name, source/manifest_name
    if previous is None and not os.path.lexists(csv_path) and not os.path.lexists(manifest_path):
        return
    # Two separate atomic producer renames can straddle a read. Only a
    # matching commitment can authorize the pair, including after a retry.
    for _ in range(3):
        csv = read_stable_bytes(csv_path, maximum=4*1024**2)
        digest = hashlib.sha256(csv).hexdigest()
        raw = previous_raw
        if raw is None or not matches(raw, digest, len(csv)):
            raw = read_stable_bytes(manifest_path, maximum=64*1024)
        if matches(raw, digest, len(csv)):
            break
    else:
        raise SnapshotError('TAIFEX catalog CSV is waiting for its matching producer receipt')
    pair = staging/('taifex-catalog-' + hashlib.sha256(raw).hexdigest())
    pair.mkdir(mode=0o700, exist_ok=True)
    if pair.resolve(strict=True) != pair or pair.stat().st_uid != os.geteuid() or stat.S_IMODE(pair.stat().st_mode) != 0o700:
        raise SnapshotError('TAIFEX catalog pair staging differs')
    for name, payload in ((csv_name, csv), (manifest_name, raw)):
        if name == manifest_name and previous is not None and previous_raw == raw:
            continue
        path = pair/name
        if os.path.lexists(path):
            if read_stable_bytes(path, maximum=4*1024**2) != payload:
                raise SnapshotError('TAIFEX catalog pair staging changed')
        else:
            _require_capture_headroom(pair, len(payload))
            atomic_write_bytes(path, payload, mode=0o600, durable=True)
        frozen[name] = {'path': str(path), 'sha256': hashlib.sha256(payload).hexdigest(), 'bytes': len(payload)}
    if previous is not None and previous_raw != raw:
        frozen[manifest_name]['previous_observed_receipt'] = previous


def _plain_control_name(name, json_control, all_json, control_names):
    return ((json_control or name == ".sync.lock")
            and (all_json or name in control_names or name.endswith(("_status.json", "_progress.json", "_state.json"))))


def _finmind_control_walk(source, excluded, mounts, databases, advance, control_files, control_names):
    """One mandatory census for FinMind controls and every SQLite candidate.

    Keep only a directory frontier and the matched filenames. Check the
    descriptor of *every* directory, including those without any controls.
    """
    mounted = {str(root): (device, inode) for root, device, inode in mounts}
    ignored = {str(source / name) for name in excluded}
    exact = {str(source / folder): names for folder, names in control_files.items()}
    root = str(source)
    if root not in mounted:
        raise SnapshotError("FinMind control root is not enrolled")
    pending = [(root, mounted[root][0], False)]
    while pending:
        directory, device, latest = pending.pop()
        expected_inode = None
        if directory in mounted:
            device, expected_inode = mounted[directory]
        children, files = [], []
        advance(True)
        descriptor = os.open(directory, _SCAN_DIRECTORY)
        try:
            info = os.fstat(descriptor)
            if info.st_dev != device or (expected_inode is not None and info.st_ino != expected_inode):
                raise SnapshotError("local control capture crossed outside its fixed source mounts")
            named = exact.get(directory, ())
            all_json = latest or directory == root
            with os.scandir(descriptor) as entries:
                for entry in entries:
                    if entry.is_dir(follow_symlinks=False):
                        child = directory + "/" + entry.name
                        if child not in ignored:
                            children.append(child)
                        continue
                    advance(False)
                    lower = entry.name.lower()
                    if lower.endswith(_DATABASE_EXTENSIONS):
                        path = directory + "/" + entry.name
                        if (path not in ignored and entry.is_file(follow_symlinks=False)
                                and _sqlite_header(entry.name, parent=descriptor, device=device)):
                            databases.append(Path(path))
                    elif (entry.name in named or
                          _plain_control_name(entry.name, lower.endswith(".json"), all_json, control_names)):
                        files.append(entry.name)
        finally:
            os.close(descriptor)
        if files:
            yield directory, [], files
        pending.extend((child, device, latest or child.endswith("/latest"))
                       for child in sorted(children, reverse=True))


def _finmind_sqlite_exclusions(source, relative):
    # In particular, a path previously occupied by a database cannot hide
    # a new subtree during the census. Never traverse a redirected root.
    names = (relative, relative + "-wal", relative + "-shm", relative + "-journal")
    for name in names:
        try:
            info = (source / name).lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(info.st_mode):
            raise SnapshotError("FinMind SQLite path is no longer a regular file")
    return names


def _freeze_controls(source: Path, staging: Path, excluded: list[str], *, existing=None,
                     progress=None, upgrade_from=None, local_mounts=(), immutable_paper_journal=False,
                     discover_sqlite=None, intent_excluded=None) -> dict:
    """Freeze bounded controls and known atomically published mutable outputs.

    Unknown in-place writers are NOT silently accepted: the canonical source
    fences still reject their selected payloads. These common metadata files
    are copied before the raw cohort census so always-on status writers do not
    invalidate a multi-hour baseline. Known closed catalog/tail/summary outputs
    get the same fixed-observation treatment, not a fabricated atomic workspace.
    """
    staging.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    intent_path = staging.with_suffix(".intent.json")
    scope = TW_PUBLIC_CONTROL_SCOPE if source.name == 'data_tw_public' else CONTROL_SCOPE
    previous_tw = ('tw_public_working_tables_v28',) if source.name == 'data_tw_public' else ()
    if intent_excluded is not None and (source.name != 'data_finmind' or upgrade_from != CONTROL_SCOPE
            or not set(intent_excluded) < set(excluded) or discover_sqlite is not None):
        raise SnapshotError("invalid prior FinMind control scope")
    intent = {"contract": scope, "source": str(source),
              "excluded": sorted(excluded if intent_excluded is None else intent_excluded)}
    if intent_path.exists():
        previous_intent = json.loads(intent_path.read_bytes())
        if intent_path.is_symlink() or previous_intent not in tuple(
                {**intent, "contract": version} for version in
                (scope, *previous_tw, CONTROL_SCOPE, "recursive_mutable_controls_v2", "recursive_mutable_controls_v3",
                 "recursive_mutable_controls_v4", "recursive_mutable_controls_v5",
                 "recursive_mutable_controls_v6", "recursive_mutable_controls_v7",
                 "recursive_mutable_controls_v8", "recursive_mutable_controls_v9",
                 "recursive_mutable_controls_v10", "recursive_mutable_controls_v11",
                 "recursive_mutable_controls_v12", "recursive_mutable_controls_v13",
                 "recursive_mutable_controls_v14", "recursive_mutable_controls_v15",
                 "recursive_mutable_controls_v16", "recursive_mutable_controls_v17",
                 "recursive_mutable_controls_v18", "recursive_mutable_controls_v19",
                 "recursive_mutable_controls_v20", "recursive_mutable_controls_v21",
                 "recursive_mutable_controls_v22", "recursive_mutable_controls_v23",
                 "recursive_mutable_controls_v24", "recursive_mutable_controls_v25", "recursive_mutable_controls_v26")):
            raise SnapshotError("control freeze intent changed")
        if previous_intent != intent:
            # Expand the named control scope without replacing retained
            # captures or repeating a native SQLite backup.
            atomic_write_json(intent_path, intent)
    else:
        if staging.exists():
            raise SnapshotError("control freeze staging has no owned intent")
        atomic_write_json(intent_path, intent)
    staging.mkdir(mode=0o700, parents=True, exist_ok=True)
    if (staging.resolve() != staging or staging.stat().st_uid != os.geteuid()
            or stat.S_IMODE(staging.stat().st_mode) != 0o700):
        raise SnapshotError("control freeze staging is not private")
    frozen = dict(existing or {})
    if source.name == 'data_tw_futures':
        _freeze_futures_contract_catalog(source, staging, frozen, excluded)
    finlab_parts = _finlab_part_donor_root(source) if source.name == 'data_finlab' else None
    examined = 0
    scan_total = None
    captured_bytes = sum(row["bytes"] for row in frozen.values())
    last_progress = time.monotonic()
    def report():
        if progress is not None:
            progress({"stage": "freezing_mutable_controls", "acceptance": False,
                      "files_completed": 0, "files_total": None,
                      "logical_bytes_processed": 0, "logical_bytes_total": None,
                      "files_examined": examined, "controls_frozen": len(frozen),
                      "control_bytes_frozen": captured_bytes,
                      **({'additional_sqlite_found':len(discover_sqlite)}
                         if discover_sqlite is not None else {}),
                      **({'control_scan_total':scan_total} if scan_total is not None else {})})
    report()
    control_names = {"state.json", "manifest.json", "checkpoint.json", "cursor.json", "current.json",
                     "status.json", "progress.json", "history.json", "active_run.json", ".sync.lock"}
    published_locations = _mutable_published_locations(source)
    control_file_locations = _mutable_control_file_locations(source)
    streamed_control_locations = _mutable_streamed_control_locations(source)
    json_control_locations = _mutable_json_control_locations(source)
    if discover_sqlite is not None and (source.name != 'data_finmind' or upgrade_from is not None
            or not local_mounts or published_locations or streamed_control_locations or json_control_locations):
        raise SnapshotError("shared discovery requires the full FinMind control census")
    def walk_error(error):
        raise error
    if upgrade_from in {'recursive_mutable_controls_v3', 'recursive_mutable_controls_v4',
                        'recursive_mutable_controls_v5', 'recursive_mutable_controls_v6',
                        'recursive_mutable_controls_v7', 'recursive_mutable_controls_v8',
                        'recursive_mutable_controls_v9', 'recursive_mutable_controls_v10',
                        'recursive_mutable_controls_v11', 'recursive_mutable_controls_v12',
                        'recursive_mutable_controls_v13', 'recursive_mutable_controls_v14',
                        'recursive_mutable_controls_v15', 'recursive_mutable_controls_v16',
                        'recursive_mutable_controls_v17', 'recursive_mutable_controls_v18',
                        'recursive_mutable_controls_v19', 'recursive_mutable_controls_v20',
                        'recursive_mutable_controls_v21', 'recursive_mutable_controls_v22',
                        'recursive_mutable_controls_v23', 'recursive_mutable_controls_v24',
                        'recursive_mutable_controls_v25', 'recursive_mutable_controls_v26', CONTROL_SCOPE, scope, *previous_tw}:
        # Completed recursive censuses only need named delta probes. v4 added
        # reports/atomic outputs; v5 added rule-only TAIFEX, v6 news controls.
        # v7 adds native CEX reports/lock epochs and the official feature table;
        # v8 repeats ONLY these named probes on retry; v9 adds the canonical
        # public catalog metadata/version journal directory; v10 adds exact
        # FinMind batch summaries and OpenBB public-priority queue controls;
        # v11 adds direct public query journals and OpenBB compactor heads.
        # v12 adds the FinLab run head and exact public feature companions.
        # v13 completes reviewed FinLab discovery/OpenBB operational producers.
        # v14 adds the FinLab intraday frontiers/backoff/batch summary, not the
        # immutable dated batch receipts or another SQLite snapshot.
        # v15 adds only the FinMind announcement watcher's two mutable heads.
        # v16 adds the FinLab overlay's exact token/year closed outputs.
        # v17 adds only the two reviewed mutable null-audit JSON reports.
        # v18 adds exact TW market-coverage states and Shioaji daily tables.
        # v19 freezes each CEX collector's atomically replaced grain summary.
        # v20 binds the Bybit one-minute symbol roster written by the collector.
        # v21 observes the exact TAIFEX working-table references.
        # v22 applies the same fixed binding to published Bybit hot-tail references.
        # v23 freezes the two atomic Bybit funding coverage reports.
        # v24 freezes the grain-level acquisition capacity observations.
        # v25 observes the published TW daily market table references.
        # v26 observes the original Taiwan index futures working table references.
        # v27 captures FinMind option plans and the TW research feature reference.
        # TW v28 adds provider references, keeping other producers' censuses intact.
        # TW v29 adds the daily Shioaji run summary. Keep the existing captures.
        # Never rewalk millions of raw files or replace retained observations.
        locations = [source / name for name in control_file_locations]
        locations.extend(source / name for name in published_locations)
        locations.extend(source / name for name in streamed_control_locations)
        locations.extend(source / name for name in sorted(json_control_locations))
        def delta_walks():
            for directory in dict.fromkeys(locations):
                location = directory.relative_to(source).as_posix()
                if (directory.resolve() != directory or not directory.is_dir()
                        or any(location == name or location.startswith(name + '/') for name in excluded)):
                    continue
                files = {name for name in control_file_locations.get(location, ())
                         if (directory / name).exists()}
                files.update(name for name in streamed_control_locations.get(location, ())
                             if (directory / name).exists())
                if location in published_locations:
                    named = published_locations[location]
                    files.update((member.name for member in directory.iterdir() if member.name.endswith('.parquet'))
                                 if named is None else (name for name in named if (directory / name).exists()))
                if location in json_control_locations:
                    files.update(member.name for member in directory.iterdir() if member.name.endswith('.json'))
                yield directory, [], sorted(files)
        walks = delta_walks()
    elif discover_sqlite is not None:
        directories = 0
        def advance(is_directory):
            nonlocal directories, examined, last_progress
            if is_directory:
                directories += 1
                check = not directories % 512
            else:
                examined += 1
                check = not examined % 1024
            if check and progress is not None and time.monotonic() - last_progress >= 5:
                last_progress = time.monotonic()
                report()
        walks = _finmind_control_walk(source, excluded, local_mounts, discover_sqlite, advance,
                                      control_file_locations, control_names)
    else:
        walks = os.walk(source, followlinks=False, onerror=walk_error)
    for directory, names, files in walks:
        directory = Path(directory)
        expected_device = None
        if local_mounts:
            root, expected_device, expected_inode = next(row for row in local_mounts if directory.is_relative_to(row[0]))
            info = directory.lstat()
            if info.st_dev != expected_device or (root == directory and info.st_ino != expected_inode):
                raise SnapshotError("local control capture crossed outside its fixed source mounts")
        relative = directory.relative_to(source)
        names[:] = sorted(name for name in names
                          if (relative / name).as_posix() not in excluded)
        if immutable_paper_journal and directory == source and not names:
            scan_total = len(files)
        all_json = not relative.parts or "latest" in relative.parts
        location = relative.as_posix()
        for name in sorted(files):
            if discover_sqlite is None:
                examined += 1
            if (discover_sqlite is None and progress is not None and examined % 1024 == 0
                    and time.monotonic() - last_progress >= 5):
                last_progress = time.monotonic()
                report()
            # Classify names BEFORE constructing/stating millions of immutable
            # payload paths. Only candidate controls need a file-level stat.
            json_control = name.lower().endswith(".json")
            named_file_control = name in control_file_locations.get(location, ())
            streamed_control = name in streamed_control_locations.get(location, ())
            json_lines = (source.name == 'data_tw_public' and (
                (location == 'metadata' and name.endswith('_versions.jsonl'))
                or (location == 'state/journals' and name.endswith('.jsonl'))))
            published_payload = (location in published_locations and (
                name in published_locations[location] if published_locations[location] is not None
                else name.endswith('.parquet')))
            declared_json_control = json_control and location in json_control_locations
            if not (published_payload or streamed_control or named_file_control or declared_json_control
                    or _plain_control_name(name, json_control, all_json, control_names)):
                continue
            logical = (relative / name).as_posix()
            if logical in frozen or logical in excluded:
                continue
            original = directory / name
            before = original.lstat()
            if expected_device is not None and before.st_dev != expected_device:
                raise SnapshotError("local control capture crossed outside its fixed source mounts")
            if not stat.S_ISREG(before.st_mode) or (not (published_payload or streamed_control)
                                                   and before.st_size > 64 * 1024**2):
                if published_payload or streamed_control:
                    raise SnapshotError(f'published mutable payload exceeds its bounded capture: {logical}')
                continue
            target = staging / logical
            # The journal publisher installs readonly hash-named objects without
            # replacement. The packed inventory checks the address against the
            # member digest. Adopt any capture already installed by an older worker.
            if (immutable_paper_journal and not before.st_mode & 0o222
                    and PAPER_JOURNAL_OBJECT.fullmatch(logical) and not os.path.lexists(target)):
                continue
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            if target.resolve() != target or target.is_symlink():
                raise SnapshotError("control freeze target is redirected")
            if published_payload or streamed_control:
                streamed_jsonl = streamed_control and name.endswith('.jsonl')
                openbb_supervisor = source.name == 'data_openBB' and logical == 'logs/supervisor.log'
                shared = None
                if published_payload and source.name == 'data_finlab' and not os.path.lexists(target):
                    shared = _share_sealed_finlab_part(source, target, logical, donor_root=finlab_parts)
                if shared is not None:
                    frozen[logical] = shared
                    captured_bytes += shared['bytes']
                    continue
                frozen[logical] = _freeze_streamed_observation(original, target, logical,
                    capture_kind=('verified_operational_log_prefix' if openbb_supervisor else
                                  'stable_operational_jsonl' if streamed_jsonl else 'stable_operational_log')
                        if streamed_control else 'closed_atomic_published_payload',
                    json_lines=streamed_jsonl, allow_growing_log_prefix=openbb_supervisor)
                captured_bytes += frozen[logical]['bytes']
                continue
            if target.exists():
                # A crash can leave an atomically installed complete capture.
                # Reuse that exact private observation, not today's new value.
                raw = target.read_bytes()
                if len(raw) > 64 * 1024**2:
                    raise SnapshotError("retained control capture is oversized")
                _validate_frozen_control(raw, json_control=json_control, json_lines=json_lines)
            else:
                for attempt in range(3):
                    descriptor = os.open(original, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
                    try:
                        src = os.fdopen(descriptor, "rb")
                    except BaseException:
                        os.close(descriptor)
                        raise
                    with src:
                        first = os.fstat(src.fileno())
                        if not stat.S_ISREG(first.st_mode) or first.st_size > 64 * 1024**2:
                            raise SnapshotError("control source exceeded its bounded regular-file scope")
                        raw = src.read(first.st_size + 1)
                        last = os.fstat(src.fileno())
                    # Atomic source replacement is harmless to the held FD.
                    # In-place writes still fail the size/mtime/content fences.
                    signature = lambda info: (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
                    if signature(first) == signature(last) and len(raw) == first.st_size:
                        _validate_frozen_control(raw, json_control=json_control, json_lines=json_lines)
                        break
                    if attempt == 2:
                        raise SnapshotError(f"control file changed during bounded freeze: {logical}")
                _require_capture_headroom(target.parent, len(raw))
                atomic_write_bytes(target, raw, mode=0o600, durable=True)
            frozen[logical] = {"path": str(target), "sha256": hashlib.sha256(raw).hexdigest(),
                               "bytes": len(raw)}
            captured_bytes += len(raw)
    report()
    return frozen




def _preparation_path(args, dataset):
    return getattr(args, 'source_control_root', args.migration_state).absolute() / 'preparations' / (dataset + '.json')


def _finmind_preparation_base(args, source):
    from stockagent.data_sync.packed_member_stream import read_stable_bytes

    base_path = getattr(args, 'finmind_previous_receipt', None)
    if base_path is None:
        return None, {}, {}
    previous_path = Path(base_path)
    try:
        base = json.loads(read_stable_bytes(previous_path, maximum=16*1024**2))
        if (not isinstance(base, dict) or base.get('contract') != 'stockagent.whole_root_refresh_previous.v1'
                or base.get('dataset') != 'finmind-free' or base.get('source_root') != source.name
                or _identity(base) != previous_path.stem):
            return None, {}, {}
        previous = base['previous']
        sha = previous['manifest_sha256']
        if (previous.get('state') not in COMMITTED_STATES or not re.fullmatch(r'[a-f0-9]{64}', sha)
                or not isinstance(previous.get('snapshot_id'), str)):
            return None, {}, {}
        publication = previous['publication']
        if publication.get('state') != 'published':
            return None, {}, {}
        states = {row['source_relative']:row for row in publication.get('sqlite_states', [])}
        controls = publication.get('frozen_control_files', {})
        if 'frozen_controls_receipt' in publication:
            pin = publication['frozen_controls_receipt']
            path = Path(pin['path'])
            origin = previous_path.parent.parent.parent
            if (not path.is_relative_to(origin) or path.parent.name != 'preparations'
                    or path.name != 'finmind-free.json'):
                return None, {}, {}
            raw = read_stable_bytes(path, maximum=256*1024**2)
            document = json.loads(raw)
            controls = document['controls']
            if (hashlib.sha256(raw).hexdigest() != pin['sha256'] or document['dataset'] != 'finmind-free'
                    or document['source'] != str(source) or len(controls) != pin['files']):
                return None, {}, {}
        if not isinstance(controls, dict):
            return None, {}, {}
        return {'snapshot_id':previous['snapshot_id'], 'manifest_sha256':sha}, states, controls
    except (OSError, TypeError, ValueError, KeyError, AttributeError, SnapshotError):
        return None, {}, {}  # Bootstrap a complete preparation if its comparison base cannot be read.


def _reuse_finmind_sqlite(cold, frozen, row, earlier):
    """Reuse an exact D generation after comparing a fresh native backup and its controls."""
    from stockagent.data_sync import packed_snapshots as packed

    if (not earlier or earlier.get('consistent_state') != row['consistent_state']
            or earlier.get('dataset') != row['dataset']):
        return None
    try:
        with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock', shared=True):
            fixed = resolve_packed_snapshot_id(cold, row['dataset'], earlier['snapshot_id'])
            metadata = fixed.manifest.get('metadata', {})
            if (fixed.manifest_sha256 != earlier['manifest_sha256']
                    or metadata.get('role') != 'private_consistent_sqlite_state'
                    or metadata.get('source_relative') != row['source_relative']):
                return None
            items = {item['path']:item for item in packed._load_inventory(cold, fixed.manifest)}
            if set(items) != {'snapshot.sqlite3', 'snapshot.json', 'backup-intent.json'}:
                return None
            proof = row['consistent_state']
            for name, item in items.items():
                path = frozen/name
                info = path.lstat()
                if not stat.S_ISREG(info.st_mode) or item['kind'] != 'file' or item['mode'] != stat.S_IMODE(info.st_mode):
                    return None
                sha = proof['snapshot_sha256'] if name == 'snapshot.sqlite3' else sha256_file(path)
                if (item['sha256'] != sha or item['size'] != info.st_size
                        or name == 'snapshot.sqlite3' and info.st_size != proof['snapshot_bytes']):
                    return None
            return fixed
    except (OSError, KeyError, ValueError, SnapshotError):
        return None  # The normal snapshot publisher retains ownership and verifies a missing donor.


def _finmind_preparation_delta(path, prepared, base, previous_states, previous_controls):
    def identity(row, kind):
        if kind == 'sqlite':
            state = row['consistent_state']
            return {**{key:row[key] for key in ('dataset','snapshot_id','manifest_sha256')},
                    'sha256':state['snapshot_sha256'], 'bytes':state['snapshot_bytes']}
        return {key:row[key] for key in ('sha256','bytes')}

    current = {row['source_relative']:row for row in prepared['sqlite_states']}
    receipt = {'contract':'stockagent.finmind_prepared_batch_delta.v1', 'dataset':'finmind-free',
               'scope':'native_sqlite_and_frozen_controls', 'base':base, 'scopes':{}}
    for kind, before, after in (('sqlite', previous_states, current),
                                ('controls', previous_controls, prepared['controls'])):
        old = {name:identity(row, kind) for name,row in before.items()}
        updated = {name:identity(row, kind) for name,row in after.items()}
        changes = {name:row for name,row in updated.items() if row != old.get(name)}
        receipt['scopes'][kind] = {'members':len(updated), 'unchanged':len(updated)-len(changes),
            'inventory_sha256':_identity(updated), 'changed':changes,
            'missing_from_current_preparation':sorted(old.keys()-updated.keys())}
    digest = _identity(receipt)
    target = path.parent.parent/'finmind-prepared-deltas'/(digest+'.json')
    if target.is_symlink() or target.parent.resolve() != target.parent:
        raise SnapshotError('FinMind prepared batch delta is redirected')
    if target.exists():
        if _identity(json.loads(target.read_bytes())) != digest:
            raise SnapshotError('FinMind prepared batch delta changed after sealing')
    else:
        atomic_write_json(target, receipt, durable=True)
    return {'receipt':str(target), 'identity':digest, 'baseline_bound':base is not None,
            'counts':{key:{'members':row['members'], 'changed':len(row['changed']), 'unchanged':row['unchanged']}
                      for key,row in receipt['scopes'].items()}}


def _repack_evidence_workspace() -> Path:
    from stockagent.data_sync import workspace_volume
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    return Path(config['mount_point'])


def _reconcile_prepared_sqlite(entry: dict, args, cold: Path, prepared: dict, *, states=None) -> None:
    """Follow exact physical encodings of the already-frozen SQLite observation.

    Reuse the original backup's bytes and clocks. A missing manifest may have
    been retired after a complete exact repack; a corrupt extant manifest is
    still an error. The final reference is persisted while retirement is fenced.
    """
    from stockagent.data_sync import packed_snapshots as packed, repack_generation_evidence as evidence
    for row in prepared['sqlite_states'] if states is None else states:
        try:
            fixed = resolve_packed_snapshot_id(cold, row['dataset'], row['snapshot_id'])
        except FileNotFoundError:
            original = cold/'manifests'/row['dataset']/(row['snapshot_id']+'.json')
            if os.path.lexists(original):
                raise  # Missing payload is different from a retired manifest.
            workspace = _repack_evidence_workspace()
            with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock', shared=True):
                current = resolve_latest_packed(cold, row['dataset'], require_objects=False)
                proof = evidence.chain(cold, workspace, row['dataset'], row, private=True, current=current)
                if (proof is None or current.manifest.get('metadata', {}).get('role') != 'private_consistent_sqlite_state'
                        or current.manifest['metadata'].get('source_relative') != row['source_relative']):
                    raise SnapshotError('prepared SQLite successor is not its original frozen state')
                matches = [item for item in packed._iter_inventory(cold, current.manifest)
                           if item.get('path') == 'snapshot.sqlite3']
                state = row['consistent_state']
                if (len(matches) != 1 or matches[0].get('kind') != 'file'
                        or matches[0].get('size') != state['snapshot_bytes']
                        or matches[0].get('sha256') != state['snapshot_sha256']):
                    raise SnapshotError('prepared SQLite successor changed its frozen database bytes')
                fixed = resolve_packed_snapshot_id(cold, row['dataset'], proof['snapshot_id'])
                if fixed.manifest_sha256 != proof['manifest_sha256']:
                    raise SnapshotError('prepared SQLite successor changed before binding')
                history = row.setdefault('physical_repack_rebindings', [])
                if not isinstance(history, list) or len(history) >= 32:
                    raise SnapshotError('prepared SQLite rebinding history exceeds its bound')
                history.append(proof)
                row.update(snapshot_id=proof['snapshot_id'], manifest_sha256=proof['manifest_sha256'])
                atomic_write_json(_preparation_path(args, entry['dataset']), prepared)
        if fixed.manifest_sha256 != row['manifest_sha256']:
            raise SnapshotError('prepared SQLite release identity changed')


def _sqlite_archive_layout_confirmed(cold, dataset, manifest):
    from stockagent.data_sync import packed_sqlite_delta as delta
    if manifest.get('schema_version') == delta.SCHEMA:
        return manifest['archive'].get('format') == delta.FORMAT and delta.eligible(dataset,manifest.get('metadata'))
    from stockagent.data_sync.repack_generation_evidence import source_layout_confirmed
    from stockagent.data_sync.packed_snapshots import sparse_pack_reference
    objects = manifest.get('archive', {}).get('objects')
    return (isinstance(objects, list) and bool(objects)
            and all(item.get('kind') == 'pack' and not sparse_pack_reference(item) for item in objects)
            and source_layout_confirmed(cold, dataset, manifest))


def _upgrade_prepared_sqlite(entry: dict, args, cold: Path, prepared: dict, *, states=None,
                            bind_preparation=True) -> None:
    """Re-encode this owner's frozen SQLite states without a new live backup.

    Old parent/research references remain valid. A crash after publication but
    before rebinding may adopt only an exact same-observation successor; never
    overwrite another SQLite observation's newer head.
    """
    from stockagent.data_sync import packed_snapshots as packed

    def logical_inventory(selected):
        with closing(packed._iter_inventory(cold, selected.manifest)) as rows:
            return [{key: row[key] for key in ('path', 'kind', 'mode', 'size', 'sha256', 'target') if key in row}
                    for row in rows]

    for row in prepared['sqlite_states'] if states is None else states:
        state_wall, state_cpu = time.monotonic(), time.process_time()
        old = resolve_packed_snapshot_id(cold, row['dataset'], row['snapshot_id'])
        if old.manifest_sha256 != row['manifest_sha256']:
            raise SnapshotError('prepared SQLite layout source identity changed')
        if _sqlite_archive_layout_confirmed(cold, row['dataset'], old.manifest):
            continue
        metadata = old.manifest.get('metadata', {})
        if (metadata.get('role') != 'private_consistent_sqlite_state'
                or metadata.get('source_relative') != row['source_relative']
                or metadata.get('shared_export') != 'false' or metadata.get('nas_export') != 'false'):
            raise SnapshotError('prepared SQLite layout belongs to another source owner')
        current = resolve_latest_packed(cold, row['dataset'], require_objects=False)
        repack_source = old
        saved = None
        if current.manifest_sha256 != old.manifest_sha256:
            inherited = {key: value for key, value in current.manifest.get('metadata', {}).items()
                         if key != 'physical_repack_original_manifest_sha256'}
            original = {key: value for key, value in metadata.items()
                        if key != 'physical_repack_original_manifest_sha256'}
            if inherited != original or logical_inventory(current) != logical_inventory(old):
                # The original bound release is still valid; its source owner
                # must not republish it over a genuinely different observation.
                continue
            if _sqlite_archive_layout_confirmed(cold, row['dataset'], current.manifest):
                saved = current
            else:
                repack_source = current
        if saved is None:
            source = Path(row['retained_snapshot_staging'])
            if not source.is_dir():
                continue  # Preserve the binding; absence is not permission to resnapshot live SQLite.
            if source.is_symlink() or source.resolve(strict=True) != source:
                raise SnapshotError('prepared SQLite layout source is redirected')
            reporter = getattr(args, 'publication_progress', None)
            from stockagent.data_sync.repack_generation_evidence import source_layout_confirmed
            objects = repack_source.manifest['archive']['objects']
            sparse_only = (any(packed.sparse_pack_reference(obj) for obj in objects)
                           and all(obj['kind']=='pack' for obj in objects)
                           and source_layout_confirmed(cold, row['dataset'], repack_source.manifest))
            from stockagent.data_sync import packed_sqlite_delta as delta
            from stockagent.data_sync.frozen_sqlite_workspace import materialized
            successor_meta={**metadata,'physical_repack_original_manifest_sha256':repack_source.manifest_sha256}
            with materialized(source, row.get('consistent_state')) as complete:
                try:
                    saved = delta.publish(cold,row['dataset'],complete,node_id=args.node_id,metadata=successor_meta,
                                          expected=repack_source.manifest_sha256,progress=getattr(args,'frame_progress',None),
                                          migration_restore_waiver=getattr(args,'migration_restore_waiver',None),
                                          consistent_state=(row.get('consistent_state') if getattr(args,'migration_restore_waiver',None)
                                                            else None),
                                          guard=getattr(args,'compaction_guard',lambda:None)) if sparse_only else None
                except (delta.FrameScratchFull,delta.FrameInstallDeferred):
                    # Remove the tiny member's oversized dependency now. Future
                    # observations still use the measured block writer.
                    if row['dataset']=='finmind-free-state-c368b1aca9d7':
                        raise
                    saved = None
                if saved is None:
                    saved = publish_packed_snapshot(cold, row['dataset'], complete,
                        node_id=args.node_id, pack_layout='source-dataset-v1', pack_target_bytes=0,
                        compression_level=1,
                        # A whole-file blob is still uncompressed. Keep the complete
                        # frozen observation in its streaming ZIP/ZIP64 pack instead.
                        loose_file_threshold_bytes=repack_source.manifest['source']['logical_bytes'] + 1,
                        large_file_layout='whole-file-v1', file_chunk_bytes=repack_source.manifest['archive'].get('file_chunk_bytes'),
                        batch_directory_fsync=True, publication_lock_nonblocking=True,
                        repack_exact_manifest_sha256=repack_source.manifest_sha256,
                        **({'repack_sparse_members_only': True} if sparse_only else {}),
                        metadata=successor_meta,
                        **({'progress': lambda event: reporter({**event, 'stage': 'upgrading_frozen_sqlite_state',
                            'sqlite_substage': event.get('stage'), 'sqlite_state_identity': row['dataset']})}
                           if reporter is not None else {}))
        # Fsync the binding before the parent can reference it. Existing old
        # manifests/payloads and every live/research pin remain untouched.
        with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock', shared=True):
            fixed = resolve_packed_snapshot_id(cold, row['dataset'], saved.manifest['snapshot_id'])
            if fixed.manifest_sha256 != saved.manifest_sha256:
                raise SnapshotError('prepared SQLite layout successor changed before binding')
            row.setdefault('physical_layout_upgrades', []).append({
                'old_snapshot_id': old.manifest['snapshot_id'], 'old_manifest_sha256': old.manifest_sha256,
                'snapshot_id': saved.manifest['snapshot_id'], 'manifest_sha256': saved.manifest_sha256,
                'original_consistent_state_unchanged': True, 'old_release_removed': False,
                'repacked_manifest_sha256': repack_source.manifest_sha256,
                'old_stored_bytes': old.manifest['archive']['stored_bytes'],
                'stored_bytes': saved.manifest['archive']['stored_bytes'],
                'old_object_count': old.manifest['archive']['object_count'],
                'object_count': saved.manifest['archive']['object_count'],
                'logical_bytes': saved.manifest['source']['logical_bytes'],
                'wall_seconds': time.monotonic() - state_wall,
                'cpu_seconds': time.process_time() - state_cpu,
                'observed_at_utc': _now()})
            row.update(snapshot_id=saved.manifest['snapshot_id'], manifest_sha256=saved.manifest_sha256)
            if bind_preparation:
                atomic_write_json(_preparation_path(args, entry['dataset']), prepared, durable=True)


def compact_frozen_head(cold, dataset, expected, *, operations, node_id, guard, admit, progress=None):
    """Publish from an already frozen SQLite source, leaving historical preparation records intact."""
    from stockagent.data_sync import packed_snapshots as packed
    from stockagent.data_sync.repack_generation_evidence import source_layout_confirmed

    current = resolve_latest_packed(cold, dataset, require_objects=False)
    upstream = current.manifest.get('metadata', {}).get('physical_repack_original_manifest_sha256')
    if current.manifest_sha256 != expected and upstream != expected:
        return None
    parent, separator, suffix = dataset.rpartition('-state-')
    if not separator or not re.fullmatch('[0-9a-f]{12}', suffix):
        return None
    packed.validate_slug(parent, 'dataset')
    if operations.is_symlink() or operations.resolve() != operations:
        raise SnapshotError('frozen source registry is redirected')
    # Only local control metadata is searched. No cold payload census or live database backup.
    for directory in sorted(operations.glob('*'), reverse=True):
        if not re.fullmatch(r'[0-9a-f]{16}-[0-9a-f]{32}', directory.name):
            continue
        path = directory/'preparations'/(parent+'.json')
        if not path.is_file():
            continue
        if path.resolve(strict=True) != path:
            raise SnapshotError('frozen SQLite preparation is redirected')
        def read_binding():
            preparation = json.loads(path.read_bytes())
            if preparation.get('contract') != CONTRACT or preparation.get('dataset') != parent:
                raise SnapshotError('frozen SQLite preparation owner differs')
            return next((item for item in preparation.get('sqlite_states', [])
                         if item.get('dataset') == dataset and item.get('manifest_sha256') == expected), None)
        if read_binding() is None:
            continue
        with _operation_owner(directory):
            row = read_binding()
            if row is None:
                continue
            plan_file = directory/'plan.json'
            if plan_file.resolve() != plan_file:
                raise SnapshotError('frozen SQLite operation plan is redirected')
            plan = json.loads(plan_file.read_bytes())
            fixed_plan = _identity({'catalog':plan['catalog'], 'policy':plan['policy']})
            if (plan.get('contract') != CONTRACT or plan.get('plan_sha256') != fixed_plan
                    or not directory.name.startswith(fixed_plan[:16]+'-')
                    or not any(entry.get('dataset') == parent and entry.get('publish') is False
                               for entry in plan['catalog'])):
                raise SnapshotError('frozen SQLite source is outside its private operation plan')
            source = Path(row['retained_snapshot_staging'])
            if (source.parent not in {directory/'sqlite-snapshots', _migration_scratch_root(directory, create=False)/'sqlite-snapshots'}
                    or not re.fullmatch(r'sqlite-[0-9a-f]{32}', source.name)
                    or source.resolve() != source):
                raise SnapshotError('frozen SQLite stage differs from the registered operation')
            if not source.is_dir() and current.manifest_sha256 == expected:
                continue
            fixed = resolve_packed_snapshot_id(cold, dataset, row['snapshot_id'], require_objects=False)
            if fixed.manifest_sha256 != expected:
                raise SnapshotError('frozen source manifest changed')
            objects = fixed.manifest['archive']['objects']
            sparse = [item for item in objects if packed.sparse_pack_reference(item)]
            if (not sparse or any(item['kind'] != 'pack' for item in objects)
                    or not source_layout_confirmed(cold, dataset, fixed.manifest)):
                return None
            # ZIP members, the new inventory and bounded manifest/control metadata.
            new_bytes = sum(item['logical_bytes'] for item in sparse)
            budget = new_bytes + 2*fixed.manifest['archive']['inventory']['bytes'] + 1024**2
            if current.manifest_sha256 == expected:
                admit(budget)
            else:
                guard()
            args = SimpleNamespace(migration_state=directory, node_id=node_id,frame_progress=progress,compaction_guard=guard,
                                   publication_progress=lambda _: guard())
            _upgrade_prepared_sqlite({'dataset':parent}, args, cold, {'sqlite_states':[row]},
                                    states=[row], bind_preparation=False)
            if row['manifest_sha256'] == expected:
                raise SnapshotError('streaming repack fixed head changed')
            return row['physical_layout_upgrades'][-1]
    return None


def upgrade_prepared_sqlite_archives(repo: Path, configuration: dict, *, apply=False) -> dict:
    """Finite layout maintenance under the original activity/operation owners.

    Uses only states registered in the current operation's original catalog
    and preparations. Never resets its cycle, resumes source backup, creates
    live SQLite observations, retires a release or starts another scheduler.
    """
    import stat
    from stockagent.data_sync.dataset_version_layout import version_policy
    from scripts.run_bounded_storage_maintenance import TradingPriorityGuard

    state = Path(configuration['state_root']).absolute()
    if type(apply) is not bool or state.is_symlink() or state.resolve(strict=True) != state:
        raise SnapshotError('SQLite layout control root or apply mode is invalid')
    root = state/'dataset-versions'
    parent = Path(configuration['cold_root']).absolute()
    _check_packed_read_authority(parent)
    descriptor = os.open(state/'activity-lease.lock', os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC)
    with os.fdopen(descriptor, 'r+b') as lease:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise SnapshotError('SQLite layout activity lease is not regular')
        fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
        with _operation_owner(root):
            current = json.loads((root/'current.json').read_bytes())
            operation = Path(current['operation_directory'])
            if (operation.parent != root/'operations' or not operation.is_dir()
                    or operation.resolve(strict=True) != operation):
                raise SnapshotError('SQLite layout operation is outside its original owner')
            with _operation_owner(operation):
                plan = json.loads((operation/'plan.json').read_bytes())
                if plan.get('contract') != CONTRACT or plan.get('plan_sha256') != current.get('plan_sha256'):
                    raise SnapshotError('SQLite layout operation plan changed')
                cold = private_history_root(parent, version_policy(repo))
                result = {'contract': 'stockagent.prepared_sqlite_layout_upgrade.v1',
                    'state': 'planned', 'observed_at_utc': _now(), 'apply': apply,
                    'operation_directory': str(operation), 'states': [],
                    'source_retirement': False, 'NAS_accepted': False,
                    'independent_D_readback': False, 'live_sqlite_backups': 0}
                progress_path = operation/'sqlite-layout-upgrade.json'
                guard = TradingPriorityGuard()
                last_progress = 0.0
                def progress(event):
                    nonlocal last_progress
                    guard.check()
                    if time.monotonic()-last_progress >= 5:
                        atomic_write_json(progress_path, {**result, 'state': 'working',
                            'progress': event, 'observed_at_utc': _now()})
                        last_progress = time.monotonic()
                args = SimpleNamespace(migration_state=operation, node_id=configuration.get('node_id'),
                                       publication_progress=progress)
                try:
                    progress_path = operation/'progress.json'
                    progress_state = json.loads(progress_path.read_bytes()) if progress_path.exists() else {}
                    for entry in plan['catalog']:
                        if entry.get('publish') is not False:
                            continue
                        args.source_control_root = _source_refresh_control_root(operation, entry['dataset'],
                            progress_state.get('datasets', {}).get(entry['dataset'], {}).get('freshness_refresh'))
                        path = _preparation_path(args, entry['dataset'])
                        if not path.is_file():
                            continue
                        if path.is_symlink():
                            raise SnapshotError('SQLite layout preparation is redirected')
                        prepared = json.loads(path.read_bytes())
                        if (prepared.get('contract') != CONTRACT or prepared.get('dataset') != entry['dataset']):
                            raise SnapshotError('SQLite layout preparation owner differs')
                        rows = prepared.get('sqlite_states', [])
                        if not rows:
                            continue
                        published = []
                        for row in rows:
                            has_id, has_sha = bool(row.get('snapshot_id')), bool(row.get('manifest_sha256'))
                            if has_id and has_sha:
                                published.append(row)
                            elif (has_id or has_sha or prepared.get('state') != 'preparing'
                                    or row.get('native_backup_state') not in {'pending','snapshot_ready'}):
                                raise SnapshotError('invalid partial SQLite publication binding')
                            else:
                                result['states'].append({'parent_dataset':entry['dataset'], 'dataset':row['dataset'],
                                    'state':'waiting_original_snapshot', 'layout_confirmed':False, 'upgraded':False,
                                    'old_release_removed':False})
                        before = {row['dataset']: row['manifest_sha256'] for row in published}
                        if apply and published:
                            guard.check()
                            _reconcile_prepared_sqlite(entry, args, cold, prepared, states=published)
                            _upgrade_prepared_sqlite(entry, args, cold, prepared, states=published)
                        for row in published:
                            confirmed = None
                            if apply:
                                selected = resolve_packed_snapshot_id(cold, row['dataset'], row['snapshot_id'])
                                if selected.manifest_sha256 != row['manifest_sha256']:
                                    raise SnapshotError('SQLite layout final binding changed')
                                confirmed = _sqlite_archive_layout_confirmed(cold, row['dataset'], selected.manifest)
                            result['states'].append({'parent_dataset': entry['dataset'], 'dataset': row['dataset'],
                                'old_manifest_sha256': before[row['dataset']], 'manifest_sha256': row['manifest_sha256'],
                                'source_stage_present': Path(row['retained_snapshot_staging']).is_dir(),
                                'layout_confirmed': confirmed,
                                'upgraded': before[row['dataset']] != row['manifest_sha256'],
                                **({'logical_bytes': selected.manifest['source']['logical_bytes'],
                                    'stored_bytes': selected.manifest['archive']['stored_bytes'],
                                    'object_count': selected.manifest['archive']['object_count']} if apply else {}),
                                'old_release_removed': False})
                    result.update(state=('nothing_registered' if not result['states'] else
                                         'completed' if all(row['layout_confirmed'] for row in result['states'])
                                         else 'completed_with_deferred') if apply else 'planned',
                                  observed_at_utc=_now())
                    if apply:
                        atomic_write_json(progress_path, result, durable=True)
                except BaseException as error:
                    if apply:
                        atomic_write_json(progress_path, {**result, 'state': 'failed',
                            'error_type': type(error).__name__, 'observed_at_utc': _now()}, durable=True)
                    raise
                return result


def _migration_scratch_root(directory: Path, *, create: bool) -> Path:
    """Use E for new production preparations; keep journals and old paths fixed.

    Non-production operations remain isolated at their supplied test root.
    Once E is enrolled, a missing or changed mount is an error, not a C
    fallback. The fixed operation name prevents one journal from owning
    another operation's scratch.
    """
    directory = directory.absolute()
    if directory.parent != MIGRATION_OPERATIONS:
        return directory
    if (not re.fullmatch(r'[0-9a-f]{16}-[0-9a-f]{32}', directory.name)
            or directory.is_symlink() or directory.resolve() != directory):
        raise SnapshotError('migration scratch operation identity changed')
    from stockagent.data_sync.workspace_volume import ENROLLMENT, admit, path as workspace_path
    if not (ENROLLMENT.exists() or ENROLLMENT.is_symlink()):
        return directory
    if create:
        admit(0)
    root = workspace_path('migration', create=create) / 'dataset-versions' / directory.name
    if root.resolve() != root:
        raise SnapshotError('migration scratch workspace is redirected')
    if create:
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
    return root


def _published_sqlite_member(dataset, row):
    """An individual database can finish before its parent's other databases."""
    relative = row.get('source_relative')
    proof = row.get('consistent_state') or {}
    return (isinstance(relative, str) and bool(relative) and not Path(relative).is_absolute()
            and '..' not in Path(relative).parts and row.get('native_backup_state') == 'snapshot_ready'
            and row.get('dataset') == dataset + '-state-' + hashlib.sha256(relative.encode()).hexdigest()[:12]
            and proof.get('contract') == 'sqlite_backup_api_consistent_state_v1'
            and proof.get('source_relative') == relative and proof.get('destination_connections_closed') is True
            and proof.get('raw_main_wal_shm_byte_copy') is False
            and bool(re.fullmatch('[a-f0-9]{64}', str(proof.get('snapshot_sha256'))))
            and type(proof.get('snapshot_bytes')) is int and proof['snapshot_bytes'] > 0
            and bool(row.get('snapshot_id')) and bool(re.fullmatch('[a-f0-9]{64}', str(row.get('manifest_sha256')))))


def _retire_sqlite_member_under_pressure(entry, args, cold, row):
    """Free the previous database before the next capture needs the same workspace."""
    from stockagent.data_sync import frozen_sqlite_workspace as frozen
    from stockagent.data_sync.packed_archive_headroom import workspace_request
    from stockagent.data_sync.packed_object_placement import load_policy

    waiver = getattr(args, 'migration_restore_waiver', None)
    if not waiver or cold != frozen.D_HISTORY or not _published_sqlite_member(entry['dataset'], row):
        return
    stage = Path(row['retained_snapshot_staging'])
    if (args.migration_state.parent != MIGRATION_OPERATIONS
            or stage.parent != _migration_scratch_root(args.migration_state, create=False) / 'sqlite-snapshots'
            or not (stage / frozen.DATABASE).is_file()):
        return
    placement = load_policy()
    request = workspace_request(placement) if placement else None
    if (not request or not stage.is_relative_to(Path(placement['workspace_root']))
            or shutil.disk_usage(stage).free >= request['available_bytes']):
        return
    fixed = resolve_packed_snapshot_id(cold, row['dataset'], row['snapshot_id'])
    if fixed.manifest_sha256 != row['manifest_sha256']:
        raise SnapshotError('published native database changed before workspace release')
    if _sqlite_archive_layout_confirmed(cold, row['dataset'], fixed.manifest):
        try:
            frozen.retire_loose_cold_copy(stage, row, apply=True, restore_waiver=waiver)
        except (BlockingIOError, PackedPublicationBusy):
            # A live reader or publication keeps its copy. The pressure owner
            # can finish the same retirement later under this operation lease.
            pass


def retire_historical_frozen_preparation(*, apply, progress=None, continue_closed_controls=False,
                                         finish_closed_controls=False, active_owner_wait_seconds=0) -> dict:
    """Retire one closed preparation after binding its exact bytes on D."""
    from stockagent.data_sync import frozen_sqlite_workspace as frozen, workspace_volume
    from stockagent.data_sync.packed_archive_headroom import workspace_request
    from stockagent.data_sync.packed_object_placement import load_policy, regular_document
    from stockagent.data_sync.local_migration_window import restore_waiver

    configuration = workspace_volume.configuration()
    if Path(configuration['cold_root']) / PRIVATE_RELATIVE != frozen.D_HISTORY:
        raise SnapshotError('original D archive is unavailable')
    workspace = Path(workspace_volume.check(c=configuration)['mount_point'])
    placement = load_policy()
    request = workspace_request(placement) if placement and Path(placement['workspace_root']) == workspace else None
    target = request['available_bytes'] if request else configuration['minimum_free_bytes']
    if request and workspace == Path('/srv/stockagent-workspace'):
        target = workspace_volume.catalog_reclaim_target(target)
    available = shutil.disk_usage(workspace).free
    from stockagent.data_sync.closed_control_retirement import WAVE_BYTES, pending_waves
    pending_controls = pending_waves(MIGRATION_OPERATIONS)
    waiver = restore_waiver()
    retire_surplus = finish_closed_controls and bool(waiver)
    if available >= target and not pending_controls and not retire_surplus:
        return {'state':'headroom_met', 'available_bytes':available, 'target_bytes':target}
    current = MIGRATION_OPERATIONS.parent/'current.json'
    current_binding = regular_document(current)
    active = Path(current_binding['operation_directory'])
    active_plan = current_binding['plan_sha256']
    private_preparation_names = {'finmind-free', 'local-openbb', 'finlab-research'}
    if active.parent != MIGRATION_OPERATIONS or active.resolve(strict=True) != active:
        raise SnapshotError('current migration operation is outside its original owner')

    def preparation_document(path):
        # FinMind stores its frozen-control index beside these few SQLite
        # bindings. Use the existing FinMind control-receipt bound here too.
        maximum = 256*1024**2 if path.name == 'finmind-free.json' else 16*1024**2
        return regular_document(path, limit=maximum)

    def current_datasets():
        current_progress = regular_document(active/'progress.json', limit=16*1024**2)
        if current_progress.get('contract') != CONTRACT or current_progress.get('plan_sha256') != active_plan:
            raise SnapshotError('active SQLite preparation has a different catalog binding')
        return current_progress['datasets']

    def active_preparations(datasets, rows=None):
        rows = current_datasets() if rows is None else rows
        for dataset in datasets:
            refresh = rows.get(dataset, {}).get('freshness_refresh')
            if refresh:
                yield _source_refresh_control_root(active, dataset, refresh)/'preparations'/(dataset+'.json')

    rows = {}
    try:
        rows = current_datasets()
        # Any enrolled private refresh may pause after a SQLite side release
        # committed. Its verified redundant stage can fund the next source.
        private_preparation_names.update(name for name, row in rows.items()
            if re.fullmatch(r'[a-z0-9][a-z0-9-]{0,127}', name) and row.get('domain') == 'host_private'
            and row.get('state') in {'processing', 'preparing_local_sqlite', 'preparing_local_controls',
                                     'pending', 'waiting_retry'})
        active_refresh_paths = set(active_preparations(private_preparation_names, rows))
    except (FileNotFoundError, ValueError, SnapshotError):
        active_refresh_paths = set()
    def closed_wave():
        from stockagent.data_sync.closed_control_retirement import retire_wave
        from stockagent.data_sync.cold_primary import _check_d_primary_mount

        def guard_closed_controls():
            workspace_volume.check(c=configuration)
            _check_d_primary_mount(Path(configuration['cold_root']))
            live = regular_document(current)
            if (live.get('operation_directory'), live.get('plan_sha256')) != (str(active), active_plan):
                raise _MigrationOwnerBusy('active catalog changed during closed control retirement')

        if waiver and 'finlab-research' in rows:
            guard_closed_controls()
            # A verified drain already owns a bounded wave. Near the target other E writers can
            # consume a small shortfall before its lock and process checks have finished.
            need = max(WAVE_BYTES, target-available) if retire_surplus else target-available
            return retire_wave(active, workspace, frozen.D_HISTORY, rows['finlab-research'], waiver, apply=apply,
                               need=need, guard=guard_closed_controls, progress=progress)
        return None

    if pending_controls or continue_closed_controls or available>=target:
        closed = closed_wave()
        if closed is not None:
            return closed
        if pending_controls:
            return {'state':'deferred', 'deferred_error_counts':{'closed_predecessor_unavailable':1},
                    'available_bytes':available,'target_bytes':target}
        if available>=target:
            return {'state':'headroom_met','available_bytes':available,'target_bytes':target}
    candidates = []
    for root in (workspace / frozen.REGISTRY).iterdir():
        operation = MIGRATION_OPERATIONS / root.name
        preparations = operation/'preparations'
        if not preparations.is_dir() or preparations.resolve() != preparations:
            continue
        if operation == active:
            controls = sorted(active_refresh_paths | {preparations/(name+'.json') for name in private_preparation_names})
        else:
            if not any((stage/frozen.DATABASE).is_file() for stage in (root/'sqlite-snapshots').glob('sqlite-*')):
                continue
            controls = sorted(preparations.glob('*.json'))
            # A closed daily refresh has its own preparation under the
            # predecessor identity. Scanning the base alone loses that source.
            for path in sorted((operation/'freshness-history').glob('*/*/preparations/*.json')):
                scope = path.parent.parent
                if (path.stem == scope.parent.name and re.fullmatch('[a-f0-9]{64}',scope.name)
                        and path.resolve()==path):
                    controls.append(path)
        for control in controls:
            try:
                value = preparation_document(control)
            except (OSError, ValueError, SnapshotError):
                continue
            for row in value.get('sqlite_states', []):
                if (operation == active and value.get('state') != 'prepared' and not (
                        value.get('state') == 'preparing' and (control in active_refresh_paths
                            or waiver and _published_sqlite_member(control.stem, row)))):
                    continue
                stage = Path(row['retained_snapshot_staging'])
                unpublished = (operation != active and waiver and 'snapshot_id' not in row and 'manifest_sha256' not in row)
                if (row.get('native_backup_state') != 'snapshot_ready' or not (row.get('snapshot_id') or unpublished)
                        or stage.parent != root/'sqlite-snapshots' or stage.resolve() != stage):
                    continue
                try:
                    info = (stage/frozen.DATABASE).lstat()
                except FileNotFoundError:
                    continue
                if info.st_nlink == 1 and stat.S_ISREG(info.st_mode):
                    recover = False
                    if not unpublished:
                        original = frozen.D_HISTORY/'manifests'/row['dataset']/(row['snapshot_id']+'.json')
                        recover = bool(waiver and operation != active and not os.path.lexists(original))
                    candidates.append((bool(unpublished or recover), info.st_blocks, control, operation, stage,
                                       row, bool(unpublished)))
    deferred = 0
    reasons = {}
    ranked = sorted(candidates, key=lambda item: (item[0], -item[1], item[4]))
    turns = [(candidate, 0) for candidate in ranked]
    waiter = None
    wait_hint = None
    for candidate, wait in turns:
        recover, blocks, control, operation, stage, row, unpublished = candidate
        try:
            if wait and progress:
                progress({**wait_hint, 'stage':'waiting_catalog_retirement_turn', 'wait_seconds':wait,
                          'target_bytes':target, 'available_bytes':available})
            with _preparation_retirement_owner(operation, control, active, active_plan, wait) as cut:
                live = regular_document(current)
                if (live.get('operation_directory'), live.get('plan_sha256')) != (str(active), active_plan):
                    continue
                plan = regular_document(operation/'plan.json', limit=16*1024**2)
                plan_sha = _identity({'catalog':plan['catalog'], 'policy':plan['policy']})
                prepared = preparation_document(control)
                if (plan.get('contract') != CONTRACT or plan.get('plan_sha256') != plan_sha
                        or not operation.name.startswith(plan_sha[:16]+'-')
                        or prepared.get('contract') != CONTRACT or prepared.get('dataset') != control.stem
                        or not any(item['dataset'] == control.stem and not item['publish'] for item in plan['catalog'])
                        or row not in prepared['sqlite_states']):
                    raise SnapshotError('frozen SQLite preparation no longer matches its private operation')
                if operation != active and control.parent != operation/'preparations':
                    scope = control.parent.parent
                    prior = regular_document(scope.with_suffix('.json'),limit=4*1024**2)
                    if (scope.parent != operation/'freshness-history'/control.stem or
                            _identity(prior)!=scope.name or prior.get('contract')!='stockagent.whole_root_refresh_previous.v1'
                            or prior.get('dataset')!=control.stem or (prior.get('previous') or {}).get('domain')!='host_private'):
                        raise SnapshotError('historical refresh preparation identity changed')
                if unpublished:
                    relative = row.get('source_relative')
                    if (not isinstance(relative,str) or not relative or Path(relative).is_absolute()
                            or '..' in Path(relative).parts or (control.stem+'-state-'+hashlib.sha256(relative.encode()).hexdigest()[:12])!=row.get('dataset')
                            or prepared.get('state') not in ('preparing','prepared')):
                        raise SnapshotError('unpublished SQLite preparation belongs to a different source')
                if operation == active:
                    # Once a side release's final layout is durable, the
                    # original retry can use its fixed D binding. The active
                    # operation lock excludes a simultaneous capture or pack.
                    if plan_sha != active_plan:
                        continue
                    if control.parent == active/'preparations':
                        if prepared.get('state') != 'prepared' and not (
                                waiver and prepared.get('state') == 'preparing' and _published_sqlite_member(control.stem, row)):
                            continue
                    elif (prepared.get('state') not in ('preparing', 'prepared')
                            or control not in active_preparations((control.stem,))):
                        continue
                    fixed = resolve_packed_snapshot_id(frozen.D_HISTORY, row['dataset'], row['snapshot_id'])
                    if (fixed.manifest_sha256 != row.get('manifest_sha256')
                            or not _sqlite_archive_layout_confirmed(frozen.D_HISTORY, row['dataset'], fixed.manifest)):
                        continue
                return frozen.retire_loose_cold_copy(stage, row, apply=apply, progress=progress,
                                                     restore_waiver=waiver,
                                                     **({'commit_turn':cut} if cut is not None else {}),
                                                     **({'preserve_unpublished':True} if unpublished else
                                                        {'recover_missing':True} if recover else {}))
        except (OSError, ValueError, SnapshotError) as error:
            # A busy or unresolved generation must not delay an independent,
            # already recoverable E copy. Each skipped original remains intact.
            if (apply and active_owner_wait_seconds > 0 and isinstance(error, _MigrationOwnerBusy)
                    and operation == active and waiter is None and available < target):
                # Let every independent candidate run first. A nonblocking
                # timer can miss the gap between two multi-hour sources forever.
                waiter = candidate
                wait_hint = {'dataset':control.stem, 'operation':operation.name, 'plan_sha256':active_plan,
                             'allocated_bytes':blocks * 512, 'snapshot_id':row.get('snapshot_id'),
                             'manifest_sha256':row.get('manifest_sha256')}
                turns.append((candidate, active_owner_wait_seconds))
            if wait:
                continue  # This candidate was already counted on its first pass.
            deferred += 1
            reason = PackedPublicationBusy.__name__ if isinstance(error, PackedPublicationBusy) else type(error).__name__
            reasons[reason] = reasons.get(reason, 0) + 1
    if waiver:
        # The private side release may already be committed in a more compact
        # encoding even when this old, different physical ZIP never reached D.
        plan = regular_document(active/'plan.json', limit=16*1024**2)
        if (plan.get('contract') != CONTRACT or plan.get('plan_sha256') != active_plan
                or _identity({'catalog':plan['catalog'], 'policy':plan['policy']}) != active_plan
                or not active.name.startswith(active_plan[:16]+'-')):
            raise SnapshotError('fixed SQLite seal does not belong to the active catalog plan')
        parents = {row['dataset'] for row in plan['catalog'] if row['publish'] is False}
        landings = workspace/'build/private-packed'
        if landings.is_dir() and landings.resolve(strict=True) == landings:
            prepared_states = {}
            for seal in sorted(landings.glob('*-state-*.sealed-pack')):
                match = re.fullmatch(r'(.+)-state-([a-f0-9]{12})-([a-f0-9]{64})\.sealed-pack',seal.name)
                if not match or match[1] not in parents:
                    continue
                parent, digest = match[1], match[3]
                dataset = f'{parent}-state-{match[2]}'
                try:
                    if parent not in prepared_states:
                        document = preparation_document(active/'preparations'/(parent+'.json'))
                        if (document.get('state') != 'prepared' or document.get('dataset') != parent
                                or document.get('contract') != CONTRACT):
                            continue
                        prepared_states[parent] = {row['dataset']:row for row in document['sqlite_states']}
                    binding = prepared_states[parent].get(dataset)
                    if binding is None:
                        continue
                    journal = active/'sqlite-seal-retirement'/(digest+'.json')
                    if journal.parent.resolve() != journal.parent:
                        raise SnapshotError('SQLite seal retirement state is redirected')
                    return frozen.retire_equivalent_seal(seal,binding,journal,apply=apply,restore_waiver=waiver,
                        guard=lambda:workspace_volume.check(c=configuration),progress=progress)
                except (OSError, ValueError, SnapshotError, zipfile.BadZipFile) as error:
                    deferred += 1
                    reason = PackedPublicationBusy.__name__ if isinstance(error, PackedPublicationBusy) else type(error).__name__
                    reasons[reason] = reasons.get(reason, 0) + 1
    if not continue_closed_controls:
        closed = closed_wave()
        if closed is not None:
            return closed
    return {'state':'deferred' if deferred else 'no_recoverable_duplicate', 'deferred_candidates':deferred,
            'deferred_error_counts': reasons,
            **({'waiting_catalog_retirement':wait_hint} if wait_hint else {}),
            'available_bytes':available, 'target_bytes':target}


def _validate_prepared_controls(path, prepared, *, reuse_generations, progress=None, volatile_proofs=None):
    controls = prepared['controls']
    total_bytes = sum(row['bytes'] for row in controls.values()) if progress is not None else 0
    done_bytes = reused_bytes = reused_files = 0
    last = 0.

    def report(completed):
        nonlocal last
        if progress is not None and (completed == len(controls) or time.monotonic() - last >= 5):
            last = time.monotonic()
            progress({'stage': 'validating_frozen_controls', 'acceptance': False,
                      'phase_completed_items': completed, 'phase_total_items': len(controls),
                      'completed_bytes': done_bytes, 'total_bytes': total_bytes,
                      'prepared_control_reused_files': reused_files, 'prepared_control_reused_bytes': reused_bytes})

    if not controls:
        report(0)
        return
    if not reuse_generations and volatile_proofs is None:
        for completed, row in enumerate(controls.values(), 1):
            original = Path(row['path'])
            if original.is_symlink() or original.stat().st_size != row['bytes'] or sha256_file(original) != row['sha256']:
                raise SnapshotError('prepared private control bytes changed')
            done_bytes += row['bytes']
            report(completed)
        return

    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    staging = Path(prepared['controls_staging'])
    old = (volatile_proofs.frozen_control_proofs(str(staging)) if volatile_proofs is not None
           else prepared.get('validated_control_generations', {}))
    known = old.get('files', {}) if boot and old.get('boot_id') == boot else {}
    checked = {}
    for name, row in controls.items():
        original = staging / _safe_relative_path(name, 'prepared control')
        info = original.lstat()
        generation = _source_stat(info)
        if (str(original) != row['path'] or original.resolve() != original
                or not stat.S_ISREG(info.st_mode) or info.st_size != row['bytes']):
            raise SnapshotError('prepared private control generation changed')
        proof = {'sha256': row['sha256'], 'generation': list(generation)}
        if known.get(name) == proof:
            reused_files += 1
            reused_bytes += info.st_size
        else:
            fd = os.open(original, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
            with os.fdopen(fd, 'rb') as stream:
                if _source_stat(os.fstat(stream.fileno())) != generation:
                    raise SnapshotError('prepared private control changed before hashing')
                digest = hashlib.file_digest(stream, 'sha256').hexdigest()
                if (digest != row['sha256'] or _source_stat(os.fstat(stream.fileno())) != generation
                        or _source_stat(original.lstat()) != generation):
                    raise SnapshotError('prepared private control bytes changed')
        checked[name] = proof
        done_bytes += info.st_size
        report(len(checked))
    receipt = {'boot_id': boot, 'files': checked}
    if receipt != old:
        if volatile_proofs is not None:
            # FinMind delta/reader bindings include the preparation file SHA.
            # Its accelerator lives with the bounded, disposable RAM census.
            volatile_proofs.save_frozen_control_proofs(str(staging), receipt)
        else:
            prepared['validated_control_generations'] = receipt
            atomic_write_json(path, prepared)


@contextmanager
def _news_sqlite_turn(args, source, preparation, source_owner, report):
    """Lend the catalog only while copying the private SQLite stage under .build.lock."""
    prepare = getattr(args, 'journal_preparation', None)
    if source_owner is None or prepare is None:
        yield
        return
    from stockagent.data_sync.kernel_locks import exclusive_flock_owner
    from stockagent.data_sync.packed_object_placement import signature

    def binding():
        info = os.fstat(source_owner)
        rows = Path('/proc/self/fdinfo', str(source_owner)).read_text(encoding='ascii').splitlines()
        locks = '\n'.join(line[5:].strip() for line in rows if line.startswith('lock:'))
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or not os.path.samestat(info, (source/'.build.lock').lstat())
                or exclusive_flock_owner(locks, (os.major(info.st_dev), os.minor(info.st_dev)), info.st_ino)
                != os.getpid()):
            raise SnapshotError('news build owner changed during SQLite capture')
        return _progress_generation(args.migration_state), signature(preparation)

    before = binding()
    with prepare(lambda: report({'stage': 'waiting_D_publication_turn', 'acceptance': False})) as rejoin:
        if not callable(rejoin):
            raise SnapshotError('news SQLite capture lacks a catalog owner')
        yield
        rejoin()
    # The version EX is restored on context exit. Never accept a stale intent
    # or mutate the preparation while an unrelated short turn is still open.
    if binding() != before or getattr(args, 'stop_requested', lambda: False)():
        raise PackedPublicationBusy('news SQLite capture lost its original preparation')


def _private_preparation(entry: dict, args, source: Path, cold: Path, policy: dict, *, news_owner=None) -> dict:
    """Persist SQLite bindings/control copies before attempting the main head.

    A busy cold writer or process restart must not copy a 10 GB database again.
    Retain the original prepared evidence until its exact recovery has passed.
    """
    path = _preparation_path(args, entry["dataset"])
    finmind = entry['dataset'] == 'finmind-free' and source.name == 'data_finmind'
    base, previous_states, previous_controls = _finmind_preparation_base(args, source) if finmind else (None, {}, {})
    if path.exists():
        prepared = json.loads(path.read_text())
        if (prepared.get("contract") != CONTRACT or prepared.get("source") != str(source)
                or prepared.get("dataset") != entry["dataset"]):
            raise SnapshotError("private cohort preparation identity changed")
    else:
        prepared = {"contract": CONTRACT, "source": str(source), "dataset": entry["dataset"],
                    "created_at_utc": _now(), "sqlite_states": [], "state": "preparing"}
        atomic_write_json(path, prepared)
    excluded = list(entry.get("excluded_subtrees", []))
    if entry['dataset'] == 'local-openbb' and source.name == 'data_openBB':
        excluded.extend(_openbb_audit_scratch_paths(source))
        abandoned = [row for row in prepared['sqlite_states']
                     if row.get('native_backup_state') == 'pending'
                     and 'consistent_state' not in row and 'snapshot_id' not in row
                     and re.fullmatch(r'_state/file-audit-[a-z0-9_]{8}/owners\.sqlite3', row['source_relative'])]
        if abandoned:
            # Older attempts could journal a monitor's temporary index just
            # before the monitor removed it. Preserve the intent privately
            # and keep all fixed SQLite versions in their existing bindings.
            prepared['sqlite_states'] = [row for row in prepared['sqlite_states'] if row not in abandoned]
            prepared.setdefault('excluded_disposable_audit_intents', []).extend(abandoned)
            atomic_write_json(path, prepared)
    if prepared['state'] == 'prepared':
        # Space may have been plentiful when the native backups were first
        # published. A resumed source already owns the exact operation lock.
        for row in prepared['sqlite_states']:
            _retire_sqlite_member_under_pressure(entry, args, cold, row)
    known = {row["source_relative"] for row in prepared["sqlite_states"]}
    schedule = getattr(args, "schedule_local_snapshot", None)
    joint = False
    if (finmind and schedule is not None and prepared['state'] == 'preparing'
            and not entry.get('retained_source_contract') and 'control_scope' not in prepared
            and 'controls' not in prepared):
        staging = (Path(prepared["controls_staging"]) if "controls_staging" in prepared else
                   _migration_scratch_root(args.migration_state, create=True) / "controls"
                   / ("controls-" + uuid.uuid4().hex))
        joint = _local_control_path(args.migration_state, source, staging)
        if joint and "controls_staging" not in prepared:
            prepared["controls_staging"] = str(staging)
            atomic_write_json(path, prepared)

    def enroll(databases):
        for database in databases:
            relative = database.relative_to(source).as_posix()
            if relative in known:
                continue
            name = str(entry["dataset"]) + "-state-" + hashlib.sha256(relative.encode()).hexdigest()[:12]
            stage = _migration_scratch_root(args.migration_state, create=True) / "sqlite-snapshots" / ("sqlite-" + uuid.uuid4().hex)
            prepared["sqlite_states"].append({"source_relative": relative, "dataset": name,
                "retained_snapshot_staging": str(stage), "native_backup_state": "pending"})
            known.add(relative)

    def pending_and_discovered():
        # Complete the exact, already-journaled SQLite work first. A busy D
        # writer used to make every retry rewalk millions of unrelated files.
        # A complete discovery pass still precedes "prepared" and enrolls any
        # databases that appeared while earlier immutable bindings were busy.
        registered = prepared["sqlite_states"]
        existing = len(registered)
        resume = any("snapshot_id" not in row for row in registered)
        if resume:
            yield from tuple(registered)
        if joint:
            if not registered:
                enroll(_finmind_sqlite_hints(source, excluded, previous_states))
        else:
            enroll(_sqlite_databases(source, excluded,
                                     progress=getattr(args, "publication_progress", None)))
        # Pin the native targets before copying any bytes, including on resume.
        if len(registered) != existing:
            atomic_write_json(path, prepared)
        yield from registered[existing if resume else 0:]

    if prepared["state"] == "preparing":
        for index, row in enumerate(pending_and_discovered(), 1):
            reporter = getattr(args, 'publication_progress', None)
            sqlite_scope = hashlib.sha256(row['source_relative'].encode()).hexdigest()
            def report_sqlite(event):
                if reporter is not None:
                    reporter({**event, 'sqlite_state_identity': sqlite_scope,
                              'sqlite_state_index': index, 'sqlite_states_total': len(prepared['sqlite_states'])})
            if "consistent_state" not in row:
                database = source / row["source_relative"]
                staging = Path(row["retained_snapshot_staging"])
                def capture():
                    with _news_sqlite_turn(args, source, path, news_owner, report_sqlite):
                        proof = _snapshot_sqlite(database, staging, row["source_relative"],
                            progress=report_sqlite if reporter is not None else None)
                    row["consistent_state"] = proof
                    row["native_backup_state"] = "snapshot_ready"
                    atomic_write_json(path, prepared)

                schedule = getattr(args, "schedule_local_snapshot", None)
                if (schedule is not None and entry['dataset'] != 'news-training-local'
                        and not entry.get('retained_source_contract')
                        and _local_snapshot_path(args.migration_state, database, staging)):
                    def capture_checked():
                        if not _local_snapshot_path(args.migration_state, database, staging):
                            raise SnapshotError("local SQLite capture volume changed")
                        capture()
                    schedule(lambda: _run_local_snapshot(args.migration_state, path, prepared,
                        args.snapshot_attempt_id, entry["dataset"], capture_checked, args.retry_seconds))
                    raise _LocalSnapshotScheduled()
                capture()
            if "snapshot_id" in row:
                _retire_sqlite_member_under_pressure(entry, args, cold, row)
                continue
            from stockagent.data_sync import packed_sqlite_delta as delta
            meta={"role":"private_consistent_sqlite_state","source_relative":row["source_relative"],
                  "shared_export":"false","nas_export":"false"}
            from stockagent.data_sync.frozen_sqlite_workspace import materialized
            with materialized(Path(row["retained_snapshot_staging"]), row["consistent_state"]) as frozen:
                saved = _reuse_finmind_sqlite(cold, frozen, row, previous_states.get(row['source_relative']))
                if saved is None:
                    saved = delta.publish(cold,row["dataset"],frozen,node_id=args.node_id,metadata=meta,
                        consistent_state=row['consistent_state'],
                        **({'journal_preparation': args.journal_preparation}
                           if getattr(args, 'journal_preparation', None) is not None else {}),
                        migration_restore_waiver=getattr(args,'migration_restore_waiver',None),
                        progress=(lambda phase,done,total:report_sqlite({'stage':'publishing_sqlite_state','sqlite_substage':phase,
                            'completed_bytes':done,'total_bytes':total})) if reporter is not None else None)
                if saved is None:
                    saved = publish_packed_snapshot(cold, row["dataset"], frozen,
                    node_id=args.node_id, pack_buckets=1, file_chunk_bytes=policy["file_chunk_bytes"],
                    # These are already-consistent private SQLite observations.
                    # Produce the current physical layout at their original owner;
                    # never make another live backup merely to change encoding.
                    pack_layout='source-dataset-v1', pack_target_bytes=0,
                    compression_level=1,
                    loose_file_threshold_bytes=max(8 * 1024**2, row['consistent_state']['snapshot_bytes']) + 1,
                    large_file_layout='whole-file-v1',
                    batch_directory_fsync=True, publication_lock_nonblocking=True,
                    **({'journal_preparation': args.journal_preparation}
                       if getattr(args, 'journal_preparation', None) is not None else {}),
                    **({'progress': lambda event: report_sqlite({**event, 'sqlite_substage': event.get('stage'),
                                                                 'stage': 'publishing_sqlite_state'})}
                       if reporter is not None else {}),
                    metadata=meta)
            row.update(snapshot_id=saved.manifest["snapshot_id"], manifest_sha256=saved.manifest_sha256)
            atomic_write_json(path, prepared)
            _retire_sqlite_member_under_pressure(entry, args, cold, row)
        if not joint:
            prepared.update(state="prepared", prepared_at_utc=_now())
            atomic_write_json(path, prepared)
    # Repeat bounded named control probes, not the initial raw/database census.
    # Keep old captures; only controls first appearing since preparation append.
    if prepared.get("state") == "prepared" or joint:
        # The first full freeze can discover more SQLite databases. Preserve
        # its exact staging intent on later named probes, while applying *all*
        # known database and sidecar exclusions to every live read.
        intent_excluded = None
        prefix = prepared.get('control_sqlite_prefix')
        if prefix is not None and (not finmind or type(prefix) is not int
                or not 0 <= prefix < len(prepared['sqlite_states'])
                or prepared.get('control_scope') != CONTROL_SCOPE):
            raise SnapshotError("invalid FinMind control discovery prefix")
        for i, row in enumerate(prepared["sqlite_states"]):
            if i == prefix:
                intent_excluded = list(excluded)
            relative = row["source_relative"]
            if joint:
                excluded.extend(_finmind_sqlite_exclusions(source, relative))
            else:
                excluded.extend((relative, relative + "-wal", relative + "-shm", relative + "-journal"))
        if "controls_staging" not in prepared:
            prepared["controls_staging"] = str(_migration_scratch_root(args.migration_state, create=True) / "controls"
                                               / ("controls-" + uuid.uuid4().hex))
            atomic_write_json(path, prepared)
        staging = Path(prepared["controls_staging"])
        reporter = getattr(args, "publication_progress", None)
        def capture_controls(*, local_mounts=(), progress=reporter):
            journal_objects = (entry['dataset'] == 'tw-paper-journal-objects'
                               and entry.get('role') == 'private-daily-service-increment'
                               and source.name == 'journal_objects')
            discovered = [] if joint else None
            controls = _freeze_controls(source, staging, excluded,
                existing=prepared.get("controls", {}), progress=progress,
                upgrade_from=prepared.get("control_scope"), local_mounts=local_mounts,
                **({'discover_sqlite': discovered} if joint else {}),
                **({'intent_excluded': intent_excluded} if intent_excluded is not None else {}),
                **({'immutable_paper_journal': True} if journal_objects else {}))
            if local_mounts and _local_control_mounts(source) != local_mounts:
                raise SnapshotError('local control capture mounts changed before commit')
            scope = TW_PUBLIC_CONTROL_SCOPE if source.name == 'data_tw_public' else CONTROL_SCOPE
            if joint:
                # Do not close the preparation before the entire authorized
                # namespace has been seen. Publish newly discovered databases
                # through the normal native intents, then rediscover for late
                # arrivals without repeating the expensive control capture.
                for relative in known:
                    _finmind_sqlite_exclusions(source, relative)
                if discovered:
                    for database in discovered:
                        _finmind_sqlite_exclusions(source, database.relative_to(source).as_posix())
                    prepared['control_sqlite_prefix'] = len(prepared['sqlite_states'])
                    enroll(sorted(discovered, key=lambda p: (p.relative_to(source).parts[:-1], p.name)))
                else:
                    prepared.update(state="prepared", prepared_at_utc=_now())
            if joint or controls != prepared.get('controls') or prepared.get('control_scope') != scope:
                prepared.update(controls=controls, control_scope=scope)
                atomic_write_json(path, prepared)

        schedule = getattr(args, "schedule_local_snapshot", None)
        if (prepared.get("control_scope") in (None, "recursive_mutable_controls_v2")
                and schedule is not None and entry['dataset'] != 'news-training-local'
                and not entry.get('retained_source_contract')
                and _local_control_path(args.migration_state, source, staging)):
            state = "preparing_local_controls"
            stop_requested = getattr(args, "stop_requested", lambda: False)
            mounts = _local_control_mounts(source)

            def local_progress(event):
                if stop_requested():
                    raise InterruptedError("local control capture yielded to the original worker shutdown")
                if reporter is not None:
                    reporter(event)

            def capture_checked():
                if (not _local_control_path(args.migration_state, source, staging)
                        or _local_control_mounts(source) != mounts):
                    raise SnapshotError("local control capture volume changed")
                capture_controls(local_mounts=mounts, progress=local_progress)

            schedule(lambda: _run_local_snapshot(args.migration_state, path, prepared,
                args.snapshot_attempt_id, entry["dataset"], capture_checked, args.retry_seconds, state=state))
            raise _LocalSnapshotScheduled(state)
        if joint:
            raise SnapshotError("FinMind shared discovery lost its local capture scope")
        capture_controls()
    _reconcile_prepared_sqlite(entry, args, cold, prepared)
    _upgrade_prepared_sqlite(entry, args, cold, prepared)
    _validate_prepared_controls(path, prepared, reuse_generations=getattr(args, 'reuse_control_generations', False),
                                progress=getattr(args, 'publication_progress', None),
                                volatile_proofs=getattr(args, 'finmind_control_proofs', None) if finmind else None)
    if finmind:
        args.finmind_prepared_delta = _finmind_preparation_delta(path, prepared, base, previous_states, previous_controls)
    return prepared


def _volatile_source_census(stack, provider, scope):
    from stockagent.data_sync.packed_snapshots import (
        local_migration_metadata_ram_ready,
    )
    from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage
    from stockagent.data_sync.packing_checkpoint import SourceCensusCheckpoint

    dataset = {'openbb': 'local-openbb', 'finlab': 'finlab-research'}.get(provider)
    if dataset and not local_migration_metadata_ram_ready(dataset):
        return None
    # Only establish the checkpoint root here. Admit each actual image below.
    ram = tmpfs_stage(0)
    if ram is None:
        return None
    root = ram / f'stockagent-{provider}-source-census-{os.geteuid()}'

    @contextmanager
    def admit(directory, size):
        # The image size is known here. Recheck the actual bytes on the same
        # tmpfs, even if the census outgrew the initial planning estimate.
        if directory != root or type(size) is not int or size < 0 or tmpfs_stage(size) != ram:
            raise CapacityDeferred('filesystem_headroom_exhausted')
        yield 0  # Metadata only. This does not reserve or write E payload bytes.

    with ExitStack() as owner:
        checkpoint = SourceCensusCheckpoint(root, admit, volatile_scope=scope)
        try:
            owner.enter_context(_operation_owner(root))
        except _MigrationOwnerBusy:
            return None
        owner.enter_context(checkpoint)
        stack.enter_context(owner.pop_all())
        return checkpoint


def _bybit_checkpoint_control_failure(operation, source, failure, checkpoint):
    """Match the mutable-control failure that actually superseded this checkpoint."""
    from stockagent.data_sync.partitioned_publication_heads import BYBIT_ATOMIC_CSV_ADDITIONS
    from stockagent.data_sync.packed_object_placement import regular_document

    if not isinstance(failure,dict) or failure.get('error_type') != 'SnapshotError':
        return None
    attempt = failure.get('attempt_id')
    if not re.fullmatch(r'[a-f0-9]{32}', str(attempt)):
        return None
    prefix = 'source file changed while packing: '
    name = next((name for name in BYBIT_ATOMIC_CSV_ADDITIONS if failure.get('error') == prefix+str(source/name)), None)
    if name is None:
        return None
    try:
        receipt = regular_document(operation/'attempts/local-bybit'/(attempt+'.json'), limit=128*1024)
        record = checkpoint._read_record()
        updated = checkpoint.record.stat().st_mtime
        if (receipt.get('attempt_id') == attempt and receipt.get('state') == 'waiting_retry'
                and receipt.get('source') == str(source)
                and all(receipt.get(key) == value for key,value in failure.items())
                and record and record.get('state') == 'superseded'
                and datetime.fromisoformat(receipt['started_at_utc']).timestamp() <= updated
                <= datetime.fromisoformat(receipt['finished_at_utc']).timestamp()):
            return name
    except (OSError, SnapshotError, ValueError, TypeError, KeyError):
        pass
    return None


def _private_publish(repo: Path, entry: dict, args, parent: Path, policy: dict, catalog: list[dict]):
    from scripts.publish_data_releases import (
        _running_commands, _source_coordination_lock, _source_path, _status, _loose_threshold_bytes,
    )
    cold = private_history_root(parent, policy)
    initialize_packed_layout(cold, node_id=args.node_id)
    # Native news publication is an atomic completed-version boundary. Raw
    # observation preservation is read-only and uses file/SQLite fences instead
    # of waiting forever for an always-on downloader to stop.
    native_news = entry["dataset"] == "news-training-local"
    retained_contract = entry.get('retained_source_contract')
    if retained_contract:
        from stockagent.data_sync.retained_source import validate_catalog
        validate_catalog(entry)
    with (_source_coordination_lock(entry, wait_seconds=0)
          if native_news or retained_contract else nullcontext()) as source_owner, \
            MetadataRows(dict, dict) as bootstrap_index, ExitStack() as private_preparation:
        status = _status(entry, _running_commands(), sync_root=cold)
        if not status["source_exists"] or (native_news and status["active_blockers"]):
            return None, {"state": "waiting_source_owner", "source_status": status}
        source = _source_path(entry).resolve()
        finlab_heads = entry['dataset'] == 'finlab-research' and source == (repo/'data_finlab').resolve()
        from stockagent.data_sync.packing_checkpoint import SealedPackHints, SourceCensusCheckpoint
        from stockagent.data_sync.archive_schedule import RESUMABLE_SOURCE_PUBLICATIONS, SOURCE_PUBLICATION_RUNWAY
        write_admission = None
        if parent == Path('/srv/stockagent-packed') and (
                entry['dataset'] in RESUMABLE_SOURCE_PUBLICATIONS or entry['dataset'] in SOURCE_PUBLICATION_RUNWAY
                or getattr(args,'migration_write_admission',None)):
            from stockagent.data_sync.archive_capacity_recovery import wake_consumer
            started_routing = time.monotonic()
            def write_admission(encoded_bytes):
                return _publication_write_admission(encoded_bytes,
                    progress=getattr(args, 'publication_progress', None),
                    stopped=getattr(args, 'stop_requested', None),
                    capacity_wait_seconds=180 if local_turn is not None else 0,
                    preserve_work_seconds=time.monotonic()-started_routing if local_turn is not None else 0,
                    dataset=entry['dataset'],
                    wake_capacity=lambda: wake_consumer('stockagent-cold-tiers.service'))
        local_turn = (getattr(args, 'local_census_turn', None)
                      if entry['dataset'] in RESUMABLE_SOURCE_PUBLICATIONS and write_admission is not None else None)
        def staging_admission(directory, payload_bytes):
            return _catalog_staging_turn(directory, payload_bytes,
                wait_seconds=time.monotonic()-started_routing if local_turn is not None else 0,
                stopped=getattr(args,'stop_requested',lambda:False), progress=getattr(args,'publication_progress',None),
                dataset=entry['dataset'])
        checkpoint = repair_replaced_control = None
        report_retry = None
        args.reuse_control_generations = finlab_heads and local_turn is not None
        args.finmind_control_proofs = None
        if local_turn is not None:
            suffix = Path('source-census-checkpoints')/entry['dataset']/args.source_census_cohort
            if args.reuse_control_generations and getattr(args, 'volatile_migration_metadata', False):
                checkpoint = _volatile_source_census(private_preparation, 'finlab', str(args.migration_state/suffix))
            if checkpoint is None:
                root = _migration_scratch_root(args.migration_state, create=False)/suffix
                if not root.exists() and not root.is_symlink():
                    root = _migration_scratch_root(args.migration_state, create=True)/suffix
                memory_checkpoint = None
                if entry['dataset'] == 'finmind-free' and getattr(args, 'volatile_finmind_metadata', False):
                    memory_checkpoint = _volatile_source_census(private_preparation, 'finmind', str(root))
                    args.finmind_control_proofs = memory_checkpoint
                elif (entry['dataset'] == 'local-openbb' and source.name == 'data_openBB'
                      and getattr(args, 'volatile_migration_metadata', False)):
                    memory_checkpoint = _volatile_source_census(private_preparation, 'openbb', str(root))
                checkpoint = private_preparation.enter_context(SourceCensusCheckpoint(
                    root, _source_workspace_write, memory_checkpoint=memory_checkpoint,
                    durable_census=(memory_checkpoint is not None and (
                        entry['dataset'] == 'local-openbb' or entry['dataset'] == 'finmind-free'
                        and not getattr(args, 'expected_incremental_base', None)))))
            reporter = getattr(args, 'publication_progress', None)
            def reclaiming_census(completed, total, reclaimed):
                if reporter is not None:
                    reporter({'stage':'reclaiming_superseded_source_census',
                              'completed_bytes':completed, 'total_bytes':total,
                              'reclaimed_allocated_bytes':reclaimed, 'acceptance':False})
            if entry['dataset'] == 'local-bybit':
                for failure in (getattr(args,'previous_source_failure',None),
                                getattr(args,'bybit_checkpoint_repair_origin',None)):
                    repair_replaced_control = _bybit_checkpoint_control_failure(args.migration_state, source,
                        failure, checkpoint)
                    if repair_replaced_control:
                        args.bybit_checkpoint_repair_origin = failure
                        break
            if entry['dataset'] == 'finmind-free' and source == (repo/'data_finmind').resolve():
                from stockagent.data_sync.packed_snapshots import _finmind_report_retry

                report_retry = _finmind_report_retry(args.migration_state, source,
                    getattr(args, 'previous_source_failure', None), checkpoint)
            if repair_replaced_control is None and report_retry is None:
                checkpoint.retire_superseded(progress=None if checkpoint.volatile_scope else reclaiming_census)
                if checkpoint.memory_checkpoint is not None:
                    checkpoint.memory_checkpoint.retire_superseded()
        from stockagent.data_sync.retained_source import BINDING, load_retained_source
        if not retained_contract and ((source / BINDING).exists() or (source / BINDING).is_symlink()):
            raise SnapshotError('retained source binding requires its catalogued publisher contract')
        retained = (load_retained_source(source, str(entry['dataset']), cold=cold, read_originals=False)
                    if retained_contract else None)
        from stockagent.data_sync.private_source_links import (
            guard_source_links, prepare_source_links, source_link_metadata,
        )
        source_links = prepare_source_links(repo, entry, source, cold, args.migration_state.absolute(),
                                           progress=getattr(args, "publication_progress", None),
                                           recovery_pause_path=getattr(args, 'recovery_pause_path', None))
        inherited_files, inherited_objects, inherited_proofs = _bootstrap_public_storage(
            repo, entry, parent, cold, catalog, file_sink=bootstrap_index,
            progress=getattr(args, "publication_progress", None))
        excluded = list(entry.get("excluded_subtrees", []))
        excluded.extend(binding["name"] for binding in source_links)
        if entry['dataset'] == 'local-openbb':
            excluded.extend(_openbb_audit_scratch_paths(source))
        prepared = _private_preparation(entry, args, source, cold, policy,
                                        news_owner=source_owner if native_news else None)
        history_anchor = None
        if entry['dataset'] == 'finmind-free' and parent == Path('/srv/stockagent-packed'):
            from scripts.prepare_finmind_cold_history import catalog_history_anchor, record_census_workload

            history_anchor = catalog_history_anchor(cold, source)
            if history_anchor and checkpoint is not None:
                record_census_workload(args.migration_state, checkpoint,
                                       getattr(args, 'snapshot_attempt_id', None), history_anchor)
        # TW partitioned sources retain their strict whole-tree proof. The
        # named FinMind producer separately binds each moving row-parts head
        # to its existing sealed generation during census, including every
        # required member in the fully hashed inventory. No legacy override
        # or arbitrary mutable Parquet exemption is introduced.
        from stockagent.data_sync.parquet_publication import ParquetPublicationSnapshot
        parquet_proof = ParquetPublicationSnapshot(source, excluded=excluded,
            dataset=entry["dataset"],
            file_overrides=prepared["controls"])
        snapshots = prepared["sqlite_states"]
        for row in snapshots:
            relative = row["source_relative"]
            excluded.extend((relative, relative + "-wal", relative + "-shm", relative + "-journal"))
        bindings = [{key: value for key, value in row.items()
                     if key in {"source_relative", "dataset", "snapshot_id", "manifest_sha256"}}
                    for row in snapshots]
        staging_rules = ["artifact_io_atomic_sibling_v1"]
        if (entry.get('role') == 'private-daily-service-increment'
                and entry['dataset'] in {'tw-paper-mode-objects', 'tw-paper-journal-objects'}):
            staging_rules.append('paper_cas_pending_v1')
        if entry["dataset"] == "finmind-free" and source == (repo / "data_finmind").resolve():
            staging_rules.append("finmind_parquet_promote_v1")
        if source == (repo / 'data_finlab').resolve():
            staging_rules.append('finlab_atomic_sibling_v1')
            staging_rules.append('finlab_research_atomic_sibling_v1')
        if source == (repo / 'data_openBB').resolve():
            staging_rules.append('openbb_l1_atomic_sibling_v1')
            staging_rules.append('openbb_operational_atomic_sibling_v1')
        shioaji_minute = entry['dataset'] == 'local-tw-minute' and source == (repo/'data_tw_minute').resolve()
        if shioaji_minute:
            staging_rules.append('shioaji_minute_summary_sibling_v1')
        hints = SealedPackHints(args.migration_state.absolute() / 'sealed-pack-checkpoints' / str(entry['dataset']),
                               cold, source, str(entry['dataset']))
        taifex_working_heads = (entry['dataset'] == 'local-taifex-public-history'
                               and source == (repo/'data_taifex_public_history').resolve())
        bybit_working_heads = entry['dataset'] == 'local-bybit' and source == (repo/'data_bybit').resolve()
        tw_daily_heads = entry['dataset'] == 'local-tw-public' and source == (repo/'data_tw_public').resolve()
        index_futures_heads = (entry['dataset'] == 'local-tw-index-futures'
                               and source == (repo/'data_tw_index_futures').resolve())
        working_heads = taifex_working_heads or bybit_working_heads or tw_daily_heads or index_futures_heads or finlab_heads
        def source_guard():
            if retained is not None:
                retained.check_generation()
            parquet_proof.guard()
            # SQLite side releases are prepared before the main publication.
            # Recheck their exact fixed identities under the publication lock
            # so retention cannot retire one between preparation and commit.
            for row in snapshots:
                fixed = resolve_packed_snapshot_id(cold, row['dataset'], row['snapshot_id'])
                if fixed.manifest_sha256 != row['manifest_sha256']:
                    raise SnapshotError('prepared SQLite dependency changed before publication commit')
            if source_links:
                guard_source_links(source, source_links, cold=cold,
                                   recovery_pause_path=getattr(args, 'recovery_pause_path', None))

        saved = publish_packed_snapshot(cold, str(entry["dataset"]), source, node_id=args.node_id,
            loose_file_threshold_bytes=(_loose_threshold_bytes(entry)
                                       if entry.get("loose_threshold_bytes") or entry.get("loose_threshold_mib") else 8 * 1024**2),
            pack_buckets=int(entry["pack_buckets"]) or 64,
            prefer_source_packs=True,
            **{key: entry[key] for key in ('pack_layout', 'pack_target_bytes', 'large_file_layout') if key in entry},
            file_chunk_bytes=policy["file_chunk_bytes"], excluded_subtrees=excluded,
            allow_content_alias_v3=entry.get('reader_contract') == 'packed-v3-content-alias',
            batch_directory_fsync=True, publication_lock_nonblocking=True,
            d_primary_native_chunk_reuse=(cold == Path('/srv/stockagent-packed/.local-state/private-history')),
            d_primary_native_chunk_reuse_pipeline=(cold == Path('/srv/stockagent-packed/.local-state/private-history')),
            bootstrap_file_storage=inherited_files, bootstrap_objects=inherited_objects,
            private_observation_cohort=True,
            private_atomic_json_controls=source.name in {
                'data_finlab', 'data_finmind', 'data_crypto_reference', 'data_tej',
                'data_tw_futures', 'data_tw_index_derivatives_ticks'} or working_heads or shioaji_minute,
            private_partitioned_heads=(working_heads or entry['dataset'] == 'finmind-free'
                and source == (repo / 'data_finmind').resolve()),
            local_census_turn=local_turn,
            **({'journal_preparation': args.journal_preparation}
               if local_turn is None and getattr(args, 'journal_preparation', None) is not None else {}),
            census_checkpoint=checkpoint,
            **({'volatile_finmind_metadata': True} if getattr(args, 'volatile_finmind_metadata', False) else {}),
            **({'volatile_bybit_metadata': True} if getattr(args, 'volatile_bybit_metadata', False) else {}),
            **({'volatile_migration_metadata': True} if getattr(args, 'volatile_migration_metadata', False) else {}),
            private_staging_file_rules=staging_rules,
            sealed_pack_hints=hints,
            require_previous_files_present=getattr(args, 'require_previous_files_present', False),
            merge_previous_missing_files=getattr(args, 'merge_previous_missing_files', False),
            **({'finmind_history_anchor_sha256': history_anchor} if history_anchor else {}),
            **({'bybit_census_replaced_control':repair_replaced_control} if repair_replaced_control else {}),
            **({'finmind_report_retry':report_retry} if report_retry else {}),
            **({'expected_incremental_base': args.expected_incremental_base}
               if getattr(args, 'expected_incremental_base', None) is not None else {}),
            file_overrides={name: Path(row["path"]) for name, row in prepared["controls"].items()},
            **({'verified_file_overrides':prepared['validated_control_generations']['files']}
               if args.reuse_control_generations else {}),
            **({'write_admission': write_admission, 'staging_admission': staging_admission}
               if write_admission else {}),
            **({'staging_pack_budget': _source_workspace_pack_budget} if write_admission else {}),
            **({"source_guard": source_guard} if source_links or snapshots or parquet_proof.applicable or retained else {}),
            **({'retained_source_files': retained.publication_request()} if retained is not None else {}),
            progress=getattr(args, "publication_progress", None),
            metadata={"role": str(entry["role"]), "shared_export": "false", "nas_export": "false",
                      **parquet_proof.metadata,
                      "consistent_sqlite_bindings": json.dumps(bindings, sort_keys=True),
                      "version_dependencies_sha256": _identity(bindings if not source_links else
                          {"sqlite_states": bindings, "source_links": source_links}),
                      **source_link_metadata(source_links),
                      "public_bootstrap_releases": json.dumps(inherited_proofs, sort_keys=True)})
        memory_checkpoint = (checkpoint if checkpoint.volatile_scope else checkpoint.memory_checkpoint
                             ) if checkpoint is not None else None
        if memory_checkpoint is not None:
            memory_checkpoint.invalidate()
            try:
                memory_checkpoint.retire_superseded()
            except BlockingIOError:
                pass  # The next original owner turn can retire the optional RAM index.
        # The compound source keeps exact link provenance and immutable target
        # dependencies, not unsafe absolute links in a portable file inventory.
        control_evidence = ({'frozen_control_files': prepared['controls']} if len(prepared['controls']) <= FROZEN_CONTROLS_INLINE_LIMIT else
            {'frozen_controls_receipt': {'path': str(_preparation_path(args, entry['dataset'])),
                'sha256': sha256_file(_preparation_path(args, entry['dataset'])),
                'files': len(prepared['controls'])}})
        return saved, {"state": "published", "sqlite_states": snapshots, "shared_export": False,
                       "source_status": status, "consistency": "fixed_observed_files_not_atomic_workspace",
                       **control_evidence,
                       **({'prepared_batch_delta':args.finmind_prepared_delta}
                          if entry['dataset'] == 'finmind-free' and getattr(args, 'finmind_prepared_delta', None) else {}),
                       "sealed_pack_hint_files": list(hints.receipts.values()),
                       "sealed_pack_hints": dict(hints.statistics),
                       **({'source_census_scratch':checkpoint.retirement_targets()}
                          if checkpoint is not None and not checkpoint.volatile_scope else {}),
                       "source_links": source_links,
                       "nas_export": False, "source_files_deleted": 0}


def _recover(cold: Path, dataset: str, snapshot: str, receipt: Path, progress_path: Path,
             *, attempt_id: str | None = None, on_progress=None) -> dict:
    retained = receipt.exists()
    # A new full verifier performs its own complete presence/size pass. Do not
    # stat every cold object once in each resolver and then a third time in
    # verification. Reusing a completed proof STILL checks current presence.
    selected = resolve_packed_snapshot_id(cold, dataset, snapshot, require_objects=retained)
    if retained:
        proof = json.loads(receipt.read_text())
        if (proof.get("manifest_sha256") != selected.manifest_sha256
                or proof.get("full_original_file_reconstruction_verified") is not True):
            raise SnapshotError("previous recovery receipt does not match the fixed migration release")
        return proof
    last, last_stage = 0.0, None
    def progress(document):
        nonlocal last, last_stage
        now, stage = time.monotonic(), document.get('stage')
        if (stage != last_stage or now - last >= 5
                or (document.get('completed_items') is not None
                    and document['completed_items'] == document.get('total_items'))):
            last, last_stage = now, stage
            atomic_write_json(progress_path, {**document, "updated_at_utc": _now(),
                              "snapshot_id": snapshot, "attempt_id": attempt_id,
                              "acceptance": False}, durable=False)
            if on_progress is not None:
                on_progress(document)
    started = time.monotonic()
    primary = Path('/srv/stockagent-packed')
    native_pack_reads = cold in (primary, primary / '.local-state/private-history')
    from stockagent.data_sync.packed_verification import configuration as pack_verification_configuration
    pack_verification = pack_verification_configuration(dataset) if native_pack_reads else None
    if pack_verification is not None:
        from stockagent.data_sync.packed_verification_reuse import find_completed_pack_evidence
        evidence_parent = receipt.parent / 'pack-verification' / dataset
        completed = find_completed_pack_evidence(evidence_parent, selected, pack_verification)
        pack_verification = {**pack_verification, 'evidence_directory': str(
            evidence_parent / uuid.uuid4().hex),
            **({'completed_evidence': str(completed)} if completed is not None else {})}
    proof = verify_packed_snapshot(cold, selected, reconstruct_all=True, progress=progress,
                                  d_primary_native_blob_reads=native_pack_reads,
                                  d_primary_native_original_hashes=native_pack_reads,
                                  d_primary_native_pack_reads=native_pack_reads,
                                  adaptive_inventory_memory=native_pack_reads,
                                  pack_verification=pack_verification,
                                  d_primary_native_chunk_reads=(cold in {
                                      primary, primary / '.local-state/private-history'}))
    proof.update(contract=CONTRACT, dataset=dataset, snapshot_id=snapshot,
                 manifest_sha256=selected.manifest_sha256,
                 full_original_file_reconstruction_verified=True, source_files=int(selected.manifest["source"]["files"]),
                 proof_scope="fixed_D_release_not_NAS_or_source_retirement", verified_at_utc=_now(),
                 complete_wall_seconds=time.monotonic() - started)
    atomic_write_json(receipt, proof)
    return proof


def _accept_migration_commit(cold, selected, receipt, request_sha256, *, retired_catalog_history=None,
                             refresh_predecessor=None):
    """Record the durable encoded closure without reconstructing originals."""
    from stockagent.data_sync.private_source_links import manifest_source_links, source_link_dependencies

    manifest = selected.manifest
    bindings = json.loads(manifest.get('metadata', {}).get('consistent_sqlite_bindings', '[]'))
    if not isinstance(bindings, list):
        raise SnapshotError('invalid committed SQLite dependencies')
    dependencies = [*bindings, *source_link_dependencies(manifest_source_links(selected))]
    fixed = {'dataset': manifest['dataset'], 'snapshot_id': manifest['snapshot_id'],
             'manifest_sha256': selected.manifest_sha256}
    fields = ('dataset', 'snapshot_id', 'manifest_sha256')
    source_identity = tuple(fixed[key] for key in fields)
    seen = set()
    for binding in [fixed, *dependencies]:
        if not isinstance(binding, dict) or any(not isinstance(binding.get(key), str) for key in fields):
            raise SnapshotError('invalid fixed migration dependency')
        key = tuple(binding[field] for field in fields)
        if key not in seen:
            release = resolve_packed_snapshot_id(cold, key[0], key[1])
            if release.manifest_sha256 != key[2]:
                raise SnapshotError('migration commit does not match its fixed manifest')
            seen.add(key)
    document = {'contract': MIGRATION_COMMIT_CONTRACT, **fixed,
                'request_sha256': request_sha256, 'source_files': manifest['source']['files'],
                'source_logical_bytes': manifest['source']['logical_bytes'],
                'inventory_sha256': manifest['archive']['inventory']['sha256'],
                'encoded_members_present_at_expected_size': True,
                'fixed_dependencies': [dict(zip(fields, key)) for key in sorted(seen - {source_identity})],
                'full_original_file_reconstruction_verified': False, 'accepted_at_utc': _now()}
    if retired_catalog_history is not None:
        document['retired_catalog_history'] = retired_catalog_history
    if refresh_predecessor is not None:
        document['refresh_predecessor'] = refresh_predecessor
    atomic_write_json(receipt, document, durable=True)


def _recover_with_dependencies(cold, saved, row, publication, proof):
    from stockagent.data_sync.private_source_links import manifest_source_links, source_link_dependencies

    dataset = saved.manifest['dataset']
    _recover(cold, dataset, row["snapshot_id"], proof,
             proof.with_suffix(".progress.json"), attempt_id=row["attempt_id"])
    source_links = manifest_source_links(saved)
    for link in source_link_dependencies(source_links):
        dependency = resolve_packed_snapshot_id(cold, link["dataset"], link["snapshot_id"], require_objects=False)
        if dependency.manifest_sha256 != link["manifest_sha256"]:
            raise SnapshotError("fixed source link dependency identity changed")
        linkproof = proof.parent / (link["dataset"] + ".json")
        _recover(cold, link["dataset"], link["snapshot_id"], linkproof,
                 linkproof.with_suffix(".progress.json"), attempt_id=row["attempt_id"])
    if source_links:
        link_receipt = proof.parent / (dataset + ".source-links.json")
        atomic_write_json(link_receipt, {"contract": CONTRACT,
            "snapshot_id": row["snapshot_id"], "manifest_sha256": saved.manifest_sha256,
            "bindings": source_links, "all_fixed_dependencies_recovered": True,
            "unsafe_absolute_links_materialized": False,
            "source_files_deleted": 0, "verified_at_utc": _now()})
        row["source_links_recovery_receipt"] = str(link_receipt)
    for database in publication.get("sqlite_states", []):
        dbproof = proof.parent / (database["dataset"] + ".json")
        _recover(cold, database["dataset"], database["snapshot_id"], dbproof,
                 dbproof.with_suffix(".progress.json"), attempt_id=row["attempt_id"])


def _retire_owned_scratch(directory: Path, dataset: str, publication: dict, *, control_root=None, progress=None,
                          check_inode_references=False, before_reference_check=None, before_unlink=None) -> dict:
    """Unlink only our reproducible freeze copies after all cold proofs passed.

    This never targets a data_* source, authoritative object, NAS file or an
    unknown staging member. An interrupted unlink is reconciled conservatively;
    only measured last-link releases are counted as reclaimed allocated bytes.
    """
    from stockagent.data_sync.materialized_cache import process_references_many
    control_root = directory if control_root is None else control_root
    receipt = control_root / "scratch-retirement" / (dataset + ".json")
    previous = json.loads(receipt.read_text()) if receipt.exists() and not receipt.is_symlink() else {}
    controls = publication.get('frozen_control_files', {})
    if 'frozen_controls_receipt' in publication:
        binding = publication['frozen_controls_receipt']
        path = Path(binding['path'])
        # An original in-flight refresh can already own the baseline path.
        if (path not in {root / 'preparations' / (dataset + '.json') for root in (directory, control_root)}
                or path.is_symlink() or path.resolve() != path
                or sha256_file(path) != binding['sha256']):
            raise SnapshotError('frozen control receipt no longer matches its exact preparation')
        prepared = json.loads(path.read_bytes())
        if prepared['dataset'] != dataset or len(prepared['controls']) != binding['files']:
            raise SnapshotError('frozen control receipt dataset/count changed')
        controls = prepared['controls']
    targets = {row["path"]: row["sha256"] for row in controls.values()}
    shared_finlab_sizes = {
        row['path']: row['bytes'] for logical, row in controls.items()
        if dataset == 'finlab-research' and FINLAB_ANNUAL_PART.fullmatch(logical)
        and row.get('capture_kind') == 'closed_atomic_published_payload' and type(row.get('bytes')) is int
        and Path(row['path']).parts[-4:] == Path(logical).parts
    }
    for row in publication.get("sqlite_states", []):
        targets[str(Path(row["retained_snapshot_staging"]) / "snapshot.sqlite3")] = row["consistent_state"]["snapshot_sha256"]
    hints_root = directory / 'sealed-pack-checkpoints' / dataset
    for row in publication.get('sealed_pack_hint_files', []):
        if Path(row['path']).parent != hints_root:
            raise SnapshotError('sealed-pack hint retirement differs from its original operation')
        targets[row['path']] = row['sha256']
    checkpoint = publication.get('source_census_scratch', {})
    if checkpoint:
        enrolled = _migration_scratch_root(directory, create=False)/'source-census-checkpoints'/dataset
        root = Path(next(iter(checkpoint))).parent
        if (root.parent != enrolled or re.fullmatch('[a-f0-9]{64}', root.name) is None
                or set(checkpoint) != {str(root/'census.json'), str(root/'census.sqlite')}):
            raise SnapshotError('source census retirement differs from its exact enrolled dataset')
        targets.update(checkpoint)
    contract = "owned_migration_scratch_retirement_v1"
    if previous and (previous.get('contract'), previous.get('dataset')) != (contract, dataset):
        raise SnapshotError("owned scratch retirement receipt differs from its operation")
    result = {"contract": contract, "dataset": dataset,
              "source_files_deleted": 0, "cold_objects_deleted": 0, "nas_files_deleted": 0,
              "files": previous.get("files", {})}
    permitted = (directory / "controls", directory / "sqlite-snapshots", hints_root)
    if checkpoint:
        permitted += (root,)
    if any(not any(Path(name).is_relative_to(root) for root in permitted) for name in targets):
        scratch = _migration_scratch_root(directory, create=False)
        permitted += (scratch / 'controls', scratch / 'sqlite-snapshots')
    pending = {}
    inodes_to_check = set()
    last_report = 0.0
    last_hash_checkpoint = time.monotonic()
    hashed_since_checkpoint = 0
    def report(stage, completed=0, *, force=False):
        nonlocal last_report
        if progress is not None and (force or time.monotonic() - last_report >= 5):
            last_report = time.monotonic()
            progress({'stage': stage, 'completed_items': completed, 'total_items': len(targets),
                      'completed_bytes': None, 'total_bytes': None, 'acceptance': False,
                      'source_files_deleted': 0, 'cold_objects_deleted': 0, 'nas_files_deleted': 0})
    report('verify-owned-preparation-scratch', force=True)
    def signature(info):
        return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
                info.st_mode, info.st_uid, info.st_gid, info.st_ctime_ns, info.st_nlink]

    for index, (name, expected_sha) in enumerate(targets.items()):
        if index % 128 == 0:
            report('verify-owned-preparation-scratch', index)
        path = Path(name)
        if path.resolve() != path or not any(path.is_relative_to(root) for root in permitted):
            raise _ScratchOutsideOperation("owned scratch retirement target escapes its operation")
        prior = result["files"].get(name, {})
        if prior.get("state") in {"unlinked", "already_absent"}:
            if path.exists():
                raise SnapshotError("retired owned scratch name was unexpectedly recreated")
            continue
        if not path.exists():
            result["files"][name] = {"state": "already_absent", "allocated_bytes_reclaimed": 0}
            continue
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode):
            raise SnapshotError("owned scratch identity/link/hash changed; preserve it")
        inode = (before.st_dev, before.st_ino)
        if before.st_nlink != 1:
            # The FinLab writer can share this inode with the producer and
            # other generations. This owner retires only its bound names.
            if (shared_finlab_sizes.get(name) != before.st_size or stat.S_IMODE(before.st_mode) != 0o444
                    or (before.st_uid, before.st_gid) != (os.geteuid(), os.getegid())):
                raise SnapshotError("owned scratch identity/link/hash changed; preserve it")
            inodes_to_check.add(inode)
        if check_inode_references:
            inodes_to_check.add(inode)
        group = pending.setdefault(inode, [])
        sealed_identity = signature(before)
        if group:
            if (group[0][1], signature(group[0][2])) != (expected_sha, sealed_identity):
                raise SnapshotError("owned scratch linked names disagree with the published proof")
        elif not (prior.get('state') in {'hash_verified', 'unlink_planned', 'waiting_process_reference'}
                  and prior.get('sha256') == expected_sha and prior.get('verified_identity') == sealed_identity):
            if sha256_file(path) != expected_sha:
                raise SnapshotError("owned scratch identity/link/hash changed; preserve it")
            hashed_since_checkpoint += before.st_size
        if signature(before) != signature(path.lstat()):
            raise SnapshotError("owned scratch changed during final retirement check")
        group.append((path, expected_sha, before))
        result['files'][name] = {'state':'hash_verified', 'sha256':expected_sha,
            'verified_identity':sealed_identity, 'allocated_bytes_reclaimed':0}
        # Persist completed checks while the next file is still on disk. A
        # restart may reuse this exact inode proof but still checks all live
        # references and records a separate unlink intent before reclamation.
        if hashed_since_checkpoint and (time.monotonic()-last_hash_checkpoint >= 30
                                        or hashed_since_checkpoint >= 2*1024**3):
            atomic_write_json(receipt, result)
            hashed_since_checkpoint = 0
            last_hash_checkpoint = time.monotonic()
    # One fresh /proc observation and one durable intent for this owned batch,
    # not a complete process scan plus an O(N) journal rewrite per small hint.
    # A positive reference conservatively holds the entire batch. The original
    # operation lock and per-file final identity fences remain mandatory.
    if before_reference_check is not None:
        before_reference_check()
    report('check-owned-scratch-process-references', len(targets), force=True)
    reference_options = ({'inode_keys': inodes_to_check, 'include_current_process': True}
                         if inodes_to_check else {})
    pending_paths = [path for group in pending.values() for path, _, _ in group]
    references = process_references_many(pending_paths, **reference_options) if pending else []
    for group in pending.values():
        for path, expected_sha, before in group:
            result["files"][str(path)] = {"state": "waiting_process_reference" if references else "unlink_planned",
                "sha256": expected_sha, "verified_identity": signature(before), "allocated_bytes_reclaimed": 0,
                **({"references": references} if references else {})}
    if pending:
        atomic_write_json(receipt, result)
    changed_directories = set()
    completed = len(targets) - len(pending_paths)
    report('unlink-owned-preparation-scratch', completed, force=True)
    try:
        if not references:
            if pending and before_unlink is not None:
                before_unlink()
            for group in pending.values():
                expected = signature(group[0][2])
                for index, (path, _, _) in enumerate(group):
                    if completed % 128 == 0:
                        report('unlink-owned-preparation-scratch', completed)
                    before = path.lstat()
                    if path.resolve() != path or signature(before) != expected:
                        raise SnapshotError("owned scratch changed during final retirement check")
                    path.unlink()
                    changed_directories.add(path.parent)
                    result["files"][str(path)].update(state="unlinked",
                        allocated_bytes_reclaimed=before.st_blocks * 512 if before.st_nlink == 1 else 0)
                    completed += 1
                    if index + 1 < len(group):
                        # The unlink advances ctime and reduces nlink for
                        # every name of this inode. Rebind only that change.
                        after = signature(group[index + 1][0].lstat())
                        if after[:-2] != expected[:-2] or after[-1] != expected[-1] - 1:
                            raise SnapshotError("owned scratch aliases changed outside their retirement")
                        expected = after
    finally:
        for parent in changed_directories:
            descriptor = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
    result.update(state="retired" if all(row["state"] in {"unlinked", "already_absent"}
                                         for row in result["files"].values()) else "waiting",
                  allocated_bytes_reclaimed=sum(row["allocated_bytes_reclaimed"] for row in result["files"].values()),
                  observed_at_utc=_now())
    atomic_write_json(receipt, result)
    report('owned-preparation-scratch-' + result['state'], len(targets) if result['state'] == 'retired'
           else completed, force=True)
    return result


def _retire_committed_scratch(directory, dataset, row, publication, control_root, progress):
    try:
        return (_retire_owned_scratch(directory, dataset, publication, control_root=control_root,
                                      progress=progress), control_root)
    except _ScratchOutsideOperation:
        from stockagent.data_sync.packed_object_placement import regular_document

        parent = _migration_scratch_root(directory, create=False).parent
        names = [Path(record['path']) for record in publication.get('frozen_control_files', {}).values()]
        if (not names or any(name == parent or not name.is_relative_to(parent) for name in names)
                or len(owners := {name.relative_to(parent).parts[0] for name in names}) != 1):
            raise
        owner, = owners
        origin = directory.parent / owner
        if (origin == directory or not re.fullmatch('[a-f0-9]{16}-[a-f0-9]{32}', owner)
                or not origin.is_dir() or origin.resolve(strict=True) != origin):
            raise
        with _operation_owner(origin):
            prior = regular_document(origin/'progress.json', limit=16*1024**2)
            original = prior.get('datasets', {}).get(dataset, {})
            if (prior.get('contract') != CONTRACT or not owner.startswith(str(prior.get('plan_sha256',''))[:16]+'-')
                    or original.get('manifest_sha256') != row['manifest_sha256']
                    or original.get('snapshot_id') != row['snapshot_id']
                    or original.get('publication') != publication):
                raise
            return _retire_owned_scratch(origin, dataset, publication, progress=progress), origin


def _expected_packed_schemas(entry: dict) -> set[int]:
    """A v3 reader can consume legacy v2 while a source is being repacked."""
    return {2, 3} if entry.get('reader_contract') == 'packed-v3-content-alias' else {2}


def _committed_catalog_release(entry: dict, args, cold: Path):
    """Pin an already admitted compatible release; never republish stale/live source bytes.

    Migration proves recovery of a fixed historical version, not perpetual
    freshness of its source workspace. The canonical publisher's exact entry
    identity binds scope, rights and admission gates at commit. Legacy/unbound
    manifests still go through the original live publisher. In either case all
    objects and original files must pass _recover before migration acceptance.
    """
    from scripts.publish_data_releases import (
        CATALOG_PUBLICATION_CONTRACT, _source_path, _version_options,
        catalog_publication_identity,
    )
    if not entry.get('publish') or 'publication_family' in entry or 'completed_forward_key' in entry:
        return None
    # Missing heads are normal before first publication. Do not hide a corrupt
    # or redirected existing head behind a fallback to an older/live source.
    heads = cold / 'heads' / entry['dataset']
    if not heads.exists() and not heads.is_symlink():
        return None
    saved = resolve_latest_packed(cold, entry['dataset'], require_objects=False)
    manifest, expected = saved.manifest, catalog_publication_identity(entry)
    metadata = manifest.get('metadata', {})
    identities = {expected}
    if entry.get('reader_contract') == 'packed-v3-content-alias':
        # The physical repack changes only reader capability; retain the exact
        # original scope/rights/gates identity from its admitted v2 release.
        identities.add(catalog_publication_identity({**entry, 'reader_contract': 'packed-v2-chunks'}))
    if (manifest['schema_version'] not in _expected_packed_schemas(entry)
            or metadata.get('catalog_publication_contract') != CATALOG_PUBLICATION_CONTRACT
            or metadata.get('catalog_entry_sha256') not in identities):
        return None
    if (manifest['schema_version'] == 3 and metadata.get('catalog_entry_sha256') != expected
            and not re.fullmatch(r'[0-9a-f]{64}', str(metadata.get('physical_repack_original_manifest_sha256', '')))):
        raise SnapshotError('v3 catalog transition lacks its original physical release binding')
    source, archive = manifest['source'], manifest['archive']
    options = _version_options(entry, args)
    from stockagent.data_sync.packed_snapshots import (
        _normalize_excluded_subtrees, _normalize_included_root_files,
    )
    excluded = list(_normalize_excluded_subtrees(entry.get('excluded_subtrees', [])))
    included = (list(_normalize_included_root_files(entry['included_root_files']))
                if 'included_root_files' in entry else None)
    if (metadata.get('role') != str(entry['role']) or metadata.get('catalog_schema') != '1'
            or source['snapshot_root_name'] != _source_path(entry).name
            or source.get('excluded_subtrees', []) != excluded
            or source.get('selection', {}).get('included_root_files') != included
            or source.get('selection', {}).get('private_observation_cohort', False)
            or source.get('omitted_files_above_maximum', 0) != 0
            or archive.get('file_chunk_bytes') != options.get('file_chunk_bytes')):
        raise SnapshotError('committed catalog publication disagrees with its enrolled contract')
    return saved


def _pending_source_priorities(value, entries):
    """Queue preference changes no source scope, release or frozen-plan identity."""
    if (not isinstance(value, (list, tuple)) or len(value) > 128
            or any(not isinstance(name, str) or not name for name in value)
            or len(set(value)) != len(value)
            or set(value) - {entry['dataset'] for entry in entries}):
        raise SnapshotError('pending source priorities must be unique known dataset names')
    return {name: index for index, name in enumerate(value)}


def _newly_installed_seal(row):
    seal = row.get('installed_D_seal')
    if isinstance(seal, dict) and type(seal.get('bytes')) is int and seal['bytes'] > 0:
        sha = seal.get('encoded_sha256')
        if isinstance(sha,str) and re.fullmatch('[a-f0-9]{64}',sha) and sha != row.get('scheduled_D_seal_sha256'):
            return sha
    return None




def _interrupted_finmind_preparation(operation, row, seal):
    """Check the original activity's interrupt receipt before restoring its turn."""
    from stockagent.data_sync.packed_object_placement import regular_document

    interrupted = row.get('last_interruption') or {}
    attempt = row.get('attempt_id')
    if (not operation or not isinstance(interrupted, dict) or not re.fullmatch('[a-f0-9]{32}', str(attempt))
            or interrupted.get('attempt_id') != attempt or interrupted.get('state') != 'processing'
            or interrupted.get('reason') != 'previous_activity_released_exclusive_operation_owner'):
        return False
    path = Path(str(interrupted.get('receipt', '')))
    if (path.parent != operation/'interruptions/finmind-free' or not re.fullmatch(r'[a-f0-9]{32}\.json', path.name)
            or path.resolve() != path):
        return False
    proof = regular_document(path)
    event = regular_document(operation/'publication/finmind-free.json', limit=2*1024**2)
    stop = proof.get('shutdown_interruption')
    if not (proof.get('attempt_id') == attempt and proof.get('reason') == interrupted['reason']
            and proof.get('source_retirement') is False and proof.get('scheduled_D_seal_sha256') == seal
            and isinstance(stop, dict) and stop.get('reason') == 'canonical_activity_stop_requested'
            and event.get('dataset') == 'finmind-free' and event.get('attempt_id') == attempt
            and event.get('acceptance') is False):
        return False
    phase = event.get('stage')
    if phase == 'censusing_source':
        # A stop during a fresh walk can happen before the durable census
        # checkpoint exists. Restore only the scheduling turn for the same
        # already installed D seal. A partial count is never a resume cursor.
        installed = row.get('installed_D_seal')
        return (type(event.get('files_completed')) is int and event['files_completed'] > 0
                and proof.get('domain') == 'host_private' and proof.get('state') == 'processing'
                and type(row.get('attempts')) is int and proof.get('attempts') == row['attempts']
                and isinstance(installed, dict) and installed == proof.get('installed_D_seal')
                and installed.get('encoded_sha256') == seal
                and type(installed.get('bytes')) is int and installed['bytes'] > 0
                and re.fullmatch(r'[a-f0-9]{32}', str(installed.get('attempt_id'))) is not None
                and proof.get('reader_publication_turn_sha256') == row.get('reader_publication_turn_sha256'))
    return phase in ('reading_cached_source_census', 'loading_previous_inventory', 'routing_and_hashing')


def _finmind_reader_turn(state, row, *, operation=None):
    """One scheduling turn for a proven C cut waiting on its newer D publication."""
    from stockagent.data_sync import finmind_history_reader as history, retirement_turn
    from stockagent.data_sync.packed_object_placement import reader_rollout_confirms_retry, regular_document

    if (not isinstance(row, dict) or row.get('state') not in ('pending','waiting_retry')
            or row.get('domain') != 'host_private' or row.get('snapshot_id')):
        return None
    try:
        report = regular_document(state/'progress.json')
        sha = report.get('manifest_sha256')
        coverage = report.get('scoped_C_reconstruction')
        if (report.get('contract') != history.STATE or report.get('phase') != 'waiting_reader_cutover'
                or not isinstance(sha,str) or not re.fullmatch('[a-f0-9]{64}',sha)
                or report.get('reader_activated') is not False
                or report.get('independent_full_recovery_verified') is not True or report.get('D_count_shortfall') != {}
                or not isinstance(coverage,dict) or set(coverage) != set(history.HISTORY_TREES)):
            return None
        from stockagent.data_sync import partitioned_publication_heads as heads
        sponsor_turn = _identity({'finmind_history_anchor':sha, 'sponsor_head_contract':heads.CONTRACT})
        stream_turn = _identity({'finmind_history_anchor': sha, 'native_object_read': 'batch-or-bounded-stream-v1'})
        served = row.get('reader_publication_turn_sha256')
        known_turns = (sha, sponsor_turn, stream_turn)
        installed = row.get('installed_D_seal')
        seal = installed.get('encoded_sha256') if isinstance(installed, dict) else None
        recovery_turn = None
        if isinstance(seal, str) and re.fullmatch('[a-f0-9]{64}', seal) and row.get('scheduled_D_seal_sha256') == seal:
            recovery_turn = _identity({'finmind_history_anchor':sha, 'interrupted_preparation_after_D_seal':seal})
            known_turns += (recovery_turn,)
        turn = served if served in known_turns else sha
        if served in known_turns and not _pending_local_preparation(row):
            error = row.get('error')
            retirement_wait_elapsed = (row.get('error_type') == 'PackedPublicationBusy'
                and error in (f'publication owner busy: {retirement_turn.INTENT_LOCK_NAME}',
                              f'publication owner busy: {retirement_turn.LOCK_NAME}'))
            revised_head = False
            if served == sha and isinstance(error,str) and error.startswith('source file changed while packing: '):
                _, marker, relative = error.rpartition('/data_finmind/')
                revised_head = bool(marker and relative.startswith('sponsor/') and heads.matches(relative))
            accepted_repair = (row.get('error_type') == 'SnapshotError'
                and (revised_head or error == 'placed archive reader rollout is missing or changed')
                and reader_rollout_confirms_retry(MIGRATION_OPERATIONS.parent.parent, row.get('started_at_utc')))
            stream_repair = False
            if (operation is not None and served != stream_turn and row.get('state') == 'waiting_retry'
                    and (row.get('error_type') == 'NativeReadStartupUnavailable'
                         or isinstance(error, str) and error.startswith('Native batch failed (startup-'))):
                from stockagent.data_sync.archive_schedule import interrupted_finmind_object_read
                event_path = operation / 'publication/finmind-free.json'
                if event_path.exists():
                    event = regular_document(event_path, limit=2*1024**2)
                    stream_repair = (interrupted_finmind_object_read(row, event)
                                     and reader_rollout_confirms_retry(MIGRATION_OPERATIONS.parent.parent,
                                                                       row.get('started_at_utc')))
            if not (retirement_wait_elapsed or accepted_repair or stream_repair):
                if not recovery_turn or served == recovery_turn or not _interrupted_finmind_preparation(operation,row,seal):
                    return None
                turn = recovery_turn
            if stream_repair:
                turn = stream_turn
            elif revised_head:
                turn = sponsor_turn
        preflight = regular_document(state/'deployed-reader-preflight.json')
        readers = preflight.get('readers') or {}
        required = {'research':len(history.HISTORY_TREES), 'downloader':1}
        if (preflight.get('contract') == 'stockagent.finmind_deployed_reader_preflight.v1'
                and preflight.get('manifest_sha256') == sha and preflight.get('isolated_mounts') is True
                and preflight.get('reader_activated') is False and isinstance(readers,dict)
                and all(isinstance(readers.get(name),dict) and type(readers[name].get('checked')) is int
                        and readers[name]['checked'] >= checks for name, checks in required.items())):
            return turn
    except (OSError, ValueError, SnapshotError):
        pass  # A missing scheduling hint never blocks the regular publication.
    return None


def _due_workspace_retirement_turn(directory, operation, receipt, now):
    """Offer a transaction boundary to one proven scratch candidate when E is under pressure."""
    decision = receipt.get('decision') or {}
    event = receipt.get('progress') or {}
    if not isinstance(decision, dict) or not isinstance(event, dict):
        return None
    verifying = receipt.get('state') == 'verifying' and event.get('stage') == 'waiting_catalog_retirement_turn'
    if not verifying and not (receipt.get('state') == 'deferred' and decision.get('state') == 'deferred'):
        return None
    demand = event if verifying else decision
    item = event if verifying else decision.get('waiting_catalog_retirement')
    stamp, target = receipt.get('observed_at_epoch'), demand.get('target_bytes')
    if (receipt.get('contract') != 'stockagent.frozen_preparation_retirement.v1'
            or not isinstance(item, dict) or item.get('operation') != directory.name
            or item.get('plan_sha256') != operation.get('plan_sha256')
            or type(stamp) not in (int, float) or not 0 <= now-stamp <= 300
            or type(target) is not int or target <= 0 or type(item.get('allocated_bytes')) is not int
            or item['allocated_bytes'] <= 0 or not isinstance(item.get('dataset'), str)
            or not re.fullmatch('[a-f0-9]{64}', str(item.get('manifest_sha256','')))
            or operation['datasets'].get(item['dataset'], {}).get('domain') != 'host_private'):
        return None
    last = operation.get('workspace_retirement_turn') or {}
    if (isinstance(last, dict) and last.get('manifest_sha256') == item['manifest_sha256']
            and last.get('dataset') == item['dataset'] and type(last.get('granted_at_epoch')) in (int,float)
            and 0 <= now-last['granted_at_epoch'] < 300):
        return None
    from stockagent.data_sync.packed_object_placement import WORKSPACE
    if shutil.disk_usage(WORKSPACE).free >= target:
        return None
    return {'dataset':item['dataset'], 'manifest_sha256':item['manifest_sha256'], 'granted_at_epoch':now}


def _committed_scratch_due(directory, dataset, row, request, now):
    """A failed local cleanup has already crossed D admission. Give it a bounded retry turn."""
    if (row.get('state') != 'waiting_retry' or row.get('domain') != 'host_private'
            or not row.get('snapshot_id') or not row.get('attempt_id')
            or not row.get('error_type') or row.get('retry_at_unix', 0) > now):
        return False
    previous = row.get('committed_scratch_retry') or {}
    if (previous.get('manifest_sha256') == row.get('manifest_sha256')
            and now < previous.get('after_epoch', 0)):
        return False
    from stockagent.data_sync.packed_object_placement import regular_document
    root = _source_refresh_control_root(directory, dataset, row.get('freshness_refresh'))
    try:
        accepted = regular_document(root/'migration-commits'/(dataset+'.json'), limit=4*1024**2)
        progress = regular_document(root/'recovery'/(dataset+'.progress.json'))
    except (OSError, ValueError, SnapshotError):
        return False
    return (accepted.get('contract') == MIGRATION_COMMIT_CONTRACT
            and accepted.get('dataset') == dataset and accepted.get('request_sha256') == request
            and accepted.get('manifest_sha256') == row.get('manifest_sha256')
            and accepted.get('encoded_members_present_at_expected_size') is True
            and accepted.get('snapshot_id') == progress.get('snapshot_id') == row['snapshot_id']
            and progress.get('attempt_id') == row['attempt_id']
            and progress.get('stage') in {'verify-owned-preparation-scratch',
                'check-owned-scratch-process-references', 'unlink-owned-preparation-scratch'})


def _source_step_order(entries, datasets, priorities, *, resume_daily=(), deferred_tail=False,
                       failed_commit_tail=False, resume_capacity_wait=False, previous_preparation_turn=False,
                       reader_dependencies=(), committed_scratch=(), missing_baselines=(),
                       previous_missing_baseline=False):
    """Finish fixed recovery first; schedule qualified publication retries.

    Finite pending work still advances before source retries. Retries retain
    their oldest-attempt order and original per-source eligibility deadlines.
    This cannot interrupt the current source or replace an accepted version.
    """
    from stockagent.data_sync.archive_schedule import RESUMABLE_SOURCE_PUBLICATIONS

    def key(entry):
        dataset = entry['dataset']
        row = datasets[dataset]
        sealed = (dataset in RESUMABLE_SOURCE_PUBLICATIONS and
                  (type(row.get('pending_D_object_bytes')) is int and row['pending_D_object_bytes'] > 0
                   or row.get('state') == 'waiting_retry' and _newly_installed_seal(row) is not None))
        historical_capacity_retry = (resume_capacity_wait and row.get('state') == 'waiting_retry'
                                     and row.get('E_capacity_wait') and not row.get('freshness_refresh'))
        prepared = resume_capacity_wait and _pending_local_preparation(row)
        resume_previous_census = False
        # During historical migration, an unsealed daily census can yield to
        # the existing history and reader-handoff lanes.
        if (not resume_capacity_wait and dataset == 'binance' and dataset in priorities
                and row['state'] == 'waiting_retry'
                and (row.get('freshness_refresh') or {}).get('source_root') == 'data_binance'):
            from stockagent.data_sync.partitioned_publication_heads import cex_writer_temporary

            failure = row.get('last_failure') or {}
            _, marker, omitted = str(failure.get('error', '')).partition('incremental workspace omits previously published files: ')
            # The old cold version carried these producer work files. Give the
            # already-due retry a turn once this exact old fence is corrected.
            resume_previous_census = (failure.get('error_type') == 'IncompleteIncrementalWorkspace'
                and bool(marker) and all(cex_writer_temporary(name) for name in omitted.split(', ')))
            interrupted = row.get('last_interruption') or {}
            if (row.get('attempt_id') and interrupted.get('attempt_id') == row['attempt_id']
                    and interrupted.get('reason') == 'previous_activity_released_exclusive_operation_owner'
                    and interrupted.get('state') == 'processing'):
                resume_previous_census = True
        phase = (0 if 'snapshot_id' in row else 1 if dataset in resume_daily or resume_previous_census
                 else 2 if sealed or historical_capacity_retry or prepared or dataset in reader_dependencies
                 else 3 if row['state'] == 'pending' else 4)
        if deferred_tail and row['state'] == 'recovery_deferred_user_migration':
            phase = 5  # Finish already-admissible migration writes before extra historical readback.
        if (failed_commit_tail and phase == 0 and row['state'] == 'waiting_retry'
                and row.get('error_type') and dataset not in committed_scratch):
            phase = 5  # A failed fixed release must yield to runnable source publications.
        preference = priorities.get(dataset, len(priorities)) if phase == 3 else 0
        # A closed E batch gets a commit opportunity before allocating another
        # one. Alternate with waiting producers even if one source has many
        # databases. An already installed D seal retains first claim.
        lane = 0
        if phase == 2 and not sealed:
            lane = 2 if prepared == previous_preparation_turn else 1
        if phase == 2 and dataset in reader_dependencies:
            lane = -1
        cohort = 0
        if missing_baselines and 0 < phase < 5:
            # Alternate a first cold release with work that already has a
            # predecessor. Consume the turn only after admission, below.
            cohort = 1 if (dataset in missing_baselines) != previous_missing_baseline else 2
            if dataset in reader_dependencies:
                cohort = 1
                phase, lane = 1, -1
        elif phase == 5:
            cohort = 3
        return cohort, phase, lane, preference, row.get('started_at_utc', ''), row.get('attempts', 0)
    return sorted(entries, key=key)


def _due_daily_resumption(entries, datasets, now):
    """Resume the already armed TAIFEX batch when the original window was missed."""
    for entry in entries:
        if entry['dataset'] != 'local-taifex-public-history' or entry['publish'] is not False:
            continue
        row = datasets[entry['dataset']]
        refresh = row.get('freshness_refresh')
        if ('snapshot_id' not in row and row.get('state') in {'pending','waiting_retry','waiting_source_owner'}
                and isinstance(refresh, dict) and refresh.get('contract') == 'stockagent.whole_root_refresh.v1'
                and refresh.get('source_root') == 'data_taifex_public_history'
                and re.fullmatch(r'[0-9a-f]{64}', str(refresh.get('previous_manifest_sha256', '')))
                and isinstance(refresh.get('previous_snapshot_id'), str)
                and type(refresh.get('due_at_epoch')) in (int,float) and 0 < refresh['due_at_epoch'] <= now):
            return frozenset({entry['dataset']})
    return frozenset()


def _daily_service_roots(entries):
    from stockagent.data_sync.archive_schedule import service_increment_root
    return {source for entry in entries if (source := service_increment_root(entry)) is not None}


def _whole_root_refresh_schedule(repo: Path, entries: list[dict], policy: dict,
                                 datasets: dict, *, observed: float, interval: int, daily_window=None):
    """Select one unexcluded owner per registered data root, without aliases.

    Published subtrees and frozen research outputs retain their existing
    owners.  A root with ambiguous ownership is reported and not guessed.
    """
    from scripts.publish_data_releases import _source_path
    by_path = {}
    for entry in entries:
        if entry.get('excluded_subtrees') or entry.get('included_root_files'):
            continue
        by_path.setdefault(_source_path(entry).resolve(), []).append(entry)
    choices, ambiguous, closed = [], 0, 0
    for name in sorted(set(policy['roots']) | _daily_service_roots(entries)):
        matches = by_path.get((repo/name).resolve(), [])
        if len(matches) != 1:
            ambiguous += 1
            continue
        entry = matches[0]
        row = datasets.get(entry['dataset'])
        if not isinstance(row, dict):
            ambiguous += 1
            continue
        if (repo == Path('/root/stockAgent')
                and archived_root_held(entry['dataset'], name, entry)):
            closed += 1
            continue
        if entry.get('closed_source_contract'):
            # Explicitly closed historical datasets have their own fixed
            # lifecycle; they are not daily incremental sources.
            closed += 1
            continue
        if (row.get('state') not in COMMITTED_STATES | {'recovery_deferred_user_migration'}
                or not isinstance(row.get('snapshot_id'), str)
                or not re.fullmatch(r'[0-9a-f]{64}', str(row.get('manifest_sha256', '')))):
            continue
        last = row.get('freshness_completed_at_epoch')
        if type(last) not in (int, float) or not math.isfinite(last):
            last = None
            for field in ('recovery_deferred_at_utc', 'verified_at_utc', 'started_at_utc'):
                try:
                    stamp = datetime.fromisoformat(row[field].replace('Z', '+00:00')).timestamp()
                except (KeyError, ValueError, AttributeError, TypeError, OverflowError):
                    continue
                if math.isfinite(stamp):
                    last = stamp
                    break
        # Missing clocks trigger one explicit source check, never a claim that
        # an unknown source is already fresh. Future clocks wait for repair.
        if last is not None and last > observed + 300:
            ambiguous += 1
            continue
        if daily_window is not None:
            from stockagent.data_sync.archive_schedule import next_due
            due = next_due(last, observed, daily_window)
        else:
            due = observed if last is None else last + interval
        choices.append((due, entry['dataset'], name))
    return sorted(choices), ambiguous, closed


def _retired_refresh_successor(cold: Path, entry: dict, previous: dict):
    """Follow an already completed, explicitly qualified owner handoff only.

    A latest-selection handoff can have uncompared old values. It supplies a
    current exact base, never a claim that the retired history was identical.
    """
    if cold != Path('/srv/stockagent-packed') or entry.get('publish') is not True:
        return None
    from stockagent.data_sync.semantic_link_promotion import FAST_LATEST_DATASETS
    dataset = entry['dataset']
    if dataset not in FAST_LATEST_DATASETS:
        return None
    current = resolve_latest_packed(cold, dataset, require_objects=False)
    if current.manifest_sha256 == previous['manifest_sha256']:
        return None
    from stockagent.data_sync import workspace_volume
    from stockagent.data_sync.latest_repack_successor import latest_fixed_successor
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    stage = Path(config['mount_point'])/'migration/stream-source-repack-v1'/dataset/previous['manifest_sha256']
    proof = latest_fixed_successor(cold, stage, dataset, previous['manifest_sha256'], previous['snapshot_id'])
    if (proof is None or proof['manifest_sha256'] != current.manifest_sha256
            or proof['snapshot_id'] != current.manifest['snapshot_id']):
        return None
    return {'contract': 'stockagent.refresh_latest_successor_binding.v1', **proof,
            'previous_snapshot_id': previous['snapshot_id'],
            'previous_manifest_sha256': previous['manifest_sha256'],
            'historical_recovery_claimed': False}


def _exact_repack_refresh_successor(cold: Path, workspace: Path, entry: dict, previous: dict):
    """Bind an exact source-hashed physical repack, without another payload read."""
    from stockagent.data_sync import repack_generation_evidence as evidence
    dataset = entry['dataset']
    old_sha, old_id = previous['manifest_sha256'], previous['snapshot_id']
    if (re.fullmatch(r'[a-f0-9]{64}', str(old_sha)) is None or not isinstance(old_id, str)
            or previous.get('domain') != ('shared' if entry['publish'] else 'host_private')):
        raise SnapshotError('refresh original domain or identity differs')
    selected = resolve_latest_packed(cold, dataset, require_objects=False)
    if selected.manifest_sha256 == old_sha:
        return None
    manifest = selected.manifest
    if manifest.get('metadata', {}).get('physical_repack_original_manifest_sha256') != old_sha:
        return None
    return evidence.transition(cold, workspace, dataset, old_sha=old_sha, old_id=old_id,
        new_sha=selected.manifest_sha256, new_id=manifest['snapshot_id'], private=not entry['publish'],
        files=manifest['source']['files'], logical_bytes=manifest['source']['logical_bytes'], current_manifest=manifest)


def _refresh_successor(repo: Path, parent: Path, entry: dict, previous: dict):
    """Follow a verified exact physical repack or an already-qualified handoff."""
    from stockagent.data_sync import workspace_volume
    from stockagent.data_sync.dataset_version_layout import version_policy
    authority = parent if entry['publish'] else private_history_root(parent, version_policy(repo), initialize=False)
    current = resolve_latest_packed(authority, entry['dataset'], require_objects=False)
    if current.manifest_sha256 == previous.get('manifest_sha256'):
        return None
    if current.manifest.get('metadata', {}).get('physical_repack_original_manifest_sha256'):
        config = workspace_volume.configuration()
        workspace_volume.check(c=config)
        from stockagent.data_sync import repack_generation_evidence as evidence
        return evidence.chain(authority, Path(config['mount_point']), entry['dataset'], previous,
                              private=not entry['publish'], current=current)
    return _retired_refresh_successor(parent, entry, previous)


def _rebind_refresh_base(repo: Path, parent: Path, entry: dict, row: dict) -> bool:
    """Advance only a queued refresh's original, fully evidenced encoding base."""
    refresh = row.get('freshness_refresh') or {}
    if not refresh or 'snapshot_id' in row:
        return False
    prior = {'domain': row['domain'], 'snapshot_id': refresh['previous_snapshot_id'],
             'manifest_sha256': refresh['previous_manifest_sha256']}
    try:
        rebound = _refresh_successor(repo, parent, entry, prior)
    except (SnapshotError, OSError, ValueError, KeyError):
        return False  # Preserve the original binding; publication reports its actual blocker.
    if rebound is None:
        return False
    history = refresh.setdefault('base_rebindings', [])
    initial = int(not history and bool(refresh.get('base_rebinding')))
    if not isinstance(history, list) or len(history)+initial+1 > 32:
        raise SnapshotError('refresh base rebinding history exceeds bound')
    if not history and refresh.get('base_rebinding'):
        history.append(refresh['base_rebinding'])
    history.append(rebound)
    refresh.update(previous_snapshot_id=rebound['snapshot_id'],
        previous_manifest_sha256=rebound['manifest_sha256'], base_rebinding=rebound)
    return True


def _missing_snapshot_id(row: dict) -> str | None:
    missing = row.get('missing_committed_manifest')
    if not isinstance(missing, str) or missing != row.get('snapshot_id'):
        return None
    try:
        return validate_slug(missing, 'missing committed snapshot')
    except SnapshotError:
        return None


def _resume_rebound_catalog(row: dict) -> None:
    """Queue encoded acceptance and preserve the obsolete attempt as history."""
    if row.get('error'):
        row['last_failure'] = {key: row[key] for key in
            ('error', 'error_type', 'attempts', 'attempt_id', 'started_at_utc') if key in row}
    for key in ('error', 'error_type', 'missing_committed_manifest'):
        row.pop(key, None)
    row.update(state='waiting_retry', retry_at_unix=0)


def _rebind_missing_catalog_manifest(repo: Path, parent: Path, entry: dict, row: dict, *, waiver_args=None) -> bool:
    """Continue acceptance for an exact repack or a separately closed old binding."""
    publication = row.get('publication') or {}
    missing = _missing_snapshot_id(row)
    if (publication.get('state') != 'fixed_committed_catalog_release'
            or row.get('freshness_refresh') or not entry['publish']
            or missing is None
            or os.path.lexists(parent/'manifests'/entry['dataset']/(missing+'.json'))):
        return False
    try:
        proof = _refresh_successor(repo, parent, entry, row)
        if proof is not None and proof.get('contract') in {
                'stockagent.refresh_exact_repack_binding.v1',
                'stockagent.refresh_exact_repack_chain_binding.v1'}:
            selected = resolve_packed_snapshot_id(parent, entry['dataset'], proof['snapshot_id'])
            if (proof['previous_snapshot_id'] == row['snapshot_id']
                    and proof['previous_manifest_sha256'] == row['manifest_sha256']
                    and selected.manifest_sha256 == proof['manifest_sha256']
                    and selected.manifest['schema_version'] in _expected_packed_schemas(entry)
                    and selected.manifest['metadata'].get('catalog_entry_sha256') == publication.get('catalog_entry_sha256')):
                row.update(snapshot_id=proof['snapshot_id'], manifest_sha256=proof['manifest_sha256'],
                           publication={**publication, 'exact_repack_successor': proof}, retry_at_unix=0)
                return True
    except (SnapshotError, OSError, ValueError, KeyError):
        pass
    if waiver_args is None or parent != Path('/srv/stockagent-packed'):
        return False
    from stockagent.data_sync.superseded_repack_history import catalog_retirement_proof

    try:
        retired = catalog_retirement_proof(parent, _repack_evidence_workspace(), entry['dataset'],
                                           missing, row['manifest_sha256'])
        selected = _committed_catalog_release(entry, waiver_args, parent) if retired else None
        if selected is None or selected.manifest_sha256 == row['manifest_sha256']:
            return False
    except (SnapshotError, OSError, ValueError, KeyError):
        return False
    row.update(snapshot_id=selected.manifest['snapshot_id'], manifest_sha256=selected.manifest_sha256,
               source_files=selected.manifest['source']['files'],
               logical_bytes=selected.manifest['source']['logical_bytes'],
               publication={**publication, 'catalog_entry_sha256': selected.manifest['metadata']['catalog_entry_sha256'],
                            'retired_catalog_history': retired}, retry_at_unix=0)
    return True


def _arm_whole_root_refresh(directory: Path, result: dict, choice, *, observed: float, successor=None):
    """Save the prior fixed binding before scheduling a fresh source read."""
    due, dataset, root_name = choice
    previous = result['datasets'][dataset]
    record = {'contract': 'stockagent.whole_root_refresh_previous.v1',
              'dataset': dataset, 'source_root': root_name, 'previous': previous}
    digest = _identity(record)
    path = directory/'freshness-history'/dataset/(digest+'.json')
    if path.exists() or path.is_symlink():
        if path.is_symlink() or json.loads(path.read_bytes()) != record:
            raise SnapshotError('prior root refresh evidence changed or was redirected')
    else:
        atomic_write_json(path, record)
    base_id = successor['snapshot_id'] if successor is not None else previous['snapshot_id']
    base_sha = successor['manifest_sha256'] if successor is not None else previous['manifest_sha256']
    result['datasets'][dataset] = {
        'state': 'pending', 'attempts': 0, 'domain': previous['domain'], 'source': previous['source'],
        'freshness_refresh': {'contract': 'stockagent.whole_root_refresh.v1',
                              'previous_snapshot_id': base_id,
                              'previous_manifest_sha256': base_sha,
                              'previous_receipt': str(path), 'source_root': root_name,
                              'due_at_epoch': due, 'requested_at_epoch': observed,
                              **({'base_rebinding': successor} if successor is not None else {}),
                              'source_freshness_checked': False}}




def _accept_deferred_refresh_base(directory, cold, entry, row, request):
    """Accept an already-published baseline without starting a new source scan."""
    dataset = entry['dataset']
    record = _refresh_previous_record(directory, dataset, row)
    if record is None or record[1].get('state') != 'recovery_deferred_user_migration':
        return False
    path, previous = record
    receipt = path.with_suffix('.migration-commit.json')
    if os.path.lexists(receipt):
        return False  # Immutable predecessor acceptance, already recorded.
    snapshot, digest = previous.get('snapshot_id'), previous.get('manifest_sha256')
    if not isinstance(snapshot, str) or not re.fullmatch('[a-f0-9]{64}', str(digest)):
        return False
    from stockagent.data_sync.packed_snapshots import _try_publication_lock

    with _try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock', shared=True):
        try:
            selected = resolve_packed_snapshot_id(cold, dataset, snapshot, require_objects=False)
            if selected.manifest_sha256 != digest:
                raise SnapshotError('historical refresh base differs from its immutable receipt')
            _accept_migration_commit(cold, selected, receipt, request)
        except FileNotFoundError:
            from stockagent.data_sync import repack_generation_evidence, workspace_volume

            refresh = row['freshness_refresh']
            rebound = refresh.get('base_rebinding')
            if not isinstance(rebound, dict) or rebound.get('contract') not in {
                    'stockagent.refresh_exact_repack_binding.v1', 'stockagent.refresh_exact_repack_chain_binding.v1'}:
                raise
            config = workspace_volume.configuration()
            workspace_volume.check(c=config)
            selected = resolve_packed_snapshot_id(cold, dataset, refresh['previous_snapshot_id'],
                                                  require_objects=False)
            if selected.manifest_sha256 != refresh['previous_manifest_sha256']:
                raise SnapshotError('fixed refresh successor no longer matches its journal')
            proof = repack_generation_evidence.chain(cold, Path(config['mount_point']), dataset, previous,
                private=not entry['publish'], current=selected)
            if proof is None:
                raise SnapshotError('fixed refresh successor has no exact generation provenance')
            _accept_migration_commit(cold, selected, receipt, request, refresh_predecessor=proof)
    return True


def _source_link_observation(source: Path, relative: str) -> dict | None:
    """Bounded metadata for one known bad link; never follow its target."""
    from stockagent.data_sync.desync_snapshots import _safe_relative_path
    try:
        relative_path = _safe_relative_path(relative, 'blocked source link')
        source = source.absolute()
        path = source / relative_path
        if source.resolve() != source or path.parent.resolve() != path.parent:
            return None
        try:
            info = path.lstat()
        except FileNotFoundError:
            return {'state': 'absent'}
        return {'state': 'present', 'signature': [info.st_dev, info.st_ino, info.st_mode,
                info.st_size, info.st_mtime_ns, info.st_ctime_ns],
                'target': os.readlink(path) if stat.S_ISLNK(info.st_mode) else None}
    except (OSError, TypeError, ValueError, SnapshotError):
        return None


def _source_cold_minimum(cold: Path) -> int:
    # Match the canonical native writer, not the unrelated E workspace reserve.
    if Path(cold).absolute() != Path('/srv/stockagent-packed'):
        return 64 * 1024**2
    from stockagent.data_sync.archive_schedule import return_capacity_turn
    _, returning = return_capacity_turn(time.time())
    return 32*1024**3 + returning


@contextmanager
def _publication_writer_turn(lock, encoded_bytes, progress, stopped, wait_seconds, *, keep_queue=False):
    """Acquire only the actual physical writer, with a bounded kernel wait."""
    from stockagent.data_sync import packed_snapshots
    from stockagent.data_sync.cold_tiers import ColdTierOwnerBusy

    # The source still holds its dataset lease. Bound this secondary wait even
    # if another owner is stalled or needs one of the source's higher locks.
    deadline = time.monotonic() + wait_seconds
    with ExitStack() as writer:
        while True:
            if stopped is not None and stopped():
                raise InterruptedError('source publication yielded to the original worker shutdown')
            try:
                writer.enter_context(packed_snapshots._try_publication_lock(lock))
            except PackedPublicationBusy as busy:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or busy.lock_path != lock or busy.lock_identity is None:
                    if busy.lock_path == lock and busy.lock_identity is not None:
                        busy.encoded_bytes = encoded_bytes
                    raise
                def heartbeat():
                    if stopped is not None and stopped():
                        raise InterruptedError('original source owner cancelled its queued D writer')
                    if progress is not None:
                        progress({'stage': 'waiting_D_publication_turn', 'acceptance': False,
                                  'batch_D_encoded_bytes': encoded_bytes, 'batch_E_growth_bytes': 0})
                heartbeat()
                with ExitStack() as candidate:
                    waiter = ColdTierOwnerBusy(lock.name, lock, busy.lock_identity)
                    grant = (waiter.acquire_after_wait(remaining,heartbeat=heartbeat) if keep_queue
                             else waiter.acquire_after_wait(min(5,remaining)))
                    acquired = candidate.enter_context(grant)
                    if acquired:
                        writer.enter_context(candidate.pop_all())
                        break
            else:
                break
        if stopped is not None and stopped():
            raise InterruptedError('source publication yielded to the original worker shutdown')
        yield


def _source_seal_relief_progress(dataset, rounded, since):
    """Latest actual allocation credit while the D owner is funding this sealed wave."""
    from stockagent.data_sync import archive_capacity_recovery as recovery, packed_object_placement as placement

    try:
        record = placement.regular_document(recovery.STATE/'return-capacity.json', limit=65536)
    except (OSError, ValueError, SnapshotError):
        return None
    now = time.time()
    observed = record.get('observed_at_epoch')
    if (record.get('contract') != recovery.CONTRACT or record.get('D_source_dataset') != dataset
            or record.get('D_source_wave_bytes') != rounded or type(observed) not in (float, int)
            or not 0 <= now-observed <= 75 or not isinstance(record.get('stage_samples'), list)):
        return None
    return max((row['finished_epoch'] for row in record['stage_samples'] if isinstance(row, dict)
                and type(row.get('saved')) is int and row['saved'] >= min(8*1024**2, rounded)
                and type(row.get('finished_epoch')) in (float, int)
                and since < row['finished_epoch'] <= observed), default=None)


@contextmanager
def _publication_write_admission(encoded_bytes, *, progress=None, stopped=None, wait_seconds=60,
                                 capacity_wait_seconds=0, preserve_work_seconds=0, wake_capacity=None, dataset=None):
    """Give D relief a turn without discarding this cohort's routed inventory."""
    from stockagent.data_sync import workspace_volume

    cold = Path('/srv/stockagent-packed')
    lock = workspace_volume.path('migration')/'cold-install-write-owner.lock'
    rounded = (encoded_bytes + 65535) // 65536 * 65536
    deadline = maximum_deadline = best_headroom = None
    last_credit = None
    while True:
        with _publication_writer_turn(lock,encoded_bytes,progress,stopped,max(wait_seconds,preserve_work_seconds),
                                      keep_queue=preserve_work_seconds > 0):
            available = shutil.disk_usage(cold).free
            reserve = _source_cold_minimum(cold)
            if available >= reserve + rounded:
                yield reserve
                return
        # The catalog turn and physical writer are both available to the
        # maintenance owner here. Keep the source lease and sealed E object.
        now = time.monotonic()
        first_wait = deadline is None
        if first_wait:
            deadline = now + capacity_wait_seconds
            maximum_deadline = now + max(capacity_wait_seconds,preserve_work_seconds)
            best_headroom = available-reserve
            last_credit = time.time()
        elif available-reserve >= best_headroom + min(8*1024**2,rounded):
            # Extend a productive capacity wait, bounded by the actual work
            # already invested in this cohort. Oscillations earn no extra time.
            best_headroom = available-reserve
            deadline = min(maximum_deadline,now+capacity_wait_seconds)
        if dataset and rounded and capacity_wait_seconds and deadline <= now < maximum_deadline:
            # A second live writer can consume newly freed bytes before this
            # poll. Only new, measured credits can extend the existing budget.
            credit = _source_seal_relief_progress(dataset, rounded, last_credit)
            if credit is not None:
                last_credit = credit
                deadline = min(maximum_deadline, now+capacity_wait_seconds)
        if now >= deadline:
            raise _PublicationObjectCapacity(encoded_bytes, available, reserve)
        if progress is not None:
            progress({'stage': 'waiting_D_source_capacity', 'acceptance': False,
                      'batch_D_encoded_bytes': encoded_bytes, 'batch_E_growth_bytes': 0,
                      'D_reserve_bytes': reserve, 'D_available_bytes': available})
        if first_wait and wake_capacity is not None:
            wake_capacity()
        time.sleep(min(5, deadline-now))


def _release_installed_D_budget(directory: Path, parent: Path, entry: dict, row: dict) -> bool:
    """Reconcile a cross-queue seal before reserving space for the same bytes again."""
    from stockagent.data_sync.archive_schedule import RESUMABLE_SOURCE_PUBLICATIONS
    from stockagent.data_sync.packing_checkpoint import installed_catalog_seal

    size, dataset = row.get('pending_D_object_bytes'), entry['dataset']
    expected = row.get('pending_D_object_sha256')
    legacy_writer_wait = (row.get('error_type') == 'PackedPublicationBusy'
                          and row.get('error') == 'publication owner busy: cold-install-write-owner.lock'
                          and not expected)
    if (parent != Path('/srv/stockagent-packed')
            or (not expected and (entry['publish'] or dataset not in RESUMABLE_SOURCE_PUBLICATIONS))
            or row['state'] != 'waiting_retry' or 'snapshot_id' in row
            or not legacy_writer_wait and (type(size) is not int or size <= 0)):
        return False
    attempt = row.get('attempt_id')
    authority = parent if entry['publish'] else parent/PRIVATE_RELATIVE
    installed = installed_catalog_seal(directory,authority,dataset,attempt,
        None if legacy_writer_wait else size, **({'expected_sha256':expected} if expected else {}))
    if (installed is None or row.get('pending_D_object_sha256',installed['encoded_sha256']) != installed['encoded_sha256']
            or size is None and row.get('installed_D_seal') == installed):
        return False
    if legacy_writer_wait and size is not None and size != installed['bytes']:
        row['superseded_D_reservation'] = {'bytes':size,'sealed_attempt_id':attempt,'sealed_bytes':installed['bytes']}
    row['installed_D_seal'] = installed
    # Retire only a measured wait for the exact digest just authenticated.
    # Original failed-attempt receipts stay immutable. Other waits remain.
    wait = row.get('capacity_wait')
    if (isinstance(wait, dict) and wait.get('contract') == 'source_publication_capacity_v2'
            and expected and expected == installed['encoded_sha256']
            and type(size) is int and size == installed['bytes'] == wait.get('pending_D_object_bytes')):
        row.pop('capacity_wait')
    row.pop('pending_D_object_bytes',None)
    row.pop('pending_D_object_sha256',None)
    row['retry_at_unix'] = 0
    if dataset == 'finmind-free' and 'E_metadata_ram_admission' not in row:
        # An older owner might have discarded the memory plan when the E
        # payload wait cleared. Recover it only from this finished attempt.
        from stockagent.data_sync.packed_member_stream import read_stable_bytes
        try:
            path = directory/'attempts'/dataset/(attempt+'.json')
            failed = json.loads(read_stable_bytes(path, maximum=256*1024))
            plan = failed.get('E_metadata_ram_admission')
            if (failed.get('attempt_id') == attempt and failed.get('state') == 'waiting_retry'
                    and failed.get('pending_D_object_bytes') == size and failed.get('finished_at_utc')
                    and isinstance(plan, dict) and all(type(plan.get(key)) is int and plan[key] > 0
                        for key in ('minimum_free_bytes', 'requested_growth_bytes'))):
                row['E_metadata_ram_admission'] = plan
        except (OSError, SnapshotError, ValueError, AttributeError):
            pass
    return True


def _reconcile_public_install_before_selection(directory, parent, entries, rows, args, *,
                                                restore_waiver, refresh_allowed, now):
    """Retire one proven public reservation under the operation owner, without dispatch."""
    from stockagent.data_sync.archive_schedule import RESUMABLE_SOURCE_PUBLICATIONS

    if (not restore_waiver or directory.parent != MIGRATION_OPERATIONS
            or parent != Path('/srv/stockagent-packed') or not refresh_allowed
            or getattr(args, 'committed_recovery_only', False)
            or getattr(args, 'allowed_unchanged_pending_datasets', None) is not None):
        return False
    # Limit the fast path to the enrolled public refresh. Private seal reconciliation
    # can change scheduling lanes and must stay in the per-source admission path.
    row = rows.get('binance') or {}
    if archived_refresh_held('binance', row):
        return False
    retry = row.get('retry_at_unix')
    size = row.get('pending_D_object_bytes')
    refresh = row.get('freshness_refresh')
    if ('binance' in RESUMABLE_SOURCE_PUBLICATIONS or row.get('state') != 'waiting_retry'
            or row.get('domain') != 'shared' or 'snapshot_id' in row
            or row.get('error_type') != '_PublicationObjectCapacity'
            or not isinstance(refresh, dict) or refresh.get('source_root') != 'data_binance'
            or refresh.get('contract') != 'stockagent.whole_root_refresh.v1'
            or type(retry) not in (int, float) or not 0 <= retry <= now
            or type(size) is not int or not 0 < size < 2**62
            or not isinstance(row.get('pending_D_object_sha256'), str)
            or not re.fullmatch('[a-f0-9]{64}', row['pending_D_object_sha256'])
            or not isinstance(row.get('attempt_id'), str)
            or not re.fullmatch('[a-f0-9]{32}', row['attempt_id'])):
        return False
    entry = next((item for item in entries if item['dataset'] == 'binance'), None)
    if not entry or entry.get('publish') is not True or entry.get('source') != 'data_binance':
        return False
    try:
        if (shutil.disk_usage(parent).free < _source_cold_minimum(parent)
                or not _release_installed_D_budget(directory, parent, entry, row)):
            return False
    except OSError:
        # A failed optional observation cannot block unrelated source admissions.
        return False
    row.pop('prepared_catalog_install_turn', None)
    return True


def _yield_to_prepared_catalog_seal(directory: Path, parent: Path, entry: dict, row: dict, *, now=None):
    """Give a funded, already-encoded object one bounded install turn."""
    if parent != Path('/srv/stockagent-packed') or row.get('state') != 'waiting_retry' or 'snapshot_id' in row:
        return False
    size, digest, attempt = (row.get('pending_D_object_bytes'), row.get('pending_D_object_sha256'),
                             row.get('attempt_id'))
    if (type(size) is not int or not 0 < size < 2**62 or not isinstance(digest, str)
            or not re.fullmatch('[a-f0-9]{64}', digest) or not isinstance(attempt, str)
            or not re.fullmatch('[a-f0-9]{32}', attempt)):
        return False
    from stockagent.data_sync.archive_capacity_recovery import wake_consumer
    from stockagent.data_sync.packed_object_placement import regular_document
    from stockagent.data_sync.packing_checkpoint import CATALOG_SEAL_CONTRACT

    try:
        receipt = regular_document(directory/'sealed-installs'/(entry['dataset']+'.json'), limit=128*1024)
    except (OSError, SnapshotError, ValueError):
        return False
    if (receipt.get('contract') != CATALOG_SEAL_CONTRACT or receipt.get('dataset') != entry['dataset']
            or receipt.get('attempt_id') != attempt or receipt.get('total_bytes') != size
            or receipt.get('expected_encoded_sha256') != digest
            or receipt.get('state') not in ('waiting', 'installing', 'verifying')
            or receipt.get('reason') not in (None, 'physical_capacity', 'owner_busy')):
        return False
    now = time.time() if now is None else now
    turn = row.get('prepared_catalog_install_turn')
    if not isinstance(turn, dict) or turn.get('attempt_id') != attempt:
        rounded = (size + 65535) // 65536 * 65536
        if shutil.disk_usage(parent).free < _source_cold_minimum(parent) + rounded:
            return False
        turn = {'attempt_id': attempt, 'until_epoch': now+180}
        row['prepared_catalog_install_turn'] = turn
        wake_consumer('stockagent-prepared-stream-install.service')
    until = turn.get('until_epoch')
    if type(until) not in (int, float) or not now < until <= now+180:
        return False
    row['retry_at_unix'] = min(until, now+15)
    return True


def _unissued_us_history(entry, row):
    """A known, private, never-issued source has no work until its first local page."""
    from scripts.publish_data_releases import _source_path

    if (entry.get('dataset') != 'us-shioaji-history' or entry.get('source') != 'data_us_shioaji/parts'
            or entry.get('publish') is not False or entry.get('role') != 'training-and-source-audit'
            or row.get('state') != 'waiting_source_owner' or row.get('domain') != 'host_private'
            or any(key in row for key in ('snapshot_id', 'manifest_sha256', 'freshness_refresh',
                                          'migration_commit_receipt', 'installed_D_seal'))):
        return False
    publication = row.get('publication') or {}
    status = publication.get('source_status') or {}
    source = _source_path(entry)
    if (publication.get('state') != 'waiting_source_directory' or row.get('source') != str(source)
            or status.get('dataset') != entry['dataset'] or status.get('source') != str(source)
            or status.get('source_exists') is not False or status.get('publish') is not False
            or status.get('active_blockers') != [] or status.get('latest_cold_freshness') is not None):
        return False
    try:
        if not stat.S_ISDIR(source.lstat().st_mode):
            return False
        with os.scandir(source) as pages:
            return next(pages, None) is None
    except FileNotFoundError:
        return True
    except OSError:
        return False  # Retain normal source errors and admission checks.


def _missing_source_wait(entry, row, *, now, retry_seconds):
    """Poll a never-seen root cheaply and start normally as soon as the collector creates it."""
    from scripts.publish_data_releases import _source_path

    if row.get('state') != 'waiting_source_owner' or row.get('snapshot_id') or row.get('freshness_refresh'):
        return False
    publication = row.get('publication') or {}
    status = publication.get('source_status') or {}
    source = _source_path(entry)
    if (status.get('dataset') != entry['dataset'] or status.get('source') != str(source)
            or status.get('source_exists') is not False or status.get('active_blockers')
            or status.get('latest_cold_freshness') is not None):
        return False
    try:
        source.lstat()
    except FileNotFoundError:
        if publication.get('state') != 'waiting_source_directory' or row.get('retry_at_unix', 0) <= now:
            publication.update(state='waiting_source_directory', last_path_check_epoch=now)
            row['retry_at_unix'] = now + max(1, retry_seconds)
        return True
    if publication.get('state') == 'waiting_source_directory':
        row['retry_at_unix'] = 0
    return False


def _reauthenticated_finmind_anchor(workspace: Path) -> str | None:
    """Recognize an exact retained scope which makes the historical RAM failure stale."""
    from stockagent.data_sync.finmind_history_reader import MOUNT_PROOF, STATE
    from stockagent.data_sync.packed_object_placement import regular_document

    root = workspace/'migration'/STATE
    try:
        recovery = regular_document(root/'reader-index-recovery.json', limit=16*1024)
        source = regular_document(root/'progress.json', limit=64*1024)
    except (OSError, ValueError, SnapshotError):
        return None
    anchor = source.get('manifest_sha256')
    if (source.get('contract') == STATE and source.get('independent_full_recovery_verified') is True
            and source.get('phase') == 'waiting_reader_cutover' and isinstance(anchor, str)
            and re.fullmatch('[a-f0-9]{64}', anchor) and isinstance(source.get('snapshot_id'), str)
            and recovery.get('contract') == MOUNT_PROOF+'.progress' and recovery.get('state') == 'verified'
            and recovery.get('manifest_sha256') == anchor and recovery.get('snapshot_id') == source['snapshot_id']):
        return anchor
    return None


def _retry_dense_previous(row):
    """Consume only a failed v3 previous-index attempt. Never override later limits."""
    failure = row.get('last_failure') or {}
    return (row.get('volatile_metadata_limit_reached') is True
            and row.get('volatile_metadata_allocation_version') == 3
            and failure.get('error_phase') == 'loading_previous_inventory'
            and failure.get('error_site') == 'extend'
            and failure.get('sqlite_error_code') == sqlite3.SQLITE_FULL
            and failure.get('error_type') == 'OperationalError'
            and 'E_capacity_wait' not in row and 'E_metadata_ram_admission' not in row)


def _admit_dense_previous(row):
    """Use an old v3 failure once, only inside an already admitted publication."""
    if ('snapshot_id' in row or row.get('volatile_metadata_allocation_version') != 3
            or row.get('volatile_metadata_handoff') is not None):
        return None
    # An intervening disk census may stop before the in-memory path is used.
    # Capture this origin before replacing last_failure with that newer result.
    for failure in (row, row.get('last_failure')):
        if (isinstance(failure, dict) and _retry_dense_previous({**row, 'last_failure': failure})
                and isinstance(failure.get('attempt_id'), str)
                and re.fullmatch('[a-f0-9]{32}', failure['attempt_id'])):
            break
    else:
        return None
    from stockagent.data_sync.packed_snapshots import FINMIND_CENSUS_RAM_BYTES, _finmind_retained_stage
    from stockagent.data_sync.packed_metadata import volatile_growth_bytes
    try:
        growth = volatile_growth_bytes()
        if growth < FINMIND_CENSUS_RAM_BYTES or _finmind_retained_stage() is None:
            return None
    except (OSError, ValueError):
        return None
    return {'from_version':3, 'to_version':4, 'origin':failure['attempt_id'], 'growth_bytes':growth}


def _source_precondition_wait(entry: dict, row: dict, datasets: dict, *, retry_seconds: float,
                              cold: Path | None = None, recovery_pause_path=None, publication_dir=None,
                              allow_encoded_preparation=False) -> bool:
    """Wait on observable conditions without spending another publication attempt.

    Fixed committed releases must finish their own recovery first. Every real
    retry still uses the original publisher and complete reconstruction gates.
    """
    if 'snapshot_id' in row:
        return False
    scratch_scope = _historical_scratch_scope(entry['dataset'], row, cold)
    workspace_wait = row.get('E_capacity_wait')
    if workspace_wait and cold == Path('/srv/stockagent-packed'):
        from stockagent.data_sync.completed_forward_capacity import CONTROL_HEADROOM_BYTES, capacity_status
        from stockagent.data_sync.workspace_volume import (
            CAPACITY_LEASE_DIRECTORY, catalog_write_reserve, configuration, scratch_write_reserve,
        )

        config = configuration()
        workspace = Path(config['mount_point'])
        physical = Path('/mnt/e')
        if not workspace.is_mount() or not physical.is_mount() or physical.is_symlink():
            row['retry_at_unix'] = time.time() + retry_seconds
            return True
        control = workspace / CAPACITY_LEASE_DIRECTORY
        try:
            reserved = capacity_status(control, timeout_seconds=0.25)['reserved_growth_bytes']
        except (OSError, SnapshotError):
            row['retry_at_unix'] = time.time() + retry_seconds
            return True
        available = min(shutil.disk_usage(workspace).free, shutil.disk_usage(physical).free)
        growth = workspace_wait['requested_growth_bytes'] + reserved
        normal_reserve = catalog_write_reserve(config)
        scratch_reserve = scratch_write_reserve(config, migration=scratch_scope)
        workspace_wait['minimum_free_bytes'] = (scratch_reserve if scratch_reserve < normal_reserve else
            max(workspace_wait['minimum_free_bytes'], normal_reserve))
        required = workspace_wait['minimum_free_bytes'] + growth
        phase = workspace_wait.get('workspace_phase')
        if (entry['dataset'] == 'local-openbb' and phase is None and publication_dir is not None
                and available < required and not row.get('native_page_admission_attempted')):
            estimate = _pending_native_growth(publication_dir.parent, row, workspace)
            if estimate and available >= workspace_wait['minimum_free_bytes'] + reserved + estimate + CONTROL_HEADROOM_BYTES:
                # One transition from an old percentage estimate. A failed native
                # reservation reports the actual pinned growth for later turns.
                row['native_page_admission_attempted'] = True
                required = workspace_wait['minimum_free_bytes'] + reserved + estimate + CONTROL_HEADROOM_BYTES
        legacy_ram_probe = (entry['dataset'] == 'finmind-free' and phase is None
                            and row.get('error_type') == 'CapacityDeferred'
                            and isinstance(row.get('installed_D_seal'), dict)
                            and not row.get('legacy_workspace_ram_probed')
                            and workspace_wait['minimum_free_bytes'] + reserved <= available < required)
        metadata_wait = (row.get('error_type') == 'MetadataWorkspaceCapacity'
                         or row.get('volatile_metadata_limit_reached')
                         or phase == 'reading_source_census_checkpoint')
        staging_lookup = (row.get('error_type') == 'WorkspaceHeadroom'
                          and workspace_wait['requested_growth_bytes'] == 0
                          and isinstance(row.get('E_metadata_ram_admission'), dict))
        ram_admission = workspace_wait if metadata_wait or legacy_ram_probe else row.get('E_metadata_ram_admission')
        use_ram = False
        reauthenticated_anchor = None
        if (entry['dataset'] == 'finmind-free' and isinstance(ram_admission, dict)
                and (phase == 'reading_source_census_checkpoint'
                     or available >= workspace_wait['minimum_free_bytes'] + reserved)):
            from stockagent.data_sync.packed_snapshots import (
                FINMIND_METADATA_ALLOCATION_VERSION, FINMIND_METADATA_RAM_BYTES,
                FINMIND_RETAINED_SPOOL_ALLOCATION_VERSION, _finmind_retained_stage, finmind_metadata_ram_ready,
            )

            exhausted_budget = row.get('volatile_metadata_exhausted_bytes', 18 * 1024**3)
            can_retry_ram = (not row.get('volatile_metadata_limit_reached')
                             or type(exhausted_budget) is int and exhausted_budget < FINMIND_METADATA_RAM_BYTES)
            allocation_version = row.get('volatile_metadata_allocation_version', 1)
            if not can_retry_ram and type(allocation_version) is int and (
                    (phase == 'reading_source_census_checkpoint'
                     and allocation_version < FINMIND_RETAINED_SPOOL_ALLOCATION_VERSION)
                    or (row.get('error_phase') == 'loading_sealed_pack_hints'
                        and row.get('sqlite_error_code') == sqlite3.SQLITE_FULL
                        and allocation_version < FINMIND_METADATA_ALLOCATION_VERSION)):
                # Old failures belong to a different scratch layout. Retry the
                # same sealed inputs once under the new placement and limits.
                can_retry_ram = _finmind_retained_stage() is not None
            if not can_retry_ram and metadata_wait and available >= workspace_wait['minimum_free_bytes'] + reserved:
                anchor = _reauthenticated_finmind_anchor(workspace)
                if anchor is not None and anchor != row.get('volatile_metadata_retry_anchor'):
                    # The writer still authenticates this anchor and the census
                    # under its own locks. This earns one new RAM attempt.
                    can_retry_ram = _finmind_retained_stage() is not None
                    if can_retry_ram:
                        reauthenticated_anchor = anchor
            use_ram = can_retry_ram and finmind_metadata_ram_ready()
        elif (entry['dataset'] == 'local-bybit' and metadata_wait and not row.get('bybit_metadata_ram_exhausted')
              and available >= workspace_wait['minimum_free_bytes'] + reserved):
            from stockagent.data_sync.packed_snapshots import bybit_metadata_ram_ready

            use_ram = bybit_metadata_ram_ready()
        elif isinstance(ram_admission, dict) and not row.get('volatile_metadata_limit_reached'):
            from stockagent.data_sync.packed_snapshots import local_migration_metadata_ram_ready

            use_ram = local_migration_metadata_ram_ready(entry['dataset'])
        can_encode_in_ram = False
        if available < required and phase in {None, 'committing_complete_inventory', 'packing_changed_small_files'}:
            from stockagent.data_sync.packed_snapshots import (
                _encoded_inventory_stage, VOLATILE_PRIVATE_PACK_ROOTS, VOLATILE_SOURCE_PACK_BYTES,
            )
            from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage

            if (phase is None and publication_dir is not None
                    and entry['dataset'] in VOLATILE_PRIVATE_PACK_ROOTS and row.get('attempt_id')
                    and row.get('error_type') == 'CapacityDeferred'):
                from stockagent.data_sync.packed_object_placement import regular_document

                try:
                    event = regular_document(publication_dir/f"{entry['dataset']}.json")
                except (OSError, ValueError, SnapshotError):
                    event = {}
                if (event.get('dataset') == entry['dataset'] and event.get('attempt_id') == row['attempt_id']
                        and event.get('acceptance') is False and event.get('stage') == 'packing_changed_small_files'):
                    phase = workspace_wait['workspace_phase'] = event['stage']
            if phase == 'committing_complete_inventory':
                can_encode_in_ram = _encoded_inventory_stage() is not None
            elif (phase == 'packing_changed_small_files' and entry['dataset'] in VOLATILE_PRIVATE_PACK_ROOTS
                    and 0 < workspace_wait['requested_growth_bytes']
                    <= _source_workspace_growth(VOLATILE_SOURCE_PACK_BYTES) + CONTROL_HEADROOM_BYTES):
                # The retry can read E and encode in RAM. Any later allocation
                # on E must still obtain its own normal capacity lease.
                can_encode_in_ram = tmpfs_stage(VOLATILE_SOURCE_PACK_BYTES) is not None
        if available < required and not ((metadata_wait or legacy_ram_probe or staging_lookup) and use_ram
                                         or can_encode_in_ram):
            workspace_wait.update(available_bytes=available, reserved_and_requested_growth_bytes=growth,
                                  observed_at_utc=_now())
            row['retry_at_unix'] = time.time() + retry_seconds
            return True
        if use_ram:
            row['E_metadata_ram_admission'] = ram_admission
            if reauthenticated_anchor is not None:
                row['volatile_metadata_retry_anchor'] = reauthenticated_anchor
            if legacy_ram_probe:
                # Old receipts did not identify which stage requested space.
                # Reclassify once after a proved install and keep every real
                # payload write behind its original E admission.
                row['legacy_workspace_ram_probed'] = True
            row.pop('volatile_metadata_limit_reached', None)
            row.pop('volatile_metadata_exhausted_bytes', None)
            row.pop('volatile_metadata_allocation_version', None)
        else:
            row.pop('E_metadata_ram_admission', None)
        row.pop('E_capacity_wait', None)
        row['retry_at_unix'] = 0
    if cold is not None:
        # A bounded physical preflight prevents repeating a multi-million-file
        # census while no new pack can be installed. This is a write admission,
        # not a recovery proof, reservation or guarantee the whole source fits.
        available = shutil.disk_usage(cold).free
        # The canonical D immutable writer refuses new payloads below this
        # physical floor. Do not rescan millions of source files only to hit
        # that same admission failure after the census. Non-D fixtures and
        # portable authorities retain their original small metadata floor.
        minimum = _source_cold_minimum(cold)
        from stockagent.data_sync.archive_schedule import SOURCE_PUBLICATION_RUNWAY, source_write_budget
        measured = row.get('pending_D_object_bytes')
        scoped = cold == Path('/srv/stockagent-packed') and (
            entry['dataset'] in SOURCE_PUBLICATION_RUNWAY or type(measured) is int and measured > 0)
        # A resumable historical attempt can seal on E before a guessed D
        # wave fits. Preserve exact object requirements on retries, and the
        # D writer still admits each encoded allocation independently.
        preparing = allow_encoded_preparation and scratch_scope and measured is None
        planned = source_write_budget(entry['dataset'], measured) if scoped and not preparing else 0
        required = minimum + planned
        if available < required:
            row.update(state='waiting_retry', retry_at_unix=time.time() + retry_seconds,
                capacity_wait={'contract': 'source_publication_capacity_v2' if scoped else 'source_publication_capacity_v1',
                    'available_bytes': available, 'minimum_write_headroom_bytes': required,
                    **({'D_reserve_bytes':minimum,'planned_write_bytes':planned,
                        'pending_D_object_bytes':measured} if scoped else {}),
                    'observed_at_utc': _now()})
            return True
        if row.pop('capacity_wait', None) is not None:
            row['retry_at_unix'] = 0
    if entry['dataset'] == 'local-tw-futures' and 'local-tw-index-futures' in datasets:
        dependency = datasets['local-tw-index-futures']
        deferred = (dependency.get('state') == 'recovery_deferred_user_migration'
                    and isinstance(dependency.get('snapshot_id'), str) and bool(dependency['snapshot_id'])
                    and re.fullmatch('[a-f0-9]{64}', str(dependency.get('manifest_sha256'))) is not None
                    and _recovery_paused(recovery_pause_path))
        predecessor = None
        if dependency['state'] not in COMMITTED_STATES and not deferred and publication_dir is not None:
            from stockagent.data_sync.private_source_links import refreshing_interface_predecessor
            predecessor = refreshing_interface_predecessor(publication_dir.parent, dependency)
        if (dependency['state'] not in COMMITTED_STATES and not deferred
                and (predecessor is None or predecessor['manifest_sha256'] == row.get('attempted_interface_predecessor'))):
            row.update(state='waiting_retry',
                dependency_wait={'dataset': 'local-tw-index-futures', 'state': dependency['state']},
                retry_at_unix=time.time() + retry_seconds)
            # Keep the original error/attempt receipt, if present. A pending
            # dependent has not made a failed publisher call.
            return True
        if predecessor is not None:
            row['pending_interface_predecessor'] = predecessor['manifest_sha256']
        else:
            row.pop('pending_interface_predecessor', None)
        if row.pop('dependency_wait', None) is not None:
            row['retry_at_unix'] = 0
    from scripts.publish_data_releases import _source_path
    source = _source_path(entry).absolute()
    wait = row.get('blocked_source_link')
    if wait is None:
        # Older workers recorded only the message. Adopt it only after the
        # current source independently matches the exact bad link and target.
        match = re.fullmatch(r'absolute symlink is not snapshot-safe: (.+) -> (/.+)',
                             str(row.get('error', '')))
        if match:
            observation = _source_link_observation(source, match[1])
            if observation and observation.get('target') == match[2]:
                wait = {'contract': 'source_link_precondition_v1', 'path': match[1],
                        'observation': observation, 'failed_attempt_id': row.get('attempt_id')}
                row['blocked_source_link'] = wait
    if not isinstance(wait, dict) or wait.get('contract') != 'source_link_precondition_v1':
        return False
    observation = _source_link_observation(source, wait.get('path'))
    if observation is None:
        # Unknown metadata cannot authorize another full source read or clear
        # the original failure. Re-observe at the next original owner turn.
        row['retry_at_unix'] = time.time() + retry_seconds
        return True
    if observation == wait.get('observation'):
        from stockagent.data_sync.private_source_links import portable_close_target
        if (entry['dataset'] != 'local-tw-index-futures' or entry.get('publish') is not False
                or portable_close_target(source, wait['path'], observation.get('target')) is None):
            row['retry_at_unix'] = time.time() + retry_seconds
            return True
    row['last_source_link_wait'] = row.pop('blocked_source_link')
    row['retry_at_unix'] = 0
    return False


def _public_refresh_reserved(cold, directory):
    """Hint for one scheduler pass only. Never replace the real D admission."""
    from stockagent.data_sync import retirement_turn, workspace_volume

    if cold != Path('/srv/stockagent-packed') or directory.parent != MIGRATION_OPERATIONS:
        return False
    try:
        root = workspace_volume.path('migration')/'source-local-exact-repack'
        intent = root/retirement_turn.INTENT_LOCK_NAME
        return (not intent.is_symlink() and intent.is_file()
                and retirement_turn.retirement_requested(root))
    except (OSError, ValueError, KeyError, SnapshotError):
        # The real publisher diagnoses invalid storage. Never hide it as contention.
        return False


def migrate_catalog(repo: Path, args, catalog: list[dict]) -> dict:
    """One resumable operation; all concrete catalog sources, not just repo links."""
    from scripts.publish_data_releases import _publish_entry, _source_path
    from stockagent.data_sync.dataset_version_layout import version_policy
    if not 1 <= args.retry_seconds <= 300 or not 1 <= args.maximum_passes <= 100000:
        raise SnapshotError("migration retry/pass bounds are invalid")
    budget = getattr(args, "maximum_completed_sources", None)
    if budget is not None and (type(budget) is not int or budget < 1):
        raise SnapshotError("migration completion budget must be positive")
    attempt_budget = getattr(args, "maximum_attempted_sources", None)
    if attempt_budget is not None and (type(attempt_budget) is not int or attempt_budget < 1):
        raise SnapshotError("migration attempt budget must be positive")
    refresh_interval = getattr(args, 'whole_root_refresh_interval_seconds', None)
    refresh_allowed = getattr(args, 'whole_root_refresh_allowed', False)
    if (refresh_interval is not None and
            (type(refresh_interval) is not int or not 3600 <= refresh_interval <= 7*86400)):
        raise SnapshotError('whole-root refresh interval is invalid')
    if type(refresh_allowed) is not bool:
        raise SnapshotError('whole-root refresh admission must be explicit')
    parent, directory = args.sync_root.absolute(), args.migration_state.absolute()
    _check_packed_read_authority(parent)
    if (directory.is_relative_to(parent) or any(directory.is_relative_to(_source_path(e).resolve())
                                               for e in catalog)):
        raise SnapshotError("migration journal must remain outside cold and every source")
    policy = version_policy(repo)
    finishing_plan = getattr(args, 'finish_catalog_plan_sha256', None)
    if finishing_plan is not None:
        from stockagent.data_sync.closed_source import _read
        original = json.loads(_read(directory / 'plan.json', limit=32 * 1024**2))
        if (original.get('contract') != CONTRACT or original.get('plan_sha256') != finishing_plan
                or _identity({'catalog': original['catalog'], 'policy': original['policy']}) != finishing_plan
                or migration_entries(repo, catalog, original['policy']) != original['catalog']):
            raise SnapshotError('fixed recovery differs from its original catalog and policy')
        policy = original['policy']
    entries = migration_entries(repo, catalog, policy)
    priority_names = getattr(args, 'pending_source_priority', ())
    if finishing_plan is not None:
        members = {entry['dataset'] for entry in entries}
        priority_names = [name for name in priority_names if name in members]
    priorities = _pending_source_priorities(priority_names, entries)
    identity = _identity({"catalog": entries, "policy": policy})
    run_args = SimpleNamespace(**vars(args))
    # The CLI supplies this option, but the durable activity is also an
    # original publisher caller. Closed-source/fixed-forward reuse must use
    # the same retention owner instead of failing after the journal starts.
    run_args.retention_config = getattr(args, 'retention_config',
        repo / 'configs/data_sync/packed_retention.json')
    run_args.all_ready = True
    run_args.reader_contract = "packed-v2-chunks"
    run_args.defer_scan = (parent / ".stockagent-d-primary").is_file()
    run_args.publication_lock_nonblocking = True
    run_args.batch_directory_fsync = True
    recovery_pause = getattr(args, 'recovery_pause_path', None)
    state_path = directory / "progress.json"
    scoped = (directory.parent == MIGRATION_OPERATIONS and parent == Path('/srv/stockagent-packed')
              and getattr(args, 'journal_preparation', None) is not None)
    with _catalog_journal(directory, scoped=scoped) as journal:
        if journal:
            run_args.local_census_turn = journal.wrap(args.local_census_turn)
            run_args.journal_preparation = journal.wrap(args.journal_preparation)
        if state_path.exists():
            result = json.loads(state_path.read_text())
            if result.get("contract") != CONTRACT or result.get("plan_sha256") != identity:
                raise SnapshotError("migration source/policy changed; retain old journal and use a new operation")
        else:
            result = {"contract": CONTRACT, "plan_sha256": identity, "state": "processing",
                "created_at_utc": _now(), "source_count": len(entries), "source_retirement": False,
                "nas_acceptance": "original_lifecycle_owner_not_this_operation",
                "datasets": {entry["dataset"]: {"state": "pending", "attempts": 0,
                    "domain": "shared" if entry["publish"] else "host_private",
                    "source": str(_source_path(entry))} for entry in entries}}
            atomic_write_json(directory / "plan.json", {"contract": CONTRACT, "plan_sha256": identity,
                "catalog": entries, "policy": policy, "source_retirement": False})
        # This exact operation's exclusive writer proves no previous activity is
        # still writing here. Preserve its attempt/proof and fixed snapshot;
        # do not leave a crashed process permanently displayed as processing.
        prior_owner = result.get('runtime_owner') or {}
        # The unchanged gap remains uncommitted. Suppress only heartbeat writes
        # on otherwise idle passes. All actual changes still go through save().
        unsaved_idle = (getattr(args, 'check_first_release_idle', False)
                        and result.get('state') == 'processing' and not prior_owner.get('active_dataset')
                        and not prior_owner.get('active_attempt_id')
                        and result.get('pending_source_priority', []) == list(priorities)
                        and set(result['datasets']) == {item['dataset'] for item in entries}
                        and 'us-shioaji-history' in result['datasets']
                        and all(_unissued_us_history(item, result['datasets'][item['dataset']])
                                if item['dataset'] == 'us-shioaji-history'
                                else result['datasets'][item['dataset']]['state'] in COMMITTED_STATES
                                for item in entries))
        for dataset, row in result['datasets'].items():
            local_capture = row['state'] in LOCAL_CAPTURE_STATES
            if (local_capture and row.get('owner_activity_id') and row['owner_activity_id'] == prior_owner.get('activity_id')
                    and _same_migration_process(prior_owner)):
                # Its callback can be waiting on this operation between its
                # two lease scopes. Never supersede a live, current dispatch.
                continue
            if row['state'] in ('processing', 'recovery') or local_capture:
                interruption = {**{k: v for k, v in row.items() if k != 'last_interruption'},
                    'detected_at_utc': _now(),
                    'reason': 'previous_activity_released_exclusive_operation_owner',
                    'source_retirement': False}
                receipt = directory / 'interruptions' / dataset / (uuid.uuid4().hex + '.json')
                atomic_write_json(receipt, interruption)
                row.update(state='pending' if local_capture and not row.get('snapshot_id') else 'waiting_retry', retry_at_unix=0,
                    last_interruption={**{k: interruption[k] for k in
                        ('state', 'attempt_id', 'started_at_utc', 'snapshot_id', 'detected_at_utc', 'reason')
                        if k in interruption}, 'receipt': str(receipt)})
        if priorities:
            result['pending_source_priority'] = list(priorities)
        else:
            result.pop('pending_source_priority', None)
        activity = {**migration_process_identity(), 'activity_id': uuid.uuid4().hex,
                    'started_at_utc': _now(), 'active_dataset': None, 'active_attempt_id': None}
        result['runtime_owner'] = activity
        def save():
            nonlocal unsaved_idle
            unsaved_idle = False
            if journal:
                journal.check()
            states = [row["state"] for row in result["datasets"].values()]
            committed = states.count('migration_committed')
            state = ('migration_committed' if committed else 'verified') if all(
                item in COMMITTED_STATES for item in states) else 'processing'
            result.update(updated_at_utc=_now(), verified_datasets=states.count("verified"), state=state)
            if committed or 'migration_committed_datasets' in result:
                result['migration_committed_datasets'] = committed
            atomic_write_json(state_path, result)
        if not unsaved_idle:
            save()
        if refresh_interval is not None:
            old_schedule = result.get('whole_root_refresh')
            supplied = getattr(args, 'whole_root_refresh_observed_epoch', None)
            refresh_now = time.time() if supplied is None else supplied
            if type(refresh_now) not in (int, float) or not math.isfinite(refresh_now):
                raise SnapshotError('whole-root refresh clock is invalid')
            choices, ambiguous, closed = _whole_root_refresh_schedule(
                repo, entries, policy, result['datasets'], observed=refresh_now, interval=refresh_interval,
                daily_window=getattr(args, 'whole_root_refresh_daily_window', None))
            due = [item for item in choices if item[0] <= refresh_now]
            result['whole_root_refresh'] = {
                'contract': 'stockagent.whole_root_refresh_queue.v1',
                'scope': 'one_unexcluded_owner_per_registered_data_root',
                'registered_roots': len(set(policy['roots']) | _daily_service_roots(entries)),
                'registered_service_roots': len(_daily_service_roots(entries)),
                'eligible_roots': len(choices), 'ambiguous_roots': ambiguous, 'closed_roots': closed,
                'due_roots': len(due), 'window_allowed': refresh_allowed,
                'next_due_epoch': choices[0][0] if choices else None,
                'source_freshness_claimed': False}
            daily = getattr(args, 'whole_root_refresh_daily_window', None)
            if daily is not None:
                from stockagent.data_sync.archive_schedule import allows_start, next_due
                result['whole_root_refresh'].update(
                    daily_merge_window_allowed=allows_start(refresh_now, daily),
                    next_daily_merge_epoch=next_due(None, refresh_now, daily))
            if refresh_allowed and due:
                target = next(entry for entry in entries if entry['dataset'] == due[0][1])
                try:
                    successor = _refresh_successor(repo, parent, target, result['datasets'][target['dataset']])
                except (SnapshotError, OSError, ValueError, KeyError):
                    # Keep the original exact binding. A later publication will
                    # show the true blocker rather than guessing a successor.
                    successor = None
                _arm_whole_root_refresh(directory, result, due[0], observed=refresh_now,
                                        successor=successor)
            if not unsaved_idle or (refresh_allowed and due) or old_schedule != result['whole_root_refresh']:
                save()
        completed_this_call = 0
        attempted_this_call = 0
        deferred_public = getattr(args, 'deferred_public_refresh', None)
        stop_requested = getattr(args, 'stop_requested', lambda: False)
        verify_scoped = frozenset(getattr(args, 'verify_source_publications', ()))
        streaming_recovery = getattr(args, 'continuous_migration', False)
        restore_waiver = getattr(args, 'migration_restore_waiver', None)
        if restore_waiver is not None and (not streaming_recovery
                or not re.fullmatch('[a-f0-9]{64}', restore_waiver)):
            raise SnapshotError('migration restore waiver is outside its original campaign')

        last_workspace_wake = 0.0
        def offer_workspace_retirement():
            if not restore_waiver or parent != Path('/srv/stockagent-packed') or directory.parent != MIGRATION_OPERATIONS:
                return False
            from stockagent.data_sync.archive_capacity_recovery import wake_consumer
            from stockagent.data_sync.packed_object_placement import regular_document
            try:
                receipt = regular_document(Path('/var/lib/stockagent-storage-pressure/frozen-preparation-retirement.json'))
                grant = _due_workspace_retirement_turn(directory, result, receipt, time.time())
            except (OSError, SnapshotError, ValueError):
                return False
            if not grant:
                return False
            result['workspace_retirement_turn'] = grant
            save()
            wake_consumer('stockagent-storage-pressure.service')
            return True

        def wake_workspace_reclaim(row):
            nonlocal last_workspace_wake
            if not restore_waiver or parent != Path('/srv/stockagent-packed') or not row.get('E_capacity_wait'):
                return
            now = time.time()
            receipt = Path('/var/lib/stockagent-storage-pressure/frozen-preparation-retirement.json')
            try:
                last_observed = receipt.stat().st_mtime
            except OSError:
                last_observed = 0.0
            if now - max(last_workspace_wake, last_observed) >= 60:
                from stockagent.data_sync.archive_capacity_recovery import wake_consumer

                last_workspace_wake = now
                wake_consumer('stockagent-storage-pressure.service')

        resumed = (_due_daily_resumption(entries, result['datasets'], time.time())
                   if getattr(args, 'resume_armed_daily', False) else frozenset())
        if resumed and result.get('whole_root_refresh'):
            result['whole_root_refresh']['resuming_armed_sources'] = sorted(resumed)
            save()
        if restore_waiver:
            # A proven replacement only needs the original encoded-closure
            # acceptance. Let it take a turn before another long source census.
            changed = False
            checked = time.time()
            for entry in entries:
                row = result['datasets'][entry['dataset']]
                if isinstance(row.get('freshness_refresh'), dict) and 'snapshot_id' not in row:
                    refresh = row['freshness_refresh']
                    if not refresh.get('baseline_commit_checked') and refresh.get('baseline_commit_retry_at_epoch', 0) <= checked:
                        authority = parent if entry['publish'] else parent/PRIVATE_RELATIVE
                        try:
                            _accept_deferred_refresh_base(directory, authority, entry, row, restore_waiver)
                        except (OSError, ValueError, SnapshotError):
                            refresh['baseline_commit_retry_at_epoch'] = checked + max(60, args.retry_seconds)
                        else:
                            refresh['baseline_commit_checked'] = True
                            refresh.pop('baseline_commit_retry_at_epoch', None)
                        changed = True
                missing = _missing_snapshot_id(row)
                retired = (row.get('publication') or {}).get('retired_catalog_history') or {}
                original = retired.get('original_snapshot_id')
                if (missing is None and row['state'] == 'waiting_retry'
                        and retired.get('contract') == 'stockagent.catalog_retired_history_binding.v1'
                        and isinstance(original, str) and row.get('error_type') == 'FileNotFoundError'
                        and f'/manifests/{entry["dataset"]}/{original}.json' in (row.get('error') or '')):
                    _resume_rebound_catalog(row)
                    changed = True
                if (missing is None or row['state'] != 'waiting_retry'
                        or row.get('retry_at_unix', 0) > checked):
                    continue
                if _rebind_missing_catalog_manifest(repo, parent, entry, row, waiver_args=run_args):
                    _resume_rebound_catalog(row)
                    changed = True
                else:
                    authority = parent if entry['publish'] else parent/PRIVATE_RELATIVE
                    original = authority/'manifests'/entry['dataset']/(missing+'.json')
                    if not original.is_file():
                        # Resume when the original or exact successor arrives.
                        # Do not run the same proof search again in this pass.
                        row['retry_at_unix'] = time.time()+args.retry_seconds
                        changed = True
            if changed:
                save()
        for pass_number in range(args.maximum_passes):
            if offer_workspace_retirement():
                return result
            from stockagent.data_sync.packing_checkpoint import bind_interrupted_catalog_seal
            reader_turn = None
            if restore_waiver and directory.parent == MIGRATION_OPERATIONS and parent == Path('/srv/stockagent-packed'):
                from stockagent.data_sync import packed_object_placement, finmind_history_reader
                reader_turn = _finmind_reader_turn(packed_object_placement.WORKSPACE/'migration'/finmind_history_reader.STATE,
                                                  result['datasets'].get('finmind-free'), operation=directory)
            rebound_any = False
            for dataset, row in result['datasets'].items():
                rebound = bind_interrupted_catalog_seal(directory, dataset, row)
                if rebound is not row:
                    row.update(rebound)
                    rebound_any = True
            if (pass_number == 0 and not stop_requested()
                    and _reconcile_public_install_before_selection(
                        directory, parent, entries, result['datasets'], args,
                        restore_waiver=restore_waiver, refresh_allowed=refresh_allowed, now=time.time())):
                rebound_any = True
            if rebound_any:
                save()
            # Resume committed releases first, then untouched work. A repeatedly
            # changing multi-million-file source must not starve every pending
            # branch on each durable activity. Among retries, oldest attempt
            # goes first: historical failure counts are not waiting time.
            cleanup_now = time.time()
            committed_scratch = {name for name, row in result['datasets'].items()
                                 if restore_waiver and getattr(args, 'retire_staging', False)
                                 and _committed_scratch_due(directory, name, row, restore_waiver, cleanup_now)}
            missing_baselines = set()
            if restore_waiver and directory.parent == MIGRATION_OPERATIONS and parent == Path('/srv/stockagent-packed'):
                from stockagent.data_sync.local_migration_window import catalog_baseline_coverage
                committed, refreshing = catalog_baseline_coverage(directory, result['datasets'])
                missing_baselines = result['datasets'].keys() - committed - refreshing
            ordered = _source_step_order(entries, result['datasets'], priorities, resume_daily=resumed,
                                         deferred_tail=streaming_recovery and not restore_waiver,
                                         failed_commit_tail=bool(restore_waiver),
                                         resume_capacity_wait=bool(restore_waiver),
                                         previous_preparation_turn=result.get('last_historical_source_turn') == 'E_preparation',
                                         reader_dependencies=('finmind-free',) if reader_turn else (),
                                         committed_scratch=committed_scratch, missing_baselines=missing_baselines,
                                         previous_missing_baseline=result.get('last_source_had_no_baseline') is True)
            for entry in ordered:
                if stop_requested():
                    return result
                row = result["datasets"][entry["dataset"]]
                if row['state'] in LOCAL_CAPTURE_STATES:
                    continue  # Only the original fenced callback can claim this in-flight dispatch.
                # Keep the original attempt, sealed staging and retry clock intact.
                if archived_refresh_held(entry['dataset'], row):
                    continue
                if _unissued_us_history(entry, row):
                    continue
                before_check=row.get('retry_at_unix')
                if _missing_source_wait(entry,row,now=time.time(),retry_seconds=args.retry_seconds):
                    if row.get('retry_at_unix')!=before_check:
                        save()
                    continue
                allowed_pending = getattr(args, 'allowed_unchanged_pending_datasets', None)
                if (allowed_pending is not None and 'snapshot_id' not in row
                        and entry['dataset'] not in allowed_pending):
                    # A contract transition may leave a previously committed
                    # release intentionally deferred. While the user pauses
                    # independent recovery, unrelated unchanged sources can
                    # still publish under their exact original contracts.
                    continue
                if getattr(args, 'committed_recovery_only', False) and 'snapshot_id' not in row:
                    continue
                if (row.get('freshness_refresh') and 'snapshot_id' not in row and not refresh_allowed
                        and entry['dataset'] not in resumed):
                    # An interrupted daily refresh waits for its next admitted
                    # window; never mistake a queued retry for urgent trading.
                    continue
                if row["state"] in COMMITTED_STATES:
                    continue
                defer_recovery = (not streaming_recovery and entry['dataset'] not in verify_scoped
                                  and _recovery_paused(recovery_pause))
                if 'snapshot_id' in row and defer_recovery:
                    if row.get('state') != 'recovery_deferred_user_migration':
                        row.update(state='recovery_deferred_user_migration',
                                   recovery_deferred_at_utc=_now(),
                                   recovery_deferred_by_user=True,
                                   retry_at_unix=time.time()+args.retry_seconds)
                        save()
                    continue
                if row.get('state') == 'recovery_deferred_user_migration':
                    row.update(state='recovery', retry_at_unix=0)
                    row.pop('recovery_deferred_by_user', None)
                    save()
                if ('snapshot_id' not in row and entry['publish']
                        and shutil.disk_usage(parent).free < _source_cold_minimum(parent)):
                    # A crash may have committed the exact release before its
                    # journal write. Disk pressure forbids new publication,
                    # never recovery of an already admitted fixed version.
                    if row.get('freshness_refresh'):
                        if (type(row.get('pending_D_object_bytes')) is int and row['pending_D_object_bytes'] > 0
                                and _source_precondition_wait(entry,row,result['datasets'],
                                    retry_seconds=args.retry_seconds,cold=parent,recovery_pause_path=recovery_pause)):
                            save()
                            continue
                        row.update(state='waiting_retry', error_type='ColdCapacity',
                                   error='cold capacity below the enrolled publication reserve',
                                   retry_at_unix=time.time()+args.retry_seconds)
                        save()
                        continue
                    committed = _committed_catalog_release(entry, run_args, parent)
                    if committed is not None:
                        row.update(snapshot_id=committed.manifest['snapshot_id'],
                            manifest_sha256=committed.manifest_sha256, retry_at_unix=0,
                            source_files=committed.manifest['source']['files'],
                            logical_bytes=committed.manifest['source']['logical_bytes'],
                            publication={'state': 'fixed_committed_catalog_release',
                                'catalog_entry_sha256': committed.manifest['metadata']['catalog_entry_sha256'],
                                'current_source_freshness_checked': False,
                                'all_current_source_history_complete_claim': False})
                if _release_installed_D_budget(directory, parent, entry, row):
                    row.pop('prepared_catalog_install_turn', None)
                    save()
                if _yield_to_prepared_catalog_seal(directory, parent, entry, row):
                    save()
                    continue
                if _source_precondition_wait(entry, row, result['datasets'], retry_seconds=args.retry_seconds,
                                             cold=parent, recovery_pause_path=recovery_pause,
                                             publication_dir=directory/'publication',
                                             allow_encoded_preparation=getattr(args, 'local_census_turn', None) is not None):
                    save()
                    wake_workspace_reclaim(row)
                    continue
                if row.get("retry_at_unix", 0) > time.time():
                    continue
                # A retirement reservation bars every new public D head. Do
                # not spend the sole attempt or replace the last receipt to
                # rediscover this. Private work and recovery keep their turn.
                if (deferred_public is not None and entry['publish']
                        and row.get('freshness_refresh') and 'snapshot_id' not in row
                        and (deferred_public or _public_refresh_reserved(parent, directory))):
                    deferred_public.add(entry['dataset'])
                    continue
                missing = _missing_snapshot_id(row)
                if missing is not None:
                    authority = parent if entry['publish'] else parent/PRIVATE_RELATIVE
                    if (not (authority/'manifests'/entry['dataset']/(missing+'.json')).is_file()
                            and not _rebind_missing_catalog_manifest(repo, parent, entry, row,
                                                                     waiver_args=run_args if restore_waiver else None)):
                        row['retry_at_unix'] = time.time() + args.retry_seconds
                        save()
                        continue
                    row.pop('missing_committed_manifest', None)
                blocked_paths = row.get('blocked_incremental_paths')
                if blocked_paths:
                    # An absent prior file cannot become present by rescanning
                    # millions of rows. Probe only the named hints each retry;
                    # a present hint merely permits a full source/union check.
                    source_path = _source_path(entry).resolve()
                    still_missing = False
                    fx = {}
                    if entry['dataset'] == 'yahoo-market':
                        from stockagent.data_sync.packed_snapshots import _fx_retirement
                        pending = row.get('freshness_refresh') or {}
                        fx = _fx_retirement(parent, source_path, entry['dataset'],
                            (pending.get('previous_snapshot_id'), pending.get('previous_manifest_sha256')))
                    for item in blocked_paths:
                        name = item.get('path') if isinstance(item, dict) else item
                        kind = item.get('kind') if isinstance(item, dict) else 'file'
                        if kind not in {'file', 'directory', 'symlink'}:
                            raise SnapshotError('incremental missing-path hint type is invalid')
                        relative = _safe_relative_path(name, 'incremental missing-path hint')
                        try:
                            info = source_path.joinpath(*relative.parts).lstat()
                            if not {'file': stat.S_ISREG, 'directory': stat.S_ISDIR,
                                    'symlink': stat.S_ISLNK}[kind](info.st_mode):
                                still_missing = True
                                break
                        except OSError as exc:
                            # Only the receipt-bound omissions can proceed to
                            # the publisher's full inventory and pin checks.
                            if (isinstance(exc, FileNotFoundError) and entry['dataset'] == 'local-openbb'
                                    and not entry['publish'] and row.get('freshness_refresh')):
                                from stockagent.data_sync.packed_snapshots import _openbb_finished_request
                                binding = row['freshness_refresh']
                                if _openbb_finished_request(parent/PRIVATE_RELATIVE, source_path, entry['dataset'],
                                    (binding.get('previous_snapshot_id'), binding.get('previous_manifest_sha256')),
                                    name, kind):
                                    continue
                            if isinstance(exc, FileNotFoundError) and kind == 'file' and name in fx:
                                continue
                            still_missing = True
                            break
                    if still_missing:
                        row['retry_at_unix'] = time.time() + args.retry_seconds
                        save()
                        continue
                    row.pop('blocked_incremental_paths', None)
                if attempt_budget is not None and attempted_this_call >= attempt_budget:
                    return result
                attempted_this_call += 1
                if pending_interface := row.pop('pending_interface_predecessor', None):
                    row['attempted_interface_predecessor'] = pending_interface
                if entry['dataset'] in committed_scratch:
                    previous = row.get('committed_scratch_retry') or {}
                    delay = (min(3600, 2 * previous.get('delay_seconds', 0))
                             if previous.get('manifest_sha256') == row['manifest_sha256'] else 0)
                    delay = max(300, delay)
                    row['committed_scratch_retry'] = {'manifest_sha256':row['manifest_sha256'],
                        'delay_seconds':delay, 'after_epoch':time.time()+delay}
                if reader_turn and entry['dataset'] == 'finmind-free':
                    row['reader_publication_turn_sha256'] = reader_turn
                if missing_baselines and 'snapshot_id' not in row:
                    result['last_source_had_no_baseline'] = entry['dataset'] in missing_baselines
                if restore_waiver and 'snapshot_id' not in row and not row.get('freshness_refresh'):
                    result['last_historical_source_turn'] = 'E_preparation' if _pending_local_preparation(row) else 'source'
                dense_turn = (entry['dataset'] == 'finmind-free' and bool(restore_waiver)
                    and parent == Path('/srv/stockagent-packed')
                    and getattr(args, 'local_census_turn', None) is not None)
                handoff = _admit_dense_previous(row) if dense_turn else None
                if row.get("error"):
                    row["last_failure"] = {key: row[key] for key in
                        ("error", "error_type", "error_errno", "error_site", "sqlite_error_code", "error_phase",
                         "attempts", "attempt_id", "started_at_utc") if key in row}
                for key in ("error", "error_type", "error_errno", "error_site", "sqlite_error_code", "error_phase",
                            "sealed_io_attempt", "retry_at_unix"):
                    row.pop(key, None)
                if fresh_seal := _newly_installed_seal(row):
                    # Charge priority once per proved physical install, only
                    # when an attempt actually starts after all admissions.
                    row['scheduled_D_seal_sha256'] = fresh_seal
                row.update(state="processing", attempts=row["attempts"] + 1,
                           attempt_id=uuid.uuid4().hex, started_at_utc=_now(),
                           owner_activity_id=activity['activity_id'])
                activity.update(active_dataset=entry['dataset'], active_attempt_id=row['attempt_id'])
                run_args.snapshot_attempt_id = row['attempt_id']
                run_args.previous_source_failure = row.get('last_failure')
                run_args.bybit_checkpoint_repair_origin = row.get('bybit_checkpoint_repair_origin')
                run_args.volatile_finmind_metadata = (entry['dataset'] == 'finmind-free'
                    and ('E_metadata_ram_admission' in row or handoff is not None
                         or dense_turn and not row.get('volatile_metadata_limit_reached')))
                if handoff is not None:
                    # Record the change in scratch layout on this exact attempt only.
                    row['volatile_metadata_handoff'] = {**handoff, 'attempt_id':row['attempt_id']}
                    row['volatile_metadata_allocation_version'] = 4
                run_args.volatile_bybit_metadata = (
                    entry['dataset'] == 'local-bybit' and parent == Path('/srv/stockagent-packed')
                    and getattr(args, 'local_census_turn', None) is not None
                    and not row.get('bybit_metadata_ram_exhausted'))
                from stockagent.data_sync.packed_snapshots import LOCAL_MIGRATION_RAM_DATASETS

                run_args.volatile_migration_metadata = (
                    entry['dataset'] in LOCAL_MIGRATION_RAM_DATASETS and parent == Path('/srv/stockagent-packed')
                    and getattr(args, 'local_census_turn', None) is not None
                    and ('E_metadata_ram_admission' in row or entry['dataset'] in {'finlab-research', 'local-openbb'}
                         and not row.get('volatile_metadata_limit_reached')))
                save()
                try:
                    progress_path = directory / "publication" / (entry["dataset"] + ".json")
                    source_progress = {}
                    phase_receipts = {}
                    phase_receipt_path = progress_path.with_suffix('.phases.json')
                    def publication_progress(progress):
                        nonlocal source_progress
                        if (progress.get('stage') in {'waiting_D_publication_turn', 'waiting_D_source_capacity'}
                                and 'batch_D_encoded_bytes' in progress):
                            progress = {**source_progress, **progress}
                        observed_at = _now()
                        previous_phase, phase = source_progress.get('stage'), progress.get('stage')
                        if previous_phase != phase:
                            if previous_phase in phase_receipts:
                                phase_receipts[previous_phase]['last_observed_at_utc'] = source_progress['observed_at_utc']
                                for counter in ('phase_completed_items', 'phase_total_items', 'files_completed',
                                                'files_total', 'completed_bytes', 'total_bytes'):
                                    if type(source_progress.get(counter)) is int:
                                        phase_receipts[previous_phase][counter] = source_progress[counter]
                                if (type(source_progress.get('phase_total_items')) is int
                                        and source_progress['phase_total_items'] > 0
                                        and source_progress.get('phase_completed_items') == source_progress['phase_total_items']):
                                    phase_receipts[previous_phase]['counter_completed_at_utc'] = source_progress['observed_at_utc']
                            if isinstance(phase, str) and (phase in phase_receipts or len(phase_receipts) < 64):
                                phase_receipts.setdefault(phase, {'first_observed_at_utc': observed_at})
                                atomic_write_json(phase_receipt_path, {
                                    'contract': 'stockagent.catalog_publication_phases.v1',
                                    'dataset': entry['dataset'], 'attempt_id': row['attempt_id'],
                                    'phase': phase, 'observed_at_utc': observed_at,
                                    'phases': phase_receipts,
                                }, durable=True)
                        source_progress = {**progress, 'observed_at_utc': observed_at}
                        atomic_write_json(progress_path,
                            {**source_progress, "dataset": entry["dataset"], "attempt_id": row["attempt_id"]},
                            durable=False)
                        if (row.get('freshness_refresh') and
                                getattr(args, 'whole_root_refresh_stop_requested', lambda: False)()):
                            raise SnapshotError('daily refresh yielded to the TW trading priority window')
                    run_args.publication_progress = publication_progress
                    if parent == Path('/srv/stockagent-packed') and getattr(args,'local_census_turn',None) is not None:
                        # Use the same physical writer for public and private
                        # catalog payloads. A known encoded size survives a
                        # failed admission and gates the next source census.
                        run_args.migration_write_admission = lambda size: _publication_write_admission(
                            size,progress=publication_progress,stopped=stop_requested)
                        run_args.migration_stage_admission = _source_workspace_write
                        run_args.migration_pack_budget = _source_workspace_pack_budget
                    run_args.publication_progress({"stage": "preparing_source", "acceptance": False,
                        "files_completed": 0, "files_total": None,
                        "logical_bytes_processed": 0, "logical_bytes_total": None})
                    cold = parent if entry["publish"] else private_history_root(parent, policy)
                    run_args.require_previous_files_present = bool(row.get('freshness_refresh'))
                    # Omitted physical files can mean either archived immutable
                    # history OR deliberate compaction/deletion. Only an audited
                    # source-specific append-only contract can distinguish them.
                    refresh = row.get('freshness_refresh') or {}
                    control_root = _source_refresh_control_root(directory, entry['dataset'], refresh)
                    run_args.source_control_root = control_root
                    if entry['dataset'] == 'finmind-free':
                        run_args.finmind_previous_receipt = refresh.get('previous_receipt')
                    run_args.source_census_cohort = _identity({'dataset':entry['dataset'],
                        'previous_refresh_receipt':refresh.get('previous_receipt')})
                    if refresh and 'snapshot_id' not in row:
                        # A repack may commit after this refresh was armed, or
                        # its receipt may arrive after an earlier failed try.
                        # Recheck only exact owner evidence; the publisher still
                        # fences this base again under its own lock.
                        if _rebind_refresh_base(repo, parent, entry, row):
                            save()
                    run_args.expected_incremental_base = (
                        (refresh['previous_snapshot_id'], refresh['previous_manifest_sha256']) if refresh else None)
                    root_spec = policy['roots'].get(refresh.get('source_root'), {})
                    run_args.merge_previous_missing_files = (
                        bool(refresh) and root_spec.get('incremental_base_union') == 'immutable_path_union_v1')
                    # An interrupted publish might have committed. Keep its exact
                    # selected binding; never infer a failed/missing receipt meant no write.
                    if "snapshot_id" in row:
                        saved = resolve_packed_snapshot_id(cold, entry["dataset"], row["snapshot_id"],
                                                          require_objects=False)
                        extra = row.get("publication", {})
                    elif entry["publish"]:
                        # A fixed committed release is useful for migration
                        # recovery but does not prove today's source is fresh.
                        saved = (None if row.get('freshness_refresh') else
                                 _committed_catalog_release(entry, run_args, parent))
                        if saved is None:
                            from stockagent.data_sync.packing_checkpoint import SealedPackHints
                            run_args.sealed_pack_hints = SealedPackHints(
                                directory / 'sealed-pack-checkpoints' / entry['dataset'],
                                parent, _source_path(entry).resolve(), entry['dataset'])
                            from stockagent.data_sync.workspace_volume import migration_scratch

                            with migration_scratch(_historical_scratch_scope(entry['dataset'], row, parent)):
                                status, saved = _publish_entry(entry, run_args, parent)
                            extra = {"source_status": status,
                                "sealed_pack_hint_files": list(run_args.sealed_pack_hints.receipts.values()),
                                "sealed_pack_hints": dict(run_args.sealed_pack_hints.statistics)}
                        else:
                            extra = {"state": "fixed_committed_catalog_release",
                                "catalog_entry_sha256": saved.manifest['metadata']['catalog_entry_sha256'],
                                "published_at": saved.manifest['published_at'],
                                "current_source_freshness_checked": False,
                                "all_current_source_history_complete_claim": False}
                    else:
                        from stockagent.data_sync.workspace_volume import migration_scratch

                        with migration_scratch(_historical_scratch_scope(entry['dataset'], row, parent)):
                            saved, extra = _private_publish(repo, entry, run_args, parent, policy, catalog)
                    if saved is None:
                        row.update(state="waiting_source_owner", publication=extra,
                                   retry_at_unix=time.time() + args.retry_seconds)
                        save()
                        continue
                    source_status = extra.get('source_status', {}) if isinstance(extra, dict) else {}
                    source_pin = source_status.get('fixed_pin') if isinstance(source_status, dict) else None
                    if (row.get('freshness_refresh') and isinstance(source_status, dict)
                            and (source_status.get('fixed_closed_release_reused') is True
                                 or isinstance(source_pin, dict) and source_pin.get('reused') is True)):
                        # A fixed historic substitute is a valid migration
                        # binding, but it does not observe the live source.
                        row.update(state='waiting_source_owner', publication=extra,
                                   retry_at_unix=time.time()+max(args.retry_seconds, 3600))
                        row['freshness_refresh']['reason'] = 'fixed_source_not_freshness_observation'
                        save()
                        continue
                    if saved.manifest["schema_version"] not in _expected_packed_schemas(entry):
                        raise SnapshotError("source did not commit its explicitly enrolled reader contract")
                    row.update(state="recovery", snapshot_id=saved.manifest["snapshot_id"],
                        manifest_sha256=saved.manifest_sha256, publication=extra,
                        source_files=saved.manifest["source"]["files"],
                        logical_bytes=saved.manifest["source"]["logical_bytes"],
                        new_payload_bytes=saved.manifest["archive"].get("new_stored_bytes"))
                    row.pop('pending_D_object_bytes', None)
                    row.pop('pending_D_object_sha256', None)
                    row.pop('bybit_checkpoint_repair_origin', None)
                    if row.get('freshness_refresh'):
                        supplied = getattr(args, 'whole_root_refresh_observed_epoch', None)
                        row['freshness_completed_at_epoch'] = time.time() if supplied is None else supplied
                        row['freshness_refresh']['source_freshness_checked'] = True
                    save()
                    if defer_recovery:
                        row.update(state='recovery_deferred_user_migration',
                                   recovery_deferred_at_utc=_now(), recovery_deferred_by_user=True,
                                   retry_at_unix=time.time()+args.retry_seconds)
                        save()
                        continue
                    proof = control_root / "recovery" / (entry["dataset"] + ".json")
                    if restore_waiver:
                        acceptance = control_root / 'migration-commits' / (entry['dataset'] + '.json')
                        _accept_migration_commit(cold, saved, acceptance, restore_waiver,
                            retired_catalog_history=extra.get('retired_catalog_history'))
                        completion = {'state': 'migration_committed', 'migration_commit_receipt': str(acceptance),
                                      'migration_committed_at_utc': _now()}
                    else:
                        _recover_with_dependencies(cold, saved, row, extra, proof)
                        completion = {'state': 'verified', 'recovery_receipt': str(proof), 'verified_at_utc': _now()}
                    if getattr(args, "retire_staging", False) and not entry["publish"]:
                        def scratch_progress(document):
                            atomic_write_json(proof.with_suffix('.progress.json'),
                                {**document, 'updated_at_utc': _now(), 'snapshot_id': row['snapshot_id'],
                                 'attempt_id': row['attempt_id']}, durable=False)
                        local_turn = getattr(args, 'local_census_turn', None)
                        def waiting_for_D():
                            publication_progress({'stage': 'waiting_D_publication_turn', 'acceptance': False})
                        # This phase hashes and removes only its own C/E
                        # preparation under the per-operation lock. D tiering
                        # can use its existing owner after the commit receipt.
                        with (local_turn(waiting_for_D) if local_turn is not None else nullcontext()):
                            scratch, scratch_owner = _retire_committed_scratch(
                                directory, entry['dataset'], row, extra, control_root, scratch_progress)
                        row['owned_scratch_retirement'] = {k: v for k, v in scratch.items() if k != 'files'}
                        row['owned_scratch_retirement'].update(files_checked=len(scratch['files']),
                            receipt=str(scratch_owner / 'scratch-retirement' / (entry['dataset'] + '.json')))
                        if scratch["state"] != "retired":
                            row.update({**completion, 'state':completion['state']+'_scratch_retirement_pending',
                                        'retry_at_unix':time.time() + args.retry_seconds})
                            save()
                            continue
                    row.update(completion)
                    row.pop('committed_scratch_retry', None)
                    row.pop('E_metadata_ram_admission', None)
                    completed_this_call += 1
                    row.pop("error", None)
                except _LocalSnapshotScheduled as scheduled:
                    row.update(state=scheduled.state, retry_at_unix=0)
                    save()
                    return result
                except (SnapshotError, OSError, ValueError, sqlite3.Error, ImportError) as error:
                    if stop_requested():
                        # A drained worker can lose its native I/O child. Keep
                        # the committed binding and the original phase so the
                        # next exclusive owner records/resumes interruption;
                        # shutdown is not a corrupt-source cooldown.
                        row['shutdown_interruption'] = {'observed_at_utc': _now(),
                            'error_type': type(error).__name__, 'error': str(error),
                            'reason': 'canonical_activity_stop_requested'}
                    else:
                        row.update(state="waiting_retry", error_type=type(error).__name__, error=str(error),
                                   retry_at_unix=time.time() + args.retry_seconds)
                        if isinstance(error, (OSError, sqlite3.Error)):
                            trace = error.__traceback__
                            while trace is not None and trace.tb_next is not None:
                                trace = trace.tb_next
                            if trace is not None:
                                row['error_site'] = trace.tb_frame.f_code.co_name
                            if isinstance(source_progress.get('stage'), str):
                                row['error_phase'] = source_progress['stage']
                        if isinstance(error, OSError) and type(error.errno) is int:
                            row['error_errno'] = error.errno
                            row.update(bind_interrupted_catalog_seal(directory, entry['dataset'], row))
                        if isinstance(error, sqlite3.Error) and type(getattr(error, 'sqlite_errorcode', None)) is int:
                            row['sqlite_error_code'] = error.sqlite_errorcode
                        if isinstance(error, FileNotFoundError) and 'snapshot_id' in row:
                            authority = parent if entry['publish'] else parent/PRIVATE_RELATIVE
                            if error.filename == str(authority/'manifests'/entry['dataset']/(row['snapshot_id']+'.json')):
                                row['missing_committed_manifest'] = row['snapshot_id']
                        if (isinstance(error,_PublicationObjectCapacity) or isinstance(error,PackedPublicationBusy)
                                and type(getattr(error,'encoded_bytes',None)) is int):
                            row['pending_D_object_bytes'] = error.encoded_bytes
                            if hasattr(error,'encoded_sha256'):
                                row['pending_D_object_sha256'] = error.encoded_sha256
                            else:
                                row.pop('pending_D_object_sha256',None)
                            _source_precondition_wait(entry, row, result['datasets'], retry_seconds=args.retry_seconds,
                                                      cold=parent, recovery_pause_path=recovery_pause)
                        else:
                            _record_e_capture_wait(row, error)
                        if isinstance(error, MetadataWorkspaceCapacity) and parent == Path('/srv/stockagent-packed'):
                            # A disposed index is no longer counted by statvfs.
                            # Require space to reproduce at least that verified
                            # allocation before scheduling another census.
                            growth = error.requested_growth_bytes
                            phase = {}
                            if error.checkpoint_bytes:
                                from stockagent.data_sync.completed_forward_capacity import CONTROL_HEADROOM_BYTES
                                growth = _source_workspace_growth(error.checkpoint_bytes) + CONTROL_HEADROOM_BYTES
                                phase = {'workspace_phase': 'reading_source_census_checkpoint'}
                            row['E_capacity_wait'] = {
                                'available_bytes':error.available_bytes,
                                'minimum_free_bytes':error.minimum_free_bytes,
                                'requested_growth_bytes':growth,
                                'reserved_and_requested_growth_bytes':growth,
                                'observed_at_utc':_now(),
                                **phase,
                            }
                        from stockagent.data_sync.packed_snapshots import (
                            FINMIND_METADATA_ALLOCATION_VERSION, FINMIND_METADATA_RAM_BYTES,
                            _InventoryStagingLimit, local_migration_metadata_plan,
                        )
                        sqlite_full = (isinstance(error, sqlite3.Error)
                                       and getattr(error, 'sqlite_errorcode', None) == sqlite3.SQLITE_FULL)
                        if ((run_args.volatile_finmind_metadata or run_args.volatile_migration_metadata) and sqlite_full
                                or (run_args.volatile_finmind_metadata and isinstance(error, _InventoryStagingLimit))):
                            row['volatile_metadata_limit_reached'] = True
                            row['volatile_metadata_exhausted_bytes'] = (FINMIND_METADATA_RAM_BYTES
                                if run_args.volatile_finmind_metadata else sum(local_migration_metadata_plan(entry['dataset'])))
                            if run_args.volatile_finmind_metadata:
                                row['volatile_metadata_allocation_version'] = max(FINMIND_METADATA_ALLOCATION_VERSION,
                                    row.get('volatile_metadata_allocation_version', 1))
                            if ram_admission := row.pop('E_metadata_ram_admission', None):
                                row['E_capacity_wait'] = ram_admission
                        if (run_args.volatile_bybit_metadata and isinstance(error, sqlite3.Error)
                                and getattr(error, 'sqlite_errorcode', None) == sqlite3.SQLITE_FULL):
                            row['bybit_metadata_ram_exhausted'] = True
                        if isinstance(error, IncompleteIncrementalWorkspace):
                            row['blocked_incremental_paths'] = [
                                {'path': path, 'kind': kind} for path, kind in error.members]
                        if isinstance(error, UnsafeSnapshotSymlink) and 'snapshot_id' not in row:
                            observation = _source_link_observation(_source_path(entry), error.relative_path)
                            if observation and observation.get('target') == error.target:
                                row['blocked_source_link'] = {'contract': 'source_link_precondition_v1',
                                    'path': error.relative_path, 'observation': observation,
                                    'failed_attempt_id': row['attempt_id']}
                finally:
                    if (entry['dataset'] == 'local-bybit' and 'snapshot_id' not in row
                            and run_args.bybit_checkpoint_repair_origin):
                        # If E couldn't fit an upgraded index, preserve the
                        # exact predecessor evidence across unrelated D waits.
                        row['bybit_checkpoint_repair_origin'] = run_args.bybit_checkpoint_repair_origin
                    atomic_write_json(directory / "attempts" / entry["dataset"] / (row["attempt_id"] + ".json"),
                                      {**row, "finished_at_utc": _now()})
                    activity.update(active_dataset=None, active_attempt_id=None)
                    save()
                if stop_requested() or offer_workspace_retirement():
                    return result
                if row.get('state') == 'waiting_retry':
                    wake_workspace_reclaim(row)
                if budget is not None and completed_this_call >= budget:
                    return result
            if result["state"] in COMMITTED_STATES or not args.watch:
                break
            result["completed_passes"] = pass_number + 1
            save()
            time.sleep(args.retry_seconds)
        if unsaved_idle:
            args.first_release_idle = True
            result['runtime_owner'] = prior_owner
        return result


def _inflight_lock_only_catalog(repo: Path, root: Path, current: dict, catalog: list[dict],
                                policy: dict) -> list[dict] | None:
    """Retain a fixed plan until a lock-mode-only change's normal next cycle.

    Do not relabel accepted manifests or apply the new mode to old receipts.
    Source paths, publication rights, validation/freshness gates and the entire
    version policy must still match. Other catalog changes keep their existing
    new-plan behavior. A corrupted/redirected saved plan is never a fallback.
    """
    operation = Path(current['operation_directory'])
    plan_path = operation / 'plan.json'
    if (operation.resolve() != operation or not operation.is_relative_to(root / 'operations')
            or plan_path.is_symlink() or plan_path.stat().st_size > 32 * 1024**2):
        raise SnapshotError('in-flight migration plan is redirected or oversized')
    saved = json.loads(plan_path.read_bytes())
    if (saved.get('contract') != CONTRACT or saved.get('plan_sha256') != current['plan_sha256']
            or _identity({'catalog': saved['catalog'], 'policy': saved['policy']}) != current['plan_sha256']):
        raise SnapshotError('in-flight migration plan identity differs')
    entries = migration_entries(repo, catalog, policy)
    def without_modes(rows):
        normalized = []
        for row in rows:
            if row.get('source_coordination_lock_mode', 'exclusive') not in ('exclusive', 'shared_read'):
                raise SnapshotError('invalid in-flight source coordination mode')
            normalized.append({key: value for key, value in row.items()
                               if key != 'source_coordination_lock_mode'})
        return normalized
    if saved['policy'] != policy or without_modes(saved['catalog']) != without_modes(entries):
        return None
    by_name = {entry['dataset']: entry for entry in saved['catalog']}
    frozen = [by_name[entry['dataset']] for entry in catalog]
    if migration_entries(repo, frozen, policy) != saved['catalog']:
        raise SnapshotError('in-flight catalog cannot reconstruct its original exact plan')
    return frozen


def _catalog_contract_transition(repo, root, current, catalog, policy, cold, *, allow_deferred=False):
    """Carry exact accepted work for unchanged per-source contracts.

    No moving head, source payload or acceptance timestamp is substituted. A
    committed, unfinished release finishes in its original operation first,
    unless the user has explicitly paused the independent recovery. In that
    case carry the exact deferred binding without calling it verified.
    Changed sources receive fresh acceptance; completed daily cycles retain their
    original deadline. The old journal remains an independently readable record.
    """
    from stockagent.data_sync.closed_source import _read
    from scripts.publish_data_releases import _source_path

    operation = Path(current['operation_directory'])
    if operation.resolve() != operation or not operation.is_relative_to(root / 'operations'):
        raise SnapshotError('pending catalog transition has a redirected original operation')

    def control(path, limit=32 * 1024**2):
        if path.resolve() != path:
            raise SnapshotError('pending catalog transition control is redirected')
        raw = _read(path, limit=limit)
        return raw, json.loads(raw)

    with _operation_owner(operation):
        plan_raw, saved = control(operation / 'plan.json')
        progress_raw, previous = control(operation / 'progress.json')
        if (saved.get('contract') != CONTRACT or previous.get('contract') != CONTRACT
                or saved.get('plan_sha256') != current['plan_sha256']
                or previous.get('plan_sha256') != current['plan_sha256']
                or _identity({'catalog': saved['catalog'], 'policy': saved['policy']}) != current['plan_sha256']):
            raise SnapshotError('pending catalog transition differs from its original fixed plan')
        entries = migration_entries(repo, catalog, policy)
        old = {entry['dataset']: entry for entry in saved['catalog']}
        new = {entry['dataset']: entry for entry in entries}
        rows = previous['datasets']
        if (set(rows) != set(old) or previous.get('source_count') != len(old)
                or previous.get('verified_datasets') != sum(row.get('state') == 'verified' for row in rows.values())):
            raise SnapshotError('pending catalog transition has inconsistent source coverage')
        # A newly enrolled source must not discard already accepted sources or
        # an unfinished fixed release. Removing a source is a different scope
        # change and retains the existing new-plan behavior.
        if not set(old).issubset(new):
            return None
        old_policy = saved['policy']
        extra_roots = set(policy['roots']).difference(old_policy['roots'])
        if old_policy != policy:
            # Root enrollment changes source-scoped encoding, coverage and handle
            # ownership. A global format change or editing an existing root
            # cannot adopt work under the old policy.
            if (not extra_roots or {**policy, 'roots': old_policy['roots']} != old_policy
                    or any(policy['roots'].get(key) != value for key, value in old_policy['roots'].items())):
                return None
        root_paths = tuple((repo / key).resolve() for key in extra_roots)
        added = set(new) - set(old)
        changed = {name for name in old if old[name] != new[name]}
        for name, entry in old.items():
            if root_paths:
                source = _source_path(entry).resolve()
                if any(source.is_relative_to(path) or path.is_relative_to(source) for path in root_paths):
                    changed.add(name)
        if not changed and not added:
            return None
        unfinished_committed = [row for row in rows.values()
                                if row.get('state') not in COMMITTED_STATES and 'snapshot_id' in row]
        if unfinished_committed and not (allow_deferred and all(
                row.get('state') == 'recovery_deferred_user_migration' for row in unfinished_committed)):
            frozen = [old[entry['dataset']] for entry in catalog if entry['dataset'] in old]
            if migration_entries(repo, frozen, old_policy) != saved['catalog']:
                raise SnapshotError('pending transition cannot reconstruct the committed original plan')
            return {'state': 'finish_original_committed_recovery', 'catalog': frozen,
                    'policy': old_policy, 'changed_sources': sorted(changed)}

        from stockagent.data_sync.private_source_links import manifest_source_links, source_link_dependencies

        proofs, adopted, carried = {}, {}, []

        def pending_after_unavailable_manifest(name, entry, row):
            return {'state': 'pending', 'attempts': 0,
                'domain': 'shared' if entry['publish'] else 'host_private',
                'source': str(_source_path(entry)),
                'previous_contract_binding': {
                    'operation': str(operation), 'plan_sha256': current['plan_sha256'],
                    'snapshot_id': row['snapshot_id'], 'manifest_sha256': row['manifest_sha256'],
                    'state': ('historically_verified_manifest_now_unavailable'
                              if row['state'] == 'verified' else 'deferred_manifest_now_unavailable'),
                    'scope': 'historical_binding_not_current_recoverability'}}

        def missing_own_manifest(error, authority, name, row):
            return error.filename == str(authority / 'manifests' / name / (row['snapshot_id'] + '.json'))

        def fixed_proof(authority, binding, source_directory, target_directory):
            dataset = binding['dataset']
            release = resolve_packed_snapshot_id(authority, dataset, binding['snapshot_id'],
                                                require_objects=False)
            path = source_directory / (dataset + '.json')
            raw, proof = control(path, 1024**2)
            count, size = release.manifest['source']['files'], release.manifest['source']['logical_bytes']
            if (proof.get('contract') != CONTRACT or proof.get('dataset') != dataset
                    or proof.get('snapshot_id') != binding['snapshot_id']
                    or proof.get('manifest_sha256') != binding.get('manifest_sha256')
                    or proof['manifest_sha256'] != release.manifest_sha256
                    or proof.get('full_original_file_reconstruction_verified') is not True
                    or type(proof.get('independently_reconstructed_files')) is not int
                    or type(proof.get('independently_reconstructed_bytes')) is not int
                    or proof['independently_reconstructed_files'] != count
                    or proof['independently_reconstructed_bytes'] != size):
                raise SnapshotError('accepted migration proof does not cover its exact fixed release')
            target = target_directory / path.name
            if target in proofs and proofs[target] != raw:
                raise SnapshotError('accepted dependency proofs collide across fixed releases')
            proofs[target] = raw
            return release, raw

        proof_bytes = len(plan_raw) + len(progress_raw)
        for name, entry in new.items():
            if name in changed or name in added:
                adopted[name] = {'state': 'pending', 'attempts': 0,
                    'domain': 'shared' if entry['publish'] else 'host_private',
                    'source': str(_source_path(entry))}
                if name in old and 'snapshot_id' in rows[name]:
                    adopted[name]['previous_contract_binding'] = {
                        'operation': str(operation), 'plan_sha256': current['plan_sha256'],
                        'snapshot_id': rows[name]['snapshot_id'],
                        'manifest_sha256': rows[name].get('manifest_sha256'),
                        'state': rows[name]['state'],
                        'scope': 'prior_contract_only_not_acceptance_for_current_contract'}
                continue
            row = rows[name]
            copied = dict(row)
            if allow_deferred and row['state'] == 'recovery_deferred_user_migration':
                authority = cold if entry['publish'] else private_history_root(cold, policy, initialize=False)
                try:
                    release = resolve_packed_snapshot_id(authority, name, row['snapshot_id'], require_objects=False)
                    if release.manifest_sha256 != row['manifest_sha256']:
                        raise SnapshotError('deferred migration manifest identity changed')
                except FileNotFoundError as error:
                    if not missing_own_manifest(error, authority, name, row):
                        raise
                    # The old deferred generation can no longer be recovered.
                    # Keep its fixed binding in both journals and let the
                    # canonical publisher bind a current release instead.
                    adopted[name] = pending_after_unavailable_manifest(name, entry, row)
                    continue
            if row['state'] == 'verified':
                # Each accepted source owns its dependency closure. A changed
                # dependency can then receive a fresh proof without overwriting
                # an unchanged parent's previously fixed dependency version.
                source_directory = operation / 'recovery'
                if 'adopted_verification' in row:
                    if row['adopted_verification'].get('contract') != 'unchanged_fixed_migration_proof_v1':
                        raise SnapshotError('unsupported adopted migration proof contract')
                    source_directory = source_directory / 'adopted' / name
                elif row.get('freshness_refresh') and row.get('recovery_receipt') != str(source_directory / (name + '.json')):
                    source_directory = _source_refresh_control_root(operation, name, row['freshness_refresh']) / 'recovery'
                target_directory = Path('recovery') / 'adopted' / name
                path = source_directory / (name + '.json')
                if (row.get('recovery_receipt') != str(path)
                        or row.get('source') != str(_source_path(entry))
                        or row.get('domain') != ('shared' if entry['publish'] else 'host_private')):
                    raise SnapshotError('accepted migration proof escaped its original source or recovery owner')
                authority = cold if entry['publish'] else private_history_root(cold, policy, initialize=False)
                try:
                    release, raw = fixed_proof(authority, {**row, 'dataset': name},
                                               source_directory, target_directory)
                except FileNotFoundError as error:
                    if not allow_deferred or not missing_own_manifest(error, authority, name, row):
                        raise
                    # A prior fixed release may have been retired during the
                    # explicitly authorized migration. Preserve its historic
                    # acceptance in previous-progress.json, but require a new
                    # current binding instead of claiming that missing release
                    # is still recoverable. A missing proof or dependency is
                    # not silently downgraded by this exception.
                    adopted[name] = pending_after_unavailable_manifest(name, entry, row)
                    continue
                count, size = release.manifest['source']['files'], release.manifest['source']['logical_bytes']
                if row.get('source_files') != count or row.get('logical_bytes') != size:
                    raise SnapshotError('accepted migration proof does not cover its exact fixed release')
                # SQLite side releases are part of the original acceptance too.
                for database in row.get('publication', {}).get('sqlite_states', []):
                    fixed_proof(authority, database, source_directory, target_directory)
                bindings = manifest_source_links(release)
                for binding in source_link_dependencies(bindings):
                    fixed_proof(authority, binding, source_directory, target_directory)
                if bindings:
                    link_path = source_directory / (name + '.source-links.json')
                    if row.get('source_links_recovery_receipt') != str(link_path):
                        raise SnapshotError('accepted source-link receipt escaped its original proof owner')
                    link_raw, link_proof = control(link_path, 1024**2)
                    if (link_proof.get('contract') != CONTRACT
                            or link_proof.get('snapshot_id') != row['snapshot_id']
                            or link_proof.get('manifest_sha256') != release.manifest_sha256
                            or link_proof.get('bindings') != bindings
                            or link_proof.get('all_fixed_dependencies_recovered') is not True
                            or link_proof.get('unsafe_absolute_links_materialized') is not False):
                        raise SnapshotError('accepted source-link receipt lacks its complete fixed dependency closure')
                    proofs[target_directory / link_path.name] = link_raw
                copied['adopted_verification'] = {'contract': 'unchanged_fixed_migration_proof_v1',
                    'original_operation': str(operation), 'original_plan_sha256': current['plan_sha256'],
                    'original_receipt': str(path), 'receipt_sha256': hashlib.sha256(raw).hexdigest(),
                    'scope': 'previous_fixed_release_full_reconstruction_not_new_payload_or_NAS_verification'}
                carried.append(name)
            elif row['state'] == 'migration_committed':
                authority = cold if entry['publish'] else private_history_root(cold, policy, initialize=False)
                path = Path(row['migration_commit_receipt'])
                if not path.is_relative_to(operation):
                    raise SnapshotError('migration acceptance receipt escapes its operation')
                try:
                    fixed = resolve_packed_snapshot_id(authority, name, row['snapshot_id'], require_objects=False)
                except FileNotFoundError as error:
                    if not missing_own_manifest(error, authority, name, row):
                        raise
                    adopted[name] = pending_after_unavailable_manifest(name, entry, row)
                    continue
                raw, acceptance = control(path, 1024**2)
                if (acceptance.get('contract') != MIGRATION_COMMIT_CONTRACT
                        or acceptance.get('dataset') != name or acceptance.get('snapshot_id') != row['snapshot_id']
                        or acceptance.get('manifest_sha256') != row['manifest_sha256']
                        or row['manifest_sha256'] != fixed.manifest_sha256
                        or acceptance.get('encoded_members_present_at_expected_size') is not True
                        or acceptance.get('full_original_file_reconstruction_verified') is not False):
                    raise SnapshotError('migration acceptance does not cover its fixed archive')
                proofs[Path('migration-commits') / f'{name}.json'] = raw
            elif row['state'] in ('processing', 'recovery'):
                copied.update(state='waiting_retry', retry_at_unix=0,
                    previous_operation_interruption={'operation': str(operation),
                        'reason': 'original_exclusive_operation_owner_released'})
            adopted[name] = copied
        proof_bytes += sum(map(len, proofs.values()))
        if proof_bytes > 64 * 1024**2:
            raise SnapshotError('pending source transition exceeds its bounded metadata admission')
        identity = _identity({'catalog': entries, 'policy': policy})
        destination = root / 'operations' / (identity[:16] + '-' + uuid.uuid4().hex)
        transition = {'contract': 'source_catalog_contract_transition_v1', 'state': 'prepared',
            'original_operation': str(operation), 'original_plan_sha256': current['plan_sha256'],
            'original_progress_sha256': hashlib.sha256(progress_raw).hexdigest(),
            'plan_sha256': identity, 'operation_directory': str(destination),
            'changed_sources': sorted(changed), 'added_sources': sorted(added),
            'added_data_roots': sorted(extra_roots),
            'adopted_verified_sources': sorted(carried),
            'source_files_deleted': 0, 'NAS_acceptance': False, 'new_source_payload_verification': False}
        deadline = current.get('preserved_cycle_deadline_unix')
        if current.get('state') in COMMITTED_STATES:
            deadline = current['next_cycle_unix']
        if deadline is not None:
            transition['preserved_cycle_deadline_unix'] = deadline
        # Complete bounded controls before exposing the new current pointer.
        # Failure preserves the old operation and any new incomplete preparation.
        with _operation_owner(destination):
            _require_capture_headroom(destination, proof_bytes * 2)
            atomic_write_bytes(destination / 'previous-plan.json', plan_raw)
            atomic_write_bytes(destination / 'previous-progress.json', progress_raw)
            atomic_write_json(destination / 'transition.json', transition)
            for relative, raw in proofs.items():
                target = destination / relative
                atomic_write_bytes(target, raw)
            for name in carried:
                directory = destination / 'recovery' / 'adopted' / name
                adopted[name]['recovery_receipt'] = str(directory / (name + '.json'))
                if 'source_links_recovery_receipt' in adopted[name]:
                    adopted[name]['source_links_recovery_receipt'] = str(directory / (name + '.source-links.json'))
            for name, row in adopted.items():
                if row['state'] == 'migration_committed':
                    row['migration_commit_receipt'] = str(destination / 'migration-commits' / f'{name}.json')
            atomic_write_json(destination / 'plan.json', {'contract': CONTRACT, 'plan_sha256': identity,
                'catalog': entries, 'policy': policy, 'source_retirement': False})
            atomic_write_json(destination / 'progress.json', {'contract': CONTRACT,
                'plan_sha256': identity, 'state': 'processing', 'created_at_utc': _now(),
                'source_count': len(entries), 'source_retirement': False,
                'nas_acceptance': 'original_lifecycle_owner_not_this_operation',
                'verified_datasets': len(carried), 'datasets': adopted,
                'catalog_transition': transition})
        return transition


_FINMIND_HANDOFF_PHASES = frozenset({
    'checking_finmind_readers', 'switching_finmind_readers',
    'verifying_finmind_readers', 'retiring_finmind_history_C',
})


def _advance_finmind_handoff(result: dict) -> bool:
    from scripts.prepare_finmind_cold_history import resume_verified

    try:
        handoff = resume_verified()
    except (SnapshotError, OSError, sqlite3.Error, ValueError):
        result['finmind_history_retry_pending'] = True
        return False
    if isinstance(handoff,dict) and handoff.get('phase') in _FINMIND_HANDOFF_PHASES:
        delay = 60 if handoff.get('cutover_blocker') else 1
        result['next_poll_seconds'] = min(result.get('next_poll_seconds',delay),delay)
        return not handoff.get('cutover_blocker')
    return False


def advance_catalog_versions(repo: Path, configuration: dict, *, now: float | None = None,
                             stop_requested=None, activity_prepare=None) -> dict:
    """Run the catalog transaction, then its enrolled local preparation under the operation lease."""
    scheduled = []
    try:
        result = _advance_catalog_versions(repo, configuration, now=now, stop_requested=stop_requested,
                                           schedule_local_snapshot=scheduled.append, activity_prepare=activity_prepare)
    except _MigrationOwnerBusy:
        # A scheduled D readback or E retirement can hold this exact journal.
        # The same workflow will poll it again without a failed activity.
        return {"state": "waiting_migration_owner"}
    if stop_requested and stop_requested():
        return result
    if scheduled:
        # The enrolled local snapshot validates its own exclusive operation
        # and intent. Its native copy and integrity check need no global gate.
        with (activity_prepare() if activity_prepare is not None else nullcontext()):
            result["next_poll_seconds"] = scheduled[0]()
    if (not (stop_requested and stop_requested()) and result.get('state') != 'disabled'
            and repo == Path(__file__).resolve().parents[2]
            and Path(configuration['state_root'])/'dataset-versions' == MIGRATION_OPERATIONS.parent
            and Path(configuration['cold_root']) == Path('/srv/stockagent-packed')):
        # The catalog transaction and its D owner are already released. A
        # restart or a busy local history lock cannot lose this follow-up.
        if result.get('state') != 'advancing_finmind_history':
            _advance_finmind_handoff(result)
    return result


def _advance_catalog_versions(repo, configuration, *, now, stop_requested, schedule_local_snapshot, activity_prepare=None):
    """One bounded source step for the existing Temporal storage worker.

    No market API, new scheduler/service, external export or moving-latest
    recovery is introduced. The all-source plan is persisted before first I/O.
    After a fully verified cycle the next full check is daily, not every poll.
    """
    from scripts.publish_data_releases import _load_catalog
    from stockagent.data_sync.dataset_version_layout import version_policy
    document = json.loads((repo / "configs/columnar_storage.json").read_text())
    settings = document.get("dataset_version_lifecycle", {})
    if settings.get("enabled") is not True:
        return {"state": "disabled"}
    interval, retry = settings.get("completed_cycle_interval_seconds"), settings.get("busy_retry_seconds")
    refresh_interval = settings.get('whole_root_refresh_interval_seconds')
    from stockagent.data_sync.archive_schedule import validate_window, allows_start, next_due
    from stockagent.data_sync.local_migration_window import policy as migration_window_policy, restore_waiver
    configured_window = validate_window(settings.get('daily_merge_window'))
    if (type(interval) is not int or not 3600 <= interval <= 7 * 86400
            or type(retry) is not int or not 10 <= retry <= 300
            or (refresh_interval is not None and
                (type(refresh_interval) is not int or not 3600 <= refresh_interval <= 7*86400))
            or settings.get("completed_source_budget_per_activity") != 1
            or settings.get("attempted_source_budget_per_activity") != 1
            or settings.get("state_directory") != "dataset-versions"):
        raise SnapshotError("invalid dataset version lifecycle bounds")
    cold = Path(configuration["cold_root"]).absolute()
    _check_packed_read_authority(cold)
    root = Path(configuration["state_root"]).absolute() / settings["state_directory"]
    local = root == MIGRATION_OPERATIONS.parent and cold == Path('/srv/stockagent-packed')
    if local and repo == Path(__file__).resolve().parents[2] and not (stop_requested and stop_requested()):
        # Finish advancing the one-time reader cutover in its existing 45-second waves.
        # Entering the next multi-hour source after every wave strands the already verified C copies.
        handoff = {'state':'advancing_finmind_history'}
        if _advance_finmind_handoff(handoff):
            return handoff
    window_mode = migration_window_policy()['mode'] if local else 'scheduled'
    continuous_migration = window_mode == 'continuous'
    daily_window = None if continuous_migration else configured_window
    catalog = _load_catalog(repo / "configs/data_sync/packed_datasets.json")
    policy = version_policy(repo)
    entries = migration_entries(repo, catalog, policy)
    _pending_source_priorities(settings.get('pending_source_priority', ()), entries)
    plan = _identity({"catalog": entries, "policy": policy})
    observed = time.time() if now is None else now
    refresh_allowed = bool(refresh_interval is not None)
    refresh_stop = lambda: False
    if refresh_allowed and cold == Path('/srv/stockagent-packed'):
        from stockagent.control.lakehouse import _trading_priority_window
        refresh_allowed = continuous_migration or not _trading_priority_window()
        if continuous_migration:
            refresh_stop = lambda: migration_window_policy()['mode'] != 'continuous' and _trading_priority_window()
        else:
            refresh_stop = _trading_priority_window
    resume_armed_daily = (refresh_allowed and cold == Path('/srv/stockagent-packed')
                          and (continuous_migration or window_mode == 'scheduled'
                               and settings.get('ordinary_history_migration_catchup') is True))
    refresh_allowed = refresh_allowed and allows_start(observed, daily_window)
    if local:
        from stockagent.data_sync.archive_schedule import return_capacity_turn
        delay,_ = return_capacity_turn(observed)
        if delay:
            # The existing funding worker is already waiting on this inode.
            # Return before taking it. Temporal preserves the original operation,
            # wakes independently and retries even if the funding process exits.
            return {"state":"waiting_archive_capacity_turn","next_poll_seconds":delay}
    with _operation_owner(root) as version_owner:
        current_path = root / "current.json"
        current = json.loads(current_path.read_text()) if current_path.exists() else None
        mode_changed = current and bool(current.get('continuous_migration')) != continuous_migration
        if current and (mode_changed or configured_window is not None and current.get('daily_merge_window') != configured_window):
            # Timing changes never replace an in-flight exact source or its
            # durable preparation. A completed rolling deadline may advance.
            current['daily_merge_window'] = configured_window
            current['continuous_migration'] = continuous_migration
            if current.get('state') in COMMITTED_STATES:
                current['next_cycle_unix'] = next_due(None, observed, daily_window) if daily_window else observed
            atomic_write_json(current_path, current)
        transition = None
        committed_recovery_only = False
        finish_catalog_plan_sha256 = None
        allowed_unchanged_pending = None
        # Coordination policy changes neither the accepted bytes nor their
        # source scope. Complete an in-flight original plan, and preserve a
        # completed cycle's deadline instead of immediately rereading every
        # source just because a reader's lock mode changed. At the deadline a
        # new exact plan adopts the revised catalog normally.
        if (current and current.get('plan_sha256') != plan
                and (current.get('state') not in COMMITTED_STATES
                     or observed < current['next_cycle_unix'])):
            frozen = _inflight_lock_only_catalog(repo, root, current, catalog, policy)
            if frozen is not None:
                if current.get('deferred_catalog_plan_sha256') != plan:
                    current['deferred_catalog_plan_sha256'] = plan
                    atomic_write_json(current_path, current)
                catalog, plan = frozen, current['plan_sha256']
            else:
                transition = _catalog_contract_transition(
                    repo, root, current, catalog, policy, cold,
                    allow_deferred=_recovery_paused(
                        Path(configuration['state_root']).absolute()/'dataset-recovery-migration-pause.json'))
                if transition is not None and transition['state'] == 'finish_original_committed_recovery':
                    current['deferred_catalog_plan_sha256'] = plan
                    atomic_write_json(current_path, current)
                    if _recovery_paused(Path(configuration['state_root']).absolute()/'dataset-recovery-migration-pause.json'):
                        # Recovery is intentionally deferred by the user. Do
                        # not make that one fixed snapshot prevent publication
                        # of sources whose original contracts are unchanged.
                        # Changed and newly enrolled sources still wait for
                        # the versioned transition; no acceptance is implied.
                        latest_entries = {e['dataset']: e for e in migration_entries(repo, catalog, policy)}
                        frozen_entries = {e['dataset']: e for e in migration_entries(repo, transition['catalog'], transition['policy'])}
                        allowed_unchanged_pending = frozenset(name for name, entry in frozen_entries.items()
                                                              if name not in transition['changed_sources'] and latest_entries.get(name) == entry)
                    catalog, plan = transition['catalog'], current['plan_sha256']
                    finish_catalog_plan_sha256 = plan
                    transition = None
                    committed_recovery_only = allowed_unchanged_pending is None
        if (refresh_interval is not None and policy['roots'] and current
                and current.get('plan_sha256') == plan and current.get('state') in COMMITTED_STATES
                and observed >= current['next_cycle_unix']):
            if not refresh_allowed:
                scheduled_wait = daily_window is not None and not allows_start(observed, daily_window)
                return {'state': 'waiting_daily_archive_window' if scheduled_wait else 'waiting_trading_priority',
                        'reason': 'daily_archive_window' if scheduled_wait else 'tw_day_trade_priority_window',
                        'source_count': current['source_count'],
                        'verified_datasets': current['verified_datasets'], 'next_poll_seconds': 60}
            # Keep the existing fixed operation and its retained evidence;
            # refresh one whole-root owner rather than adopting the old head.
            current['state'] = 'processing'
        if (current is None or current.get("plan_sha256") != plan
                or (current.get("state") in COMMITTED_STATES and observed >= current["next_cycle_unix"])):
            current = {"contract": CONTRACT, "plan_sha256": plan, "state": "processing",
                "operation_directory": (transition['operation_directory'] if transition is not None else
                    str(root / "operations" / (plan[:16] + "-" + uuid.uuid4().hex))),
                "created_at_utc": _now(), "shared_export_permissions_changed": False,
                'continuous_migration':continuous_migration, 'daily_merge_window':configured_window}
            if transition is not None:
                current['adopted_verified_sources'] = transition['adopted_verified_sources']
                if 'preserved_cycle_deadline_unix' in transition:
                    current['preserved_cycle_deadline_unix'] = transition['preserved_cycle_deadline_unix']
            atomic_write_json(current_path, current)
        elif current.get("state") in COMMITTED_STATES:
            return {"state": "waiting_next_daily_cycle", "verified_datasets": current["verified_datasets"],
                    "source_count": current["source_count"], "next_cycle_unix": current["next_cycle_unix"],
                    **({'deferred_catalog_plan_sha256': current['deferred_catalog_plan_sha256']}
                       if 'deferred_catalog_plan_sha256' in current else {})}
        permit_refresh = refresh_allowed and not committed_recovery_only and allowed_unchanged_pending is None
        from stockagent.data_sync.archive_schedule import SOURCE_PUBLICATION_RUNWAY
        verify_scoped = frozenset(SOURCE_PUBLICATION_RUNWAY) if cold == Path('/srv/stockagent-packed') else frozenset()
        original_binding = (current['operation_directory'], current['plan_sha256'])
        args = SimpleNamespace(sync_root=cold, migration_state=Path(current["operation_directory"]),
            node_id=None, retry_seconds=retry, maximum_passes=1, watch=False,
            schedule_local_snapshot=(schedule_local_snapshot if root == MIGRATION_OPERATIONS.parent
                                     and cold == Path('/srv/stockagent-packed') else None),
            maximum_completed_sources=1, retire_staging=True,
            maximum_attempted_sources=1,
            check_first_release_idle=current.get('state') == 'processing',
            pending_source_priority=settings.get('pending_source_priority', ()),
            finish_catalog_plan_sha256=finish_catalog_plan_sha256,
            committed_recovery_only=committed_recovery_only,
            allowed_unchanged_pending_datasets=allowed_unchanged_pending,
            recovery_pause_path=Path(configuration['state_root']).absolute()/'dataset-recovery-migration-pause.json',
            stop_requested=stop_requested if stop_requested is not None else lambda: False,
            recover_missing_base_objects=False, source_lock_fd=None,
            whole_root_refresh_interval_seconds=refresh_interval,
            whole_root_refresh_daily_window=daily_window,
            whole_root_refresh_allowed=permit_refresh,
            continuous_migration=continuous_migration,
            migration_restore_waiver=restore_waiver() if continuous_migration else None,
            verify_source_publications=verify_scoped,
            resume_armed_daily=(resume_armed_daily and not committed_recovery_only and allowed_unchanged_pending is None),
            whole_root_refresh_stop_requested=refresh_stop,
            whole_root_refresh_observed_epoch=observed if now is not None else None)
        deferred_public = set()
        args.deferred_public_refresh = deferred_public
        if root == MIGRATION_OPERATIONS.parent and cold == Path('/srv/stockagent-packed'):
            args.local_census_turn = lambda waiting: _local_census_turn(
                version_owner, current_path, original_binding, stopped=args.stop_requested, waiting=waiting,
                activity_prepare=activity_prepare)
            if activity_prepare is not None:
                args.journal_preparation = args.local_census_turn
        result = migrate_catalog(repo, args, catalog)
        if args.stop_requested():
            return {**{key: current[key] for key in ('state','source_count','verified_datasets','plan_sha256')},
                    'next_poll_seconds':retry}
        live = json.loads(current_path.read_bytes())
        if (live.get('operation_directory'), live.get('plan_sha256')) != original_binding:
            raise PackedPublicationBusy('original operation changed before recording the publication turn')
        current.update(state=result["state"], verified_datasets=result["verified_datasets"],
                       source_count=result["source_count"], updated_at_utc=_now())
        if 'migration_committed_datasets' in result:
            current['migration_committed_datasets'] = result['migration_committed_datasets']
        if result["state"] in COMMITTED_STATES:
            choices = []
            if refresh_interval is not None:
                choices, _, _ = _whole_root_refresh_schedule(repo, entries, policy, result['datasets'],
                    observed=observed, interval=refresh_interval, daily_window=daily_window)
            current["next_cycle_unix"] = (max(observed, choices[0][0]) if choices else
                current.get('preserved_cycle_deadline_unix', observed + interval))
        if result.get('whole_root_refresh'):
            current['whole_root_refresh'] = result['whole_root_refresh']
        if (not getattr(args, 'first_release_idle', False)
                or any(current.get(k) != live.get(k) for k in set(current) | set(live) if k != 'updated_at_utc')):
            atomic_write_json(current_path, current)
        # Host paths and licensed source metadata stay in the local journal,
        # not in Temporal history or a public dashboard.
        # Hand off immediately when another source is eligible. Busy sources
        # have individual deadlines; never hot-poll them to remove a blanket
        # 30-second delay, or hold the operation lock while sleeping.
        recovery_paused = not continuous_migration and _recovery_paused(args.recovery_pause_path)
        resumed = set(result.get('whole_root_refresh', {}).get('resuming_armed_sources', ()))
        held_archive = {name for name, row in result['datasets'].items() if archived_refresh_held(name, row)}
        # An in-flight recovery can retain a smaller plan than the live catalog.
        unissued = {entry['dataset'] for entry in entries if entry['dataset'] == 'us-shioaji-history'
                    and _unissued_us_history(entry, result['datasets'].get(entry['dataset'], {}))}
        pending = [row for name, row in result['datasets'].items() if row['state'] not in COMMITTED_STATES
                   and name not in held_archive and name not in unissued and name not in deferred_public
                   and not (recovery_paused and name not in verify_scoped and row.get('state') == 'recovery_deferred_user_migration')
                   and not (row.get('freshness_refresh') and 'snapshot_id' not in row and not permit_refresh and name not in resumed)
                   and (not committed_recovery_only or 'snapshot_id' in row)
                   and (allowed_unchanged_pending is None or 'snapshot_id' in row
                        or name in allowed_unchanged_pending)]
        poll_clock = time.time()
        held_refresh = any(row.get('freshness_refresh') and 'snapshot_id' not in row and not permit_refresh
                           for row in result['datasets'].values())
        default_delay = retry if (recovery_paused and result['state'] not in COMMITTED_STATES
                                  or held_refresh or held_archive or unissued or deferred_public) else 0
        remaining = min((row.get('retry_at_unix', 0) - poll_clock for row in pending), default=default_delay)
        delay = min(retry, max(0, math.ceil(remaining)))
        if refresh_interval is not None and permit_refresh:
            choices, _, _ = _whole_root_refresh_schedule(repo, entries, policy, result['datasets'],
                observed=observed, interval=refresh_interval, daily_window=daily_window)
            if choices and choices[0][0] <= observed:
                delay = 0  # An unrelated due root can proceed despite another retry.
        return {**{key: current[key] for key in ("state", "source_count", "verified_datasets", "plan_sha256")},
                'next_poll_seconds': delay}
