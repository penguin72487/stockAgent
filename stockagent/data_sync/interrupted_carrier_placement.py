"""Keep one identified failed transport stream exact while D needs write room."""
from __future__ import annotations

from contextlib import nullcontext
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import time

from stockagent.data_sync import local_migration_window, workspace_volume
from stockagent.data_sync.completed_forward_capacity import reserve_capacity
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_bytes
from stockagent.data_sync.materialized_cache import process_references_many
from stockagent.data_sync.packed_snapshots import _try_publication_lock


CONTRACT = 'stockagent.interrupted_carrier_placement.v1'
STATE = Path('/var/lib/stockagent-storage-pressure/interrupted-carrier-placement.json')
OBSERVATION = STATE.with_name('interrupted-carrier-observation.json')
BATCH = '20261004T092245-37019868fb81'
NAME = 'markets.tar.zst.partial'
SIZE = 30_042_815_336
SHA256 = 'fdc9ee3fd4b656b80a0616062e8e2f30f281d4bd6d83d82bd33babe60914d89c'
RECEIVED_SHA256 = '0a4e298a81a0c17164fb14acf48165b6719a2f5f724ef90a859f30cf8559feaf'
D_VOLUME = Path('/srv/stockagent-d-volume')
E_VOLUME = Path('/mnt/e')
D = D_VOLUME/'stockagent-cold-primary/remote-artifact-incoming'/BATCH/NAME
E = E_VOLUME/'StockAgent/migration-interrupted-carrier'/BATCH/NAME
ORIGINAL = [281474976877274, SIZE, 1791108003276196900, 1791108003276196900, 1, 0o600]
LOCK_ROOT = Path('/run/lock')
D_FLOOR = 32 * 1024**3
D_WAKE_TARGET = 39_305_674_752
KNOWN_STATES = {'copying', 'ready_to_retire', 'on_E', 'returned'}
DISCARD_CONTRACT = 'stockagent.interrupted_carrier_disposition.v1'


def _disposition_path(journal):
    return journal.with_name(journal.name + '.disposition.json')


def _require_discarded_names_absent():
    # A newly created file is never authorized by a previous disposition.
    for path in (D, E):
        for name in (path, path.with_name(path.name + '.copying')):
            try:
                name.lstat()
            except FileNotFoundError:
                continue
            raise SnapshotError('retired_interrupted_carrier_path_reappeared')


def record_permanent_disposition(*, previous_sha256: str, retirement: dict) -> None:
    """Close only the named E04 transfer after the exclusive native unlink.

    The caller owns the existing organizer and transport locks. No removal
    occurs here. Preserve the original placement journal for audit.
    """
    removed = retirement.get('files')
    expected_path = 'E:\\' + str(E.relative_to(E_VOLUME)).replace('/', '\\')
    row, sha = local_migration_window._private_document(STATE)
    if (not sha or sha != previous_sha256 or row != _journal() or row.get('state') != 'on_E'
            or retirement.get('id') != 'E04' or retirement.get('verified') is not True
            or retirement.get('backup_created') is not False
            or not isinstance(removed, list) or len(removed) != 1 or not isinstance(removed[0], dict)
            or removed[0].get('path') != expected_path or removed[0].get('sha') != SHA256
            or removed[0].get('length') != SIZE or removed[0].get('ticks') != _ticks(row['target_signature'])):
        raise SnapshotError('interrupted_carrier_disposition_identity_differs')
    _require_discarded_names_absent()
    disposition = {'contract': DISCARD_CONTRACT, 'state': 'discarded', 'batch': BATCH,
                   'sha256': SHA256, 'bytes': SIZE, 'placement_sha256': sha,
                   'observed_at_epoch': time.time(), 'retirement': retirement}
    marker = _disposition_path(STATE)
    if os.path.lexists(marker):
        raise SnapshotError('interrupted_carrier_disposition_already_exists')
    atomic_write_bytes(marker, json.dumps(disposition, sort_keys=True).encode(), mode=0o600)
    if _journal().get('state') != 'discarded':
        raise SnapshotError('interrupted_carrier_disposition_not_durable')


def _signature(path):
    if path.resolve(strict=True) != path:
        raise SnapshotError('interrupted_carrier_path_redirected')
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise SnapshotError('interrupted_carrier_not_single_regular_file')
    return [info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_nlink,
            stat.S_IMODE(info.st_mode)]


def _ticks(signature):
    nanos = signature[2]
    if nanos % 100:
        raise SnapshotError('interrupted_carrier_windows_clock_differs')
    return 621355968000000000 + nanos // 100


def _journal(path=None):
    path = STATE if path is None else path
    marker = _disposition_path(path)
    if not os.path.lexists(path):
        if os.path.lexists(marker):
            raise SnapshotError('interrupted_carrier_missing_original_journal')
        return {}
    row, digest = local_migration_window._private_document(path)
    state, direction = row.get('state'), row.get('direction')
    if (row.get('contract') != CONTRACT or not isinstance(state, str) or state not in KNOWN_STATES
            or direction not in ('to_e', 'to_d') or row.get('sha256') != SHA256 or row.get('bytes') != SIZE
            or state == 'on_E' and direction != 'to_e' or state == 'returned' and direction != 'to_d'
            or (state in {'ready_to_retire', 'on_E', 'returned'} and
                row.get('destination_sha256_verified') is not True)):
        raise SnapshotError('interrupted_carrier_journal_invalid')
    if 'funded_D_generation' in row and (
            re.fullmatch(r'[0-9a-f]{64}', str(row.get('funded_D_generation'))) is None
            or re.fullmatch(r'[a-z0-9][a-z0-9-]{0,127}', str(row.get('funded_D_dataset'))) is None
            or re.fullmatch(r'[0-9a-f]{64}', str(row.get('previous_placement_receipt_sha256'))) is None):
        raise SnapshotError('interrupted_carrier_funding_binding_invalid')
    if os.path.lexists(marker):
        done, signature = local_migration_window._private_document(marker)
        if (not signature or not digest or state != 'on_E' or done.get('contract') != DISCARD_CONTRACT
                or done.get('state') != 'discarded' or done.get('batch') != BATCH
                or done.get('sha256') != SHA256 or done.get('bytes') != SIZE
                or done.get('placement_sha256') != digest):
            raise SnapshotError('interrupted_carrier_disposition_invalid')
        _require_discarded_names_absent()
        return done
    return row


def pending_return():
    try:
        row = _journal()
    except SnapshotError:
        return None
    return int(bool(row) and row['state'] not in ('returned', 'discarded'))


def _return_reserve(final):
    from stockagent.data_sync import packed_object_placement as placement
    from stockagent.data_sync.archive_capacity_recovery import read_source_publication_requirement
    from stockagent.data_sync.frozen_sqlite_compaction import measured_install_reserve
    from stockagent.data_sync.packed_archive_headroom import prepared_install_reservation

    now = time.time()
    workspace = placement.WORKSPACE
    prepared = max(prepared_install_reservation(workspace, now), measured_install_reserve(workspace))
    source = read_source_publication_requirement(free=0, wave=SIZE, now=now) or {}
    return prepared + max(D_FLOOR if final else D_WAKE_TARGET, source.get('D_source_target_bytes', 0))


def _return_fits(free_d, *, final):
    if free_d < D_FLOOR + SIZE:
        return False
    if not final:
        from stockagent.data_sync import packed_object_placement as placement
        from stockagent.data_sync.packed_archive_headroom import workspace_request

        policy = placement.load_policy() or {}
        goal = workspace_request(policy) if policy.get('cold_residency') == 'D' else None
        if not goal or shutil.disk_usage('/mnt/e').free >= goal['available_bytes']:
            return False
    return free_d >= SIZE + _return_reserve(final)


def _reopen_for_sealed_install(row, free_d, policy):
    """Revolve a verified D return only for an actual, fundable E-only generation."""
    if (row.get('state') != 'returned' or row.get('request_sha256') != policy.get('request_sha256')
            or not row.get('request_sha256') or policy.get('mode') != 'continuous'
            or policy.get('drive_return_only') or row.get('destination_sha256_verified') is not True):
        return None
    from stockagent.data_sync import archive_capacity_recovery, packed_object_placement
    demand = archive_capacity_recovery.read_prepared_requirement(
        packed_object_placement.WORKSPACE, free=free_d, wave=SIZE, now=time.time()) or {}
    gap = demand.get('prepared_shortfall_bytes')
    if (demand.get('prepared_E_only_priority') is not True or type(gap) is not int or gap <= 0
            or gap > SIZE or row.get('funded_D_generation') == demand['prepared_manifest_sha256']):
        return None
    if _signature(D) != row.get('target_signature') or D.stat().st_blocks*512 < gap:
        return None
    return {'funded_D_dataset':demand['prepared_dataset'], 'funded_D_generation':demand['prepared_manifest_sha256'],
            'D_shortfall_at_admission_bytes':gap}


def _sealed_install_pending(row):
    if not row.get('funded_D_generation'):
        return False
    from stockagent.data_sync import packed_object_placement, staged_head_capacity_relief
    name, sha = row['funded_D_dataset'], row['funded_D_generation']
    workspace = packed_object_placement.WORKSPACE
    stage = workspace/'migration/stream-source-repack-v1'/name/sha
    try:
        proof = packed_object_placement.regular_document(stage/staged_head_capacity_relief.JOURNAL, limit=128*1024)
    except FileNotFoundError:
        return True
    private = proof.get('private', False)
    if (proof.get('contract') != staged_head_capacity_relief.CONTRACT or proof.get('dataset') != name
            or proof.get('old_manifest_sha256') != sha or type(private) is not bool):
        return True
    return staged_head_capacity_relief.committed_install_receipt(workspace,name,sha,private=private) is None


def physical_return_due():
    row = _journal()
    if row.get('state') == 'on_E':
        return not _sealed_install_pending(row) and _return_fits(shutil.disk_usage(D.parent).free, final=False)
    if row.get('state') == 'returned':
        return bool(_reopen_for_sealed_install(row, shutil.disk_usage(D.parent).free, local_migration_window.policy()))
    if row.get('direction') == 'to_e' and row.get('funded_D_generation'):
        return row['state'] in {'copying', 'ready_to_retire'}
    if row.get('direction') == 'to_d':
        if row['state'] == 'ready_to_retire':
            return True
        if row['state'] == 'copying':
            copied = status().get('copied_bytes')
            if type(copied) is not int or not 0 <= copied <= SIZE:
                return False
            remaining = SIZE - copied
            return shutil.disk_usage(D.parent).free >= remaining + _return_reserve(
                bool(local_migration_window.policy().get('drive_return_only')))
    return False


def wake_return_if_ready():
    """Reuse the existing pressure owner when the final D write fits."""
    try:
        row = _journal()
        last_check = OBSERVATION.stat().st_mtime if OBSERVATION.is_file() else 0
        if (row.get('state') != 'on_E' or time.time()-last_check < 120 or _sealed_install_pending(row)
                or not _return_fits(shutil.disk_usage(D.parent).free, final=True)):
            return
    except (OSError, SnapshotError):
        return
    from stockagent.data_sync.archive_capacity_recovery import wake_consumer
    wake_consumer('stockagent-storage-pressure.service')


def status():
    """Local metadata only. The dashboard never hashes a payload."""
    row = _journal()
    if not row:
        return row
    phase = row['state']
    if phase == 'discarded':
        return {'state': phase, 'bytes': SIZE, 'copied_bytes': 0, 'observed_at_epoch': row['observed_at_epoch']}
    if phase == 'returned':
        return {**row, 'copied_bytes': SIZE}
    target = E if row['direction'] == 'to_e' else D
    partial = target.with_name(target.name+'.copying')
    done = 0
    for path in (target, partial):
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and 0 <= info.st_size <= SIZE:
            done = info.st_size
            break
    try:
        observation = OBSERVATION.stat()
    except FileNotFoundError:
        observation = None
    failure = None
    if observation is not None and observation.st_mtime >= row['observed_at_epoch']:
        value = json.loads(OBSERVATION.read_bytes())
        if isinstance(value, dict) and value.get('state') == 'deferred':
            from stockagent.data_sync.windows_cold_io import retryable_interop_startup
            text = value.get('reason', '')
            failure = ('interrupted_carrier_native_bridge' if retryable_interop_startup(text.encode())
                       or 'no verified local wsl interop bridge' in text.lower() else
                       'physical_capacity' if 'capacity' in text or 'headroom' in text else
                       'scratch_owner_busy' if 'owner busy' in text or 'in_use' in text else
                       'retirement_identity')
    return {**row, 'copied_bytes':SIZE if phase == 'on_E' else done, 'failure':failure}


def reconcile(*, apply):
    """The hourly pressure owner resumes a copy or verifies an existing receipt."""
    if not (request := local_migration_window.restore_waiver()):
        return {'state': 'inactive'}
    row = _journal()
    if row.get('state') == 'discarded':
        return {'state': 'discarded', 'sha256': SHA256, 'bytes': SIZE}
    policy = local_migration_window.policy()
    free_d = shutil.disk_usage(D.parent).free
    funding = _reopen_for_sealed_install(row, free_d, policy)
    if row.get('state') == 'returned' and not funding:
        return row
    if not row and (free_d >= D_WAKE_TARGET or policy.get('drive_return_only')):
        return {'state': 'not_needed'}
    if row and row.get('request_sha256') != request:
        raise SnapshotError('interrupted_carrier_request_changed')
    if row.get('state') == 'on_E' and (_sealed_install_pending(row)
            or not _return_fits(free_d, final=bool(policy.get('drive_return_only')))):
        return row
    if not apply:
        return {'state': 'planned', 'bytes': SIZE, 'D_free_bytes': free_d,
                'E_physical_free_bytes': shutil.disk_usage('/mnt/e').free}
    with _try_publication_lock(LOCK_ROOT/'stockagent-vast-bulk-organizer.lock'):
        if _journal() != row:
            raise SnapshotError('interrupted_carrier_journal_changed')
        try:
            return _migrate(row, request, free_d, funding=funding)
        except SnapshotError as error:
            from stockagent.data_sync.windows_cold_io import forget_interop_admission, retryable_interop_startup
            if retryable_interop_startup(str(error).encode()):
                forget_interop_admission()
            raise  # Re-enter through the durable transaction on the next owner turn.


def _migrate(row, request, free_d, *, funding=None):
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    from stockagent.data_sync.workspace_volume import ROOT, native

    _check_d_primary_mount(Path('/srv/stockagent-packed'))
    workspace_volume.check(physical=True)
    if not E_VOLUME.is_mount() or E_VOLUME.is_symlink():
        raise SnapshotError('interrupted_carrier_e_volume_unavailable')
    received = D.parent/'markets.receipt.json'
    if (received.is_symlink() or received.stat().st_size > 1024 * 1024
            or hashlib.sha256(received.read_bytes()).hexdigest() != RECEIVED_SHA256):
        raise SnapshotError('interrupted_carrier_original_receipt_differs')
    direction = 'to_e' if funding or not row else row['direction']
    if row.get('state') == 'on_E':
        direction = 'to_d'
    source, target = (D, E) if direction == 'to_e' else (E, D)
    alias = Path('/mnt/d')/D.relative_to(D_VOLUME)
    stage = target.with_name(target.name+'.copying')
    existing = row.get('state') in {'copying', 'ready_to_retire'}
    if existing:
        source_signature = row['source_signature']
    else:
        source_signature = row['target_signature'] if row else ORIGINAL
    if funding or row.get('state') == 'on_E':
        previous, digest = local_migration_window._private_document(STATE)
        if previous != row or not digest:
            raise SnapshotError('interrupted_carrier_previous_receipt_differs')
        archive = STATE.parent/'interrupted-carrier-receipts'/f'{digest}.json'
        if archive.parent.resolve() != archive.parent:
            raise SnapshotError('interrupted_carrier_receipt_directory_redirected')
        raw = STATE.read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise SnapshotError('interrupted_carrier_previous_receipt_differs')
        if os.path.lexists(archive):
            if local_migration_window._private_document(archive)[1] != digest:
                raise SnapshotError('interrupted_carrier_archived_receipt_differs')
        else:
            atomic_write_bytes(archive, raw, mode=0o600)
        row = {**row, 'previous_placement_receipt_sha256':digest, **(funding or {})}
    def publish(state, **fields):
        row.update(contract=CONTRACT, bytes=SIZE, sha256=SHA256, state=state,
                   request_sha256=request, direction=direction, source_signature=source_signature,
                   observed_at_epoch=time.time(), **fields)
        atomic_write_bytes(STATE, (json.dumps(row, sort_keys=True)+'\n').encode(), mode=0o600)

    # A crash between the final unlink and receipt publication is idempotent.
    if not os.path.lexists(source):
        if row.get('state') != 'ready_to_retire' or _signature(target) != row['target_signature']:
            raise SnapshotError('interrupted_carrier_source_absent_without_verified_target')
    else:
        if _signature(source) != source_signature:
            raise SnapshotError('interrupted_carrier_source_generation_differs')
        references = process_references_many({D, E, alias})
        if references:
            raise SnapshotError('interrupted_carrier_in_use')
        script = (ROOT/'scripts/windows_move_interrupted_carrier.ps1').read_text()
        config = workspace_volume.configuration()
        lease_root = workspace_volume.path('migration')/'provider-state-temporary-20261103/capacity-leases'
        repeat_evacuation = direction == 'to_e' and bool(row.get('funded_D_generation'))
        reserve = (max(D_FLOOR, workspace_volume.scratch_write_reserve(config, migration=True))
                   if repeat_evacuation else config['minimum_free_bytes'] if direction == 'to_e' else D_FLOOR)
        body = {'direction': direction, 'sha256': SHA256, 'bytes': SIZE, 'reserve': reserve,
                'source_ticks': _ticks(source_signature)}
        if row.get('state') != 'ready_to_retire':
            if not existing and (os.path.lexists(stage) or os.path.lexists(target)):
                raise SnapshotError('interrupted_carrier_unowned_target_exists')
            remain = 0 if target.is_file() else SIZE-(stage.stat().st_size if stage.is_file() else 0)
            if not 0 <= remain <= SIZE or (os.path.lexists(stage) and stage.is_symlink()):
                raise SnapshotError('interrupted_carrier_invalid_resume_prefix')
            if direction == 'to_e':
                target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                if target.parent.resolve() != target.parent:
                    raise SnapshotError('interrupted_carrier_target_parent_redirected')
                target.parent.chmod(0o700)
                lease = (workspace_volume.reserve_write(max(1, remain), key=SHA256, c=config,
                            minimum_free_bytes=reserve, migration=True) if repeat_evacuation else
                         reserve_capacity(lease_root, key=SHA256, maximum_growth_bytes=max(1, remain),
                                          capacity_bytes=2**63-1))
            else:
                lease = nullcontext(None)
            if not existing:
                row.pop('target_signature', None)
                row.pop('destination_sha256_verified', None)
                row.pop('D_free_after_bytes', None)
                row.pop('source_allocated_bytes_before_retirement', None)
                row['D_free_before_bytes'] = free_d
            publish('copying', started_at_epoch=row.get('started_at_epoch', time.time()) if existing else time.time())
            with lease as reservation:
                if reservation:
                    body['reserve'] += reservation['other_reserved_growth_bytes'] + reservation['control_bytes']
                # On D hold the existing write owner only while the return writes;
                # the evacuation copy leaves the D publication owner available.
                lock = (_try_publication_lock(lease_root.parent.parent/'cold-install-write-owner.lock')
                        if direction == 'to_d' else nullcontext())
                with lock:
                    if direction == 'to_d':
                        body['reserve'] = _return_reserve(bool(local_migration_window.policy().get('drive_return_only')))
                    proof = native(script, request={**body, 'action': 'copy'}, timeout=1800)
                if proof != {'bytes': SIZE, 'sha256': SHA256, 'verified': True}:
                    raise SnapshotError('interrupted_carrier_native_sha_receipt_differs')
                target.chmod(0o600)
                signature = _signature(target)
                if signature[1:3] != source_signature[1:3]:
                    raise SnapshotError('interrupted_carrier_target_generation_differs')
                publish('ready_to_retire', target_signature=signature, destination_sha256_verified=True,
                        source_allocated_bytes_before_retirement=source.lstat().st_blocks*512)
        with _try_publication_lock(LOCK_ROOT/'stockagent-remote-cold-artifact-ingress.lock'):
            if (local_migration_window.restore_waiver() != request
                    or _signature(target) != row['target_signature']
                    or _signature(source) != source_signature
                    or process_references_many({D, E, alias})):
                raise SnapshotError('interrupted_carrier_retirement_gate_changed')
            proof = native(script, request={**body, 'action': 'retire',
                           'target_ticks': _ticks(row['target_signature'])}, timeout=30)
            if proof != {'retired': True} or os.path.lexists(source):
                raise SnapshotError('interrupted_carrier_retirement_unconfirmed')
    publish('on_E' if direction == 'to_e' else 'returned',
            D_free_before_bytes=row.get('D_free_before_bytes',free_d), D_free_after_bytes=shutil.disk_usage(D.parent).free)
    if direction == 'to_e':
        from stockagent.data_sync.archive_capacity_recovery import wake_consumer
        wake_consumer('stockagent-prepared-stream-install.service')
    return row
