#!/usr/bin/env python3
"""Advance verified Google Drive staging and temporary historical D handoffs."""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import re
import shutil
import stat
import sys
import tarfile
from threading import Event
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from stockagent.data_sync import drive_cold_handoff as handoff
from stockagent.data_sync import drive_direct_packs, drive_migration_spool as spool, drive_oauth_cutover, local_migration_window, packed_snapshots as packed, workspace_volume
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.dataset_migration import _source_cold_minimum, _source_workspace_growth, _source_workspace_write
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.materialized_cache import process_references_many
from stockagent.data_sync.packed_snapshots import PackedPublicationBusy, _try_publication_lock

STATE = Path('/var/lib/stockagent/drive-migration')
COLD = Path('/srv/stockagent-packed')
DRIVE_CONFIG = STATE/'rclone-drive.conf'
DRIVE_FOLDER = 'StockAgent 遷移暫存'
DRIVE_ALIAS = 'stockagent-drive-stage'
CATALOG = ROOT/'configs/data_sync/packed_datasets.json'
ORIGINAL_RCLONE = Path('/etc/stockagent/packed-rclone-transport.json')
MATERIALIZED = Path('/srv/stockagent-packed-materialized')
RETENTION = Path('/var/lib/stockagent-packed-retention')
BACKUP_LOCKS = (Path('/var/lib/stockagent/backup-stream/cycle.lock'),
                Path('/var/lib/stockagent/lakehouse-control/source-replication-owner.lock'))
HISTORY_POLICY = STATE/'cold-handoff.json'
HISTORY_ADMISSION = handoff.CONTRACT+'.verified_history_admission'
# A verified immutable cloud receipt survives the short D owner wait. Refresh
# older receipts before new destructive work, using the same file identity.
HANDOFF_CONFIRMATION_SECONDS = 10 * 60


def original_binary():
    binary = Path(spool.document(ORIGINAL_RCLONE)['rclone'])
    if binary.resolve(strict=True) != binary or not binary.is_file():
        raise SnapshotError('original rclone tool has changed location')
    return binary


def transport():
    if (STATE/'oauth-dedicated/active.json').is_file():
        return drive_oauth_cutover.active(STATE,DRIVE_ALIAS,DRIVE_FOLDER,original_binary())
    if drive_oauth_cutover.approved_config(DRIVE_CONFIG, DRIVE_ALIAS) is None:
        return None
    return spool.RcloneDrive(original_binary(), DRIVE_CONFIG, DRIVE_ALIAS, DRIVE_FOLDER)


def report(root, stage, **fields):
    path = root/'status.json'
    # Preserve the last receipt-backed aggregate while reporting a different
    # batch's phase. The next cold pass reconciles it from all fixed journals.
    if stage != 'returned_D' and not {'parked_releases','reclaimed_D_allocated_bytes'} <= fields.keys():
        prior = spool.document(path) if path.is_file() else {}
        for key in ('parked_releases', 'reclaimed_D_allocated_bytes'):
            if type(prior.get(key)) is int:
                fields.setdefault(key, prior[key])
    atomic_write_json(path, {'contract': spool.CONTRACT+'.status',
                     'stage': stage, 'observed_at_epoch': time.time(), **fields}, durable=False)


def report_job(entry, plan, phase, **fields):
    jobs = STATE/'jobs'
    jobs.mkdir(mode=0o700, exist_ok=True)
    atomic_write_json(jobs/(entry.name+'.json'), {'contract':spool.CONTRACT+'.job',
        'dataset':plan['dataset'], 'phase':phase, 'releases':len(plan['releases']),
        'observed_at_epoch':time.time(), **fields}, durable=False)


def error_reason(error):
    detail = str(error)
    if isinstance(error, handoff.SharedVersionReference):
        return 'drive_shared_manifest'
    if detail.startswith('retirement owner busy: '):
        return 'drive_D_owner_busy'
    if 'headroom' in detail or 'physical write reserve' in detail:
        return 'drive_capacity'
    if isinstance(error, spool.DriveDeferred):
        return 'drive_provider_limit'
    if 'has a live reader' in detail or 'has a reader' in detail:
        return 'drive_live_reader'
    if ' pin' in detail or 'another fixed version' in detail or 'current head' in detail:
        return 'drive_history_reference'
    return 'drive_retry'


def byte_progress(entry, plan, phase, total):
    latest = 0.0
    started = time.time()
    report_job(entry, plan, phase, completed_bytes=0, total_bytes=total, started_at_epoch=started)

    def write(done):
        nonlocal latest
        now = time.monotonic()
        if now-latest >= 10:
            latest = now
            report_job(entry, plan, phase, completed_bytes=min(done,total), total_bytes=total,
                       started_at_epoch=started)
    return write


def history_policy():
    policy, _ = local_migration_window._private_document(HISTORY_POLICY)
    if (policy.get('contract') != handoff.CONTRACT+'.enabled'
            or re.fullmatch(r'[a-f0-9]{64}', str(policy.get('request_sha256'))) is None):
        raise SnapshotError('Drive handoff authorization has an invalid migration request')
    scope = policy.get('provider_sha256_releases', [])
    if (not isinstance(scope, list) or any(not isinstance(row, dict)
            or re.fullmatch(r'[a-f0-9]{64}', str(row.get('manifest_sha256'))) is None for row in scope)):
        raise SnapshotError('Drive provider checksum authorization is malformed')
    if any(type(policy.get(key, False)) is not bool for key in
           ('provider_sha256_verified_history', 'direct_verified_packs')):
        raise SnapshotError('Drive verified-history authorization is malformed')
    review_sha = policy.get('review_local_history_sha256')
    if review_sha is not None:
        review, digest = local_migration_window._private_document(STATE/'history-review-scope.json', limit=64*1024)
        if (digest != review_sha or review.get('contract') != HISTORY_ADMISSION+'.scope'
                or review.get('request_sha256') != policy['request_sha256']):
            raise SnapshotError('Drive history review differs from its fixed request')
        policy['review_local_history'] = review['releases']
    for key in ('verify_local_history', 'review_local_history'):
        checks = policy.get(key, [])
        if (not isinstance(checks, list) or len(checks) > 256 or any(not isinstance(row, dict)
                or re.fullmatch(r'[a-f0-9]{64}',str(row.get('manifest_sha256'))) is None for row in checks)
                or len({row['manifest_sha256'] for row in checks}) != len(checks)):
            raise SnapshotError('Drive original verification scope is malformed')
        for row in checks:
            spool.validate_slug(row.get('dataset'), 'Drive history dataset')
            spool.validate_slug(row.get('snapshot_id'), 'Drive history snapshot')
    return policy


def latest_recovery_proofs():
    root = local_migration_window.VERSION_STATE/'operations'
    proofs = {}
    for pattern in ('*/recovery/*.json', '*/recovery/adopted/*/*.json',
                    '*/freshness-history/*/*/recovery/*.json'):
        for path in root.glob(pattern):
            try:
                proof = spool.document(path)
                if (proof.get('full_original_file_reconstruction_verified') is True
                        and proof.get('proof_scope') == 'fixed_D_release_not_NAS_or_source_retirement'):
                    proofs[proof['manifest_sha256']] = proof
            except (OSError, SnapshotError, ValueError, KeyError):
                continue
    return proofs


def direct_pack_pass(base):
    from stockagent.data_sync import repack_retirement

    if not HISTORY_POLICY.is_file():
        return False
    enabled = history_policy()
    mode = local_migration_window.policy()
    if enabled.get('direct_verified_packs') is not True or drive_oauth_cutover.handoff_wait(STATE):
        return False
    if (mode['mode'] not in ('continuous', 'incremental_only') or mode.get('drive_return_only')
            or mode.get('request_sha256') != enabled['request_sha256']):
        return False
    status_path = STATE/'status.json'
    original = spool.document(status_path) if status_path.is_file() else {}
    root = STATE/'direct-packs'
    root.mkdir(mode=0o700, exist_ok=True)
    # The original owner may service an on-demand D return while this lane
    # streams existing immutable files. No D write lock is held by the upload.
    with _try_publication_lock(root/'owner.lock'):
        drive = transport()
        if drive is None:
            return False
        if mode['mode'] == 'incremental_only':
            # Continue just the direct public-pack lane after acceptance. The
            # original return and retirement lanes keep their existing policy.
            from stockagent.data_sync.drive_daily_index import enrolled

            if not enrolled(STATE, drive, mode, enabled['request_sha256']):
                return False
        if (original.get('stage') == 'waiting_drive' and original.get('next_retry_at_epoch', 0) > time.time()
                and original.get('drive_generation','shared') == getattr(drive,'generation','shared')):
            return False
        cold_guard()
        prior = set()
        parked = set()
        for journal in base.glob('*/D-retirement.json'):
            receipt = repack_retirement.load_journal(journal)
            if receipt.get('contract') == handoff.CONTRACT+'.retirement' and receipt.get('state') == 'completed':
                identities = {row['manifest_sha256'] for row in handoff.transaction_releases(receipt['plan'])}
                prior.update(identities)
                if not (journal.parent/'D-return.json').is_file():
                    parked.update(identities)
        scope_file = root/'history-scope.json'
        review_scope = spool.identity([enabled['request_sha256'],enabled.get('review_local_history', [])])
        history = spool.document(scope_file) if scope_file.is_file() else {}
        if history.get('review_scope') != review_scope:
            historical = [row for row in enabled.get('review_local_history', []) if row['manifest_sha256'] not in prior]
            atomic_write_json(scope_file, {'review_scope':review_scope, 'releases':historical})
        else:
            historical = history['releases']
        origin = root/'original-retirement-proofs.json'
        verified = spool.document(origin) if origin.is_file() else {}
        retired = verified.get('verified_exact_manifest_sha256s', ()) if (
            verified.get('contract') == drive_direct_packs.CONTRACT+'.observed_original_retirements'
            and verified.get('request_sha256') == enabled['request_sha256']) else ()
        configured_disposition = spool.document(ROOT/'configs/data_sync/backup_stream.json').get('history_disposition')
        disposition = Path(configured_disposition) if configured_disposition else None
        disposition_identity = spool.sha256_file(disposition) if disposition is not None else None
        scope = spool.identity(['published-dataset-layouts-v1', enabled['request_sha256'], historical,
                                retired, sorted(parked), disposition_identity])
        drive_direct_packs.advance(COLD, root, drive, spool.document(CATALOG), latest_recovery_proofs,
            historical, parked=parked, retired=retired, scope=scope, history_disposition=disposition,
            staging=base.parent/'drive-direct-spool',
            budget_seconds=180)
    return True


def history_admission(entry):
    path = entry/'history-admission.json'
    return spool.document(path) if path.is_file() else {}


def reclaim_priority(entry):
    size = history_admission(entry).get('reclaim_bytes')
    return -(size if type(size) is int and size > 0 else 0)


def provider_checksum_allowed(plan, enabled=None, *, entry=None):
    if enabled is None:
        if not HISTORY_POLICY.is_file():
            return False
        enabled = history_policy()
    window = local_migration_window.policy()
    if (window['mode'] != 'continuous' or window.get('request_sha256') != enabled['request_sha256']
            or not plan['releases']):
        return False
    allowed = {row['manifest_sha256'] for row in enabled.get('provider_sha256_releases', [])}
    if all(release['manifest_sha256'] in allowed for release in plan['releases']):
        return True
    if enabled.get('provider_sha256_verified_history') is not True or entry is None:
        return False
    admission = history_admission(entry)
    return (admission.get('contract') == HISTORY_ADMISSION
            and admission.get('request_sha256') == enabled['request_sha256']
            and admission.get('plan_sha256') == entry.name == spool.identity(plan))


def delayed_provider_retry(stage):
    retry = stage/'retry.json'
    return retry.is_file() and spool.document(retry).get('reason') == 'DriveDeferred'


def original_proofs(plan):
    return [Path(item['recovery_receipt']) for item in plan['releases']]


def migration_carrier_scratch(stage, plan_id):
    """The enrolled Drive carrier repays its E workspace on upload or return."""
    admission = history_admission(stage)
    if (admission.get('contract') != HISTORY_ADMISSION or admission.get('plan_sha256') != plan_id
            or type(admission.get('reclaim_bytes')) is not int or admission['reclaim_bytes'] <= 0):
        return False
    mode = local_migration_window.policy()
    return mode['mode'] == 'continuous' and mode.get('request_sha256') == admission.get('request_sha256')


def prepare(stage, *, report_sealing=True):
    plan = spool.document(stage/'plan.json')
    plan_id = spool.identity(plan)
    if plan_id != stage.name:
        raise SnapshotError('Drive staging directory identity differs')
    if (stage/'carrier-retirement.json').is_file() and not (stage/(plan_id+'.tar')).exists():
        # This includes durably intended unlinks which finished before their last receipt.
        return None
    sealed_path = stage/'sealed.json'
    if sealed_path.exists():
        # A completed seal remains independently verified against its original
        # local immutable bytes. Do not reread it solely to queue network work.
        sealed = spool.document(sealed_path)
    else:
        _check_d_primary_mount(COLD)
        with workspace_volume.migration_scratch(migration_carrier_scratch(stage, plan_id)), \
                _source_workspace_write(stage, spool.carrier_bound(plan)):
            current = spool.fixed_members(COLD, spool.document(CATALOG), original_proofs(plan),
                                         retain_objects=plan.get('retained_objects', ()),
                                         migration_request=local_migration_window.restore_waiver())
            if current != plan:
                raise SnapshotError('Drive source or catalog differs from the enrolled closure')
            if report_sealing:
                report(STATE, 'sealing')
            progress = byte_progress(stage, plan, 'sealing', sum(row['bytes'] for row in plan['members']))
            sealed = spool.seal_carrier(COLD, plan, stage, progress=lambda event: progress(event['completed_bytes']))
    if (sealed.get('plan_sha256') != plan_id or Path(sealed.get('carrier', '')) != stage/(plan_id+'.tar')
            or sealed.get('contract') != spool.CONTRACT+'.sealed'):
        raise SnapshotError('Drive sealed receipt belongs to another transaction')
    spool.checked_local_carrier(stage, sealed, plan_id)
    return plan, sealed


def transfer(stage, drive, prepared):
    plan, sealed = prepared
    plan_id = spool.identity(plan)
    report(STATE, 'uploading', pending_bytes=sealed['bytes'])
    provider_only = provider_checksum_allowed(plan, entry=stage)
    remote_path = stage/'remote.json'
    if not remote_path.exists():
        remote = drive.upload(sealed, plan['dataset'], readback=not provider_only,
                              progress=byte_progress(stage,plan,'uploading',sealed['bytes']),
                              pace_requests=delayed_provider_retry(stage))
        atomic_write_json(remote_path, remote)
    else:
        remote = spool.document(remote_path)
        if drive.verify(remote['remote'], sealed) != remote['file_id']:
            raise SnapshotError('Drive remote copy identity changed before retirement')
    reclaimed = spool.retire_local_carrier(stage, sealed, remote, plan_id,
        references=process_references_many, allow_provider_sha256=provider_only)
    report_job(stage, plan, 'uploaded', completed_bytes=sealed['bytes'], total_bytes=sealed['bytes'],
               verification=remote.get('verification'))
    report(STATE, 'staged', verified_bytes=sealed['bytes'], reclaimed_allocated_bytes=reclaimed)


def restore(base, plan_id, drive):
    if re.fullmatch(r'[a-f0-9]{64}', plan_id) is None:
        raise SnapshotError('invalid Drive restore identity')
    stage = base/plan_id
    plan, sealed, remote = [spool.document(stage/name) for name in ('plan.json', 'sealed.json', 'remote.json')]
    if (spool.identity(plan) != plan_id or sealed.get('plan_sha256') != plan_id
            or remote.get('plan_sha256') != plan_id or remote.get('sha256') != sealed['sha256']):
        raise SnapshotError('Drive restoration journal differs')
    remote = spool.recovery_alias(stage, remote) or remote
    destination = workspace_volume.path('verify', create=True)/'drive-archive-restores'/plan_id
    destination.mkdir(mode=0o700, parents=True, exist_ok=True)
    if destination.resolve() != destination or destination.stat().st_mode & 0o077:
        raise SnapshotError('Drive restore destination is not private')
    partial = destination/(plan_id+'.download')
    final = destination/(plan_id+'.tar')
    if partial.is_symlink() or final.is_symlink():
        raise SnapshotError('Drive restore file is redirected')
    if not final.exists():
        with _source_workspace_write(destination, sealed['bytes']):
            report(STATE, 'restoring', pending_bytes=sealed['bytes'])
            drive.download(remote, sealed, partial, progress=byte_progress(stage,plan,'downloading',sealed['bytes']))
            spool.check_carrier(partial, plan, expected_sha256=sealed['sha256'])
            spool.rename_without_overwrite(partial, final)
            spool._fsync_directory(destination)
    else:
        spool.check_carrier(final, plan, expected_sha256=sealed['sha256'])
    report(STATE, 'restore_verified', verified_bytes=final.stat().st_size)
    return final


def cold_guard():
    workspace_volume.check()
    _check_d_primary_mount(COLD)


def caller_references(paths):
    return process_references_many(paths, immutable_regular_paths=all(path.exists() for path in paths))


def handoff_options():
    workspace = workspace_volume.path('verify', create=True)
    return {'materialized':MATERIALIZED, 'retention_state':RETENTION,
            'reference_check':caller_references,
            'cache_root':workspace/'retirement-manifest-references-v1',
            'reserve_bytes':workspace_volume.configuration()['minimum_free_bytes']}


def handoff_locks():
    return (*BACKUP_LOCKS, workspace_volume.path('migration')/'cold-install-write-owner.lock')


def recent_provider_control(stage, drive, plan, remote, binding):
    control = stage/'D-handoff-remote.json'
    dry_run = stage/'D-handoff-plan.json'
    if binding.get('verification') != spool.PROVIDER_SHA256 or not control.is_file() or not dry_run.is_file():
        return False
    certified = spool.document(control)
    stamp = certified.get('verified_at_epoch')
    uploaded = remote.get('observed_at_epoch')
    target = drive.folder+'/'+plan['dataset']+'/'+stage.name+'-handoff.json'
    return (type(stamp) in (int,float) and type(uploaded) in (int,float)
            and uploaded <= stamp and 0 <= time.time()-stamp <= HANDOFF_CONFIRMATION_SECONDS
            and certified.get('plan_sha256') == stage.name and certified.get('remote') == target
            and bool(certified.get('file_id')) and certified.get('sha256') == spool.sha256_file(dry_run)
            and certified.get('bytes') == dry_run.stat().st_size and spool.document(dry_run)['binding'] == binding)


def park_d(stage, drive, *, provider_only=False):
    plan, sealed, remote = [spool.document(stage/name) for name in ('plan.json','sealed.json','remote.json')]
    cold_guard()
    retry = stage/'D-handoff-retry.json'
    dry_run = stage/'D-handoff-plan.json'
    if retry.is_file() and not (stage/'D-retirement.json').exists():
        deferred = spool.document(retry)
        if deferred.get('reason') == 'D handoff objects still belong to another fixed version':
            handoff.recheck_shared_reference(COLD, plan, deferred, dry_run=spool.document(dry_run) if dry_run.is_file() else None,
                cache_root=workspace_volume.path('verify')/'retirement-manifest-references-v1')
    migration_request = None
    for release in plan['releases']:
        evidence, digest = spool._recovery_document(Path(release['recovery_receipt']))
        if digest != release['recovery_receipt_sha256']:
            raise SnapshotError('D handoff original evidence generation changed')
        if evidence.get('contract') == spool.MIGRATION_ENCODED_EVIDENCE:
            migration_request = local_migration_window.restore_waiver()
            if (not migration_request or evidence.get('request_sha256') != migration_request
                    or evidence.get('full_original_file_reconstruction_verified') is not False):
                raise SnapshotError('Drive migration evidence differs from its active request')

    def guard():
        cold_guard()
        if migration_request and local_migration_window.restore_waiver() != migration_request:
            raise SnapshotError('Drive migration waiver changed before D retirement')

    binding = handoff.remote_binding(plan, sealed, remote, allow_provider_sha256=provider_only)
    if not dry_run.is_file():
        # Reuse the authoritative same-generation proof and current export
        # policy before creating the exact D unlink plan.
        if spool.fixed_members(COLD, spool.document(CATALOG), original_proofs(plan),
                               retain_objects=plan.get('retained_objects', ()),
                               migration_request=migration_request) != plan:
            raise SnapshotError('D handoff original recovery or export scope changed')
        report(STATE, 'checking_D_references', pending_bytes=binding['bytes'])
        report_job(stage, plan, 'checking_references')
        document = handoff.prepare_retirement(COLD, plan, binding,
                                               prior_signatures=sealed.get('source_signatures'))
        atomic_write_json(dry_run, document)
    if not recent_provider_control(stage,drive,plan,remote,binding):
        if drive.verify(remote['remote'], sealed) != binding['file_id']:
            raise SnapshotError('Drive carrier ID changed before D handoff')
        control = {'sha256':spool.sha256_file(dry_run), 'bytes':dry_run.stat().st_size}
        target = drive.folder+'/'+plan['dataset']+'/'+stage.name+'-handoff.json'
        # Preserve the original head pointers independently of both local disks.
        report(STATE, 'verifying_D_handoff_control', pending_bytes=control['bytes'])
        control_id = drive.upload_file(dry_run, target, control, readback='verification' not in binding,
                                       pace_requests=delayed_provider_retry(stage))
        atomic_write_json(stage/'D-handoff-remote.json', {**control, 'file_id':control_id,
            'remote':target, 'plan_sha256':stage.name, 'verified_at_epoch':time.time()})
    before = shutil.disk_usage(COLD).free

    def lock_acquired():
        report(STATE, 'reclaiming_D', pending_bytes=binding['bytes'])
        report_job(stage, plan, 'reclaiming_D', completed_bytes=0,
                   total_bytes=spool.document(dry_run)['planned_allocated_bytes'])

    reclaimed = handoff.retire_d(COLD, stage, plan, binding, guard=guard,
                                 extra_locks=handoff_locks(), on_lock=lock_acquired, **handoff_options())
    prior = spool.document(STATE/'status.json')
    report(STATE, 'parked_D', batch_D_reclaimed_allocated_bytes=reclaimed,
           parked_releases=prior.get('parked_releases', 0)+len(plan['releases']),
           reclaimed_D_allocated_bytes=prior.get('reclaimed_D_allocated_bytes', 0)+reclaimed,
           D_free_before_bytes=before, D_free_after_bytes=shutil.disk_usage(COLD).free)
    report_job(stage, plan, 'parked', completed_bytes=reclaimed, total_bytes=reclaimed,
               verification=binding.get('verification'))
    if reclaimed > 0:
        from stockagent.data_sync.archive_capacity_recovery import wake_consumer
        wake_consumer('stockagent-prepared-stream-install.service')
        wake_consumer('stockagent-packed-object-placement.service')


def return_parked(base, stage, drive):
    plan, sealed, remote = [spool.document(stage/name) for name in ('plan.json','sealed.json','remote.json')]
    binding = handoff.remote_binding(plan, sealed, remote, allow_provider_sha256=True)
    cold_guard()
    def budget():
        return max(0, shutil.disk_usage(COLD).free-_source_cold_minimum(COLD))
    returned_path = stage/'D-return.json'
    if not returned_path.is_file():
        missing = handoff.return_growth_bound(COLD, plan, binding['plan_sha256'])
        if missing and budget() < missing:
            raise SnapshotError('D return is waiting for the original physical write reserve')
        with workspace_volume.migration_scratch(migration_carrier_scratch(stage, stage.name)):
            carrier = restore(base, stage.name, drive)
        report(STATE, 'returning_D', pending_bytes=sealed['bytes'])
        # Count the carrier stream once, including tar framing. Reaching EOF
        # is not acceptance: only the signed group and E cleanup close the job.
        progress = byte_progress(stage, plan, 'returning_D', sealed['bytes'])
        resolved = handoff.return_d(COLD, stage, carrier, plan, sealed, binding, extra_locks=handoff_locks(),
                                    guard=cold_guard, available_budget=budget, progress=progress)
    else:
        resolved = packed.resolve_packed_snapshot_id(COLD,plan['dataset'],plan['releases'][0]['snapshot_id'])
        carrier = workspace_volume.path('verify')/'drive-archive-restores'/stage.name/(stage.name+'.tar')
    receipt = spool.document(returned_path)
    if (receipt.get('binding') != binding or receipt.get('state') != 'completed'
            or receipt.get('manifest_sha256') != resolved.manifest_sha256
            or receipt.get('manifest_sha256s',[receipt['manifest_sha256']]) !=
               [row['manifest_sha256'] for row in plan['releases']]):
        raise SnapshotError('D return receipt differs from the original release')
    if os.path.lexists(carrier):
        spool.retire_local_carrier(carrier.parent, {**sealed,'carrier':str(carrier),
            'signature':receipt['restored_carrier_signature']},remote,stage.name,
            references=process_references_many, allow_provider_sha256=True)
    if not receipt.get('E_cleanup_completed'):
        atomic_write_json(returned_path,{**receipt,'E_cleanup_completed':True})
    report(STATE, 'returned_D', verified_bytes=sealed['bytes'])
    report_job(stage, plan, 'returned', completed_bytes=sealed['bytes'], total_bytes=sealed['bytes'])
    return resolved


def return_for_reader(cold, dataset, snapshot):
    selected = handoff.find_handoff(cold, dataset, snapshot)
    if selected is None:
        return
    stage, dry = selected
    if not (stage/'D-return.json').is_file():
        release = next(row for row in handoff.transaction_releases(dry) if row['snapshot_id'] == snapshot)
        handoff.request_return(cold,dataset,snapshot,release['manifest_sha256'],dry['items'][0]['relative'])
        try:
            run(stage.parent, return_id=stage.name)
        except PackedPublicationBusy:
            raise SnapshotError('The Drive owner will return this requested fixed D version') from None


def enqueue_plan(base, plan, *, history_request=None, reclaim_bytes=None):
    directory = base/spool.identity(plan)
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.resolve() != directory:
        raise SnapshotError('Drive spool enrollment redirected')
    if history_request is not None:
        admission = {'contract':HISTORY_ADMISSION,'plan_sha256':directory.name,
                     'request_sha256':history_request,'reclaim_bytes':reclaim_bytes}
        path = directory/'history-admission.json'
        if path.is_file() and spool.document(path) != admission:
            raise SnapshotError('Drive history admission differs from its original plan')
        if not path.is_file():
            atomic_write_json(path, admission)
    path = directory/'plan.json'
    if not path.exists():
        atomic_write_json(path, plan)
    elif spool.document(path) != plan:
        raise SnapshotError('Drive plan changed after enrollment')
    return directory


def verify_history_aliases(enabled, catalog):
    root = STATE/'history-recovery'
    for release in enabled.get('provider_sha256_releases', []):
        source = release.get('equivalent_recovery_receipt')
        if not source:
            continue
        target = root/(release['manifest_sha256']+'.json')
        if not target.is_file():
            _, digest = spool._recovery_document(Path(source))
            proof = {key: release[key] for key in ('dataset','snapshot_id','manifest_sha256')}
            proof.update(contract=spool.EQUIVALENT_RECOVERY, original_recovery_receipt=source,
                         original_recovery_receipt_sha256=digest)
            spool.check_equivalent_recovery(COLD, catalog, proof)
            root.mkdir(mode=0o700, exist_ok=True)
            atomic_write_json(target, proof)


def verify_enrolled_history(enabled, ready=()):
    """Stream original local values only for the fixed, selected old versions."""
    from stockagent.data_sync.dataset_migration import _recover
    from stockagent.data_sync.repack_retirement import _require_not_current_head

    scoped = {row['manifest_sha256']:row for row in enabled.get('review_local_history', [])}
    checks = [*enabled.get('verify_local_history', []), *(row for row in ready
        if isinstance(row, dict) and row == scoped.get(row.get('manifest_sha256')))]
    if not checks:
        return False
    catalog = spool.document(CATALOG)
    eligible = {row['dataset'] for row in catalog['datasets'] if row.get('publish') is True}
    recovery = STATE/'history-recovery'
    progress = STATE/'history-verification'
    progress.mkdir(mode=0o700, exist_ok=True)
    recovery.mkdir(mode=0o700, exist_ok=True)
    for release in checks:
        manifest_sha = release['manifest_sha256']
        receipt = recovery/(manifest_sha+'.json')
        if receipt.is_file():
            continue
        plan = {'dataset':release['dataset'],'releases':[release]}
        entry = progress/spool.identity([enabled['request_sha256'],release])
        retry = progress/(entry.name+'.retry.json')
        if retry.is_file() and spool.document(retry).get('retry_at_epoch',0)>time.time():
            continue
        started, step = time.time(), None
        def publish(event):
            nonlocal step, started
            if event['stage'] != step:
                step, started = event['stage'], time.time()
            report_job(entry,plan,'verifying_local',started_at_epoch=started,
                       completed_bytes=event.get('completed_bytes'),total_bytes=event.get('total_bytes'),
                       completed_items=event.get('completed_items'),total_items=event.get('total_items'))
        try:
            cold_guard()
            selected = spool._public_recovery_release(COLD, eligible, release)
            _require_not_current_head(COLD, release['dataset'], manifest_sha, release['snapshot_id'])
            report(STATE,'verifying_D_history')
            report_job(entry,plan,'verifying_local',started_at_epoch=started)
            proof = _recover(COLD,release['dataset'],release['snapshot_id'],receipt,
                             progress/(entry.name+'.progress.json'),on_progress=publish)
            spool._require_original_reconstruction(selected,proof)
            bytes_ = proof['independently_reconstructed_bytes']
            report_job(entry,plan,'verified_local',completed_bytes=bytes_,total_bytes=bytes_)
            return True
        except EXPECTED_FAILURES as error:
            retry_at = time.time()+300
            atomic_write_json(retry,{'retry_at_epoch':retry_at,'reason':str(error)})
            report_job(entry,plan,'waiting',reason=error_reason(error),next_retry_at_epoch=retry_at)
            print(str(error),file=sys.stderr)
            break
    return False


def history_components(candidates, references, protected, *, partial=False):
    """Join only historical owners in the same dataset; report outside edges."""
    unseen = set(candidates)
    while unseen:
        primary = min(unseen)
        dataset = candidates[primary]['release']['dataset']
        group, external, objects = set(), set(), set()
        frontier = {primary}
        def is_peer(name):
            return (name in candidates and candidates[name]['release']['dataset'] == dataset
                    and candidates[name]['release']['snapshot_id'] not in protected)

        while frontier:
            manifest = frontier.pop()
            group.add(manifest)
            for obj in candidates[manifest]['objects']:
                owners = references[obj]
                outside = {name for name in owners if not is_peer(name)}
                if manifest not in owners:
                    outside.add(manifest)
                external.update(outside)
                if partial and outside:
                    # Shared D dependencies do not make independent movable
                    # groups wait for each other's reconstruction.
                    continue
                objects.add(obj)
                frontier.update(owners - outside - group)
        unseen.difference_update(group)
        yield group, objects, external


def reclaimable_objects(objects, group, references):
    """Price only the names whose removal actually releases D allocations."""
    result = {}
    for path in sorted(objects):
        if not references[path] or references[path]-group:
            continue
        try:
            info = spool._source(COLD, path).lstat()
        except (OSError, SnapshotError):
            continue
        if stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_blocks:
            result[path] = info.st_blocks*512
    return result


def review_history(scoped, existing, parked, heads, protected, references, candidates):
    """Classify every fixed identity and prioritize verification by physical gain."""
    available = {}
    for name, row in scoped.items():
        release = row['release']
        digest, snapshot = release['manifest_sha256'], release['snapshot_id']
        if digest in parked:
            row['state'] = 'parked'
        elif 'objects' not in row:
            row['state'] = 'identity_unavailable'
        elif snapshot in heads[release['dataset']]:
            row['state'] = 'current_head'
        elif snapshot in protected:
            row['state'] = 'pinned'
        elif digest in existing:
            row['state'] = 'enrolled'
        else:
            row['state'] = 'no_exclusive_D_allocation'
            if any(references[path] - {name} for path in row['objects']):
                row['state'] = 'referenced_by_other_versions'
            available[name] = row
    ranked = []
    for group, objects, _ in history_components(available, references, protected, partial=True):
        transfer = reclaimable_objects(objects, group, references)
        if not transfer:
            continue
        owners = set().union(*(references[path] for path in transfer))
        gain = sum(transfer.values())
        for name in sorted(owners):
            row = scoped[name]
            row['state'] = 'verified_for_admission' if name in candidates else 'awaiting_original_verification'
            if name not in candidates:
                ranked.append((gain, name, row['release']))
    return [release for _, _, release in sorted(ranked, key=lambda item: (-item[0], item[1]))]


def refresh_review_handoff(discovery, parked):
    """Refresh committed handoffs from journals without repeating the reference scan."""
    rows = discovery.get('reviewed_releases', ())
    changed = False
    for row in rows:
        state = row['state']
        if row['manifest_sha256'] in parked:
            row['state'] = 'parked'
        elif state == 'parked':
            row['state'] = 'enrolled'  # Returned locally; recheck references at the next scan.
        changed |= state != row['state']
    if changed:
        discovery['review'] = {**Counter(row['state'] for row in rows), 'count':len(rows)}
    return changed


def encoded_history_evidence(eligible, heads, known, request_sha256):
    """Discover bounded local manifests only, with no original data restore."""
    root = STATE/'history-encoded-evidence'
    root.mkdir(mode=0o700, exist_ok=True)
    for dataset in sorted(eligible):
        directory = COLD/'manifests'/dataset
        if directory.is_symlink() or not directory.is_dir():
            continue
        for path in sorted(directory.glob('*.json')):
            if path.stem in heads[dataset] or path.is_symlink() or '.sync-conflict-' in path.name:
                continue
            try:
                fixed = packed.resolve_packed_snapshot_id(COLD, dataset, path.stem, require_objects=False)
                digest = fixed.manifest_sha256
                if digest in known:
                    continue
                proof = {'contract':spool.MIGRATION_ENCODED_EVIDENCE, 'request_sha256':request_sha256,
                         'dataset':dataset, 'snapshot_id':path.stem, 'manifest_sha256':digest,
                         'full_original_file_reconstruction_verified':False}
                spool._public_recovery_release(COLD, eligible, proof)
                receipt = root/(spool.identity([request_sha256, digest])+'.json')
                if not receipt.is_file():
                    atomic_write_json(receipt, proof, durable=True)
                yield digest, (proof, receipt)
            except (OSError, SnapshotError, ValueError, KeyError):
                continue


def _stage_growth_budget():
    from stockagent.data_sync.completed_forward_capacity import CONTROL_HEADROOM_BYTES, capacity_status

    cfg = workspace_volume.configuration()
    workspace, physical = Path(cfg['mount_point']), Path('/mnt/e')
    if not workspace.is_mount() or not physical.is_mount() or physical.is_symlink():
        return 0
    leases = workspace/'migration/provider-state-temporary-20261103/capacity-leases'
    try:
        reserved = capacity_status(leases, timeout_seconds=.25)['reserved_growth_bytes'] if leases.is_dir() else 0
    except (OSError, SnapshotError):
        return 0
    available = min(shutil.disk_usage(workspace).free, shutil.disk_usage(physical).free)
    return max(0, available-workspace_volume.scratch_write_reserve(cfg, migration=True)
               -reserved-CONTROL_HEADROOM_BYTES)


def _fit_D_relief(plan, transfer, budget):
    """Keep one original manifest closure and choose the packs E can stage."""
    def fits(candidate):
        return _source_workspace_growth(spool.carrier_bound(candidate)) <= budget

    if fits(plan):
        return plan, transfer
    retained = set(plan.get('retained_objects', ()))
    by_name = {row['relative']:row for row in plan['members']}
    objects = sorted(transfer, key=lambda path: (-transfer[path], path))
    objects = [path for path in objects if _source_workspace_growth(by_name[path]['bytes']) <= budget]
    owners = set(transfer)

    def subset(count):
        chosen = set(objects[:count])
        return ({**plan, 'members':[row for row in plan['members']
                                    if row['relative'] not in owners or row['relative'] in chosen],
                 'retained_objects':sorted(retained | (owners-chosen))},
                {path:transfer[path] for path in objects[:count]})

    lo, hi = 0, len(objects)+1
    while hi-lo > 1:
        mid = (lo+hi)//2
        if fits(subset(mid)[0]):
            lo = mid
        else:
            hi = mid
    return subset(lo) if lo else (None, {})


def admit_verified_history(base, existing, enabled, *, parked=(), migration_request=None, relief=0):
    """Review the fixed scope and admit exclusive allocations with exact proof."""
    from stockagent.data_sync import repack_retirement as retirement, superseded_repack_history as history

    root = local_migration_window.VERSION_STATE/'operations'
    catalog = spool.document(CATALOG)
    verify_history_aliases(enabled, catalog)
    eligible = {row['dataset'] for row in catalog['datasets'] if row.get('publish') is True}
    tracked = {row['manifest_sha256']:row for row in enabled.get('review_local_history', [])}
    proof_paths = {}
    for evidence in sorted([*root.glob('*/recovery/*.json'), *root.glob('*/recovery/adopted/*/*.json'),
                            *(STATE/'history-recovery').glob('*.json')]):
        try:
            proof = spool.document(evidence)
            direct = (proof.get('full_original_file_reconstruction_verified') is True
                      and proof.get('proof_scope') == 'fixed_D_release_not_NAS_or_source_retirement')
            if (proof.get('dataset') in eligible and (not tracked or proof.get('manifest_sha256') in tracked)
                    and (direct or proof.get('contract') == spool.EQUIVALENT_RECOVERY)
                    and proof.get('manifest_sha256') not in existing):
                proof_paths.setdefault(proof['manifest_sha256'],(proof,evidence))
        except (OSError, SnapshotError, ValueError, KeyError):
            continue
    heads, manifests = {}, {}
    fast_relief = bool(migration_request and relief > 0)
    if fast_relief:
        heads = {dataset:history._heads(COLD,dataset) for dataset in eligible}
        for digest, item in encoded_history_evidence(eligible, heads, existing | set(proof_paths), migration_request):
            proof_paths[digest] = item
    candidates = {}
    for proof,evidence in proof_paths.values():
        try:
            dataset, snapshot = proof['dataset'], proof['snapshot_id']
            if dataset not in manifests:
                manifest_root = COLD/'manifests'/dataset
                if manifest_root.is_symlink() or not manifest_root.is_dir():
                    manifests[dataset] = set()
                else:
                    manifests[dataset] = {p.stem for p in manifest_root.glob('*.json')}
            if snapshot not in manifests[dataset]:
                continue
            if dataset not in heads:
                heads[dataset] = history._heads(COLD,dataset)
            if snapshot in heads[dataset]:
                continue
            plan = spool.fixed_members(COLD, catalog, [evidence], migration_request=migration_request)
            release, = plan['releases']
            manifest = handoff._manifest_path(release)
            objects = handoff.ignored_payloads(COLD,
                [item['relative'] for item in plan['members'] if item['relative'] != manifest])
            if objects:
                candidates[manifest] = {'release':release, 'objects':objects}
        except (OSError, SnapshotError, ValueError, KeyError):
            continue
    counts = {'verified_receipts':sum(proof.get('contract') != spool.MIGRATION_ENCODED_EVIDENCE
                                      for proof,_ in proof_paths.values()),
              'complete_historical_candidates':len(candidates),
              'reclaimable_candidates':0, 'reclaimable_D_allocated_bytes':0, 'candidates':[]}
    if not candidates and not tracked:
        return [], counts
    scoped = {}
    for release in tracked.values():
        dataset, snapshot = release['dataset'], release['snapshot_id']
        manifest = f'manifests/{dataset}/{snapshot}.json'
        row = {'release':release}
        scoped[manifest] = row
        if release['manifest_sha256'] in parked:
            continue
        try:
            resolved = spool._public_recovery_release(COLD, eligible, release)
            if dataset not in heads:
                heads[dataset] = history._heads(COLD,dataset)
            row['objects'] = handoff.ignored_payloads(COLD,
                [item['relpath'] for item in resolved.manifest['archive']['objects']])
        except (OSError, SnapshotError, ValueError, KeyError):
            continue
    options = handoff_options()
    references = {path:set() for candidate in (*candidates.values(), *scoped.values())
                  for path in candidate.get('objects', ())}
    known = retirement.fresh_manifest_references(COLD, {}, set(references), references,
        cache_root=options['cache_root'], reserve_bytes=options['reserve_bytes'])
    protected = history._protect(MATERIALIZED, RETENTION, known, cold=COLD)
    referenced_datasets = {Path(owner).parent.name for owners in references.values() for owner in owners}
    for dataset in referenced_datasets-heads.keys():
        heads[dataset] = history._heads(COLD,dataset)
    if scoped:
        ready = review_history(scoped, existing, parked, heads, protected, references, candidates)
        counts['review_verification_queue'] = ready
    diagnostics = []
    for manifest, candidate in candidates.items():
        release = candidate['release']
        counts_by_owner = Counter(owner for obj in candidate['objects'] for owner in references[obj]-{manifest})
        owner_rows = [{'manifest': owner, 'objects': count, 'pinned': Path(owner).stem in protected,
                       'current': Path(owner).stem in heads[Path(owner).parent.name]}
                      for owner,count in sorted(counts_by_owner.items())]
        diagnostic = {**release, 'pinned':release['snapshot_id'] in protected,
                      'objects':len(candidate['objects']), 'owners':owner_rows}
        candidate['diagnostic'] = diagnostic
        diagnostics.append(diagnostic)
    counts['candidates'] = diagnostics
    eligible_candidates = {manifest:row for manifest,row in candidates.items() if not row['diagnostic']['pinned']}
    ranked = []
    budget = _stage_growth_budget() if fast_relief else 0
    partial = enabled.get('provider_sha256_verified_history') is True
    for group, objects, external in history_components(eligible_candidates, references, protected, partial=partial):
        if external and not partial:
            continue
        # Charge all transferred bytes. Count only single-link, local D
        # allocations that really release disk space.
        try:
            transfer = reclaimable_objects(objects, group, references)
            if not partial and set(transfer) != objects:
                continue
            gain = sum(transfer.values())
            if gain:
                owners = set().union(*(references[path] for path in transfer))
                paths = [Path(eligible_candidates[member]['release']['recovery_receipt']) for member in sorted(owners)]
                plan = spool.fixed_members(COLD,catalog,paths,transfer_objects=transfer if partial else None,
                                           migration_request=migration_request)
                if fast_relief and partial:
                    plan, transfer = _fit_D_relief(plan, transfer, budget)
                    if plan is None:
                        continue
                    gain = sum(transfer.values())
                elif fast_relief and _source_workspace_growth(spool.carrier_bound(plan)) > budget:
                    continue
                ranked.append((gain, -sum(row['bytes'] for row in plan['members']), plan))
        except (OSError, SnapshotError):
            continue
    entries = []
    reclaimable_bytes = 0
    for gain,_,plan in sorted(ranked, key=lambda item:item[:2], reverse=True):
        # Complete path/presence checks only for an actual candidate upload.
        try:
            handoff._closure(COLD, plan)
        except (OSError, SnapshotError):
            continue
        active_reader = bool(caller_references([COLD/item['relative'] for item in plan['members']]))
        for release in plan['releases']:
            name = handoff._manifest_path(release)
            if name in scoped:
                scoped[name]['state'] = 'waiting_live_reader' if active_reader else 'enrolled'
        if not active_reader:
            entry = enqueue_plan(base, plan, history_request=enabled['request_sha256'], reclaim_bytes=gain)
            entries.append(entry)
            reclaimable_bytes += gain
            if fast_relief and reclaimable_bytes >= relief:
                break
    if scoped:
        counts['review'] = {**Counter(row['state'] for row in scoped.values()), 'count':len(scoped)}
        counts['reviewed_releases'] = [{**row['release'], 'state':row['state']} for row in scoped.values()]
    counts['reclaimable_candidates'] = len(entries)
    counts['reclaimable_D_allocated_bytes'] = reclaimable_bytes
    if fast_relief:
        counts.update(D_runway_shortfall_bytes=relief, E_stage_growth_budget_bytes=budget,
                      original_restore_deferred=True)
    return entries, counts


def _D_history_relief(cold, version_root):
    from scripts.run_private_subset_reuse_queue import _current_operation
    from stockagent.data_sync.archive_schedule import SOURCE_PUBLICATION_RUNWAY, source_write_budget

    planned = max(SOURCE_PUBLICATION_RUNWAY.values())
    try:
        _, progress = _current_operation(version_root)
        for dataset, row in progress['datasets'].items():
            if dataset in SOURCE_PUBLICATION_RUNWAY and isinstance(row, dict) and 'snapshot_id' not in row:
                planned = max(planned, source_write_budget(dataset, row.get('pending_D_object_bytes')))
    except (OSError, SnapshotError, ValueError, KeyError):
        pass  # The initial runway is still authoritative without a measured seal.
    free = shutil.disk_usage(cold).free
    shortfall = max(0, _source_cold_minimum(cold) + planned - free)
    if cold==handoff.AUTHORITY and version_root==local_migration_window.VERSION_STATE:
        from stockagent.data_sync.archive_capacity_recovery import read_source_publication_requirement
        demand = read_source_publication_requirement(free=free,wave=max(SOURCE_PUBLICATION_RUNWAY.values()),now=time.time())
        if demand:
            shortfall = max(shortfall,demand['D_source_shortfall_bytes'])
    return shortfall


def reconcile_retired_drive_history(entry, plan, enabled, waiver):
    """Close a Drive handoff when another owner has already retired every D generation."""
    from stockagent.data_sync.repack_retirement import _require_not_current_head
    from stockagent.data_sync.superseded_repack_history import catalog_retirement_proof

    releases = plan['releases']
    if (not waiver or not releases or entry.name != spool.identity(plan)
            or (entry/'D-return-request.json').exists() or not (entry/'sealed.json').is_file()
            or any(v['dataset'] != plan['dataset'] or os.path.lexists(COLD/handoff._manifest_path(v))
                   for v in releases)):
        return False
    sealed, remote = (spool.document(entry/name) for name in ('sealed.json','remote.json'))
    binding = handoff.remote_binding(plan, sealed, remote,
                    allow_provider_sha256=provider_checksum_allowed(plan, enabled, entry=entry))
    if not re.fullmatch('[a-f0-9]{64}',str(binding['sha256'])) or type(binding['bytes']) is not int or binding['bytes']<=0:
        raise SnapshotError('verified Drive carrier lacks an encoded checksum or size')
    identities = [(v['snapshot_id'],v['manifest_sha256']) for v in releases]
    path = entry/'D-history-disposition.json'
    cached = spool.document(path) if path.is_file() else {}
    record = cached.get('record', {})
    witnesses = record.get('prior_retirements') if isinstance(record,dict) else None
    cache_matches = (isinstance(witnesses,list) and spool.identity(record) == cached.get('sha256')
            and record.get('contract') == spool.CONTRACT+'.D_history_disposition'
            and record.get('binding') == binding and record.get('request_sha256') == waiver
            and record.get('dataset') == plan['dataset'] and len(witnesses) == len(releases)
            and all(isinstance(p,dict) and p.get('contract')=='stockagent.catalog_retired_history_binding.v1'
                    and (p.get('original_snapshot_id'),p.get('original_manifest_sha256'))==identity
                    for p,identity in zip(witnesses,identities)))
    if cache_matches:
        for version,digest in identities:
            _require_not_current_head(COLD,plan['dataset'],digest,version)
    else:
        workspace = workspace_volume.path('migration').parent
        proofs = []
        for version, digest in identities:
            proof = catalog_retirement_proof(COLD,workspace,plan['dataset'],version,digest)
            if proof is None:
                return False
            proofs.append(proof)
        record = {'contract':spool.CONTRACT+'.D_history_disposition','dataset':plan['dataset'],
                  'binding':binding,'request_sha256':waiver,'prior_retirements':proofs,
                  'additional_D_bytes_reclaimed':0,'new_restore_performed':False}
        atomic_write_json(path, {'record':record,'sha256':spool.identity(record)})
    # This acknowledges an older exact retirement. It does not authorize
    # an unlink, return a parked release or replace the remote restore index.
    job_path = STATE/'jobs'/(entry.name+'.json')
    job = spool.document(job_path) if job_path.is_file() else {}
    if job.get('phase') != 'previously_retired' or job.get('disposition_sha256') != spool.identity(record):
        report_job(entry,plan,'previously_retired',disposition_sha256=spool.identity(record),
                   verification=remote.get('verification'),completed_items=len(releases),total_items=len(releases),
                   additional_D_bytes_reclaimed=0)
    return True


def cold_pass(base, entries, drive, *, discover=True, upload_ready=True):
    from stockagent.data_sync.repack_retirement import load_journal

    if not HISTORY_POLICY.is_file():
        return False
    enabled = history_policy()
    mode = local_migration_window.policy()
    valid_request = enabled.get('request_sha256')
    parking_active = (mode['mode'] == 'continuous' and not mode.get('drive_return_only')
                      and valid_request == mode.get('request_sha256'))
    waiver = local_migration_window.restore_waiver() if parking_active else None
    relief = _D_history_relief(COLD, local_migration_window.VERSION_STATE) if waiver else 0
    known, parked_identities = set(), set()
    blocked = False
    parked_count = parked_bytes = 0
    for entry in sorted(entries, key=lambda path: (not (path/'D-return-request.json').is_file(),
                                                   reclaim_priority(path))):
        plan = spool.document(entry/'plan.json')
        known.update(item['manifest_sha256'] for item in plan['releases'])
        retry = entry/'D-handoff-retry.json'
        returned = entry/'D-return.json'
        if returned.is_file() and spool.document(returned).get('E_cleanup_completed') is True:
            continue
        parked = entry/'D-retirement.json'
        try:
            receipt = load_journal(parked) if parked.is_file() else {}
            if receipt.get('state') == 'completed' and not returned.is_file():
                parked_count += len(plan['releases'])
                parked_bytes += receipt['reclaimed_D_allocated_bytes']
                parked_identities.update(item['manifest_sha256'] for item in plan['releases'])
            if (parking_active and receipt.get('state') not in {'removing','completed'}
                    and (entry/'remote.json').is_file()
                    and any(not os.path.lexists(COLD/handoff._manifest_path(release)) for release in plan['releases'])):
                # A checked cloud carrier survives concurrent retirement of
                # its original manifest. Another release can still synchronize
                # and do its own D handoff while this exact source is missing.
                prior = spool.document(retry) if retry.is_file() else {}
                if prior.get('history_recheck_after', 0) <= time.time():
                    try:
                        if reconcile_retired_drive_history(entry, plan, enabled, waiver):
                            continue
                    except EXPECTED_FAILURES as error:
                        atomic_write_json(retry, {'missing_source_manifest':True,'retry_at_epoch':0,
                                                  'history_recheck_after':time.time()+300,'reason':str(error)})
                        report_job(entry,plan,'waiting',reason=error_reason(error))
                        continue
                    atomic_write_json(retry, {'missing_source_manifest':True, 'retry_at_epoch':0,
                                              'history_recheck_after':time.time()+300})
                    job_path = STATE/'jobs'/(entry.name+'.json')
                    job = spool.document(job_path) if job_path.is_file() else {}
                    if job.get('phase') != 'waiting' or job.get('reason') != 'incremental_base_missing':
                        report_job(entry, plan, 'waiting', reason='incremental_base_missing')
                continue
            if retry.is_file():
                deferred = spool.document(retry)
                if deferred.get('retry_at_epoch',0) > time.time():
                    can_resume_local = False
                    detail = deferred.get('reason','')
                    if (parking_active and provider_checksum_allowed(plan, enabled, entry=entry)
                            and ('limit reached' in detail or detail.startswith('retirement owner busy: '))
                            and (entry/'D-handoff-remote.json').is_file()):
                        sealed = spool.document(entry/'sealed.json')
                        remote = spool.document(entry/'remote.json')
                        binding = handoff.remote_binding(plan,sealed,remote,allow_provider_sha256=True)
                        can_resume_local = recent_provider_control(entry,drive,plan,remote,binding)
                    if not can_resume_local:
                        blocked = True
                        continue
            if returned.is_file():
                return_parked(base, entry, drive)
                return True
            request = entry/'D-return-request.json'
            if receipt.get('state') in {'removing','completed'} and request.is_file():
                wanted = spool.document(request)
                dry = spool.document(entry/'D-handoff-plan.json')
                if (wanted.get('contract') != handoff.CONTRACT+'.request'
                        or wanted.get('binding') != dry['binding']):
                    raise SnapshotError('D return request differs from its parked release')
                return_parked(base, entry, drive)
                return True
            if (receipt.get('state') in {'removing','completed'} and not parking_active
                    and (receipt['plan']['binding'].get('verification') != spool.PROVIDER_SHA256
                         or mode.get('drive_return_only') or mode['mode'] == 'incremental_only')):
                return_parked(base, entry, drive)
                return True
            if receipt.get('state') == 'completed':
                continue
            if not parking_active or not (entry/'remote.json').is_file():
                continue
            provider_only = provider_checksum_allowed(plan, enabled, entry=entry)
            if spool.cloud_proof(spool.document(entry/'remote.json'), allow_provider_sha256=provider_only):
                park_d(entry, drive, provider_only=provider_only)
                return True
        except EXPECTED_FAILURES as error:
            delay = 60 if str(error).startswith('retirement owner busy: ') else 300
            retry_at = time.time()+delay
            retry_state = {'retry_at_epoch':retry_at, 'reason':str(error)}
            if isinstance(error,handoff.SharedVersionReference):
                retry_state['shared_reference'] = {'member':error.member,'owner':error.owner,
                                                    'plan_sha256':spool.identity(plan)}
            atomic_write_json(retry, retry_state)
            report_job(entry,plan,'waiting',reason=error_reason(error),next_retry_at_epoch=retry_at)
            report(STATE, 'waiting_D_handoff', reason=str(error))
            blocked = True
    discovery = STATE/'cold-handoff-discovery.json'
    previous = spool.document(discovery) if discovery.is_file() else {}
    scope = [enabled.get('provider_sha256_releases', []), enabled.get('provider_sha256_verified_history', False),
             enabled.get('review_local_history', [])]
    if waiver:
        scope.extend([waiver, bool(relief)])
        if relief:
            scope.append(workspace_volume.scratch_write_reserve(workspace_volume.configuration(), migration=True))
    scope_sha = spool.identity(scope)
    current_scope = previous.get('scope_sha256') == scope_sha
    if current_scope and refresh_review_handoff(previous, parked_identities):
        atomic_write_json(discovery, previous)
    ready = previous.get('review_verification_queue', ()) if current_scope else ()
    new_proof = discover and not blocked and parking_active and not waiver and verify_enrolled_history(enabled, ready)
    # Review on the original clock regardless of D capacity. Actual runway
    # still determines which temporary retirement can safely relieve D.
    review_due = previous.get('observed_at_epoch', 0) + 300 <= time.time()
    # A held plan retains its own retry and all its fixed identities in
    # known. Independent releases can still be reviewed on the normal clock.
    if discover and parking_active and (new_proof or not current_scope or review_due):
        report(STATE,'discovering_D_history',parked_releases=parked_count,
               reclaimed_D_allocated_bytes=parked_bytes)
        start = time.monotonic()
        newly_enrolled, counts = admit_verified_history(base, known, enabled, parked=parked_identities,
                                                       migration_request=waiver, relief=relief)
        atomic_write_json(discovery, {'observed_at_epoch':time.time(),'elapsed_seconds':time.monotonic()-start,
                                     'scope_sha256':scope_sha,**counts})
        if newly_enrolled and upload_ready:
            drain(newly_enrolled, drive)
            cold_pass(base, [*entries,*newly_enrolled], drive, discover=False)
            return True
    if parked_count and not blocked:
        report(STATE, 'holding_D_history', parked_releases=parked_count,
               reclaimed_D_allocated_bytes=parked_bytes)
    return bool(parked_count or blocked)


EXPECTED_FAILURES = (SnapshotError, OSError, ValueError, KeyError, tarfile.TarError)


def defer(entry, error, drive=None):
    external = isinstance(error, spool.DriveDeferred)
    retry_at = time.time()+(300 if external else 60)
    atomic_write_json(entry/'retry.json', {'contract':spool.CONTRACT+'.retry',
        'retry_at_epoch':retry_at, 'reason':type(error).__name__,
        'drive_generation':getattr(drive,'generation','shared')})
    sealed = entry/'sealed.json'
    report_job(entry,spool.document(entry/'plan.json'),'waiting',reason=error_reason(error),
               next_retry_at_epoch=retry_at, total_bytes=spool.document(sealed)['bytes'] if sealed.is_file() else None)
    report(STATE, 'waiting_drive' if external else 'waiting_retry', reason=str(error))
    print(str(error), file=sys.stderr)
    return external


def drain(pending, drive):
    """Keep one sequential stage writer and one independent network transfer."""
    def finish(in_flight):
        try:
            in_flight[1].result()
        except EXPECTED_FAILURES as error:
            return defer(in_flight[0], error, drive)
        return False

    in_flight = None
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix='drive-transfer') as pool:
        for entry in pending:
            if in_flight is not None and in_flight[1].done():
                if finish(in_flight):
                    return
                in_flight = None
            try:
                prepared = prepare(entry, report_sealing=in_flight is None)
            except EXPECTED_FAILURES as error:
                if defer(entry, error, drive):
                    return
                continue
            if prepared is None:
                continue
            if in_flight is not None and finish(in_flight):
                return
            in_flight = (entry, pool.submit(transfer, entry, drive, prepared))
        if in_flight is not None:
            finish(in_flight)


def run(base, *, restore_id=None, return_id=None):
    if base.resolve() != base:
        raise SnapshotError('Drive spool workspace redirected')
    if not (restore_id or return_id) and drive_oauth_cutover.handoff_wait(STATE):
        return
    with _try_publication_lock(STATE/'owner.lock'):
        drive = transport()
        if drive is None:
            report(STATE, 'waiting_drive_authorization')
            if restore_id is not None or return_id is not None:
                raise SnapshotError('Drive authorization is required to download this carrier')
            return
        if restore_id is not None:
            return restore(base, restore_id, drive)
        if return_id is not None:
            if re.fullmatch(r'[a-f0-9]{64}', return_id) is None:
                raise SnapshotError('invalid D return identity')
            return return_parked(base, base/return_id, drive).manifest['snapshot_id']
        generation = getattr(drive,'generation','shared')
        pending, deferred_until, provider_backoff, entries, external, staged = [], [], [], [], 0, 0
        for entry in sorted(base.iterdir()):
            if re.fullmatch(r'[a-f0-9]{64}', entry.name) is not None and (entry/'plan.json').is_file():
                if entry.is_symlink():
                    raise SnapshotError('Drive spool entry is redirected')
                entries.append(entry)
                if not (entry/'carrier-retirement.json').is_file() or (entry/(entry.name+'.tar')).exists():
                    if (entry/'external-upload.json').is_file():
                        # This upload has a distinct Drive application owner.
                        # Its metadata receipt alone cannot authorize retirement.
                        external += 1
                        continue
                    retry = entry/'retry.json'
                    retry_state = spool.document(retry) if retry.is_file() else {}
                    retry_at = retry_state.get('retry_at_epoch', 0)
                    if retry_state.get('reason') == 'DriveDeferred' and retry_state.get('drive_generation','shared') != generation:
                        retry_at = 0
                    if retry_at <= time.time():
                        pending.append(entry)
                    else:
                        deferred_until.append(retry_at)
                        if retry_state.get('reason') == 'DriveDeferred':
                            provider_backoff.append(retry_at)
                else:
                    staged += 1
        if (local_migration_window.policy().get('drive_return_only')
                or any((entry/'D-return-request.json').is_file() and not (entry/'D-return.json').is_file()
                       for entry in entries)) and cold_pass(base, entries, drive):
            return
        if provider_backoff:
            # A Drive quota response only stalls transfers. Local reconstruction
            # and exact scope review can advance during that deadline.
            cold_pass(base, entries, drive, upload_ready=False)
            report(STATE, 'waiting_drive', next_retry_at_epoch=max(provider_backoff), staged=staged,
                   drive_generation=generation)
        elif pending:
            # Resume sealed output before funding another E write. Network
            # quota, E admission and the original D owners are independent.
            drain(sorted(pending, key=lambda path: (reclaim_priority(path), not (path/'sealed.json').is_file())), drive)
            cold_pass(base, entries, drive, discover=False)
        elif deferred_until:
            # Reconcile existing journals without submitting another upload
            # while Drive has scheduled a retry.
            cold_pass(base, entries, drive, discover=False)
            report(STATE, 'waiting_retry', next_retry_at_epoch=min(deferred_until), staged=staged)
        elif cold_pass(base, entries, drive):
            return
        elif external:
            report(STATE, 'waiting_external_readback', pending_external=external, staged=staged)
        else:
            report(STATE, 'idle', staged=staged)


def run_cycle(base):
    """Keep the wire busy across sealed packages and rerun local admission independently."""
    stopping, local_idle = Event(), Event()

    def local_lane():
        while True:
            local_idle.clear()
            try:
                run(base)
            except EXPECTED_FAILURES as error:
                report(STATE, 'waiting_retry', reason=type(error).__name__)
                print(str(error), file=sys.stderr)
            finally:
                local_idle.set()
            if stopping.wait(60):
                return

    # Leave room below the service's 9h start limit for a bounded single
    # transfer. This deadline is checked between uploads, never during one.
    turn_ends = time.monotonic()+30*60
    with ThreadPoolExecutor(max_workers=1) as executor:
        original = executor.submit(local_lane)
        try:
            while time.monotonic() < turn_ends:
                if not direct_pack_pass(base):
                    break
                path = STATE/'direct-packs/status.json'
                status = spool.document(path) if path.is_file() else {}
                if status.get('stage') == 'waiting_turn':
                    continue
                deadline = status.get('next_retry_at_epoch')
                until = deadline-time.time() if type(deadline) in {int,float} else 60
                if 0 < until < 60 and status.get('reason') == 'drive_provider_limit':
                    time.sleep(until)
                elif local_idle.wait(max(1,min(60,until))):
                    break
        except EXPECTED_FAILURES as error:
            print(str(error), file=sys.stderr)
        finally:
            stopping.set()
        original.result()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument('--enroll', nargs='+', type=Path, help='Fixed original recovery receipt paths')
    actions.add_argument('--restore', metavar='PLAN_SHA256', help='Download and validate an original sealed tar onto E')
    actions.add_argument('--return-d', metavar='PLAN_SHA256', help='Restore an enrolled historical release to D')
    actions.add_argument('--oauth-authorize', action='store_true', help='Authorize the downloaded dedicated Google OAuth client')
    actions.add_argument('--oauth-cutover', action='store_true', help='Verify and activate the authorized dedicated client')
    actions.add_argument('--sync-packs', action='store_true', help='Immediately advance the existing direct upload lane')
    actions.add_argument('--restore-packs', metavar='MANIFEST_SHA256', help='Restore an enrolled packed version onto E')
    args = parser.parse_args()
    if args.oauth_authorize:
        try:
            drive_oauth_cutover.authorize(STATE,DRIVE_ALIAS,DRIVE_FOLDER)
        except (OSError,ValueError,SnapshotError) as error:
            print(f'StockAgent OAuth enrollment did not complete ({type(error).__name__}).',file=sys.stderr)
            raise SystemExit(75)
        return
    base = workspace_volume.path('migration', create=True)/'drive-archive-spool'
    base.mkdir(mode=0o700, parents=True, exist_ok=True)
    if base.resolve() != base:
        raise SnapshotError('Drive spool base redirected')
    if args.oauth_cutover:
        was_active = (STATE/'oauth-dedicated/active.json').is_file()
        if drive_oauth_cutover.advance(STATE,base,DRIVE_ALIAS,DRIVE_FOLDER,original_binary()) and not was_active:
            from stockagent.data_sync.archive_capacity_recovery import wake_consumer
            wake_consumer('stockagent-drive-migration-spool.service')
        return
    if args.enroll:
        _check_d_primary_mount(COLD)
        plan = spool.fixed_members(COLD, spool.document(CATALOG), [item.absolute() for item in args.enroll])
        print(enqueue_plan(base, plan).name)
        return
    if args.sync_packs:
        direct_pack_pass(base)
        return
    if args.restore_packs:
        digest = packed._validate_hash(args.restore_packs, 'direct Drive restore')
        root = STATE/'direct-packs'
        drive = transport()
        if drive is None:
            raise SnapshotError('Drive authorization is required to restore this packed version')
        with _try_publication_lock(root/'restore-locks'/(digest+'.lock')):
            restored = drive_direct_packs.restore_version(root, workspace_volume.path('verify', create=True)
                /'drive-pack-versions', drive, digest, admit=_source_workspace_write)
        print(restored)
        return
    if not (args.restore or args.return_d):
        run_cycle(base)
        return
    try:
        restored = run(base, restore_id=args.restore, return_id=args.return_d)
    except EXPECTED_FAILURES as error:
        # Preserve detailed private failures locally; this observer records
        # only a bounded reason and never successful bytes for an aborted turn.
        report(STATE, 'waiting_retry', reason=type(error).__name__)
        print(str(error), file=sys.stderr)
        raise SystemExit(75)
    else:
        if restored is not None:
            print(restored)


if __name__ == '__main__':
    main()
