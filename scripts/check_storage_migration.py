#!/usr/bin/env python3
"""Check the same minute-level storage evidence that the data monitor shows."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if __package__ in (None, ''):
    sys.path.insert(0, str(ROOT))

from stockagent.data_sync.storage_automation import failed_local_owners, systemd_observations
from stockagent.data_sync.storage_migration_health import TIMER_OVERRIDES, next_service_check, public_status
from stockagent.data_sync.storage_monitor import read_snapshot


DEFERRED_LOCAL_OWNERS = frozenset(
    f'stockagent-registered-data-{phase}.service' for phase in ('daily', 'intraday', 'backfill', 'features')
) | {'stockagent-taifex-rules.service', 'stockagent-training-recipes.service'}


def inspect_local_owners(failed):
    units = {name: name.removesuffix('.service') for name in sorted(set(failed) | DEFERRED_LOCAL_OWNERS)}
    details = systemd_observations(units, timer_overrides=TIMER_OVERRIDES, include_next=True)
    now = time.time()
    failures, deferred = [], []
    for name in units:
        observation = details.get(name, {})
        unit = observation.get('service', {})
        row = {'id': name, 'active_state': unit.get('ActiveState', 'unknown'), 'result': unit.get('Result'),
               'exit_status': unit.get('ExecMainStatus'), 'last_exit': unit.get('ExecMainExitTimestamp'),
               'retry_timer_active': observation.get('scheduler_active') is True,
               'triggered_by': unit.get('TriggeredBy') or None,
               'next_timer_at': next_service_check(observation, now)}
        if name in failed:
            failures.append(row)
        elif (row['active_state'], row['result'], row['exit_status']) == ('inactive', 'success', '75'):
            deferred.append(row)
    return failures, deferred


def _capacity_row(available, floor, next_batch=None, *, reserved=0):
    target = (max(floor, next_batch) if type(next_batch) is int else floor) + reserved
    return {'state': 'ready' if available >= floor + reserved else 'blocked',
            'available_bytes': available, 'reserve_bytes': floor,
            'next_batch_state': 'ready' if available >= target else 'blocked',
            'next_batch_required_bytes': target,
            'next_batch_shortfall_bytes': max(0, target - available),
            'next_batch_target_basis': 'observed_batch' if type(next_batch) is int else 'reserve_only'}


def _migration_capacity(available, ordinary_floor, scratch_floor, batch_required, *, reserved=0):
    """Show the measured batch growth against the E migration allowance."""
    next_growth = max(0, batch_required - ordinary_floor)
    required = scratch_floor + next_growth + reserved
    return {'migration_state': 'ready' if available >= required else 'blocked',
            'migration_floor_bytes': scratch_floor,
            'migration_headroom_bytes': max(0, available - scratch_floor - reserved),
            'migration_next_batch_required_bytes': required,
            'migration_next_batch_shortfall_bytes': max(0, required - available),
            'normal_reserve_shortfall_bytes': max(0, ordinary_floor + reserved - available)}


C_PHYSICAL_EARLY_WARNING_BYTES = 72 * 1024**3


def observed_C_cache_reservations(root):
    """Read existing cooperating cache leases; never create or reap controls."""
    from stockagent.data_sync.cache_capacity import CONTROL_ROOT
    from stockagent.data_sync.completed_forward_capacity import capacity_status, CapacityDeferred
    device = root.stat().st_dev
    controls = CONTROL_ROOT / f'stockagent-capacity-{os.geteuid()}' / f'filesystem-{device}'
    try:
        if not controls.exists() and not controls.is_symlink():
            return 0, 'no_existing_cache_controls'
        parent, child = controls.parent.lstat(), controls.lstat()
        if (controls.resolve(strict=True) != controls or child.st_dev != device
                or any(not stat.S_ISDIR(s.st_mode) or s.st_uid != os.geteuid()
                       or stat.S_IMODE(s.st_mode) != 0o700 for s in (parent, child))):
            return None, 'unverified_cache_controls'
        lock = controls/'.namespace-capacity.lock'
        if not lock.is_file() or lock.is_symlink():
            return None, 'unverified_cache_lock'
        observed = capacity_status(controls, timeout_seconds=0.25)
        return observed['reserved_growth_bytes'], 'cooperating_cache_writers'
    except (OSError, CapacityDeferred, ValueError, KeyError):
        return None, 'cache_reservations_unconfirmed'


def C_runway_status(physical, dispatch_floor, reserved, reservation_scope, next_growth=None):
    """Advisory runway only: neither modifies a gate nor admits a production write."""
    # No planned batch is a reserve-only check, not a proof its growth is zero.
    forecast = (reserved or 0) + (next_growth or 0)
    warning = max(dispatch_floor, C_PHYSICAL_EARLY_WARNING_BYTES) + forecast
    hard_reference = dispatch_floor + forecast
    state = ('below_existing_gate' if physical < dispatch_floor else
             'early_warning' if physical < warning else
             'unknown_commitments' if reserved is None else 'within_advisory_runway')
    return {'state': state, 'advisory_only': True,
            'early_warning_required_bytes': warning,
            'early_warning_shortfall_bytes': max(0, warning-physical),
            'dispatch_gate_reference_bytes': hard_reference,
            'active_cache_reservation_bytes': reserved, 'reservation_scope': reservation_scope,
            'planned_peak_growth_bytes': next_growth,
            'projection_basis': 'observed_batch' if next_growth is not None else 'reserve_only'}


def live_capacity(report, *, c_next_growth=None):
    """Verify the installed volume identities and measure their current write headroom."""
    from stockagent.data_sync import workspace_volume
    from stockagent.data_sync.cache_capacity import acquisition_dispatch_status
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    from stockagent.data_sync.dataset_migration import _source_cold_minimum, source_pack_runway
    from stockagent.data_sync.desync_snapshots import SnapshotError

    config = workspace_volume.configuration()
    result = {}
    try:
        acquisition_root = ROOT/'service_data/stockagent-live'
        probe = acquisition_dispatch_status(acquisition_root)
        backing = probe.get('backing_volume') or {}
        physical = probe.get('physical_free_bytes', backing.get('physical_free_bytes'))
        required = probe.get('required_bytes_including_reserve',
                             backing.get('required_bytes', probe.get('required_bytes')))
        if type(physical) is not int or type(required) is not int or min(physical, required) < 0:
            result['C'] = {'state': 'unknown', 'reason': probe.get('reason', 'physical_capacity_unverified'),
                           'guest_available_bytes': probe.get('available_bytes')}
        else:
            result['C'] = {**_capacity_row(physical, required), 'dispatch_state': probe['state'],
                           'reason': probe.get('reason'), 'guest_available_bytes': probe.get('available_bytes')}
            if probe['state'] != 'admitted':
                result['C']['state'] = 'blocked'
            reserved, scope = observed_C_cache_reservations(acquisition_root)
            result['C']['early_warning'] = C_runway_status(physical, required, reserved, scope, c_next_growth)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        result['C'] = {'state': 'unknown', 'error_type': type(error).__name__}
    try:
        checked = workspace_volume.check(physical=True, c=config)
        guest = shutil.disk_usage(checked['mount_point']).free
        backing = checked['physical_free_bytes']
        floor = workspace_volume.catalog_write_reserve(config)
        available = min(guest, backing)
        reserved = workspace_volume.observed_reserved_growth(config)
        target = report.get('E_next_batch_target_bytes')
        batch = _capacity_row(available, floor, target, reserved=reserved)
        result['E'] = {**batch, 'guest_available_bytes': guest, 'windows_available_bytes': backing,
                       'reserved_growth_bytes': reserved}
        migration_floor = workspace_volume.scratch_write_reserve(config, migration=True)
        if migration_floor < floor:
            result['E'].update(_migration_capacity(available, floor, migration_floor,
                target if type(target) is int else floor, reserved=reserved))
    except (OSError, ValueError, KeyError, SnapshotError, subprocess.SubprocessError) as error:
        result['E'] = {'state': 'unknown', 'error_type': type(error).__name__}
    try:
        cold = Path(config['cold_root'])
        _check_d_primary_mount(cold)
        available, floor = shutil.disk_usage(cold).free, _source_cold_minimum(cold)
        result['D'] = _capacity_row(available, floor, report.get('D_next_batch_target_bytes'))
        if 'migration_floor_bytes' in result['E']:
            e = result['E']
            e['source_pack_estimate'] = source_pack_runway(e_free=e['available_bytes'],
                e_floor=e['migration_floor_bytes'], reserved=e['reserved_growth_bytes'],
                d_writable=max(0, available - floor))
        codec_floor, codec_max = report.get('D_codec_work_floor_bytes'), report.get('D_codec_max_object_bytes')
        if type(codec_floor) is int and 0 < codec_floor <= floor and type(codec_max) is int and codec_max >= 0:
            result['D'].update(codec_work_floor_bytes=codec_floor,
                codec_max_object_bytes=min(codec_max, max(0,available-codec_floor)//2))
    except (OSError, ValueError, KeyError, SnapshotError, subprocess.SubprocessError) as error:
        result['D'] = {'state': 'unknown', 'error_type': type(error).__name__}
    return result


def _catalog_progress(version_state, cold):
    """Bind the active plan and installed seals, without scanning data trees."""
    from stockagent.data_sync.local_migration_window import _receipt_document, catalog_baseline_coverage, catalog_work_scope
    from stockagent.data_sync.packing_checkpoint import catalog_seal_evidence

    current = _receipt_document(version_state/'current.json')
    operation = Path(current.get('operation_directory', ''))
    if operation.parent != version_state/'operations' or operation.resolve(strict=True) != operation:
        raise ValueError('invalid operation directory')
    progress = _receipt_document(operation/'progress.json')
    datasets = progress.get('datasets')
    if (progress.get('contract') != 'all_catalog_incremental_migration_v1'
            or not current.get('plan_sha256') or progress.get('plan_sha256') != current['plan_sha256']
            or not isinstance(datasets, dict) or not 0 < len(datasets) == progress.get('source_count') <= 256
            or not re.fullmatch('[0-9a-f]{64}',str(progress.get('plan_sha256')))
            or not all(re.fullmatch('[a-z0-9][a-z0-9-]{0,127}',name) and isinstance(row,dict)
                       for name,row in datasets.items())):
        raise ValueError('mismatched migration plan')
    accepted, refreshing = catalog_baseline_coverage(operation, datasets)
    pending = {}
    invalid = []
    for name in sorted(datasets.keys() - accepted - refreshing):
        row = datasets[name]
        diagnostic = {'state':row.get('state'), 'attempts':row.get('attempts'),
                      'last_error_type':row.get('error_type'), 'retry_at_epoch':row.get('retry_at_unix')}
        # The publisher may still be working on another dataset when the
        # independent installer finishes. An earlier attempt can meanwhile
        # leave its installed_D_seal on the same row.
        seal = row.get('installed_D_seal')
        attempt = row.get('attempt_id')
        prior = row.get('last_failure')
        interrupted = row.get('last_interruption') or {}
        resuming = (row.get('state')=='processing' or row.get('state')=='waiting_retry'
                    and isinstance(interrupted,dict) and attempt and interrupted.get('attempt_id')==attempt)
        if (resuming and not row.get('pending_D_object_sha256')
                and isinstance(prior,dict) and isinstance(seal,dict)
                and prior.get('attempt_id') == seal.get('attempt_id')
                and row.get('scheduled_D_seal_sha256') == seal.get('encoded_sha256')):
            # A resumed attempt uses a checked predecessor. Do not
            # attribute that predecessor's install to the new attempt.
            attempt = prior.get('attempt_id')
            diagnostic['install_phase'] = 'resuming_previous_install'
        if not isinstance(seal,dict) or not attempt or seal.get('attempt_id') != attempt:
            seal = None
        if row.get('pending_D_object_sha256'):
            event = _receipt_document(operation/'sealed-installs'/(name+'.json'), limit=8192)
            seal = None
            if (event.get('contract') == 'stockagent.catalog_sealed_pack_install.v1'
                    and event.get('dataset') == name and event.get('attempt_id') == attempt
                    and event.get('expected_encoded_sha256') == row['pending_D_object_sha256']
                    and event.get('total_bytes') == row.get('pending_D_object_bytes')):
                diagnostic['install_phase'] = event.get('state')
                if event.get('state') == 'installed':
                    seal = {'attempt_id':attempt, 'encoded_sha256':row['pending_D_object_sha256'],
                            'bytes':row.get('pending_D_object_bytes')}
        if seal is not None:
            authority = cold if row.get('domain') == 'shared' else cold/'.local-state/private-history'
            valid = bool(row.get('domain') in ('shared','host_private')
                         and catalog_seal_evidence(operation, authority, name, attempt,
                                                   seal.get('encoded_sha256'), seal.get('bytes')))
            diagnostic['installed_object_verified'] = valid
            if not valid:
                invalid.append(name)
            else:
                diagnostic['installed_object_bytes'] = seal['bytes']
        pending[name] = diagnostic
    scope = catalog_work_scope(ROOT, operation, progress, accepted, refreshing, now=time.time(), cold=cold)
    return {'state':'blocked' if invalid else 'deferred' if scope['deferred'] and not scope['eligible_pending']
            else 'waiting' if pending else 'ready', 'catalog_scope':scope,
            'total':len(datasets), 'accepted':len(accepted), 'accepted_previous':len(refreshing),
            'missing_baselines':pending, 'unconfirmed_installs':invalid}


def _check_turnover(capacity, receipt, now):
    """Do not turn a funded work wave into a claim of permanent D capacity."""
    from stockagent.data_sync.archive_capacity_recovery import CONTRACT, NATIVE_ENCODING_AND_ROLLBACK_COPIES
    from stockagent.data_sync.storage_migration_health import MAX_SAMPLE_AGE

    free, required = capacity.get('available_bytes'), capacity.get('next_batch_required_bytes')
    if type(free) is not int or type(required) is not int or free < 0 or required <= 0:
        return {'state':'unknown', 'reason':'D_measurement_unavailable'}
    stamp = receipt.get('observed_at_epoch')
    current = (receipt.get('contract') == CONTRACT and type(stamp) in (int,float)
               and -5 <= now-stamp <= MAX_SAMPLE_AGE and type(receipt.get('source_objects_deleted')) is int
               and receipt['source_objects_deleted'] == 0)
    if current:
        for field in ('D_source_target_bytes','D_migration_target_bytes','prepared_required_free_bytes'):
            target = receipt.get(field)
            if type(target) is int and 0 < target < 2**63:
                required = max(required,target)
    result = {'state':'unknown', 'next_batch_shortfall_bytes':max(0,required-free)}
    if current and receipt.get('D_source_planning_basis') in ('resumed_D_sealed_batch','two_measured_sealed_batches'):
        from stockagent.data_sync.archive_schedule import source_write_budget, RESUMABLE_SOURCE_PUBLICATIONS
        size = receipt.get('D_source_exemplar_bytes')
        floor = receipt.get('D_source_reserve_bytes')
        wave = receipt.get('D_source_wave_bytes')
        dataset = receipt.get('D_source_dataset')
        if (type(size) is int and 0 < size < 2**62 and type(wave) is int and size <= wave <= 2*size
                and type(floor) is int and floor == capacity.get('reserve_bytes') and floor > 0
                and isinstance(dataset,str) and dataset in RESUMABLE_SOURCE_PUBLICATIONS
                and required == receipt.get('D_source_target_bytes') == floor+wave):
            # Count actual filesystem rounding for one matching object. This
            # never replaces the writer's fresh admission with a forecast.
            allocation = source_write_budget(dataset,size)
            result.update(forecast_dataset=dataset, previous_pack_allocation_bytes=allocation,
                          one_similar_pack_shortfall_bytes=max(0, floor+allocation-free),
                          forecast_only=True)
    if free >= required:
        return dict(result, state='ready')
    if not current:
        return dict(result, reason='D_recovery_evidence_unavailable')
    floor, maximum = receipt.get('D_codec_work_floor_bytes'), receipt.get('D_codec_max_object_bytes')
    if type(floor) is not int or type(maximum) is not int or floor <= 0 or maximum < 0:
        return dict(result, reason='D_recovery_budget_unavailable')
    budget = min(maximum, max(0,free-floor)//NATIVE_ENCODING_AND_ROLLBACK_COPIES)
    return dict(result, state='waiting' if budget else 'blocked', temporary_object_limit_bytes=budget,
                recovery_phase=receipt.get('state'), owner_wait=receipt.get('blocker'))


def _reader_runway(workspace, capacity):
    """One advisory sample for all cold readers, without triggering automounts."""
    from stockagent.data_sync import workspace_volume
    config = workspace_volume.configuration()
    if Path(config['mount_point']) != workspace:
        raise ValueError('workspace reservation ledger unavailable')
    reserved = capacity.get('reserved_growth_bytes')
    if reserved is None:
        reserved = workspace_volume.observed_reserved_growth(config)
    free = min(capacity['guest_available_bytes'], capacity['windows_available_bytes'])
    floor = workspace_volume.background_write_reserve(config)
    return {'available_bytes': free, 'reserved_growth_bytes': reserved, 'floor_bytes': floor,
            'mountinfo': Path('/proc/1/mountinfo').read_text()}


def _reader_demand(probe, source, growth):
    from stockagent.data_sync import completed_forward_capacity as leases, working_set_policy
    request = growth + leases.CONTROL_HEADROOM_BYTES
    required = probe['floor_bytes'] + probe['reserved_growth_bytes'] + request
    return {'systemd_automount_observed': working_set_policy.automount_device(source, probe['mountinfo']) is not None,
            'E_requested_growth_bytes': request, 'E_required_free_bytes': required,
            'E_shortfall_bytes': max(0, required - probe['available_bytes']),
            'scope': 'single_restore_estimate_without_reservation'}


def _lock_snapshot(paths, proc):
    """One kernel observation. A pending request or an absent lock is never clearance to delete."""
    from stockagent.data_sync.kernel_locks import whole_file_locks

    def identity(path):
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError('not a regular owner lock')
        return (os.major(info.st_dev), os.minor(info.st_dev)), info.st_ino

    before = {name: identity(path) for name, path in paths.items()}
    with (proc/'locks').open('rb') as source:
        raw = source.read(4*1024**2 + 1)
    if len(raw) > 4*1024**2:
        raise ValueError('incomplete lock observation')
    raw = raw.decode('ascii')
    result = {}
    for name, path in paths.items():
        if before[name] != identity(path):
            raise ValueError('lock inode changed')
        result[name] = {'holders': [], 'waiters': []}
        for kind, mode, pid, waiting in whole_file_locks(raw, *before[name]):
            try:
                cgroup = (proc/str(pid)/'cgroup').read_text()
            except OSError:
                cgroup = ''
            unit = re.search(r'/(stockagent-[A-Za-z0-9_.@-]+\.service)(?:/|$)', cgroup, re.M)
            result[name]['waiters' if waiting else 'holders'].append({
                'pid': pid, 'service': unit[1] if unit else None, 'kind': kind, 'mode': mode})
    return result


def _retirement_probe(workspace, cold, *, proc=Path('/proc'), now=None,
                      activity=Path('/var/lib/stockagent/lakehouse-control/activity-lease.lock')):
    """Distinguish the last queue decision from who currently owns each scope."""
    from stockagent.data_sync import local_migration_window as window
    receipt = window._receipt_document(workspace/'migration/source-local-exact-repack/retirement-queue-status.json')
    entries = window._observed_entries(receipt, 'stockagent.source_local_repack_queue.v1.retirement-status',
                                        time.time() if now is None else now)
    if entries is None:
        return {'state': 'unknown', 'reason': 'retirement_snapshot_missing_or_stale'}
    waiting = Counter(str(row.get('reason') or row.get('state') or 'unclassified')
                      for row in entries if row.get('state') != 'completed')
    relative = '.local-state/locks/publish-retention-global.lock'
    locks = _lock_snapshot({'public': cold/relative, 'private': cold/'.local-state/private-history'/relative,
                            'activity': activity}, proc)
    return {'state': 'waiting' if waiting else 'ready', 'remaining_in_queue': sum(waiting.values()),
            'recorded_wait_by_reason': dict(waiting), 'queue_observed_at_epoch': receipt['observed_at_epoch'],
            'current_locks': locks}


def inspect_automation(report):
    """Local read-only readiness. A previous rollout does not prove a current poller."""
    from stockagent.data_sync import local_migration_window as window, storage_automation, transport_relocation
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.packed_object_placement import AUTHORITY, WORKSPACE
    from stockagent.data_sync.storage_migration_health import D_CAPACITY_RECEIPT
    from stockagent.data_sync.storage_progress import finmind_history_handoff_tasks

    def worker():
        live = storage_automation.lakehouse_readiness(repo_root=ROOT)
        receipt = window._receipt_document(storage_automation.WORKER_ROLLOUT)
        candidate = receipt.get('loaded_code_identity_sha256')
        ready = (live.get('local_ready') is True and live.get('loaded_worker_matches_current_code') is True
                 and receipt.get('state') == 'accepted' and receipt.get('publication_owner_boundary_verified') is True
                 and receipt.get('workflow_chains_preserved') is True
                 and candidate == receipt.get('candidate_code_identity_sha256')
                 and transport_relocation._accepted_worker_still_running(receipt, candidate))
        result = {'state':'ready' if ready else 'waiting' if live.get('worker_update_pending') else 'unknown',
                  'workflow_running':live.get('dataset_version_workflow_ready'),
                  'verified_pid':receipt.get('current_pid') if ready else None,
                  'error_type':live.get('error_type')}
        if ready:
            result['polling_code_sha256'] = candidate
        elif live.get('worker_update_pending') and receipt.get('state') == 'waiting_for_original_owner':
            # The rollout receipt describes the next candidate. A long-lived
            # activity may still be served by an earlier accepted generation.
            # Check its process and boot clock independently without claiming
            # a new rollout or reader acceptance.
            installed = window._receipt_document(window.VERSION_STATE.parent/'worker-ready.json')
            loaded = installed.get('code_identity_sha256')
            queued = receipt.get('candidate_code_identity_sha256')
            if (installed.get('state') == 'polling' and isinstance(loaded, str)
                    and re.fullmatch('[a-f0-9]{64}',loaded) and isinstance(queued,str)
                    and re.fullmatch('[a-f0-9]{64}',queued)):
                result['queued_code_sha256'] = queued
                current = transport_relocation._polling_worker_pid(loaded)
                if current:
                    result.update(polling_pid=current, polling_code_sha256=loaded)
        return result

    def reader():
        rows = finmind_history_handoff_tasks(WORKSPACE)
        row = next((item for item in rows if item.get('kind')=='finmind_history_handoff'), {})
        done = row.get('state') == 'completed' and row.get('complete_evidence') is True
        return {'state':'ready' if done else 'waiting' if row.get('state') in ('waiting','running') else 'unknown',
                'phase':row.get('phase'), 'reason':row.get('reason'),
                'C_reclaimed_files':(row.get('metrics') or {}).get('finmind_history_C_reclaimed')}

    reader_runway = None

    def cold_reader(dataset):
        nonlocal reader_runway
        from stockagent.data_sync import archived_working_sets, offline_candidate, working_set_policy
        enrolled = working_set_policy.enrollments()
        if dataset not in enrolled:
            return {'state':'unknown','reason':'unregistered_reader'}
        state = archived_working_sets._state_root(dataset)
        binding = window._receipt_document(state/'reader.json')
        private = AUTHORITY/'.local-state/private-history'
        fixed = offline_candidate.require_reader(private, dataset, binding)
        row = {'state':'waiting','reason':'fixed_pin_checked_restore_not_run',
               'fixed_pin_verified':True,'restore_requested':False}
        if ('E' in report.get('live_capacity', {}) and fixed is not None
                and binding.get('representation') != 'compressed-minute-cache-v1'):
            try:
                if reader_runway is None:
                    reader_runway = _reader_runway(WORKSPACE, report['live_capacity']['E'])
                growth = offline_candidate.restore_growth_bytes(private, binding, fixed)
                row.update(_reader_demand(reader_runway, enrolled[dataset]['source'], growth))
            except (OSError, ValueError, KeyError, TypeError, SnapshotError, subprocess.SubprocessError):
                row['estimate_unavailable'] = True
        return row

    probes = {'local_worker':worker, 'baseline':lambda: _catalog_progress(window.VERSION_STATE, AUTHORITY),
              'finmind_handoff':reader,
              'D_turnover':lambda: _check_turnover(report['live_capacity']['D'],
                            window._receipt_document(D_CAPACITY_RECEIPT), time.time())}
    if any(item.get('id') == 'old_generations' for item in report.get('checks', [])):
        probes['retirement'] = lambda: _retirement_probe(WORKSPACE, AUTHORITY)
    for name in report.get('live_systemd',{}).get('failed_services',[]):
        match = re.fullmatch(r'stockagent-working-set-reader-(offline-workset-[a-z0-9-]{1,96})\.service',name)
        if match:
            probes[match[1]] = lambda dataset=match[1]: cold_reader(dataset)
    result = {}
    for name, probe in probes.items():
        try:
            result[name] = probe()
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, SnapshotError, subprocess.SubprocessError) as error:
            result[name] = {'state':'unknown', 'error_type':type(error).__name__}
    return result


def retirement_forecast(previous, report, *, now):
    """Project net queue drain only. Pins and future arrivals are not timed."""
    from stockagent.data_sync.storage_migration_health import CONTRACT, MAX_SAMPLE_AGE
    def sample(value):
        if not isinstance(value,dict) or value.get('contract') != CONTRACT:
            raise ValueError
        item = value['automation']['retirement']
        stamp, total = item['queue_observed_at_epoch'], item['remaining_in_queue']
        reasons = item['recorded_wait_by_reason']
        if (item.get('state') not in ('waiting','ready') or type(stamp) not in (int,float)
                or not math.isfinite(stamp) or type(total) is not int or not 0 <= total < 2**31
                or not isinstance(reasons,dict) or any(type(n) is not int or n<0 for n in reasons.values())
                or sum(reasons.values()) != total):
            raise ValueError
        return stamp, total, reasons.get('retirement_pinned',0)

    try:
        start, old, old_pins = sample(previous)
        end, current, pins = sample(report)
    except (TypeError, ValueError, KeyError, OverflowError):
        return {'state':'unknown', 'reason':'missing_or_inconsistent_queue_evidence'}
    seconds = end-start
    if not -5 <= now-end <= MAX_SAMPLE_AGE or not 1800 <= seconds <= 7*86400:
        return {'state':'unknown', 'reason':'stale_or_incomparable_queue_clocks'}
    result = dict(scope='retirement_excluding_pins', elapsed_seconds=round(seconds),
                  net_decrease=old-current, pinned=pins, remaining_excluding_pins=current-pins)
    if old_pins != pins or old <= current or current == pins:
        return dict(result, state='unestimated', reason='changed_pins_or_no_net_drain')
    duration = math.ceil((current-pins)*seconds/(old-current))
    if duration > 366*86400:
        return dict(result, state='unestimated', reason='insufficient_rate')
    return dict(result, state='conditional', net_per_hour=round(3600*(old-current)/seconds,3),
                estimated_at_utc=datetime.fromtimestamp(end+duration,timezone.utc).isoformat())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot', type=Path, default=ROOT/'artifacts/live/data_monitor/storage_status.json')
    parser.add_argument('--json', action='store_true', help='output every checked service and stage')
    parser.add_argument('--require-complete', action='store_true', help='also fail while migration or a dependency is waiting')
    parser.add_argument('--live', action='store_true', help='also measure C/D/E and report current host service failures')
    parser.add_argument('--check-automation', action='store_true',
                        help='check live local workflow, poller, rollback budget, installed objects and reader cutover')
    parser.add_argument('--compare-report', type=Path,
                        help='compare an earlier live automation JSON for a conditional unpinned queue ETA')
    parser.add_argument('--service-namespace', action='store_true',
                        help='run read-only live probes in the WSL systemd mount view (requires root)')
    parser.add_argument('--c-next-growth-bytes', type=int,
                        help='optional measured peak writing budget for the C advisory only')
    args = parser.parse_args(argv)
    if args.compare_report and not args.check_automation:
        parser.error('--compare-report requires --check-automation')
    if args.check_automation and not args.live:
        parser.error('--check-automation requires --live')
    if args.c_next_growth_bytes is not None and (not args.live or not 0 <= args.c_next_growth_bytes < 2**62):
        parser.error('--c-next-growth-bytes needs --live and a nonnegative bounded byte count')
    if args.service_namespace:
        if not args.live:
            parser.error('--service-namespace requires --live')
        if os.readlink('/proc/self/ns/mnt') != os.readlink('/proc/1/ns/mnt'):
            command = ['nsenter', '--mount=/proc/1/ns/mnt', '--', sys.executable, '-B', str(Path(__file__).resolve()),
                       '--snapshot', str(args.snapshot.absolute()), '--live']
            if args.json:
                command.append('--json')
            if args.require_complete:
                command.append('--require-complete')
            if args.check_automation:
                command.append('--check-automation')
            if args.compare_report:
                command += ['--compare-report', str(args.compare_report.absolute())]
            if args.c_next_growth_bytes is not None:
                command += ['--c-next-growth-bytes', str(args.c_next_growth_bytes)]
            os.execvp(command[0], command)
    try:
        operations = read_snapshot(args.snapshot).get('operations')
        report = public_status(operations.get('migration_health')) if isinstance(operations, dict) else None
    except (OSError, ValueError):
        report = None
    if not report:
        report = {'state': 'unknown', 'reason': '等待儲存監控的新檢查收據'}
    if args.live:
        from stockagent.data_sync.desync_snapshots import SnapshotError

        try:
            names = failed_local_owners()
            failures, deferred = inspect_local_owners(names)
            report['live_systemd'] = {'state': 'measured', 'failed_services': names,
                                      'failure_details': failures, 'deferred_services': deferred}
        except (OSError, ValueError, subprocess.SubprocessError):
            report['live_systemd'] = {'state': 'unknown', 'failed_services': []}
        try:
            report['live_capacity'] = (live_capacity(report) if args.c_next_growth_bytes is None
                                       else live_capacity(report, c_next_growth=args.c_next_growth_bytes))
        except (OSError, ValueError, SnapshotError) as error:
            report['live_capacity'] = {volume: {'state': 'unknown', 'error_type': type(error).__name__}
                                       for volume in ('C', 'E', 'D')}
    if args.check_automation:
        report['automation'] = inspect_automation(report)
    if args.compare_report:
        from stockagent.data_sync.packed_object_placement import regular_document
        try:
            if not stat.S_ISREG(args.compare_report.lstat().st_mode):
                raise ValueError('prior report must be a regular file')
            previous = regular_document(args.compare_report, limit=1024**2)
        except (OSError, ValueError, SnapshotError):
            previous = None
        report['retirement_forecast'] = retirement_forecast(previous,report,now=time.time())
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(f"{report['state']}  {report.get('observed_at_utc') or '無收據時間'}")
        if report.get('reason'):
            print(report['reason'])
        forecast = report.get('retirement_forecast',{})
        if forecast.get('state') == 'conditional':
            print(f"舊世代每小時淨減 {forecast['net_per_hour']} 筆，依同速估計未固定部分至 "
                  f"{forecast['estimated_at_utc']}，另有 {forecast['pinned']} 筆固定引用待處理")
        elif forecast:
            print(f"舊世代未估時  {forecast['reason']}")
        for name, probe in report.get('automation',{}).items():
            print(f"  {name}  {probe['state']}  {probe.get('reason') or probe.get('phase') or ''}")
            if probe.get('forecast_only'):
                print(f"    {probe['forecast_dataset']} 按上一包配置 {probe['previous_pack_allocation_bytes']/2**30:.3f} GiB "
                      f"試算，單包尚差 {probe['one_similar_pack_shortfall_bytes']/2**30:.3f} GiB，實際提交時重新核定")
            if (cohort := probe.get('catalog_scope')) and cohort['deferred']:
                print(f"    完整清冊 {cohort['covered']}/{cohort['total']}，目前可處理 "
                      f"{cohort['covered']}/{cohort['eligible_total']}，其中 {cohort['refreshing']} 筆沿用已驗前版刷新。"
                      "永豐美股尚未首發，延後納入，保留未發布缺證。")
            for source, item in probe.get('missing_baselines',{}).items():
                print(f"    {source}  {item['state']}  {item.get('last_error_type') or ''}")
            if name == 'retirement' and 'current_locks' in probe:
                print(f"    上次回收排程尚餘 {probe['remaining_in_queue']} 筆  {probe['recorded_wait_by_reason']}")
                for scope, lock in probe['current_locks'].items():
                    for role, label in [('holders', '持鎖'), ('waiters', '排隊')]:
                        for owner in lock[role]:
                            print(f"    {scope} {label} {owner['mode']}  {owner['service'] or 'unknown'}  PID {owner['pid']}")
        for volume in ('E', 'D'):
            available = report.get(volume+'_available_bytes')
            floor = report.get(volume+'_target_bytes')
            if available is not None and floor is not None:
                target = report.get(volume+'_next_batch_target_bytes')
                reserved = report.get('E_reserved_growth_bytes') if volume == 'E' else 0
                gap = (f'距週轉目標 {max(0, max(target, floor) + reserved - available)/2**30:.3f} GiB'
                       if type(target) is int and type(reserved) is int else '尚無完整的下一批用量估算')
                print(f'{volume} 槽可用 {available/2**30:.3f} GiB，保留 {floor/2**30:.3f} GiB，{gap}')
        visible = report.get('checks', []) + [row for row in report.get('services', []) if row['state'] != 'ready']
        for row in visible:
            pending = f"，剩 {row['remaining']} 項" if row.get('remaining') else ''
            print(f"{row.get('label', row['id'])}  {row['state']}  {row['reason']}{pending}")
        if args.live:
            live = report['live_systemd']
            for volume, observation in report['live_capacity'].items():
                available = observation.get('available_bytes')
                reserve = observation.get('reserve_bytes')
                if available is None or reserve is None:
                    print(f"{volume} 槽即時量測  {observation.get('reason') or observation.get('error_type', 'unknown')}")
                else:
                    shortfall = observation.get('next_batch_shortfall_bytes', 0)
                    scope = '保留量' if observation.get('next_batch_target_basis') == 'reserve_only' else '週轉目標'
                    print(f"{volume} 槽即時量測  {available/2**30:.3f} GiB，保留 {reserve/2**30:.3f} GiB，"
                          f"{scope}尚差 {shortfall/2**30:.3f} GiB")
                    if warning := observation.get('early_warning'):
                        print(f"  C 容量預警（不影響放行） {warning['state']}；預警線 "
                              f"{warning['early_warning_required_bytes']/2**30:.3f} GiB")
                    if 'migration_floor_bytes' in observation:
                        print(f"  E 遷移週轉可用 {observation['migration_headroom_bytes']/2**30:.3f} GiB，"
                              f"週轉下限 {observation['migration_floor_bytes']/2**30:.3f} GiB，"
                              f"遷移批次預估缺口 {observation['migration_next_batch_shortfall_bytes']/2**30:.3f} GiB")
                        estimate = observation.get('source_pack_estimate')
                        if estimate:
                            print(f"  E 在途預約 {observation['reserved_growth_bytes']/2**30:.3f} GiB，"
                                  f"本次 E 封裝與 D 提交共同可用上限估計 {estimate['funded_pack_bytes']/2**30:.3f} GiB")
            if live['state'] == 'unknown':
                print('本機 systemd 探測未完成')
            else:
                print(f"本機失敗服務  {len(live['failed_services'])} 項")
                for row in live.get('failure_details', []):
                    retry = row['next_timer_at'] or ('已排程' if row['retry_timer_active'] else '查原觸發流程')
                    print(f"  {row['id']}  {row['result'] or row['active_state']}  exit={row['exit_status']}  {retry}")
                if deferred := live.get('deferred_services'):
                    print(f"本輪有工作暫緩的服務  {len(deferred)} 項")
                    for row in deferred:
                        print(f"  {row['id']}  exit=75  {row['next_timer_at'] or '等候原排程'}")
    for name, probe in report.get('automation',{}).items():
        if probe['state'] == 'ready':
            continue
        if args.require_complete:
            return 75
        scope = probe.get('catalog_scope') or {}
        if (name == 'baseline' and probe['state'] == 'deferred'
                and scope.get('deferred') == ['us-shioaji-history'] and scope.get('eligible_pending') == 0
                and scope.get('retirement_authority') is False):
            continue
        if probe['state'] != 'waiting':
            return 75
    if args.live and (report['live_systemd']['state'] == 'unknown' or report['live_systemd']['failed_services']):
        return 75
    if args.live and args.require_complete and report['live_systemd'].get('deferred_services'):
        return 75
    if args.live and any(item['state'] != 'ready' for item in report['live_capacity'].values()):
        return 75
    if args.live and args.require_complete and any(
            item.get('next_batch_shortfall_bytes', 0) for item in report['live_capacity'].values()):
        return 75
    if report['state'] in {'blocked', 'unknown'} or (args.require_complete and report['state'] != 'ready'):
        return 75
    return 0


if __name__ == '__main__':
    sys.exit(main())
