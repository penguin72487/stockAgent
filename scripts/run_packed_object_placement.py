#!/usr/bin/env python3
"""Advance one source-bound D -> E service-archive wave under original owners."""
from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
import json
import hashlib
import math
import os
import re
from pathlib import Path
import sys
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.run_bounded_storage_maintenance import TradingPriorityGuard
from stockagent.data_sync import packed_object_placement as placement, packed_snapshots as p, workspace_volume, retirement_turn
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.completed_forward_capacity import reserve_capacity, capacity_status, CONTROL_HEADROOM_BYTES
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.materialized_cache import process_references_many

COPY_CONTROL_BYTES = 16 * 1024**2


def wave_byte_budget(policy, workspace):
    """Plan against real free bytes; the original lease still admits writes."""
    from stockagent.data_sync.packed_archive_headroom import workspace_request
    request = workspace_request(policy)
    if policy['maximum_wave_bytes'] is not None and request is None:
        return policy['maximum_wave_bytes']
    config = workspace_volume.configuration()
    observed = workspace_volume.admit(0, c=config)
    available = min(observed['physical_free_bytes'], observed['filesystem_available_bytes'])
    controls = workspace/'migration/provider-state-temporary-20261103/capacity-leases'
    reserved = capacity_status(controls)['reserved_growth_bytes']
    floor = max(policy['reserve_bytes'], config['minimum_free_bytes'],
                request['available_bytes'] if request else 0)
    budget = max(0, available - floor - reserved - COPY_CONTROL_BYTES - CONTROL_HEADROOM_BYTES)
    limit = policy['maximum_wave_bytes']
    return budget if limit is None else min(limit, budget)


def recover_reader_adoption(state):
    """Retry the original control-role proof without restarting its worker."""
    identity = placement.reader_code_identity()
    status = state/'reader-adoption-status.json'
    if status.exists() or status.is_symlink():
        previous = placement.regular_document(status)
        retry = previous.get('retry_after_epoch')
        if (previous.get('reader_code_sha256') == identity and type(retry) in (int, float)
                and time.time() < retry <= time.time()+300):
            raise SnapshotError('placed archive reader adoption is waiting for its next proof check')
    evidence = state/'reader-rollouts'
    evidence.mkdir(mode=0o700, parents=True, exist_ok=True)
    if evidence.is_symlink() or evidence.resolve(strict=True) != evidence:
        raise SnapshotError('reader adoption evidence is redirected')
    output = evidence/(identity+'-'+str(time.time_ns())+'.json')
    try:
        result = subprocess.run(['/bin/bash', str(ROOT/'scripts/run_lakehouse_control.sh'), 'python',
            'scripts/rollout_lakehouse_source_policy.py', '--placement-readers-only', '--output', str(output)],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=240)
        if result.returncode:
            raise SnapshotError('placed archive reader proof awaits the original loaded worker')
        placement.require_reader_rollout(state)
    except (OSError, ValueError, subprocess.SubprocessError, SnapshotError):
        atomic_write_json(status, {'contract':placement.CONTRACT+'.reader-adoption',
            'reader_code_sha256':identity, 'state':'waiting', 'observed_at_epoch':time.time(),
            'retry_after_epoch':time.time()+60, 'source_deleted':False}, durable=True)
        raise
    atomic_write_json(status, {'contract':placement.CONTRACT+'.reader-adoption',
        'reader_code_sha256':identity, 'state':'accepted', 'observed_at_epoch':time.time(),
        'source_deleted':False}, durable=True)


def preserve_wave_plan(locations, dataset, event, *, validated=None):
    """Keep the fixed restore map beside its E packages, before any D unlink.

    A lost C control disk must not turn self-contained E archives into
    unidentified bytes. This is a small immutable control copy, not another
    payload pass or an independent recovery claim.
    """
    from scripts.retire_staged_cold_objects import _identity
    wave = event.get('wave_identity')
    if not isinstance(wave, str) or re.fullmatch('[a-f0-9]{64}', wave) is None:
        raise SnapshotError('archive progress has no fixed wave identity')
    plan_path = locations.state/'waves'/dataset/(wave+'.json')
    source_generation = placement.signature(plan_path)
    cache_key = (plan_path, locations.workspace)
    prior = validated.get(cache_key) if validated is not None else None
    if prior is not None and prior[0] == source_generation:
        try:
            target = prior[2]
            if (target.parent.resolve(strict=True) == target.parent
                    and placement.signature(target) == prior[1]):
                return
        except OSError:
            pass  # Revalidate or reconstruct this small control map below.
    plan = placement.regular_document(plan_path, limit=2*1024**2)
    if (plan.get('identity_sha256') != wave or _identity(plan) != wave
            or plan.get('dataset') != dataset or plan.get('candidate_scope') != placement.CONTRACT):
        raise SnapshotError('archive recovery plan differs from its fixed wave')
    parent = locations.workspace/'archives'/dataset/plan['source_manifest_sha256']
    parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if parent.resolve(strict=True) != parent:
        raise SnapshotError('archive recovery map directory redirected')
    target = parent/(wave+'.plan.json')
    if not os.path.lexists(target):
        atomic_write_json(target, plan, durable=True)
    target_generation = placement.signature(target)
    if placement.regular_document(target, limit=2*1024**2) != plan:
        raise SnapshotError('archive recovery map differs from the original')
    if (placement.signature(plan_path) != source_generation
            or placement.signature(target) != target_generation):
        raise SnapshotError('archive recovery map generation changed during validation')
    if validated is not None:
        validated[cache_key] = (source_generation, target_generation, target)


def remaining_wave_growth(locations, cold, plan):
    """Credit only the existing copier's validated, durable E generations."""
    from scripts import stage_d_cold_relocation as staging
    from scripts.retire_staged_cold_objects import closed_E_handoff
    target = locations.workspace/'archives'/plan['dataset']/plan['source_manifest_sha256']/plan['identity_sha256']
    copied = []
    if (target/'write-complete.json').exists():
        result = staging.recover_fast_result(plan, destination=target)
        copied = closed_E_handoff(plan, result, target)
    elif (target/'write-progress.json').exists():
        copied = staging._resume_records(plan, cold=cold, destination=target)
    return max(0, plan['bytes']-sum(row['bytes'] for row in copied))


def select_archive_generation(cold, dataset, latest, enrolled, *, guard=lambda: None):
    """Move retained old encodings first; preserve every logical manifest.

    Ordinary retirement independently removes unreferenced generations. This
    copier may also stage research-pinned history because the content identity
    and logical path remain unchanged. Missing historical objects are not a
    reason to stop another generation from making progress.
    """
    paths = sorted((cold/'manifests'/dataset).glob('*.json'))
    if len(paths) > 10000:
        raise SnapshotError('archive history selection exceeds its metadata bound')
    for path in paths:
        guard()
        if path.stem == latest.manifest['snapshot_id']:
            continue
        release = p.resolve_packed_snapshot_id(cold, dataset, path.stem, require_objects=False)
        if release.manifest['archive'].get('new_pack_layout') == 'source-dataset-v1':
            continue
        for number, item in enumerate(release.manifest['archive']['objects']):
            if number % 256 == 0:
                guard()
            if item['relpath'] in enrolled:
                continue
            try:
                info = (cold/item['relpath']).lstat()
            except FileNotFoundError:
                continue
            if info.st_nlink == 1 and info.st_size == item['bytes']:
                return release
    return latest


def prioritize_pending_handoffs(locations, names):
    """Finish durable E copies before admitting another dataset's new copy."""
    reader = locations._reader()
    pending = set() if reader is None else {row[0] for row in reader.execute(
        "SELECT DISTINCT dataset FROM objects WHERE state IN ('E_ready','D_unlink_pending')")}
    # Stable sorting keeps the existing round-robin order within each class.
    # A blocked cohort still yields through the original per-dataset handler.
    return sorted(names, key=lambda name: name not in pending)


def run(*, apply=False, selected_dataset=None) -> dict:
    policy = placement.load_policy()
    if policy is None:
        return {'contract': placement.CONTRACT+'.queue', 'state': 'not_enrolled'}
    from stockagent.data_sync.packed_archive_headroom import single_cold_volume, workspace_request
    if single_cold_volume(policy):
        return {'contract': placement.CONTRACT+'.queue', 'state': 'D_authoritative_policy',
                'entries': [], 'source_values_changed': False}
    request = workspace_request(policy)
    workspace = Path(policy['workspace_root'])
    public = Path(policy['cold_root'])
    cold = public/'.local-state/private-history'
    state = Path(policy['state_root'])
    locations = placement.Locations(state, workspace, public)
    if apply:
        try:
            try:
                placement.require_reader_rollout(state)
            except (OSError, ValueError, SnapshotError):
                recover_reader_adoption(state)
        except (OSError, ValueError, subprocess.SubprocessError, SnapshotError) as error:
            value = {'contract': placement.CONTRACT+'.queue', 'state': 'waiting_reader_rollout',
                     'reason': str(error)[:240], 'observed_at_epoch': time.time(), 'source_deleted': False}
            state.mkdir(mode=0o700, parents=True, exist_ok=True)
            atomic_write_json(state/'status.json', value, durable=True)
            return value
    priority = TradingPriorityGuard()
    checked = 0.0
    live_status = None
    live_entry = None
    status_observed = 0.0
    def guard():
        nonlocal checked, status_observed
        priority.check()
        if time.monotonic()-checked >= 2:
            if apply:
                placement.require_reader_rollout(state)
            workspace_volume.check()
            _check_d_primary_mount(public)
            checked = time.monotonic()
        if live_status is not None and time.monotonic()-status_observed >= 15:
            # Metadata selection can involve slow HDD lookups before the
            # copier emits its first byte. Observe that real work without
            # inventing a byte counter or keeping the previous wait reason.
            live_status['observed_at_epoch'] = time.time()
            if live_entry is not None:
                live_entry['observed_at_epoch'] = live_status['observed_at_epoch']
            publish_status()
            status_observed = time.monotonic()
    guard()
    names = policy['warm_private_datasets']
    if selected_dataset is not None:
        if selected_dataset not in names:
            raise SnapshotError('dataset is not enrolled for the E archive tier')
        names = [selected_dataset]
    result = {'contract': placement.CONTRACT+'.queue', 'state': 'checking',
              'observed_at_epoch': time.time(), 'entries': [], 'source_values_changed': False,
              'remote_execution': False, 'NAS_accepted': False, 'independent_readback': False}
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    turn_root = workspace/'migration/source-local-exact-repack'
    turn_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    status = state/'status.json'
    observations = {}
    validated_recovery_maps = {}
    def publish_status(*, durable=False):
        nonlocal status_observed
        # Keep one latest, source-clocked observation per enrolled dataset.
        # Switching cohorts must not hide a blocked handoff or renew its clock.
        for entry in result['entries']:
            observations[entry['dataset']] = dict(entry)
        result['dataset_observations'] = observations
        atomic_write_json(status, result, durable=durable)
        status_observed = time.monotonic()
    with p._try_publication_lock(state/'queue-owner.lock'):
        if placement.load_policy() != policy:
            raise p.PackedPublicationBusy('archive residency changed before placement admission')
        previous = placement.regular_document(status, limit=1024**2) if status.exists() else {}
        prior = previous.get('dataset_observations', {})
        prior = list(prior.values()) if isinstance(prior, dict) else []
        previous_entries = previous.get('entries', [])
        previous_entries = previous_entries if isinstance(previous_entries,list) else []
        for record in [*prior, *previous_entries]:
            if isinstance(record, dict) and record.get('dataset') in policy['warm_private_datasets']:
                stamp = record.get('observed_at_epoch', previous.get('observed_at_epoch'))
                if type(stamp) in (int, float) and stamp > 0:
                    observations[record['dataset']] = {**record, 'observed_at_epoch': stamp}
        cursor = previous.get('last_attempted_dataset')
        if cursor in names:
            index = names.index(cursor)+1
            names = names[index:]+names[:index]
        names = prioritize_pending_handoffs(locations, names)
        result['last_attempted_dataset'] = cursor
        live_status = result
        for name in names:
            entry = {'dataset': name, 'destination_tier': 'E', 'state': 'checking',
                     'observed_at_epoch': time.time()}
            live_entry = entry
            result['entries'].append(entry)
            result.update(state='checking', observed_at_epoch=time.time())
            publish_status()
            status_observed = time.monotonic()
            try:
                with ExitStack() as owners:
                    # A continuous reader is also a GC blocker. Join the
                    # original fair turn before publication leases so an
                    # already-reserved retirement gets the next wave gap.
                    # An admitted immutable wave still finishes unchanged.
                    owners.enter_context(retirement_turn.turn(turn_root, retirement=False))
                    # The same authority, publication, backup and transport
                    # owners fence placement. No lock inode is removed.
                    shared_leases = ExitStack()
                    owners.callback(shared_leases.close)
                    global_paths = [public/'.local-state/locks/publish-retention-global.lock',
                                    cold/'.local-state/locks/publish-retention-global.lock']
                    def acquire_shared():
                        for lock in global_paths:
                            shared_leases.enter_context(p._try_publication_lock(lock, shared=True))
                    acquire_shared()
                    owners.enter_context(p._try_publication_lock(cold/'.local-state/locks'/f'publish-{name}.lock'))
                    @contextmanager
                    def handoff_owner():
                        # Keep both global READ leases: they fence global GC.
                        # The exact dataset lease is already exclusive. Only
                        # backup/replication readers need a short exclusive
                        # handoff; unrelated long-running publishers must not
                        # force every dataset's read lease to drain first.
                        with ExitStack() as boundary:
                            for lock in [Path('/var/lib/stockagent/backup-stream/cycle.lock'),
                                    Path('/var/lib/stockagent/lakehouse-control/source-replication-owner.lock')]:
                                boundary.enter_context(p._try_publication_lock(lock))
                            yield
                    guard()
                    latest = p.resolve_latest_packed(cold, name, require_objects=False)
                    wanted, count, shared_names, placed = [], 0, 0, 0
                    placed_bytes = shared_bytes = remaining_bytes = remaining_objects = 0
                    oversized = 0
                    reader = locations._reader()
                    enrolled = {} if reader is None else {row['relative']: dict(row) for row in reader.execute(
                        "SELECT * FROM objects WHERE authority='private' AND state!='E_retired'")}
                    current = select_archive_generation(cold, name, latest, enrolled, guard=guard)
                    missing = 0
                    wave_limit = policy['maximum_wave_bytes']
                    for number, item in enumerate(sorted(current.manifest['archive']['objects'], key=lambda row: row['relpath'])):
                        if number % 256 == 0:
                            guard()
                        known = enrolled.get(item['relpath'])
                        if known is not None:
                            # This is scheduling telemetry, not a read proof.
                            # Actual readers and the handoff check the exact E
                            # generation; do not restat every moved object here.
                            if known['sha256'] != item['sha256'] or known['bytes'] != item['bytes']:
                                raise SnapshotError('current object differs from enrolled placement')
                            placed += 1
                            placed_bytes += item['bytes']
                            continue
                        remaining_objects += 1
                        remaining_bytes += item['bytes']
                        if wave_limit is None:
                            wave_limit = wave_byte_budget(policy, workspace)
                            entry.update(wave_budget_bytes=wave_limit, wave_budget_basis='physical_guest_and_active_leases')
                        if item['bytes'] > wave_limit:
                            oversized += 1
                            continue
                        if count+item['bytes'] > wave_limit or len(wanted) >= 512:
                            continue
                        path = cold/item['relpath']
                        try:
                            before = path.lstat()
                        except FileNotFoundError:
                            if current.manifest_sha256 == latest.manifest_sha256:
                                raise
                            missing += 1
                            continue
                        if before.st_nlink != 1:
                            shared_names += 1
                            shared_bytes += item['bytes']
                            continue
                        if before.st_size != item['bytes'] or path.is_symlink():
                            raise SnapshotError('current source descriptor changed')
                        wanted.append(dict(item))
                        count += item['bytes']
                    pending = locations.pending(name)
                    pending_plans = locations.state/'waves'/name
                    interrupted = []
                    for plan_path in sorted(pending_plans.glob('*.json')):
                        if not plan_path.with_suffix('.done').exists():
                            interrupted.append(placement.regular_document(plan_path, limit=2*1024**2))
                    entry.update(manifest_sha256=current.manifest_sha256, objects_in_wave=len(wanted),
                                 bytes_in_wave=count, already_placed_objects=placed,
                                 already_placed_bytes=placed_bytes,
                                 current_head_objects=len(current.manifest['archive']['objects']),
                                 current_head_bytes=sum(item['bytes'] for item in current.manifest['archive']['objects']),
                                 remaining_objects=remaining_objects, remaining_bytes=remaining_bytes,
                                 shared_D_names_retained=shared_names, shared_D_bytes_retained=shared_bytes,
                                 oversized_objects_retained=oversized, pending_handoffs=len(pending),
                                 selected_historical=current.manifest_sha256 != latest.manifest_sha256,
                                 historical_missing_objects=missing,
                                 state='planned' if wanted or pending or interrupted else 'current_head_placed_or_shared')
                    if not (wanted or pending or interrupted) and oversized:
                        entry.update(state='blocked', error_type='CapacityDeferred',
                                     reason='archive object exceeds the available wave capacity')
                    if not apply or not (wanted or pending or interrupted):
                        continue
                    if interrupted:
                        # A prior fixed generation is resumed before this head.
                        count = interrupted[0]['bytes']
                        entry.update(bytes_in_wave=count, objects_in_wave=interrupted[0]['files'])
                        preserve_wave_plan(locations, name, {'wave_identity': interrupted[0]['identity_sha256']},
                                           validated=validated_recovery_maps)
                    growth = count+COPY_CONTROL_BYTES
                    if interrupted:
                        growth = remaining_wave_growth(locations, cold, interrupted[0])+COPY_CONTROL_BYTES
                    def admit():
                        lease_key = hashlib.sha256((placement.CONTRACT+name+current.manifest_sha256).encode()).hexdigest()
                        reserve = request['available_bytes'] if request else policy['reserve_bytes']
                        with reserve_capacity(workspace/'migration/provider-state-temporary-20261103/capacity-leases', key=lease_key,
                                maximum_growth_bytes=growth, capacity_bytes=2**63-1,
                                minimum_free_bytes=reserve) as lease:
                            workspace_volume.admit(growth+lease['other_reserved_growth_bytes']+
                                max(0, reserve-workspace_volume.configuration()['minimum_free_bytes']))
                            def progress(event):
                                guard()
                                preserve_wave_plan(locations, name, event, validated=validated_recovery_maps)
                                entry.update(state='running', progress=event, observed_at_epoch=time.time())
                                result.update(state='running', observed_at_epoch=time.time())
                                # This projection is rebuildable from the fixed
                                # wave and durable SQLite transitions. Do not
                                # fsync a full display snapshot for every object.
                                if time.monotonic()-status_observed >= 5:
                                    publish_status()
                            return placement.relocate(locations, cold, name, current.manifest_sha256, wanted,
                                guard=guard, process_check=lambda paths: process_references_many(
                                    paths, immutable_regular_paths=True), progress=progress, handoff_owner=handoff_owner)
                    outcome = admit()
                    entry.update(state='wave_completed', completed_files=outcome['wave_files'],
                                 completed_bytes=outcome['wave_bytes'], progress=outcome.get('progress', entry.get('progress')),
                                 observed_at_epoch=time.time())
                    result.update(state='wave_completed', totals=locations.totals(), observed_at_epoch=time.time())
                    result['last_attempted_dataset'] = name
                    publish_status(durable=True)
                    return result  # One bounded wave, then release every original owner.
            except (OSError, ValueError, RuntimeError, SnapshotError) as error:
                entry.update(state='waiting' if isinstance(error, p.PackedPublicationBusy) else 'blocked',
                             reason=str(error)[:240], error_type=type(error).__name__, observed_at_epoch=time.time())
                if isinstance(error, p.PackedPublicationBusy) and any(
                        key in str(error) for key in (retirement_turn.LOCK_NAME, retirement_turn.INTENT_LOCK_NAME)):
                    entry['wait_kind'] = 'retirement_turn'
                if entry.get('progress'):
                    # One byte-copy wave per invocation even when its short
                    # handoff is busy. Resume it later without copying again.
                    result.update(state='waiting_or_current', observed_at_epoch=time.time(),
                                  last_attempted_dataset=name, totals=locations.totals())
                    publish_status(durable=True)
                    return result
                # A busy dataset never blocks another independently eligible cohort.
                continue
        result.update(state='planned' if not apply else 'waiting_or_current',
                      observed_at_epoch=time.time(), totals=locations.totals())
        publish_status(durable=True)
        return result


def run_ready_waves(*, apply=False, selected_dataset=None, step=run, guard=lambda:None,
                    monotonic=time.monotonic, max_waves=4, max_seconds=180):
    """Drain ready waves without paying a timer gap after every successful copy.

    Each step returns after releasing its existing owners. A reserved GC,
    capacity wait, zero progress or trading cutoff stops this invocation;
    the original timer retains its normal idle/backoff cadence.
    """
    if (type(max_waves) is not int or not 1 <= max_waves <= 64
            or type(max_seconds) not in (int,float) or not math.isfinite(max_seconds)
            or not 0 < max_seconds <= 3600):
        raise ValueError('invalid bounded placement batch')
    started = monotonic()
    attempts = completed = total = 0
    reason = 'batch_limit'
    value = {'contract':placement.CONTRACT+'.queue','state':'waiting_priority','entries':[]}
    while attempts < max_waves:
        if attempts and monotonic()-started >= max_seconds:
            reason = 'time_limit'
            break
        try:
            guard()
        except SnapshotError as error:
            if 'day-trade priority window' not in str(error).lower():
                raise
            reason = 'trading_priority'
            break
        value = step(apply=apply, selected_dataset=selected_dataset)
        attempts += 1
        if not apply:
            reason = 'observation_only'
            break
        moved = sum(row['completed_bytes'] for row in value.get('entries', [])
                    if row.get('state') == 'wave_completed'
                    and type(row.get('completed_bytes')) is int and row['completed_bytes'] > 0)
        if value.get('state') != 'wave_completed' or moved <= 0:
            reason = 'no_ready_wave'
            break
        completed += 1
        total += moved
    return {**value, 'batch': {'attempts':attempts, 'completed_waves':completed,
        'completed_bytes':total, 'reason':reason, 'elapsed_seconds':monotonic()-started}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--adopt-cold-residency', action='store_true',
                        help='Apply only the reviewed local archive destination under the original queue lock')
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--dataset')
    args = parser.parse_args()
    os.umask(0o077)
    from stockagent.data_sync import packed_archive_headroom
    if args.adopt_cold_residency:
        if not args.apply or args.dataset:
            parser.error('residency adoption requires --apply and has no dataset selector')
        print(json.dumps(packed_archive_headroom.adopt_cold_residency(
            ROOT/'configs/data_sync/packed_object_placement.json')))
        return 0
    value = packed_archive_headroom.run_if_needed(apply=args.apply,
        guard=TradingPriorityGuard().check, max_objects=64) if args.dataset is None else None
    if value is None:
        value = run_ready_waves(apply=args.apply, selected_dataset=args.dataset,
                                guard=TradingPriorityGuard().check)
    print(json.dumps(value, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
