#!/usr/bin/env python3
"""Continue one official option gap after the exact TEJ menu is read back.

The existing owner performs all provider actions. This bounded relay verifies
each retained source before preparing the next finite metadata or query plan.
"""
from __future__ import annotations

import argparse
from datetime import UTC, date, datetime, timedelta
import fcntl
import json
from pathlib import Path
import re
import sys
import time

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from downloader.artifact_io import atomic_write_json, sha256_file
from downloader.provider_priority import inspect
from scripts.audit_tej_large_axis_capture import audit as audit_large
from scripts.audit_tej_option_axis_labels import audit as profile_menu
from scripts.build_tej_option_gap_label_candidates import build as build_candidates
from scripts.register_tej_finite_option_axis_capture import candidate_labels
from scripts.run_tej_finite_option_axis_capture_wait import wait as capture_wait
from scripts.run_tej_finite_option_priority_after_capture import wait as priority_wait
from scripts.run_tej_finite_retry_admission_wait import wait as admission_wait


def prepare(root: Path, receipt_path: Path, official: Path, day: date,
            profile: Path, candidate_dir: Path, report: Path) -> tuple[Path, Path]:
    receipt = json.loads(receipt_path.read_text())
    snapshot = Path(receipt['snapshot_manifest_path'])
    proof = audit_large(root, snapshot)
    for key in ('contract', 'task_id', 'query_attempt_id', 'type', 'smart_id', 'table',
                'snapshot_path', 'snapshot_manifest_path', 'snapshot_manifest_sha256', 'source_proof',
                'market_observations_obtained', 'full_axis_admitted_to_plan', 'training_input_admitted'):
        if receipt.get(key) != proof.get(key):
            raise ValueError('Retained large-menu readback does not match its source')
    if not profile.exists():
        profile_menu(receipt_path, profile)
    meta = json.loads(profile.read_text())
    if (meta.get('contract') != 'tej_option_source_menu_label_profile_v1'
            or meta.get('source_receipt_sha256') != sha256_file(receipt_path)
            or meta.get('source_snapshot_sha256') != proof['source_proof']['sha256']
            or meta.get('source_table') != proof['table']
            or meta.get('implementation_sha256') != sha256_file(REPO / 'scripts/audit_tej_option_axis_labels.py')
            or meta.get('market_observations_obtained') is not False
            or meta.get('training_input_admitted') is not False):
        raise ValueError('Retained menu profile does not match its source')
    manifest = candidate_dir / 'manifest.json'
    if not manifest.exists():
        build_candidates(official, profile, candidate_dir, report)
    candidates = json.loads(manifest.read_text())
    if (not report.is_file() or json.loads(report.read_text()) != candidates
            or candidates.get('source_pins', {}).get(str(official.resolve())) != sha256_file(official)
            or candidates.get('source_pins', {}).get(str(profile.resolve())) != sha256_file(profile)):
        raise ValueError('Retained gap candidates do not match the exact inputs')
    labels, _ = candidate_labels(manifest, proof, day)
    print(json.dumps({'state': 'exact_daily_candidates_verified', 'date': day.isoformat(),
                      'labels': len(labels), 'source_queries': 0,
                      'market_observations_obtained': False}), flush=True)
    return snapshot, manifest


def run(root: Path, large_receipt: Path, upstream_run: Path, priority: str, official: Path,
        day: date, output_dir: Path, candidate_dir: Path, hours: float) -> int:
    if not 0 < hours <= 24:
        raise ValueError('A bounded wait is required')
    root, output_dir = root.resolve(strict=True), output_dir.resolve(strict=True)
    tag = day.strftime('%Y%m%d')
    profile = output_dir / f'tej_option_{tag}_source_menu_profile_v1.json'
    report = output_dir / f'tej_option_{tag}_gap_candidates_v1.json'
    witness = output_dir / f'tej_finite_option_axis_{tag}_live_readback_v1.json'
    tracked = [REPO / p for p in ('scripts/tej_smart_wizard_bridge.ps1',
        'scripts/audit_tej_large_axis_capture.py', 'scripts/audit_tej_option_axis_labels.py',
        'scripts/build_tej_option_gap_label_candidates.py', 'scripts/register_tej_finite_option_axis_capture.py',
        'scripts/run_tej_finite_option_axis_capture_wait.py',
        'scripts/run_tej_finite_option_priority_after_capture.py', 'scripts/build_tej_finite_option_priority.py',
        'downloader/tej_capture_claims.py')]
    pins = {p: sha256_file(p) for p in tracked}
    deadline = datetime.now(UTC) + timedelta(hours=hours)
    print(json.dumps({'state': 'waiting_for_exact_large_menu', 'date': day.isoformat(),
                      'deadline_utc': deadline.isoformat(), 'source_queries': 0}), flush=True)
    while not large_receipt.is_file():
        if any(sha256_file(p) != digest for p, digest in pins.items()):
            raise ValueError('Pinned source code changed during the wait')
        if datetime.now(UTC) >= deadline or not inspect(root, priority).get('priority_active'):
            return 75
        if upstream_run.is_file():
            upstream = json.loads(upstream_run.read_text())
            if upstream.get('state') in {'failed', 'cancelled', 'succeeded', 'complete', 'completed'}:
                if large_receipt.is_file():
                    break
                print(json.dumps({'state': 'large_menu_upstream_ended_without_receipt',
                                  'upstream_state': upstream['state'], 'source_queries': 0}), flush=True)
                return 1
        time.sleep(10)
    snapshot, manifest = prepare(root, large_receipt, official, day, profile, candidate_dir, report)
    remaining = (deadline - datetime.now(UTC)).total_seconds() / 3600
    if remaining <= 0:
        return 75
    if not witness.is_file():
        status = capture_wait(root, snapshot, manifest, priority, day, witness, min(remaining, 24))
        if status:
            return status
    remaining = (deadline - datetime.now(UTC)).total_seconds() / 3600
    if remaining <= 0:
        return 75
    return priority_wait(root, witness, priority, output_dir, min(remaining, 24), day)


def run_archive_batches(root: Path, large_receipt: Path, priority: str, candidate_dir: Path,
                        output_dir: Path, hours: float, *, native_bounds: tuple[str, str] | None = None) -> int:
    """Resume finite market batches through the same serial desktop owner."""
    if not 0 < hours <= 24:
        raise ValueError('A bounded batch wait is required')
    receipt = json.loads(large_receipt.read_text())
    snapshot = Path(receipt['snapshot_manifest_path'])
    proof = audit_large(root, snapshot)
    if any(receipt.get(key) != value for key, value in proof.items() if key != 'observed_at_utc'):
        raise ValueError('Large-menu readback changed')
    manifest = candidate_dir / 'manifest.json'
    meta = json.loads(manifest.read_text())
    if meta.get('selection_kind') != 'official_all_product_archive_positive_regular_session':
        raise ValueError('An exact official archive worklist is required')
    days = {
        day: int(counts['unique_label_candidate'])
        for day, counts in sorted(meta['match_status_by_date'].items(), reverse=True)
        if counts.get('unique_label_candidate', 0) > 0 and (native_bounds is None or native_bounds[0] <= day <= native_bounds[1])
    }
    if not days:
        raise ValueError('No source-backed candidate days')
    first = next(iter(days))
    candidate_labels(manifest, proof, date.fromisoformat(first))
    output_dir.mkdir(exist_ok=True, parents=True)
    with (output_dir / '.batch.lock').open('a') as owner:
        fcntl.flock(owner.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _run_archive_days(root, snapshot, manifest, priority, output_dir, hours, days)


def _run_archive_days(root, snapshot, manifest, priority, output_dir, hours, days) -> int:
    deadline = datetime.now(UTC) + timedelta(hours=hours)
    scope = sha256_file(manifest)
    plan = dict(contract='tej_finite_option_archive_batches_v1', phase='metadata_pending',
                candidate_manifest_sha256=scope, days_total=len(days),
                contract_days_total=sum(days.values()), days=days)
    path = output_dir / 'batch_progress.json'
    if path.is_file():
        previous = json.loads(path.read_bytes())
        if (previous.get('candidate_manifest_sha256') != scope
                or previous.get('contract') != plan['contract']):
            raise ValueError('Batch progress belongs to a different candidate manifest')
    else:
        previous = {}
    rejected = dict(previous.get('source_dates_rejected', {}))
    admission_blockers = dict(previous.get('finite_admission_blockers', {}))

    def admit_ready_batches(day):
        tag = day.replace('-', '')
        base = f'tej_option_finite_{tag}'
        result = output_dir / f'{base}_metadata_retry_admission_v1.json'
        if result.is_file():
            return
        hours_left = (deadline - datetime.now(UTC)).total_seconds() / 3600
        if hours_left <= 0:
            return
        try:
            code = admission_wait(root, output_dir / f'{base}_priority_plan_v1.json',
                output_dir / f'{base}_priority_source_receipt_v1.json', path, priority, result,
                min(hours_left, 0.025), interval=3)
        except (ValueError, OSError) as error:
            admission_blockers[day] = str(error)
        else:
            if code == 0:
                admission_blockers.pop(day, None)
            else:
                admission_blockers[day] = 'waiting_for_native_retry_admission'

    def publish(phase, day=None):
        registered, results = {}, []
        for value in days:
            tag = value.replace('-', '')
            provider = output_dir / f'tej_option_finite_{tag}_provider_receipt_v1.json'
            if provider.is_file():
                request = json.loads(provider.read_text())['request_id']
                registered[value] = request
                state = inspect(root, request)
                results.extend(state.get('items', []))
        states = {}
        for result in results:
            state = result.get('state') or 'unknown'
            states[state] = states.get(state, 0) + 1
        status = {**plan, 'phase': phase, 'current_day': day, 'source_dates_rejected': rejected,
                  'finite_admission_blockers': admission_blockers,
                  'observation_deadline_utc': deadline.isoformat(),
                  'observed_at_utc': datetime.now(UTC).isoformat(), 'days_registered': len(registered),
                  'contract_days_registered': sum(days[k] for k in registered),
                  'registered_requests': registered, 'source_task_states': states,
                  'source_data_verified_by_scheduler': False}
        atomic_write_json(path, status)
        print(json.dumps({k: v for k, v in status.items() if k not in {'days', 'registered_requests'}}), flush=True)

    for day in days:
        if sha256_file(manifest) != scope:
            raise ValueError('Option batch worklist changed while scheduling')
        tag = day.replace('-', '')
        if day in rejected:
            continue
        if (output_dir / f'tej_option_finite_{tag}_provider_receipt_v1.json').is_file():
            admit_ready_batches(day)
            continue
        remaining = (deadline - datetime.now(UTC)).total_seconds() / 3600
        if remaining <= 0 or not inspect(root, priority).get('priority_active'):
            publish('waiting_for_source_owner', day)
            return 75
        witness = output_dir / f'tej_finite_option_axis_{tag}_live_readback_v1.json'
        if not witness.is_file():
            publish('waiting_native_date_axis', day)
            status = capture_wait(root, snapshot, manifest, priority, date.fromisoformat(day), witness, remaining)
            if status:
                publish('waiting_for_source_owner', day)
                return status
        remaining = (deadline - datetime.now(UTC)).total_seconds() / 3600
        if remaining <= 0:
            publish('waiting_for_market_registration', day)
            return 75
        publish('registering_market_batches', day)
        status = priority_wait(root, witness, priority, output_dir, remaining, date.fromisoformat(day))
        if status == 2:
            rejected[day] = 'source_date_or_key_not_admitted'
        elif status:
            publish('waiting_for_market_registration', day)
            return status
        else:
            admit_ready_batches(day)
    publish('market_batches_registered' if not rejected else 'registered_with_source_gaps')
    return 0


def run_backlog(root, large_receipt, priority, backlog_plan, output_dir, hours, *, newer=False) -> int:
    """Continue older validated cohorts after the active month's native admission."""
    if not 0 < hours <= 48:
        raise ValueError('A bounded backlog wait is required')
    manifest_sha = sha256_file(backlog_plan)
    backlog = json.loads(backlog_plan.read_bytes())
    if backlog.get('contract') != 'tej_option_retained_archive_backlog_v1':
        raise ValueError('A verified and pinned monthly backlog is required')
    groups = backlog['offline_candidate_batches']
    receipt = json.loads(large_receipt.read_bytes())
    proof = audit_large(root, Path(receipt['snapshot_manifest_path']))
    attempt = proof['query_attempt_id']
    original = json.loads((root / 'requests' / f'{attempt}.json').read_text(encoding='utf-8-sig'))
    original_bounds = tuple(date.fromisoformat(original[name]).isoformat() for name in ('start', 'end'))
    bounds = original_bounds
    if newer:
        first = (date.fromisoformat(original_bounds[1]) + timedelta(days=1)).isoformat()
        end = date.fromisoformat(backlog['history_window_end']).isoformat()
        if end < first:
            raise ValueError('The pinned exchange archive has no later native witness dates')
        bounds = (first, end)
    deferred = {}
    present = []
    target_days = 0
    for group in groups:
        month = group['month']
        scope = Path(group['source_manifest']).resolve(strict=True)
        if (not re.fullmatch(r'20[0-9]{2}-(?:0[1-9]|1[0-2])', month)
                or sha256_file(scope) != group['source_manifest_sha256']):
            raise ValueError('A monthly source candidate changed after registration')
        counts = json.loads(scope.read_bytes())['match_status_by_date']
        candidates = [day for day, row in counts.items() if row.get('unique_label_candidate', 0) > 0]
        outside = [day for day in candidates if not bounds[0] <= day <= bounds[1]]
        if outside and not newer:
            deferred[month] = len(outside)
        if len(candidates) > len(outside):
            present.append((group, scope))
            target_days += len(candidates) - len(outside)
    if newer and not target_days:
        raise ValueError('The pinned exchange archive has no later candidate sessions')
    initial = output_dir / 'batch_progress.json'
    progress = output_dir / 'backlog_progress.json'
    deadline = datetime.now(UTC) + timedelta(hours=hours)
    finished = []

    def report(phase, month=None):
        atomic_write_json(progress, dict(contract='tej_retained_option_backlog_progress_v1',
            backlog_sha256=manifest_sha, observed_at_utc=datetime.now(UTC).isoformat(),
            phase=phase, current_month=month, months_total=len(present) if newer else len(groups),
            months_registered=len(finished), deadline_utc=deadline.isoformat(),
            native_date_start=original_bounds[0], native_date_end=original_bounds[1],
            archive_witness_start=bounds[0] if newer else None, archive_witness_end=bounds[1] if newer else None,
            archive_witness_target_days=target_days if newer else None, deferred_scope_by_month=deferred))

    report('waiting_for_first_month')
    while datetime.now(UTC) < deadline:
        if not inspect(root, priority).get('priority_active'):
            report('parent_priority_expired')
            return 75
        status = json.loads(initial.read_bytes())
        if status.get('phase') in {'market_batches_registered', 'registered_with_source_gaps'}:
            if not status.get('registered_requests'):
                report('first_month_has_no_verified_native_scope')
                return 2
            break
        time.sleep(20)
    for group, scope in present:
        remaining = (deadline - datetime.now(UTC)).total_seconds() / 3600
        if remaining <= 0:
            report('waiting_for_next_observation_window', group['month'])
            return 75
        if (sha256_file(backlog_plan) != manifest_sha or
                sha256_file(scope) != group['source_manifest_sha256']):
            raise ValueError('A monthly source candidate changed after registration')
        report('running', group['month'])
        # Keep an earlier same-month receipt in its original progress file.
        # Its registered requests are reused by _run_archive_days.
        month_bounds = (original_bounds[0], bounds[1]) if newer else bounds
        code = run_archive_batches(root, large_receipt, priority, scope.parent,
                                   output_dir / 'backlog' / group['month'], min(remaining, 24), native_bounds=month_bounds)
        if code:
            report('waiting_for_native_scope', group['month'])
            return code
        finished.append(group['month'])
    report('batches_registered_with_scope_gaps' if deferred else 'batches_registered')
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('root', 'large-receipt', 'output-dir'):
        parser.add_argument('--' + name, type=Path, required=True)
    for name in ('upstream-run', 'official-manifest', 'candidate-dir'):
        parser.add_argument('--' + name, type=Path)
    parser.add_argument('--priority-request-id', required=True)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument('--date', type=date.fromisoformat)
    scope.add_argument('--archive-batches', action='store_true')
    scope.add_argument('--backlog-plan', type=Path)
    parser.add_argument('--continue-after-discovery-end', action='store_true',
                        help='Validate only later months in the pinned official option archive')
    parser.add_argument('--hours', type=float, default=24)
    args = parser.parse_args()
    if args.continue_after_discovery_end and not args.backlog_plan:
        parser.error('--continue-after-discovery-end requires --backlog-plan')
    if args.backlog_plan:
        raise SystemExit(run_backlog(args.root, args.large_receipt, args.priority_request_id,
                                     args.backlog_plan, args.output_dir, args.hours,
                                     newer=args.continue_after_discovery_end))
    if not args.candidate_dir:
        parser.error('--archive-batches and --date require --candidate-dir')
    if args.archive_batches:
        raise SystemExit(run_archive_batches(args.root, args.large_receipt, args.priority_request_id,
                                             args.candidate_dir, args.output_dir, args.hours))
    if not args.official_manifest or not args.upstream_run:
        parser.error('--date requires --official-manifest and --upstream-run')
    raise SystemExit(run(args.root, args.large_receipt, args.upstream_run, args.priority_request_id,
                         args.official_manifest, args.date, args.output_dir, args.candidate_dir, args.hours))


if __name__ == '__main__':
    main()
