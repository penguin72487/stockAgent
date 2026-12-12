"""Inspect every FinMind service and its local evidence without provider calls."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

from downloader.artifact_io import atomic_write_json
from downloader.finmind_runtime import idle_heartbeat
from stockagent.data_sync.acquisition_capacity_sampler import capacity_probe_pending


REPO = Path(__file__).resolve().parents[1]
OWNERS = ('free', 'complement', 'sponsor')
PERIODIC = ('quota-snapshot', 'source-audit', 'announcements')
WAITING = frozenset({'current', 'current_queue', 'protected_opening', 'incremental_reserve',
                     'waiting_necessary_acquisition', 'waiting_history_retry', 'waiting_retry',
                     'not_entitled', 'rate_limited'})
PROBLEMS = frozenset({'invalid_token', 'invalid_request', 'account_unverified', 'disk_guard',
                      'ip_banned', 'queue_busy', 'local_traffic_busy', 'local_traffic_unavailable',
                      'local_cpu_worker_interrupted'})


def _read(path: Path) -> dict:
    try:
        with path.open('rb') as stream:
            raw = stream.read(4 * 1024**2 + 1)
        if len(raw) <= 4 * 1024**2:
            value = json.loads(raw)
            if isinstance(value, dict):
                return value
    except (OSError, ValueError):
        pass
    return {}


def _recent(value, now, seconds):
    try:
        stamp = datetime.fromisoformat(value)
        return -5 <= (now - stamp).total_seconds() <= seconds
    except (ValueError, TypeError):
        return False


def _units():
    prefix = 'stockagent-finmind-'
    names = [f'{prefix}{name}.service' for name in (*OWNERS, *PERIODIC)]
    names.extend(f'{prefix}{name}.timer' for name in PERIODIC)
    keys = ('Id', 'LoadState', 'ActiveState', 'SubState', 'Result', 'UnitFileState', 'NRestarts')
    output = subprocess.run(['systemctl', 'show', *names, f'--property={",".join(keys)}'],
                            capture_output=True, text=True, timeout=4, check=True)
    entries = {}
    for block in output.stdout.strip().split('\n\n'):
        values = dict(line.split('=', 1) for line in block.splitlines() if '=' in line)
        if 'Id' in values:
            entries[values['Id'].removeprefix(prefix)] = values
    return entries


def _readback(root: Path, owner: str) -> dict:
    from downloader.parquet_integrity import parquet_receipt_error
    from downloader.finmind_queue_indexes import eta_recent_index

    data = root if owner == 'free' else root / owner
    try:
        if owner == 'free':
            series = _read(data / 'status.json').get('series', {})
            choices = [(item.get('last_complete_date') or '', name) for name, item in series.items()]
            day, dataset = max(choices, default=('', ''))
            receipt = _read(data / 'receipts' / dataset / f'{day}.json') if day else {}
            expected_rows = receipt.get('rows')
        else:
            db = data / 'queue.sqlite3'
            with closing(sqlite3.connect(db.resolve().as_uri() + '?mode=ro', uri=True, timeout=1.0)) as conn:
                record = conn.execute(
                    f'SELECT receipt_path,rows,dataset FROM tasks{eta_recent_index(conn)} '
                    "WHERE last_attempt_at_utc IS NOT NULL AND state='complete' AND "
                    "rows>0 AND bytes BETWEEN 1 AND ? AND receipt_path IS NOT NULL "
                    'ORDER BY last_attempt_at_utc DESC LIMIT 1', (32 * 1024**2,)).fetchone()
            if not record:
                return {'state': 'unverified', 'reason': 'no_nonempty_receipt_sample'}
            relative, expected_rows, dataset = record
            path = (data / relative).resolve()
            if not path.is_relative_to(data.resolve()):
                return {'state': 'failed', 'reason': 'receipt_outside_owner'}
            receipt = _read(path)
        if receipt.get('status') != 'complete' or not expected_rows or receipt.get('rows') != expected_rows:
            return {'state': 'unverified', 'reason': 'no_matching_nonempty_receipt_sample'}
        error = parquet_receipt_error(data, receipt, verify_hash=True)
        return {'state': 'failed' if error else 'passed', 'reason': error, 'dataset': dataset,
                'rows': expected_rows, 'sha256': receipt.get('sha256')}
    except (OSError, ValueError, AttributeError, sqlite3.Error):
        return {'state': 'unverified', 'reason': 'receipt_readback_unavailable'}


def _product_checks(root: Path) -> dict:
    """Count registered per-product checks at their own query grain."""
    path = root / 'queue.sqlite3'
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=0.2)) as conn:
            if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                "AND name='finmind_product_query_verifications'").fetchone():
                return {'state': 'unregistered'}
            groups = conn.execute(
                'SELECT t.dataset,t.state,count(*),sum(t.rows) FROM finmind_product_query_verifications v '
                'JOIN tasks t USING(dataset,data_id,partition) GROUP BY t.dataset,t.state ORDER BY 1,2')
            datasets = {}
            for dataset, state, tasks, rows in groups:
                datasets.setdefault(dataset, {})[state] = {'tasks': tasks, 'retained_rows': rows}
            return {'state': 'observed', 'datasets': datasets}
    except (OSError, sqlite3.Error):
        return {'state': 'unverified'}


def inspect(root: Path, *, audit_path: Path, now: datetime | None = None,
            units: dict | None = None, readback: bool = False) -> dict:
    """Return service health separately from completeness and measured throughput."""
    now = now or datetime.now(UTC)
    unit_error = None
    if units is None:
        try:
            units = _units()
        except (OSError, subprocess.SubprocessError) as error:
            units, unit_error = {}, type(error).__name__
    account, dispatch = (_read(root / name) for name in ('account_status.json', 'dispatch_status.json'))
    eta = _read(root / 'eta_status.json')
    projection = eta.get('estimate', {})
    quota_attempt = _read(root / 'quota_refresh_status.json')
    estimate_attempt = _read(root / 'eta_refresh_status.json')
    announcements = _read(root / 'announcements/monitor_status.json')
    audit = _read(audit_path)
    services = {}
    for name in (*OWNERS, *PERIODIC):
        unit = units.get(f'{name}.service', {})
        reasons, verification = [], {}
        if unit.get('LoadState') != 'loaded' or unit.get('ActiveState') in {'failed', 'deactivating'}:
            reasons.append('service_unavailable')
        if name in OWNERS:
            owner_root = root if name == 'free' else root / name
            status = _read(owner_root / 'status.json')
            state = status.get('state')
            idle = idle_heartbeat(owner_root, status, now)
            age = 180 if state == 'running' else 900
            if unit.get('ActiveState') not in {'active', 'activating'}:
                reasons.append('downloader_stopped')
            if not idle['alive'] and not _recent(status.get('observed_at_utc'), now, age):
                reasons.append('owner_evidence_stale')
            capacity = status.get('capacity_admission')
            transient_capacity = state == 'disk_guard' and (
                capacity_probe_pending(capacity) if isinstance(capacity, dict) and capacity.get('reason')
                else status.get('status_scope') == 'background_capacity_wait'
            )
            if state in PROBLEMS and not transient_capacity:
                reasons.append(state)
            retry_policy = status.get('retry_policy', {})
            exhausted = retry_policy.get('datasets', [])
            invalid = {key: series['invalid_request'] for key, series in status.get('series', {}).items()
                       if isinstance(series, dict) and series.get('invalid_request', 0)}
            if exhausted or invalid:
                reasons.append('tasks_need_repair')
            verification = {'worker_state': state, 'wait_until_utc': idle['next_check_at_utc'],
                            'dispatch_contract_version': status.get('dispatch_contract_version'),
                            'retry_exhausted': exhausted, 'invalid_request': invalid,
                            'integrity': _read(owner_root / 'integrity_status.json')}
            if state == 'disk_guard' and isinstance(capacity, dict):
                verification['capacity_reason'] = capacity.get('reason')
            if name == 'complement':
                verification['product_checks'] = _product_checks(owner_root)
            elif name == 'sponsor':
                verification['report_files'] = status.get('report_files')
            if readback:
                verification['readback'] = _readback(root, name)
                if verification['readback']['state'] != 'passed':
                    reasons.append('native_receipt_unverified')
            health = 'waiting' if state in WAITING or transient_capacity else 'active'
        else:
            timer = units.get(f'{name}.timer', {})
            if timer.get('ActiveState') != 'active' or timer.get('UnitFileState') != 'enabled':
                reasons.append('automatic_timer_unavailable')
            if unit.get('Result') not in {'success', None}:
                reasons.append('last_service_run_failed')
            health = 'healthy'
            if name == 'quota-snapshot':
                limit, used = account.get('official_requests_per_hour'), account.get('provider_used_in_hour')
                if (not _recent(account.get('observed_at_utc'), now, 150) or type(limit) is not int
                        or type(used) is not int or limit <= 0 or used < 0):
                    reasons.append('official_quota_unverified')
                allocation = dispatch.get('allocation', {})
                if not _recent(dispatch.get('observed_at_utc'), now, 150) or allocation.get('schedule_verified') is False:
                    reasons.append('dispatch_sample_unverified')
                if (not _recent(projection.get('observed_at_utc'), now, 300)
                        or estimate_attempt.get('state') == 'failed'):
                    reasons.append('eta_sample_unverified')
                if quota_attempt.get('state') == 'failed':
                    reasons.extend(quota_attempt.get('failures', ()))
                verification = {'tier': account.get('tier'), 'requests_limit': limit, 'provider_requests': used,
                                'account_at_utc': account.get('observed_at_utc'), 'traffic': dispatch.get('traffic'),
                                'estimated_state': projection.get('state'), 'eta_at_utc': projection.get('observed_at_utc'),
                                'attempt': quota_attempt}
            elif name == 'source-audit':
                if audit.get('state') != 'compared' or not _recent(audit.get('observed_at_utc'), now, 26*3600):
                    reasons.append('official_comparison_unverified')
                verification = {key: audit.get(key) for key in (
                    'state', 'first_date', 'last_date', 'exact_symbol_date_pairs', 'close_mismatches',
                    'volume_mismatches', 'missing_in_official', 'missing_in_finmind', 'official_comparable_days',
                    'finmind_rows_without_official_session')}
                if any(audit.get(key, 0) for key in ('close_mismatches', 'volume_mismatches', 'missing_in_finmind')):
                    reasons.append('source_discrepancies')
            else:
                if announcements.get('state') != 'planned' or not _recent(announcements.get('checked_at_utc'), now, 26*3600):
                    reasons.append('correction_page_or_plan_unverified')
                verification = {key: announcements.get(key) for key in (
                    'state', 'checked_at_utc', 'next_check_taipei', 'repair_scope_count', 'notice_states')}
        services[f'{name}.service'] = {'state': 'needs_attention' if reasons else health,
                                       'reasons': sorted(set(reasons)), 'runtime': unit, 'evidence': verification}
    work = eta.get('workload', {})
    catalog = work.get('datasets', [])
    outstanding = {key: work.get('summary', {}).get(key) for key in (
        'required_requests', 'candidate_requests', 'retry_exhausted_tasks', 'unknown_datasets')}
    return {'schema_version': 1, 'observed_at_utc': now.isoformat(), 'services': services, 'unit_read_error': unit_error,
            'issues': [service for service, result in services.items() if result['reasons']],
            'workload_at_utc': work.get('observed_at_utc'), 'registered_datasets': len(catalog),
            'outstanding': outstanding, 'scenarios': projection.get('scenarios', {}),
            'provider_calls': 0, 'queue_writes': 0}


def sample(root: Path, *, audit_path: Path, interval_seconds: int = 300) -> dict:
    path = root / 'health_status.json'
    now = datetime.now(UTC)
    previous = _read(path)
    if _recent(previous.get('observed_at_utc'), now, interval_seconds):
        return previous
    value = inspect(root, audit_path=audit_path, now=now)
    atomic_write_json(path, value)
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=REPO / 'data_finmind')
    parser.add_argument('--audit', type=Path, default=REPO / 'artifacts/data_quality/finmind_sponsor_source_audit/latest.json')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--readback', action='store_true', help='Independently verify one nonempty receipt per owner')
    parser.add_argument('--self-test', action='store_true', help='Run the FinMind and shared priority regression suites')
    args = parser.parse_args()
    report = inspect(args.root, audit_path=args.audit, readback=args.readback)
    if args.self_test:
        tests = sorted((REPO / 'test').glob('test_finmind*.py'))
        tests.extend(REPO / 'test' / name for name in (
            'test_provider_priority.py', 'test_acquisition_capacity_sampler.py',
            'test_workspace_native_probe.py', 'test_reload_finmind_at_idle.py'))
        test_run = subprocess.run([sys.executable, '-m', 'pytest', '-q', *map(str, tests)], cwd=REPO)
        report['self_test_exit_code'] = test_run.returncode
    if args.output:
        atomic_write_json(args.output, report)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return int(bool(report['issues'] or report.get('self_test_exit_code')))


if __name__ == '__main__':
    raise SystemExit(main())
