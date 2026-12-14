"""Sample official FinMind account quota without exposing a token to the UI."""

from pathlib import Path
import argparse
from datetime import UTC, datetime
import json
import os
import sqlite3
import time

import requests

from downloader.common import load_env_file
from downloader.artifact_io import atomic_write_json
from downloader.finmind_account import backfill_budget, verified_account
from downloader.finmind_eta import snapshot_finmind_estimate
from downloader.finmind_scheduling import incremental_reservation


ETA_ERROR_CODES = frozenset({
    'priority_override_query_grain_unverified',
    'priority_override_must_be_subset_of_required_history',
    'stage_request_counts_do_not_reconcile',
})
ETA_REFRESH_INTERVAL_SECONDS = 110  # About every second quota tick; the estimate expires after five minutes.


def sample_local_dispatch(root: Path, account: dict, *, now: datetime | None = None) -> dict:
    """One minute-sampled scheduling receipt, independent of ETA success.

    The gateway displays this decision's timestamp; it does not reimplement
    worker admission or open the active WAL ledger to invent a newer balance.
    No token, raw provider message, queue mutation or additional API call.
    """
    now = now or datetime.now(UTC)
    from stockagent.live.finmind_dashboard import _traffic
    from downloader.finmind_pacing import live_priority_ready
    plan = incremental_reservation(root, now)
    budget = backfill_budget(account, root, fixed_incremental_requests=plan['reserve_requests'],
                             now=now, prioritize_due=True, reservation_plan=plan,
                             priority_pacing_verified=live_priority_ready(root, now))
    receipt = {'schema_version': 2, 'observed_at_utc': now.isoformat(),
               'account_observed_at_utc': account.get('observed_at_utc'),
               'official_requests_per_hour': account['official_requests_per_hour'],
               'allocation': budget, 'traffic': _traffic(root, now, account['official_requests_per_hour']),
               'extra_provider_calls': 0}
    atomic_write_json(root / 'dispatch_status.json', receipt)
    return receipt


def sample_local_eta(root: Path) -> dict | None:
    """Publish an ETA only after a full snapshot; keep refresh health separate.

    A successful quota observation does not imply a successful estimate. The
    short local health receipt explains failures without publishing exception
    text, overwriting old estimate evidence, or calling the provider again.
    """
    started, clock = datetime.now(UTC), time.monotonic()
    try:
        estimate = snapshot_finmind_estimate(root)
    except Exception as error:
        code = str(error) if isinstance(error, ValueError) and str(error) in ETA_ERROR_CODES else 'eta_snapshot_failed'
        health = {'schema_version': 1, 'state': 'failed', 'error_code': code,
                  'exception_type': type(error).__name__}
        estimate = None
        print(f"FinMind ETA sample failed: {health['exception_type']} ({code}); previous estimate expires normally")
    else:
        health = {'schema_version': 1, 'state': 'ok', 'error_code': None,
                  'estimate_observed_at_utc': estimate.get('observed_at_utc'),
                  'estimate_state': estimate['state']}
        print(f"FinMind completion scenarios: {estimate['state']}")
    health.update(attempt_started_at_utc=started.isoformat(),
                  finished_at_utc=datetime.now(UTC).isoformat(),
                  elapsed_seconds=round(time.monotonic() - clock, 3))
    try:
        atomic_write_json(root / 'eta_refresh_status.json', health)
    except OSError:
        print('FinMind ETA refresh health receipt unavailable')
    return estimate


def _eta_due(root: Path, now: datetime) -> bool:
    try:
        status = json.loads((root / 'eta_refresh_status.json').read_bytes())
        started = datetime.fromisoformat(status['attempt_started_at_utc'])
        return (status['state'] != 'ok' or not (root / 'eta_status.json').is_file()
                or not 0 <= (now-started).total_seconds() < ETA_REFRESH_INTERVAL_SECONDS)
    except (OSError, ValueError, KeyError, TypeError):
        return True


def sample_cycle(root: Path, *, token: str, audit_path: Path, include_eta: bool = True) -> int:
    """Keep quota, local dispatch, ETA and health diagnostics independently recoverable."""
    started = datetime.now(UTC)
    failures = []
    account = None
    clock = time.monotonic()
    retried = False
    try:
        with requests.Session() as session:
            try:
                account = verified_account(session, token, root, lock_timeout=10)
            except (requests.exceptions.SSLError, requests.exceptions.ProxyError):
                raise
            except (TimeoutError, requests.ConnectionError, requests.Timeout):
                # Keep room for a bounded 10+20s HTTP attempt and the local
                # dispatch receipt within the 55s unit deadline. Re-enter the
                # same authenticated cache, never issue a parallel sample.
                if time.monotonic() - clock > 12:
                    raise
                retried = True
                time.sleep(0.5)
                account = verified_account(session, token, root, lock_timeout=4)
    except (OSError, RuntimeError, ValueError) as error:
        failures.append('account_sample_failed')
        print(f'FinMind quota sample failed ({type(error).__name__})')
    if account is not None:
        print(f"FinMind {account['tier']}: {account['provider_used_in_hour']}/"
              f"{account['official_requests_per_hour']} requests in provider hour")
        try:
            sample_local_dispatch(root, account)
        except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
            failures.append('dispatch_sample_failed')
            print(f'FinMind local dispatch sample failed ({type(error).__name__})')
    if include_eta and _eta_due(root, started) and sample_local_eta(root) is None:
        failures.append('eta_sample_failed')
    atomic_write_json(root / 'quota_refresh_status.json', {
        'schema_version': 1, 'state': 'failed' if failures else 'ok',
        'attempt_started_at_utc': started.isoformat(), 'finished_at_utc': datetime.now(UTC).isoformat(),
        'failures': failures, 'retried_transient_account_probe': retried,
    })
    from scripts.check_finmind_health import sample
    try:
        sample(root, audit_path=audit_path)
    except (OSError, RuntimeError, ValueError) as error:
        print(f'FinMind health receipt failed ({type(error).__name__})')
        return 1
    return int(bool(failures))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--eta-only', action='store_true', help='estimate from local receipts only')
    mode.add_argument('--eta-if-due', action='store_true', help='refresh local estimate when due, without provider calls')
    mode.add_argument('--quota-only', action='store_true', help='sample account and dispatch independently of ETA work')
    args = parser.parse_args()
    repo_root = Path(__file__).resolve().parents[1]
    root = repo_root / 'data_finmind'
    if args.eta_only or args.eta_if_due:
        if args.eta_if_due and not _eta_due(root, datetime.now(UTC)):
            return 0
        return 0 if sample_local_eta(root) is not None else 1
    load_env_file(repo_root / ".env", allowed_names=("FINMIND_TOKEN",))
    token = os.environ.get("FINMIND_TOKEN", "").strip()
    return sample_cycle(root, token=token, include_eta=not args.quota_only,
                        audit_path=repo_root / 'artifacts/data_quality/finmind_sponsor_source_audit/latest.json')


if __name__ == "__main__":
    raise SystemExit(main())
