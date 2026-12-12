from contextlib import closing
from datetime import UTC, datetime, timedelta
import fcntl
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
import threading
import time
from types import SimpleNamespace

import pytest

from downloader.common import RateLimitWaitCancelled
from downloader.finmind_account import backfill_budget
from downloader.finmind_pacing import FinMindRateLimiter, for_task, live_priority_ready, runtime_identity


def _hold_priority(folder, ready, release):
    limiter = FinMindRateLimiter(.015, state_dir=folder)
    with limiter._buckets[0]._announce():
        ready.set()
        release.wait(5)


def test_work_conserving_budget_keeps_due_and_upcoming_reserve(tmp_path):
    now = datetime.now(UTC)
    account = {'official_requests_per_hour': 100, 'provider_used_in_hour': 10,
               'observed_at_utc': now.isoformat()}
    plan = {'ready_requests': 8, 'reserve_requests': 20, 'queue_errors': [],
            'observed_at_utc': now.isoformat()}
    strict = backfill_budget(account, tmp_path, fixed_incremental_requests=20, now=now,
                             prioritize_due=True, reservation_plan=plan)
    candidate = backfill_budget(account, tmp_path, fixed_incremental_requests=20, now=now,
                                prioritize_due=True, reservation_plan=plan, priority_pacing_verified=True)
    assert strict['priority_wait'] and not strict['allowed']
    assert candidate['allowed'] and candidate['reserve'] == strict['reserve'] == 22
    assert candidate['ready_incremental_requests'] == 8
    assert candidate['used_estimate'] == strict['used_estimate'] == 10
    assert not backfill_budget({**account, 'provider_used_in_hour': 78}, tmp_path,
        fixed_incremental_requests=20, now=now, prioritize_due=True,
        reservation_plan=plan, priority_pacing_verified=True)['allowed']
    for bad in ({**plan, 'queue_errors': ['sponsor']},
                {**plan, 'observed_at_utc': (now - timedelta(seconds=1)).isoformat()}):
        assert not backfill_budget(account, tmp_path, fixed_incremental_requests=20,
            now=now, prioritize_due=True, reservation_plan=bad, priority_pacing_verified=True)['allowed']


def test_due_pacing_precedes_background_across_processes_and_recovers_dead_waiter(tmp_path):
    ctx = multiprocessing.get_context('spawn')
    ready, release = ctx.Event(), ctx.Event()
    child = ctx.Process(target=_hold_priority, args=(str(tmp_path), ready, release))
    child.start()
    try:
        assert ready.wait(5)
        limiter = FinMindRateLimiter(.015, state_dir=tmp_path)
        assert limiter._buckets[2]._claim_process_shared()[0] is False
        assert limiter._buckets[1]._claim_process_shared()[0] is False
        # A crashed process leaves only an unlocked, non-data marker.
        child.terminate()
        child.join(5)
        assert child.exitcode is not None
        assert limiter._buckets[2]._claim_process_shared()[0] is True
        assert not list(limiter._buckets[0].waiters.glob('0-*'))
    finally:
        # Do not signal a multiprocessing Event after killing a waiter that
        # may have held its semaphore; that is a test-harness deadlock.
        if child.is_alive():
            child.terminate()
        child.join(5)


def test_priority_queues_share_cadence_and_cooldown(tmp_path):
    limiter = FinMindRateLimiter(.025, state_dir=tmp_path)
    limiter.for_priority(2).wait()
    started = time.monotonic()
    limiter.for_priority(0).wait()
    assert time.monotonic() - started >= .015
    limiter.for_priority(1).defer(.08)
    started = time.monotonic()
    limiter.for_priority(0).wait()
    assert time.monotonic() - started >= .06
    assert len({bucket._state_path for bucket in limiter._buckets}) == 1


def test_cancelled_priority_ticket_releases_announcement(tmp_path):
    limiter = FinMindRateLimiter(.01, state_dir=tmp_path)
    cancelled = threading.Event()
    cancelled.set()
    with pytest.raises(RateLimitWaitCancelled):
        limiter.for_priority(0).wait(cancel_event=cancelled)
    assert not list(limiter._buckets[0].waiters.glob('0-*'))
    assert limiter._buckets[2]._claim_process_shared()[0]


def test_task_binding_and_live_owner_handoff_are_explicit(tmp_path):
    limiter = FinMindRateLimiter(.01, state_dir=tmp_path)
    assert for_task(limiter, SimpleNamespace(priority=0)).priority == 0
    assert for_task(limiter, SimpleNamespace(priority=2)).priority == 2
    assert for_task(limiter.for_priority(1), SimpleNamespace(priority=2)).priority == 1
    old = object()
    assert for_task(old, SimpleNamespace(priority=0)) is old
    now = datetime.now(UTC)
    assert not live_priority_ready(tmp_path, now)
    for owner in ('sponsor', 'complement'):
        folder = tmp_path / owner
        folder.mkdir()
        (folder / 'worker_status.json').write_text(json.dumps(runtime_identity()))
    assert live_priority_ready(tmp_path, now)
    value = runtime_identity()
    value['owner_start_ticks'] = 'wrong'
    (tmp_path / 'sponsor/worker_status.json').write_text(json.dumps(value))
    assert not live_priority_ready(tmp_path, now)


def test_work_conserving_stale_usage_never_admits(tmp_path):
    now = datetime.now(UTC)
    account = {'official_requests_per_hour': 20000, 'provider_used_in_hour': 0,
               'observed_at_utc': (now - timedelta(minutes=6)).isoformat()}
    assert not backfill_budget(account, tmp_path, fixed_incremental_requests=0, now=now,
                               priority_pacing_verified=True)['allowed']


def test_native_intent_gets_priority_only_for_exact_unexpired_key(tmp_path):
    from downloader.provider_priority import ensure_schema, task_key, finmind_request_limiter
    limiter = FinMindRateLimiter(.01, state_dir=tmp_path)
    now = datetime.now(UTC)
    item = {'dataset': 'USStockPriceMinute', 'data_id': 'AAPL', 'partition': '2024-06-03'}
    task = SimpleNamespace(**item, priority=8)
    with closing(sqlite3.connect(':memory:')) as con:
        assert finmind_request_limiter(con, limiter, task, now) is limiter
        ensure_schema(con)
        con.execute('INSERT INTO provider_query_intents VALUES (?,?,?,?)',
                    ('test', task_key(item), now.isoformat(), (now + timedelta(minutes=1)).isoformat()))
        selected = finmind_request_limiter(con, limiter, task, now)
        assert selected.priority == 1 and for_task(selected, task).priority == 1
        assert finmind_request_limiter(con, limiter, task, now + timedelta(minutes=2)) is limiter
        neighbor = SimpleNamespace(**{**item, 'data_id': 'MSFT'}, priority=8)
        assert finmind_request_limiter(con, limiter, neighbor, now) is limiter
