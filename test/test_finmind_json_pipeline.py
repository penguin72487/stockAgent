from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import json
import sqlite3
import threading
import time

import pyarrow.parquet as pq
import pytest

from downloader import download_finmind_complement as worker
from downloader import finmind_json_pipeline as pipeline
from downloader.common import SharedRateLimiter, RateLimitWaitCancelled

NOW = datetime(2026, 10, 7, 4, tzinfo=UTC)
US = 'USStockPriceMinute'


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    root = tmp_path / 'complement'
    root.mkdir()
    monkeypatch.setattr(worker, '_now', lambda: NOW)
    monkeypatch.setattr('downloader.finmind_scheduling.protected_stock_opening', lambda *a: False)
    monkeypatch.setattr('downloader.finmind_scheduling.incremental_reservation', lambda *a: {
        'ready_requests': 0, 'reserve_requests': 0, 'queue_errors': [], 'observed_at_utc': NOW.isoformat()})
    with worker._db(root / 'queue.sqlite3') as conn:
        pipeline.recover_claims(conn)
        worker._add_tasks(conn, [(US, code, '2024-06-03', 'id_day', 8) for code in ('AAPL', 'MSFT', 'NVDA', 'SPY')])
        conn.commit()
        yield root, conn


def rows(task):
    return [{'date': task.partition + ' 13:31:00', 'stock_id': task.data_id,
             'open': 100.123456, 'high': 101.23, 'low': 99.87, 'close': 100.99, 'volume': 1789}]


def run(runtime, **changes):
    from types import SimpleNamespace
    root, conn = runtime
    options = {'config': {**pipeline.settings(), 'download_workers': 2}, 'max_calls': 4,
               'heartbeat': lambda *a: None,
               'capacity_sampler': SimpleNamespace(sample=lambda: {'state': 'admitted'})}
    options.update(changes)
    account = {'tier': 'SponsorPro', 'observed_at_utc': NOW.isoformat(),
               'official_requests_per_hour': 20000, 'provider_used_in_hour': 0}
    limiter = options.pop('limiter', None) or SharedRateLimiter(0, name='test-finmind-json')
    with pipeline.Sessions() as sessions, ThreadPoolExecutor(options['config']['download_workers']) as executor:
        return pipeline.run_batch(conn, executor, sessions, root, worker._next_task(conn, NOW),
            account, {'allowed': True, 'remaining': 20000, 'reserve': 2}, {'ready_requests': 0}, NOW,
            limiter, 'not-a-token', **options)


def test_verified_interval_stays_fixed_while_behind(runtime, monkeypatch):
    from downloader.finmind_pacing import FinMindRateLimiter
    limiter = FinMindRateLimiter(1/7.5, state_dir=runtime[0]/'isolated')
    rec = []
    def fetch(*args):
        rec.append(limiter.interval_seconds)
        return rows(args[3]), {}
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime, limiter=limiter, overlap_options=True)
    assert rec == [3600/20000] * 4 and result['accepted_requests'] == 4
    assert json.loads((runtime[0]/'json_pipeline_last.json').read_bytes())['account_interval_seconds'] == .18


def test_scheduled_small_replies_return_credit_within_physical_limit():
    from concurrent.futures import Future
    from types import SimpleNamespace
    maximum = 64 * 1024**2
    queue = pipeline._Inbox(True, 16, 4, maximum, 16*maximum)
    task = SimpleNamespace(dataset=US, kind='id_day', priority=8, state='pending')
    jobs = {Future(): task for _ in range(12)}
    assert queue.slots(jobs, set()) == 0
    for f in list(jobs)[:2]:
        f.set_result(([{'symbol':'A','price':1.}], {}))
    assert queue.slots(jobs, set()) == 0
    for f in list(jobs)[2:]:
        f.set_result(([{'symbol':'A','price':1.}], {}))
    assert queue.slots(jobs, set()) == 11
    queue.observe(11)
    assert queue.report()['peak_reserved_bytes'] <= 16*maximum
    assert queue.slots(jobs, set(jobs)) == 12
    large = Future()
    large.set_result((object(), {}))
    assert queue.slots({large:task}, set()) == 11
    bad = Future()
    bad.set_exception(OSError())
    assert queue.slots({bad:task}, set()) == 0
    assert pipeline._small_reply_bytes([[[[[[[[1]]]]]]]], maximum) == maximum


def test_grouped_claims_durable_before_submission_and_separate_from_store(runtime, monkeypatch):
    from downloader.finmind_pacing import FinMindRateLimiter
    root, db = runtime
    worker._add_tasks(db, [(US, 'K%04d' % i, '2024-06-03', 'id_day', 8) for i in range(28)])
    db.commit()
    fetched, release = [], threading.Event()
    original = worker._store
    def fetch(_s, _l, _r, task, *_args):
        with sqlite3.connect(root/'queue.sqlite3') as inspect:
            assert inspect.execute('select count(*) from finmind_object_prefetch_claims where '
                    'data_id=?', (task.data_id,)).fetchone()[0] == 1
        fetched.append(task.data_id)
        if len(fetched) >= 18:
            release.set()
        return rows(task), {}
    def store(*args, **kwargs):
        assert release.wait(12)
        return original(*args, **kwargs)
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    monkeypatch.setattr(worker, '_store', store)
    result = run(runtime, limiter=FinMindRateLimiter(.18, state_dir=root/'private'),
                 overlap_options=True, max_calls=32, config=pipeline.settings())
    assert result['accepted_requests'] == len(set(fetched)) == 32
    status = json.loads((root/'json_pipeline_last.json').read_bytes())['response_queue']
    assert status['enabled'] and status['peak_waiting_responses'] > 0
    assert status['grouped_claims'] == 32 and status['admission_commits'] < 32
    assert status['peak_reserved_bytes'] <= pipeline.settings()['max_buffered_response_bytes']
    assert not db.execute('select 1 from finmind_object_prefetch_claims').fetchone()


def test_grouped_claim_conflict_rolls_back_before_network(runtime, monkeypatch):
    from downloader import finmind_object_pipeline as object_pipeline
    from downloader.finmind_pacing import FinMindRateLimiter
    root, db = runtime
    original = object_pipeline._claim
    seen, sent = [], []
    def conflict(c, t, **kw):
        seen.append(t)
        if len(seen) == 2:
            raise RuntimeError('claim_conflict')
        original(c, t, **kw)
    monkeypatch.setattr(object_pipeline, '_claim', conflict)
    monkeypatch.setattr(pipeline, '_fetch', lambda *args: sent.append(args))
    with pytest.raises(RuntimeError, match='claim_conflict'):
        run(runtime, limiter=FinMindRateLimiter(.18, state_dir=root/'private'),
            overlap_options=True, config=pipeline.settings())
    assert not sent and not db.in_transaction
    assert not db.execute('select 1 from finmind_object_prefetch_claims').fetchone()
    assert db.execute("select count(*) from tasks where state='pending'").fetchone()[0] == 4


def test_new_release_can_run_while_a_scheduled_history_request_is_in_flight(runtime, monkeypatch):
    from downloader.finmind_pacing import FinMindRateLimiter

    root, conn = runtime
    release_dataset = 'taiwan_futures_snapshot'
    release_at = NOW + timedelta(seconds=1)
    worker._add_tasks(conn, [(release_dataset, 'TX', 'latest', 'snapshot', 0)])
    conn.execute('UPDATE tasks SET next_attempt_at_utc=? WHERE dataset=?', (release_at.isoformat(), release_dataset))
    conn.commit()
    history_started, release_started = threading.Event(), threading.Event()
    monkeypatch.setattr(worker, '_now', lambda: release_at if history_started.is_set() else NOW)
    monkeypatch.setattr('downloader.finmind_scheduling.incremental_reservation', lambda _, stamp: {
        'ready_requests': 0, 'reserve_requests': 0, 'queue_errors': [], 'observed_at_utc': stamp.isoformat()})

    def fetch(_sessions, _limiter, _root, task, *_args):
        if task.dataset == release_dataset:
            assert history_started.is_set()
            release_started.set()
            return [{'date': '2026-10-07', 'close': 123.456, 'product_id': 'TX'}], {}
        history_started.set()
        if task.data_id == 'AAPL':
            assert release_started.wait(10)
        return rows(task), {}

    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime, limiter=FinMindRateLimiter(.18, state_dir=root / 'test-rate'),
                 overlap_options=True, max_calls=4)
    assert release_started.is_set() and result['calls'] == result['accepted_requests'] == 4
    assert conn.execute('SELECT state FROM tasks WHERE dataset=?', (release_dataset,)).fetchone() == ('complete',)


def test_parallel_publication_is_bounded_and_acknowledged_after_durable_store(runtime, monkeypatch):
    root, conn = runtime
    owner = threading.get_ident()
    original, save = worker._store, worker._save_result
    barrier = threading.Barrier(2)
    active = set()
    finished = set()
    lock = threading.Lock()
    peak = 0
    def store(root, task, *args, **kwargs):
        nonlocal peak
        assert threading.get_ident() != owner
        with lock:
            active.add(task.data_id)
            peak = max(peak, len(active))
        # Verify overlap/ack ordering, not a five-second shared-host fsync SLA.
        # A serial publisher still cannot pass this bounded rendezvous.
        barrier.wait(timeout=30)
        result = original(root, task, *args, **kwargs)
        with lock:
            active.remove(task.data_id)
            finished.add(task.data_id)
        return result
    def save_result(connection, task, receipt, *args, **kwargs):
        assert threading.get_ident() == owner and task.data_id in finished
        assert (root / receipt['receipt_path']).is_file()
        return save(connection, task, receipt, *args, **kwargs)
    monkeypatch.setattr(worker, '_store', store)
    monkeypatch.setattr(worker, '_save_result', save_result)
    monkeypatch.setattr(pipeline, '_fetch', lambda sessions, limiter, root, task, *args: (rows(task), {}))
    result = run(runtime, config={**pipeline.settings(), 'download_workers': 4, 'publication_workers': 2})
    assert result['accepted_requests'] == 4 and peak == 2
    assert conn.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0
    status = json.loads((root / 'json_pipeline_last.json').read_bytes())
    assert status['peak_publications'] == 2 and status['peak_inflight_responses'] <= 4


def test_oversized_option_retry_cannot_fall_back_into_bounded_json_pool(runtime):
    from downloader.finmind_option_stream import requires_stream
    root, conn = runtime
    task = worker.Task('TaiwanOptionTick', 'TXO', '2026-10-01', 'id_day', 10, 'pending')
    worker._add_tasks(conn, [(task.dataset, task.data_id, task.partition, task.kind, task.priority)])
    assert pipeline.supported(conn, task)
    conn.execute("UPDATE tasks SET error_code='response_size_limit' WHERE dataset=?", (task.dataset,))
    before = conn.total_changes
    assert not pipeline.supported(conn, task) and conn.total_changes == before
    assert requires_stream(conn, task, 'response_size_limit', NOW)
    conn.execute("UPDATE tasks SET error_code='http_504' WHERE dataset=?", (task.dataset,))
    before = conn.total_changes
    assert not pipeline.supported(conn, task) and conn.total_changes == before


def test_scheduled_option_recovery_leaves_idle_slots_to_independent_minute_history(runtime, monkeypatch):
    from downloader.finmind_pacing import FinMindRateLimiter
    root, conn = runtime
    dataset = 'TaiwanOptionDaily'
    worker._add_tasks(conn, [(dataset, code, 'history', 'id_history', 2) for code in ('TAO', 'TXO')])
    conn.execute("UPDATE tasks SET error_code='response_size_limit' WHERE dataset=?", (dataset,))
    conn.commit()
    low_priority_started = threading.Event()
    observed = []

    def option(_sessions, _limiter, _root, task, _token, _today, mode, *_args):
        assert mode == 'stream'
        observed.append(task.data_id)
        assert low_priority_started.wait(timeout=10)
        return [{'date': '2024-06-03', 'option_id': task.data_id, 'close': 42}], {}, 1

    def daily(_sessions, _limiter, _root, task, *_args):
        assert task.dataset == US
        low_priority_started.set()
        return rows(task), {}

    monkeypatch.setattr(pipeline, '_fetch_option', option)
    monkeypatch.setattr(pipeline, '_fetch', daily)
    result = run(runtime, limiter=FinMindRateLimiter(.18, state_dir=root / 'test-rate'),
                 overlap_options=True, max_calls=2)
    assert result['calls'] == result['accepted_requests'] == 2
    assert observed == ['TAO']
    assert conn.execute("SELECT data_id,state FROM tasks WHERE dataset=? ORDER BY 1", (dataset,)).fetchall() == [
        ('TAO', 'complete'), ('TXO', 'pending')]
    assert conn.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0


def test_option_window_checkpoint_and_local_assembly_keep_request_counts_and_claims(runtime, monkeypatch):
    from downloader.finmind_pacing import FinMindRateLimiter
    root, conn = runtime
    dataset = 'TaiwanOptionDaily'
    worker._add_tasks(conn, [(dataset, 'TXO', 'history', 'id_history', 2)])
    conn.execute("UPDATE tasks SET error_code='http_504' WHERE dataset=?", (dataset,))
    conn.commit()
    turns = iter([(None, {'verified_windows': 1, 'planned_windows': 1, 'rows': 1}, 1),
                  ([{'date': '2024-06-03', 'option_id': 'TXO', 'close': 42}], {'request_count': 8}, 0)])

    def option(_sessions, _limiter, _root, task, _token, _today, mode, *_args):
        assert (task.data_id, mode) == ('TXO', 'windows')
        return next(turns)

    monkeypatch.setattr(pipeline, '_fetch_option', option)
    result = run(runtime, limiter=FinMindRateLimiter(.18, state_dir=root / 'test-rate'),
                 config={**pipeline.settings(), 'download_workers': 1},
                 overlap_options=True, max_calls=2)
    assert result['calls'] == 1
    assert result['accepted_requests'] == 0
    report = json.loads((root / 'json_pipeline_last.json').read_bytes())
    assert report['option_window_checkpoints'] == report['option_local_assemblies'] == report['accepted_tasks'] == 1
    assert not report['batch_capacity_candidate']
    assert conn.execute("SELECT state FROM tasks WHERE dataset=?", (dataset,)).fetchone() == ('complete',)
    assert conn.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0


def test_status_snapshot_can_wait_while_dispatch_heartbeat_retains_prior_clock(runtime, monkeypatch):
    root, conn = runtime
    prior = (NOW - timedelta(minutes=3)).isoformat()
    (root / 'status.json').write_text(json.dumps({
        'source_status_observed_at_utc': prior, 'series': {'saved': {}}}))
    running = threading.Event()
    release = threading.Event()
    readback = {'source_status_observed_at_utc': NOW.isoformat(), 'series': {US: {'target': 4}}}

    def census(reader, _root, now, _delegated):
        assert reader.in_transaction and now == NOW
        with pytest.raises(sqlite3.OperationalError, match='readonly'):
            reader.execute('UPDATE tasks SET rows=0')
        running.set()
        assert release.wait(timeout=10)
        return readback

    monkeypatch.setattr(worker, '_status_summary', census)
    reporter = worker._ScheduledStatus(root)
    try:
        first = reporter.report(conn, root, state='running')
        assert running.wait(timeout=5)
        assert first['series'] == {'saved': {}} and first['source_status_observed_at_utc'] == prior
        worker._add_tasks(conn, [(US, 'EXTRA', '2024-06-03', 'id_day', 8)])
        conn.commit()
        active = worker._next_task(conn, NOW)
        second = reporter.report(conn, root, state='running', active=active)
        assert second['status_aggregate_state'] == 'carried_previous_snapshot'
        assert second['active_task']['data_id'] == active.data_id
        assert second['source_status_observed_at_utc'] == prior
        release.set()
        assert reporter.pending.result(timeout=5) == readback
        third = reporter.report(conn, root, state='batch_complete')
        assert third['source_status_observed_at_utc'] == NOW.isoformat()
        assert third['status_aggregate_state'] == 'full_snapshot'
        assert third['series'] == {US: {'target': 4}} and third['next_task']['dataset'] == US
    finally:
        release.set()
        reporter.close()


def test_core_frontier_is_refilled_inside_pipeline_before_us_minutes(runtime, monkeypatch):
    from dataclasses import replace
    from datetime import date
    root, conn = runtime
    dataset = 'TaiwanStockDayTradingBorrowingFeeRate'
    source = replace(worker.supplemental.SOURCES[dataset], first=date(2026, 10, 3))
    monkeypatch.setattr(worker.supplemental, 'SOURCES', {**worker.supplemental.SOURCES, dataset: source})
    monkeypatch.setattr(worker.supplemental, 'WORKING_SET', 2)
    worker._add_tasks(conn, [(dataset, '', '2026-10-06', 'id_day', 2)])
    conn.execute('CREATE TABLE finmind_source_frontiers ('
                 'dataset TEXT,data_id TEXT,older_than TEXT,newer_than TEXT,PRIMARY KEY(dataset,data_id))')
    conn.execute('INSERT INTO finmind_source_frontiers VALUES (?,?,?,?)',
                 (dataset, '', '2026-10-05', '2026-10-06'))
    conn.commit()
    seen = []
    def fetch(_sessions, _limiter, _root, task, *_args):
        seen.append((task.dataset, task.partition))
        return [{'date': task.partition, 'stock_id': '2330', 'InvestorBorrowedShares': 3,
                 'InvestorBorrowingFeeRate': .125}], {}
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime)
    assert result['accepted_requests'] == 4 and not result['failed_tasks']
    assert {name for name, _ in seen} == {dataset}
    assert {day for _, day in seen} == {'2026-10-03', '2026-10-04', '2026-10-05', '2026-10-06'}
    assert conn.execute("SELECT count(*) FROM tasks WHERE dataset=? AND state='pending'", (US,)).fetchone()[0] == 4


def test_independent_due_datasets_overlap_and_never_calibrate_a_mixed_eta(runtime, monkeypatch):
    root, conn = runtime
    futures, options = 'TaiwanFuturesFinalSettlementPrice', 'TaiwanOptionFinalSettlementPrice'
    worker._add_tasks(conn, [(futures, 'TX', 'history', 'id_history', 0),
                            (options, 'TXO', 'history', 'id_history', 0)])
    conn.commit()
    simultaneous = threading.Barrier(2)
    def fetch(sessions, limiter, root, task, *args):
        simultaneous.wait(timeout=5)  # Serial dataset draining cannot satisfy this.
        identity = 'option_id' if task.dataset == options else 'futures_id'
        return ([{'date': '2026-10-07', identity: task.data_id,
                  'contract_month': '202610', 'settlement_price': 123.456}], {})
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime, max_calls=2)
    assert result['calls'] == result['accepted_requests'] == result['nonempty_requests'] == 2
    assert result['mixed_due_releases'] and not result['failed_tasks']
    status = json.loads((root / 'json_pipeline_last.json').read_bytes())
    assert status['accepted_by_dataset'] == {futures: 1, options: 1}
    assert status['peak_inflight_responses'] == 2 and not status['batch_capacity_candidate']
    assert conn.execute('SELECT COUNT(*) FROM finmind_json_pipeline_samples').fetchone()[0] == 0
    assert conn.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0
    # Historical stages retain their existing order and have not been claimed.
    assert conn.execute("SELECT COUNT(*) FROM tasks WHERE dataset=? AND state='pending'", (US,)).fetchone()[0] == 4
    for dataset in (futures, options):
        receipt = json.loads(next((root / 'receipts' / dataset).glob('*/history.json')).read_bytes())
        from stockagent.data.partitioned_parquet import read_table
        assert read_table(root / receipt['parquet_path'])['settlement_price'].to_pylist() == [123.456]


@pytest.mark.parametrize('candidate_priority,current_priority,allowed', [(0, 0, True), (8, 0, False),
                                                                       (0, 8, False), (8, 8, False)])
def test_only_canonical_due_independent_tasks_cross_dataset_boundaries(runtime, candidate_priority, current_priority, allowed):
    _, conn = runtime
    current = worker.Task(US, 'AAPL', '2024-06-03', 'id_day', current_priority, 'pending')
    candidate = worker.Task('TaiwanFuturesFinalSettlementPrice', 'TX', 'history', 'id_history', candidate_priority, 'pending')
    assert pipeline.compatible(conn, current, candidate) is allowed
    baseline = worker.Task('USStockPrice', 'AAPL', 'history', 'id_history', 0, 'pending')
    assert pipeline.compatible(conn, current, baseline) is (current_priority == 0)
    derived = worker.Task('TaiwanStockTradingDailyReportSecIdAgg', '', '2026-10-07', 'derived', 0, 'pending')
    assert not pipeline.compatible(conn, current, derived)


def test_independent_equity_refreshes_overlap_and_keep_full_baselines(runtime, monkeypatch):
    root, conn = runtime
    conn.execute('DELETE FROM tasks')
    ids = ('AAPL', 'MSFT')
    tasks = [worker.Task('USStockPrice', code, 'history', 'id_history', 0, 'pending') for code in ids]
    worker._add_tasks(conn, [(t.dataset, t.data_id, t.partition, t.kind, 0) for t in tasks])
    for task in tasks:
        worker._store(root, task, [{'date': '2020-01-02', 'stock_id': task.data_id, 'Adj_Close': 12.5},
                                  {'date': '2026-10-06', 'stock_id': task.data_id, 'Adj_Close': 15.5}],
                      NOW - timedelta(hours=1))
    conn.commit()
    barrier = threading.Barrier(2)
    calls = []
    def fetch(_session, _limiter, _root, dataset, _token, params, **kwargs):
        assert threading.current_thread() is not threading.main_thread()
        calls.append(params.copy())
        barrier.wait(timeout=5)
        return [{'date': '2026-10-07', 'stock_id': params['data_id'], 'Adj_Close': 17.5}]
    monkeypatch.setattr(worker, '_fetch_rows', fetch)
    result = run(runtime, max_calls=4)
    assert result['calls'] == result['accepted_requests'] == 2
    assert len(calls) == 2 and all(p['start_date'] == '2026-09-29' for p in calls)
    for task in tasks:
        receipt, retained = worker.read_baseline(root, task)
        assert [r['date'] for r in retained] == ['2020-01-02', '2026-10-06', '2026-10-07']
        assert receipt['request']['query_shape'] == 'per_id_incremental_overlap'
    assert conn.execute('SELECT count(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0


def test_equity_adjustment_fallback_is_reserved_paced_and_counted(runtime, monkeypatch):
    root, conn = runtime
    conn.execute('DELETE FROM tasks')
    task = worker.Task('USStockPrice', 'AAPL', 'history', 'id_history', 0, 'pending')
    worker._add_tasks(conn, [(task.dataset, task.data_id, task.partition, task.kind, 0)])
    worker._store(root, task, [{'date': '2020-01-02', 'stock_id': 'AAPL', 'Adj_Close': 12.5},
                             {'date': '2026-10-06', 'stock_id': 'AAPL', 'Adj_Close': 15.5}],
                  NOW - timedelta(hours=1))
    conn.commit()
    calls = []
    def fetch(_session, limiter, _root, dataset, _token, params, **kwargs):
        limiter.wait()
        calls.append(params.copy())
        return [{'date': '2026-10-06', 'stock_id': 'AAPL', 'Adj_Close': 14.5}]
    monkeypatch.setattr(worker, '_fetch_rows', fetch)
    # One call cannot fund the two-call worst case, so no task is claimed.
    assert run(runtime, max_calls=1) is None
    assert calls == []
    result = run(runtime, max_calls=2)
    assert result['calls'] == 2 and result['accepted_requests'] == 2
    assert [p['start_date'] for p in calls] == ['2026-09-29', '1900-01-01']
    receipt, retained = worker.read_baseline(root, task)
    assert receipt['request']['request_count'] == 2
    assert retained[0]['date'] == '2020-01-02'


def test_storage_failure_diagnostic_retains_stage_without_message_or_locals(runtime):
    root, conn = runtime
    task = worker._next_task(conn, NOW)
    try:
        raise ValueError('private_token_and_source_body_must_not_be_stored')
    except ValueError as failure:
        error = worker._publication_error(failure)
    worker._save_failure(conn, task, error, NOW)
    raw = conn.execute('SELECT diagnostic_json FROM finmind_failure_diagnostics').fetchone()[0]
    assert 'private_token' not in raw and 'source_body' not in raw
    value = json.loads(raw)
    assert value['exception_type'] == 'ValueError'
    assert value['frames'][-1]['function'] == 'test_storage_failure_diagnostic_retains_stage_without_message_or_locals'


def test_independent_live_quotes_parallelize_without_rebuilding_master_universe(runtime, monkeypatch):
    root, conn = runtime
    conn.execute('DELETE FROM tasks')
    worker._add_tasks(conn, [('taiwan_futures_snapshot', 'TX', 'latest', 'snapshot', 0),
                            ('taiwan_options_snapshot', 'TXO', 'latest', 'snapshot', 0)])
    conn.commit()
    barrier = threading.Barrier(2)
    monkeypatch.setattr(worker, '_populate', lambda *_a, **_kw: pytest.fail('quote is not a master update'))
    def fetch(_session, limiter, _root, dataset, _token, params, **kwargs):
        barrier.wait(timeout=5)
        return [{'date': '2026-10-07', 'close': 123.456, 'product_id': params['data_id']}]
    monkeypatch.setattr(worker, '_fetch_rows', fetch)
    result = run(runtime)
    assert result['calls'] == result['accepted_requests'] == 2
    assert conn.execute("SELECT count(*) FROM tasks WHERE state='complete'").fetchone()[0] == 2
    assert conn.execute('SELECT count(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0


def test_transient_capacity_gap_retains_pipeline_and_resumes_without_reclaiming_tasks(runtime, monkeypatch):
    class Capacity:
        calls = 0
        refreshed = False
        waits = 0
        def sample(self):
            self.calls += 1
            if self.calls <= 3 or self.refreshed:
                return {'state': 'admitted'}
            return {'state': 'deferred', 'reason': 'capacity_sample_expired', 'probe_inflight': True}
        def wait_for_refresh(self, **kwargs):
            assert kwargs == {'timeout_seconds': 1}
            self.waits += 1
            self.refreshed = True
            return {'state': 'admitted'}
    capacity = Capacity()
    fetched = []
    def fetch(sessions, limiter, root, task, *args):
        fetched.append(task.data_id)
        return rows(task), {}
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime, capacity_sampler=capacity)
    assert result['calls'] == result['accepted_requests'] == 4
    assert len(set(fetched)) == 4 and capacity.waits == 1
    assert result['state'] is None
    _, conn = runtime
    assert conn.execute('SELECT count(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0


def test_publication_backpressure_keeps_download_slots_and_claims(runtime, monkeypatch):
    root, conn = runtime
    worker._add_tasks(conn, [(US, 'EXTRA'+str(i), '2024-06-03', 'id_day', 8) for i in range(4)])
    conn.commit()
    original = worker._store
    fetched = []; errors = []; lock = threading.Lock()
    full = threading.Event(); publishing = threading.Barrier(3); release = threading.Event()
    def fetch(sessions, limiter, root, task, *args):
        with lock:
            fetched.append(task.data_id)
            if len(fetched) == 4: full.set()
        return rows(task), {}
    def store(*args, **kwargs):
        if not release.is_set():
            publishing.wait(timeout=5)
            assert release.wait(5)
        return original(*args, **kwargs)
    def inspect():
        try:
            publishing.wait(timeout=5)
            assert full.wait(5)
            with sqlite3.connect(root / 'queue.sqlite3') as reader:
                assert reader.execute("SELECT COUNT(*) FROM tasks WHERE state='inflight'").fetchone()[0] == 4
                assert reader.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 4
            with lock: assert len(fetched) == 4
        except BaseException as error: errors.append(error)
        finally: release.set()
    controller = threading.Thread(target=inspect)
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    monkeypatch.setattr(worker, '_store', store)
    controller.start()
    try:
        result = run(runtime, max_calls=8, config={**pipeline.settings(), 'download_workers': 8,
                     'max_buffered_response_bytes': worker.BULK_MAX_RESPONSE_BYTES * 4,
                     'publication_workers': 2})
    finally:
        release.set(); controller.join(timeout=6)
    assert not controller.is_alive() and not errors
    assert result['accepted_requests'] == 8
    status = json.loads((root / 'json_pipeline_last.json').read_bytes())
    assert status['peak_inflight_responses'] == 4 and status['peak_publications'] == 2


def test_parallel_publication_failure_preserves_prior_nonempty_receipt(runtime, monkeypatch):
    root, conn = runtime
    monkeypatch.setattr(pipeline, '_fetch', lambda sessions, limiter, root, task, *args: (rows(task), {}))
    assert run(runtime, config={**pipeline.settings(), 'publication_workers': 1})['accepted_requests'] == 4
    path = conn.execute("SELECT receipt_path FROM tasks WHERE data_id='AAPL'").fetchone()[0]
    before = (root / path).read_bytes()
    receipt = json.loads(before); parquet = root / receipt['parquet_path']; data = parquet.read_bytes()
    conn.execute("UPDATE tasks SET state='pending',next_attempt_at_utc=NULL")
    conn.commit(); original = worker._store
    def store(root, task, *args, **kwargs):
        if task.data_id == 'AAPL': raise OSError('simulated durable publication failure')
        return original(root, task, *args, **kwargs)
    monkeypatch.setattr(worker, '_store', store)
    result = run(runtime, config={**pipeline.settings(), 'download_workers': 2, 'publication_workers': 2})
    assert result['failed_tasks'] == 1 and result['accepted_requests'] == 3
    assert (root / path).read_bytes() == before and parquet.read_bytes() == data
    assert conn.execute("SELECT state FROM tasks WHERE data_id='AAPL'").fetchone()[0] == 'failed'
    assert conn.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0
    assert conn.execute('SELECT COUNT(*) FROM finmind_json_pipeline_samples').fetchone()[0] == 1


def test_publication_pool_copies_decimal_context_and_drains_before_sessions_close():
    from decimal import getcontext, localcontext
    from types import SimpleNamespace
    barrier = threading.Barrier(2); values = []; events = []
    def job(precision):
        assert getcontext().prec == 47
        getcontext().prec = precision
        barrier.wait(timeout=5)
        values.append(getcontext().prec)
        assert 'session_closed' not in events
        events.append('publication_finished')
    with localcontext() as context:
        context.prec = 47
        with pytest.raises(RuntimeError, match='owner interrupted'):
            with pipeline.Sessions() as sessions:
                sessions.sessions.append(SimpleNamespace(close=lambda: events.append('session_closed')))
                sessions.publisher(2).submit(job, 51)
                sessions.publisher(2).submit(job, 63)
                raise RuntimeError('owner interrupted')
        assert getcontext().prec == 47
    assert sorted(values) == [51, 63]
    assert events == ['publication_finished', 'publication_finished', 'session_closed']


def test_parallel_publication_preserves_monitored_observation_streams(runtime, monkeypatch):
    root, conn = runtime
    conn.execute('UPDATE tasks SET priority=0'); conn.commit()
    monkeypatch.setattr(pipeline, '_fetch', lambda sessions, limiter, root, task, *args: (rows(task), {
        'request_id': 'test-observation-'+task.data_id, 'request_started_at_utc': NOW.isoformat(),
        'response_received_at_utc': NOW.isoformat()}))
    result = run(runtime, config={**pipeline.settings(), 'download_workers': 4, 'publication_workers': 2})
    assert result['accepted_requests'] == 4
    from downloader.finmind_updates import DB_NAME
    with sqlite3.connect(root / DB_NAME) as observations:
        assert observations.execute('SELECT COUNT(*) FROM checks').fetchone()[0] == 4
        assert observations.execute('SELECT COUNT(*) FROM streams').fetchone()[0] == 4


@pytest.mark.parametrize('value', [0, 5, True, 1.5, None])
def test_publication_policy_rejects_invalid_worker_bounds(tmp_path, value):
    policy = {key: value for key, value in pipeline.settings().items() if key != 'configuration_sha256'}
    policy['publication_workers'] = value
    path = tmp_path / 'publication.json'; path.write_text(json.dumps(policy))
    with pytest.raises(ValueError, match='invalid_json_pipeline_configuration'):
        pipeline.settings(path)


def test_publication_policy_changes_eta_fingerprint_and_preserves_serial_legacy_default(tmp_path):
    policy = {key: value for key, value in pipeline.settings().items()
              if key not in {'configuration_sha256', 'publication_workers'}}
    path = tmp_path / 'publication.json'; path.write_text(json.dumps(policy))
    legacy = pipeline.settings(path)
    assert legacy['publication_workers'] == 1
    path.write_text(json.dumps({**policy, 'publication_workers': 1}))
    assert pipeline.settings(path)['configuration_sha256'] == legacy['configuration_sha256']
    path.write_text(json.dumps({**policy, 'publication_workers': 2}))
    assert pipeline.settings(path)['configuration_sha256'] != legacy['configuration_sha256']


@pytest.mark.parametrize('publication_workers', [1, 2])
def test_single_queue_writer_parallel_and_exact_source_values(runtime, monkeypatch, publication_workers):
    root, conn = runtime
    barrier = threading.Barrier(2)
    calls = []
    owner = threading.get_ident()
    original = worker._store
    def store(*a, **kw):
        assert (threading.get_ident() == owner) is (publication_workers == 1)
        return original(*a, **kw)
    save = worker._save_result
    def save_result(*a, **kw):
        assert threading.get_ident() == owner
        return save(*a, **kw)
    def fetch(sessions, limiter, root, task, token, today):
        assert threading.get_ident() != owner
        calls.append((task.data_id, task.partition))
        barrier.wait(timeout=5)
        return rows(task), {'request_count': 1}
    monkeypatch.setattr(worker, '_store', store)
    monkeypatch.setattr(worker, '_save_result', save_result)
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime, config={**pipeline.settings(), 'download_workers': 2,
                                  'publication_workers': publication_workers})
    assert result['calls'] == result['accepted_requests'] == result['nonempty_requests'] == 4
    assert len(set(calls)) == 4
    assert conn.execute('SELECT count(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM tasks WHERE state='complete'").fetchone()[0] == 4
    assert conn.execute('SELECT requests FROM finmind_json_pipeline_samples').fetchone()[0] == 4
    observed = json.loads((root / 'json_pipeline_last.json').read_bytes())
    assert observed['accepted_requests'] == observed['calls'] == 4
    assert observed['batch_capacity_candidate'] is True and observed['whole_cycle_cost_verified'] is False
    for code, day in calls:
        path = conn.execute('SELECT receipt_path FROM tasks WHERE data_id=?', (code,)).fetchone()[0]
        receipt = json.loads((root / path).read_bytes())
        assert pq.read_table(root / receipt['parquet_path']).to_pylist() == rows(worker.Task(US, code, day, 'id_day', 8, 'pending'))
        assert receipt['request']['json_pipeline_contract_version'] == pipeline.CONTRACT_VERSION


@pytest.mark.parametrize('requested,buffered,peak_expected', [(8, 8, 8), (16, 16, 16), (16, 8, 8)])
def test_larger_download_pool_retains_response_bound_and_single_account_limiter(
        runtime, monkeypatch, requested, buffered, peak_expected):
    root, conn = runtime
    # 16 unique, ordinary queue tasks: no duplicate request or alternate owner.
    worker._add_tasks(conn, [(US, f'EXTRA{index}', '2024-06-03', 'id_day', 8) for index in range(12)])
    conn.commit()
    barrier = threading.Barrier(peak_expected)
    lock = threading.Lock()
    active = peak = 0
    calls, limiter_ids = [], set()

    def fetch(sessions, limiter, root, task, token, today):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
            calls.append((task.data_id, task.partition))
            limiter_ids.add(id(limiter.limiter))
        try:
            barrier.wait(timeout=10)
            return rows(task), {'request_count': 1}
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(pipeline, '_fetch', fetch)
    config = {**pipeline.settings(), 'download_workers': requested,
              'max_buffered_response_bytes': buffered * worker.BULK_MAX_RESPONSE_BYTES}
    result = run(runtime, config=config, max_calls=16)
    assert peak == peak_expected and len(limiter_ids) == 1
    assert result['calls'] == result['accepted_requests'] == len(set(calls)) == 16
    assert conn.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0


def test_complete_empty_and_exhausted_not_reopened(runtime, monkeypatch):
    root, conn = runtime
    conn.execute("UPDATE tasks SET state='retry_exhausted' WHERE data_id='SPY'")
    conn.execute("UPDATE tasks SET state='complete',next_attempt_at_utc=? WHERE data_id='NVDA'", ((NOW+timedelta(days=90)).isoformat(),))
    monkeypatch.setattr(pipeline, '_fetch', lambda sessions, limiter, root, task, *a: ([], {}))
    result = run(runtime)
    assert result['accepted_requests'] == 2 and result['nonempty_requests'] == 0
    assert dict(conn.execute('SELECT data_id,state FROM tasks')) == {
        'AAPL': 'observed_empty', 'MSFT': 'observed_empty', 'NVDA': 'complete', 'SPY': 'retry_exhausted'}


def test_completed_response_burst_refills_before_second_publication(runtime, monkeypatch):
    from concurrent.futures import ALL_COMPLETED, wait
    original = worker._store
    fetched = []
    third_started = threading.Event()
    initial_pair = threading.Barrier(2)
    lock = threading.Lock()
    publications = 0

    def complete_wave(jobs, **kwargs):
        return wait(jobs, timeout=5, return_when=ALL_COMPLETED)

    def fetch(sessions, limiter, root, task, *args):
        with lock:
            fetched.append(task.data_id)
            number = len(fetched)
        if number <= 2:
            initial_pair.wait(timeout=5)
        else:
            third_started.set()
        return rows(task), {}

    def store(*args, **kwargs):
        nonlocal publications
        publications += 1
        if publications == 1:
            # Ensure both initial responses form a completion burst.
            assert len(fetched) >= 2
        if publications == 2:
            assert third_started.wait(timeout=5), 'free HTTP slot waited behind a second publication'
        return original(*args, **kwargs)

    monkeypatch.setattr(pipeline, '_fetch', fetch)
    monkeypatch.setattr(pipeline, 'wait', complete_wave)
    monkeypatch.setattr(worker, '_store', store)
    # This legacy single-publisher contract refills after each completed store.
    # The parallel case instead retains every publishing response slot.
    assert run(runtime, config={**pipeline.settings(), 'publication_workers': 1})['accepted_requests'] == publications == 4


def test_queue_result_and_release_share_one_commit_and_cursor_is_claimed(runtime, monkeypatch):
    _, conn = runtime
    statements = []
    conn.set_trace_callback(statements.append)
    monkeypatch.setattr(pipeline, '_fetch', lambda sessions, limiter, root, task, *args: (rows(task), {}))
    assert run(runtime)['accepted_requests'] == 4
    conn.set_trace_callback(None)
    # One durable claim and one durable finalization per key, plus the sample.
    assert sum(statement == 'COMMIT' for statement in statements) == 9
    for index, statement in enumerate(statements):
        if statement.startswith("UPDATE tasks SET state='complete'"):
            following = statements[index+1:]
            release = next(i for i, query in enumerate(following)
                           if query.startswith('DELETE FROM finmind_object_prefetch_claims'))
            assert 'COMMIT' not in following[:release]
    assert conn.execute('SELECT last_dataset FROM dispatch_cursor WHERE priority=8').fetchone() == (US,)
    assert not conn.in_transaction


def test_interrupted_finalization_keeps_claim_recoverable_and_source_receipt(runtime, monkeypatch):
    from downloader import finmind_object_pipeline as objects
    root, conn = runtime
    monkeypatch.setattr(pipeline, '_fetch', lambda sessions, limiter, root, task, *args: (rows(task), {}))
    def power_loss(*args):
        raise RuntimeError('power-loss fixture')
    monkeypatch.setattr(objects, '_release', power_loss)
    with pytest.raises(RuntimeError, match='power-loss fixture'):
        run(runtime)
    conn.rollback()  # A killed process loses only its uncommitted finalization.
    assert conn.execute("SELECT COUNT(*) FROM tasks WHERE state='complete'").fetchone()[0] == 0
    assert conn.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 2
    receipts = list((worker._working_root(root, worker.Task(US, 'AAPL', '2024-06-03', 'id_day', 8, 'pending'))
                     / 'receipts' / US).glob('*/*.json'))
    assert 1 <= len(receipts) <= min(2, pipeline.settings().get('publication_workers', 1))
    for path in receipts:
        receipt = json.loads(path.read_bytes())
        assert pq.ParquetFile(root / receipt['parquet_path']).metadata.num_rows == receipt['rows']
    receipt = json.loads(receipts[0].read_bytes())
    assert pq.read_table(root / receipt['parquet_path']).num_rows == receipt['rows'] == 1
    objects.recover_claims(conn)
    conn.commit()
    assert conn.execute("SELECT COUNT(*) FROM tasks WHERE state='pending'").fetchone()[0] == 4
    assert conn.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0


def test_wrong_identity_source_fails_without_touching_other_accepted_key(runtime, monkeypatch):
    def fetch(sessions, limiter, root, task, *a):
        value = rows(task)
        if task.data_id == 'AAPL':
            value[0]['stock_id'] = 'not-the-requested-symbol'
        worker.supplemental.validate_response(US, task.data_id, task.partition, NOW.date(), value)
        return value, {}
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime)
    assert result['failed_tasks'] == 1 and result['accepted_requests'] == 3
    assert runtime[1].execute("SELECT count(*) FROM finmind_json_pipeline_samples").fetchone()[0] == 0
    assert runtime[1].execute("SELECT state FROM tasks WHERE data_id='AAPL'").fetchone()[0] == 'failed'
    assert runtime[1].execute("SELECT error_code FROM tasks WHERE data_id='AAPL'").fetchone()[0] == 'supplemental_wrong_data_id'
    observed = json.loads((runtime[0] / 'json_pipeline_last.json').read_bytes())
    assert observed['failure_codes'] == {'supplemental_wrong_data_id': 1}


@pytest.mark.parametrize('code', sorted(pipeline.LOCAL_PREFLIGHT_ERRORS))
def test_local_preflight_holds_are_not_http_calls_or_a_hot_zero_call_loop(runtime, monkeypatch, code):
    def fetch(*args):
        raise worker.SourceError(code, retry_after=15)

    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime, config={**pipeline.settings(), 'download_workers': 1})
    assert result['state'] == code
    assert result['calls'] == result['accepted_requests'] == 0
    assert result['failed_tasks'] == 1
    root, conn = runtime
    observed = json.loads((root / 'json_pipeline_last.json').read_bytes())
    assert observed['claimed_attempts'] == observed['local_preflight_holds'] == 1
    assert observed['failure_codes'] == {code: 1}
    assert not observed['batch_capacity_candidate']
    assert conn.execute('SELECT COUNT(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM tasks WHERE state='pending'").fetchone()[0] == 3
    assert conn.execute("SELECT COUNT(*) FROM tasks WHERE state='failed' AND error_code=?", (code,)).fetchone()[0] == 1
    assert conn.execute('SELECT COUNT(*) FROM finmind_task_retries').fetchone()[0] == 0


def test_account_wal_stays_open_without_pinning_a_read_snapshot(tmp_path):
    from contextlib import closing
    from downloader import download_finmind_free as free
    free._record_request_start(tmp_path, 'initial')
    with pipeline.Sessions(traffic_root=tmp_path) as sessions:
        anchor = sessions.traffic_anchor
        assert anchor is not None and not anchor.in_transaction
        assert anchor.execute('PRAGMA query_only').fetchone() == (1,)
        free._record_request_start(tmp_path, 'second')
        assert (tmp_path / 'request_traffic.sqlite3-wal').stat().st_size > 32
        assert anchor.execute('SELECT count(*) FROM requests').fetchone() == (2,)
        assert not anchor.in_transaction
        with closing(sqlite3.connect((tmp_path / 'request_traffic.sqlite3').as_uri()+'?mode=ro', uri=True)) as reader:
            assert reader.execute('SELECT count(*) FROM requests').fetchone() == (2,)
        free._record_request_start(tmp_path, 'third')
        assert anchor.execute('SELECT count(*) FROM requests').fetchone() == (3,)
    with pytest.raises(sqlite3.ProgrammingError, match='closed'):
        anchor.execute('SELECT 1')


def test_missing_account_ledger_is_not_created_for_a_lifetime_optimization(tmp_path):
    with pipeline.Sessions(traffic_root=tmp_path) as sessions:
        assert sessions.traffic_anchor is None
    assert not (tmp_path / 'request_traffic.sqlite3').exists()


def test_wal_anchor_closes_even_if_an_http_session_close_fails(tmp_path):
    from unittest.mock import Mock
    from downloader import download_finmind_free as free
    free._record_request_start(tmp_path, 'initial')
    with pytest.raises(RuntimeError, match='HTTP close fixture'):
        with pipeline.Sessions(traffic_root=tmp_path) as sessions:
            anchor = sessions.traffic_anchor
            sessions.sessions.append(Mock(close=Mock(side_effect=RuntimeError('HTTP close fixture'))))
    assert sessions.traffic_anchor is None
    with pytest.raises(sqlite3.ProgrammingError, match='closed'):
        anchor.execute('SELECT 1')


def test_shared_request_contract_and_body_bound(runtime, monkeypatch):
    root, conn = runtime
    captured = []
    def fetch(session, limiter, ledger, dataset, token, params, **kw):
        captured.append((ledger, params, kw))
        return rows(worker.Task(dataset, params['data_id'], params['start_date'], 'id_day', 8, 'pending'))
    monkeypatch.setattr(worker, '_fetch_rows', fetch)
    task = worker._next_task(conn, NOW)
    serial = worker._request_independent(object(), object(), root, task, 'x', today=NOW.date())
    with pipeline.Sessions() as sessions:
        parallel = pipeline._fetch(sessions, object(), root, task, 'x', NOW.date())
    assert serial == parallel
    assert len(captured) == 2 and captured[0] == captured[1]
    assert captured[0][0] == root.parent
    assert captured[0][1] == {'dataset': US, 'data_id': task.data_id, 'start_date': task.partition}
    assert captured[0][2]['max_response_bytes'] == worker.BULK_MAX_RESPONSE_BYTES


def test_earlier_stage_blocks_us_and_exact_scope_cannot_expand(runtime, monkeypatch):
    root, conn = runtime
    worker._add_tasks(conn, [('TaiwanStockKBar', '2330', '2024-06-03', 'id_day', 8)])
    assert worker._next_task(conn, NOW).dataset == 'TaiwanStockKBar'
    monkeypatch.setattr(pipeline, '_fetch', lambda *a: pytest.fail('exact-key must retain serial path'))
    assert run(runtime, required_keys=((US, 'AAPL', '2024-06-03'),)) is None


def test_due_calendar_or_disk_guard_do_not_issue_new_calls(runtime, monkeypatch):
    monkeypatch.setattr(pipeline, '_fetch', lambda *a: pytest.fail('blocked admission'))
    monkeypatch.setattr('downloader.finmind_scheduling.incremental_reservation', lambda *a: {
        'ready_requests': 3, 'reserve_requests': 3, 'queue_errors': [], 'observed_at_utc': NOW.isoformat()})
    result = run(runtime)
    assert result['calls'] == 0 and result['state'] == 'incremental_reserve'


def test_physical_capacity_drop_drains_started_json_and_stops_new_calls(runtime, monkeypatch):
    from types import SimpleNamespace
    admitted = {'state': 'admitted'}
    blocked = {'state': 'deferred', 'reason': 'physical_backing_reserve'}
    samples = iter([admitted, admitted, admitted, blocked])
    sampler = SimpleNamespace(sample=lambda: next(samples, blocked))
    calls = []
    def fetch(sessions, limiter, root, task, *args):
        calls.append(task.data_id)
        return rows(task), {}
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime, capacity_sampler=sampler)
    assert result['state'] == 'disk_guard' and result['accepted_requests'] == 2
    assert len(calls) == 2
    assert runtime[1].execute("SELECT count(*) FROM tasks WHERE dataset=? AND state='complete'", (US,)).fetchone()[0] == 2
    assert runtime[1].execute('SELECT count(*) FROM finmind_object_prefetch_claims').fetchone()[0] == 0
    assert runtime[1].execute('SELECT count(*) FROM finmind_json_pipeline_samples').fetchone()[0] == 0


def test_safe_due_queries_parallelize_without_waiting_for_themselves(runtime, monkeypatch):
    runtime[1].execute('UPDATE tasks SET priority=0')
    monkeypatch.setattr('downloader.finmind_scheduling.incremental_reservation', lambda *a: {
        'ready_requests': 4, 'reserve_requests': 4, 'queue_errors': [], 'observed_at_utc': NOW.isoformat()})
    monkeypatch.setattr(pipeline, '_fetch', lambda sessions, limiter, root, task, *a: (rows(task), {}))
    assert run(runtime)['accepted_requests'] == 4


def test_continuous_refill_does_not_fall_back_to_redundant_old_maintenance(runtime, monkeypatch):
    root, conn = runtime
    monkeypatch.setattr(worker.supplemental, 'SOURCES', {US: worker.supplemental.SOURCES[US]})
    worker.supplemental.seed(conn, {'us': ['AAPL']}, NOW, include_status=False)
    worker._add_tasks(conn, [('TaiwanAssetSwapOptionDaily', 'OLD-BOND', 'history', 'id_history', 2)])
    conn.execute("UPDATE tasks SET state='complete',next_attempt_at_utc=? WHERE data_id='OLD-BOND'", (NOW.isoformat(),))
    calls = []
    def fetch(sessions, limiter, root, task, *a):
        calls.append((task.dataset, task.data_id, task.partition))
        return rows(task), {}
    monkeypatch.setattr(pipeline, '_fetch', fetch)
    result = run(runtime, max_calls=240, config={**pipeline.settings(), 'max_batch_requests': 240})
    # Automatic US minute heads now share their last-priority history lane.
    # The continuous pool can fill one full batch without a one-call urgent
    # wave; unrelated old maintenance remains untouched.
    assert result['accepted_requests'] == 240
    assert calls[0] == (US,'AAPL',worker.supplemental._eligible_anchor(worker.supplemental.SOURCES[US],NOW).isoformat())
    assert len(set(calls)) == 240 and {item[0] for item in calls} == {US}
    assert conn.execute("SELECT COUNT(*) FROM tasks WHERE dataset=? AND state IN ('pending','failed','inflight')", (US,)).fetchone()[0] <= worker.supplemental.WORKING_SET * 2
    assert conn.execute("SELECT state FROM tasks WHERE data_id='OLD-BOND'").fetchone()[0] == 'complete'


def test_budget_reserves_actual_inflight_and_other_lanes(runtime, monkeypatch):
    monkeypatch.setattr('downloader.finmind_account.backfill_budget', lambda *a, **kw: {
        'allowed': kw['in_flight'] < 1, 'remaining': 3, 'reserve': 2})
    monkeypatch.setattr(pipeline, '_fetch', lambda sessions, limiter, root, task, *a: (rows(task), {}))
    assert run(runtime, max_calls=1)['calls'] == 1


def test_capacity_requires_two_fresh_matching_full_batches(runtime):
    _, conn = runtime
    for seconds, fingerprint, age in ((20, pipeline.settings()['configuration_sha256'], 0),
                                     (40, pipeline.settings()['configuration_sha256'], 0),
                                     (.01, 'different-configuration', 0),
                                     (.01, pipeline.settings()['configuration_sha256'], 25)):
        conn.execute('INSERT INTO finmind_json_pipeline_samples '
                     '(dataset,requests,seconds,rows,nonempty_requests,configuration_sha256,observed_at_utc,cycle_wall_verified) VALUES (?,?,?,?,?,?,?,1)',
                     (US, 100, seconds, 39100, 100, fingerprint, (NOW-timedelta(hours=age)).isoformat()))
    result = pipeline.measured_rates(conn, US, NOW)
    assert result['samples'] == 2 and result['sampled_requests'] == 200
    assert result['rates']['central'] == pytest.approx(200*3600/60)
    assert result['rates']['slowest'] <= result['rates']['central'] <= result['rates']['fastest']


def test_measurement_includes_common_cycle_cost_and_only_excludes_measured_preemption(runtime, monkeypatch):
    _, conn = runtime
    config = pipeline.settings()
    monkeypatch.setattr(pipeline.time, 'monotonic', lambda: 200.)
    with pipeline.CycleCosts(conn, 100.):
        for _ in range(2):
            conn.execute('INSERT INTO finmind_json_pipeline_samples '
                         '(dataset,requests,seconds,rows,nonempty_requests,configuration_sha256,observed_at_utc) VALUES (?,?,?,?,?,?,?)',
                         (US, 100, 20, 39100, 100, config['configuration_sha256'], NOW.isoformat()))
    measured = pipeline.measured_rates(conn, US, NOW)
    assert measured['sampled_wall_seconds'] == 100
    assert measured['rates']['central'] == 200*3600/100
    with pipeline.CycleCosts(conn, 100.) as cycle:
        cycle.exclude_elapsed(120.)  # 80s of measured other-stage work.
        conn.execute('INSERT INTO finmind_json_pipeline_samples '
                     '(dataset,requests,seconds,rows,nonempty_requests,configuration_sha256,observed_at_utc) VALUES (?,?,?,?,?,?,?)',
                     (US, 100, 10, 39100, 100, config['configuration_sha256'], NOW.isoformat()))
    assert pipeline.measured_rates(conn, US, NOW)['sampled_wall_seconds'] == 120
    assert conn.execute('SELECT cycle_wall_seconds,excluded_work_seconds FROM finmind_json_pipeline_samples ORDER BY id DESC').fetchone() == (100, 80)
    with pipeline.CycleCosts(conn, 100.) as cycle:
        cycle.calibration_invalid = True
        conn.execute('INSERT INTO finmind_json_pipeline_samples '
                     '(dataset,requests,seconds,rows,nonempty_requests,configuration_sha256,observed_at_utc) VALUES (?,?,?,?,?,?,?)',
                     (US, 100, .01, 39100, 100, config['configuration_sha256'], NOW.isoformat()))
    assert pipeline.measured_rates(conn, US, NOW)['samples'] == 3


def test_cycle_quantum_is_part_of_capacity_fingerprint():
    production = pipeline.settings()
    # Amortize owner preparation over eight bounded batches. This does not
    # enlarge the response pool or defer each-dispatch release/quota checks.
    assert production['max_requests_per_cycle'] == 8 * production['max_batch_requests']
    assert pipeline.settings(max_requests_per_cycle=120)['configuration_sha256'] != production['configuration_sha256']
    assert pipeline.settings(max_requests_per_cycle=production['max_requests_per_cycle']) == production


def test_schema_migrates_old_measurements_without_touching_them(runtime):
    _, conn = runtime
    conn.execute('DROP TABLE finmind_json_pipeline_samples')
    conn.execute('CREATE TABLE finmind_json_pipeline_samples (id INTEGER PRIMARY KEY,dataset TEXT,requests INTEGER,seconds REAL,rows INTEGER,'
                 'nonempty_requests INTEGER,configuration_sha256 TEXT,observed_at_utc TEXT,fetch_validate_publish_seconds REAL,'
                 'cycle_wall_verified INTEGER DEFAULT 0)')
    assert pipeline.measured_rates(conn, US, NOW) is None
    pipeline._schema(conn)
    pipeline._schema(conn)
    assert 'cycle_started_at_utc' in {row[1] for row in conn.execute('PRAGMA table_info(finmind_json_pipeline_samples)')}


@pytest.mark.parametrize('key,value', [('download_workers', True), ('download_workers', 33),
                                     ('max_batch_requests', 0), ('max_batch_requests', 2401),
                                     ('max_buffered_response_bytes', 100)])
def test_config_invalid(tmp_path, key, value):
    path = tmp_path / 'config.json'
    path.write_text(json.dumps({**pipeline.settings(), key: value}))
    with pytest.raises(ValueError):
        pipeline.settings(path)


def test_cancelled_rate_wait_does_not_block_pool_shutdown(tmp_path):
    limiter = SharedRateLimiter(.18, name='test-json-cancellation', state_dir=tmp_path)
    limiter.defer(3600)
    stop = threading.Event()
    with ThreadPoolExecutor(1) as executor:
        future = executor.submit(limiter.wait, cancel_event=stop)
        deadline = time.monotonic() + 2
        while not limiter.pending_waiters() and time.monotonic() < deadline:
            time.sleep(.01)
        stop.set()
        with pytest.raises(RateLimitWaitCancelled):
            future.result(timeout=1)
    assert limiter.pending_waiters() == 0


def test_loop_cycles_reuse_one_limiter_and_verified_tier_changes(monkeypatch):
    from downloader import finmind_account
    monkeypatch.setattr(finmind_account, '_LIMITER', None)
    objects = []
    def create(interval, **kw):
        value = type('Limiter', (), {'interval_seconds': interval, 'name': kw['name']})()
        objects.append(value)
        return value
    monkeypatch.setattr(finmind_account, 'FinMindRateLimiter', create)
    for _ in range(1000):
        limiter = finmind_account.rate_limiter({'official_requests_per_hour': 20000})
    assert objects == [limiter]
    assert limiter.interval_seconds == .18 and limiter.name == 'finmind-v4-data'
    assert finmind_account.rate_limiter({'official_requests_per_hour': 600}) is limiter
    assert limiter.interval_seconds == 6
