from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
import fcntl
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from downloader import download_finmind_complement as complement


@pytest.mark.parametrize('priority_arrives',[False,True])
def test_local_conversion_precedes_automatic_us_minutes_and_reselects_new_finite_demand(
        tmp_path,monkeypatch,admitted_capacity,priority_arrives):
    now=datetime(2026,11,17,3,tzinfo=UTC);events=[]
    monkeypatch.setenv('FINMIND_TOKEN','test-only')
    monkeypatch.setattr(complement,'load_env_file',lambda *_a,**_kw:None)
    monkeypatch.setattr(complement,'_now',lambda:now)
    monkeypatch.setattr(complement,'verified_account',lambda *_a:{'tier':'Free','official_requests_per_hour':600})
    monkeypatch.setattr(complement,'rate_limiter',lambda *_a:object())
    monkeypatch.setattr(complement,'incremental_reservation',lambda *_a:{'reserve_requests':0})
    monkeypatch.setattr(complement,'backfill_budget',lambda *_a,**_kw:{'allowed':True,'remaining':100,'reserve':0})
    monkeypatch.setattr(complement,'_request',lambda *_a,**_kw:pytest.fail('unexpected live source call'))
    monkeypatch.setattr(complement,'_populate',lambda con,*_a,**_kw:complement._add_tasks(con,
        [('USStockPriceMinute','AAPL','2026-11-16','id_day',8)]))
    def storage(con):
        assert not con.in_transaction
        assert con.execute("SELECT count(*) FROM tasks WHERE state='inflight'").fetchone()[0]==0
        if any(event in {'USStockPriceMinute','TaiwanExchangeRate'} for event in events):
            events.append('storage_after_batch')
            return False
        events.append('storage')
        if priority_arrives:
            from downloader import provider_priority
            complement._add_tasks(con,[('TaiwanExchangeRate','USD','history','id_history',2)])
            provider_priority.ensure_schema(con)
            key=provider_priority.task_key({'dataset':'TaiwanExchangeRate','data_id':'USD','partition':'history'})
            con.execute('INSERT INTO provider_query_intents VALUES (?,?,?,?)',
                ('test',key,(now-timedelta(minutes=1)).isoformat(),(now+timedelta(hours=1)).isoformat()))
            con.commit()
        return priority_arrives or events.count('storage')<3
    def request(con,_downloads,_processors,_root,task,*_a,**_kw):
        events.append(task.dataset)
        with con:con.execute("UPDATE tasks SET state='complete' WHERE dataset=?",(task.dataset,))
        return {'calls':1,'last':None,'state':None,'failed_tasks':0,'accepted_requests':1}
    monkeypatch.setattr(complement.object_pipeline,'run_batch',request)
    result=complement.run_once(tmp_path,max_requests=1,capacity_sampler=admitted_capacity,local_storage_turn=storage)
    assert result['state']=='batch_complete'
    assert events==(['storage','TaiwanExchangeRate','storage_after_batch'] if priority_arrives else
                    ['storage','storage','storage','USStockPriceMinute','storage_after_batch'])


@pytest.mark.parametrize('pipeline',['json','object'])
def test_local_storage_runs_between_drained_batches_without_repeating_preparation(
        tmp_path,monkeypatch,admitted_capacity,pipeline):
    now=datetime(2026,10,17,8,tzinfo=UTC)
    prepared=[];batches=[];turns=[]
    monkeypatch.setenv('FINMIND_TOKEN','test-only')
    monkeypatch.setattr(complement,'load_env_file',lambda *_a,**_kw:None)
    monkeypatch.setattr(complement,'_now',lambda:now)
    monkeypatch.setattr(complement,'verified_account',lambda *_a:{'tier':'Free','official_requests_per_hour':600})
    monkeypatch.setattr(complement,'rate_limiter',lambda *_a:object())
    monkeypatch.setattr(complement,'incremental_reservation',lambda *_a:{'reserve_requests':0})
    monkeypatch.setattr(complement,'backfill_budget',lambda *_a,**_kw:{'allowed':True,'remaining':100,'reserve':0})
    monkeypatch.setattr(complement,'_request',lambda *_a,**_kw:pytest.fail('unexpected source call'))

    def populate(connection,*_a,**_kw):
        prepared.append(True)
        complement._add_tasks(connection,[('TaiwanExchangeRate','USD','history','id_history',5)])

    def batch(connection,*_a,**_kw):
        assert not connection.in_transaction
        batches.append(True)
        return {'calls':2,'last':None,'state':None,'failed_tasks':0,'accepted_requests':2}

    def storage(prepared_connection):
        assert len(batches)>len(turns)
        assert not prepared_connection.in_transaction
        with complement._db(tmp_path/'queue.sqlite3') as connection:
            assert connection.execute("SELECT count(*) FROM tasks WHERE state='inflight'").fetchone()[0]==0
            assert connection.execute('SELECT count(*) FROM tasks').fetchone()[0]==1
        turns.append(True)

    monkeypatch.setattr(complement,'_populate',populate)
    monkeypatch.setattr(complement.object_pipeline,'run_batch',batch if pipeline=='object' else lambda *_a,**_kw:None)
    monkeypatch.setattr(complement.json_pipeline,'run_batch',batch if pipeline=='json' else lambda *_a,**_kw:None)
    result=complement.run_once(tmp_path,max_requests=4,capacity_sampler=admitted_capacity,local_storage_turn=storage)
    assert result['state']=='batch_complete'
    assert len(prepared)==1 and len(batches)==len(turns)==2


def test_priority_release_seek_matches_legacy_order_and_is_read_only(tmp_path, monkeypatch):
    import random
    choose = complement.priority_zero_candidate
    now = datetime(2026, 11, 11, 11, tzinfo=UTC)
    rng = random.Random(1701)
    datasets = ('TaiwanStockKBar', 'USStockPriceMinute', 'TaiwanFuturesTick',
                complement.WIDE_INSTITUTIONAL, 'TaiwanStockTradingDailyReportSecIdAgg')
    with complement._db(tmp_path / 'queue.sqlite3') as conn:
        conn.execute('CREATE TABLE IF NOT EXISTS dispatch_cursor (priority INTEGER PRIMARY KEY,last_dataset TEXT NOT NULL)')
        rows = []
        for index in range(180):
            dataset = datasets[index % len(datasets)]
            state = rng.choice(('pending', 'failed', 'complete', 'observed_empty', 'inflight', 'invalid_request'))
            due = rng.choice((None, complement._iso(now - timedelta(minutes=1)),
                              complement._iso(now + timedelta(minutes=1))))
            rows.append((dataset, f'{index:04d}', '2026-11-10',
                         'derived' if dataset in (complement.WIDE_INSTITUTIONAL, 'TaiwanStockTradingDailyReportSecIdAgg') else 'id_day',
                         rng.choice((0, 0, 8)), state, due,
                         rng.choice((None, 'local_integrity:hash', 'LOCAL_INTEGRITY:hash', 'http_503'))))
        conn.executemany('INSERT INTO tasks (dataset,data_id,partition,kind,priority,state,next_attempt_at_utc,error_code) '
                         'VALUES (?,?,?,?,?,?,?,?)', rows)
        # A derived head is ready only when its exact parent is complete.
        for dataset, identifier, partition, kind, *_ in rows:
            if kind == 'derived' and int(identifier) % 3 == 0:
                parent = complement.LONG_INSTITUTIONAL if dataset == complement.WIDE_INSTITUTIONAL else 'TaiwanStockTradingDailyReport'
                conn.execute('INSERT OR IGNORE INTO tasks(dataset,data_id,partition,kind,priority,state) VALUES (?,?,?,?,?,?)',
                             (parent, identifier, 'history' if parent == complement.LONG_INSTITUTIONAL else partition,
                              'id_history', 8, 'complete'))
        conn.commit()
        for last in ('', 'TaiwanStockKBar', 'USStockPriceMinute', 'zzzz'):
            conn.execute('INSERT OR REPLACE INTO dispatch_cursor VALUES (0,?)', (last,))
            conn.commit()
            for scope in ({}, {'incremental_only': True}, {'background_only': True},
                          {'delegated': frozenset({'TaiwanStockKBar'})},
                          {'datasets': ('USStockPriceMinute',)}, {'datasets': ()}):
                before = conn.total_changes
                monkeypatch.setattr(complement, 'priority_zero_candidate', choose)
                actual = complement._next_task(conn, now, **scope)
                monkeypatch.setattr(complement, 'priority_zero_candidate', lambda *_a, **_k: None)
                assert actual == complement._next_task(conn, now, **scope)
                assert conn.total_changes == before


def test_priority_release_seek_skips_future_retries_and_keeps_negative_legacy_priorities(tmp_path):
    now = datetime(2026, 11, 11, 11, tzinfo=UTC)
    with complement._db(tmp_path / 'queue.sqlite3') as conn:
        complement._add_tasks(conn, [('USStockPriceMinute', str(i), '2026-11-10', 'id_day', 0) for i in range(5)])
        conn.execute("UPDATE tasks SET state='failed' WHERE data_id='0'")  # NULL retry was never admissible.
        conn.execute("UPDATE tasks SET next_attempt_at_utc=? WHERE data_id='1'", (complement._iso(now + timedelta(days=1)),))
        conn.execute("UPDATE tasks SET state='inflight' WHERE data_id='2'")
        conn.commit()
        assert complement._next_task(conn, now).data_id == '3'
        conn.execute("UPDATE tasks SET priority=-1 WHERE data_id='4'")
        conn.commit()
        assert complement._next_task(conn, now).data_id == '4'


def test_priority_release_seek_sorts_only_bounded_dataset_winners(tmp_path):
    from downloader.finmind_queue_indexes import PRIORITY_ZERO_INDEX
    with complement._db(tmp_path / 'queue.sqlite3') as conn:
        statements = []
        conn.set_trace_callback(statements.append)
        complement._add_tasks(conn, [('USStockPriceMinute', 'AAPL', '2026-11-10', 'id_day', 0)])
        conn.commit()
        assert complement._next_task(conn, datetime(2026, 11, 11, 11, tzinfo=UTC)).data_id == 'AAPL'
        sql = next(s for s in reversed(statements) if f'FROM tasks INDEXED BY {PRIORITY_ZERO_INDEX}' in s)
        plan = [r[3] for r in conn.execute('EXPLAIN QUERY PLAN ' + sql)]
        assert any(f'USING COVERING INDEX {PRIORITY_ZERO_INDEX}' in p for p in plan)
        # The one final catalog sort is bounded by dataset count. No pending
        # task sort occurs inside any of the six ordered scalar seeks.
        assert sum('TEMP B-TREE' in p for p in plan) == 1
        assert not any(p.startswith('SCAN tasks') for p in plan)


@pytest.fixture
def admitted_capacity(tmp_path):
    """Keep scheduling tests independent of the machine's real disk headroom."""
    from types import SimpleNamespace
    return SimpleNamespace(root=tmp_path.absolute(),
                           initial_sample=lambda: {'state': 'admitted'},
                           sample=lambda: {'state': 'admitted'})


def test_physical_capacity_pause_preserves_source_counts_without_credentials(tmp_path, monkeypatch):
    from types import SimpleNamespace
    previous = {'state': 'batch_complete', 'observed_at_utc': '2026-01-01T00:00:00+00:00',
                'series': {'test': {'rows': 123}}, 'last_task': {'dataset': 'test'}}
    (tmp_path / 'status.json').write_text(json.dumps(previous))
    admission = {'state': 'deferred', 'reason': 'physical_backing_reserve'}
    sampler = SimpleNamespace(root=tmp_path.absolute(), initial_sample=lambda: admission)
    monkeypatch.setattr(complement, 'load_env_file', lambda *_a, **_k: pytest.fail('credential read'))
    result = complement.run_once(tmp_path, capacity_sampler=sampler)
    assert result['state'] == 'disk_guard' and result['capacity_admission'] == admission
    assert result['dispatch_contract_version'] == complement.DISPATCH_CONTRACT_VERSION
    assert result['series'] == previous['series'] and result['last_task'] == previous['last_task']
    assert result['source_status_observed_at_utc'] == previous['observed_at_utc']


def test_physical_capacity_sampler_cannot_be_shared_with_a_different_root(tmp_path):
    from types import SimpleNamespace
    with pytest.raises(ValueError, match='different workspace'):
        complement.run_once(tmp_path / 'source', capacity_sampler=SimpleNamespace(root=tmp_path / 'other'))


def test_capacity_wait_rechecks_each_minute_and_reuses_sampler(tmp_path, monkeypatch):
    from types import SimpleNamespace
    sampler = SimpleNamespace(root=tmp_path.absolute())
    monkeypatch.setattr(complement, 'AcquisitionCapacitySampler', lambda _root: sampler)
    seen, delays = [], []
    def cycle(_root, **kwargs):
        seen.append(kwargs['capacity_sampler'])
        if len(seen) == 3:
            raise KeyboardInterrupt
        return {'state': 'disk_guard'}
    monkeypatch.setattr(complement, 'run_once', cycle)
    monkeypatch.setattr(complement, 'wait_for_next_cycle', lambda _r, _s, delay, **_k: delays.append(delay))
    assert complement.main(['--root', str(tmp_path), '--loop']) == 130
    assert seen == [sampler, sampler, sampler] and delays == [60, 60]


def test_capacity_wait_resumes_promptly_after_the_inflight_probe(tmp_path, monkeypatch):
    from types import SimpleNamespace
    waits = []
    sampler = SimpleNamespace(root=tmp_path.absolute(), wait_for_refresh=lambda **kw: (
        waits.append(kw['timeout_seconds']) or {'state': 'admitted'}))
    monkeypatch.setattr(complement, 'AcquisitionCapacitySampler', lambda _root: sampler)
    calls, delays = [], []

    def cycle(_root, **_kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise KeyboardInterrupt
        return {'state': 'disk_guard', 'capacity_admission': {
            'state': 'deferred', 'reason': 'physical_backing_headroom_unconfirmed',
            'probe_inflight': True,
        }}

    monkeypatch.setattr(complement, 'run_once', cycle)
    monkeypatch.setattr(complement, 'wait_for_next_cycle', lambda _r, _s, delay, **_k: delays.append(delay))
    assert complement.main(['--root', str(tmp_path), '--loop']) == 130
    assert waits == [29] and delays == [0]


def test_background_startup_keeps_summary_clock_and_does_not_scan(tmp_path, monkeypatch):
    previous = {'state': 'batch_complete', 'observed_at_utc': '2026-11-08T01:02:03+00:00',
                'series': {'Example': {'rows': 42}},
                'last_task': {'dataset': 'Example', 'rows': 7}}
    (tmp_path / 'status.json').write_text(json.dumps(previous))
    monkeypatch.setattr(complement, 'task_status_aggregates',
                        lambda *_a, **_k: pytest.fail('global aggregate on startup'))
    status = complement._carried_status(tmp_path, state='running',
                                        scope='background_pre_dispatch')
    assert status['state'] == 'running'
    assert status['status_scope'] == 'background_pre_dispatch'
    assert status['status_aggregate_state'] == 'carried_previous_snapshot'
    assert status['source_status_observed_at_utc'] == previous['observed_at_utc']
    assert status['series'] == previous['series'] and status['last_task'] == previous['last_task']


def test_background_capacity_wait_never_overrides_a_real_reserve():
    from types import SimpleNamespace
    calls = []
    sampler = SimpleNamespace(wait_for_refresh=lambda **kw: (
        calls.append(kw['timeout_seconds']) or {'state': 'admitted'}))
    assert complement._background_transient_capacity(sampler, {
        'state': 'deferred', 'reason': 'physical_backing_reserve', 'probe_inflight': True,
    }) is None
    assert calls == []
    assert complement._background_transient_capacity(sampler, {
        'state': 'deferred', 'reason': 'capacity_sample_expired', 'probe_inflight': True,
    }) == {'state': 'admitted'}
    assert calls == [29]


def test_slow_capacity_probe_keeps_prepared_owner_without_reseeding(tmp_path, monkeypatch):
    from types import SimpleNamespace
    now = datetime(2026, 10, 7, 4, tzinfo=UTC)
    pending = {'state': 'deferred', 'reason': 'capacity_sample_expired', 'probe_inflight': True}
    values = iter((pending, pending, {'state': 'admitted'}))
    populated, waits, requests = [], [], []
    sampler = SimpleNamespace(root=tmp_path.absolute(), initial_sample=lambda: {'state': 'admitted'},
        sample=lambda: next(values, {'state': 'admitted'}),
        wait_for_refresh=lambda **kw: waits.append(kw) or pending)
    def populate(connection, root, **kwargs):
        populated.append(1)
        complement._add_tasks(connection, [('TaiwanExchangeRate', 'USD', 'history', 'id_history', 1)])
    account = {'tier': 'SponsorPro', 'official_requests_per_hour': 20000,
               'observed_at_utc': now.isoformat(), 'provider_used_in_hour': 0}
    monkeypatch.setenv('FINMIND_TOKEN', 'test-only')
    monkeypatch.setattr(complement, 'load_env_file', lambda *_a, **_kw: None)
    monkeypatch.setattr(complement, '_now', lambda: now)
    monkeypatch.setattr(complement, '_populate', populate)
    monkeypatch.setattr(complement, 'verified_account', lambda *_a: account)
    monkeypatch.setattr(complement, 'refresh_dispatch_account', lambda *_a: account)
    monkeypatch.setattr(complement, 'backfill_budget', lambda *_a, **_kw: {'allowed': True, 'remaining': 100, 'reserve': 2})
    monkeypatch.setattr(complement, 'incremental_reservation', lambda *_a: {'reserve_requests': 0})
    monkeypatch.setattr(complement.json_pipeline, 'run_batch', lambda *_a, **_kw: None)
    monkeypatch.setattr(complement, '_request_independent',
                        lambda *_a, **_kw: (requests.append(1) or [], {}))
    result = complement.run_once(tmp_path, max_requests=1, keep_prepared_on_priority_wait=True,
                                 capacity_sampler=sampler)
    assert result['state'] == 'batch_complete'
    assert len(populated) == len(requests) == 1 and len(waits) == 2
    assert not complement._capacity_probe_pending({'state': 'deferred', 'reason': 'physical_backing_reserve',
                                                  'probe_inflight': True})


def test_entitlement_reconciliation_seeks_only_denied_keys(tmp_path):
    with complement._db(tmp_path / 'queue.sqlite3') as conn:
        complement._add_tasks(conn, [('USStockPriceMinute', str(i), '2020-01-02', 'id_day', 8)
                                    for i in range(1000)])
        conn.execute("UPDATE tasks SET state='complete'")
        complement._add_tasks(conn, [('TaiwanExchangeRate', 'USD', 'history', 'id_history', 1)])
        conn.execute("UPDATE tasks SET state='not_entitled' WHERE data_id='USD'")
        query = "SELECT DISTINCT dataset FROM tasks WHERE state='not_entitled' AND kind!='year'"
        assert conn.execute(query).fetchall() == [('TaiwanExchangeRate',)]
        plan = ' '.join(row[3] for row in conn.execute('EXPLAIN QUERY PLAN ' + query))
        assert 'idx_finmind_denied_dataset' in plan and 'eta_work_covering' not in plan


def test_conversion_failure_preserves_prior_data_and_private_lossless_witness(tmp_path):
    now = datetime(2026, 10, 7, tzinfo=UTC)
    task = complement.Task('USStockPriceMinute', 'AAPL', '2026-10-06', 'id_day', 8, 'pending')
    original = complement._store(tmp_path, task,
        [{'date': '2026-10-06 13:31:00', 'stock_id': 'AAPL', 'close': 1.25}], now)
    receipt_path = tmp_path / original['receipt_path']
    before = receipt_path.read_bytes()
    incoming = [{'date': '2026-10-06 13:31:00', 'stock_id': 'AAPL', 'close': 1.25},
                {'date': '2026-10-06 13:32:00', 'stock_id': 'AAPL', 'close': 'n/a'}]
    with pytest.raises(complement.SourceError) as raised:
        complement._store(tmp_path, task, incoming, now + timedelta(minutes=1))
    error = raised.value
    assert error.code == 'source_field_type_conflict'
    diagnostic = error.local_diagnostic
    capture = tmp_path / diagnostic['capture_path']
    decoded = pa.decompress(capture.read_bytes(), decompressed_size=diagnostic['decoded_bytes'],
                            codec='zstd').to_pybytes()
    assert json.loads(decoded) == incoming
    assert capture.stat().st_mode & 0o077 == 0
    assert diagnostic['field_types']['close'] == {'float': 1, 'str': 1}
    assert 'n/a' not in json.dumps(diagnostic)
    assert receipt_path.read_bytes() == before


def test_pipeline_capacity_recheck_resumes_only_after_both_reserves_are_proven(tmp_path, monkeypatch):
    from types import SimpleNamespace
    free = [complement.MIN_FREE_BYTES + 1]
    monkeypatch.setattr(complement.shutil, 'disk_usage', lambda _: SimpleNamespace(free=free[0]))
    calls = []
    sampler = SimpleNamespace(sample=lambda: {'state': 'deferred', 'reason': 'capacity_sample_expired',
                                               'probe_inflight': True},
                              wait_for_refresh=lambda **kw: calls.append(kw) or {'state': 'admitted'})
    assert complement._pipeline_capacity_recheck(tmp_path, sampler)['state'] == 'admitted'
    assert calls == [{'timeout_seconds': 29}]
    free[0] = complement.MIN_FREE_BYTES - 1
    assert complement._pipeline_capacity_recheck(tmp_path, sampler)['reason'] == 'filesystem_reserve'
    assert len(calls) == 1
    free[0] = complement.MIN_FREE_BYTES + 1
    sampler.sample = lambda: {'state': 'deferred', 'reason': 'physical_backing_reserve', 'probe_inflight': True}
    assert complement._pipeline_capacity_recheck(tmp_path, sampler)['reason'] == 'physical_backing_reserve'
    assert len(calls) == 1


def test_exact_key_cli_holds_shared_worker_lock(tmp_path: Path, monkeypatch) -> None:
    calls = []

    def run(root, **kwargs):
        with (root / "worker.lock").open("a+") as competing:
            with pytest.raises(BlockingIOError):
                fcntl.flock(competing.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        calls.append(kwargs)
        return {"state": "current_queue"}

    monkeypatch.setattr(complement, "run_once", run)
    assert complement.main(["--root", str(tmp_path), "--max-requests", "2", "--task-key",
                            "TaiwanFuturesKBar", "CR1", "2012-08-22"]) == 0
    assert calls == [{"max_requests": 2, "datasets": None,
                      "required_keys": (("TaiwanFuturesKBar", "CR1", "2012-08-22"),)}]


def test_cli_default_quantum_uses_the_same_fingerprinted_configuration(tmp_path, monkeypatch):
    from downloader import finmind_json_pipeline
    calls = []
    monkeypatch.setattr(complement, 'run_once', lambda root, **kw: calls.append(kw) or {'state': 'current_queue'})
    monkeypatch.setattr(complement.object_pipeline, 'initialize_cpu', lambda threads: None)
    assert complement.main(['--root', str(tmp_path)]) == 0
    assert calls[0]['max_requests'] == finmind_json_pipeline.settings()['max_requests_per_cycle']


def test_exact_key_cli_rejects_competing_owner_before_provider_call(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(complement, "run_once", lambda *a, **k: pytest.fail("competing provider call"))
    with (tmp_path / "worker.lock").open("a+") as active:
        fcntl.flock(active.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert complement.main(["--root", str(tmp_path), "--task-key", "TaiwanFuturesKBar",
                                "CJ1", "2015-08-13"]) == 2


@pytest.mark.parametrize("extra", [["--loop"], ["--retry-blocked"], ["--dataset", "TaiwanFuturesKBar"]])
def test_exact_key_cli_cannot_expand_finite_scope(tmp_path: Path, monkeypatch, extra) -> None:
    monkeypatch.setattr(complement, "run_once", lambda *a, **k: pytest.fail("invalid finite scope"))
    with pytest.raises(SystemExit) as error:
        complement.main(["--root", str(tmp_path), "--task-key", "TaiwanFuturesKBar", "CR1",
                         "2012-08-22", *extra])
    assert error.value.code == 2


def test_complement_catalog_includes_all_sponsor_per_id_sources_and_news() -> None:
    assert len(complement.ALL_DATASETS) == 71
    assert len(set(complement.ALL_DATASETS)) == 71
    assert "TaiwanStockNews" in complement.ALL_DATASETS
    assert "TaiwanStockPriceTick" in complement.ALL_DATASETS
    assert "TaiwanStockKBar" in complement.ALL_DATASETS
    assert complement.supplemental.SOURCES['TaiwanStockPriceTick'].priority > complement.supplemental.SOURCES['TaiwanStockKBar'].priority


def test_live_sponsor_delegates_duplicate_finmind_tasks_and_stale_state_falls_back(tmp_path: Path) -> None:
    now = datetime(2026, 9, 26, tzinfo=UTC)
    root = tmp_path / "data_finmind" / "complement"
    sponsor = root.parent / "sponsor"
    sponsor.mkdir(parents=True)
    (sponsor / "status.json").write_text(json.dumps({
        "tier": "Sponsor", "state": "running", "observed_at_utc": now.isoformat(),
        "series": {"TaiwanStockPrice": {"target": 100, "blocked": 0}},
    }))
    with complement._db(root / "queue.sqlite3") as connection:
        complement._add_tasks(connection, [
            ("TaiwanStockPrice", "2330", "history", "id_history", 1),
            ("TaiwanExchangeRate", "USD", "history", "id_history", 2),
        ])
        delegated = complement._sponsor_delegated(root, now)
        assert delegated == frozenset({"TaiwanStockPrice"})
        assert complement._next_task(connection, now, delegated=delegated).dataset == "TaiwanExchangeRate"
        assert not complement._sponsor_delegated(root, now + timedelta(minutes=16))
        assert complement._next_task(connection, now + timedelta(minutes=16)).dataset == "TaiwanStockPrice"


def test_queue_has_all_reference_and_historical_ranges(tmp_path: Path) -> None:
    with complement._db(tmp_path / "queue.sqlite3") as connection:
        complement._populate(connection, tmp_path, today=date(2026, 9, 25))
        count = connection.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]
        # Newly proven market-wide SpreadTick does not require a master ID,
        # and is still a bounded day queue, not one full-history request.
        market_tick_days = connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanFuturesSpreadTick' AND data_id=''"
        ).fetchone()[0]
        assert 0 < market_tick_days <= complement.supplemental.WORKING_SET
        news_days = (date(2026, 9, 25) - complement.news.SEARCH_FLOOR).days + 1
        fee_days = connection.execute("SELECT count(*) FROM tasks WHERE "
            "dataset='TaiwanStockDayTradingBorrowingFeeRate' AND kind='id_day' AND data_id=''").fetchone()[0]
        assert 0 < fee_days <= complement.supplemental.WORKING_SET
        assert count == (news_days + len(complement.SNAPSHOTS) - len(complement.DERIVATIVE_SNAPSHOTS) + sum(2026 - first + 1 for first in complement.GLOBAL_START_YEAR.values())
                         + sum(len(ids) for ids in complement.FIXED_ID_HISTORY.values())
                         + len(complement.CURRENCIES) + len(complement.supplemental.MARKET_HISTORY_DATASETS)
                         + market_tick_days + fee_days)
        assert connection.execute("SELECT count(*) FROM tasks WHERE "
                                  "dataset='TaiwanStockDayTradingBorrowingFeeRate' "
                                  "AND data_id='' AND kind='id_history'").fetchone()[0] == 0
        assert connection.execute("SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanStockNews'").fetchone()[0] == news_days
        assert connection.execute("SELECT priority FROM tasks WHERE dataset='GoldPrice' AND partition='1900'").fetchone()[0] == 3
        assert connection.execute("SELECT priority FROM tasks WHERE dataset='GoldPrice' AND partition='2014'").fetchone()[0] == 1
        assert connection.execute("SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanExchangeRate' AND data_id=''").fetchone()[0] == 0
        assert connection.execute("SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanExchangeRate'").fetchone()[0] == 19
        assert complement._next_task(connection, datetime(2026, 9, 25, tzinfo=UTC)) is not None


@pytest.mark.parametrize("state,age", [("incremental_reserve", 10), ("waiting_necessary_acquisition", 10),
                                       ("rate_limited", 31), ("ip_banned", 31)])
def test_shared_account_wait_does_not_duplicate_sponsor_work(tmp_path: Path, state: str, age: int) -> None:
    now = datetime(2026, 9, 26, tzinfo=UTC)
    root = tmp_path / "complement"
    path = tmp_path / "sponsor" / "status.json"
    path.parent.mkdir()
    path.write_text(json.dumps({
        "tier": "Sponsor", "state": state,
        "observed_at_utc": (now - timedelta(minutes=age)).isoformat(),
        "series": {"TaiwanStockPrice": {"target": 100, "blocked": 0}},
    }))
    assert complement._sponsor_delegated(root, now) == frozenset({"TaiwanStockPrice"})
    assert not complement._sponsor_delegated(root, now + timedelta(minutes=36))


def test_background_reserve_keeps_incremental_and_zero_api_derivation(tmp_path: Path) -> None:
    now = datetime(2026, 9, 26, tzinfo=UTC)
    with complement._db(tmp_path / "queue.sqlite3") as connection:
        complement._add_tasks(connection, [
            ("Historical", "2330", "history", "id_history", 1),
            ("Incremental", "", "2026", "year", 0),
            (complement.LONG_INSTITUTIONAL, "2330", "history", "id_history", 1),
            (complement.WIDE_INSTITUTIONAL, "2330", "history", "derived", 3),
        ])
        assert complement._next_task(connection, now, incremental_only=True).dataset == "Incremental"
        connection.execute("UPDATE tasks SET state='complete' WHERE dataset IN (?,?)",
                           ("Incremental", complement.LONG_INSTITUTIONAL))
        assert complement._next_task(connection, now, incremental_only=True).kind == "derived"


def test_due_repair_precedes_pending_in_same_lane_without_bypassing_cooldown(tmp_path: Path) -> None:
    now = datetime(2026, 10, 2, tzinfo=UTC)
    with complement._db(tmp_path / "queue.sqlite3") as connection:
        complement._add_tasks(connection, [
            ("TaiwanStockNews", "", "1900-01-01", "market_day", 6),
            ("TaiwanStockNews", "", "2013-05-03", "market_day", 6),
            ("TaiwanStockNews", "", "2026-10-02", "market_day", 0),
        ])
        connection.execute(
            "UPDATE tasks SET state='failed',next_attempt_at_utc=? WHERE partition='2013-05-03'",
            ((now + timedelta(minutes=15)).isoformat(),),
        )
        assert complement._next_task(connection, now).partition == "2026-10-02"
        assert complement._next_task(connection, now, background_only=True).partition == "1900-01-01"
        eligible = now + timedelta(minutes=16)
        assert complement._next_task(connection, eligible).partition == "2026-10-02"
        assert complement._next_task(connection, eligible, background_only=True).partition == "2013-05-03"
        assert complement._next_task(connection, eligible, incremental_only=True).partition == "2026-10-02"
        assert complement._next_task(connection, eligible,
                                     delegated=frozenset({"TaiwanStockNews"})) is None
        connection.execute("UPDATE tasks SET state='not_entitled' WHERE partition='2013-05-03'")
        assert complement._next_task(connection, eligible, background_only=True).partition == "1900-01-01"


@pytest.mark.parametrize('state',['complete','observed_empty','inflight','blocked','unsupported'])
def test_finite_accounting_keys_never_reopen_terminal_or_running_tasks(tmp_path,state):
    now=datetime(2026,10,1,tzinfo=UTC)
    key=('TaiwanFuturesKBar','CR1','2012-08-22')
    with complement._db(tmp_path/'queue.sqlite3') as connection:
        complement._add_tasks(connection,[(*key,'day',8),
            ('TaiwanFuturesKBar','TX','2026-09-30','day',8)])
        connection.execute('UPDATE tasks SET state=? WHERE data_id=?',(state,'CR1'))
        before=list(connection.execute('SELECT * FROM tasks ORDER BY data_id'))
        assert complement._next_task(connection,now,required_keys=(key,)) is None
        assert list(connection.execute('SELECT * FROM tasks ORDER BY data_id'))==before


def test_finite_accounting_keys_keep_quota_cooldown_and_owner_boundaries(tmp_path):
    now=datetime(2026,10,1,tzinfo=UTC)
    key=('TaiwanFuturesKBar','CR1','2012-08-22')
    with complement._db(tmp_path/'queue.sqlite3') as connection:
        complement._add_tasks(connection,[(*key,'day',8)])
        assert complement._next_task(connection,now,required_keys=(key,)).data_id=='CR1'
        assert complement._next_task(connection,now,required_keys=(key,),incremental_only=True) is None
        assert complement._next_task(connection,now,required_keys=(key,),delegated=frozenset({key[0]})) is None
        connection.execute('UPDATE tasks SET state=?,next_attempt_at_utc=?',
            ('failed',(now+timedelta(hours=1)).isoformat()))
        assert complement._next_task(connection,now,required_keys=(key,)) is None
        assert complement._next_task(connection,now+timedelta(hours=2),required_keys=(key,)) is not None


def test_finite_accounting_keys_validate_scope_before_loading_credentials(tmp_path):
    for keys in [(),(('not-a-provider-dataset','CR1','2012-08-22'),),
                 tuple(('TaiwanFuturesKBar',str(i),'2012-08-22') for i in range(65))]:
        with pytest.raises(ValueError,match='registered finite task keys'):
            complement.run_once(tmp_path,required_keys=keys)


def test_completed_bounded_batch_writes_status_before_closing_connection(tmp_path, monkeypatch, admitted_capacity) -> None:
    from types import SimpleNamespace

    now = datetime(2026, 9, 27, 8, tzinfo=UTC)
    monkeypatch.setenv("FINMIND_TOKEN", "test-only")
    monkeypatch.setattr(complement, "load_env_file", lambda *_a, **_kw: None)
    monkeypatch.setattr(complement, "_now", lambda: now)
    monkeypatch.setattr(complement, "verified_account", lambda *_a: {"tier": "Free", "official_requests_per_hour": 600})
    monkeypatch.setattr(complement, "rate_limiter", lambda *_a: object())
    monkeypatch.setattr(complement, "backfill_budget", lambda *_a, **_kw: {"allowed": True})
    monkeypatch.setattr(complement, "incremental_reservation", lambda *_a: {'reserve_requests': 0})
    monkeypatch.setattr(complement.shutil, "disk_usage", lambda *_a: SimpleNamespace(free=10**12))
    monkeypatch.setattr(complement, "_populate", lambda conn, *_a, **_kw: complement._add_tasks(
        conn, [("TaiwanStockInfo", "", "latest", "snapshot", 0)],
    ))
    monkeypatch.setattr(complement, "_request", lambda *_a, **_kw: [{"stock_id": "2330", "date": "2026-09-24"}])
    result = complement.run_once(tmp_path, max_requests=1, capacity_sampler=admitted_capacity)
    assert result["state"] == "batch_complete"
    assert result["series"]["TaiwanStockInfo"]["complete"] == 1


@pytest.mark.parametrize("keep_prepared,verified,remaining", [(True, True, 100), (False, True, 100),
                                                          (True, False, 100), (True, True, 0)])
def test_short_cross_lane_preemption_reuses_prepared_owner_without_reseeding(
        tmp_path, monkeypatch, admitted_capacity, keep_prepared, verified, remaining):
    from types import SimpleNamespace
    from downloader import finmind_integrity

    now = datetime(2026, 10, 17, 8, tzinfo=UTC)
    monkeypatch.setenv("FINMIND_TOKEN", "test-only")
    monkeypatch.setattr(complement, "load_env_file", lambda *_a, **_kw: None)
    monkeypatch.setattr(complement, "_now", lambda: now)
    monkeypatch.setattr(complement, "verified_account", lambda *_a: {"tier": "Free", "official_requests_per_hour": 600})
    monkeypatch.setattr(complement, "rate_limiter", lambda *_a: object())
    monkeypatch.setattr(complement.shutil, "disk_usage", lambda *_a: SimpleNamespace(free=10**12))
    ready, prepared, audited, fetched, waits = [True], [], [], [], []

    def populate(conn, *_a, **_kw):
        prepared.append(id(conn))
        complement._add_tasks(conn, [("TaiwanStockDelisting", "", "2025", "year", 4)])

    monkeypatch.setattr(complement, "_populate", populate)
    monkeypatch.setattr(finmind_integrity, "audit_completed_batch", lambda conn, *_a: audited.append(id(conn)))
    monkeypatch.setattr(complement, "incremental_reservation", lambda *_a: {"reserve_requests": int(ready[0])})
    monkeypatch.setattr(complement, "backfill_budget", lambda *_a, **_kw: {
        "allowed": not ready[0], "priority_wait": ready[0], "schedule_verified": verified,
        "remaining": remaining, "reserve": int(ready[0])})
    monkeypatch.setattr(complement, "_claim_bulk_years", lambda *_a, **_kw: None)

    def request(*_a, **_kw):
        assert not ready[0]  # No historical API call while a release owns priority.
        fetched.append(True)
        return [{"date": "2025-07-01", "stock_id": "1234"}]

    monkeypatch.setattr(complement, "_request", request)

    def wait(root, status, seconds, **kw):
        assert not fetched and status["active_task"] is None
        assert seconds == 60 and kw["wake_if"]() is False
        waits.append(status["state"])
        ready[0] = False

    monkeypatch.setattr(complement, "wait_for_next_cycle", wait)
    result = complement.run_once(tmp_path, max_requests=1, keep_prepared_on_priority_wait=keep_prepared,
                                 capacity_sampler=admitted_capacity)
    should_reuse = keep_prepared and verified and remaining > 1
    assert result["state"] == ("batch_complete" if should_reuse else "incremental_reserve")
    assert len(fetched) == len(waits) == int(should_reuse)
    assert len(prepared) == len(audited) == 1 and prepared == audited


def test_finite_key_run_fetches_only_selected_year_and_preserves_neighbour(tmp_path, monkeypatch, admitted_capacity) -> None:
    from types import SimpleNamespace
    from downloader import finmind_integrity

    now=datetime(2026,9,27,8,tzinfo=UTC)
    monkeypatch.setenv('FINMIND_TOKEN','test-only')
    monkeypatch.setattr(complement,'load_env_file',lambda *_a,**_k:None)
    monkeypatch.setattr(complement,'_now',lambda:now)
    monkeypatch.setattr(complement,'verified_account',lambda *_a:{'tier':'Free','official_requests_per_hour':600})
    monkeypatch.setattr(complement,'rate_limiter',lambda *_a:object())
    monkeypatch.setattr(complement,'backfill_budget',lambda *_a,**_k:{'allowed':True,'remaining':2})
    monkeypatch.setattr(complement,'incremental_reservation',lambda *_a:{'reserve_requests':0})
    monkeypatch.setattr(complement.shutil,'disk_usage',lambda *_a:SimpleNamespace(free=10**12))
    monkeypatch.setattr(complement,'_populate',lambda *_a,**_k:pytest.fail('unrelated queue population'))
    monkeypatch.setattr(complement,'_claim_bulk_years',lambda *_a,**_k:pytest.fail('widened year claim'))
    monkeypatch.setattr(complement,'_status',lambda *_a,**_k:pytest.fail('global status blocks finite request'))
    monkeypatch.setattr(finmind_integrity,'audit_completed_batch',lambda *_a,**_k:pytest.fail('unrelated receipt audit'))
    previous = {'observed_at_utc': '2026-09-26T08:00:00+00:00',
                'series': {'TaiwanStockDelisting': {'target': 2, 'complete': 0}},
                'delegated_to_sponsor': ['TaiwanStockNews'], 'next_task': {'dataset': 'old'}}
    (tmp_path/'status.json').write_text(json.dumps(previous))
    key=('TaiwanStockDelisting','','2025')
    with complement._db(tmp_path/'queue.sqlite3') as connection:
        complement._add_tasks(connection,[(*key,'year',4),('TaiwanStockDelisting','','2024','year',4)])
    requested=[]
    def request(_session,_limiter,_root,task,_token,**kwargs):
        requested.append((task.dataset,task.data_id,task.partition))
        assert not kwargs.get('full_history',False)
        return [{'date':'2025-07-01','stock_id':'1234'}]
    monkeypatch.setattr(complement,'_request',request)
    result=complement.run_once(tmp_path,max_requests=1,required_keys=(key,),capacity_sampler=admitted_capacity)
    assert result['state']=='batch_complete' and requested==[key]
    assert result['series']==previous['series']
    assert result['source_status_observed_at_utc']==previous['observed_at_utc']
    assert result['status_aggregate_state']=='carried_previous_snapshot'
    assert result['delegated_to_sponsor']==previous['delegated_to_sponsor']
    assert result['current_delegated_to_sponsor']==[] and result['next_task'] is None
    assert json.loads((tmp_path/'status.json').read_text())['last_task']['partition']=='2025'
    with complement._db(tmp_path/'queue.sqlite3') as connection:
        assert connection.execute("SELECT state FROM tasks WHERE partition='2025'").fetchone()[0]=='complete'
        assert connection.execute("SELECT state FROM tasks WHERE partition='2024'").fetchone()[0]=='pending'


def test_finite_key_without_ready_task_does_not_scan_other_history(tmp_path, monkeypatch, admitted_capacity) -> None:
    from types import SimpleNamespace

    monkeypatch.setenv('FINMIND_TOKEN', 'test-only')
    monkeypatch.setattr(complement, 'load_env_file', lambda *_a, **_k: None)
    monkeypatch.setattr(complement, '_now', lambda: datetime(2026, 9, 27, 8, tzinfo=UTC))
    monkeypatch.setattr(complement, 'verified_account', lambda *_a: {'tier': 'Free', 'official_requests_per_hour': 600})
    monkeypatch.setattr(complement, 'rate_limiter', lambda *_a: object())
    monkeypatch.setattr(complement, 'backfill_budget', lambda *_a, **_k: {'allowed': True, 'remaining': 2})
    monkeypatch.setattr(complement, 'incremental_reservation', lambda *_a: {'reserve_requests': 0})
    monkeypatch.setattr(complement.shutil, 'disk_usage', lambda *_a: SimpleNamespace(free=10**12))
    monkeypatch.setattr(complement, '_status', lambda *_a, **_k: pytest.fail('global status scan'))
    monkeypatch.setattr(complement, 'first_unfinished_dataset', lambda *_a, **_k: pytest.fail('unrelated history scan'))
    monkeypatch.setattr(complement.supplemental, 'frontier_status', lambda *_a, **_k: pytest.fail('frontier scan'))
    result = complement.run_once(tmp_path, max_requests=1,
        required_keys=(('TaiwanStockDelisting', '', '2025'),), capacity_sampler=admitted_capacity)
    assert result['state'] == 'current_queue'
    assert result['status_aggregate_state'] == 'unavailable'
    assert result['source_status_observed_at_utc'] is None


def test_finite_stream_failure_is_recorded_and_preserves_stream_retry(tmp_path, monkeypatch, admitted_capacity) -> None:
    from types import SimpleNamespace
    from downloader import finmind_option_stream as streaming

    now = datetime(2026, 9, 27, 8, tzinfo=UTC)
    monkeypatch.setenv('FINMIND_TOKEN', 'test-only')
    monkeypatch.setattr(complement, 'load_env_file', lambda *_a, **_k: None)
    monkeypatch.setattr(complement, '_now', lambda: now)
    monkeypatch.setattr(complement, 'verified_account', lambda *_a: {'tier': 'Free', 'official_requests_per_hour': 600})
    monkeypatch.setattr(complement, 'rate_limiter', lambda *_a: object())
    monkeypatch.setattr(complement, 'backfill_budget', lambda *_a, **_k: {'allowed': True, 'remaining': 2})
    monkeypatch.setattr(complement, 'incremental_reservation', lambda *_a: {'reserve_requests': 0})
    monkeypatch.setattr(complement.shutil, 'disk_usage', lambda *_a: SimpleNamespace(free=10**12))
    monkeypatch.setattr(complement.object_pipeline, 'run_batch', lambda *_a, **_k: None)
    monkeypatch.setattr(complement.json_pipeline, 'run_batch', lambda *_a, **_k: None)
    monkeypatch.setattr(streaming, 'fetch', lambda *_a, **_k: (_ for _ in ()).throw(
        streaming.SourceError('object_disk_guard', retry_after=300)))
    key = ('TaiwanOptionTick', 'TXO', '2026-09-24')
    with complement._db(tmp_path/'queue.sqlite3') as conn:
        complement._add_tasks(conn, [(*key, 'id_day', 0)])
        conn.execute("UPDATE tasks SET state='failed',error_code='response_size_limit' WHERE dataset=? AND data_id=? AND partition=?", key)
        conn.commit()
    result = complement.run_once(tmp_path, max_requests=1, required_keys=(key,), capacity_sampler=admitted_capacity)
    assert result['last_task']['status'] == 'failed'
    assert result['last_task']['error_code'] == 'object_disk_guard'
    with complement._db(tmp_path/'queue.sqlite3') as conn:
        state, error = conn.execute('SELECT state,error_code FROM tasks WHERE dataset=? AND data_id=? AND partition=?', key).fetchone()
        assert (state, error) == ('failed', 'object_disk_guard')
        assert streaming.requires_stream(conn, complement.Task(*key, 'id_day', 0, state), error, now)


def test_master_snapshot_expands_free_per_symbol_jobs(tmp_path: Path) -> None:
    snapshot = complement.Task("TaiwanStockInfo", "", "latest", "snapshot", 0, "pending")
    complement._store(tmp_path, snapshot, [
        {"date": "2026-09-25", "stock_id": "2330", "type": "twse"},
        {"date": "2026-09-25", "stock_id": "2317", "type": "twse"},
    ], datetime(2026, 9, 25, tzinfo=UTC))
    with complement._db(tmp_path / "queue.sqlite3") as connection:
        complement._populate(connection, tmp_path, today=date(2026, 9, 25))
        assert connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanStockPrice'"
        ).fetchone()[0] == 2
        assert connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanStockMonthRevenue'"
        ).fetchone()[0] == 2
        assert connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanStockCapitalReductionReferencePrice' "
            "AND kind='id_history'"
        ).fetchone()[0] == 2
        assert connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE dataset=? AND kind='derived'",
            (complement.WIDE_INSTITUTIONAL,),
        ).fetchone()[0] == 2


def test_official_delisted_and_later_listings_expand_existing_jobs(tmp_path: Path) -> None:
    root = tmp_path / "data_finmind" / "complement"
    public = tmp_path / "data_tw_public"
    public.mkdir()
    pq.write_table(pa.Table.from_pylist([{"symbol": "1204"}]), public / "twse_delisted_company.parquet")
    snapshot = complement.Task("TaiwanStockInfo", "", "latest", "snapshot", 0, "pending")
    now = datetime(2026, 9, 25, tzinfo=UTC)
    complement._store(root, snapshot, [{"date": "2026-09-25", "stock_id": "2330"}], now)
    with complement._db(root / "queue.sqlite3") as connection:
        complement._populate(connection, root, today=date(2026, 9, 25))
        assert connection.execute("SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanStockPrice'").fetchone()[0] == 2
        complement._store(root, snapshot, [
            {"date": "2026-09-26", "stock_id": "2330"},
            {"date": "2026-09-26", "stock_id": "2317"},
        ], now)
        complement._populate(connection, root, today=date(2026, 9, 26))
        assert connection.execute("SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanStockPrice'").fetchone()[0] == 3


def test_entitlement_blocks_per_id_dataset_without_retries(tmp_path: Path) -> None:
    now = datetime(2026, 9, 25, tzinfo=UTC)
    with complement._db(tmp_path / "queue.sqlite3") as connection:
        complement._populate(connection, tmp_path, today=date(2026, 9, 25))
        task = complement.Task("TaiwanExchangeRate", "USD", "history", "id_history", 1, "pending")
        complement._save_failure(connection, task, complement.SourceError("not_entitled", retry_after=86400), now)
        assert connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE dataset=? AND state='not_entitled'",
            (task.dataset,),
        ).fetchone()[0] == 19
        due = connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE dataset=? AND next_attempt_at_utc<?",
            (task.dataset, (now + timedelta(days=2)).isoformat()),
        ).fetchone()[0]
        assert due == 0


def test_current_snapshot_refreshes_at_next_taipei_14_and_current_year_in_four_hours() -> None:
    observed = datetime(2026, 9, 25, 15, 0, tzinfo=UTC)
    snapshot = complement.Task("TaiwanStockInfo", "", "latest", "snapshot", 0, "complete")
    current = complement.Task("GoldPrice", "", "2026", "year", 0, "complete")
    assert complement._next_refresh(snapshot, observed, empty=False) == "2026-09-26T06:00:00+00:00"
    assert complement._next_refresh(current, observed, empty=False) == "2026-09-25T19:00:00+00:00"
    margin = complement.Task("TaiwanStockTotalMarginPurchaseShortSale", "", "2026", "year", 0, "complete")
    assert complement._next_refresh(margin, observed, empty=False) == "2026-09-28T13:00:00+00:00"


def test_receipt_keeps_raw_dates_and_rejects_wrong_identity(tmp_path: Path) -> None:
    now = datetime(2026, 9, 25, 8, tzinfo=UTC)
    task = complement.Task("TaiwanStockPrice", "2330", "history", "id_history", 2, "pending")
    receipt = complement._store(tmp_path, task, [
        {"date": "2000-01-03", "stock_id": "2330", "close": 10},
        {"date": "2026-09-24", "stock_id": "2330", "close": 200},
    ], now)
    assert receipt["status"] == "complete"
    assert receipt["rows"] == 2
    assert receipt["source_first_date"] == "2000-01-03"
    assert receipt["source_last_date"] == "2026-09-24"
    assert (tmp_path / receipt["parquet_path"]).is_file()
    assert json.loads((tmp_path / receipt["receipt_path"]).read_text())["historical_point_in_time"] is False
    with pytest.raises(complement.SourceError, match="wrong_data_id"):
        complement._store(tmp_path, task, [{"date": "2020-01-01", "stock_id": "2317"}], now)
    year = complement.Task("GoldPrice", "", "2026", "year", 0, "pending")
    with pytest.raises(complement.SourceError, match="invalid_year_rows"):
        complement._store(tmp_path, year, [{"date": "2025-12-31", "Price": 1}], now)


def test_status_keeps_unknown_universes_unknown(tmp_path: Path) -> None:
    with complement._db(tmp_path / "queue.sqlite3") as connection:
        complement._populate(connection, tmp_path, today=date(2026, 9, 25))
        status = complement._status(connection, tmp_path, state="running")
    assert status["series"]["TaiwanStockPrice"]["target"] == 0
    assert status["series"]["GoldPrice"]["target"] == 127
    assert status["news"] == "enabled_whole_market_calendar_day"
    assert "token" not in json.dumps(status)


def test_migrate_denied_marketwide_years_to_free_per_id_without_deleting_receipts(tmp_path: Path) -> None:
    root = tmp_path / "data_finmind" / "complement"
    with complement._db(root / "queue.sqlite3") as connection:
        connection.execute(
            "INSERT INTO tasks(dataset,data_id,partition,kind,priority,state,error_code) "
            "VALUES ('TaiwanExchangeRate','','2026','year',0,'not_entitled','not_entitled')"
        )
        connection.commit()
        complement._populate(connection, root, today=date(2026, 9, 25))
        assert connection.execute(
            "SELECT state FROM tasks WHERE dataset='TaiwanExchangeRate' AND data_id=''"
        ).fetchone()[0] == "deprecated_query_shape"
        assert connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE dataset='TaiwanExchangeRate' AND state='pending'"
        ).fetchone()[0] == len(complement.CURRENCIES)
        status = complement._status(connection, root, state="running")
        assert status["series"]["TaiwanExchangeRate"]["target"] == len(complement.CURRENCIES)
        assert status["series"]["TaiwanExchangeRate"]["not_entitled"] == 0


def test_one_bulk_response_fans_out_and_checks_old_nonempty_year(tmp_path: Path) -> None:
    now = datetime(2002, 9, 25, tzinfo=UTC)
    with complement._db(tmp_path / "queue.sqlite3") as connection:
        complement._populate(connection, tmp_path, today=date(2002, 9, 25))
        task = complement.Task("TaiwanStockDelisting", "", "2002", "year", 0, "pending")
        assert complement._bulk_needed(connection, task, date(2002, 9, 25))
        complement._store_bulk_years(connection, tmp_path, task, [
            {"date": "2001-01-08", "stock_id": "1234"},
            {"date": "2002-09-20", "stock_id": "5678"},
        ], now, date(2002, 9, 25))
        assert connection.execute(
            "SELECT SUM(rows) FROM tasks WHERE dataset='TaiwanStockDelisting'"
        ).fetchone()[0] == 2
        assert not complement._bulk_needed(connection, task, date(2002, 9, 25))
        with pytest.raises(complement.SourceError, match="incomplete_bulk_response"):
            complement._store_bulk_years(connection, tmp_path, task, [
                {"date": "2002-09-20", "stock_id": "5678"},
            ], now, date(2002, 9, 25))


def test_old_pending_year_does_not_force_refresh_of_not_due_current_year(tmp_path: Path) -> None:
    now = datetime.now(UTC)
    with complement._db(tmp_path / "queue.sqlite3") as connection:
        complement._populate(connection, tmp_path, today=date(2026, 9, 25))
        connection.execute(
            "UPDATE tasks SET state='observed_empty', last_attempt_at_utc=?, "
            "next_attempt_at_utc=? WHERE dataset='TaiwanStockParValueChange' AND partition='2026'",
            (now.isoformat(), (now + timedelta(days=1)).isoformat()),
        )
        connection.commit()
        complement._populate(connection, tmp_path, today=date(2026, 9, 25))
        task = connection.execute(
            "SELECT dataset,data_id,partition,kind,priority,state FROM tasks "
            "WHERE dataset='TaiwanStockParValueChange' AND partition='2026'"
        ).fetchone()
        current = complement.Task(*task)
        assert current.state == "observed_empty"
        assert connection.execute(
            "SELECT next_attempt_at_utc FROM tasks WHERE dataset=? AND partition=?",
            (current.dataset, current.partition),
        ).fetchone()[0] > now.isoformat()


def test_wide_institutional_is_derived_without_api_call(tmp_path: Path) -> None:
    now = datetime(2026, 9, 25, tzinfo=UTC)
    long = complement.Task(complement.LONG_INSTITUTIONAL, "2330", "history", "id_history", 2, "pending")
    wide = complement.Task(complement.WIDE_INSTITUTIONAL, "2330", "history", "derived", 3, "pending")
    with complement._db(tmp_path / "queue.sqlite3") as connection:
        complement._add_tasks(connection, [(long.dataset, long.data_id, long.partition, long.kind, long.priority),
                                           (wide.dataset, wide.data_id, wide.partition, wide.kind, wide.priority)])
        receipt = complement._store(tmp_path, long, [
            {"date": "2026-09-24", "stock_id": "2330", "name": "Foreign_Investor", "buy": 3, "sell": 1},
            {"date": "2026-09-24", "stock_id": "2330", "name": "Dealer_self", "buy": 2, "sell": 4},
        ], now)
        complement._save_result(connection, long, receipt, now)
        rows = complement._derive_wide(tmp_path, connection, wide)
        assert len(rows) == 1
        assert rows[0]["Foreign_Investor_buy"] == 3
        assert rows[0]["Dealer_self_sell"] == 4
        assert rows[0]["Dealer_buy"] == 0
        derived = complement._store(tmp_path, wide, rows, now)
        assert derived["derived_from"] == complement.LONG_INSTITUTIONAL
        complement._save_result(connection, wide, derived, now)
        assert connection.execute("SELECT state FROM tasks WHERE dataset=?",
                                  (wide.dataset,)).fetchone()[0] == "complete"


def test_request_uses_free_per_id_and_bulk_history_contract(tmp_path: Path) -> None:
    class Limiter:
        def wait(self) -> None:
            pass

        def defer(self, seconds: int) -> None:
            raise AssertionError(f"unexpected defer {seconds}")

    class Response:
        status_code = 200
        headers: dict[str, str] = {}

        def json(self) -> dict:
            return {"status": 200, "msg": "success", "data": []}

        def iter_content(self, chunk_size):
            yield json.dumps(self.json()).encode()

        def close(self):
            pass

    class Session:
        def __init__(self) -> None:
            self.params: list[dict[str, str]] = []

        def get(self, _url: str, *, params: dict[str, str], **_kwargs: object) -> Response:
            self.params.append(params)
            return Response()

    session = Session()
    fx = complement.Task("TaiwanExchangeRate", "USD", "history", "id_history", 1, "pending")
    whole = complement.Task("TaiwanStockDelisting", "", "2026", "year", 0, "pending")
    complement._request(session, Limiter(), tmp_path, fx, "secret", today=date(2026, 9, 25))
    complement._request(session, Limiter(), tmp_path, whole, "secret",
                        today=date(2026, 9, 25), full_history=True)
    assert session.params == [
        {"dataset": "TaiwanExchangeRate", "data_id": "USD", "start_date": "2006-01-01"},
        {"dataset": "TaiwanStockDelisting", "start_date": "2001-01-01"},
    ]


@pytest.mark.parametrize("http_envelope", [True, False])
@pytest.mark.parametrize("status,message,expected", [
    (400, "Your level is register. Please update your user level", "not_entitled"),
    (400, "Bad parameters", "provider_bad_request"),
    (403, "ip banned", "ip_banned"),
    (403, "Your level is register. Please update your user level", "not_entitled"),
    (403, "Invalid token", "invalid_token"),
    (403, "Too many requests", "rate_limited"),
    (403, "Temporary forbidden", "http_403"),
])
def test_client_errors_are_classified_without_automatic_repeat(
    tmp_path: Path, status: int, message: str, expected: str, http_envelope: bool,
) -> None:
    class Limiter:
        deferred: int | None = None

        def wait(self) -> None:
            pass

        def defer(self, seconds: int) -> None:
            self.deferred = seconds

    class Response:
        status_code = status if http_envelope else 200
        headers: dict[str, str] = {}

        def json(self) -> dict:
            return {"status": status, "msg": message}

        def iter_content(self, chunk_size):
            yield json.dumps(self.json()).encode()

        def close(self):
            pass

    class Session:
        def get(self, *_args: object, **_kwargs: object) -> Response:
            return Response()

    limiter = Limiter()
    task = complement.Task("TaiwanExchangeRate", "USD", "history", "id_history", 1, "pending")
    with pytest.raises(complement.SourceError, match=expected):
        complement._request(Session(), limiter, tmp_path, task, "secret", today=date(2026, 9, 25))
    assert limiter.deferred == {"ip_banned": 1800, "rate_limited": 3600}.get(expected)


def test_explicit_blocked_retry_respects_dataset_scope_and_preserves_payload(tmp_path):
    root = tmp_path / 'complement'
    first = ('TaiwanAssetSwapOptionDaily', '54501', 'history')
    other = ('TaiwanAssetSwapFixedIncomeDaily', '54501', 'history')
    with complement._db(root / 'queue.sqlite3') as connection:
        for key in (first, other):
            connection.execute('INSERT INTO tasks '
                '(dataset,data_id,partition,kind,priority,state,error_code,rows,bytes,receipt_path,last_attempt_at_utc) '
                "VALUES (?,?,?,'id_history',0,'not_entitled','not_entitled',495,12993,'receipts/prior.json',?)",
                (*key, '2026-10-26T16:00:00+00:00'))
        connection.commit()
    assert complement._retry_blocked(root, (first[0],)) == 1
    with complement._db(root / 'queue.sqlite3') as connection:
        one = connection.execute('SELECT state,error_code,rows,bytes,receipt_path,last_attempt_at_utc '
                                 'FROM tasks WHERE dataset=?', (first[0],)).fetchone()
        assert one == ('pending', None, 495, 12993, 'receipts/prior.json', '2026-10-26T16:00:00+00:00')
        assert connection.execute('SELECT state FROM tasks WHERE dataset=?', (other[0],)).fetchone() == ('not_entitled',)
    with pytest.raises(ValueError, match='registered_datasets'):
        complement._retry_blocked(root, ())


def test_unknown_403_keeps_retry_and_does_not_poison_other_dataset_tasks(tmp_path):
    from datetime import timedelta
    root = tmp_path / 'complement'
    now = datetime(2026, 10, 27, 1, tzinfo=UTC)
    task = complement.Task('TaiwanAssetSwapOptionDaily', '54501', 'history', 'id_history', 0, 'pending')
    with complement._db(root / 'queue.sqlite3') as connection:
        for identifier in (task.data_id, '55344'):
            connection.execute('INSERT INTO tasks(dataset,data_id,partition,kind,priority,state) '
                               "VALUES (?,?,'history','id_history',0,'pending')", (task.dataset, identifier))
        connection.commit()
        complement._save_failure(connection, task, complement.SourceError('http_403', retry_after=3600), now)
        assert connection.execute('SELECT state,error_code,next_attempt_at_utc FROM tasks WHERE data_id=?',
                                  (task.data_id,)).fetchone() == ('failed', 'http_403', (now + timedelta(hours=1)).isoformat())
        assert connection.execute("SELECT state FROM tasks WHERE data_id='55344'").fetchone() == ('pending',)


def _minute_publication_rows():
    return [{"date": "2026-10-23 13:31:00", "stock_id": "AAPL",
             "open": 100.123456, "high": 101.23, "low": 99.87, "close": 100.99, "volume": 1789}]


def test_final_parquet_fence_precedes_update_observation_and_receipt(tmp_path, monkeypatch):
    import os
    import stat
    from downloader import artifact_io

    task = complement.Task("USStockPriceMinute", "AAPL", "2026-10-23", "id_day", 0, "pending")
    now = datetime(2026, 10, 24, 15, tzinfo=UTC)
    events = []
    sync, observe = os.fsync, complement.record_success

    def fsync(fd):
        path = Path(os.readlink(f"/proc/self/fd/{fd}"))
        events.append(("directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file", path))
        return sync(fd)

    def record(root, selected, rows, receipt, stamp, **kwargs):
        final = root / receipt['parquet_path']
        assert final.is_file() and complement._sha256(final) == receipt['sha256']
        assert ("directory", final.parent) in events
        assert any(kind == 'file' and (path.name.startswith('p_') or path.name=='latest.parquet') and path.suffix == '.parquet'
                   for kind, path in events)
        from stockagent.data.partitioned_parquet import read_table
        assert read_table(final).num_rows == len(rows)
        events.append(('update_observation', final))
        return observe(root, selected, rows, receipt, stamp, **kwargs)

    monkeypatch.setattr(artifact_io.os, 'fsync', fsync)
    monkeypatch.setattr(complement, 'record_success', record)
    receipt = complement._store(tmp_path, task, _minute_publication_rows(), now)
    assert receipt['update_observation']['event'] == 'first_nonempty'
    observation = next(i for i, event in enumerate(events) if event[0] == 'update_observation')
    receipt_syncs = [i for i, (kind, path) in enumerate(events)
                    if kind == 'file' and task.partition + '.json.' in path.name]
    assert receipt_syncs and min(receipt_syncs) > observation


def test_same_parquet_hash_reuses_durable_final_without_syncing_preparation(tmp_path, monkeypatch):
    import os
    from downloader import artifact_io

    task = complement.Task("USStockPriceMinute", "AAPL", "2026-10-23", "id_day", 0, "pending")
    now = datetime(2026, 10, 24, 15, tzinfo=UTC)
    first = complement._store(tmp_path, task, _minute_publication_rows(), now)
    final = tmp_path / first['parquet_path']
    inode, content = final.stat().st_ino, final.read_bytes()
    calls, sync = [], os.fsync

    def fsync(fd):
        calls.append(Path(os.readlink(f"/proc/self/fd/{fd}")))
        return sync(fd)

    monkeypatch.setattr(artifact_io.os, 'fsync', fsync)
    second = complement._store(tmp_path, task, _minute_publication_rows(), now + timedelta(seconds=1))
    assert second['sha256'] == first['sha256']
    assert final.stat().st_ino == inode and final.read_bytes() == content
    assert not any('latest.parquet' in path.name for path in calls)
    assert not (final.parent / 'latest.parquet').exists()
    assert list((complement._working_root(tmp_path, task) / 'receipt_history').rglob('*.json'))


def test_failed_final_fence_cannot_publish_observation_or_replace_prior_receipt(tmp_path, monkeypatch):
    task = complement.Task("USStockPriceMinute", "AAPL", "2026-10-23", "id_day", 0, "pending")
    now = datetime(2026, 10, 24, 15, tzinfo=UTC)
    first = complement._store(tmp_path, task, _minute_publication_rows(), now)
    receipt_path, final = tmp_path / first['receipt_path'], tmp_path / first['parquet_path']
    prior = receipt_path.read_bytes(), final.read_bytes()

    def failed_fence(*_a, **_kw):
        raise OSError('injected_final_data_fence_failure')

    def unexpected_observation(*_a, **_kw):
        pytest.fail('source observation published before final data fence')

    monkeypatch.setattr(complement, 'durable_replace', failed_fence)
    monkeypatch.setattr('stockagent.data_sync.factorized_projection_reuse.seal_new_file', failed_fence)
    monkeypatch.setattr(complement, 'record_success', unexpected_observation)
    changed = [{**row, 'volume': 2001} for row in _minute_publication_rows()]
    with pytest.raises(OSError, match='injected_final_data_fence_failure'):
        complement._store(tmp_path, task, changed, now + timedelta(seconds=1))
    assert (receipt_path.read_bytes(), final.read_bytes()) == prior
def test_nested_snapshot_roundtrips_without_renaming_source_fields(tmp_path):
    import pyarrow as pa
    from stockagent.data.partitioned_parquet import ParquetSource

    task = complement.Task('taiwan_stock_tick_snapshot', '', 'latest', 'snapshot', 0, 'pending')
    rows = [{'stock_id': str(i), 'date': '2026-12-02', 'buy_prices': [10.0, None, 9.8],
             'buy_volumes': [] if i == 3 else [0, 1, 5]} for i in range(520)]
    receipt = complement._store(tmp_path, task, rows, datetime(2026, 12, 2, 6, tzinfo=UTC))
    persisted = ParquetSource(tmp_path / receipt['parquet_path']).table()
    assert persisted.to_pylist() == rows
    assert persisted.schema.equals(pa.Table.from_pylist(rows).schema, check_metadata=True)
    assert persisted.schema.field('buy_prices').type.value_field.name == 'item'
    assert receipt['storage_contract_version'] == 3


def test_background_index_keeps_legacy_order_and_release_preemption(tmp_path, monkeypatch):
    from downloader.finmind_queue_indexes import BACKGROUND_INDEX
    now = datetime(2026, 12, 2, 6, tzinfo=UTC)

    with complement._db(tmp_path / 'queue.sqlite3') as connection:
        pending = [
            ('X', 'p', '2021-01-01', 'id_day', 3),
            ('X', 'p', '2022-01-01', 'id_day', 3),
            ('Y', 'p', '2021-01-01', 'id_day', 3),
            ('Z', 'p', '2021-01-01', 'id_day', 4),
            ('U', 'p', '2021-01-01', 'id_day', 0),
        ]
        complement._add_tasks(connection, pending)
        connection.execute("UPDATE tasks SET next_attempt_at_utc=? WHERE dataset='U'",
                           ((now + timedelta(minutes=1)).isoformat(),))
        connection.execute("UPDATE tasks SET error_code='local_integrity:member' WHERE dataset='Y'")
        connection.commit()
        select = complement.background_candidate
        for timer in (now, now + timedelta(minutes=1)):
            for background in (True, False):
                for excluded in (frozenset(), frozenset({'Y'})):
                    options = {'delegated': excluded, 'background_only': background}
                    monkeypatch.setattr(complement, 'background_candidate', select)
                    optimized = complement._next_task(connection, timer, **options)
                    monkeypatch.setattr(complement, 'background_candidate', lambda *_a, **_kw: None)
                    assert optimized == complement._next_task(connection, timer, **options)
        assert connection.execute("SELECT 1 FROM sqlite_master WHERE name=?", (BACKGROUND_INDEX,)).fetchone()


def test_repair_migration_reopens_only_original_supported_failure_once(tmp_path, monkeypatch):
    from downloader import finmind_product_query_verification

    now = datetime(2026, 12, 2, 6, tzinfo=UTC)
    first = ('TaiwanOptionDaily', 'TXO', 'history')
    other = ('TaiwanOptionDaily', 'OTHER', 'history')
    with complement._db(tmp_path / 'queue.sqlite3') as conn:
        complement._add_tasks(conn, [(*key, 'id_history', 2) for key in (first, other)])
        conn.execute('CREATE TABLE finmind_product_query_verifications(dataset,data_id,partition)')
        conn.execute('INSERT INTO finmind_product_query_verifications VALUES (?,?,?)', first)
        conn.execute("UPDATE tasks SET state='retry_exhausted',error_code='response_size_limit'")
        conn.executemany('INSERT INTO finmind_task_retries(dataset,data_id,partition,failures) VALUES (?,?,?,5)',
                         [first, other])
        monkeypatch.setattr(finmind_product_query_verification, 'permits', lambda _conn, key: key == first)
        assert complement._reopen_repaired_tasks(conn, now) == 1
        assert complement._reopen_repaired_tasks(conn, now) == 0
        assert conn.execute('SELECT data_id,state,error_code FROM tasks ORDER BY data_id').fetchall() == [
            ('OTHER', 'retry_exhausted', 'response_size_limit'), ('TXO', 'failed', 'response_size_limit')]
        assert conn.execute("SELECT event FROM finmind_retry_events").fetchall() == [('repair_reopened',)]
