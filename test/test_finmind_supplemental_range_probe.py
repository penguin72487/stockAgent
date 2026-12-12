from datetime import date

import pytest

from scripts.probe_finmind_supplemental import probe_us_date_range


FIRST = date(2026, 10, 1)


def test_publication_date_suffix_seeks_and_keeps_original_state_predicate(tmp_path):
    from downloader import download_finmind_complement as owner
    from downloader import finmind_supplemental as supplemental

    dataset = 'USStockPriceMinute'
    with owner._db(tmp_path / 'queue.sqlite3') as conn:
        owner._add_tasks(conn, [(dataset, symbol, day, 'id_day', 9)
                                for symbol in ('AAPL', 'MSFT') for day in ('2026-10-01', '2026-10-02')])
        conn.execute("UPDATE tasks SET state='observed_empty' WHERE data_id='MSFT'")
        assert set(supplemental._early_empty_partitions(conn, dataset, '2026-10-01')) == {
            ('AAPL', '2026-10-02'), ('MSFT', '2026-10-02')}
        conn.execute("UPDATE tasks SET state='complete',rows=1 WHERE data_id='MSFT'")
        assert list(supplemental._early_empty_partitions(conn, dataset, '2026-10-01')) == [('AAPL', '2026-10-02')]


def row(day, volume=1):
    return {'date': day + ' 09:30:00', 'stock_id': '^DJI', 'close': 1, 'volume': volume}


def test_range_probe_rejects_silently_ignored_end_date():
    calls = []
    def fetch(endpoint, params):
        calls.append(params.copy())
        return [row(params['start_date'])]
    result = probe_us_date_range(fetch, FIRST, 2)
    assert result['date_range_parity_verified'] is False
    assert result['days'][1]['single_day_rows'] == 1
    assert result['days'][1]['range_rows'] == 0
    assert len(calls) == 3
    assert all('end_date' not in params for params in calls[1:])


def test_range_probe_preserves_duplicate_multiplicity_and_does_not_admit_shape():
    def fetch(endpoint, params):
        if 'end_date' in params:
            return [row('2026-10-02'), row('2026-10-01'), row('2026-10-01')]
        return [row(params['start_date'])] * (2 if params['start_date'] == '2026-10-01' else 1)
    result = probe_us_date_range(fetch, FIRST, 2)
    assert result['date_range_parity_verified'] is True
    assert result['queue_writes'] == 0
    assert result['status'] == 'range_parity_verified_not_admitted'


def test_empty_references_cannot_prove_range():
    assert probe_us_date_range(lambda *args: [], FIRST, 2)['date_range_parity_verified'] is False


def test_range_probe_rejects_outside_dates_and_wrong_identity():
    for value in [row('2026-10-03'), {**row('2026-10-01'), 'stock_id': 'WRONG'}]:
        with pytest.raises(ValueError):
            probe_us_date_range(lambda *args: [value], FIRST, 2)


@pytest.mark.parametrize('days', [1, 8])
def test_range_probe_is_bounded(days):
    with pytest.raises(ValueError):
        probe_us_date_range(lambda *args: [], FIRST, days)


def test_borrowing_fee_uses_one_market_day_after_ignored_range_was_proved():
    from downloader.finmind_supplemental import request_contract, validate_response
    dataset = 'TaiwanStockDayTradingBorrowingFeeRate'
    endpoint, params, proof = request_contract(dataset, '', '2026-11-10', date(2026, 11, 11))
    assert endpoint.endswith('/data')
    assert params == {'dataset': dataset, 'start_date': '2026-11-10'}
    assert proof['request_count'] == 1 and proof['identifier_filter'] is None
    assert proof['query_contract_evidence'].endswith('/borrowing-fee-range-acceptance.json')
    validate_response(dataset, '', '2026-11-10', date(2026, 11, 11), [
        {'date': '2026-11-10', 'stock_id': 'OLD'}, {'date': '2026-11-10', 'stock_id': '2330'}])
    with pytest.raises(ValueError, match='outside_range'):
        validate_response(dataset, '', '2026-11-10', date(2026, 11, 11), [
            {'date': '2026-11-09', 'stock_id': '2330'}])


def test_ignored_borrowing_fee_history_is_preserved_and_day_frontier_is_seeded(tmp_path, monkeypatch):
    from datetime import datetime, UTC
    from downloader import finmind_supplemental as source
    from downloader import download_finmind_complement as worker
    dataset = 'TaiwanStockDayTradingBorrowingFeeRate'
    monkeypatch.setattr(source, 'SOURCES', {dataset: source.SOURCES[dataset]})
    with worker._db(tmp_path / 'queue.sqlite3') as conn:
        worker._add_tasks(conn, [(dataset, '', 'history', 'id_history', 2)])
        conn.execute("UPDATE tasks SET state='complete',rows=1,receipt_path='retained-receipt.json'")
        now = datetime(2026, 11, 11, 0, tzinfo=UTC)
        source.seed(conn, {}, now, include_status=False)
        assert conn.execute("SELECT state,rows,receipt_path FROM tasks WHERE partition='history'").fetchone() == (
            'deprecated_query_shape', 1, 'retained-receipt.json')
        assert conn.execute('SELECT count(*) FROM finmind_query_shape_migrations').fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM tasks WHERE dataset=? AND data_id='' AND kind='id_day'", (dataset,)).fetchone()[0] > 0
        frontier = conn.execute('SELECT * FROM finmind_source_frontiers').fetchall()
        source.seed(conn, {}, now, include_status=False)
        assert conn.execute('SELECT * FROM finmind_source_frontiers').fetchall() == frontier


def test_broker_concentration_uses_full_symbol_history_and_afterhours_one_market_day():
    from downloader.finmind_supplemental import request_contract
    from downloader.finmind_scheduling import SPECS
    dataset = 'TaiwanStockBrokerDailyConcentration'
    _, params, proof = request_contract(dataset, '2330', 'history', date(2026, 11, 11))
    assert params == {'dataset': dataset, 'data_id': '2330',
                      'start_date': '2021-06-30', 'end_date': '2026-11-11'}
    assert proof['request_count'] == 1
    spec = SPECS['TaiwanStockAfterHoursFixedPriceTrading']
    assert spec.first_date == date(2004, 12, 24)
    assert spec.grain == 'day' and spec.release_hour == 15


@pytest.mark.parametrize('release_priority',[0,8])
def test_latest_release_obeys_declared_priority_without_skipping_continuity_or_duplicate_calls(tmp_path, monkeypatch,release_priority):
    from datetime import datetime, UTC
    from dataclasses import replace
    from downloader import finmind_supplemental as source
    from downloader import download_finmind_complement as worker
    dataset = 'USStockPriceMinute'
    monkeypatch.setattr(source, 'SOURCES', {dataset: replace(source.SOURCES[dataset],release_priority=release_priority)})
    with worker._db(tmp_path / 'queue.sqlite3') as conn:
        now = datetime(2026, 11, 10, 1, tzinfo=UTC)
        source.seed(conn, {'us': ['AAPL', 'MSFT']}, now, include_status=False)
        conn.execute("UPDATE tasks SET state='complete',rows=1,next_attempt_at_utc=NULL")
        before = conn.execute('SELECT data_id,newer_than FROM finmind_source_frontiers ORDER BY data_id').fetchall()
        later = datetime(2026, 11, 11, 1, tzinfo=UTC)
        source.seed(conn, {'us': ['AAPL', 'MSFT']}, later, include_status=False)
        assert conn.execute("SELECT data_id,priority FROM tasks WHERE partition='2026-11-10' ORDER BY data_id").fetchall() == [('AAPL', release_priority), ('MSFT', release_priority)]
        assert worker._next_task(conn, later).partition == '2026-11-10'
        # The continuity frontier only advances across enumerated periods;
        # the separate latest head cannot erase an intervening day.
        assert all(row[1] <= '2026-11-10' for row in conn.execute('SELECT data_id,newer_than FROM finmind_source_frontiers'))
        count = conn.execute('SELECT COUNT(*) FROM tasks').fetchone()[0]
        source.seed(conn, {'us': ['AAPL', 'MSFT']}, later, include_status=False)
        assert conn.execute('SELECT COUNT(*) FROM tasks').fetchone()[0] == count
        assert before


def test_us_minute_policy_adopts_existing_queue_once_without_invalidating_receipts_or_retry_clocks(tmp_path,monkeypatch):
    from datetime import datetime,UTC
    from downloader import finmind_supplemental as source
    from downloader import download_finmind_complement as worker
    from downloader.finmind_scheduling import incremental_reservation
    dataset='USStockPriceMinute';now=datetime(2026,11,11,1,tzinfo=UTC)
    monkeypatch.setattr(source,'SOURCES',{dataset:source.SOURCES[dataset]})
    root=tmp_path/'complement';root.mkdir()
    with worker._db(root/'queue.sqlite3') as conn:
        source.seed(conn,{'us':['AAPL','MSFT']},now,include_status=False)
        conn.execute('UPDATE finmind_latest_release_heads SET contract_version=?',(source.CONTRACT_VERSION,))
        conn.execute("UPDATE tasks SET priority=0,receipt_path='keep.json',last_attempt_at_utc=?,next_attempt_at_utc=?",
                     (now.isoformat(),now.isoformat()))
        conn.execute("UPDATE tasks SET state='inflight' WHERE data_id='MSFT' AND partition='2026-11-10'")
        preserved=conn.execute('SELECT data_id,partition,state,receipt_path,last_attempt_at_utc,next_attempt_at_utc FROM tasks ORDER BY data_id,partition').fetchall()
        source.seed(conn,{'us':['AAPL','MSFT']},now,include_status=False)
        assert conn.execute('SELECT data_id,partition,state,receipt_path,last_attempt_at_utc,next_attempt_at_utc FROM tasks ORDER BY data_id,partition').fetchall()==preserved
        assert conn.execute("SELECT count(*) FROM tasks WHERE priority=0 AND state!='inflight'").fetchone()[0]==0
        assert conn.execute("SELECT priority FROM tasks WHERE state='inflight'").fetchone()[0]==0
        assert worker._next_task(conn,now,incremental_only=True) is None
        statements=[];conn.set_trace_callback(statements.append)
        source.seed(conn,{'us':['AAPL','MSFT']},now,include_status=False)
        assert not any("AND priority=0 AND state!='inflight'" in sql for sql in statements)
    plan=incremental_reservation(tmp_path,now,sources=())
    assert all(event['dataset']!=dataset for event in plan['events'])
    assert source.request_contract(dataset,'AAPL','2026-11-10',now.date())[2]['supplemental_contract_version']==9


def test_pending_market_publication_does_not_sleep_for_90_days_or_touch_old_empty(tmp_path, monkeypatch):
    from datetime import datetime, UTC, timedelta
    from downloader import finmind_supplemental as source
    from downloader import download_finmind_complement as worker
    dataset = 'TaiwanStockDayTradingBorrowingFeeRate'
    monkeypatch.setattr(source, 'SOURCES', {dataset: source.SOURCES[dataset]})
    now = datetime(2026, 11, 11, 10, 30, tzinfo=UTC)
    checked = now - timedelta(minutes=29)
    with worker._db(tmp_path / 'queue.sqlite3') as conn:
        worker._add_tasks(conn, [(dataset, '', d, 'id_day', 2) for d in ('2026-11-08', '2026-11-10', '2026-11-11')])
        conn.execute("UPDATE tasks SET state='observed_empty',last_attempt_at_utc=?,next_attempt_at_utc=?,receipt_path='keep.json'",
                     (checked.isoformat(), (checked+timedelta(days=90)).isoformat()))
        conn.execute("UPDATE tasks SET state='complete',rows=133 WHERE partition='2026-11-10'")
        prior = conn.execute("SELECT * FROM tasks WHERE partition='2026-11-08'").fetchone()
        source.seed(conn, {}, now, include_status=False)
        assert conn.execute("SELECT state,priority,next_attempt_at_utc,receipt_path FROM tasks WHERE partition='2026-11-11'").fetchone() == (
            'observed_empty', 0, (checked+timedelta(minutes=5)).isoformat(), 'keep.json')
        assert conn.execute("SELECT * FROM tasks WHERE partition='2026-11-08'").fetchone() == prior
        assert conn.execute('SELECT COUNT(*) FROM finmind_publication_watch_migrations').fetchone()[0] == 1
        assert source.publication_recheck(dataset, '', '2026-11-11', now, latest_nonempty='2026-11-10') == (now+timedelta(minutes=5)).isoformat()
        assert source.publication_recheck(dataset, '', '2026-11-10', now, latest_nonempty='2026-11-11') is None
        assert source.publication_recheck('USStockPriceMinute', 'UNKNOWN', '2026-11-11', now, latest_nonempty=None) is None
        source.seed(conn, {}, now, include_status=False)
        assert conn.execute('SELECT COUNT(*) FROM finmind_publication_watch_migrations').fetchone()[0] == 1
