from datetime import UTC, datetime, timedelta
import json

import pytest

from downloader.download_finmind_complement import _db, _sponsor_delegated
from downloader.finmind_runtime import idle_heartbeat, mark_running, next_cycle_delay, wait_for_next_cycle
from downloader.finmind_scheduling import _s


NOW = datetime(2026, 9, 28, 9, 59, 40, tzinfo=UTC)


def test_first_cycle_attests_pacing_without_an_acquisition_or_idle_claim(tmp_path):
    from downloader.finmind_pacing import live_priority_ready
    original = b'{"state":"previous-cycle","rows":17}'
    for owner in ('sponsor','complement'):
        root=tmp_path/owner;root.mkdir()
        (root/'status.json').write_bytes(original)
        mark_running(root,clock=lambda:NOW)
        heartbeat=json.loads((root/'worker_status.json').read_text())
        assert heartbeat['phase']=='running' and heartbeat['observed_at_utc']==NOW.isoformat()
        assert 'next_check_at_utc' not in heartbeat
        assert (root/'status.json').read_bytes()==original
        assert not idle_heartbeat(root,{'state':'previous-cycle'},NOW)['alive']
    assert live_priority_ready(tmp_path,NOW)


def write_idle(root, status, *, age=0, until=None, **extra):
    root.mkdir(parents=True, exist_ok=True)
    (root / 'worker_status.json').write_text(json.dumps({
        'schema_version': 1, 'phase': 'waiting', 'reason': status['state'],
        'cycle_observed_at_utc': status['observed_at_utc'],
        'observed_at_utc': (NOW - timedelta(seconds=age)).isoformat(),
        'next_check_at_utc': (until or NOW + timedelta(minutes=10)).isoformat(), **extra,
    }))


@pytest.mark.parametrize('extra', [{}, {'age': 91}, {'phase': 'running'},
                                  {'reason': 'mismatched'}, {'cycle_observed_at_utc': None},
                                  {'until': NOW - timedelta(minutes=1)}, {'age': -60}])
def test_heartbeat_is_fresh_bounded_and_tied_to_exact_cycle(tmp_path, extra):
    status = {'state': 'current_queue', 'observed_at_utc': (NOW - timedelta(minutes=30)).isoformat()}
    write_idle(tmp_path, status, **extra)
    assert idle_heartbeat(tmp_path, status, NOW)['alive'] is (not extra)


@pytest.mark.parametrize('compact_result', [False, True])
def test_wait_heartbeats_without_touching_acquisition_status_or_hitting_api(tmp_path, compact_result):
    status = {'state': 'current_queue', 'observed_at_utc': NOW.isoformat()}
    original = json.dumps(status)
    (tmp_path / 'status.json').write_text(original)
    ticks = [0.0]
    observed = []
    def sleep(seconds):
        observed.append(json.loads((tmp_path / 'worker_status.json').read_text()))
        ticks[0] += seconds
    wait_for_next_cycle(tmp_path, {'state': status['state']} if compact_result else status, 95,
                        clock=lambda: NOW + timedelta(seconds=ticks[0]),
                        sleep=sleep, monotonic=lambda: ticks[0])
    assert ticks[0] == 95
    assert len(observed) == 4
    assert len({row['next_check_at_utc'] for row in observed}) == 1
    assert all(row['cycle_observed_at_utc'] == status['observed_at_utc'] for row in observed)
    assert (tmp_path / 'status.json').read_text() == original
    assert json.loads((tmp_path / 'worker_status.json').read_text())['phase'] == 'running'


def test_wait_wakes_when_admission_changes_without_waiting_for_ten_minute_poll(tmp_path):
    ticks = [0.0]
    wait_for_next_cycle(tmp_path, {'state': 'waiting_necessary_acquisition', 'observed_at_utc': NOW.isoformat()},
                        600, clock=lambda: NOW + timedelta(seconds=ticks[0]),
                        sleep=lambda seconds: ticks.__setitem__(0, ticks[0] + seconds),
                        monotonic=lambda: ticks[0], wake_if=lambda: ticks[0] >= 30)
    assert ticks[0] == 30


def test_capacity_wait_is_not_shortened_by_an_already_due_release(tmp_path, monkeypatch):
    status = {'state': 'disk_guard', 'observed_at_utc': NOW.isoformat()}
    original = json.dumps(status)
    (tmp_path / 'status.json').write_text(original)
    ticks, heartbeats = [0.0], []
    monkeypatch.setattr('downloader.finmind_runtime.next_cycle_delay',
                        lambda *_a, **_kw: pytest.fail('due work cannot bypass capacity wait'))

    def sleep(seconds):
        heartbeats.append(json.loads((tmp_path / 'worker_status.json').read_text()))
        ticks[0] += seconds

    wait_for_next_cycle(tmp_path, {'state': 'disk_guard'}, 60,
                        sources=[_s('DueSource', '2020-01-01', 'day', 1, 18)],
                        snapshot_hours=(18,), clock=lambda: NOW + timedelta(seconds=ticks[0]),
                        sleep=sleep, monotonic=lambda: ticks[0])
    assert ticks[0] == 60 and len(heartbeats) == 2
    assert all(item['reason'] == 'disk_guard' and item['phase'] == 'waiting' for item in heartbeats)
    assert (tmp_path / 'status.json').read_text() == original


def test_new_primary_retry_wakes_even_when_secondary_gate_says_no(tmp_path):
    from downloader.download_finmind_sponsor import _ready_after_wait
    with _db(tmp_path / 'queue.sqlite3') as conn:
        conn.execute("INSERT INTO tasks(dataset,data_id,partition,kind,priority,state,next_attempt_at_utc) "
                     "VALUES ('TaiwanStockWeekPrice','','2026-09-28','day',0,'observed_empty',?)",
                     ((NOW + timedelta(seconds=1)).isoformat(),))
    kwargs = {'secondary_admission': lambda: {'allowed': False}}
    assert not _ready_after_wait(tmp_path, NOW, **kwargs)
    assert _ready_after_wait(tmp_path, NOW + timedelta(seconds=1), **kwargs)


def test_sleeping_secondary_or_blocked_primary_never_triggers_busy_restart(tmp_path):
    from downloader.download_finmind_sponsor import _ready_after_wait
    with _db(tmp_path / 'queue.sqlite3') as conn:
        conn.execute("INSERT INTO tasks(dataset,data_id,partition,kind,priority,state,next_attempt_at_utc) "
                     "VALUES ('TaiwanStockPrice','','2026-09-28','day',8,'pending',?)",
                     ((NOW + timedelta(seconds=1)).isoformat(),))
    kwargs = {'secondary_admission': lambda: {'allowed': True}}
    assert not _ready_after_wait(tmp_path, NOW, **kwargs)
    with _db(tmp_path / 'queue.sqlite3') as conn:
        conn.execute("INSERT INTO tasks(dataset,data_id,partition,kind,priority,state) "
                     "VALUES ('TaiwanStockMarginPurchaseShortSale','','2026-09-28','day',0,'blocked')")
    assert not _ready_after_wait(tmp_path, NOW + timedelta(seconds=1), **kwargs)


def test_retry_and_release_deadlines_wake_at_the_actual_boundary(tmp_path):
    assert next_cycle_delay(tmp_path, NOW, 3600, sources=[_s('Test', '2020-01-01', 'day', 1, 18)]) == 20
    with _db(tmp_path / 'queue.sqlite3') as conn:
        conn.execute("INSERT INTO tasks(dataset,data_id,partition,kind,priority,state,next_attempt_at_utc) "
                     "VALUES ('Test','','latest','snapshot',1,'pending',?)",
                     ((NOW + timedelta(seconds=10)).isoformat(),))
    assert next_cycle_delay(tmp_path, NOW, 3600) == 10


def test_retry_minimum_uses_priority_seeks_and_preserves_terminal_null_and_legacy_rows():
    from downloader.finmind_runtime import _next_retry_boundary
    import sqlite3

    with sqlite3.connect(':memory:') as connection:
        connection.execute('CREATE TABLE tasks(priority INTEGER,state TEXT,next_attempt_at_utc TEXT)')
        connection.executemany('INSERT INTO tasks VALUES (?,?,?)', [
            (index % 9, 'complete', (NOW + timedelta(days=1, seconds=index)).isoformat())
            for index in range(30000)])
        connection.executemany('INSERT INTO tasks VALUES (?,?,?)', [
            (None, 'failed', (NOW + timedelta(seconds=7)).isoformat()),
            (0, 'retry_exhausted', (NOW + timedelta(seconds=1)).isoformat()),
            (1, 'disabled', (NOW + timedelta(seconds=2)).isoformat()),
            (2, 'pending', None), (3, 'observed_empty', NOW.isoformat())])
        query = ("SELECT MIN(next_attempt_at_utc) FROM tasks WHERE "
                 "state IN ('pending','failed','complete','observed_empty') AND next_attempt_at_utc>?")
        expected = connection.execute(query, (NOW.isoformat(),)).fetchone()[0]
        assert _next_retry_boundary(connection, NOW) == expected  # Legacy schema.
        connection.execute('CREATE INDEX idx_finmind_complement_queue ON tasks(priority, next_attempt_at_utc, state)')
        connection.execute('ANALYZE')
        counts = []
        for optimized in (False, True):
            steps = []
            connection.set_progress_handler(lambda: steps.append(1) or 0, 100)
            result = (_next_retry_boundary(connection, NOW) if optimized else
                      connection.execute(query, (NOW.isoformat(),)).fetchone()[0])
            connection.set_progress_handler(None, 0)
            assert result == expected == (NOW + timedelta(seconds=7)).isoformat()
            counts.append(len(steps))
        assert counts[0] > 10 * counts[1]  # Seeks must not enumerate every future task.
        connection.execute('DROP INDEX idx_finmind_complement_queue')
        connection.execute('CREATE INDEX idx_finmind_complement_queue ON tasks(state)')
        assert _next_retry_boundary(connection, NOW) == expected


def test_idle_sponsor_does_not_handoff_to_duplicate_symbol_queries(tmp_path):
    root = tmp_path / 'sponsor'
    status = {'state': 'current_queue', 'tier': 'Sponsor',
              'observed_at_utc': (NOW - timedelta(minutes=30)).isoformat(),
              'series': {'TaiwanStockPrice': {'target': 2, 'blocked': 0}}}
    write_idle(root, status)
    (root / 'status.json').write_text(json.dumps(status))
    assert 'TaiwanStockPrice' in _sponsor_delegated(tmp_path / 'complement', NOW)
    assert not _sponsor_delegated(tmp_path / 'complement', NOW + timedelta(seconds=91))


def test_free_wakes_at_calendar_publication_even_when_hourly_cache_is_fresh(tmp_path):
    (tmp_path / 'calendar.json').write_text(json.dumps({
        'observed_at_utc': (NOW - timedelta(minutes=10)).isoformat(), 'dates': ['2026-09-28']}))
    for dataset in ('TaiwanStockInfoWithWarrant', 'TaiwanStockStatisticsOfOrderBookAndTrade',
                    'TaiwanVariousIndicators5Seconds'):
        folder = tmp_path / 'receipts' / dataset
        folder.mkdir(parents=True)
        (folder / '2026-09-28.json').write_text(json.dumps({'status': 'complete'}))
    assert next_cycle_delay(tmp_path, NOW, 3600) == 20


@pytest.mark.parametrize('status', ['provider_empty', 'partial', 'failed'])
def test_free_receipt_retry_wakes_its_owner_before_blocking_all_history(tmp_path, status):
    from downloader.finmind_scheduling import incremental_reservation

    (tmp_path / 'calendar.json').write_text(json.dumps({
        'observed_at_utc': (NOW - timedelta(minutes=10)).isoformat(), 'dates': ['2026-09-28']}))
    datasets = ('TaiwanStockInfoWithWarrant', 'TaiwanStockStatisticsOfOrderBookAndTrade',
                'TaiwanVariousIndicators5Seconds')
    for dataset in datasets:
        folder = tmp_path / 'receipts' / dataset
        folder.mkdir(parents=True)
        (folder / '2026-09-28.json').write_text(json.dumps({'status': 'complete'}))
    path = tmp_path / 'receipts' / datasets[1] / '2026-09-28.json'
    retry = NOW + timedelta(seconds=5)
    path.write_text(json.dumps({'status': status, 'retry_at_utc': retry.isoformat()}))
    before = {p: p.read_bytes() for p in tmp_path.rglob('*.json')}

    assert incremental_reservation(tmp_path, NOW)['ready_requests'] == 0
    assert next_cycle_delay(tmp_path, NOW, 600) == 5
    # If planning crossed the boundary, wake promptly rather than waiting for
    # the calendar or the 600-second retry poll while other owners must yield.
    assert incremental_reservation(tmp_path, retry)['ready_requests'] == 1
    assert next_cycle_delay(tmp_path, retry, 600) == 1
    assert {p: p.read_bytes() for p in tmp_path.rglob('*.json')} == before
    assert not list(tmp_path.rglob('*.sqlite3'))


def test_priority_wait_releases_within_five_seconds_without_an_api_probe(tmp_path, monkeypatch):
    from downloader import finmind_runtime as runtime
    ticks = [0.0]
    monkeypatch.setattr(runtime, '_backfill_ready', lambda *_a: ticks[0] >= 5)
    wait_for_next_cycle(tmp_path, {'state': 'incremental_reserve', 'observed_at_utc': NOW.isoformat()},
                        60, clock=lambda: NOW + timedelta(seconds=ticks[0]),
                        sleep=lambda seconds: ticks.__setitem__(0, ticks[0] + seconds),
                        monotonic=lambda: ticks[0])
    assert ticks[0] == 5


def test_idle_local_work_uses_wait_time_and_revokes_the_idle_lease(tmp_path):
    ticks = [0.0]
    turns = []
    def work(budget):
        status = json.loads((tmp_path/'worker_status.json').read_text())
        assert status['phase'] == 'local_maintenance'
        turns.append(budget)
        ticks[0] += budget
        return True
    wait_for_next_cycle(tmp_path,{'state':'rate_limited','observed_at_utc':NOW.isoformat()},20,
        idle_work=work,clock=lambda:NOW+timedelta(seconds=ticks[0]),
        sleep=lambda _s:pytest.fail('productive local work must replace idle sleep'),
        monotonic=lambda:ticks[0])
    assert turns == [5.,5.,5.,5.] and ticks[0] == 20
    assert json.loads((tmp_path/'worker_status.json').read_text())['phase'] == 'running'


def test_idle_conversion_rechecks_priority_between_turns(tmp_path,monkeypatch):
    from downloader import finmind_runtime as runtime
    ticks = [0.0]
    calls = []
    monkeypatch.setattr(runtime,'_backfill_ready',lambda *_a:ticks[0]>=5)
    def work(budget):
        calls.append(budget); ticks[0] += budget
        return True
    wait_for_next_cycle(tmp_path,{'state':'incremental_reserve','observed_at_utc':NOW.isoformat()},60,
        idle_work=work,clock=lambda:NOW+timedelta(seconds=ticks[0]),
        sleep=lambda _s:pytest.fail('ready priority must wake before sleeping'),monotonic=lambda:ticks[0])
    assert calls == [5.] and ticks[0] == 5


def test_opening_protection_never_runs_local_conversion(tmp_path,monkeypatch):
    from downloader import finmind_runtime as runtime
    ticks = [0.0]
    monkeypatch.setattr(runtime,'stock_opening_protection_deadline',
        lambda observed:NOW+timedelta(seconds=10) if observed<NOW+timedelta(seconds=10) else None)
    wait_for_next_cycle(tmp_path,{'state':'protected_opening','observed_at_utc':NOW.isoformat()},10,
        idle_work=lambda _budget:pytest.fail('opening protection must preserve resources'),
        clock=lambda:NOW+timedelta(seconds=ticks[0]),
        sleep=lambda seconds:ticks.__setitem__(0,ticks[0]+seconds),monotonic=lambda:ticks[0])
    assert ticks[0] == 10


def test_dashboard_distinguishes_idle_liveness_from_old_data_observation(tmp_path):
    from stockagent.live.finmind_dashboard import build_finmind_public_status
    root = tmp_path / 'data_finmind'
    status = {'state': 'current', 'observed_at_utc': (NOW - timedelta(minutes=30)).isoformat()}
    write_idle(root, status)
    (root / 'status.json').write_text(json.dumps(status))
    result = build_finmind_public_status(tmp_path, now=NOW)
    assert result['health'] == 'waiting'
    assert result['status_age_seconds'] == 1800
    assert result['acquisition']['workers']['free']['alive']
    assert build_finmind_public_status(tmp_path, now=NOW + timedelta(seconds=91))['health'] == 'stale'


@pytest.mark.parametrize('age,state,alive', [(0, 'running', True), (180, 'backfilling', True),
                                          (181, 'running', False), (-60, 'running', False),
                                          (0, 'current', False)])
def test_worker_liveness_uses_fresh_active_cycle_without_an_idle_lease(tmp_path, age, state, alive):
    from stockagent.live.finmind_dashboard import _worker_liveness
    stamp = (NOW - timedelta(seconds=age)).isoformat()
    status = {'state': state, 'observed_at_utc': stamp}
    worker = _worker_liveness(tmp_path, status, NOW)
    assert worker['alive'] is alive
    assert worker['next_check_at_utc'] is None
    if alive:
        assert worker['state'] == 'running'
        assert worker['observed_at_utc'] == stamp
    assert status == {'state': state, 'observed_at_utc': stamp}
