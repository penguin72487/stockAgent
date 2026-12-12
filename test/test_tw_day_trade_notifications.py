"""Source hints do not substitute for committed data or repaint quote ticks."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import threading
import time
from http.client import HTTPConnection
from types import SimpleNamespace

import pytest

from stockagent.live import tw_day_trade_notifications as notice
from stockagent.live import tw_day_trade_dashboard as dashboard
from test_tw_captured_detail_reads import engine  # noqa: F401
from test_tw_day_trade_simulation import _now
from test_public_dashboards import _test_server


@pytest.fixture
def source(engine,monkeypatch):
    root = engine.state_dir.parents[2]
    catalog = root/'services/discord_bot/markets'
    catalog.mkdir(parents=True)
    config = catalog/'m.yaml'
    config.write_text('version: 1\n')
    output = root/'signals/m'
    output.mkdir(parents=True)
    pointer = output/'latest_signal.json'
    pointer.write_text('{"private_price":999,"api_key":"not-public"}')
    configs = {'m':SimpleNamespace(enabled=True,day_trade_simulation_enabled=True,live_output_dir=output)}
    monkeypatch.setattr(notice,'load_market_configs',lambda _:configs)
    monkeypatch.setattr(notice,'resolved_live_output_dir',lambda cfg:cfg.live_output_dir)
    monkeypatch.setattr(dashboard, 'dashboard_session_clock', lambda _, **_kwargs: {'display_session_date':'2026-11-13'})
    notice._publication_paths.cache_clear()
    return root,pointer,config,configs


def test_atomic_signal_publication_invalidates_without_waiting_for_execution(engine,source):
    root,pointer,*_ = source
    before,paths = notice.build_notification(root)
    assert notice.published_signal_revision(root) == before['signal_revision']
    staged = pointer.with_suffix('.tmp')
    staged.write_text('{"changed":"notification hint, not a validated model"}')
    staged.replace(pointer)
    after,new_paths = notice.build_notification(root)
    assert notice.published_signal_revision(root) == after['signal_revision']
    assert before['signal_revision'] != after['signal_revision']
    assert before['execution_revision'] == after['execution_revision']
    assert paths == new_paths and pointer in paths
    body = json.dumps(after)
    assert all(value not in body for value in ('api_key','private_price','not-public',str(root)))
    assert 999 not in after.values()  # Opaque hashes can coincidentally contain these digits.


def test_published_signal_http_read_stays_independent_of_moving_ledger(engine,source,monkeypatch):
    from scripts import serve_public_dashboards as gateway

    root, pointer, *_ = source
    server = _test_server()
    server.repo_root = root

    def blocked_accounting(*_args, **_kwargs):
        raise gateway.PaperJournalProjectionChanged("paper append is in progress")

    monkeypatch.setattr(server, 'tw_execution_notification', blocked_accounting)
    monkeypatch.setattr(notice, 'load_service_sync', blocked_accounting)
    builds = []

    def build(*, repo_root, observed_at):
        assert repo_root == root and observed_at.utcoffset() is not None
        generation = json.loads(pointer.read_bytes()).get('generation', 1)
        builds.append(generation)
        return {'generation': generation, 'simulation_only': True, 'rows': []}

    monkeypatch.setattr(gateway, 'build_published_signal_snapshot', build)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = HTTPConnection(*server.server_address, timeout=3)
    try:
        def fetch():
            connection.request('GET', '/tw-day-trade/api/published-signals')
            response = connection.getresponse()
            assert response.status == 200
            return json.loads(response.read())

        assert fetch()['generation'] == 1
        replacement = pointer.with_suffix('.replacement')
        replacement.write_text('{"generation":2}')
        replacement.replace(pointer)
        assert fetch()['generation'] == 2
        assert builds == [1, 2]
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_notifications_keep_signal_hint_when_history_is_being_appended(engine,source,monkeypatch):
    from scripts import serve_public_dashboards as gateway

    root, *_ = source
    server = _test_server()
    server.repo_root = root

    def moving_history(*_args):
        raise gateway.PaperJournalProjectionChanged("history input changed between markers")

    try:
        monkeypatch.setattr(server, '_tw_history_revision', moving_history)
        payload = json.loads(server.tw_execution_notification().body)
        assert payload['history_revision'] is None
        assert payload['execution_available'] is True
        assert payload['signal_revision'] == notice.published_signal_revision(root)
    finally:
        server.server_close()


def test_raw_append_is_not_a_committed_execution_but_directory_fsync_ack_is(engine,source):
    root,*_ = source
    before,_ = notice.build_notification(root)
    with (engine.state_dir/'events.jsonl').open('a') as stream:
        stream.write('{"event":"private_fixture_not_a_fill"}\n')
    uncommitted,_ = notice.build_notification(root)
    assert uncommitted['execution_revision'] in (None,before['execution_revision'])
    engine._persist(_now(8,59,2))
    committed,_ = notice.build_notification(root)
    assert committed['execution_available']
    assert committed['execution_revision'] != before['execution_revision']
    assert committed['signal_revision'] == before['signal_revision']


def test_marks_quotes_and_heartbeat_commits_do_not_wake_execution_consumers(engine,source):
    root,*_ = source
    before,_ = notice.build_notification(root)
    with (engine.state_dir/'marks.jsonl').open('a') as stream:stream.write('{"fixture":"minute mark"}\n')
    uncommitted,_ = notice.build_notification(root)
    assert uncommitted['valuation_revision'] in (None,before['valuation_revision'])
    engine._persist(_now(8,59,3))
    after,_ = notice.build_notification(root)
    assert after['execution_revision'] == before['execution_revision']
    assert after['signal_revision'] == before['signal_revision']
    assert after['valuation_revision'] and after['valuation_revision'] != before['valuation_revision']
    engine._persist(_now(8,59,4))
    heartbeat,_ = notice.build_notification(root)
    assert heartbeat['valuation_revision'] == after['valuation_revision']


def test_source_catalog_replacement_enrolls_changed_and_new_pointer_roots(engine,source):
    root,pointer,config,configs = source
    first,_ = notice.build_notification(root)
    output = root/'signals/new'
    output.mkdir()
    configs['m'].live_output_dir = output
    replacement = config.with_suffix('.tmp')
    replacement.write_text('version: 2\n')
    replacement.replace(config)
    current,paths = notice.build_notification(root)
    assert output/'latest_signal.json' in paths and pointer not in paths
    assert current['signal_revision'] != first['signal_revision']


def test_catalog_change_during_preparation_is_not_cached_or_presented_as_current(engine,source,monkeypatch):
    root,_,config,configs = source
    def changing(_):
        config.write_text('version: racing\n')
        return configs
    monkeypatch.setattr(notice,'load_market_configs',changing)
    with pytest.raises(OSError,match='catalog changed'):notice.build_notification(root)


def test_cold_consumers_share_a_single_catalog_parse(engine, source, monkeypatch):
    root, _, _, configs = source
    calls, start = [], threading.Barrier(6)

    def load(path):
        calls.append(path)
        time.sleep(0.03)  # Overlap concurrent cache misses, not measured performance.
        return configs

    def observe(_):
        start.wait(timeout=2)
        return notice.notification_sources(root)

    monkeypatch.setattr(notice, 'load_market_configs', load)
    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(observe, range(6)))
    assert len(calls) == 1 and all(result == results[0] for result in results)


def test_cold_consumers_share_a_verified_session_clock(tmp_path, monkeypatch):
    calls, start = [], threading.Barrier(6)
    calendar = tmp_path / "calendar"
    calendar.touch()
    monkeypatch.setattr(dashboard, "_tw_holiday_schedule_path", lambda _: calendar)
    observed = datetime(2026, 11, 20, 1, 0, tzinfo=timezone.utc)

    def verify(day, **_kwargs):
        calls.append(day.isoformat())
        time.sleep(0.02)
        return True, "verified"

    def read(_):
        start.wait(timeout=2)
        return dashboard.dashboard_session_clock(observed)

    monkeypatch.setattr(dashboard, "verified_tw_stock_session_day", verify)
    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(read, range(6)))
    assert calls == ["2026-11-20", "2026-11-21"]
    assert all(result == results[0] for result in results)
    assert results[0]["display_session_date"] == "2026-11-20"


def test_default_opening_diagnostics_reuse_exact_inputs_and_keep_corruption(tmp_path, monkeypatch):
    root, cache = tmp_path / "ledger", tmp_path / "cache"
    root.mkdir()
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    attempts = root / "opening_signal_latency.jsonl"
    attempts.write_text('not valid JSON\n')
    latency = root / "latency.jsonl"
    latency.touch()
    real_read = dashboard.dashboard_opening_attempt_rows
    reads = []

    def observed(path):
        reads.append(path)
        return real_read(path)

    monkeypatch.setattr(dashboard, "dashboard_opening_attempt_rows", observed)
    day = "2026-11-20"
    first = dashboard.dashboard_opening_diagnostics(root, day, ["b", "a"])
    assert first[2]["integrity"]["malformed_lines"] == 1
    assert first[2]["complete"] is False
    assert dashboard.dashboard_opening_diagnostics(root, day, ["a", "b"]) == first
    assert len(reads) == 1

    # Only the second source changes; even an irrelevant event is a new input.
    latency.write_text('{}\n')
    assert dashboard.dashboard_opening_diagnostics(root, day, ["a", "b"]) == first
    assert len(reads) == 2
    slot = dashboard._opening_tail_projection_path(attempts, 10_000, contract="dashboard_opening_diagnostics_v1")
    slot.write_bytes(b"damaged derived data")
    assert dashboard.dashboard_opening_diagnostics(root, day, ["a", "b"]) == first
    assert len(reads) == 3
    attempts.write_text('{}\n')
    repaired = dashboard.dashboard_opening_diagnostics(root, day, ["a", "b"])
    assert repaired[2]["integrity"]["state"] == "window_readable"
    assert len(reads) == 4


def test_new_execution_cursor_bypasses_recent_event_cache_before_minute_expiry(engine,source,monkeypatch):
    root,*_ = source
    from scripts import serve_public_dashboards as gateway
    server = _test_server()
    server.repo_root = root
    calls = []
    def build(**kwargs):
        calls.append(kwargs)
        return {'ready': True, 'captured_revision':len(calls)}
    monkeypatch.setattr(gateway,'build_live_paper_events',build)
    try:
        first = server.tw_live_events()
        assert server.tw_live_events() is first
        with (engine.state_dir/'events.jsonl').open('a') as stream:
            stream.write('{"event":"private_fixture_not_a_fill"}\n')
        engine._persist(_now(8,59,4))
        latest = server.tw_live_events()
        assert latest.body != first.body and len(calls) == 2
        assert server.tw_live_events() is latest
    finally:server.server_close()


def test_actual_shared_sse_observes_pointer_atomic_replace_without_a_minute_poll(engine,source):
    root,pointer,*_ = source
    server = _test_server()
    server.repo_root = root
    thread = threading.Thread(target=server.serve_forever,daemon=True)
    thread.start()
    connection = HTTPConnection(*server.server_address,timeout=3)
    try:
        connection.request('GET','/tw-day-trade/api/updates?notifications=1')
        response = connection.getresponse()
        assert response.status == 200
        def frame():
            while True:
                line = response.readline(4096)
                assert line
                if line.startswith(b'data: '):return json.loads(line[6:])
        first = frame()
        staged = pointer.with_suffix('.tmp')
        staged.write_text('{"revision":"new private fixture"}')
        staged.replace(pointer)
        for _ in range(6):
            latest = frame()
            if latest['signal_revision'] != first['signal_revision']:break
        else:pytest.fail('source change was not observed on the shared notification stream')
        assert latest['execution_revision'] == first['execution_revision']
        assert len(json.dumps(latest)) < 1200
        marked_at = _now(9, 1)
        with (engine.state_dir/'marks.jsonl').open('a') as stream:
            stream.write(json.dumps({"market": engine._test_spec.market, "minute": marked_at.isoformat(),
                "initial_capital_twd": 1000.0, "total_equity_twd": 1002.0}) + "\n")
        engine._persist(marked_at)
        for _ in range(6):
            valuation = frame()
            if valuation['valuation_revision'] and valuation['valuation_revision'] != latest['valuation_revision']:break
        else:pytest.fail('committed minute mark was not observed on the same stream')
        assert valuation['signal_revision'] == latest['signal_revision']
        assert valuation['execution_revision'] == latest['execution_revision']
        assert valuation['history_revision'] == json.loads(server.tw_revision().body)['history_revision']
        day = marked_at.date().isoformat()
        history = json.loads(server.tw_history("all", start_date=day, end_date=day, resolution="1m",
            history_encoding="minute_columns_v2").body)
        assert history['history_revision'] == valuation['history_revision']
        assert history['returned_points'] == 1
        assert history['range_summary'][0]['end_equity_twd'] == 1002.0
    finally:
        connection.close()
        server.update_hub.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
