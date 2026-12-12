from contextlib import contextmanager
from http.client import HTTPConnection
import json
import threading

import pytest

from scripts import serve_public_dashboards as gateway
from stockagent.live import tw_day_trade_service_sync as sync
from test_public_dashboards import _test_server


def test_opening_curve_gap_retains_only_an_already_verified_same_owner_curve(tmp_path, monkeypatch):
    root = tmp_path / 'artifacts/live/tw_day_trade_simulation'
    root.mkdir(parents=True)
    marker = root / 'service_sync.json'

    def owner(mark):
        marker.write_text(json.dumps({'engine_run_id': mark, 'enabled_markets': ['m'],
                                     'simulation_only': True, 'production_order_possible': False}))

    owner('owner-a')
    current = {'token': '0123456789abcdef:marks-1', 'pending': False, 'token_race': False, 'generation': 1}

    @contextmanager
    def committed(root, **options):
        if current['pending']:
            raise gateway.PaperJournalProjectionChanged('journal head changed during read')
        yield {'enabled_markets': ['m']}

    server = _test_server(audience='public')
    server.repo_root = tmp_path
    monkeypatch.setattr(sync, 'committed_tw_curve_read_guard', committed)
    monkeypatch.setattr(gateway, 'build_dashboard_history_snapshot', lambda **kw: {'generation': current['generation']})
    monkeypatch.setattr(gateway, 'sanitize_tw_history', lambda payload, **kw: payload)
    monkeypatch.setattr(server, 'content_token', lambda *args, **kw: current['token'])
    def history_revision(*args):
        if current['token_race']:
            raise gateway.PaperJournalProjectionChanged('journal head changed during read')
        return current['token'].split(':')[0]

    monkeypatch.setattr(server, '_tw_history_revision', history_revision)
    monkeypatch.setattr(server, '_wait_for_paper_commit', lambda *a, **kw: None)
    query = {'start_date': '2026-11-27', 'end_date': '2026-11-27', 'resolution': '1m'}
    try:
        first = server.tw_history('1d', **query)
        assert json.loads(first.body) == {'generation': 1, 'history_revision': '0123456789abcdef'}
        current.update(token_race=True)
        assert server.tw_history('1d', **query).retained_paper_view
        with pytest.raises(gateway.PaperJournalProjectionChanged):
            server.tw_history('2d', **query)  # A cold miss cannot invent a successful curve.
        current.update(token_race=False)
        current.update(token='1000000000000000:marks-2', pending=True, generation=2)
        retained = server.tw_history('1d', **query)
        assert retained.retained_paper_view and retained.body == first.body
        with pytest.raises(gateway.PaperJournalProjectionChanged):
            server.tw_history('2d', **query)  # Never reuse another date/range representation.
        owner('owner-b')
        with pytest.raises(gateway.PaperJournalProjectionChanged):
            server.tw_history('1d', **query)
        current.update(pending=False)
        second = server.tw_history('1d', **query)
        assert not second.retained_paper_view
        assert json.loads(second.body) == {'generation': 2, 'history_revision': '1000000000000000'}
    finally:
        server.server_close()


def test_tw_details_enter_committed_guard_without_querying_unrelated_curve(tmp_path, monkeypatch):
    root = tmp_path / 'artifacts/live/tw_day_trade_simulation'
    root.mkdir(parents=True)
    (root / 'service_sync.json').write_text(json.dumps({'engine_run_id': 'run', 'enabled_markets': ['m'],
        'simulation_only': True, 'production_order_possible': False, 'modes': {'m': {'session_date': '2026-11-27'}}}))
    pending = False

    @contextmanager
    def capture(*args, **kwargs):
        if pending:
            raise gateway.PaperJournalProjectionChanged('journal head changed during read')
        yield {'engine_run_id': 'run', 'state_revision': 3, 'content_revision': 2,
               'journal_generations': dict.fromkeys(('signals.jsonl', 'orders.jsonl', 'fills.jsonl', 'events.jsonl'))}

    def unrelated_curve(*args, **kwargs):
        raise gateway.PaperJournalProjectionChanged('unrelated valuation is being written')

    server = _test_server(audience='public')
    server.repo_root = tmp_path
    monkeypatch.setattr(server, 'content_token', unrelated_curve)
    monkeypatch.setattr(server, '_wait_for_paper_commit', lambda *a, **kw: None)
    monkeypatch.setattr(sync, 'captured_paper_read_guard', capture)
    for name, kind in (('signal', 'signals'), ('position', 'positions'), ('event', 'events')):
        monkeypatch.setattr(gateway, f'build_dashboard_{name}_page', lambda kind=kind, **kw: {'kind': kind})
        monkeypatch.setattr(gateway, f'sanitize_tw_{kind}', lambda payload, **kw: payload)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = HTTPConnection(*server.server_address, timeout=3)
    try:
        def read(kind, query='date=2026-11-27'):
            connection.request('GET', f'/tw-day-trade/api/{kind}?{query}')
            response = connection.getresponse()
            return response.status, json.loads(response.read())

        for kind in ('signals', 'positions', 'events'):
            status, body = read(kind)
            assert status == 200 and body['kind'] == kind and body['paper_view']['state_revision'] == 3
        pending = True
        assert read('positions')[0] == 200  # Same-commit verified body, not a new recorded position.
        assert read('positions', 'date=2026-11-30')[0] == 503
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_wait_for_commit_handles_the_journal_head_rename_race(tmp_path, monkeypatch):
    attempts = 0

    @contextmanager
    def guard(root):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise gateway.PaperJournalProjectionChanged('journal head changed during read')
        yield

    monkeypatch.setattr(gateway, 'committed_paper_read_guard', guard)
    assert gateway.PublicDashboardServer._wait_for_paper_commit(tmp_path)
    assert attempts == 2


def test_signal_readback_is_certified_only_after_guard_exit(tmp_path, monkeypatch):
    root = tmp_path / 'artifacts/live/tw_day_trade_simulation'
    root.mkdir(parents=True)
    marker = root / 'service_sync.json'
    current = {'revision': 1, 'failure': False, 'day': '2026-11-27', 'run': 'owner-a'}

    def write_marker():
        marker.write_text(json.dumps({'engine_run_id': current['run'], 'enabled_markets': ['m'],
            'simulation_only': True, 'production_order_possible': False,
            'modes': {'m': {'session_date': current['day']}}}))

    @contextmanager
    def capture(*args, **kwargs):
        yield {'engine_run_id': current['run'], 'state_revision': current['revision'],
               'content_revision': current['revision']}
        if current['failure']:
            raise gateway.PaperJournalProjectionChanged('paper journal projection changed outside accepted lineage')

    write_marker()
    server = _test_server(audience='public')
    server.repo_root = tmp_path
    monkeypatch.setattr(sync, 'captured_paper_read_guard', capture)
    monkeypatch.setattr(server, '_wait_for_paper_commit', lambda *a, **kw: None)

    def read(query='mode=m&limit=5'):
        return server.cached_paper_json('tw', source_token='marks', journal_names=('signals.jsonl',),
            cache_key=f'tw-signals:{query}:marks', ttl_seconds=10, cache_control='no-store',
            builder=lambda: {'rows': [{'revision': current['revision']}]})

    try:
        first = read()
        assert not first.retained_paper_view
        current.update(revision=2, failure=True)
        held = read()
        assert held.retained_paper_view and held.body == first.body
        # No baseline for a new query, and the build that failed guard exit
        # cannot be offered the next time as an "already verified" response.
        for _ in range(2):
            with pytest.raises(gateway.PaperJournalProjectionChanged):
                read('mode=m&limit=10')
        current.update(day='2026-11-30')
        write_marker()
        with pytest.raises(gateway.PaperJournalProjectionChanged):
            read()
        current.update(failure=False, revision=3)
        fresh = read()
        assert not fresh.retained_paper_view
        assert json.loads(fresh.body)['rows'] == [{'revision': 3}]
        # A fallback cannot continually renew its own age.
        for entry in server._cache.values():
            entry.published_at -= 66
        current.update(revision=4, failure=True)
        with pytest.raises(gateway.PaperJournalProjectionChanged):
            read()
    finally:
        server.server_close()
