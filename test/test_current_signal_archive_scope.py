"""Current signal DTOs do not depend on unrelated historical position trees."""
import json

import pytest

from stockagent.live import tw_day_trade_dashboard as dashboard
from stockagent.live import tw_day_trade_service_sync as sync
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
from test_tw_day_trade_simulation import _spec, _now
from test_public_dashboards import _test_server


@pytest.mark.parametrize('scope', [
    'current', 'selected_current', 'historical', 'mixed_modes', 'all_revisions',
    'range', 'unknown_mode', 'formal_history', 'positions',
])
def test_archive_inventory_is_removed_only_for_proven_current_signal_scope(tmp_path, monkeypatch, scope):
    engine = TwDayTradeSimulationEngine(tmp_path/'repo/artifacts/live/tw_day_trade_simulation')
    spec = _spec(tmp_path)
    engine.update_readiness([spec], now=_now(8, 59))
    day = '2026-10-06'
    engine.state['modes'][spec.market]['session_date'] = day
    if scope in {'selected_current', 'mixed_modes'}:
        engine.state['modes']['other'] = {'session_date':'2026-10-05'}
        engine.state['enabled_markets'] = [spec.market, 'other']
    engine._persist(_now(8, 59))
    server = _test_server()
    server.repo_root = engine.state_dir.parents[2]
    scanned = []

    def inventory(*args, **kwargs):
        scanned.append((args, kwargs))
        return ()

    monkeypatch.setattr(dashboard, '_position_history_source_signature', inventory)
    selected = spec.market if scope == 'selected_current' else 'unknown' if scope == 'unknown_mode' else 'all'
    start = '2026-10-05' if scope in {'historical', 'range'} else day
    end = start if scope == 'historical' else day
    revision = 'all' if scope == 'all_revisions' else 'latest'
    detail = 'positions' if scope == 'positions' else 'signals'
    if scope == 'formal_history':
        (engine.state_dir/'overnight_signal_history.parquet').write_bytes(b'not-read-by-this-builder')
    query = f'start_date={start}&end_date={end}&mode={selected}&revision_scope={revision}'
    builds = []

    def build():
        assert sync.captured_paper_object(engine.state_path)['state_revision'] == engine.state['state_revision']
        builds.append(True)
        return {'rows':[]}

    try:
        for _ in range(2):
            response = server.cached_paper_json('tw', source_token='fixed-source', builder=build,
                cache_key=f'tw-{detail}:{query}:fixed-source', journal_names=('signals.jsonl',),
                ttl_seconds=30, stale_grace_seconds=0, cache_control='no-store')
            assert json.loads(response.body)['paper_view']['as_of_committed_version'] is True
        assert len(builds) == 1
        assert bool(scanned) is (scope not in {'current', 'selected_current'})
    finally:
        server.server_close()
