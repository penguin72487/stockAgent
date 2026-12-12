"""Explicit legacy interrupted-close recognition preserves raw journals."""
from contextlib import contextmanager
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from scripts import reconcile_tw_day_trade_terminal_commit as reconciliation
from stockagent.live import paper_mode_commit as commit
from stockagent.live.paper_journal import append_paper_journal
from stockagent.private_json import ledger_lines_bytes
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
from test_day_trade_terminal_close import setup
from test_day_trade_official_close_settlement import reports
from scripts.settle_tw_day_trade_official_close import official_closes
from test_tw_day_trade_simulation import _now


def interrupted(tmp_path):
    engine, spec = setup(tmp_path)
    engine.benchmark_marks_path.touch(exist_ok=True)
    engine._persist(_now(13, 29))
    raw = reports(tmp_path, close='995', volume='100000')
    prices, _ = official_closes(raw, _now(13, 30).date(), pin_sources=True)
    boundary = tmp_path / 'original-boundary.json'
    boundary.write_text(json.dumps({'status': 'accepted_preserved_inventory', 'ledger_inputs': {
        name: {'size_bytes': (engine.state_dir / name).stat().st_size}
        for name in ('orders.jsonl', 'fills.jsonl')}}))
    quote = {'2330': {'session_close_evidence': prices['2330'] | {'session_date': '2026-08-13'}}}
    for minute in (31, 32, 33):
        preview = TwDayTradeSimulationEngine(tmp_path / f'preview-{minute}')
        preview.state = deepcopy(engine.state)
        preview.begin_deferred_ledger_writes()
        preview._settle_unlimited_close_rows(spec.market, preview.state['modes'][spec.market], quote, _now(13, minute))
        for path, rows in preview._deferred_ledger_rows.items():
            if path.name in ('orders.jsonl', 'fills.jsonl'):
                append_paper_journal(engine.state_dir / path.name, ledger_lines_bytes(rows), require_line_boundary=True)
    return engine, spec, raw, boundary


def apply(tmp_path, monkeypatch, plan):
    from stockagent.live import day_trade_maintenance
    @contextmanager
    def lease(**kwargs):
        assert kwargs['owner'] == 'qualified-paper-service-preserving-recovery'
        yield {'acquired': True}
    monkeypatch.setattr(day_trade_maintenance, 'control_lease', lease)
    monkeypatch.setattr(reconciliation.subprocess, 'run', lambda *args, **kwargs: SimpleNamespace(stdout='inactive\n'))
    return reconciliation.apply_plan(plan, output=tmp_path / 'recognized.json')


def test_recognize_original_once_with_no_new_order_or_fill(tmp_path, monkeypatch):
    engine, spec, raw, boundary = interrupted(tmp_path)
    original = {name: (engine.state_dir / name).read_bytes() for name in ('orders.jsonl', 'fills.jsonl')}
    plan = reconciliation.build_plan(engine.state_dir, boundary, raw, observed=_now(18, 0))
    assert plan['unique_settlements'] == 1 and plan['retained_fill_rows'] == 3
    assert plan['source_audit']['errors'] == []
    result = apply(tmp_path, monkeypatch, plan)
    assert result['expected_open_positions_after'] == 0
    assert result['newly_appended_orders'] == result['newly_appended_fills'] == 0
    restored = TwDayTradeSimulationEngine(engine.state_dir)
    assert restored.state['modes'][spec.market] == plan['after']
    assert {name: (engine.state_dir / name).read_bytes() for name in original} == original
    selected = commit.recognized_rows(engine.state_dir)
    raw_closes = [json.loads(line) for line in restored.fills_path.read_bytes().splitlines()
                  if '13_30_unlimited' in line.decode()]
    assert sum(commit.recognized_event(selected['fills.jsonl'], row) for row in raw_closes) == 1
    with pytest.raises(ValueError, match='checkpoint changed|generations changed'):
        apply(tmp_path, monkeypatch, plan)
    assert restored.fills_path.read_bytes() == original['fills.jsonl']


def test_canonical_alias_is_preserved_across_authorized_reconciliation(tmp_path, monkeypatch):
    engine, spec, raw, boundary = interrupted(tmp_path)
    alias = tmp_path / 'canonical-owner-alias'
    alias.symlink_to(engine.state_dir, target_is_directory=True)
    engine.state['modes'][spec.market]['executed_positions_path'] = str(alias / 'positions.json')
    engine._persist(_now(13, 34))
    plan = reconciliation.build_plan(alias, boundary, raw, observed=_now(18, 0))
    assert plan['state_dir'] == str(alias.absolute())
    apply(tmp_path, monkeypatch, plan)
    from stockagent.live.paper_mode_snapshot import read_paper_state
    assert read_paper_state(alias / 'state.json')['modes'][spec.market]['executed_positions_path'] == str(alias / 'positions.json')


def test_recognition_scope_survives_the_next_normal_session(tmp_path, monkeypatch):
    engine, spec, raw, boundary = interrupted(tmp_path)
    plan = reconciliation.build_plan(engine.state_dir, boundary, raw, observed=_now(18, 0))
    apply(tmp_path, monkeypatch, plan)
    from test_day_trade_margin_carry import register
    restarted = TwDayTradeSimulationEngine(engine.state_dir)
    assert register(restarted, spec, 1, -.2) == 'registered'
    assert restarted.state['modes'][spec.market]['session_date'] == '2026-08-14'
    selected = commit.recognized_rows(engine.state_dir)
    assert set(selected['fills.jsonl']) == {plan['observed']['fills.jsonl']['selected'][0]['order_id']}


@pytest.mark.parametrize('field', ['pnl', 'position', 'mask', 'clock'])
def test_edited_plan_is_never_financial_authority(tmp_path, monkeypatch, field):
    engine, spec, raw, boundary = interrupted(tmp_path)
    plan = reconciliation.build_plan(engine.state_dir, boundary, raw, observed=_now(18, 0))
    if field == 'pnl':
        plan['after']['cumulative_realized_net_pnl_twd'] += 1
    elif field == 'position':
        next(iter(plan['after']['positions'].values()))['signed_shares'] = 1000
    elif field == 'mask':
        plan['observed']['fills.jsonl']['duplicate_clocks'] = {}
    else:
        plan['after']['last_mark_at'] = _now(9, 1).isoformat()
    before = engine.state_path.read_bytes(), engine.fills_path.read_bytes()
    with pytest.raises(ValueError, match='independently recomputed'):
        apply(tmp_path, monkeypatch, plan)
    assert (engine.state_path.read_bytes(), engine.fills_path.read_bytes()) == before
    assert not (engine.state_dir / commit.POINTER).exists()


@pytest.mark.parametrize('damage', ['price', 'quantity', 'fee', 'source', 'state', 'unknown_fill'])
def test_conflicts_never_repair_or_relabel_a_financial_value(tmp_path, damage):
    engine, spec, raw, boundary = interrupted(tmp_path)
    if damage in ('price', 'quantity', 'fee', 'unknown_fill'):
        rows = [json.loads(line) for line in engine.fills_path.read_bytes().splitlines()]
        row = deepcopy(rows[-1])
        field = {'price': 'price', 'quantity': 'quantity', 'fee': 'net_pnl_twd', 'unknown_fill': 'purpose'}[damage]
        row[field] = 'other-purpose' if damage == 'unknown_fill' else row[field] + 1
        append_paper_journal(engine.fills_path, ledger_lines_bytes([row]), require_line_boundary=True)
    elif damage == 'source':
        path = raw / 'twse_daily_ohlcv/2026-08-13.json'
        value = json.loads(path.read_bytes())
        value['tables'][0]['data'][0][1] = '990'
        path.write_text(json.dumps(value))
    else:
        position = next(iter(engine.state['modes'][spec.market]['positions'].values()))
        position['signed_shares'] -= 1000
        engine._persist(_now(18, 0))
    before = engine.state_path.read_bytes(), engine.fills_path.read_bytes()
    with pytest.raises((ValueError, OSError)):
        reconciliation.build_plan(engine.state_dir, boundary, raw, observed=_now(18, 0))
    assert (engine.state_path.read_bytes(), engine.fills_path.read_bytes()) == before
    assert not (engine.state_dir / commit.POINTER).exists()


@pytest.mark.parametrize('path', ['columnar', 'arrow', 'rows'])
def test_financial_read_models_dedup_only_authorized_retained_clocks(tmp_path, monkeypatch, path):
    engine, spec, raw, boundary = interrupted(tmp_path)
    plan = reconciliation.build_plan(engine.state_dir, boundary, raw, observed=_now(18, 0))
    apply(tmp_path, monkeypatch, plan)
    from stockagent.live import tw_day_trade_dashboard as dashboard
    monkeypatch.setenv('STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR', str(tmp_path / 'indexes'))
    if path == 'rows':
        monkeypatch.setattr(dashboard, '_projected_ledger_session_frame', lambda *args, **kwargs: None)
        @contextmanager
        def no_batches(*args, **kwargs):
            yield None
        monkeypatch.setattr(dashboard, '_projected_recent_ledger_batches', no_batches)
    page = dashboard.build_dashboard_event_page(state_dir=engine.state_dir, session_date='2026-08-13',
        symbol='2330' if path == 'arrow' else '', limit=100)
    closes = [row for row in page['rows'] if row['event_kind'] == 'fill' and row.get('purpose') == reconciliation.PURPOSE]
    assert len(closes) == 1
    assert closes[0]['recorded_at'] == _now(13, 31).isoformat()
    assert not any('order_id' in row or 'position_id' in row for row in page['rows'])
    from stockagent.live.tw_day_trade_live_events import build_live_paper_events
    live = build_live_paper_events(state_dir=engine.state_dir, private_prices=True)
    assert sum(row.get('purpose') == reconciliation.PURPOSE and row.get('event_kind') == 'fill'
               for row in live['rows']) == 1


@pytest.mark.parametrize('damage', [None, 'mode', 'receipt', 'inhibit', 'active'])
def test_stopped_controller_requires_exact_reconciliation_not_fake_liveness(tmp_path, monkeypatch, damage):
    engine, spec, raw, boundary = interrupted(tmp_path)
    plan = reconciliation.build_plan(engine.state_dir, boundary, raw, observed=_now(18, 0))
    result = apply(tmp_path, monkeypatch, plan)
    from scripts import reload_tw_day_trade_services_if_flat as controller
    from stockagent.live.tw_day_trade_service_sync import load_service_sync
    monkeypatch.setattr(controller, 'STATE_PATH', engine.state_path)
    monkeypatch.setattr(controller, 'SYNC_PATH', engine.service_sync_path)
    inhibit = tmp_path / 'inhibit.conf'
    inhibit.write_text(controller.RECOVERY_INHIBIT_TEXT)
    monkeypatch.setattr(controller, 'RECOVERY_INHIBIT', inhibit)
    monkeypatch.setattr(controller, 'owner', lambda _: {'ActiveState': 'active' if damage == 'active' else 'inactive', 'MainPID': '0'})
    bot = {'updated_at': controller.datetime.now(controller.TAIPEI).isoformat()}
    monkeypatch.setattr(controller, 'read_service_ack_pair', lambda *args, **kwargs: (load_service_sync(engine.state_dir), bot, {'matched': True}))
    calls = []
    def reload_plan(*args, **kwargs):
        calls.append(kwargs)
        assert kwargs['preserve_open_inventory'] is kwargs['stopped_source_proven'] is True
        return {'scope': 'stopped_financial_checkpoint'}
    monkeypatch.setattr(controller, 'reload_plan', reload_plan)
    if damage == 'mode':
        from stockagent.live.paper_mode_snapshot import read_paper_state
        value = read_paper_state(engine.state_path)
        value['modes'][spec.market]['initial_capital_twd'] += 1
        engine.state_path.write_text(json.dumps(value))
    elif damage == 'receipt':
        result['broker_orders'] = 1
        (tmp_path / 'recognized.json').write_text(json.dumps(result))
    elif damage == 'inhibit':
        inhibit.write_text('unrecognized owner override')
    if damage:
        with pytest.raises((ValueError, RuntimeError)):
            with controller.stopped_reconciled_engine_boundary(tmp_path / 'recognized.json'):
                pytest.fail('unverified stopped source admitted')
    else:
        with controller.stopped_reconciled_engine_boundary(tmp_path / 'recognized.json') as values:
            assert values[3]['scope'] == 'stopped_financial_checkpoint'
        assert len(calls) == 1
