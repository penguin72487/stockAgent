"""Mode-wide paper settlement commits, crashes and exact native redo."""
from copy import deepcopy
import json

import pytest

from stockagent.live import paper_mode_commit as commit
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
from test_day_trade_terminal_close import setup, evidence
from test_tw_day_trade_simulation import _now


QUOTE = {'2330': {'session_close_evidence': evidence()}}


@pytest.mark.parametrize('phase', ['financial_decision', 'orders.jsonl', 'fills.jsonl',
                                  'events.jsonl', 'checkpoint_after'])
@pytest.mark.parametrize('enrolled', [False, True])
def test_crash_redoes_exact_decision_once(tmp_path, phase, enrolled):
    engine, spec = setup(tmp_path)
    if enrolled:
        from stockagent.live.paper_journal import publish_snapshot
        for name in commit.JOURNALS:
            publish_snapshot(engine.state_dir / name, operation='seed')
    before = deepcopy(engine.state['modes'][spec.market])
    crashed = False

    def fail_at(observed):
        nonlocal crashed
        if observed == phase and not crashed:
            crashed = True
            raise OSError('injected crash after ' + phase)

    engine._on_durable_progress = fail_at
    with pytest.raises(OSError, match='injected crash'):
        engine.process_quotes(quotes=QUOTE, now=_now(13, 30))
    assert crashed
    decision = commit.pending(engine.state_dir)
    assert decision is not None
    for key, position in before['positions'].items():
        recorded = decision['before_mode']['positions'][key]
        assert recorded['signed_shares'] == position['signed_shares']
        assert recorded['entry_price'] == position['entry_price']
    assert decision['before_mode']['cumulative_realized_net_pnl_twd'] == before['cumulative_realized_net_pnl_twd']
    expected = deepcopy(decision['after_mode'])
    raw_before = {name: (engine.state_dir / name).read_bytes()
                  for name in commit.JOURNALS if (engine.state_dir / name).exists()}
    reader = TwDayTradeSimulationEngine(engine.state_dir)
    assert raw_before == {name: (engine.state_dir / name).read_bytes() for name in raw_before}
    with pytest.raises(PermissionError):
        reader.recover_mode_financial_commit()
    native = TwDayTradeSimulationEngine(engine.state_dir, allow_research_commit_repair=True)
    assert native.recover_mode_financial_commit() is True
    assert native.state['modes'][spec.market] == expected
    assert commit.pending(engine.state_dir) is None
    rows = [json.loads(line) for line in native.fills_path.read_bytes().splitlines()]
    closes = [row for row in rows if row.get('purpose') == '13_30_unlimited_close_paper_settlement']
    assert len(closes) == 1
    assert closes[0]['fill_at'] == _now(13, 30).isoformat()
    assert closes[0]['recorded_at'] == _now(13, 30).isoformat()
    assert closes[0]['terminal_close_receipt']['broker_fill'] is False
    final = native.fills_path.read_bytes()
    assert native.recover_mode_financial_commit() is False
    native.process_quotes(quotes=QUOTE, now=_now(13, 35))
    assert native.fills_path.read_bytes() == final


def test_finish_crash_does_not_rebook_published_checkpoint(tmp_path, monkeypatch):
    engine, spec = setup(tmp_path)
    original = commit.finish

    def fail(*args, **kwargs):
        raise OSError('receipt publication crash')

    monkeypatch.setattr(commit, 'finish', fail)
    with pytest.raises(OSError, match='receipt publication'):
        engine.process_quotes(quotes=QUOTE, now=_now(13, 30))
    expected = deepcopy(commit.pending(engine.state_dir)['after_mode'])
    raw = engine.fills_path.read_bytes()
    monkeypatch.setattr(commit, 'finish', original)
    native = TwDayTradeSimulationEngine(engine.state_dir, allow_research_commit_repair=True)
    assert native.recover_mode_financial_commit()
    assert native.state['modes'][spec.market] == expected
    assert native.fills_path.read_bytes() == raw


def test_unknown_journal_tail_blocks_all_redo(tmp_path):
    engine, spec = setup(tmp_path)
    engine._on_durable_progress = lambda phase: (_ for _ in ()).throw(OSError('stop')) if phase == 'financial_decision' else None
    with pytest.raises(OSError):
        engine.process_quotes(quotes=QUOTE, now=_now(13, 30))
    # Test fixture corruption only; never truncate or repair production bytes.
    from stockagent.live.paper_journal import append_paper_journal
    append_paper_journal(engine.fills_path, b'{"foreign":true}\n', require_line_boundary=True)
    raw = engine.orders_path.read_bytes()
    native = TwDayTradeSimulationEngine(engine.state_dir, allow_research_commit_repair=True)
    with pytest.raises(OSError, match='unexpected decided extension'):
        native.recover_mode_financial_commit()
    assert native.orders_path.read_bytes() == raw
    assert native.state['modes'][spec.market]['open_position_count'] == 1


def test_changed_mode_blocks_financial_redo(tmp_path):
    engine, spec = setup(tmp_path)
    engine._on_durable_progress = lambda phase: (_ for _ in ()).throw(OSError('stop')) if phase == 'financial_decision' else None
    with pytest.raises(OSError):
        engine.process_quotes(quotes=QUOTE, now=_now(13, 30))
    native = TwDayTradeSimulationEngine(engine.state_dir, allow_research_commit_repair=True)
    native.state['modes'][spec.market]['cumulative_realized_net_pnl_twd'] += 100
    raw = native.fills_path.read_bytes()
    with pytest.raises(ValueError, match='differs from both'):
        native.recover_mode_financial_commit()
    assert native.fills_path.read_bytes() == raw


@pytest.mark.parametrize('phase', ['orders.jsonl', 'checkpoint_after'])
def test_error_diagnostic_checkpoint_does_not_lose_exact_redo_boundary(tmp_path, phase):
    engine, spec = setup(tmp_path)
    engine._on_durable_progress = lambda value: (_ for _ in ()).throw(OSError('stop')) if value == phase else None
    with pytest.raises(OSError):
        engine.process_quotes(quotes=QUOTE, now=_now(13, 30))
    engine._persist(_now(13, 31))
    expected = commit.pending(engine.state_dir)['after_mode']
    native = TwDayTradeSimulationEngine(engine.state_dir, allow_research_commit_repair=True)
    assert native.recover_mode_financial_commit()
    assert native.state['modes'][spec.market] == expected


def test_batch_rows_and_accounting_equal_original_calculation(tmp_path):
    engine, spec = setup(tmp_path)
    mode = engine.state['modes'][spec.market]
    original_position = next(iter(mode['positions'].values()))
    # Multiple independent position cohorts, not invented market observations.
    for index in range(1, 30):
        position = deepcopy(original_position)
        position['position_id'] += f':fixture-{index}'
        mode['positions'][position['position_id']] = position
    original = deepcopy(mode)
    expected = TwDayTradeSimulationEngine(tmp_path / 'expected')
    expected.state = deepcopy(engine.state)
    expected.begin_deferred_ledger_writes()
    expected._settle_unlimited_close_rows(spec.market, expected.state['modes'][spec.market], QUOTE, _now(13, 30))
    expected._mark_mode(spec.market, _now(13, 30), QUOTE, append_history=False)
    engine._settle_unlimited_close(spec.market, mode, QUOTE, _now(13, 30))
    assert mode == expected.state['modes'][spec.market]
    decision_receipt = json.loads((engine.state_dir / commit.POINTER).read_bytes())
    assert decision_receipt['status'] == 'published'
    assert engine.last_financial_commit_metrics['fill_rows'] == 30
    assert engine.last_financial_commit_metrics['journal_batches'] == 3
    fills = [json.loads(line) for line in engine.fills_path.read_bytes().splitlines()]
    assert fills[-30:] == expected._deferred_ledger_rows[expected.fills_path]
    assert original_position['signed_shares'] == 0  # Existing references remain valid.
    assert original['positions'] != mode['positions']


@pytest.mark.parametrize('phase', ['financial_decision', 'orders.jsonl', 'fills.jsonl', 'checkpoint_after'])
def test_real_process_exit_recovers_without_interpreter_cleanup(tmp_path, phase):
    import os
    from pathlib import Path
    import subprocess
    import sys
    engine, spec = setup(tmp_path)
    from stockagent.live.paper_journal import publish_snapshot
    for name in commit.JOURNALS:
        publish_snapshot(engine.state_dir / name, operation='seed')
    script = r'''
import os, sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / 'test'))
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
from test_day_trade_terminal_close import evidence
from test_tw_day_trade_simulation import _now
engine = TwDayTradeSimulationEngine(Path(sys.argv[1]))
engine._on_durable_progress = lambda phase: os._exit(81) if phase == sys.argv[2] else None
engine.process_quotes(quotes={'2330': {'session_close_evidence': evidence()}}, now=_now(13, 30))
raise AssertionError('crash boundary not reached')
'''
    child = subprocess.run([sys.executable, '-B', '-c', script, str(engine.state_dir), phase],
        cwd=Path(__file__).resolve().parents[1], capture_output=True, timeout=30,
        env={**os.environ, 'PYTHONDONTWRITEBYTECODE': '1'})
    assert child.returncode == 81, child.stderr.decode()
    expected = commit.pending(engine.state_dir)['after_mode']
    native = TwDayTradeSimulationEngine(engine.state_dir, allow_research_commit_repair=True)
    assert native.recover_mode_financial_commit()
    assert native.state['modes'][spec.market] == expected
    assert native.recover_mode_financial_commit() is False
