"""Offline proof of cancelled proposals is distinct from unwritten recovery."""
from copy import deepcopy
import json
from pathlib import Path
import shutil

import pytest

from stockagent.live.paper_signal_commit_recovery import (
    build_no_execution_commit_proofs, reconcile_verified_no_execution,
)
from stockagent.live.paper_journal import publish_snapshot, rebind_cloned_journals
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
from test_day_trade_official_close_settlement import interrupted_account
from test_tw_day_trade_simulation import _now


def prepared(tmp_path, *, registered=False, managed=False):
    engine, spec = interrupted_account(tmp_path)
    row = {"market": spec.market, "signal_id": "unwritten-revision", "symbol": "2330",
           "session_date": "2026-08-13", "simulation_only": True}
    with engine.signals_path.open("a") as stream:
        stream.write(json.dumps(row) + "\n")
    engine._order(row | {"purpose": "superseded_signal_revision", "status": "cancelled_signal_revision",
                         "quantity": 1000})
    if registered:
        engine._event("signal_registered", recorded_at=_now(9, 6), market=spec.market,
                      session_date="2026-08-13", signal_id="unwritten-revision")
    engine = TwDayTradeSimulationEngine(engine.state_dir)
    engine._persist(_now(18, 0))
    if managed:
        for name in ("orders.jsonl", "fills.jsonl"):
            publish_snapshot(engine.state_dir / name, operation="seed")
    return engine, spec


@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("managed", [False, True])
def test_no_execution_proof_retains_inventory_and_originals_across_restart(tmp_path, registered, managed):
    engine, spec = prepared(tmp_path, registered=registered, managed=managed)
    original = deepcopy(engine.state["modes"][spec.market])
    inputs = {p.name: p.read_bytes() for p in engine.state_dir.iterdir() if p.is_file()}
    proof, = build_no_execution_commit_proofs(engine.state_dir, [spec.market], "2026-08-13")
    assert proof["executed_interrupted_rows"] == 0
    assert proof["cancelled_order_rows"] == 1
    assert proof["signal_archive_integrity_asserted"] is False
    with pytest.raises(ValueError, match="isolated"):
        reconcile_verified_no_execution(engine, proof, recorded_at=_now(18, 1))
    clone = tmp_path / "candidate"
    shutil.copytree(engine.state_dir, clone)
    rebind_cloned_journals(engine.state_dir, clone)
    candidate = TwDayTradeSimulationEngine(clone)
    event = reconcile_verified_no_execution(candidate, proof, recorded_at=_now(18, 1))
    candidate._persist(_now(18, 1))
    restarted = TwDayTradeSimulationEngine(clone)
    mode = restarted.state["modes"][spec.market]
    assert not mode.get("ledger_state_divergence")
    assert mode["signal_id"] == original["signal_id"]
    assert mode["processed_signal_ids"] == original["processed_signal_ids"]
    assert mode["positions"] == original["positions"]
    assert all((engine.state_dir / name).read_bytes() == body for name, body in inputs.items())
    receipt = clone / event["receipt_path"]
    receipt.write_bytes(receipt.read_bytes() + b" ")
    assert TwDayTradeSimulationEngine(clone).state["modes"][spec.market].get("ledger_state_divergence")


@pytest.mark.parametrize("journal", ["orders.jsonl", "fills.jsonl"])
def test_execution_reference_cannot_hide_inside_order_id(tmp_path, journal):
    engine, spec = prepared(tmp_path)
    with (engine.state_dir / journal).open("a") as stream:
        stream.write(json.dumps({"market": spec.market, "signal_id": "older-acquisition",
                                 "order_id": "unwritten-revision:reduction", "simulation_only": True}) + "\n")
    with pytest.raises(ValueError, match="durable execution"):
        build_no_execution_commit_proofs(engine.state_dir, [spec.market], "2026-08-13")


@pytest.mark.parametrize("field,delta", [("signed_shares", 1000), ("entry_price", 1),
                                          ("remaining_entry_fee_twd", 1), ("realized_net_pnl_twd", 1)])
def test_no_execution_recovery_checks_actual_cohort_economics(tmp_path, field, delta):
    engine, spec = prepared(tmp_path)
    p = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    p[field] = float(p.get(field) or 0) + delta
    engine._persist(_now(18, 0))
    with pytest.raises(ValueError, match="inventory differs|accounting mismatch"):
        build_no_execution_commit_proofs(engine.state_dir, [spec.market], "2026-08-13")


def test_recovery_rejects_wrong_session_and_changed_account_cash(tmp_path):
    engine, spec = prepared(tmp_path)
    with pytest.raises(ValueError, match="unsupported interrupted"):
        build_no_execution_commit_proofs(engine.state_dir, [spec.market], "2026-08-14")
    engine.state["modes"][spec.market]["cumulative_realized_net_pnl_twd"] += 10
    engine._persist(_now(18, 0))
    with pytest.raises(ValueError, match="account cumulative"):
        build_no_execution_commit_proofs(engine.state_dir, [spec.market], "2026-08-13")


def test_retained_inventory_admission_never_changes_live_or_future_session_quotes():
    from stockagent.live.tw_day_trade_simulation import _completed_minute_replay_quote
    context = {"contract": "post_interruption_retained_inventory_minute_replay_v1",
               "session_date": "2026-08-13", "completed_after": _now(10, 1, 40).isoformat(),
               "simulation_only": True, "broker_orders": False, "original_entries_unchanged": True}
    mode = {"session_date": "2026-08-13", "simulation_replay": True,
            "historical_minute_valuation": True, "historical_execution_continuation": context}
    quote = {"quote_at": _now(10, 3).isoformat(), "historical_bar_low": 99., "historical_bar_high": 101.,
             "historical_bar_open": 100., "valuation_price_0901": 100.,
             "historical_minute_valuation": True, "observed_minute_volume_lots": 10.,
             "source": "retained_right_labelled_1m_ohlcv_counterfactual",
             "fill_contract": "historical_1m_ohlcv_counterfactual_not_executable_bid_ask"}
    assert _completed_minute_replay_quote(mode, quote, _now(10, 3))
    assert not _completed_minute_replay_quote(mode | {"historical_execution_continuation": {}}, quote, _now(10, 3))
    assert not _completed_minute_replay_quote(mode, quote | {"observed_minute_volume_lots": 0}, _now(10, 3))
    assert not _completed_minute_replay_quote(mode, quote | {"source": "unverified"}, _now(10, 3))
    assert not _completed_minute_replay_quote(mode, quote | {"quote_at": _now(10, 1).isoformat()}, _now(10, 1))
    from datetime import timedelta
    tomorrow = _now(10,3) + timedelta(days=1)
    assert not _completed_minute_replay_quote(mode | {"session_date":tomorrow.date().isoformat()},
        quote | {"quote_at":tomorrow.isoformat()}, tomorrow)


def test_continuation_uses_only_whole_minutes_after_retained_state(monkeypatch):
    from types import SimpleNamespace
    import scripts.rebuild_tw_day_trade_open_price_replay as owner
    seen = []
    engine = SimpleNamespace(state={"modes": {"m": {}}})
    monkeypatch.setattr(owner, "_apply_historical_kbar_brackets", lambda *a, **kw: None)
    monkeypatch.setattr(owner, "_historical_pending_order_quotes", lambda *a, **kw: {})
    monkeypatch.setattr(owner, "_historical_minute_valuation_quotes", lambda *a, **kw: {})
    engine._retry_historical_minute_reduction_orders = lambda *a: None
    engine._retry_historical_minute_entry_orders = lambda *a: None
    engine._mark_mode = lambda market, now, *a, **kw: seen.append(now)
    owner._replay_historical_intraday(engine, markets=["m"], bars={}, trading_date=_now(9, 0).date(),
        end_at=_now(10, 4).time(), start_after_by_market={"m":_now(10, 1, 40)})
    assert seen == [_now(10, 3), _now(10, 4)]


def test_incremental_flat_window_requires_all_prior_inventory_and_cost_proof():
    from scripts.rebuild_tw_day_trade_minute_curves import verify_flat_session_window
    before = "2026-08-12"
    fills = [{"market":"m", "session_date":before, "position_id":"p", "quantity":1000,
              "purpose":"entry", "simulation_only":True},
             {"market":"m", "session_date":before, "position_id":"p", "quantity":1000,
              "purpose":"stop_loss", "net_pnl_twd":0., "entry_fee_allocated_twd":1.}]
    args = {"state":{"modes":{"m":{}}}, "fill_rows":fills, "event_rows":[],
            "start":_now(9,0).date(), "end":_now(9,0).date()}
    assert verify_flat_session_window(**args)["prior_inventory_shares"] == 0
    with pytest.raises(ValueError, match="prior inventory"):
        verify_flat_session_window(**(args | {"fill_rows":fills[:1]}))
    with pytest.raises(ValueError, match="cost trajectory"):
        verify_flat_session_window(**(args | {"state":{"modes":{"m":{"cumulative_carry_cost_twd":1}}}}))


def test_continuation_strict_cross_is_not_a_touch_or_a_capacity_claim():
    from types import SimpleNamespace
    import scripts.rebuild_tw_day_trade_open_price_replay as owner
    p = {"symbol":"2330", "signed_shares":-1000, "side":"short", "lot_size":1000,
         "take_profit_price":95., "stop_trigger_price":105.}
    mode = {"positions":{"p":p}, "historical_bracket_cross_assumption":owner.HISTORICAL_BRACKET_FULL_CROSS_CONTRACT,
            "historical_execution_continuation":{"contract":"post_interruption_retained_inventory_minute_replay_v1"}}
    seen=[]
    engine=SimpleNamespace(state={"modes":{"m":mode}}, _close_position=lambda *a,**kw:seen.append(kw))
    stamp=_now(10,3).isoformat(timespec="minutes")
    bar={"open":103.,"high":105.,"low":100.,"close":104.,"vwap":103.,"volume_shares":100.}
    owner._apply_historical_kbar_brackets(engine,market="m",bars={"2330":{stamp:bar}},observed=_now(10,3),append_mark=False)
    assert not seen
    owner._apply_historical_kbar_brackets(engine,market="m",bars={"2330":{stamp:bar|{"high":106.}}},observed=_now(10,3),append_mark=False)
    assert seen[0]["quantity"] == 1000
    assert seen[0]["quote"]["bracket_cross_evidence"]["exchange_fill"] is False


def test_continuation_keeps_effective_fill_and_actual_reconstruction_clocks_distinct():
    engine=object.__new__(TwDayTradeSimulationEngine)
    engine._publication_clock=lambda:_now(18,0)
    p={"position_id":"p","market":"m","symbol":"2330","side":"long","signed_shares":1000,
       "entry_price":100.,"remaining_entry_fee_twd":28.5,"sell_fee_rate":.002925,"commission_rebate_rate":.00114}
    mode={"session_date":"2026-08-13","historical_execution_continuation":{
        "contract":"post_interruption_retained_inventory_minute_replay_v1","session_date":"2026-08-13"}}
    orders,fills=[],[]
    engine._book_position_close(p,mode,price=101.,quote={},now=_now(10,3),reason="stop_loss",
        order_type="MKT",quantity=1000,ledger_rows=(orders,fills))
    assert fills[0]["recorded_at"] == _now(18,0).isoformat()
    assert fills[0]["fill_at"] == fills[0]["effective_at"] == _now(10,3).isoformat()
    assert fills[0]["simulation_replay"] is True
    assert fills[0]["broker_fill"] is False


@pytest.mark.parametrize("managed", [False, True])
def test_append_never_concatenates_a_torn_record_with_another_mode(tmp_path, managed):
    from stockagent.live.paper_journal import append_paper_journal
    path=tmp_path/"signals.jsonl"
    torn=b'{"market":"factorized","unfinished":'
    path.write_bytes(torn)
    if managed:
        publish_snapshot(path,operation="seed")
    with pytest.raises(ValueError,match="incomplete final"):
        append_paper_journal(path,b'{"market":"100m"}\n',require_line_boundary=True)
    assert path.read_bytes()==torn


def test_terminal_continuation_receipt_does_not_backdate_recording(tmp_path):
    from test_day_trade_margin_carry import setup_account
    from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT
    from stockagent.live.paper_journal import open_paper_journal
    engine,spec=setup_account(tmp_path)
    mode=engine.state["modes"][spec.market]
    mode.pop("closing_auction_settled_at",None)
    mode["terminal_close_contract"]=TERMINAL_CLOSE_UNLIMITED_CONTRACT
    mode["historical_execution_continuation"]={"contract":"post_interruption_retained_inventory_minute_replay_v1",
        "session_date":"2026-08-13","simulation_only":True,"broker_orders":False,"original_entries_unchanged":True}
    engine._publication_clock=lambda:_now(18,0)
    proof={"session_date":"2026-08-13","price":1000.,"price_basis":"official_session_close",
           "source":"twse_official_daily_close","source_sha256":"a"*64,"source_path":"fixture"}
    engine._settle_unlimited_close(spec.market,mode,{"2330":{"session_close_evidence":proof}},_now(13,30))
    with open_paper_journal(engine.fills_path,"r") as stream:
        last=json.loads(list(stream)[-1])
    assert last["recorded_at"]==_now(18,0).isoformat()
    assert last["fill_at"]==_now(13,30).isoformat()
    assert last["terminal_close_receipt"]["recorded_at"]==_now(18,0).isoformat()
