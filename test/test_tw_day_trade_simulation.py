from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta
import hashlib
import json
import re
import os
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import numpy as np
import polars as pl
import pytest

import stockagent.live.tw_day_trade_dashboard as dashboard_module
from stockagent.backtest.tw_execution import TaiwanFeeSchedule
from stockagent.live.quote_provider import PriceSnapshot
from stockagent.live.tw_day_trade_dashboard import (
    _line_count,
    _latest_contiguous_session_rows,
    _rebase_live_benchmark,
    _session_progress,
    _tail,
    _tail_for_session,
    build_dashboard_event_page,
    build_dashboard_history_snapshot,
    build_dashboard_position_page,
    build_dashboard_revision,
    build_dashboard_signal_page,
    build_dashboard_snapshot,
    build_dashboard_summary,
)
from stockagent.live.tw_day_trade_simulation import (
    ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
    ENTRY_FILL_POLICY_0901_MINUTE_VWAP,
    ENTRY_FILL_POLICY_CAUSAL_BOOK,
    ENTRY_FILL_POLICY_CAUSAL_BOOK_ELSE_OPEN_TICK,
    ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
    ENTRY_FILL_POLICY_MARKET_AT_BEST_ELSE_OPEN_TICK,
    ENTRY_FILL_POLICY_OFFICIAL_OPEN_AT_0901,
    ENTRY_FILL_POLICY_SYNTHETIC_OPEN_TICK,
    _fresh_regular_execution_quote,
    _completed_minute_replay_quote,
    _quote_after_signal,
    LiveEligibility,
    ModeSpec,
    REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
    REPLAY_FILL_CONTRACT_0901_FULL_COUNTERFACTUAL,
    TwDayTradeSimulationEngine,
    load_live_eligibility,
    quote_map_from_snapshot,
    require_exact_session_eligibility,
)
from stockagent.live.tw_day_trade_service_sync import load_service_sync
from stockagent.live.tw_day_trade_monitor_projection import validated_shioaji_monitor_projection


TAIPEI = ZoneInfo("Asia/Taipei")


def test_native_ack_projects_recent_events_for_a_cold_gateway_during_commit(tmp_path, monkeypatch):
    """Writer durability boundary, not cached HTTP or an inferred journal prefix."""
    from stockagent.live import tw_day_trade_simulation as simulation
    from stockagent.live.tw_day_trade_service_sync import PaperReadChanged, load_service_sync
    from test_public_dashboards import _test_server

    root = tmp_path / "artifacts/live/tw_day_trade_simulation"
    engine = simulation.TwDayTradeSimulationEngine(root, publish_recent_events_projection=True)
    spec = _spec(tmp_path)
    engine.update_readiness([spec], now=_now(9, 1))

    def append(code, minute):
        with (root / "events.jsonl").open("a") as handle:
            handle.write(json.dumps({"market": spec.market, "recorded_at": _now(9, minute).isoformat(),
                                     "event": code, "private_field": "not public"}) + "\n")

    append("old_committed_event", 1)
    engine._persist(_now(9, 1))
    previous = load_service_sync(root)
    old_head = previous["recent_paper_events"]
    old_slot = (root / old_head["file"]).stat().st_ino
    engine._persist(_now(9, 2))
    assert load_service_sync(root)["recent_paper_events"] == old_head
    assert (root / old_head["file"]).stat().st_ino == old_slot
    assert not engine.last_persist_metrics["recent_events_projection"].get("member_written")

    server = _test_server(audience="public")
    server.repo_root = tmp_path
    original = simulation._atomic_json
    during = []
    def commit_gap(path, payload, **options):
        if path.name == "service_sync_durable_ack.json":
            assert load_service_sync(root) is None, "marker must have advanced but not the ACK"
            during.append(json.loads(server.tw_live_events().body))
        original(path, payload, **options)

    try:
        # This server has not built any prior HTTP response. No journal access
        # is needed on the read arm even when the writer has unacknowledged rows.
        monkeypatch.setattr("scripts.serve_public_dashboards.build_live_paper_events",
                             lambda **_: pytest.fail("unnecessary journal reread"))
        monkeypatch.setattr(simulation, "_atomic_json", commit_gap)
        append("new_committed_event", 3)
        engine._persist(_now(9, 3))
        assert len(during) == 1
        assert during[0]["state_revision"] == old_head["state_revision"]
        assert {row["purpose"] for row in during[0]["rows"]} == {"old_committed_event"}
        successor = json.loads(server.tw_live_events().body)
        published = load_service_sync(root)
        assert published["recent_paper_events"]["file"] != old_head["file"]
        assert successor["state_revision"] == published["state_revision"]
        assert {row["purpose"] for row in successor["rows"]} == {"old_committed_event", "new_committed_event"}
        assert "not public" not in json.dumps(successor)
        assert not any(name.startswith(".recent-paper-events") for name in successor)
        # A cold process must prove the acknowledged slot's exact content.
        slot = root / published["recent_paper_events"]["file"]
        slot.write_bytes(slot.read_bytes().replace(b"new_committed_event", b"bad_committed_event"))
        server.server_close()
        server = _test_server(audience="public")
        server.repo_root = tmp_path
        with pytest.raises(PaperReadChanged, match="projection unavailable"):
            server.tw_live_events()
    finally:
        server.server_close()


@pytest.mark.parametrize("progressive", [True, False])
def test_close_ledger_uses_one_consistent_clock_without_changing_economics(progressive):
    from stockagent.live.tw_day_trade_simulation import SIGNAL_UPDATE_PROGRESSIVE

    engine = object.__new__(TwDayTradeSimulationEngine)
    position = {"position_id": "p", "market": "mode", "symbol": "2241", "side": "long",
                "signed_shares": 1000, "entry_price": 35.0, "remaining_entry_fee_twd": 9.975,
                "sell_fee_rate": 0.002925, "commission_rebate_rate": 0.00114}
    mode = {"session_date": "2026-11-05"}
    if progressive:
        mode["day_trade_signal_update_policy"] = SIGNAL_UPDATE_PROGRESSIVE
    orders, fills = [], []
    at = datetime.fromisoformat("2026-11-05T13:00:54.513326+08:00")
    engine._book_position_close(position, mode, price=34.9,
        quote={"quote_at": "2026-11-05T13:00:54.302491+08:00"}, now=at,
        reason="stop_loss", order_type="MKT", quantity=1000, ledger_rows=(orders, fills))
    expected = at.isoformat(timespec="microseconds" if progressive else "seconds")
    assert position["last_exit_at"] == position["exit_at"] == expected
    assert orders[0]["recorded_at"] == fills[0]["recorded_at"] == fills[0]["fill_at"] == expected
    assert fills[0]["net_pnl_twd"] == pytest.approx(-172.2715)
    assert mode["cumulative_realized_net_pnl_twd"] == pytest.approx(-172.2715)
    assert ("execution_clock_contract" in fills[0]) is progressive


def _now(hour: int, minute: int, second: int = 0) -> datetime:
    return datetime(2026, 8, 13, hour, minute, second, tzinfo=TAIPEI)


def _spec(tmp_path: Path) -> ModeSpec:
    checkpoint = tmp_path / "checkpoint_best.pt"
    checkpoint.write_bytes(b"checkpoint")
    parquet_root = tmp_path / "stocks"
    parquet_root.mkdir()
    (parquet_root / "symbols.csv").write_text(
        "code,name,market,security_type,source\n2330,台積電,twse,stock,official\n",
        encoding="utf-8",
    )
    return ModeSpec(
        market="tw_day_trade",
        label="10m",
        initial_capital_twd=10_000_000.0,
        config_path="config.yaml",
        checkpoint_path=str(checkpoint),
        parquet_root=parquet_root,
        live_output_dir=tmp_path / "signals",
        fee_schedule=TaiwanFeeSchedule(commission_discount=0.2),
        lot_size=1_000,
    )


def _summary(signal_id: str = "signal-1") -> dict[str, object]:
    return {
        "signal_id": signal_id,
        "generated_at": _now(9, 0, 5).isoformat(),
        "execution_mode": "tw_day_trade",
        "live_session_open_feature_applied": True,
        "feature_cutoff_date": "2026-08-12 13:30:00",
        "checkpoint_fingerprint": "abc",
        "config_fingerprint": "def",
        "weights_path": "artifacts/live_signals/unit/target_weights.parquet",
        "positions_markdown_path": "artifacts/live_signals/unit/target_positions.md",
        "symbol_count": 1,
        "target_risk": {"gross": 0.1, "long_gross": 0.1, "short_gross": 0.0},
    }


def test_incomplete_opening_source_waits_without_consuming_daily_signal(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    spec = _spec(tmp_path)
    summary = {**_summary(), "opening_source_complete": False, "opening_missing_symbols": ["2330"]}
    args = dict(spec=spec, signal_rows=[_row()], quotes={"2330": _quote()},
                eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 1, 7))
    assert engine.register_signal(summary=summary, **args) == "waiting_source"
    mode = engine.state["modes"][spec.market]
    assert not mode.get("entry_completed_at")
    assert not mode.get("processed_signal_ids")
    assert not mode.get("positions")
    summary["opening_source_complete"] = True
    assert engine.register_signal(summary=summary, **args) == "registered"
    assert engine.register_signal(summary=summary, **args) == "already_processed"


def test_complete_genuine_cash_model_can_still_complete_once(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    spec = _spec(tmp_path)
    args = dict(spec=spec, summary={**_summary(), "opening_source_complete": True},
                signal_rows=[_row(0.0)], quotes={"2330": _quote()},
                eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 1, 7))
    assert engine.register_signal(**args) == "registered"
    mode = engine.state["modes"][spec.market]
    assert mode["entry_fill_outcome"] == "no_order" and mode["entry_completed_at"]
    assert engine.register_signal(**args) == "already_processed"


def test_opening_ready_flag_cannot_override_insufficient_price_evidence(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    spec = _spec(tmp_path)
    summary = {**_summary(), "opening_model_inputs_ready": True,
               "opening_coverage_gate_basis": "same_session_open_price",
               "opening_price_active_count": 42, "opening_price_required_count": 2065}
    assert engine.register_signal(
        spec=spec, summary=summary, signal_rows=[_row()], quotes={"2330": _quote()},
        eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 1, 7),
    ) == "waiting_source"
    assert not engine.state["modes"][spec.market].get("entry_completed_at")


def test_unsized_opening_target_survives_restart_and_recovers_without_new_inference(tmp_path):
    from scripts.run_tw_day_trade_simulation import _active_symbols
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET)
    row = {**_row(), "open_price": None, "can_buy": False,
           "opening_price_wait_reason": "awaiting_first_trade_print"}
    quote = {**_quote(), "open": None}
    assert engine.register_signal(spec=spec, summary=_summary(), signal_rows=[row],
        quotes={"2330": quote}, eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 0, 7)) == "registered"
    mode = engine.state["modes"][spec.market]
    assert not mode["positions"] and mode["entry_fill_outcome"] == "waiting_source"
    assert mode["pending_entry_source_count"] == 1
    assert mode["pending_entry_orders"]["2330"]["position"]["entry_price"] is None
    assert _active_symbols(engine)[0] == ["2330"]
    before = engine.fills_path.read_text() if engine.fills_path.exists() else ""
    # Missing, stale, and trial prices cannot turn unknown sizing into a fill.
    for bad in ({}, {**_quote(), "simtrade": 1}, {**_quote(), "quote_at": _now(9, 0, 4).isoformat()}):
        engine.process_quotes(quotes={"2330": bad}, now=_now(9, 0, 8))
        assert not mode["positions"] and mode["pending_entry_source_count"] == 1
    assert (engine.fills_path.read_text() if engine.fills_path.exists() else "") == before
    recovered = TwDayTradeSimulationEngine(tmp_path / "state")
    good = {**_quote(), "quote_at": _now(9, 0, 9).isoformat(), "simtrade": False}
    recovered.process_quotes(quotes={"2330": good}, now=_now(9, 0, 10))
    mode = recovered.state["modes"][spec.market]
    assert mode["pending_entry_source_count"] == 0 and mode["entry_filled_shares"] > 0
    filled = mode["entry_filled_shares"]
    recovered.process_quotes(quotes={"2330": good}, now=_now(9, 0, 11))
    assert mode["entry_filled_shares"] == filled
    assert mode["processed_signal_ids"] == ["signal-1"]


def test_execution_waits_for_quote_after_pointer_observation_even_after_restart(tmp_path):
    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    pointer_at = _now(9, 0, 6).replace(microsecond=500_000)
    summary = {**_summary(), "signal_ready_at": _now(9, 0, 5).isoformat(),
               "execution_pointer_observed_at": pointer_at.isoformat()}
    prior_quote = {**_quote(), "simtrade": False,
                   "quote_at": _now(9, 0, 6).replace(microsecond=250_000).isoformat()}
    assert engine.register_signal(spec=spec, summary=summary, signal_rows=[_row()],
        quotes={"2330": prior_quote}, eligibility=_eligibility(), eligibility_coverage={},
        now=_now(9, 0, 7)) == "registered"
    mode = engine.state["modes"][spec.market]
    assert not mode["positions"]
    assert mode["signal_at"] == pointer_at.isoformat(timespec="microseconds")
    assert mode["execution_clock_contract"] == "consumer_observed_atomic_pointer_before_quote_v1"
    record = json.loads(engine.signals_path.read_text().splitlines()[-1])
    assert record["reason"] == "quote_not_after_signal"
    assert record["execution_pointer_observed_at"] == pointer_at.isoformat(timespec="microseconds")
    restored = TwDayTradeSimulationEngine(tmp_path / "state")
    restored.process_quotes(quotes={"2330": prior_quote}, now=_now(9, 0, 8))
    assert not restored.state["modes"][spec.market]["positions"]
    new_quote = {**prior_quote, "quote_at": _now(9, 0, 8).isoformat()}
    restored.process_quotes(quotes={"2330": new_quote}, now=_now(9, 0, 9))
    assert restored.state["modes"][spec.market]["positions"]


@pytest.mark.parametrize("pointer_clock", ["not-a-clock", "2026-08-13T09:00:04+08:00",
                                             "2026-08-13T09:00:08+08:00"])
def test_bad_pointer_clock_waits_without_consuming_signal(tmp_path, pointer_clock):
    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    summary = {**_summary(), "signal_ready_at": _now(9, 0, 5).isoformat(),
               "execution_pointer_observed_at": pointer_clock}
    assert engine.register_signal(spec=spec, summary=summary, signal_rows=[_row()],
        quotes={"2330": _quote()}, eligibility=_eligibility(), eligibility_coverage={},
        now=_now(9, 0, 7)) == "waiting_quote"
    mode = engine.state["modes"][spec.market]
    assert mode["engine_status"] == "waiting_signal_clock"
    assert not mode.get("processed_signal_ids") and not mode.get("positions")


def _provisional_summary():
    from stockagent.live.market_config import OPENING_PROVISIONAL_REFERENCE_POLICY
    return {**_summary(), "opening_source_complete": False, "opening_model_inputs_ready": True,
        "live_session_open_feature_applied": False, "live_session_open_reference_applied": True,
        "opening_coverage_gate_basis": "observed_or_known_prior_trade_model_only",
        "day_trade_opening_reference_policy": OPENING_PROVISIONAL_REFERENCE_POLICY,
        "day_trade_opening_reference_policy_fingerprint": hashlib.sha256(OPENING_PROVISIONAL_REFERENCE_POLICY.encode()).hexdigest(),
        "opening_price_active_symbol_count": 1, "opening_price_active_count": 0,
        "opening_no_print_active_count": 0, "opening_provisional_reference_active_count": 1,
        "opening_input_resolved_count": 1, "opening_input_required_count": 1}


def test_provisional_signal_admission_never_fills_from_its_carried_price(tmp_path):
    from stockagent.live.market_config import OPENING_PROVISIONAL_REFERENCE_POLICY
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
        opening_reference_policy=OPENING_PROVISIONAL_REFERENCE_POLICY)
    row = {**_row(), "open_price": None, "can_buy": False,
        "model_input_price": 1_000., "model_input_price_is_provisional": True,
        "model_input_price_source_date": "2026-08-13",
        "model_input_price_basis": "last_real_trade_provisional_source_unknown",
        "opening_price_wait_reason": "opening_price_unavailable"}
    assert engine.register_signal(spec=spec, summary=_provisional_summary(), signal_rows=[row],
        quotes={}, eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 0, 7)) == "registered"
    mode = engine.state["modes"][spec.market]
    assert not mode["positions"] and mode["pending_entry_source_count"] == 1
    assert not engine.fills_path.exists() or not engine.fills_path.read_text().strip()
    recorded = json.loads(engine.signals_path.read_text().splitlines()[-1])
    assert recorded["model_input_price_is_provisional"] is True
    assert recorded["model_input_price_source_date"] == "2026-08-13"
    assert recorded["opening_reference_policy"] == OPENING_PROVISIONAL_REFERENCE_POLICY
    assert "model_input_price" not in recorded  # Not an executable quote or public-price grant.
    assert mode["opening_reference_policy"] == OPENING_PROVISIONAL_REFERENCE_POLICY
    engine._mode(replace(spec, opening_reference_policy="observed_session_or_no_first_v1"))
    assert mode["opening_reference_policy"] == OPENING_PROVISIONAL_REFERENCE_POLICY
    assert mode["configured_opening_reference_policy"] == "observed_session_or_no_first_v1"
    quote = {**_quote(), "quote_at": _now(9, 0, 8).isoformat(), "simtrade": False}
    engine.process_quotes(quotes={"2330": quote}, now=_now(9, 0, 9))
    assert mode["entry_filled_shares"] > 0 and mode["pending_entry_source_count"] == 0


@pytest.mark.parametrize("damage", ["unconfigured", "wrong_policy", "bad_count", "missing_reference_flag",
    "boolean_resolved_count", "boolean_required_count"])
def test_provisional_signal_requires_matching_policy_and_complete_references(tmp_path, damage):
    from stockagent.live.market_config import OPENING_PROVISIONAL_REFERENCE_POLICY
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    spec = replace(_spec(tmp_path), opening_reference_policy=OPENING_PROVISIONAL_REFERENCE_POLICY)
    summary = _provisional_summary()
    if damage == "unconfigured":
        spec = replace(spec, opening_reference_policy="observed_session_or_no_first_v1")
    elif damage == "wrong_policy":
        summary["day_trade_opening_reference_policy"] = "wrong"
    elif damage == "bad_count":
        summary["opening_provisional_reference_active_count"] = 0
    elif damage == "boolean_resolved_count":
        summary["opening_input_resolved_count"] = True
    elif damage == "boolean_required_count":
        summary["opening_input_required_count"] = True
    else:
        summary["live_session_open_reference_applied"] = False
    assert engine.register_signal(spec=spec, summary=summary, signal_rows=[_row()], quotes={},
        eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 0, 7)) == "waiting_source"
    assert not engine.state["modes"][spec.market]["positions"]


def test_unsized_source_wait_is_cancelled_at_exit_priority(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET)
    row = {**_row(), "open_price": None, "can_buy": False,
           "opening_price_wait_reason": "opening_price_unavailable"}
    engine.register_signal(spec=spec, summary=_summary(), signal_rows=[row],
        quotes={"2330": {**_quote(), "open": None}}, eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 0, 7))
    engine.process_quotes(quotes={"2330": _quote()}, now=_now(13, 20))
    mode = engine.state["modes"][spec.market]
    assert mode["pending_entry_orders"]["2330"]["status"] == "cancelled_exit_priority"
    assert not mode["positions"] and mode["pending_entry_source_count"] == 0


def test_one_unpriced_target_does_not_block_other_targets_or_rescale_weights(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET)
    rows = [_row(0.1), {**_row(0.2), "symbol": "0050", "open_price": None,
                       "can_buy": False, "opening_price_wait_reason": "opening_price_unavailable"}]
    good = {**_quote(), "simtrade": False, "quote_at": _now(9, 0, 6).isoformat()}
    eligibility = {**_eligibility(), "0050": _eligibility()["2330"]}
    summary = {**_summary(), "symbol_count": 2,
               "opening_model_inputs_ready": True, "opening_acquisition_contract_version": 4,
               "opening_coverage_gate_basis": "same_session_open_or_observed_no_print",
               "opening_price_active_symbol_count": 2, "opening_price_active_count": 1,
               "opening_no_print_active_count": 1, "opening_input_resolved_count": 2,
               "opening_input_required_count": 2}
    assert engine.register_signal(spec=spec, summary=summary, signal_rows=rows,
        quotes={"2330": good, "0050": {**good, "open": None}},
        eligibility=eligibility, eligibility_coverage={}, now=_now(9, 0, 7)) == "registered"
    mode = engine.state["modes"][spec.market]
    assert mode["entry_fill_outcome"] == "partial_waiting_source"
    first = next(p for p in mode["positions"].values() if p["symbol"] == "2330")
    assert first["target_weight"] == pytest.approx(0.1)
    assert mode["pending_entry_orders"]["0050"]["position"]["target_weight"] == pytest.approx(0.2)
    frozen_nav = mode["session_sizing_nav_twd"]
    recovered = TwDayTradeSimulationEngine(tmp_path / "state")
    recovered.process_quotes(quotes={"0050": {**good, "quote_at": _now(9, 0, 8).isoformat()}}, now=_now(9, 0, 9))
    mode = recovered.state["modes"][spec.market]
    assert mode["pending_entry_source_count"] == 0
    assert mode["session_sizing_nav_twd"] == frozen_nav
    later = next(p for p in mode["positions"].values() if p["symbol"] == "0050")
    assert later["target_weight"] == pytest.approx(0.2)
    assert mode["processed_signal_ids"] == ["signal-1"]


def test_resolved_opening_coverage_cannot_be_forged_by_ready_flag(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    summary = {**_summary(), "opening_model_inputs_ready": True,
               "opening_acquisition_contract_version": 4,
               "opening_coverage_gate_basis": "same_session_open_or_observed_no_print",
               "opening_price_active_symbol_count": 2300, "opening_price_active_count": 42,
               "opening_no_print_active_count": 0, "opening_input_resolved_count": 2300,
               "opening_input_required_count": 2070}
    assert engine.register_signal(spec=_spec(tmp_path), summary=summary,
        signal_rows=[_row()], quotes={"2330": _quote()}, eligibility=_eligibility(),
        eligibility_coverage={}, now=_now(9, 0, 7)) == "waiting_source"
    assert not engine.state["modes"]["tw_day_trade"].get("processed_signal_ids")


def test_process_quotes_can_isolate_one_replay_market(tmp_path: Path) -> None:
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    first = _spec(tmp_path)
    second = replace(first, market="tw_day_trade_second", label="second")
    for spec, signal_id in ((first, "signal-first"), (second, "signal-second")):
        assert (
            engine.register_signal(
                spec=spec,
                summary=_summary(signal_id),
                signal_rows=[_row()],
                quotes={"2330": _quote()},
                eligibility=_eligibility(),
                eligibility_coverage={},
                now=_now(9, 1, 6),
            )
            == "registered"
        )

    exit_quote = _quote(bid=1_001.0, ask=1_002.0)
    exit_quote["minute_volume_lots"] = 10_000.0
    exit_quote["bid_volume"] = 10_000.0
    engine.process_quotes(
        quotes={"2330": exit_quote},
        now=_now(13, 24),
        markets=[first.market],
    )

    assert engine.state["modes"][first.market]["open_position_count"] == 0
    assert engine.state["modes"][second.market]["open_position_count"] == 1


def test_process_quotes_can_defer_state_persistence_for_historical_replay(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    engine = TwDayTradeSimulationEngine(state_dir)
    engine.state["modes"] = {
        "tw_day_trade_100m": {
            "market": "tw_day_trade_100m",
            "initial_capital_twd": 100_000_000.0,
            "positions": {},
        }
    }

    engine.process_quotes(quotes={}, now=_now(9, 2), persist=False)

    assert engine.state["modes"]["tw_day_trade_100m"]["last_mark_at"].startswith(
        "2026-08-13T09:02"
    )
    assert not (state_dir / "state.json").exists()


def test_strategy_mark_ledger_keeps_exact_right_labelled_session_window(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    engine = TwDayTradeSimulationEngine(state_dir)
    engine.state["modes"] = {
        "tw_day_trade": {
            "market": "tw_day_trade",
            "session_date": "2026-08-13",
            "initial_capital_twd": 10_000_000.0,
            "positions": {},
        }
    }

    engine._mark_mode("tw_day_trade", _now(9, 0, 12), {})
    assert engine.state["modes"]["tw_day_trade"]["last_mark_at"].startswith(
        "2026-08-13T09:00:12"
    )
    assert not engine.marks_path.exists()

    engine._mark_mode("tw_day_trade", _now(9, 1), {})
    engine._mark_mode("tw_day_trade", _now(13, 30), {})
    engine._mark_mode("tw_day_trade", _now(13, 31), {})
    marks = [json.loads(line) for line in engine.marks_path.read_text().splitlines()]
    assert [row["minute"] for row in marks] == [
        "2026-08-13T09:01+08:00",
        "2026-08-13T13:30+08:00",
    ]


def test_historical_replay_ledgers_flush_once_at_session_boundary(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    engine = TwDayTradeSimulationEngine(state_dir)
    engine.begin_deferred_ledger_writes()
    engine._event("historical_minute", recorded_at=_now(9, 2))

    assert not (state_dir / "events.jsonl").exists()

    engine.flush_deferred_ledger_writes()

    rows = [
        json.loads(line)
        for line in (state_dir / "events.jsonl").read_text().splitlines()
    ]
    assert [row["event"] for row in rows] == ["historical_minute"]


def test_dashboard_session_progress_exposes_market_retry_and_closing_auction() -> None:
    retry = _session_progress(
        observed=_now(13, 24, 30), mode_count=0, modes=[], marks=[]
    )
    auction = _session_progress(
        observed=_now(13, 25, 30), mode_count=0, modes=[], marks=[]
    )
    assert retry["phase"] == "force_exit"
    assert retry["next_milestone_label"] == "13:25 收盤集合競價"
    assert auction["phase"] == "closing_auction"
    assert auction["next_milestone_label"] == "13:30 撮合／帳務完成"


def test_dashboard_mark_progress_is_complete_after_all_modes_are_durably_flat() -> None:
    modes = [
        {
            "market": f"mode-{idx}",
            "session_date": "2026-08-13",
            "open_position_count": 0,
            "residual_conversion_completed_at": "2026-08-13T13:30:00+08:00",
        }
        for idx in range(3)
    ]
    marks = [
        {"market": f"mode-{idx}", "minute": "2026-08-13T10:00+08:00"}
        for idx in range(3)
    ]

    progress = _session_progress(
        observed=_now(13, 31), mode_count=3, modes=modes, marks=marks
    )

    assert progress["mark_tracking_complete"] is True
    assert progress["mark_tracking_completed_modes"] == 3
    assert progress["observed_mode_minutes"] == 3
    assert progress["expected_mode_minutes"] == 3
    assert progress["mark_progress_ratio"] == 1.0


def test_engine_publishes_one_compact_revision_after_related_state_files(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")

    engine.update_readiness([spec], now=_now(8, 59))

    receipt = load_service_sync(engine.state_dir)
    assert receipt is not None
    revision = receipt["state_revision"]
    content_revision = receipt["content_revision"]
    assert receipt["enabled_markets"] == [spec.market]
    assert receipt["ledger_integrity_ready"] is True
    assert receipt["modes"][spec.market]["checkpoint_ready"] is True
    for filename in ("state.json", "status.json", "positions.json"):
        payload = json.loads((engine.state_dir / filename).read_text(encoding="utf-8"))
        assert payload["state_revision"] == revision
    status = json.loads((engine.state_dir / "status.json").read_text(encoding="utf-8"))
    projection = validated_shioaji_monitor_projection(status, engine.state_path)
    assert projection is not None
    assert projection["mode_count"] == len(engine.state["modes"])
    assert projection["benchmark_count"] == len(engine.state["benchmarks"])

    engine.update_readiness([spec], now=_now(8, 59, 30))
    heartbeat = load_service_sync(engine.state_dir)
    assert heartbeat is not None
    assert heartbeat["state_revision"] == revision + 1
    assert heartbeat["content_revision"] == content_revision


@pytest.mark.parametrize("change", ["state_ahead", "status_ahead", "different_run", "content_ahead", "missing_receipt"])
def test_dashboard_strict_commit_read_rejects_unpublished_state(tmp_path, verified_dashboard_calendar, change):
    from stockagent.live.tw_day_trade_dashboard import DashboardSnapshotChanged

    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    if change == "missing_receipt":
        engine.service_sync_path.unlink()
    else:
        path = engine.status_path if change == "status_ahead" else engine.state_path
        payload = json.loads(path.read_bytes())
        if change == "different_run":
            payload["engine_run_id"] = "uncommitted-run"
        elif change == "content_ahead":
            payload["dashboard_content_revision"] += 1
        else:
            payload["state_revision"] += 1
        path.write_text(json.dumps(payload))
    with pytest.raises(DashboardSnapshotChanged, match="commit"):
        build_dashboard_snapshot(state_dir=engine.state_dir, now=_now(8, 59),
            include_ledger_session_dates=False, require_committed_revision=True)


@pytest.mark.parametrize("change", ["commit", "rewrite_preserved_mtime", "replace", "heartbeat"])
def test_dashboard_strict_commit_read_fences_mutation_but_not_liveness(
    tmp_path, verified_dashboard_calendar, monkeypatch, change,
):
    from stockagent.live.tw_day_trade_dashboard import DashboardSnapshotChanged

    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    original = dashboard_module._unattended_guardian_status

    def mutate(**kwargs):
        if change == "commit":
            engine.update_readiness([spec], now=_now(8, 59, 1))
        elif change == "heartbeat":
            engine.publish_liveness(_now(8, 59, 1))
        else:
            path = engine.state_path
            before = path.stat()
            if change == "replace":
                replacement = path.with_suffix(".next")
                replacement.write_bytes(path.read_bytes())
                replacement.replace(path)
            else:
                path.write_bytes(path.read_bytes())
                os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        return original(**kwargs)

    monkeypatch.setattr(dashboard_module, "_unattended_guardian_status", mutate)
    kwargs = dict(state_dir=engine.state_dir, now=_now(8, 59, 1),
        include_ledger_session_dates=False, require_committed_revision=True)
    if change == "heartbeat":
        payload = build_dashboard_snapshot(**kwargs)
        assert payload["service_sync"]["state_revision"] == engine.state["state_revision"]
    else:
        with pytest.raises(DashboardSnapshotChanged, match="commit"):
            build_dashboard_snapshot(**kwargs)


def test_captured_compact_snapshot_is_as_of_one_durable_commit(tmp_path, verified_dashboard_calendar, monkeypatch):
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    previous = engine.state["state_revision"]
    original = dashboard_module._available_session_dates

    def newer_state_only(*args, **kwargs):
        result = original(*args, **kwargs)
        engine.update_readiness([spec], now=_now(8, 59, 1))
        return result

    monkeypatch.setattr(dashboard_module, "_available_session_dates", newer_state_only)
    payload = build_dashboard_snapshot(state_dir=engine.state_dir, now=_now(8, 59, 1),
        include_ledger_session_dates=False, require_committed_revision=True, captured_commit_as_of=True)
    assert payload["_captured_commit_as_of"] is True
    assert payload["service_sync"]["state_revision"] == previous
    assert engine.state["state_revision"] > previous


def test_captured_compact_snapshot_matches_strict_projection_without_concurrent_writes(tmp_path, verified_dashboard_calendar):
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    kwargs = dict(state_dir=engine.state_dir, now=_now(8, 59),
                  include_ledger_session_dates=False, require_committed_revision=True)
    strict = build_dashboard_snapshot(**kwargs)
    captured = build_dashboard_snapshot(**kwargs, captured_commit_as_of=True)
    assert captured.pop("_captured_commit_as_of") is True
    assert captured == strict


def test_captured_compact_snapshot_retry_is_bounded_and_never_bypasses_validation(tmp_path, monkeypatch):
    from stockagent.live.tw_day_trade_dashboard import DashboardSnapshotChanged
    calls = []
    expected = ({"identity": 1}, {"state": 1}, {"status": 1})

    def transient(root):
        calls.append(root)
        if len(calls) < 4:
            raise DashboardSnapshotChanged("transient commit")
        return expected

    monkeypatch.setattr(dashboard_module.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(dashboard_module, "_capture_committed_snapshot_inputs_once", transient)
    assert dashboard_module._capture_committed_snapshot_inputs(tmp_path) == expected
    assert len(calls) == 4
    calls.clear()
    def corrupt(root):
        calls.append(root)
        raise DashboardSnapshotChanged("permanent corruption")
    monkeypatch.setattr(dashboard_module, "_capture_committed_snapshot_inputs_once", corrupt)
    with pytest.raises(DashboardSnapshotChanged, match="permanent corruption"):
        dashboard_module._capture_committed_snapshot_inputs(tmp_path)
    assert len(calls) == 16


def test_captured_compact_snapshot_unsupported_layout_uses_existing_strict_reader(
    tmp_path, verified_dashboard_calendar, monkeypatch,
):
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    def unsupported(_root):
        raise dashboard_module._CapturedSnapshotUnsupported("mode object layout")
    monkeypatch.setattr(dashboard_module, "_capture_committed_snapshot_inputs", unsupported)
    payload = build_dashboard_snapshot(state_dir=engine.state_dir, now=_now(8, 59),
        include_ledger_session_dates=False, require_committed_revision=True, captured_commit_as_of=True)
    assert "_captured_commit_as_of" not in payload
    assert payload["service_sync"]["state_revision"] == engine.state["state_revision"]


@pytest.mark.parametrize("change", ["journal", "journal_rewrite", "journal_replace", "journal_commit", "owner", "preopen"])
def test_captured_compact_snapshot_rejects_unrelated_source_or_owner_change(
    tmp_path, verified_dashboard_calendar, monkeypatch, change,
):
    from stockagent.live.tw_day_trade_dashboard import DashboardSnapshotChanged
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    if change in {"journal_rewrite", "journal_replace", "journal_commit"}:
        engine.events_path.write_bytes(b'{"event":"existing"}\n')
        engine._persist(_now(8, 59))
    preopen = tmp_path / "preopen.json"
    preopen.write_text("{}")
    original = dashboard_module._available_session_dates

    def mutate(*args, **kwargs):
        result = original(*args, **kwargs)
        if change in {"journal", "journal_commit"}:
            with engine.events_path.open("ab") as handle:
                handle.write(b'{"event":"uncommitted"}\n')
            if change == "journal_commit":
                engine._persist(_now(8, 59, 1))
        elif change == "journal_rewrite":
            previous = engine.events_path.stat()
            engine.events_path.write_bytes(engine.events_path.read_bytes())
            os.utime(engine.events_path, ns=(previous.st_atime_ns, previous.st_mtime_ns))
        elif change == "journal_replace":
            replacement = engine.events_path.with_suffix(".replacement")
            replacement.write_bytes(engine.events_path.read_bytes())
            replacement.replace(engine.events_path)
        elif change == "owner":
            engine._engine_run_id = "different-engine-run"
            engine._persist(_now(8, 59, 1))
        else:
            preopen.write_text('{"changed":true}')
        return result

    monkeypatch.setattr(dashboard_module, "_available_session_dates", mutate)
    with pytest.raises(DashboardSnapshotChanged, match="commit"):
        build_dashboard_snapshot(state_dir=engine.state_dir, now=_now(8, 59, 1),
            preopen_readiness_path=preopen, include_ledger_session_dates=False,
            require_committed_revision=True, captured_commit_as_of=True)


def test_captured_compact_snapshot_rejects_projection_replacement_without_receipt(tmp_path, verified_dashboard_calendar):
    from stockagent.live.tw_day_trade_dashboard import DashboardSnapshotChanged
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    replacement = engine.state_path.with_suffix(".replacement")
    replacement.write_bytes(engine.state_path.read_bytes())
    replacement.replace(engine.state_path)
    with pytest.raises(DashboardSnapshotChanged, match="projection"):
        build_dashboard_snapshot(state_dir=engine.state_dir, now=_now(8, 59),
            include_ledger_session_dates=False, require_committed_revision=True, captured_commit_as_of=True)


@pytest.mark.parametrize("overnight", [False, True])
def test_config_error_does_not_retire_or_erase_an_existing_account(tmp_path: Path, overnight: bool) -> None:
    from stockagent.live.tw_overnight_simulation import TwOvernightSimulationEngine

    engine_type = TwOvernightSimulationEngine if overnight else TwDayTradeSimulationEngine
    ready = _spec(tmp_path)
    failed = replace(ready, market="failed-config", label="保留的模型")
    engine = engine_type(tmp_path / "state")
    roster = [ready.market, failed.market]
    engine.update_readiness([ready, failed], now=_now(8, 59), configured_markets=roster)
    prior = dict(engine.state["modes"][failed.market])
    ledger_bytes = {name: (engine.state_dir / name).read_bytes()
                    for name in ("orders.jsonl", "fills.jsonl", "events.jsonl")
                    if (engine.state_dir / name).is_file()}

    for second in (1, 2):
        engine.update_readiness([ready], now=_now(8, 59, second), configured_markets=roster,
                                errors={failed.market: "ValueError: invalid experiment field"})
        mode = engine.state["modes"][failed.market]
        assert engine.state["enabled_markets"] == roster
        assert mode["configured_enabled"] is True
        assert mode["readiness_error"] == "ValueError: invalid experiment field"
        assert mode["engine_status"] == "blocked_mode_configuration"
        unchanged = set(prior) - {"configured_enabled", "readiness_error", "engine_status"}
        assert {key: mode[key] for key in unchanged} == {key: prior[key] for key in unchanged}
        status = json.loads(engine.status_path.read_text())
        assert failed.market in status["modes"]
        assert status["health"] == "blocked"
        assert status["configuration_errors"] == {failed.market: "ValueError: invalid experiment field"}
        assert load_service_sync(engine.state_dir)["enabled_markets"] == roster

    assert ledger_bytes == {name: (engine.state_dir / name).read_bytes() for name in ledger_bytes}
    engine.update_readiness([ready, failed], now=_now(8, 59, 3), configured_markets=roster)
    assert engine.state["configuration_errors"] == {}
    assert engine.state["modes"][failed.market]["readiness_error"] is None
    engine.update_readiness([ready], now=_now(8, 59, 4), configured_markets=[ready.market])
    assert engine.state["modes"][failed.market]["configured_enabled"] is False
    assert engine.state["modes"][failed.market]["initial_capital_twd"] == failed.initial_capital_twd


@pytest.mark.parametrize("roster", [[], ["tw_day_trade_unit", "tw_day_trade_unit"], [""], "tw_day_trade_unit"])
def test_invalid_config_roster_cannot_mutate_readiness(tmp_path: Path, roster) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    before = json.dumps(engine.state, sort_keys=True)
    with pytest.raises(ValueError, match="configured market roster"):
        engine.update_readiness([spec], now=_now(8, 59), configured_markets=roster)
    assert json.dumps(engine.state, sort_keys=True) == before


def test_idle_liveness_does_not_rewrite_or_advance_paper_ledger(tmp_path: Path, verified_dashboard_calendar) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    before = {
        filename: (engine.state_dir / filename).read_bytes()
        for filename in ("state.json", "positions.json", "status.json")
    }
    committed = load_service_sync(engine.state_dir)
    assert committed is not None

    engine.publish_liveness(_now(8, 59, 30))
    alive = load_service_sync(engine.state_dir)
    assert alive is not None
    assert alive["state_revision"] == committed["state_revision"]
    assert alive["content_revision"] == committed["content_revision"]
    assert alive["published_at"] == committed["published_at"]
    assert alive["heartbeat_at"] == _now(8, 59, 30).isoformat(timespec="milliseconds")
    assert {
        filename: (engine.state_dir / filename).read_bytes()
        for filename in before
    } == before

    revision = build_dashboard_revision(
        state_dir=engine.state_dir,
        now=_now(8, 59, 30).astimezone(ZoneInfo("UTC")),
    )
    assert revision["engine_age_seconds"] == 0
    assert revision["engine_published_at"] == committed["published_at"]
    assert revision["engine_heartbeat_at"] == alive["heartbeat_at"]

    engine.publish_liveness(_now(8, 59, 45))
    current = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(8, 59, 45),
        include_ledger_session_dates=False,
    )
    status = json.loads((engine.state_dir / "status.json").read_text(encoding="utf-8"))
    assert current["health"] == status["health"]
    assert current["source_age_seconds"] == 0
    assert current["source_commit_age_seconds"] == 45
    assert current["source_updated_at"] != current["source_commit_updated_at"]

    alive = load_service_sync(engine.state_dir)
    assert alive is not None
    alive["engine_run_id"] = "different-run"
    engine.service_sync_path.write_text(json.dumps(alive), encoding="utf-8")
    stale = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(8, 59, 45),
        include_ledger_session_dates=False,
    )
    assert stale["health"] == "stale"

    alive["state_revision"] += 1
    engine.service_sync_path.write_text(json.dumps(alive), encoding="utf-8")
    with pytest.raises(RuntimeError, match="commit is not current"):
        engine.publish_liveness(_now(8, 59, 40))


def test_engine_quarantines_interrupted_signal_commit_after_restart(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    engine._event(
        "signal_commit_started",
        recorded_at=_now(9, 0, 1),
        market=spec.market,
        session_date=_now(9, 0, 1).date().isoformat(),
        signal_id="interrupted-signal",
    )

    restarted = TwDayTradeSimulationEngine(engine.state_dir)
    restarted.update_readiness([spec], now=_now(9, 0, 2))
    mode = restarted.state["modes"][spec.market]
    status = json.loads(restarted.status_path.read_text(encoding="utf-8"))
    sync = json.loads(restarted.service_sync_path.read_text(encoding="utf-8"))

    assert mode["engine_status"] == "critical_ledger_state_divergence"
    assert mode["ledger_state_divergence"] == {
        "kind": "signal_commit_started_without_registration",
        "signal_id": "interrupted-signal",
        "session_date": "2026-08-13",
        "detected_at": mode["ledger_state_divergence"]["detected_at"],
    }
    assert status["health"] == "critical"
    assert status["ledger_integrity"]["ready"] is False
    assert sync["ledger_integrity_ready"] is False


def test_appended_older_history_does_not_replace_latest_live_commit(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    engine._event(
        "signal_commit_started",
        recorded_at=datetime(2026, 8, 12, 9, 1, tzinfo=TAIPEI),
        market=spec.market,
        session_date="2026-08-12",
        signal_id="historical-signal",
    )
    engine._event(
        "signal_registered",
        recorded_at=datetime(2026, 8, 12, 9, 1, 1, tzinfo=TAIPEI),
        market=spec.market,
        session_date="2026-08-12",
        signal_id="historical-signal",
    )

    restarted = TwDayTradeSimulationEngine(engine.state_dir)

    mode = restarted.state["modes"][spec.market]
    assert mode.get("ledger_state_divergence") is None
    assert mode["signal_id"] == "signal-1"


def test_dashboard_revision_proves_discord_ack_and_hides_disabled_mode(
    tmp_path: Path, verified_dashboard_calendar,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.state.setdefault("modes", {})["retired_mode"] = {
        "market": "retired_mode",
        "label": "retired",
        "initial_capital_twd": 1_000_000.0,
        "total_equity_twd": 1_000_000.0,
        "positions": {},
    }
    engine.update_readiness([spec], now=_now(8, 59))
    receipt = load_service_sync(engine.state_dir)
    assert receipt is not None
    bot_status = tmp_path / "service_status.json"
    bot_status.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "updated_at": _now(8, 59).isoformat(),
                "discord_connected": True,
                "engine_state_revision": receipt["state_revision"],
                "day_trade_markets": [spec.market],
            }
        ),
        encoding="utf-8",
    )

    sync = build_dashboard_revision(
        state_dir=engine.state_dir,
        discord_service_status_path=bot_status,
        now=_now(8, 59).astimezone(ZoneInfo("UTC")),
    )
    snapshot = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(8, 59).astimezone(ZoneInfo("UTC")),
    )
    compact = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(8, 59).astimezone(ZoneInfo("UTC")),
        include_position_rows=False,
    )

    assert sync["synchronized"] is True
    assert sync["status"] == "synchronized"
    assert sync["revision_lag"] == 0
    assert [row["market"] for row in snapshot["modes"]] == [spec.market]
    assert snapshot["ledger_integrity"]["ready"] is True
    assert snapshot["position_rows_included"] is True
    assert compact["position_rows_included"] is False
    assert compact["positions"] == []


def test_latency_separates_first_artifact_detection_from_source_recovery(tmp_path: Path) -> None:
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    published = _now(9, 0, 2)
    detected = published + timedelta(milliseconds=2)
    attempted = detected + timedelta(seconds=520)
    engine.record_latency_sample(
        market="test", signal_id="original-immutable", result="registered",
        summary={"signal_ready_at": published.isoformat(), "artifact_published_at": published.isoformat()},
        consumer_detected_at=detected, signal_commit_attempt_at=attempted,
        source_recovery_wait_reason="missed_opening_0901_source",
        ledger_persisted_at=attempted + timedelta(milliseconds=5),
        executor_quote_fetch_ms=1, eligibility_load_ms=1, ledger_compute_persist_ms=3,
    )
    record = json.loads(engine.latency_path.read_text().strip())
    assert record["stages"]["artifact_discovery_ms"] == 2.0
    assert record["stages"]["source_recovery_wait_ms"] == 520_000.0
    assert record["ready_to_ledger_ms"] == 520_007.0
    assert record["bottleneck_stage"] == "source_recovery_wait_ms"
    assert record["latency_stage_contract"] == "first_pointer_detection_then_retry_wait_v2"
    assert record["simulation_only"] is True


def test_execution_progress_follows_durable_state_and_unchanged_marks_do_not_fsync(tmp_path, monkeypatch):
    import stockagent.live.tw_day_trade_simulation as module
    spec = _spec(tmp_path)
    clock = _now(11, 5)
    engine = TwDayTradeSimulationEngine(tmp_path / "state", publication_clock=lambda: clock)
    engine.update_readiness([spec], now=_now(8, 59))
    mode = engine.state["modes"][spec.market]
    mode.update(signal_id="new-signal", session_date=clock.date().isoformat(),
                processed_signal_ids=["new-signal"], entry_completed_at=_now(9, 1).isoformat(),
                entry_requested_shares=1000, entry_filled_shares=1000, entry_unfilled_shares=0,
                pending_entry_shares=0, pending_entry_source_count=0, pending_entry_orders={},
                entry_fill_outcome="filled", entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET)
    original_append = module._append_jsonl_many
    writes = []

    def append(path, rows):
        if path == engine.execution_latency_path:
            # Actual commit order: ledger/state first, measured observer second.
            durable = json.loads(engine.state_path.read_text())
            assert durable["state_revision"] == rows[0]["state_revision"]
            assert durable["modes"][spec.market]["entry_filled_shares"] == 1000
            writes.append(len(rows))
        original_append(path, rows)

    monkeypatch.setattr(module, "_append_jsonl_many", append)
    engine._persist(_now(9, 1))
    record = json.loads(engine.execution_latency_path.read_text().strip())
    assert record["recorded_at"] == clock.isoformat(timespec="microseconds")
    assert record["clock_basis"] == "engine_publication_clock_not_economic_event"
    assert record["all_target_complete"] is True
    assert record["first_fill_observed_this_commit"] is True
    engine._persist(_now(9, 2))
    assert writes == [1]
    assert mode["entry_filled_shares"] == 1000
    assert engine.last_persist_metrics["execution_observer_rows"] == 0


def test_execution_observer_failure_cannot_fail_committed_accounting_or_liquidation(tmp_path, monkeypatch):
    import stockagent.live.tw_day_trade_simulation as module
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state", publication_clock=lambda: _now(11, 5))
    engine.update_readiness([spec], now=_now(8, 59))
    mode = engine.state["modes"][spec.market]
    mode.update(signal_id="new-signal", session_date="2026-08-13",
                processed_signal_ids=["new-signal"], entry_completed_at=_now(9, 1).isoformat(),
                entry_requested_shares=1000, entry_filled_shares=1000, entry_unfilled_shares=0,
                pending_entry_shares=0, pending_entry_source_count=0, pending_entry_orders={},
                entry_fill_outcome="filled", entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET)
    original_append = module._append_jsonl_many

    def fail_observer(path, rows):
        if path == engine.execution_latency_path:
            raise OSError("observer-disk-error")
        original_append(path, rows)

    monkeypatch.setattr(module, "_append_jsonl_many", fail_observer)
    engine._persist(_now(9, 1))
    assert engine.last_persist_metrics["execution_observer_error"] == "OSError"
    assert json.loads(engine.state_path.read_text())["modes"][spec.market]["entry_filled_shares"] == 1000
    monkeypatch.setattr(module, "_append_jsonl_many", original_append)
    engine._persist(_now(9, 2))
    assert len(engine.execution_latency_path.read_text().splitlines()) == 1


def test_dashboard_reports_measured_input_to_ledger_latency(tmp_path: Path, verified_dashboard_calendar) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    for index, elapsed in enumerate((100, 300), start=1):
        started = _now(9, 0, index)
        engine.record_latency_sample(
            market=spec.market,
            signal_id=f"signal-{index}",
            result="registered",
            summary={
                "signal_started_at": started.isoformat(timespec="microseconds"),
                "signal_ready_at": started.isoformat(timespec="microseconds"),
                "artifact_published_at": started.isoformat(timespec="microseconds"),
                "live_latency": {
                    "quote_fetch_ms": 20.0,
                    "model_inference_ms": 30.0,
                    "compute_before_publish_ms": 40.0,
                    "artifact_publish_ms": 5.0,
                },
            },
            consumer_detected_at=started,
            ledger_persisted_at=started.replace(microsecond=elapsed * 1_000),
            executor_quote_fetch_ms=50.0,
            eligibility_load_ms=10.0,
            ledger_compute_persist_ms=15.0,
            opening_signal_batch_wait_ms=40.0,
            opening_signal_batch_mode_count=3,
            opening_signal_batch_expected_mode_count=3,
            opening_signal_batch_complete=True,
            state_publication={"schema_version": 1, "state_revision": 1, "total_ms": 3.0,
                               "projection_fingerprint_ms": 0.5, "files": []},
        )

    payload = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(10, 0).astimezone(ZoneInfo("UTC")),
    )
    latency = payload["latency"]
    assert latency["sample_count"] == 2
    assert latency["latest_ms"] == pytest.approx(300.0)
    assert latency["p50_ms"] == pytest.approx(200.0)
    assert latency["p95_ms"] == pytest.approx(290.0)
    assert latency["max_ms"] == pytest.approx(300.0)
    assert latency["latest_bottleneck_stage"] == "executor_quote_fetch_ms"
    assert latency["not_external_order_or_venue_rtt"] is True
    opening = payload["opening_signal_latency"]
    assert opening["measurement_boundary"] == (
        "09:00_gate_to_local_quote_coverage_to_immutable_signal_ready"
    )
    assert opening["observed_mode_count"] == 1
    assert opening["expected_mode_count"] == 1
    assert opening["complete"] is True
    assert opening["modes"][0]["state_publication"]["total_ms"] == 3.0
    assert opening["first_ready_ms"] == pytest.approx(1_000.0)
    assert opening["final_ready_ms"] == pytest.approx(1_000.0)
    latest_receipt = json.loads(
        (engine.state_dir / "latency.jsonl")
        .read_text(encoding="utf-8")
        .splitlines()[-1]
    )
    assert latest_receipt["opening_signal_batch"] == {
        "observed_mode_count": 3,
        "expected_mode_count": 3,
        "complete": True,
        "single_causal_quote_request": True,
    }
    assert latest_receipt["stages"]["opening_signal_batch_wait_ms"] == 40.0


@pytest.mark.parametrize("offset_ms,result,expected", [
    (800, "registered", True),
    (1001, "registered", False),
    (800, "already_processed", False),
])
def test_registration_latency_slo_is_one_second_not_full_target(
    tmp_path: Path, offset_ms: int, result: str, expected: bool,
) -> None:
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    gate = _now(9, 0)
    engine.record_latency_sample(
        market="mode", signal_id="signal", result=result,
        summary={"signal_started_at": gate.isoformat(), "signal_ready_at": gate.isoformat(),
                 "artifact_published_at": gate.isoformat(), "live_latency": {
                     "pre_quote_prepare_ms": 0.0, "quote_fetch_ms": 0.0,
                     "model_inference_ms": 10.0, "compute_before_publish_ms": 10.0,
                     "artifact_publish_ms": 0.0}},
        consumer_detected_at=gate, ledger_persisted_at=gate + timedelta(milliseconds=offset_ms),
        executor_quote_fetch_ms=0.0, eligibility_load_ms=0.0, ledger_compute_persist_ms=0.0,
    )
    row = json.loads(engine.latency_path.read_text().splitlines()[-1])
    assert row["opening_commit_slo_ms"] == 1000.0
    assert row["opening_commit_slo_contract"] == "one_mode_signal_registration_only_not_full_target_v1"
    assert row["opening_commit_slo_met"] is expected
    assert row["stages"]["signal_pre_quote_prepare_ms"] == 0.0
    assert row["stages"]["signal_quote_fetch_ms"] == 0.0
    assert row["stages"]["artifact_publish_ms"] == 0.0
    assert row["stages"]["signal_other_compute_ms"] is None


def test_registration_latency_does_not_treat_missing_quote_as_zero(tmp_path: Path) -> None:
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    gate = _now(9, 0)
    engine.record_latency_sample(
        market="mode", signal_id="signal", result="registered",
        summary={"signal_started_at": gate.isoformat(), "signal_ready_at": gate.isoformat(),
                 "live_latency": {"model_inference_ms": 3.0, "compute_before_publish_ms": 10.0}},
        consumer_detected_at=gate, ledger_persisted_at=gate,
        executor_quote_fetch_ms=0.0, eligibility_load_ms=0.0, ledger_compute_persist_ms=0.0,
    )
    row = json.loads(engine.latency_path.read_text().splitlines()[-1])
    assert row["stages"]["signal_quote_fetch_ms"] is None
    assert row["stages"]["signal_other_compute_ms"] is None


def test_opening_latency_compares_only_the_same_mode_set() -> None:
    def row(day: str, market: str, ready_second: int) -> dict[str, object]:
        return {
            "result": "registered",
            "market": market,
            "session_date": day,
            "signal_started_at": f"{day}T09:00:00.100000+08:00",
            "signal_ready_at": f"{day}T09:00:{ready_second:02d}+08:00",
        }

    rows = [
        row("2026-08-12", "mode-a", 8),
        row("2026-08-13", "mode-a", 7),
        row("2026-08-13", "mode-b", 9),
    ]
    incomparable = dashboard_module._opening_signal_latency_summary(
        rows,
        expected_markets=["mode-a", "mode-b"],
        session_date="2026-08-13",
    )
    assert incomparable["previous_session_date"] is None
    assert incomparable["change_vs_previous_ms"] is None

    rows.append(row("2026-08-12", "mode-b", 10))
    comparable = dashboard_module._opening_signal_latency_summary(
        rows,
        expected_markets=["mode-a", "mode-b"],
        session_date="2026-08-13",
    )
    assert comparable["previous_session_date"] == "2026-08-12"
    assert comparable["change_vs_previous_ms"] == pytest.approx(-1_000.0)
    assert comparable["improved_vs_previous"] is True


def test_opening_latency_uses_dedicated_source_and_stage_telemetry() -> None:
    rows = [
        {
            "schema_version": 2,
            "source": "discord_scheduled_signal",
            "status": "ready",
            "session_date": "2026-09-09",
            "market": "mode-a",
            "signal_id": "signal-a",
            "gate_at": "2026-09-09T09:00:00+08:00",
            "signal_started_at": "2026-09-09T09:00:00.050000+08:00",
            "signal_ready_at": "2026-09-09T09:00:00.800000+08:00",
            "ready_from_open_ms": 800.0,
            "source_ready_from_open_ms": 300.0,
            "source_ready_to_signal_ms": 500.0,
            "stages": {
                "scheduler_wake_ms": 20.0,
                "signal_quote_fetch_ms": 250.0,
                "model_inference_ms": 40.0,
            },
            "quote_transport": {"server_provider_fetch_ms": 200.0},
        },
        {
            "schema_version": 2,
            "source": "discord_scheduled_signal",
            "status": "ready",
            "session_date": "2026-09-09",
            "market": "mode-b",
            "gate_at": "2026-09-09T09:00:00+08:00",
            "signal_started_at": "2026-09-09T09:00:00.810000+08:00",
            "signal_ready_at": "2026-09-09T09:00:01.200000+08:00",
            "ready_from_open_ms": 1_200.0,
            "source_ready_from_open_ms": 300.0,
            "source_ready_to_signal_ms": 900.0,
            "stages": {"model_lock_queue_ms": 10.0, "model_inference_ms": 60.0},
        },
        {
            "schema_version": 2,
            "source": "discord_scheduled_signal",
            "status": "failed",
            "session_date": "2026-09-09",
            "market": "mode-b",
            "recorded_at": "2026-09-09T09:00:00.500000+08:00",
            "error_type": "TimeoutError",
        },
        {
            "schema_version": 1,
            "result": "registered",
            "session_date": "2026-09-09",
            "market": "mode-a",
            "signal_id": "signal-a",
            "signal_started_at": "2026-09-09T09:00:00.050000+08:00",
            "signal_ready_at": "2026-09-09T09:00:00.800000+08:00",
            "artifact_published_at": "2026-09-09T09:00:00.825000+08:00",
            "ledger_persisted_at": "2026-09-09T09:00:01.400000+08:00",
            "input_to_ledger_ms": 1_350.0,
            "ready_to_ledger_ms": 600.0,
            "stages": {"artifact_discovery_ms": 600.0},
        },
    ]

    summary = dashboard_module._opening_signal_latency_summary(
        rows,
        expected_markets=["mode-a", "mode-b"],
        session_date="2026-09-09",
    )

    assert summary["schema_version"] == 2
    assert summary["goal_ms"] == 1_000.0
    assert summary["first_ready_ms"] == 800.0
    assert summary["final_ready_ms"] == 1_200.0
    assert summary["first_source_ready_ms"] == 300.0
    assert summary["source_ready_to_signal_p50_ms"] == 700.0
    assert summary["first_signal_goal_met"] is True
    assert summary["all_modes_goal_met"] is False
    assert summary["failure_count"] == 1
    assert summary["modes"][0]["bottleneck_stage"] == "artifact_discovery_ms"
    assert summary["modes"][0]["input_to_ledger_ms"] == 1_350.0
    assert summary["modes"][0]["ledger_from_0900_ms"] == 1_400.0
    assert summary["ledger_observed_mode_count"] == 1
    assert summary["ledger_complete"] is False
    assert summary["final_ledger_ms"] is None
    assert summary["latest_observed_ledger_ms"] == 1_400.0
    assert summary["all_ledgers_goal_met"] is False
    assert summary["modes"][0]["telemetry_source"] == (
        "opening_attempt_v2+executor_latency_v1"
    )


def test_delayed_scheduled_opening_is_measured_not_hidden_or_backdated() -> None:
    scheduled = {
        "source": "discord_scheduled_signal", "status": "ready", "market": "mode",
        "session_date": "2026-10-12", "signal_id": "late-scheduled",
        "gate_at": "2026-10-12T09:00:00+08:00",
        "signal_started_at": "2026-10-12T09:22:00+08:00",
        "signal_ready_at": "2026-10-12T09:22:00.200+08:00",
    }
    engine = {**scheduled, "source": "executor", "result": "registered",
              "ledger_persisted_at": "2026-10-12T09:22:00.400+08:00"}
    manual = {**engine, "market": "manual", "signal_id": "manual-signal"}
    summary = dashboard_module._opening_signal_latency_summary(
        [scheduled, engine, manual], expected_markets=["mode", "manual"], session_date="2026-10-12",
    )
    assert summary["observed_markets"] == ["mode"]
    assert summary["first_ready_ms"] == 1_320_200.0
    assert summary["modes"][0]["delayed_recovery"] is True
    assert summary["modes"][0]["ledger_from_0900_ms"] == 1_320_400.0
    assert summary["first_signal_goal_met"] is False
    assert summary["all_modes_goal_met"] is False


def test_opening_wait_reason_is_safe_current_and_keeps_failure_history() -> None:
    rows = [
        {"source": "discord_scheduled_signal", "status": "failed", "market": "mode",
         "session_date": "2026-10-12", "recorded_at": "2026-10-12T09:10:00+08:00",
         "error_type": "TWPublicSourceUpdatePending", "error_message": "private /local/path"},
        {"source": "discord_scheduled_signal", "status": "failed", "market": "mode",
         "session_date": "2026-10-12", "recorded_at": "2026-10-12T09:11:00+08:00",
         "error_type": "RuntimeError", "failure_stage": "input_validation",
         "error_message": "same-session TW model input coverage is not ready; retry immediately: observed_inputs=1890 required_inputs=2061 observed_quotes=2290 observed_opens=1889 active=2290 observed_no_prints=1 basis=session_open"},
    ]
    result = dashboard_module._opening_signal_latency_summary(
        list(reversed(rows)), expected_markets=["mode"], session_date="2026-10-12",
    )
    assert result["failure_count"] == 2
    failure = result["latest_failures"][0]
    assert failure["reason_code"] == "tw_opening_input_coverage_pending"
    assert failure["opening_input_coverage"] == {"active": 2290, "opens": 1889, "responses": 2290, "required": 2061, "no_prints": 1}
    assert "private /local/path" not in str(result)


def test_opening_ledger_latency_uses_real_commit_not_reconstructed_fill_time() -> None:
    row = {"result": "registered", "session_date": "2026-10-05", "market": "mode",
           "signal_id": "late", "signal_started_at": "2026-10-05T09:00:00+08:00",
           "signal_ready_at": "2026-10-05T09:00:14+08:00",
           "ledger_persisted_at": "2026-10-05T09:04:52.500000+08:00",
           "entry_completed_at": "2026-10-05T09:01:00+08:00"}
    summary = dashboard_module._opening_signal_latency_summary([row], expected_markets=["mode"], session_date="2026-10-05")
    assert summary["final_ready_ms"] == 14_000.0
    assert summary["ledger_complete"] is True
    assert summary["final_ledger_ms"] == 292_500.0
    assert summary["all_ledgers_goal_met"] is False
    missing = dashboard_module._opening_signal_latency_summary([], expected_markets=["mode"], session_date="2026-10-05")
    assert missing["ledger_observed_mode_count"] == 0
    assert missing["final_ledger_ms"] is None


def test_runner_reads_atomic_latest_signal_pointer(tmp_path: Path) -> None:
    from scripts.run_tw_day_trade_simulation import _LATEST_SIGNAL_CACHE, _latest_signal

    spec = _spec(tmp_path)
    output = spec.live_output_dir / "2026-08-13" / "signal-fast"
    output.mkdir(parents=True)
    summary_path = output / "summary.json"
    weights_path = output / "target_weights.parquet"
    execution_weights_path = output / "execution_weights.json"
    summary_path.write_text(
        json.dumps(
            {
                **_summary("signal-fast"),
                "market": spec.market,
                "asof_date": "2026-08-13 09:00:01",
                "signal_ready_at": _now(9, 0, 1).isoformat(),
                "artifact_published_at": _now(9, 0, 1).isoformat(),
            }
        ),
        encoding="utf-8",
    )
    pl.DataFrame([_row()]).write_parquet(weights_path)
    execution_weights_path.write_text(json.dumps({"schema_version": 1, "market": spec.market,
                                                  "signal_id": "signal-fast", "rows": [_row()]}))
    spec.live_output_dir.mkdir(parents=True, exist_ok=True)
    (spec.live_output_dir / "latest_signal.json").write_text(
        json.dumps(
            {
                "schema_version": 2,
                "market": spec.market,
                "signal_id": "signal-fast",
                "signal_ready_at": _now(9, 0, 1).isoformat(),
                "artifact_published_at": _now(9, 0, 1).isoformat(),
                "summary_path": str(summary_path),
                "weights_path": str(weights_path),
                "execution_weights_path": str(execution_weights_path),
            }
        ),
        encoding="utf-8",
    )
    _LATEST_SIGNAL_CACHE.clear()

    summary, rows = _latest_signal(spec, _now(9, 0, 1)) or ({}, [])

    assert summary["signal_id"] == "signal-fast"
    assert rows[0]["symbol"] == "2330"
    assert _LATEST_SIGNAL_CACHE


def test_opening_signal_batch_waits_for_all_modes_then_returns_once(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from scripts import run_tw_day_trade_simulation as runner

    base = _spec(tmp_path)
    specs = [
        replace(
            base,
            market=f"mode-{index}",
            live_output_dir=tmp_path / f"signals-{index}",
        )
        for index in range(3)
    ]
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.state["modes"] = {
        spec.market: {"market": spec.market, "processed_signal_ids": []}
        for spec in specs
    }
    available_at = {"mode-0": 0.0, "mode-1": 0.25, "mode-2": 0.5}

    class ClockWatcher:
        def __init__(self) -> None:
            self.elapsed = 0.0
            self.wait_calls = 0

        def monotonic(self) -> float:
            return self.elapsed

        def now(self) -> datetime:
            return _now(9, 0) + runner.timedelta(seconds=self.elapsed)

        def wait(self, seconds: float) -> bool:
            self.elapsed += seconds
            self.wait_calls += 1
            return True

    clock = ClockWatcher()

    def fake_latest(spec: ModeSpec, _observed: datetime):
        if clock.elapsed + 1e-9 < available_at[spec.market]:
            return None
        return ({"signal_id": f"signal-{spec.market}"}, [{"symbol": "2330"}])

    monkeypatch.setattr(runner, "_latest_signal", fake_latest)

    found, metadata = runner._collect_opening_signal_batch(
        specs,
        engine,
        _now(9, 0),
        signal_watcher=clock,
        max_wait_seconds=2.0,
        cutoff_seconds=12.0,
        poll_seconds=0.25,
        now_fn=clock.now,
        monotonic_fn=clock.monotonic,
    )

    assert set(found) == {spec.market for spec in specs}
    assert metadata["complete"] is True
    assert metadata["timed_out"] is False
    assert metadata["observed_mode_count"] == 3
    assert metadata["expected_mode_count"] == 3
    assert metadata["wait_ms"] == pytest.approx(500.0)
    assert metadata["wait_by_market_ms"]["mode-0"] == pytest.approx(500.0)
    assert metadata["wait_by_market_ms"]["mode-2"] == pytest.approx(0.0)
    assert clock.wait_calls == 2


def test_opening_signal_batch_times_out_without_blocking_ready_mode(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from scripts import run_tw_day_trade_simulation as runner

    base = _spec(tmp_path)
    specs = [
        replace(
            base,
            market=f"mode-{index}",
            live_output_dir=tmp_path / f"signals-{index}",
        )
        for index in range(2)
    ]
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.state["modes"] = {
        spec.market: {"market": spec.market, "processed_signal_ids": []}
        for spec in specs
    }

    class ClockWatcher:
        def __init__(self) -> None:
            self.elapsed = 0.0

        def monotonic(self) -> float:
            return self.elapsed

        def now(self) -> datetime:
            return _now(9, 0) + runner.timedelta(seconds=self.elapsed)

        def wait(self, seconds: float) -> bool:
            self.elapsed += seconds
            return False

    clock = ClockWatcher()
    monkeypatch.setattr(
        runner,
        "_latest_signal",
        lambda spec, _observed: (
            ({"signal_id": "signal-mode-0"}, [{"symbol": "2330"}])
            if spec.market == "mode-0"
            else None
        ),
    )

    found, metadata = runner._collect_opening_signal_batch(
        specs,
        engine,
        _now(9, 0),
        signal_watcher=clock,
        max_wait_seconds=0.5,
        cutoff_seconds=12.0,
        poll_seconds=0.25,
        now_fn=clock.now,
        monotonic_fn=clock.monotonic,
    )

    assert set(found) == {"mode-0"}
    assert metadata["complete"] is False
    assert metadata["timed_out"] is True
    assert metadata["wait_ms"] == pytest.approx(500.0)


def test_runner_engine_lock_rejects_a_second_state_writer(tmp_path: Path) -> None:
    from scripts.run_tw_day_trade_simulation import _acquire_engine_lock

    first = _acquire_engine_lock(tmp_path / "state")
    try:
        with pytest.raises(RuntimeError, match="live writer"):
            _acquire_engine_lock(tmp_path / "state")
    finally:
        first.close()
    second = _acquire_engine_lock(tmp_path / "state")
    second.close()


def test_runner_prefers_compact_execution_payload_over_parquet(tmp_path: Path) -> None:
    from scripts.run_tw_day_trade_simulation import _LATEST_SIGNAL_CACHE, _latest_signal

    spec = _spec(tmp_path)
    output = spec.live_output_dir / "2026-08-13" / "signal-compact"
    output.mkdir(parents=True)
    summary_path = output / "summary.json"
    weights_path = output / "target_weights.parquet"
    execution_weights_path = output / "execution_weights.json"
    summary_path.write_text(
        json.dumps(
            {
                **_summary("signal-compact"),
                "market": spec.market,
                "asof_date": "2026-08-13 09:00:01",
                "signal_ready_at": _now(9, 0, 1).isoformat(),
                "artifact_published_at": _now(9, 0, 1).isoformat(),
            }
        ),
        encoding="utf-8",
    )
    pl.DataFrame([_row()]).write_parquet(weights_path)
    execution_weights_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "market": spec.market,
                "signal_id": "signal-compact",
                "rows": [{**_row(), "symbol": "0050", "name": "元大台灣50"}],
            }
        ),
        encoding="utf-8",
    )
    spec.live_output_dir.mkdir(parents=True, exist_ok=True)
    (spec.live_output_dir / "latest_signal.json").write_text(
        json.dumps(
            {
                "schema_version": 2,
                "market": spec.market,
                "signal_id": "signal-compact",
                "signal_ready_at": _now(9, 0, 1).isoformat(),
                "artifact_published_at": _now(9, 0, 1).isoformat(),
                "summary_path": str(summary_path),
                "weights_path": str(weights_path),
                "execution_weights_path": str(execution_weights_path),
            }
        ),
        encoding="utf-8",
    )
    _LATEST_SIGNAL_CACHE.clear()

    summary, rows = _latest_signal(spec, _now(9, 0, 1)) or ({}, [])

    assert summary["signal_id"] == "signal-compact"
    assert rows[0]["symbol"] == "0050"
    assert summary["execution_weights_path"] == str(execution_weights_path)


def test_signal_pointer_watcher_wakes_on_atomic_publish(tmp_path: Path) -> None:
    from scripts.run_tw_day_trade_simulation import _SignalPointerWatcher

    watcher = _SignalPointerWatcher()
    watcher.configure([tmp_path])
    if not watcher.enabled:
        pytest.skip("Linux inotify is unavailable")
    temporary = tmp_path / "latest_signal.json.tmp"
    pointer = tmp_path / "latest_signal.json"
    temporary.write_text("{}", encoding="utf-8")
    os.replace(temporary, pointer)
    try:
        assert watcher.wait(0.5) is True
    finally:
        watcher.close()


def test_quote_wakeup_targets_include_unsized_source_waits_but_exclude_replay():
    from scripts.run_tw_day_trade_simulation import _causal_pending_quote_symbols
    from stockagent.live.tw_day_trade_simulation import ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET

    orders = {"2330": {"status": "working", "remaining_shares": 1000},
              "0050": {"status": "waiting_source", "sizing_pending": True},
              "2317": {"status": "working", "remaining_shares": 0},
              "6488": {"status": "cancelled", "remaining_shares": 1000}}
    modes = {"normal": {"entry_fill_policy": ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
                        "pending_entry_orders": orders},
             "replay": {"entry_fill_policy": "official_open_signal_0900_execute_0901_vwap",
                        "pending_entry_orders": {"9999": orders["2330"]}}}
    assert _causal_pending_quote_symbols(modes) == {"2330", "0050"}


def test_rebalance_reductions_wake_quotes_and_same_size_new_revision_rearms():
    from scripts.run_tw_day_trade_simulation import _causal_pending_quote_work
    from stockagent.live.tw_day_trade_simulation import ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET

    mode = {"entry_fill_policy": ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
        "session_date": "2026-10-27", "signal_id": "revision-1",
        "pending_entry_orders": {"0050": {"status": "waiting_source", "sizing_pending": True}},
        "pending_reduction_orders": {"2330": {"status": "working", "remaining_shares": 2000},
            "2317": {"status": "filled", "remaining_shares": 0}}}
    modes = {"mode": mode}
    first = _causal_pending_quote_work(modes)
    assert first[:2] == ({"0050", "2330"}, 2000)
    mode["last_mark_at"] = "metadata-only"
    assert _causal_pending_quote_work(modes) == first
    mode["signal_id"] = "revision-2"
    revised = _causal_pending_quote_work(modes)
    assert revised[:2] == first[:2] and revised[2] != first[2]
    mode["pending_entry_orders"].clear()
    assert _causal_pending_quote_work(modes)[:2] == ({"2330"}, 2000)
    # Configured policy must not turn an actual replay cohort into live work.
    mode["configured_entry_fill_policy"] = mode["entry_fill_policy"]
    mode["entry_fill_policy"] = "official_open_signal_0900_execute_0901_vwap"
    assert _causal_pending_quote_work(modes) == (set(), 0, ())


def test_signal_watcher_uses_quote_fd_without_inotify() -> None:
    from scripts.run_tw_day_trade_simulation import _SignalPointerWatcher
    from stockagent.live.quote_provider import StockQuoteWakeup

    watcher, wakeup = _SignalPointerWatcher(), StockQuoteWakeup()
    watcher.close()  # Portable timeout fallback may still use the quote pipe.
    try:
        if wakeup.fd is None:
            pytest.skip("nonblocking pipe unavailable")
        wakeup.arm({"2330"})
        wakeup.notify("2330", simtrade=False)
        assert watcher.wait(0.25, additional_fd=wakeup.fd) is True
        assert wakeup.consume() is True  # Watcher must not swallow quote events.
        assert watcher.wait(0.0, additional_fd=wakeup.fd) is False
    finally:
        watcher.close()
        wakeup.close()


def test_jsonl_batch_uses_one_durability_sync(tmp_path: Path, monkeypatch) -> None:
    from stockagent.live.tw_day_trade_simulation import _append_jsonl_many

    calls = 0
    real_fsync = os.fsync

    def counted_fsync(descriptor: int) -> None:
        nonlocal calls
        calls += 1
        real_fsync(descriptor)

    monkeypatch.setattr(os, "fsync", counted_fsync)
    path = tmp_path / "signals.jsonl"
    _append_jsonl_many(path, [{"row": idx} for idx in range(2_744)])

    assert calls == 1
    assert len(path.read_text(encoding="utf-8").splitlines()) == 2_744


def test_persist_group_keeps_file_barriers_and_durable_commit_order(tmp_path, monkeypatch):
    import stat
    import stockagent.live.tw_day_trade_simulation as module
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    actions = []
    real_fsync, real_replace = os.fsync, os.replace

    def sync(fd):
        actions.append("directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file")
        real_fsync(fd)

    def replace(source, target):
        actions.append(Path(target).name)
        real_replace(source, target)

    monkeypatch.setattr(module.os, "fsync", sync)
    monkeypatch.setattr(module.os, "replace", replace)
    engine._persist(_now(9, 0, 5))
    assert actions == ["file", "state.json", "file", "positions.json", "file",
                       "status.json", "directory", "file", "service_sync.json", "directory",
                       "file", "service_sync_durable_ack.json"]
    receipt = json.loads(engine.service_sync_path.read_text())
    assert set(receipt["journal_generations"]) == {
        "signals.jsonl", "orders.jsonl", "fills.jsonl", "events.jsonl",
        "marks.jsonl", "benchmark_marks.jsonl"}
    assert engine.last_persist_metrics["durability_contract"] == "file_fsync_group_directory_then_commit_marker_and_ack_v2"


@pytest.mark.parametrize("failure", [None, "marker_directory", "ack_file", "ack_replace"])
def test_post_fsync_ack_fences_marker_visibility_and_recovers(tmp_path, monkeypatch, failure):
    import stockagent.live.tw_day_trade_simulation as module
    from stockagent.live.tw_day_trade_service_sync import (
        SERVICE_SYNC_DURABLE_ACK_FILENAME, PaperReadChanged, committed_paper_read_guard,
    )
    engine = TwDayTradeSimulationEngine(tmp_path)
    engine._persist(_now(9, 0, 5))
    before = load_service_sync(tmp_path)
    ack_path = tmp_path / SERVICE_SYNC_DURABLE_ACK_FILENAME
    old_ack = ack_path.read_bytes()
    real_directory, real_atomic, real_replace = module._fsync_directory, module._atomic_json, os.replace
    directories = 0
    rejected_before_ack = []

    def directory(path):
        nonlocal directories
        directories += 1
        if directories == 2:
            # New marker is renamed, but its financial directory barrier has
            # not completed. Even identical content with a new revision must
            # not be acknowledged by the old hint.
            assert json.loads(engine.service_sync_path.read_bytes())["state_revision"] == before["state_revision"] + 1
            assert load_service_sync(tmp_path) is None
            with pytest.raises(PaperReadChanged):
                with committed_paper_read_guard(tmp_path):
                    pytest.fail("uncommitted reader body must not run")
            rejected_before_ack.append(True)
            if failure == "marker_directory":
                raise OSError("marker directory failed")
        real_directory(path)

    def atomic(path, payload, **kwargs):
        if path == ack_path:
            assert load_service_sync(tmp_path) is None
            if failure == "ack_file":
                raise OSError("ack file failed")
        return real_atomic(path, payload, **kwargs)

    def replace(source, target):
        if Path(target) == ack_path and failure == "ack_replace":
            raise OSError("ack replace failed")
        return real_replace(source, target)

    with monkeypatch.context() as scoped:
        scoped.setattr(module, "_fsync_directory", directory)
        scoped.setattr(module, "_atomic_json", atomic)
        scoped.setattr(module.os, "replace", replace)
        if failure:
            with pytest.raises(OSError):
                engine._persist(_now(9, 0, 6))
            assert load_service_sync(tmp_path) is None
            assert engine.last_persist_metrics is None
            assert ack_path.read_bytes() == old_ack
            assert not list(tmp_path.glob("*.tmp.*"))
        else:
            engine._persist(_now(9, 0, 6))
            assert load_service_sync(tmp_path)["state_revision"] == before["state_revision"] + 1
    assert rejected_before_ack == [True]
    engine._persist(_now(9, 0, 7))
    assert load_service_sync(tmp_path)["state_revision"] == engine.state["state_revision"]
    restored = TwDayTradeSimulationEngine(tmp_path)
    assert restored.state["modes"] == engine.state["modes"]


@pytest.mark.parametrize("change", ["missing", "corrupt", "commit_id", "generation", "identity", "marker_rewrite"])
def test_durable_ack_rejects_missing_tampered_and_stale_hints(tmp_path, change):
    from stockagent.live.tw_day_trade_service_sync import SERVICE_SYNC_DURABLE_ACK_FILENAME
    engine = TwDayTradeSimulationEngine(tmp_path)
    engine._persist(_now(9, 0, 5))
    path = tmp_path / SERVICE_SYNC_DURABLE_ACK_FILENAME
    value = json.loads(path.read_bytes())
    if change == "missing":
        path.unlink()
    elif change == "corrupt":
        path.write_text("{")
    elif change == "marker_rewrite":
        engine.service_sync_path.write_bytes(engine.service_sync_path.read_bytes())
    else:
        if change == "commit_id":
            value["durability_ack"]["commit_id"] = "different"
        elif change == "generation":
            value["marker_generation"][2] += 1
        else:
            value["state_revision"] += 1
        path.write_text(json.dumps(value))
    assert load_service_sync(tmp_path) is None


def test_liveness_republishes_only_post_fsync_ack_without_changing_commit(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path)
    engine._persist(_now(9, 0, 5))
    before = load_service_sync(tmp_path)
    files = {name: (tmp_path / name).read_bytes() for name in ("state.json", "positions.json", "status.json")}
    engine.publish_liveness(_now(9, 0, 15))
    after = load_service_sync(tmp_path)
    assert after["state_revision"] == before["state_revision"]
    assert after["content_revision"] == before["content_revision"]
    assert after["durability_ack"] != before["durability_ack"]
    assert after["heartbeat_at"] != before["heartbeat_at"]
    assert all((tmp_path / name).read_bytes() == value for name, value in files.items())


def test_ack_actual_file_fsync_failure_does_not_publish_success(tmp_path, monkeypatch):
    import stat
    engine = TwDayTradeSimulationEngine(tmp_path)
    engine._persist(_now(9, 0, 5))
    sync, count = os.fsync, 0

    def failed_ack(fd):
        nonlocal count
        count += not stat.S_ISDIR(os.fstat(fd).st_mode)
        if count == 5:
            raise OSError("fifth file is the post-commit acknowledgement")
        sync(fd)

    monkeypatch.setattr(os, "fsync", failed_ack)
    with pytest.raises(OSError):
        engine._persist(_now(9, 0, 6))
    assert load_service_sync(tmp_path) is None
    assert engine.last_persist_metrics is None
    assert not list(tmp_path.glob("*.tmp.*"))


@pytest.mark.parametrize("failure", ["positions_replace", "group_directory", "commit_file"])
def test_failed_group_never_publishes_a_new_commit_receipt(tmp_path, monkeypatch, failure):
    import stat
    import stockagent.live.tw_day_trade_simulation as module
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine._persist(_now(9, 0, 5))
    before = engine.service_sync_path.read_bytes()
    real_fsync, real_replace = os.fsync, os.replace
    file_syncs = 0

    def sync(fd):
        nonlocal file_syncs
        directory = stat.S_ISDIR(os.fstat(fd).st_mode)
        file_syncs += not directory
        if (failure == "group_directory" and directory) or (failure == "commit_file" and file_syncs == 4):
            raise OSError("injected durable publication failure")
        real_fsync(fd)

    def replace(source, target):
        if failure == "positions_replace" and Path(target).name == "positions.json":
            raise OSError("injected replace failure")
        real_replace(source, target)

    monkeypatch.setattr(module.os, "fsync", sync)
    monkeypatch.setattr(module.os, "replace", replace)
    with pytest.raises(OSError):
        engine._persist(_now(9, 0, 6))
    assert engine.service_sync_path.read_bytes() == before
    assert engine.last_persist_metrics is None
    assert not list(engine.state_dir.glob("*.tmp.*"))


def _row(weight: float = 0.1) -> dict[str, object]:
    return {
        "symbol": "2330",
        "name": "台積電",
        "target_weight": weight,
        "tradable": True,
        "can_buy": True,
        "can_sell": True,
        "score": 1.0,
        "raw_score": 1.1,
    }


@pytest.mark.parametrize("progressive", [False, True])
def test_registration_formats_immutable_clocks_once_without_changing_fields(tmp_path, monkeypatch, progressive):
    import stockagent.live.tw_day_trade_simulation as module
    from stockagent.live.market_config import (
        OPENING_PROVISIONAL_REFERENCE_POLICY, SIGNAL_UPDATE_PROGRESSIVE,
    )
    from stockagent.live.opening_signal_revision import revision_fields

    def run(size):
        calls = []

        class CountedClock(datetime):
            def isoformat(self, *args, **kwargs):
                if self is observed:
                    calls.append((args, kwargs))
                return super().isoformat(*args, **kwargs)

        observed = CountedClock(2026, 8, 13, 9, 0, 7, 123456, tzinfo=TAIPEI)
        root = tmp_path / str(size)
        root.mkdir()
        spec = replace(_spec(root), entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET)
        summary = _summary()
        if progressive:
            spec = replace(spec, opening_reference_policy=OPENING_PROVISIONAL_REFERENCE_POLICY,
                           signal_update_policy=SIGNAL_UPDATE_PROGRESSIVE)
            summary = _provisional_summary() | {
                "opening_price_active_symbol_count": size, "opening_price_active_count": size,
                "opening_provisional_reference_active_count": 0,
                "opening_input_resolved_count": size, "opening_input_required_count": size,
            }
            summary.update(revision_fields(policy=SIGNAL_UPDATE_PROGRESSIVE,
                signal_id=str(summary["signal_id"]), input_fingerprint="a" * 64, previous=None))
        source = _now(9, 0, 5).replace(microsecond=123456)
        ready = source.replace(microsecond=654321)
        summary.update(signal_started_at=source.isoformat(), signal_ready_at=ready.isoformat())
        proof = {"kind": "execution_pointer_written_at", "at": ready.isoformat()}
        summary.update(opening_entry_clock_contract="initial_pointer_publication_before_0901_v2",
                       initial_opening_signal_id=str(summary["signal_id"]),
                       initial_opening_publication_proof=proof)
        symbols = [str(1000 + index) for index in range(size)]
        rows = [dict(_row(.1 if index < 2 else 0.), symbol=symbol)
                for index, symbol in enumerate(symbols)]
        evidence = _eligibility()["2330"]
        eligibility = {symbol: replace(evidence, symbol=symbol) for symbol in symbols}
        quote_at = _now(9, 0, 6).isoformat()
        quotes = {symbol: dict(_quote(bid=1000., ask=1000.), symbol=symbol,
            quote_at=quote_at, book_exchange_at=quote_at, simtrade=False,
            source="shioaji_stock_quote_stream") for symbol in symbols}
        engine = TwDayTradeSimulationEngine(root / "ledger", publication_clock=lambda: observed)
        with monkeypatch.context() as patcher:
            patcher.setattr(module, "_now_taipei", lambda now=None: observed if now is None else now)
            assert engine.register_signal(spec=spec, summary=summary, signal_rows=rows,
                quotes=quotes, eligibility=eligibility, eligibility_coverage={}, now=observed) == "registered"
        count = len(calls)
        precision = "microseconds" if progressive else "seconds"
        records = [json.loads(line) for line in engine.signals_path.read_text().splitlines()]
        assert len(records) == size
        assert len(engine.state["modes"][spec.market]["positions"]) == 2
        for record in records:
            assert record["recorded_at"] == datetime.isoformat(observed, timespec=precision)
            assert record["session_date"] == "2026-08-13"
            assert record["signal_at"] == ready.isoformat(timespec=precision)
            assert record["source_signal_at"] == source.isoformat(timespec=precision)
            assert record["open_reconstructed_at"] is None
            assert record["opening_entry_clock_contract"] == "initial_pointer_publication_before_0901_v2"
            assert record["initial_opening_signal_id"] == summary["signal_id"]
            assert record["initial_opening_publication_proof"] == proof
        mode = engine.state["modes"][spec.market]
        assert mode["initial_opening_publication_proof"] == proof
        assert json.loads(engine.service_sync_path.read_text())["modes"][spec.market][
            "initial_opening_publication_proof"] == proof
        for position in engine.state["modes"][spec.market]["positions"].values():
            assert position["entry_at"] == datetime.isoformat(observed, timespec=precision)
            assert position["signal_at"] == ready.isoformat(timespec=precision)
            assert position["source_signal_at"] == source.isoformat(timespec=precision)
        return count

    assert run(2) == run(128)


def test_live_publication_clock_does_not_backdate_service_health(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path, publication_clock=lambda: _now(11, 5))
    engine.state["modes"]["fixture"] = {
        "market": "fixture",
        "entry_completed_at": _now(9, 1).isoformat(),
    }
    engine._persist(_now(9, 1))
    receipt = json.loads((tmp_path / "service_sync.json").read_text())
    assert receipt["published_at"].startswith("2026-08-13T11:05")
    assert engine.state["modes"]["fixture"]["entry_completed_at"].startswith(
        "2026-08-13T09:01"
    )


def test_carry_quote_scope_includes_zero_target_inventory_without_open_permissions(
    tmp_path,
):
    from scripts.run_tw_day_trade_simulation import (
        _entry_and_carry_quote_symbols,
        _replay_sizing_open_price,
    )

    symbols, _ = _entry_and_carry_quote_symbols(
        spec=_spec(tmp_path),
        rows=[_row(0)],
        eligibility={},
        mode={
            "positions": {
                "p": {"symbol": "2330", "signed_shares": -751, "last_mark_price": 998}
            }
        },
    )
    assert symbols == {"2330"}
    # An unclocked open (including a late signal's value) is not proof that
    # the first trade existed during the replay's 09:00 minute.
    assert _replay_sizing_open_price(None, {"open": 1000, "last": 1020}) is None
    assert _replay_sizing_open_price(990, {"open": 1000}) is None
    assert (
        _replay_sizing_open_price(
            None, {"open": 0, "last": 1020, "execution_price_0901": 1010}
        )
        is None
    )


def test_quote_discovery_does_not_use_initial_deposit_to_filter_compounded_nav(
    tmp_path,
):
    from scripts.run_tw_day_trade_simulation import _entry_and_carry_quote_symbols

    row = {**_row(0.05), "open_price": 1000.0}
    # 10M initial would request 500 shares; a later 30M NAV requests a full lot.
    # Discovery must fetch its price before the engine can freeze that NAV.
    symbols, _ = _entry_and_carry_quote_symbols(
        spec=_spec(tmp_path),
        rows=[row],
        eligibility=_eligibility(),
        mode={"total_equity_twd": 30_000_000, "positions": {}},
    )
    assert symbols == {"2330"}


def test_committed_account_drops_obsolete_missing_open_diagnostic(tmp_path):
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path)
    mode = engine._mode(spec)
    mode.update(
        entry_completed_at=_now(9, 1).isoformat(),
        missing_carried_open_symbols=["2330"],
        pending_signal_id="pending",
    )
    assert engine._mode(spec)["missing_carried_open_symbols"] == ["2330"]
    mode["pending_signal_id"] = None
    assert "missing_carried_open_symbols" not in engine._mode(spec)


def test_runner_loads_all_configured_day_trade_modes() -> None:
    from scripts.run_tw_day_trade_simulation import _mode_specs
    from stockagent.live.market_config import enabled_day_trade_markets, load_market_configs

    repo_root = Path(__file__).resolve().parents[1]
    specs, live_configs, errors = _mode_specs(
        repo_root / "services/discord_bot/markets",
        promoted_research_state_dir=repo_root / "artifacts/live/tw_day_trade_simulation",
    )
    by_market = {spec.market: spec for spec in specs}
    active_baseline = {
        "tw_day_trade_100m",
        "tw_day_trade_multi_basis",
        "tw_day_trade_multi_basis_22",
        "tw_day_trade_v8_annual_log_cash",
    }
    active_expected = set(
        enabled_day_trade_markets(repo_root / "services/discord_bot/markets")
    )
    # Current canonical configs can add another independently authorized mode.
    # Retain the baseline and require the runner to load the ENTIRE enabled set
    # below; an unrelated model addition must not make this test four-only.
    assert active_baseline <= active_expected

    assert errors == {}
    assert set(by_market) == active_expected
    assert set(live_configs) == active_expected
    assert by_market["tw_day_trade_100m"].initial_capital_twd == 100_000_000.0
    assert by_market["tw_day_trade_multi_basis"].initial_capital_twd == 10_000_000.0
    assert by_market["tw_day_trade_multi_basis_22"].initial_capital_twd == 10_000_000.0
    assert (
        by_market["tw_day_trade_v8_annual_log_cash"].initial_capital_twd
        == 10_000_000.0
    )
    specs, live_configs, errors = _mode_specs(
        repo_root / "services/discord_bot/markets",
        include_disabled=True,
        promoted_research_state_dir=repo_root / "artifacts/live/tw_day_trade_simulation",
    )
    all_configs = load_market_configs(repo_root / "services/discord_bot/markets")
    all_configured = {name for name, config in all_configs.items() if config.day_trade_simulation_enabled}
    # A disabled research candidate is intentionally inspectable but not
    # admitted to the normal paper executor until its accounting is verified.
    # Never hide an error in an enabled mode or another unexpected candidate.
    for name, error in errors.items():
        assert name == "tw_day_trade_unit_mgda_2m_20261103"
        assert all_configs[name].enabled is False
        assert "unsupported_paper_accounting" in error
    assert {spec.market for spec in specs} == all_configured - set(errors)
    assert set(live_configs) == all_configured
    assert all(spec.signal_market is None for spec in specs)
    assert all(spec.price_limit_offset_ticks == 1 for spec in specs)
    assert all(
        spec.entry_fill_policy == ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET
        for spec in specs
    )
    assert all(spec.entry_price_offset_ticks == 0 for spec in specs)


def test_runner_rejects_unimplemented_research_close_penalty(monkeypatch, tmp_path):
    from scripts import run_tw_day_trade_simulation as service

    market = "tw_day_trade_unit_mgda_2m"
    live = SimpleNamespace(
        enabled=True,
        day_trade_simulation_enabled=True,
        config_path="candidate.yaml",
    )
    experiment = SimpleNamespace(trading=SimpleNamespace(
        execution_mode="tw_day_trade",
        tw_day_trade_short_limit_up_penalty_rate=0.07,
    ))
    monkeypatch.setattr(service, "load_market_configs", lambda _: {market: live})
    monkeypatch.setattr(service, "load_config", lambda _: experiment)

    specs, selected, errors = service._mode_specs(tmp_path)

    assert specs == []
    assert selected == {market: live}
    assert "unsupported_paper_accounting" in errors[market]
    assert "tw_day_trade_short_limit_up_penalty_rate" in errors[market]


def test_runner_blocks_weekend_before_quote_or_eligibility_work(tmp_path: Path) -> None:
    from scripts.run_tw_day_trade_simulation import _mode_specs, _verified_stock_session

    repo_root = Path(__file__).resolve().parents[1]
    specs, live_configs, errors = _mode_specs(
        repo_root / "services/discord_bot/markets",
        promoted_research_state_dir=repo_root / "artifacts/live/tw_day_trade_simulation",
    )
    assert errors == {}
    public_root = tmp_path / "data_tw_public"
    public_root.mkdir()
    pl.DataFrame(
        {
            "Name": ["中華民國開國紀念日"],
            "Date": ["1150101"],
            "_dataset": ["twse_api_holidayschedule_holidayschedule"],
            "_source": ["TWSE OpenAPI"],
            "_as_of_date": ["2026-08-14"],
        }
    ).write_parquet(public_root / "twse_api_holidayschedule_holidayschedule.parquet")
    live_configs = {
        market: replace(config, day_trade_rule_data_dir=str(public_root))
        for market, config in live_configs.items()
    }

    friday_open, friday_errors = _verified_stock_session(
        specs,
        live_configs,
        observed=datetime(2026, 8, 14, 9, 0, tzinfo=TAIPEI),
    )
    saturday_open, saturday_errors = _verified_stock_session(
        specs,
        live_configs,
        observed=datetime(2026, 8, 15, 9, 0, tzinfo=TAIPEI),
    )

    assert friday_open is True and friday_errors == {}
    assert saturday_open is False
    assert set(saturday_errors) == {spec.market for spec in specs}
    assert all("weekend" in reason for reason in saturday_errors.values())


def test_runner_keeps_quote_polling_for_post_close_terminal_catch_up() -> None:
    from scripts.run_tw_day_trade_simulation import (
        _active_quote_due,
        _closed_session_sleep_seconds,
        _loop_sleep_seconds,
        _missed_opening_recovery_required,
        _pending_signal_retry_delay_seconds,
    )

    observed = _now(13, 35)
    minute_key = observed.replace(second=0, microsecond=0).isoformat(timespec="minutes")
    assert _active_quote_due(["2330"], observed=observed, last_quote_minute=None)
    assert not _active_quote_due(
        ["2330"], observed=observed, last_quote_minute=minute_key
    )
    assert not _active_quote_due([], observed=observed, last_quote_minute=None)

    force_exit = _now(13, 24, 20)
    force_minute = force_exit.replace(second=0, microsecond=0).isoformat(
        timespec="minutes"
    )
    assert _active_quote_due(
        ["2330"], observed=force_exit, last_quote_minute=force_minute
    )
    auction = _now(13, 25, 20)
    auction_minute = auction.replace(second=0, microsecond=0).isoformat(
        timespec="minutes"
    )
    assert not _active_quote_due(
        ["2330"], observed=auction, last_quote_minute=auction_minute
    )
    assert _loop_sleep_seconds(
        _now(9, 0),
        fast_seconds=0.1,
        has_pending_signal=False,
        has_open_position=False,
    ) == pytest.approx(0.1)
    assert _loop_sleep_seconds(
        _now(10, 0),
        fast_seconds=0.1,
        has_pending_signal=False,
        has_open_position=True,
    ) == pytest.approx(1.0)
    assert _loop_sleep_seconds(
        _now(10, 0),
        fast_seconds=0.1,
        has_pending_signal=True,
        has_open_position=False,
    ) == pytest.approx(0.1)
    assert _loop_sleep_seconds(
        _now(18, 0),
        fast_seconds=0.1,
        has_pending_signal=False,
        has_open_position=False,
    ) == pytest.approx(5.0)
    assert _loop_sleep_seconds(
        _now(18, 0),
        fast_seconds=0.1,
        has_pending_signal=True,
        has_open_position=False,
    ) == pytest.approx(0.1)
    assert _closed_session_sleep_seconds(
        _now(8, 59), poll_seconds=0.1
    ) == pytest.approx(1.0)
    assert _closed_session_sleep_seconds(
        _now(18, 0), poll_seconds=0.1
    ) == pytest.approx(5.0)
    assert _pending_signal_retry_delay_seconds(
        "waiting_quote", _now(9, 18, 7)
    ) == pytest.approx(0.5)
    assert _pending_signal_retry_delay_seconds(
        "waiting_first_minute", _now(9, 18, 7)
    ) == pytest.approx(53.05)
    assert not _missed_opening_recovery_required(_now(9, 0, 15))
    assert not _missed_opening_recovery_required(_now(9, 0, 59))
    assert _missed_opening_recovery_required(_now(9, 1, 0))


def test_runner_quiet_readiness_keeps_opening_and_uncertain_sessions_fast() -> None:
    from scripts.run_tw_day_trade_simulation import (
        _readiness_refresh_interval_seconds,
        _spec_reload_due,
        _spec_reload_interval_seconds,
    )

    holiday = {"mode": "official TWSE schedule as-of 2026-09-16: 中秋節"}
    uncertain = {"mode": "official TWSE holiday schedule is missing"}
    assert _readiness_refresh_interval_seconds(_now(9, 0), session_errors=holiday) == 10
    assert _readiness_refresh_interval_seconds(_now(13, 20), session_errors=holiday) == 60
    assert _readiness_refresh_interval_seconds(_now(13, 20), session_errors=uncertain) == 10
    assert _readiness_refresh_interval_seconds(_now(9, 0)) == 10
    assert _readiness_refresh_interval_seconds(_now(9, 0), has_enabled_modes=False) == 60
    assert _readiness_refresh_interval_seconds(_now(14, 0)) == 60
    assert _spec_reload_interval_seconds(_now(9, 0)) == 30
    assert _spec_reload_interval_seconds(_now(14, 0)) == 60
    assert _spec_reload_due(100.0, 0.0, 60.0)
    assert not _spec_reload_due(120.0, 100.0, 60.0)
    assert _spec_reload_due(160.0, 100.0, 60.0)


def test_runner_recovers_missing_daily_limits_without_replacing_shioaji_book(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from scripts import run_tw_day_trade_simulation as runner

    without_limits = PriceSnapshot(
        prices=np.asarray([999.0]),
        source="shioaji:stock_snapshot",
        available_count=1,
        # Price-limit recovery must not depend on Shioaji quote availability;
        # the official daily limits have their own source contract.
        available_mask=np.asarray([False]),
        open_prices=np.asarray([995.0]),
        bid_prices=np.asarray([998.0]),
        ask_prices=np.asarray([1_000.0]),
        bid_volumes=np.asarray([20.0]),
        ask_volumes=np.asarray([10.0]),
        upper_limit_prices=np.asarray([np.nan]),
        lower_limit_prices=np.asarray([np.nan]),
        reference_prices=np.asarray([np.nan]),
        timestamps_ms=np.asarray([int(_now(9, 0, 6).timestamp() * 1_000)]),
    )
    with_limits = PriceSnapshot(
        prices=without_limits.prices,
        source="shioaji:stock_snapshot+prepared_limits",
        available_count=1,
        available_mask=without_limits.available_mask,
        open_prices=without_limits.open_prices,
        bid_prices=without_limits.bid_prices,
        ask_prices=without_limits.ask_prices,
        bid_volumes=without_limits.bid_volumes,
        ask_volumes=without_limits.ask_volumes,
        upper_limit_prices=np.asarray([1_100.0]),
        lower_limit_prices=np.asarray([900.0]),
        reference_prices=np.asarray([1_000.0]),
        timestamps_ms=without_limits.timestamps_ms,
    )
    snapshots = iter((without_limits, with_limits))
    quote_ttls: list[float] = []
    prepared: list[dict[str, object]] = []

    def fake_quotes(
        symbols: list[str], fallback: np.ndarray, *, cache_ttl_seconds: float
    ) -> PriceSnapshot:
        assert symbols == ["2330"]
        assert fallback.tolist() == [995.0]
        quote_ttls.append(cache_ttl_seconds)
        return next(snapshots)

    def fake_prepare(
        symbols: list[str],
        fallback: np.ndarray,
        *,
        parquet_root: str | Path,
        trading_date: str,
    ) -> dict[str, object]:
        prepared.append(
            {
                "symbols": symbols,
                "fallback": fallback.tolist(),
                "parquet_root": Path(parquet_root),
                "trading_date": trading_date,
            }
        )
        return {"prepared_count": 1}

    monkeypatch.setattr(runner, "fetch_shioaji_stock_snapshots", fake_quotes)
    monkeypatch.setattr(runner, "prepare_tw_price_limit_snapshot", fake_prepare)

    quotes = runner._fetch_quotes(
        symbols=["2330"],
        fallback_by_symbol={"2330": 995.0},
        parquet_root=tmp_path,
        trading_date=_now(9, 0, 7),
    )

    assert quote_ttls == [0.0, 60.0]
    assert prepared == [
        {
            "symbols": ["2330"],
            "fallback": [995.0],
            "parquet_root": tmp_path,
            "trading_date": "2026-08-13",
        }
    ]
    assert quotes["2330"]["bid"] == 998.0
    assert quotes["2330"]["ask"] == 1_000.0
    assert quotes["2330"]["upper_limit"] == 1_100.0
    assert quotes["2330"]["lower_limit"] == 900.0


def test_benchmark_previous_close_context_uses_last_completed_official_row(
    tmp_path: Path,
) -> None:
    from scripts import run_tw_day_trade_simulation as runner

    pl.DataFrame(
        {
            "date": [date(2026, 8, 13), date(2026, 8, 14)],
            "close": [990.0, 1_000.0],
            "data_source": ["twse_official", "twse_official"],
        }
    ).write_parquet(tmp_path / "2330_features.parquet")
    quotes = {
        "2330": {
            "reference_price": 995.0,
            "source": "shioaji:stock_snapshot+prepared_limits",
        }
    }

    runner._attach_benchmark_previous_close_context(
        quotes,
        symbols={"2330"},
        parquet_root=tmp_path,
        trading_date=datetime(2026, 8, 17, 9, 0, tzinfo=TAIPEI),
    )

    assert quotes["2330"]["previous_close"] == 1_000.0
    assert quotes["2330"]["previous_close_date"] == "2026-08-14"
    assert "twse_official" in quotes["2330"]["previous_close_source"]
    assert quotes["2330"]["reference_price_source"].startswith("shioaji:")


def test_tx_benchmark_previous_close_prefers_newer_exact_contract_receipt(
    tmp_path: Path,
) -> None:
    from scripts import run_tw_day_trade_simulation as runner

    daily_path = tmp_path / "day_session_contracts.parquet"
    pl.DataFrame(
        {
            "date": [date(2026, 9, 1)],
            "product": ["TX"],
            "contract_month": ["202609"],
            "close": [46_000.0],
            "source_file": ["official.csv"],
            "source_sha256": ["a" * 64],
        }
    ).write_parquet(daily_path)
    history_root = tmp_path / "history"
    data_path = history_root / "ticks/trading_date=2026-09-02/data.parquet"
    data_path.parent.mkdir(parents=True)
    pl.DataFrame(
        {
            "event_ts": [
                datetime(2026, 9, 2, 13, 44, 58),
                datetime(2026, 9, 2, 13, 44, 59),
            ],
            "close": [46_188.0, 46_189.0],
        }
    ).write_parquet(data_path)
    digest = hashlib.sha256(data_path.read_bytes()).hexdigest()
    receipt_path = history_root / "receipts/trading_date=2026-09-02.json"
    receipt_path.parent.mkdir(parents=True)
    receipt_path.write_text(
        json.dumps(
            {
                "status": "complete",
                "contract": "TXFR1",
                "resolved_target_code_at_query": "TXFI6",
                "trading_date": "2026-09-02",
                "path": str(data_path),
                "size": data_path.stat().st_size,
                "sha256": digest,
            }
        ),
        encoding="utf-8",
    )
    quote = {"delivery_month": "202609"}
    runner._TX_BENCHMARK_PREVIOUS_CLOSE_CACHE.clear()
    runner._attach_tx_benchmark_previous_close_context(
        quote,
        current_contract_code="TXFI6",
        trading_date=datetime(2026, 9, 3, 9, 0, tzinfo=TAIPEI),
        day_session_path=daily_path,
        history_root=history_root,
    )

    assert quote["previous_close"] == 46_189.0
    assert quote["previous_close_date"] == "2026-09-02"
    assert str(quote["previous_close_source"]).startswith(
        "receipt_backed_shioaji_txfr1_last_day_trade:"
    )


def _eligibility() -> dict[str, LiveEligibility]:
    return {
        "2330": LiveEligibility(
            symbol="2330",
            venue="twse",
            security_type="stock",
            eligible=True,
            short_open=True,
            covered=True,
            source_date="2026-08-13",
        )
    }


def _quote(
    *,
    open_price: float = 1_000.0,
    bid: float = 998.0,
    ask: float = 1000.0,
    last: float = 999.0,
    bid_volume: float = 20.0,
    ask_volume: float = 20.0,
    minute_volume_lots: float = 100.0,
) -> dict[str, object]:
    return {
        "symbol": "2330",
        "open": open_price,
        "last": last,
        "bid": bid,
        "ask": ask,
        "bid_volume": bid_volume,
        "ask_volume": ask_volume,
        "upper_limit": 1_100.0,
        "lower_limit": 900.0,
        "minute_volume_lots": minute_volume_lots,
        "quote_at": _now(9, 1, 6).isoformat(),
        "source": "fixture",
    }


@pytest.mark.parametrize("weight,side,price", [(0.1, "bid", 900.0), (-0.1, "ask", 1100.0)])
def test_snapshot_valuation_is_not_an_execution_quote(tmp_path, weight, side, price):
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    assert engine.register_signal(
        spec=spec, summary=_summary(), signal_rows=[_row(weight)],
        quotes={"2330": _quote()}, eligibility=_eligibility(), eligibility_coverage={},
        now=_now(9, 1, 6),
    ) == "registered"
    fill_bytes = engine.fills_path.read_bytes()
    quote = {
        "valuation_" + side: price,
        "valuation_quote_at": _now(9, 3).isoformat(),
        "valuation_quote_source": "shioaji:stock_snapshot",
        "valuation_simtrade": None,
        "valuation_evidence": "indicative_snapshot_book_only_not_execution_evidence_v1",
    }
    engine.process_quotes(quotes={"2330": quote}, now=_now(9, 3))
    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    assert abs(position["signed_shares"]) == 1000
    assert position["last_mark_price"] == price
    assert position["last_mark_quote_source"] == "shioaji:stock_snapshot"
    assert mode["indicative_valuation_position_count"] == 1
    assert mode["stale_position_count"] == 0
    assert engine.fills_path.read_bytes() == fill_bytes  # No stop/take-profit fill.
    assert not {"bid", "ask", "last", "minute_volume_lots", "simtrade"} & quote.keys()


@pytest.mark.parametrize("extra", [
    {"valuation_simtrade": True}, {"simtrade": True},
    {"valuation_quote_at": _now(9, 2, 49).isoformat()},
    {"valuation_quote_at": _now(9, 3, 1).isoformat()},
    {"valuation_quote_at": _now(9, 3).replace(day=12).isoformat()},
])
def test_stale_future_wrong_session_and_trial_snapshots_cannot_refresh_marks(tmp_path, extra):
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    assert engine.register_signal(
        spec=spec, summary=_summary(), signal_rows=[_row()],
        quotes={"2330": _quote()}, eligibility=_eligibility(), eligibility_coverage={},
        now=_now(9, 1, 6),
    ) == "registered"
    quote = {
        "valuation_bid": 900.0, "valuation_quote_at": _now(9, 3).isoformat(),
        "valuation_evidence": "indicative_snapshot_book_only_not_execution_evidence_v1",
        **extra,
    }
    engine.process_quotes(quotes={"2330": quote}, now=_now(9, 3))
    mode = engine.state["modes"][spec.market]
    assert mode["indicative_valuation_position_count"] == 0
    assert mode["stale_position_count"] == 1


def test_entry_waits_for_quote_strictly_after_signal(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote()
    quote["quote_at"] = _now(9, 0, 5).isoformat()

    result = engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": quote},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 6),
    )

    assert result == "waiting_quote"
    assert not engine.state["modes"][spec.market]["positions"]


@pytest.mark.parametrize(
    ("weight", "expected_entry"),
    ((0.1, 1_000.0), (-0.1, 998.0)),
)
def test_live_entry_starts_at_0900_and_uses_first_causally_later_best_quote(
    tmp_path: Path,
    weight: float,
    expected_entry: float,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote()
    quote["quote_at"] = _now(9, 0, 6).isoformat()

    assert (
        engine.register_signal(
            spec=spec,
            summary=_summary(),
            signal_rows=[_row(weight)],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 0, 7),
        )
        == "registered"
    )

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    assert mode["entry_fill_policy"] == ENTRY_FILL_POLICY_CAUSAL_BOOK
    assert mode["entry_price_offset_ticks"] == 0
    assert mode["counterfactual_open_replay"] is False
    assert position["entry_price"] == expected_entry
    assert position["entry_quote_at"] == _now(9, 0, 6).isoformat()
    assert position["entry_at"] == _now(9, 0, 7).isoformat()
    assert position["synthetic_fallback_fill"] is False
    assert position["counterfactual_open_price_fill"] is False


def test_legacy_causal_entry_executes_after_0901_with_completed_kbar(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote(minute_volume_lots=100.0)
    quote["quote_at"] = _now(9, 1, 6).isoformat()

    result = engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": quote},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 59),
    )

    assert result == "registered"
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    assert position["filled_shares"] == 1_000


def test_late_entry_waits_for_adjacent_completed_minute_after_restart(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote()
    quote["minute_volume_lots"] = None
    quote["quote_at"] = _now(9, 18, 6).isoformat()

    result = engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": quote},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 18, 7),
    )

    assert result == "waiting_first_minute"
    mode = engine.state["modes"][spec.market]
    assert mode.get("entry_completed_at") is None
    assert mode["processed_signal_ids"] == []
    assert mode["engine_status"] == "waiting_completed_minute_liquidity"

    next_quote = _quote(minute_volume_lots=100.0)
    next_quote["quote_at"] = _now(9, 19, 6).isoformat()
    assert (
        engine.register_signal(
            spec=spec,
            summary=_summary(),
            signal_rows=[_row()],
            quotes={"2330": next_quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 19, 7),
        )
        == "registered"
    )
    assert next(iter(mode["positions"].values()))["filled_shares"] == 1_000


@pytest.mark.parametrize(
    ("weight", "expected_entry", "expected_take_profit", "expected_stop"),
    (
        (0.1, 1_000.0, 1_100.0, 900.0),
        (-0.1, 998.0, 900.0, 1_100.0),
    ),
)
def test_market_entry_uses_causal_best_quote_and_records_board_lot(
    tmp_path: Path,
    weight: float,
    expected_entry: float,
    expected_take_profit: float,
    expected_stop: float,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")

    result = engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(weight)],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    assert result == "registered"
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    assert position["entry_price"] == expected_entry
    assert position["filled_shares"] == 1_000
    order = next(
        json.loads(line)
        for line in engine.orders_path.read_text().splitlines()
        if json.loads(line)["purpose"] == "entry"
    )
    assert order["quantity"] == 1_000
    assert order["status"] == "filled"
    assert order["unfilled_quantity"] == 0
    assert order["model_requested_quantity"] == 1_000
    assert order["target_unsubmitted_quantity"] == 0
    assert order["order_type"] == "MKT"
    assert order["synthetic_fill"] is False
    assert position["take_profit_price"] == expected_take_profit
    assert position["stop_trigger_price"] == expected_stop


@pytest.mark.parametrize("weight", (0.1, -0.1))
def test_official_open_policy_executes_at_0901_open_without_tick_or_book(
    tmp_path: Path,
    weight: float,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_OFFICIAL_OPEN_AT_0901,
        entry_price_offset_ticks=0,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote(open_price=999.0, bid=900.0, ask=1_100.0)
    quote["quote_at"] = _now(9, 1, 0).isoformat()

    assert (
        engine.register_signal(
            spec=spec,
            summary=_summary(),
            signal_rows=[_row(weight)],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 1, 1),
        )
        == "registered"
    )

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    order = next(
        json.loads(line)
        for line in engine.orders_path.read_text().splitlines()
        if json.loads(line)["purpose"] == "entry"
    )
    fill = next(
        json.loads(line)
        for line in engine.fills_path.read_text().splitlines()
        if json.loads(line)["purpose"] == "entry"
    )
    assert position["entry_price"] == 999.0
    assert position["sizing_open_price"] == 999.0
    assert position["entry_price_offset_ticks"] == 0
    assert position["counterfactual_open_price_fill"] is True
    assert position["synthetic_fallback_fill"] is False
    assert position["paper_market_fill"] is False
    assert order["order_type"] == "PAPER_OPEN_PRICE_0901"
    assert order["entry_fill_policy"] == ENTRY_FILL_POLICY_OFFICIAL_OPEN_AT_0901
    assert order["entry_price_offset_ticks"] == 0
    assert fill["entry_fill_policy"] == ENTRY_FILL_POLICY_OFFICIAL_OPEN_AT_0901
    assert fill["entry_price_offset_ticks"] == 0
    assert fill["price"] == 999.0
    assert mode["entry_official_open_fill_count"] == 1
    assert mode["entry_synthetic_fallback_fill_count"] == 0


def test_official_open_policy_does_not_execute_before_0901(tmp_path: Path) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_OFFICIAL_OPEN_AT_0901,
        entry_price_offset_ticks=0,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")

    result = engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 0, 59),
    )

    assert result == "blocked"
    assert not engine.fills_path.exists()


@pytest.mark.parametrize("weight", (0.1, -0.1))
@pytest.mark.parametrize("strict_intraday", (False, True))
def test_missed_opening_replay_sizes_at_open_and_executes_at_0901_vwap(
    tmp_path: Path,
    weight: float,
    strict_intraday: bool,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
        entry_price_offset_ticks=0,
        strict_intraday=strict_intraday,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    summary = {
        **_summary(),
        "simulation_replay": True,
        "entry_fill_contract": (REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE),
    }
    quote = _quote(open_price=1_000.0, bid=900.0, ask=1_100.0)
    quote.update(
        {
            "source": "shioaji:historical_ticks_0900_090059_vwap_right_label_0901",
            "execution_price_0901": 1_007.5,
            "quote_at": _now(9, 1).isoformat(),
            "historical_source_quote_at": _now(9, 0, 59).isoformat(),
            "entry_price_source": (
                "shioaji:historical_ticks_0900_090059_vwap_right_label_0901"
            ),
            "execution_price_0901_method": "minute_vwap",
        }
    )

    assert (
        engine.register_signal(
            spec=spec,
            summary=summary,
            signal_rows=[{**_row(weight), "open_price": 1_000.0}],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 1),
            counterfactual_open_replay=True,
        )
        == "registered"
    )

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    order = next(
        json.loads(line)
        for line in engine.orders_path.read_text().splitlines()
        if json.loads(line)["purpose"] == "entry"
    )
    assert position["sizing_open_price"] == 1_000.0
    assert position["entry_price"] == 1_007.5
    assert position["counterfactual_0901_price_fill"] is True
    assert position["counterfactual_open_price_fill"] is False
    assert position["fill_guaranteed"] is False
    assert order["order_type"] == "PAPER_0901_MINUTE_PRICE"
    assert mode["entry_0901_vwap_fill_count"] == 1
    assert mode["entry_0901_close_fill_count"] == 0
    assert mode["entry_0901_minute_price_fill_count"] == 1
    assert mode["entry_official_open_fill_count"] == 0

    # Reproduce the former restart bug: the live default had overwritten the
    # policy label even though the committed position/fill contract was 09:01.
    mode["entry_fill_policy"] = ENTRY_FILL_POLICY_CAUSAL_BOOK
    engine._persist(_now(9, 1, 1))
    restarted = TwDayTradeSimulationEngine(engine.state_dir)
    restarted.update_readiness(
        [replace(spec, entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_BOOK)],
        now=_now(9, 2),
    )
    restarted_mode = restarted.state["modes"][spec.market]
    assert restarted_mode["entry_fill_policy"] == ENTRY_FILL_POLICY_0901_MINUTE_VWAP
    assert (
        restarted_mode["configured_entry_fill_policy"] == ENTRY_FILL_POLICY_CAUSAL_BOOK
    )
    assert restarted_mode["counterfactual_0901_price_fill"] is True


def test_historical_full_target_0901_requires_a_print_but_not_full_liquidity(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
        historical_full_fill_at_0901=True,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "scenario")
    # One observed lot establishes a real price, not the larger target's depth.
    quote = _quote(minute_volume_lots=1.0)
    quote["execution_price_0901"] = 1_005.0
    quote["quote_at"] = _now(9, 1).isoformat()
    assert engine.register_signal(
        spec=spec,
        summary={
            **_summary(),
            "simulation_replay": True,
            "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_FULL_COUNTERFACTUAL,
        },
        signal_rows=[{**_row(0.1), "open_price": 1_000.0}],
        quotes={"2330": quote},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1),
        counterfactual_open_replay=True,
    ) == "registered"
    signal = json.loads(engine.signals_path.read_text().splitlines()[0])
    assert signal["requested_shares"] == signal["filled_shares"] == 1_000
    assert signal["minute_kbar_capacity_shares"] == 0
    assert signal["reason"] == "counterfactual_09_01_full_target_no_liquidity_claim"
    assert json.loads(engine.fills_path.read_text().splitlines()[0]).get("exchange_match_at") is None

    live_engine = TwDayTradeSimulationEngine(tmp_path / "live")
    with pytest.raises(ValueError, match="forbidden for live signals"):
        live_engine.register_signal(
            spec=spec,
            summary=_summary("live-signal"),
            signal_rows=[_row()],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 1),
        )


@pytest.mark.parametrize("minute_volume", [0.0, None, -1.0, float("nan")])
def test_historical_full_target_rejects_unproven_or_zero_volume_price(
    tmp_path: Path, minute_volume: float | None,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
        historical_full_fill_at_0901=True,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "no-observed-trade")
    quote = _quote(minute_volume_lots=minute_volume)
    quote.update({"execution_price_0901": 1_005.0, "quote_at": _now(9, 1).isoformat()})
    assert engine.register_signal(
        spec=spec,
        summary={**_summary(), "simulation_replay": True,
                 "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_FULL_COUNTERFACTUAL},
        signal_rows=[{**_row(0.1), "open_price": 1_000.0}],
        quotes={"2330": quote}, eligibility=_eligibility(), eligibility_coverage={},
        now=_now(9, 1), counterfactual_open_replay=True,
    ) == "registered"
    signal = json.loads(engine.signals_path.read_text().splitlines()[0])
    assert signal["filled_shares"] == 0
    assert signal["status"] == "blocked"
    assert signal["reason"] == "observed_09_01_minute_liquidity_unavailable"
    assert not engine.fills_path.exists()


def test_historical_full_target_reuses_prior_paper_fill_clock_and_price(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
        historical_full_fill_at_0901=True,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "prior-fill-scenario")
    quote = _quote(minute_volume_lots=0.0)
    quote.update({
        "execution_price_0901": None,
        "quote_at": _now(9, 1).isoformat(),
        "historical_prior_paper_fill": {
            "fill_at": _now(9, 0, 11).isoformat(),
            "price": 1_002.0,
            "entry_price_source": "retained_local_paper_fill",
        },
    })
    assert engine.register_signal(
        spec=spec,
        summary={**_summary(), "simulation_replay": True,
                 "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_FULL_COUNTERFACTUAL},
        signal_rows=[{**_row(0.1), "open_price": 1_000.0}],
        quotes={"2330": quote},
        eligibility=_eligibility(), eligibility_coverage={},
        now=_now(9, 1), counterfactual_open_replay=True,
    ) == "registered"
    signal = json.loads(engine.signals_path.read_text().splitlines()[0])
    order = next(json.loads(line) for line in engine.orders_path.read_text().splitlines()
                 if json.loads(line)["purpose"] == "entry")
    fill = json.loads(engine.fills_path.read_text().splitlines()[0])
    assert signal["requested_shares"] == signal["filled_shares"] == 1_000
    assert signal["reason"] == "counterfactual_full_target_from_prior_paper_fill"
    assert signal["prior_paper_fill_reused"] is True
    assert order["order_type"] == "PAPER_PRIOR_FILL_FULL_TARGET"
    assert fill["fill_at"] == _now(9, 0, 11).isoformat()
    assert fill["price"] == 1_002.0
    assert fill["prior_paper_fill_reused"] is True


def test_missed_opening_replay_blocks_only_when_0901_minute_price_is_missing(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    summary = {
        **_summary(),
        "simulation_replay": True,
        "entry_fill_contract": (REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE),
    }
    quote = _quote(open_price=1_000.0, bid=999.0, ask=1_001.0)
    quote["execution_price_0901"] = None
    quote["quote_at"] = _now(9, 1).isoformat()

    assert (
        engine.register_signal(
            spec=spec,
            summary=summary,
            signal_rows=[{**_row(0.1), "open_price": 1_000.0}],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 1),
            counterfactual_open_replay=True,
        )
        == "registered"
    )
    signal = json.loads(engine.signals_path.read_text().splitlines()[0])
    assert signal["status"] == "blocked"
    assert signal["reason"] == "observed_09_01_minute_price_unavailable"
    assert signal["execution_price"] is None
    assert not engine.fills_path.exists()
    mode = engine.state["modes"][spec.market]
    assert mode["pending_entry_orders"]["2330"]["remaining_shares"] == 1_000


def test_recovered_first_print_replay_is_attributed_in_ledger(tmp_path: Path) -> None:
    from scripts.run_tw_day_trade_simulation import _replay_sizing_open_evidence

    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    recovery = {
        "symbol": "2330", "session_open_price_0900": 1000.0,
        "session_open_price_source": "shioaji:historical_first_trade_session_open",
        "tick_volume_units_0901": 1000, "execution_price_0901": 1007.5,
        "source_window_start": _now(9, 0, 1).isoformat(),
        "source_window_end": _now(9, 0, 59).isoformat(),
    }
    sizing_open, source = _replay_sizing_open_evidence(
        None, {}, recovery, session_date=_now(9, 1).date(), symbol="2330",
    )
    quote = {**_quote(), "open": sizing_open, "sizing_open_price_source": source,
             "source": "shioaji:historical_ticks_0900_090059_vwap_right_label_0901",
             "entry_price_source": "shioaji:historical_ticks_0900_090059_vwap_right_label_0901",
             "execution_price_0901": recovery["execution_price_0901"],
             "execution_price_0901_method": "minute_vwap", "quote_at": _now(9, 1).isoformat()}
    assert engine.register_signal(
        spec=spec, summary={**_summary(), "simulation_replay": True,
                            "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE},
        signal_rows=[{**_row(0.1), "open_price": None}], quotes={"2330": quote},
        eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 1),
        counterfactual_open_replay=True,
    ) == "registered"
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    signal = json.loads(engine.signals_path.read_text().splitlines()[0])
    assert position["sizing_open_price"] == 1000.0
    assert position["entry_price"] == 1007.5
    assert position["sizing_open_price_source"] == signal["sizing_open_price_source"] == source
    assert signal["counterfactual_open_replay"]


def test_unproven_late_open_cannot_bypass_replay_gate_through_signal_row(tmp_path: Path) -> None:
    from scripts.run_tw_day_trade_simulation import (
        REPLAY_OPEN_EVIDENCE_CONTRACT,
        _replay_rows_with_verified_opens,
        _replay_sizing_open_evidence,
    )

    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    later_quote = {**_quote(), "open": 1000.0,
                   "quote_at": _now(9, 19).isoformat(),
                   "book_exchange_at": _now(9, 19).isoformat(),
                   "simtrade": False, "cumulative_volume_lots": 10}
    sizing, source = _replay_sizing_open_evidence(
        1000.0, later_quote, session_date=_now(9, 1).date(), symbol="2330",
    )
    assert (sizing, source) == (None, None)
    signal_rows = _replay_rows_with_verified_opens(
        [{**_row(0.1), "open_price": 1000.0}], {"2330": sizing},
    )
    quote = {**later_quote, "open": sizing, "quote_at": _now(9, 1).isoformat(),
             "execution_price_0901": None, "sizing_open_price_source": source}
    assert engine.register_signal(
        spec=spec, summary={**_summary(), "simulation_replay": True,
                            "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
                            "replay_open_evidence_contract": REPLAY_OPEN_EVIDENCE_CONTRACT},
        signal_rows=signal_rows, quotes={"2330": quote}, eligibility=_eligibility(),
        eligibility_coverage={}, now=_now(9, 1), counterfactual_open_replay=True,
    ) == "registered"
    signal = json.loads(engine.signals_path.read_text().splitlines()[0])
    assert signal["reason"] == "official_open_price_unavailable"
    assert signal["replay_open_evidence_contract"] == REPLAY_OPEN_EVIDENCE_CONTRACT
    assert not engine.fills_path.exists()


def test_missed_opening_replay_sweeps_remainder_across_completed_minutes(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    summary = {
        **_summary(),
        "simulation_replay": True,
        "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
    }
    opening = _quote(open_price=1_000.0, minute_volume_lots=2.0)
    opening.update(
        execution_price_0901=1_001.0,
        execution_price_0901_method="minute_vwap",
        quote_at=_now(9, 1).isoformat(),
    )
    assert engine.register_signal(
        spec=spec,
        summary=summary,
        signal_rows=[{**_row(0.3), "open_price": 1_000.0}],
        quotes={"2330": opening},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1),
        counterfactual_open_replay=True,
    ) == "registered"
    mode = engine.state["modes"][spec.market]
    assert mode["entry_filled_shares"] == 1_000
    assert mode["pending_entry_shares"] == 2_000

    for minute, price, volume in ((2, 1_002.0, 2.0), (3, 1_003.0, 4.0)):
        observed = _now(9, minute)
        engine._retry_historical_minute_entry_orders(
            mode,
            {
                "2330": {
                    "last": price,
                    "execution_price_minute": price,
                    "execution_price_method": "minute_vwap",
                    "minute_volume_lots": volume,
                    "observed_minute_volume_lots": volume,
                    "historical_minute_valuation": True,
                    "quote_at": observed.isoformat(),
                    "source": "fixture_right_labelled_1m_vwap",
                }
            },
            observed,
        )

    position = mode["positions"][f"{spec.market}:2026-08-13:2330"]
    assert position["filled_shares"] == 3_000
    assert position["entry_price"] == pytest.approx(1_002.0)
    assert mode["entry_filled_shares"] == 3_000
    assert mode["entry_unfilled_shares"] == 0
    assert mode["pending_entry_shares"] == 0
    assert mode["entry_post_0901_minute_price_fill_count"] == 2
    rows = [json.loads(line) for line in engine.fills_path.read_text().splitlines()]
    assert [row["quantity"] for row in rows] == [1_000, 1_000, 1_000]
    assert all(
        row.get("counterfactual_minute_sweep_fill") is True for row in rows[1:]
    )


def test_missed_opening_replay_waits_for_first_positive_bar_without_backdating(tmp_path):
    from scripts.rebuild_tw_day_trade_open_price_replay import _historical_pending_order_quotes
    from scripts.repair_tw_day_trade_flat_opening import _opening_minute_coverage

    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    # The official daily Open can size the replay, but cannot fill 09:01.
    assert engine.register_signal(
        spec=spec,
        summary={**_summary(), "simulation_replay": True,
                 "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE},
        signal_rows=[{**_row(0.1), "open_price": 1_000.0}],
        quotes={"2330": {"open": 1_000.0, "upper_limit": 1_100.0, "lower_limit": 900.0}},
        eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 1),
        counterfactual_open_replay=True,
    ) == "registered"
    mode = engine.state["modes"][spec.market]
    assert mode["entry_filled_shares"] == 0
    bar = {"open": 1_003.0, "high": 1_006.0, "low": 1_003.0, "close": 1_006.0,
           "vwap": 1_004.0, "volume_shares": 4_000}
    bars = {"2330": {_now(9, 2).isoformat(timespec="minutes"): bar | {"volume_shares": 0},
                    _now(9, 3).isoformat(timespec="minutes"): bar}}
    assert _opening_minute_coverage(_now(9, 1).date(), bars)["first_positive_minute_after_0901"] == {
        "2330": _now(9, 3).isoformat()
    }
    for minute in (2, 3):
        at = _now(9, minute)
        quotes = _historical_pending_order_quotes(mode, bars, observed=at)
        assert bool(quotes) is (minute == 3)
        engine._retry_historical_minute_entry_orders(mode, quotes, at)
    fills = [json.loads(line) for line in engine.fills_path.read_text().splitlines()]
    assert len(fills) == 1 and fills[0]["price"] == 1_004.0
    assert fills[0]["fill_at"] == fills[0]["quote_at"] == _now(9, 3).isoformat()
    assert fills[0]["simulation_replay"] is fills[0]["counterfactual_minute_sweep_fill"] is True


def test_missed_opening_replay_executes_from_0901_kbar_close_without_tick(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote(open_price=1_000.0, bid=None, ask=None)
    quote.update(
        {
            "execution_price_0901": 1_006.0,
            "execution_price_0901_method": "minute_close",
            "entry_price_source": "shioaji:historical_kbar_0901_minute_close",
            "quote_at": _now(9, 1).isoformat(),
        }
    )

    assert (
        engine.register_signal(
            spec=spec,
            summary={
                **_summary(),
                "simulation_replay": True,
                "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
            },
            signal_rows=[{**_row(0.1), "open_price": 1_000.0}],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 1),
            counterfactual_open_replay=True,
        )
        == "registered"
    )

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    fill = json.loads(engine.fills_path.read_text().splitlines()[0])
    assert position["sizing_open_price"] == 1_000.0
    assert position["entry_price"] == 1_006.0
    assert position["entry_price_method"] == "minute_close"
    assert fill["entry_price_method"] == "minute_close"
    assert mode["entry_0901_vwap_fill_count"] == 0
    assert mode["entry_0901_close_fill_count"] == 1
    assert mode["entry_0901_minute_price_fill_count"] == 1


def test_paper_market_order_fills_full_request_at_best_quote_without_depth_cap(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_MARKET_AT_BEST_ELSE_OPEN_TICK,
        entry_price_offset_ticks=1,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote(
        open_price=500.0,
        ask=1_000.0,
        ask_volume=1.0,
        minute_volume_lots=None,
    )
    quote["quote_at"] = _now(9, 2, 6).isoformat()

    assert (
        engine.register_signal(
            spec=spec,
            summary=_summary(),
            signal_rows=[_row(0.5)],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 2, 7),
        )
        == "registered"
    )

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    assert position["requested_shares"] == 10_000
    assert position["filled_shares"] == 10_000
    assert position["entry_price"] == 1_000.0
    assert position["paper_market_fill"] is True
    assert mode["entry_fill_outcome"] == "filled"
    assert mode["entry_unfilled_shares"] == 0
    assert mode["entry_paper_market_fill_count"] == 1
    signal = json.loads(engine.signals_path.read_text().splitlines()[-1])
    assert signal["top_book_capacity_shares"] == 1_000
    assert signal["filled_shares"] == 10_000
    assert signal["synthetic_fill"] is False


@pytest.mark.parametrize("damage", [None, "live_mode", "wrong_contract", "stale", "future", "wrong_source", "zero_volume", "invalid_range"])
def test_completed_minute_exit_evidence_never_becomes_live_non_trial_quote(damage):
    from scripts.rebuild_tw_day_trade_open_price_replay import _bar_quote
    now = _now(9, 2)
    mode = {"simulation_replay": True, "counterfactual_open_replay": True,
            "historical_minute_valuation": True, "session_date": str(now.date()),
            "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE}
    quote = _bar_quote({"symbol": "2330"}, {"open": 101, "low": 100, "high": 103,
                       "close": 102, "volume_shares": 10_000}, observed=now, bid=102, ask=None)
    if damage == "live_mode":
        mode["simulation_replay"] = False
    elif damage == "wrong_contract":
        mode["entry_fill_contract"] = "live"
    elif damage in {"stale", "future"}:
        quote["quote_at"] = _now(9, 1 if damage == "stale" else 3).isoformat()
    elif damage == "wrong_source":
        quote["source"] = "shioaji:stock_snapshot"
    elif damage == "zero_volume":
        quote["observed_minute_volume_lots"] = 0
    elif damage == "invalid_range":
        quote["historical_bar_low"] = 104
    assert _completed_minute_replay_quote(mode, quote, now) is (damage is None)
    assert not _fresh_regular_execution_quote(quote, now)  # No simtrade/exchange time fabricated.


def test_causal_paper_market_fills_full_target_from_shioaji_stream_without_depth_claim(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote(
        open_price=1_000.0,
        ask=1_000.0,
        ask_volume=1.0,
        minute_volume_lots=None,
    )
    quote.update(
        quote_at=_now(9, 0, 6).isoformat(),
        book_exchange_at=_now(9, 0, 6).isoformat(),
        source="shioaji_stock_quote_stream",
        simtrade=False,
    )

    assert engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(0.5)],
        quotes={"2330": quote},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 0, 7),
    ) == "registered"

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    fill = json.loads(engine.fills_path.read_text().splitlines()[-1])
    assert position["requested_shares"] == 5_000
    assert position["filled_shares"] == 5_000
    assert position["entry_price"] == 1_000.0
    assert position["paper_market_fill"] is True
    assert mode["entry_unfilled_shares"] == 0
    assert mode["entry_fill_contract"] == (
        "paper_market_full_target_at_causal_shioaji_best_quote"
    )
    assert fill["depth_assumption"] == (
        "full_requested_quantity_at_causal_observed_best_quote_"
        "no_exchange_depth_or_fill_claim"
    )
    assert fill["quote_source"] == "shioaji_stock_quote_stream"
    assert fill["book_exchange_at"] == _now(9, 0, 6).isoformat()


def test_causal_paper_market_waits_for_post_signal_exchange_event(tmp_path: Path) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote(open_price=1_000.0, ask=1_000.0, ask_volume=1.0)
    quote.update(
        quote_at=_now(9, 0, 6).isoformat(),
        book_exchange_at=_now(9, 0, 4).isoformat(),
        source="shioaji_stock_quote_stream",
        simtrade=False,
    )
    assert engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(0.5)],
        quotes={"2330": quote},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 0, 7),
    ) == "registered"
    mode = engine.state["modes"][spec.market]
    assert not mode["positions"]
    assert mode["pending_entry_orders"]["2330"]["status"] == "working"
    next_quote = {
        **quote,
        "quote_at": _now(9, 0, 7).isoformat(),
        "book_exchange_at": _now(9, 0, 7).isoformat(),
    }
    engine.process_quotes(quotes={"2330": next_quote}, now=_now(9, 0, 8))
    assert next(iter(mode["positions"].values()))["filled_shares"] == 5_000
    fill = json.loads(engine.fills_path.read_text().splitlines()[-1])
    assert fill["quote_source"] == "shioaji_stock_quote_stream"
    assert fill["book_exchange_at"] == _now(9, 0, 7).isoformat()


def test_regular_quote_evidence_is_source_specific_not_account_mode() -> None:
    observed = _now(9, 0, 7)
    snapshot = {
        "source": "shioaji:stock_snapshot+nonblocking_batch_callbacks",
        "quote_at": _now(9, 0, 6).isoformat(),
        "exchange_quote_at": _now(9, 0, 5).isoformat(),
        "simtrade": None,
    }
    assert not _fresh_regular_execution_quote(snapshot, observed)
    assert not _fresh_regular_execution_quote(
        {**snapshot, "exchange_quote_at": _now(8, 59, 59).isoformat()},
        observed,
    )
    assert not _fresh_regular_execution_quote(
        {**snapshot, "simtrade": True}, observed
    )
    assert not _fresh_regular_execution_quote(
        {
            **snapshot,
            "source": "shioaji_stock_quote_stream",
            "exchange_quote_at": None,
            "simtrade": False,
        },
        observed,
    )
    assert _fresh_regular_execution_quote(
        {
            **snapshot,
            "source": "shioaji_stock_quote_stream",
            "simtrade": False,
        },
        observed,
    )
    assert not _quote_after_signal(
        {
            **snapshot,
            "source": "shioaji_stock_quote_stream",
            "simtrade": False,
        },
        _now(9, 0, 5),
    )
    assert _quote_after_signal(
        {
            **snapshot,
            "source": "shioaji_stock_quote_stream",
            "exchange_quote_at": _now(9, 0, 6).isoformat(),
            "simtrade": False,
        },
        _now(9, 0, 5),
    )
    assert not _fresh_regular_execution_quote(
        {**snapshot, "source": "unknown", "exchange_quote_at": None},
        observed,
    )


def test_causal_paper_market_waits_for_quote_then_fills_non_strict_mode(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
        strict_intraday=False,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    missing = _quote(open_price=1_000.0)
    missing.update(ask=None, ask_volume=None, quote_at=None, simtrade=False)

    assert engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(0.5)],
        quotes={"2330": missing},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 0, 7),
    ) == "registered"
    mode = engine.state["modes"][spec.market]
    assert not mode["positions"]
    assert mode["pending_entry_shares"] == 5_000

    quote = _quote(open_price=1_000.0, ask=1_005.0, ask_volume=1.0)
    quote.update(
        quote_at=_now(9, 0, 8).isoformat(),
        exchange_quote_at=_now(9, 0, 8).isoformat(),
        source="shioaji_stock_quote_stream",
        simtrade=False,
    )
    engine.process_quotes(quotes={"2330": quote}, now=_now(9, 0, 9))

    position = next(iter(mode["positions"].values()))
    assert position["filled_shares"] == 5_000
    assert position["entry_price"] == 1_005.0
    assert mode["pending_entry_shares"] == 0
    assert mode["entry_unfilled_shares"] == 0


def test_interrupted_entry_retry_recovers_from_matching_durable_ledgers(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
        strict_intraday=False,
    )
    state_dir = tmp_path / "state"
    engine = TwDayTradeSimulationEngine(state_dir)
    missing = _quote(open_price=1_000.0)
    missing.update(ask=None, quote_at=None, simtrade=False)
    assert engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(0.5)],
        quotes={"2330": missing},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 0, 7),
    ) == "registered"
    pre_commit_state = json.loads(json.dumps(engine.state))

    quote = _quote(open_price=1_000.0, ask=1_005.0, ask_volume=1.0)
    quote.update(
        quote_at=_now(9, 0, 8).isoformat(),
        book_exchange_at=_now(9, 0, 8).isoformat(),
        source="shioaji_stock_quote_stream",
        simtrade=False,
    )
    engine.process_quotes(quotes={"2330": quote}, now=_now(9, 0, 9))
    fill = json.loads(engine.fills_path.read_text(encoding="utf-8").splitlines()[-1])

    interrupted_mode = pre_commit_state["modes"][spec.market]
    interrupted_mode["entry_retry_pending_commit"] = fill["order_id"]
    engine.state_path.write_text(
        json.dumps(pre_commit_state, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    recovered = TwDayTradeSimulationEngine(state_dir)
    mode = recovered.state["modes"][spec.market]
    assert mode.get("ledger_state_divergence") is None
    assert mode.get("entry_retry_pending_commit") is None
    assert mode["entry_filled_shares"] == 5_000
    assert mode["entry_unfilled_shares"] == 0
    assert mode["pending_entry_shares"] == 0
    assert mode["entry_retry_recovery"]["ledger_replayed_order_ids"] == [
        fill["order_id"]
    ]


@pytest.mark.parametrize("case", ["proxy", "disabled", "fresh_book", "subscribed", "halt", "future_price",
                                  "stop_boundary", "trial", "native_intent", "replay", "unknown_book"])
def test_live_open_capacity_proxy_uses_only_explicit_paper_scope(tmp_path, case):
    from stockagent.live.opening_execution_latency import execution_quantities
    from stockagent.live.tw_day_trade_broker_first import LEDGER_FIELD
    from stockagent.live.tw_day_trade_simulation import CAPACITY_OPEN_ENTRY_PROXY_CONTRACT

    engine = TwDayTradeSimulationEngine(tmp_path / "state", allow_capacity_open_entry_proxy=case != "disabled")
    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET)
    missing = _quote(open_price=1_000.0)
    missing.update(ask=None, quote_at=None, simtrade=False)
    assert engine.register_signal(spec=spec, summary=_summary(), signal_rows=[_row(0.5)],
        quotes={"2330": missing}, eligibility=_eligibility(), eligibility_coverage={},
        now=_now(9, 0, 7)) == "registered"
    mode = engine.state["modes"][spec.market]
    order = mode["pending_entry_orders"]["2330"]
    template = order["position"]
    quantity = order["remaining_shares"]
    assert quantity > 0
    facts = {"symbol": "2330", "session_date": mode["session_date"], "price": 1000.0,
        "source": "twse_tpex:mis", "receipt_sha256": "pinned",
        "source_open_observation_at": _now(9, 0, 1).isoformat(),
        "source_available_by": _now(9, 0, 2).isoformat(), "official_universe_fingerprint": "universe",
        "upper_limit": template["upper_limit"], "lower_limit": template["lower_limit"]}
    quote = {"source": "shioaji_stock_quote_stream", "stream_subscribed": False,
        "stream_capacity_limited": True, "capacity_proxy_excluded": False,
        "capacity_open_entry_reference": facts}
    if case == "fresh_book":
        quote.update(quote_at=_now(9, 0, 8).isoformat(), book_exchange_at=_now(9, 0, 8).isoformat(),
                     ask=1005.0, simtrade=False)
    elif case == "subscribed":
        quote.update(stream_subscribed=True)
    elif case == "halt":
        quote.update(capacity_proxy_excluded=True)
    elif case == "future_price":
        facts["source_available_by"] = _now(9, 0, 10).isoformat()
    elif case == "stop_boundary":
        facts["price"] = template["stop_trigger_price"]
    elif case == "trial":
        quote.update(simtrade=True)
    elif case == "native_intent":
        mode[LEDGER_FIELD] = {"intents": {"prior": {"known": True}}}
    elif case == "replay":
        mode["counterfactual_open_replay"] = True
    elif case == "unknown_book":
        quote.update(stream_capacity_limited=False)
    engine._retry_full_target_entry_orders(mode, {"2330": quote}, _now(9, 0, 9))
    if case not in {"proxy", "fresh_book"}:
        assert not mode["positions"]
        return
    position = next(iter(mode["positions"].values()))
    fills = [json.loads(line) for line in engine.fills_path.read_text().splitlines()]
    assert position["filled_shares"] == quantity
    assert mode["pending_entry_shares"] == 0
    if case == "proxy":
        assert position["entry_price"] == 1000
        assert position["entry_open_capacity_proxy_shares"] == quantity
        assert mode["entry_best_quote_fill_count"] == 0
        assert mode["entry_open_capacity_proxy_fill_count"] == 1
        assert execution_quantities(mode)["live_execution_eligible"] is False
        assert len(fills) == 1
        assert fills[0]["fill_contract"] == CAPACITY_OPEN_ENTRY_PROXY_CONTRACT
        assert fills[0]["fill_at"] == _now(9, 0, 9).isoformat()
        assert fills[0]["quote_at"] is None and fills[0]["broker_fill"] is False
        assert fills[0]["entry_capacity_proxy_evidence"] == facts
    else:
        assert position["entry_price"] == 1005
        assert mode["entry_best_quote_fill_count"] == 1
        assert not position.get("entry_open_capacity_proxy_shares")
    engine._retry_full_target_entry_orders(mode, {"2330": quote}, _now(9, 0, 9))
    assert len(engine.fills_path.read_text().splitlines()) == len(fills)


@pytest.mark.parametrize("policy", [
    ENTRY_FILL_POLICY_CAUSAL_BOOK, ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
])
@pytest.mark.parametrize("recover", [False, True])
def test_pending_retry_completes_one_cohort_and_recovers_without_duplicate_entry(
    tmp_path: Path, policy: str, recover: bool,
) -> None:
    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_BOOK)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote(ask_volume=1.0)
    quote.update(
        quote_at=_now(9, 0, 6).isoformat(), book_exchange_at=_now(9, 0, 6).isoformat(),
        cumulative_volume_lots=100.0, source="shioaji_stock_quote_stream", simtrade=False,
    )
    assert engine.register_signal(
        spec=spec, summary=_summary(), signal_rows=[_row(0.5)], quotes={"2330": quote},
        eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 0, 7),
    ) == "registered"
    mode = engine.state["modes"][spec.market]
    assert mode["entry_filled_shares"] == 1_000
    # A retained partially filled cohort can be resumed under either existing
    # causal policy; neither policy is allowed to create a second cohort.
    mode["configured_entry_fill_policy"] = policy
    before_retry = json.loads(json.dumps(engine.state))
    next_quote = _quote(ask=1_005.0, ask_volume=20.0)
    next_quote.update(
        quote_at=_now(9, 1, 1).isoformat(), book_exchange_at=_now(9, 1, 1).isoformat(),
        cumulative_volume_lots=200.0, source="shioaji_stock_quote_stream", simtrade=False,
    )
    engine.process_quotes(quotes={"2330": next_quote}, now=_now(9, 1, 2))
    fill_bytes = engine.fills_path.read_bytes()
    order_bytes = engine.orders_path.read_bytes()
    fills = [json.loads(line) for line in fill_bytes.splitlines()]
    assert [row["purpose"] for row in fills] == ["entry", "entry_completion"]
    assert [row["quantity"] for row in fills] == [1_000, 4_000]
    if recover:
        before_retry["modes"][spec.market]["entry_retry_pending_commit"] = fills[-1]["order_id"]
        engine.state_path.write_text(json.dumps(before_retry))
        engine = TwDayTradeSimulationEngine(tmp_path / "state")
        mode = engine.state["modes"][spec.market]
        assert mode.get("ledger_state_divergence") is None
        assert mode.get("entry_retry_pending_commit") is None
    assert len(mode["positions"]) == 1
    position = next(iter(mode["positions"].values()))
    assert position["filled_shares"] == 5_000
    assert position["entry_price"] == pytest.approx(1_004.0)
    assert position["entry_fee_twd"] == pytest.approx(sum(row["fee_and_tax_twd"] for row in fills))
    assert mode["entry_unfilled_shares"] == 0
    assert mode["pending_entry_shares"] == 0
    assert engine.fills_path.read_bytes() == fill_bytes
    assert engine.orders_path.read_bytes() == order_bytes


def test_paper_market_order_uses_adverse_open_tick_only_without_causal_quote(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_MARKET_AT_BEST_ELSE_OPEN_TICK,
        entry_price_offset_ticks=1,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote(open_price=1_000.0)
    quote.update({"ask": None, "ask_volume": None, "quote_at": None})

    assert (
        engine.register_signal(
            spec=spec,
            summary=_summary(),
            signal_rows=[_row(0.5)],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 2, 7),
        )
        == "registered"
    )

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    assert position["requested_shares"] == 5_000
    assert position["filled_shares"] == 5_000
    assert position["entry_price"] == 1_005.0
    assert position["synthetic_fallback_fill"] is True
    assert mode["entry_fill_outcome"] == "filled"
    assert mode["entry_synthetic_fallback_fill_count"] == 1
    assert mode["entry_fill_is_synthetic"] is True


@pytest.mark.parametrize(
    ("weight", "expected_entry"),
    ((0.5, 1_005.0), (-0.5, 999.0)),
)
def test_synthetic_open_tick_policy_fills_all_legal_board_lots_at_adverse_tick(
    tmp_path: Path,
    weight: float,
    expected_entry: float,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_SYNTHETIC_OPEN_TICK,
        entry_price_offset_ticks=1,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote(
        open_price=1_000.0,
        bid_volume=0.0,
        ask_volume=0.0,
        minute_volume_lots=0.0,
    )
    quote["bid"] = None
    quote["ask"] = None
    quote["quote_at"] = None

    result = engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(weight)],
        quotes={"2330": quote},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 10),
    )

    assert result == "registered"
    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    assert position["entry_price"] == expected_entry
    assert position["requested_shares"] == 5_000
    assert position["filled_shares"] == 5_000
    assert position["entry_fill_is_synthetic"] is True
    assert position["fill_guaranteed"] is True
    assert mode["entry_fill_outcome"] == "filled"
    assert mode["entry_unfilled_shares"] == 0
    assert mode["signal_reason_counts"] == {"synthetic_open_tick_fill": 1}
    entry_order = next(
        json.loads(line)
        for line in engine.orders_path.read_text().splitlines()
        if json.loads(line)["purpose"] == "entry"
    )
    assert entry_order["order_type"] == "SYNTHETIC_OPEN_TICK"
    assert entry_order["synthetic_fill"] is True


@pytest.mark.parametrize(
    ("with_best_ask", "expected_entry", "expected_exact", "expected_fallback"),
    ((True, 1_000.0, 1, 0), (False, 1_005.0, 0, 1)),
)
def test_historical_hybrid_entry_records_exact_quote_or_adverse_tick_fallback(
    tmp_path: Path,
    with_best_ask: bool,
    expected_entry: float,
    expected_exact: int,
    expected_fallback: int,
) -> None:
    spec = replace(
        _spec(tmp_path),
        entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_BOOK_ELSE_OPEN_TICK,
        entry_price_offset_ticks=1,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    replay = _summary()
    replay.update(
        {
            "simulation_replay": True,
            "entry_fill_contract": (
                "retrospective_historical_best_quote_else_adverse_open_tick_counterfactual"
            ),
        }
    )
    quote = _quote(open_price=1_000.0, ask=1_000.0, ask_volume=1.0)
    quote["quote_at"] = _now(9, 1).isoformat()
    quote["historical_source_quote_at"] = _now(9, 0, 7).isoformat()
    quote["entry_price_source"] = "shioaji:historical_stock_tick_best_ask"
    if not with_best_ask:
        quote["ask"] = None
        quote["ask_volume"] = None
        quote["entry_price_is_synthetic_fallback"] = True
        quote["entry_price_source"] = (
            "official_daily_session_open:adverse_one_legal_tick_fallback"
        )

    assert (
        engine.register_signal(
            spec=spec,
            summary=replay,
            signal_rows=[_row(0.5)],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 1),
            counterfactual_open_replay=True,
        )
        == "registered"
    )

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    assert position["entry_price"] == expected_entry
    assert position["historical_entry_quote_at"] == _now(9, 0, 7).isoformat()
    assert position["entry_fill_is_synthetic"] is (not with_best_ask)
    assert mode["entry_best_quote_fill_count"] == expected_exact
    assert mode["entry_synthetic_fallback_fill_count"] == expected_fallback
    assert mode["entry_fill_is_synthetic"] is (not with_best_ask)


def test_sub_board_lot_signal_finishes_without_requesting_a_quote(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    row = {**_row(0.00001), "open_price": 1_000.0}

    result = engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[row],
        quotes={},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 10),
    )

    assert result == "registered"
    mode = engine.state["modes"][spec.market]
    assert mode["positions"] == {}
    assert mode["signal_counts"] == {"skipped": 1}
    signal = json.loads(engine.signals_path.read_text().splitlines()[-1])
    assert signal["reason"] == "below_one_board_lot"
    page = build_dashboard_signal_page(state_dir=engine.state_dir, limit=10)
    assert page["total"] == 1
    assert page["rows"][0]["target_weight"] == pytest.approx(0.00001)
    assert page["rows"][0]["requested_shares"] == 0
    assert page["rows"][0]["reason"] == "below_one_board_lot"
    assert (
        page["opening_execution_audit"][spec.market]["model_signal_rows_complete"]
        is True
    )
    snapshot = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(9, 1, 11).astimezone(ZoneInfo("UTC")),
    )
    assert not any(
        issue.get("code") == "below_one_board_lot"
        for issue in snapshot["operational_issues"]
    )


def test_operational_issues_expose_intraday_residual_but_not_overnight_inventory() -> (
    None
):
    modes = [
        {
            "market": "tw_day_trade_100m",
            "label": "當沖",
            "engine_status": "margin_carried_waiting_next_signal",
            "open_position_count": 1,
            "stale_position_count": 1,
            "force_exit_failures": 1,
            "last_mark_at": _now(13, 30).isoformat(),
        },
        {
            "market": "tw_overnight_100m",
            "label": "隔日沖",
            "engine_status": "waiting_next_open",
            "open_position_count": 1,
        },
    ]

    issues = dashboard_module._operational_issues(
        modes=modes,
        preopen={},
        observed=_now(13, 31),
    )

    residuals = [row for row in issues if row["code"] == "intraday_residual_open"]
    assert len(residuals) == 1
    assert residuals[0]["market"] == "tw_day_trade_100m"
    assert residuals[0]["severity"] == "error"
    assert "強制退出失敗 1 次" in residuals[0]["detail"]


def test_operational_issues_do_not_call_live_intraday_positions_residual() -> None:
    issues = dashboard_module._operational_issues(
        modes=[
            {
                "market": "tw_day_trade_100m",
                "label": "當沖",
                "session_date": "2026-08-13",
                "engine_status": "active",
                "open_position_count": 3,
                "stale_position_count": 0,
            }
        ],
        preopen={},
        observed=_now(9, 35),
    )

    assert not any(row["code"] == "intraday_residual_open" for row in issues)


def test_entry_sizes_at_open_and_caps_fill_at_half_minute_kbar(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")

    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(0.5)],
        quotes={
            "2330": _quote(
                open_price=500.0,
                ask=1_000.0,
                ask_volume=20.0,
                minute_volume_lots=2.0,
            )
        },
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    assert position["requested_shares"] == 10_000
    assert position["sizing_open_price"] == 500.0
    assert position["entry_price"] == 1_000.0
    assert position["filled_shares"] == 1_000
    entry_order = next(
        json.loads(line)
        for line in engine.orders_path.read_text().splitlines()
        if json.loads(line)["purpose"] == "entry"
    )
    assert entry_order["quantity"] == 1_000
    assert entry_order["status"] == "filled"
    assert entry_order["unfilled_quantity"] == 0
    assert entry_order["model_requested_quantity"] == 10_000
    assert entry_order["target_unsubmitted_quantity"] == 9_000


def test_cumulative_snapshots_only_create_adjacent_minute_volume(
    tmp_path: Path,
) -> None:
    engine = TwDayTradeSimulationEngine(tmp_path / "state")

    at_open = engine.prepare_minute_quotes(
        {"2330": {"cumulative_volume_lots": 3.0}}, now=_now(9, 0)
    )
    first = engine.prepare_minute_quotes(
        {"2330": {"cumulative_volume_lots": 10.0}}, now=_now(9, 1)
    )
    second = engine.prepare_minute_quotes(
        {"2330": {"cumulative_volume_lots": 14.0}}, now=_now(9, 2)
    )
    gap = engine.prepare_minute_quotes(
        {"2330": {"cumulative_volume_lots": 30.0}}, now=_now(9, 4)
    )

    assert at_open["2330"]["minute_volume_lots"] is None
    assert first["2330"]["minute_volume_lots"] == 10.0
    assert second["2330"]["minute_volume_lots"] == 4.0
    assert gap["2330"]["minute_volume_lots"] is None


def test_schema2_open_position_migrates_fail_closed(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "state.json").write_text(
        json.dumps(
            {
                "schema_version": 2,
                "modes": {
                    "tw_day_trade": {"positions": {"legacy": {"signed_shares": 1_000}}}
                },
                "benchmarks": {},
            }
        ),
        encoding="utf-8",
    )

    engine = TwDayTradeSimulationEngine(state_dir)

    mode = engine.state["modes"]["tw_day_trade"]
    assert engine.state["schema_version"] == 4
    assert mode["legacy_execution_contract"] is True
    assert mode["engine_status"] == ("critical_legacy_position_requires_reconciliation")


def test_schema2_legacy_position_reconciles_only_with_executable_close(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    original = TwDayTradeSimulationEngine(tmp_path / "state")
    original.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    persisted = json.loads(original.state_path.read_text(encoding="utf-8"))
    persisted["schema_version"] = 2
    original.state_path.write_text(json.dumps(persisted), encoding="utf-8")
    engine = TwDayTradeSimulationEngine(original.state_dir)
    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    assert mode["legacy_execution_contract"] is True

    no_depth = _quote(last=899.0, bid=898.0, bid_volume=0.0)
    engine.process_quotes(quotes={"2330": no_depth}, now=_now(9, 2))
    assert position["signed_shares"] == 1_000
    assert mode["legacy_execution_contract"] is True

    executable = _quote(last=899.0, bid=898.0, bid_volume=2.0)
    engine.process_quotes(quotes={"2330": executable}, now=_now(9, 3))
    assert position["signed_shares"] == 0
    assert mode["legacy_execution_contract"] is False
    events = [json.loads(line) for line in engine.events_path.read_text().splitlines()]
    assert events[-1]["event"] == "legacy_positions_reconciled"


def test_inside_limit_mode_offsets_long_bracket_one_legal_tick(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        label="inside one tick",
        price_limit_offset_ticks=1,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")

    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(0.1)],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    assert mode["signal_market"] == spec.market
    assert mode["price_limit_offset_ticks"] == 1
    assert mode["fill_guaranteed"] is False
    assert position["take_profit_price"] == 1_095.0
    assert position["stop_trigger_price"] == 901.0

    engine.process_quotes(
        quotes={"2330": _quote(bid=1_095.0, ask=1_100.0, last=1_095.0)},
        now=_now(9, 10),
    )

    assert position["signed_shares"] == 0
    assert position["exit_reason"] == "take_profit_inside_daily_limit_1_tick"


def test_inside_limit_mode_offsets_short_bracket_and_uses_market_stop(
    tmp_path: Path,
) -> None:
    spec = replace(
        _spec(tmp_path),
        price_limit_offset_ticks=1,
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")

    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(-0.1)],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    assert position["take_profit_price"] == 901.0
    assert position["stop_trigger_price"] == 1_095.0

    engine.process_quotes(
        quotes={"2330": _quote(bid=1_095.0, ask=1_096.0, last=1_095.0)},
        now=_now(9, 10),
    )

    assert position["signed_shares"] == 0
    assert position["exit_price"] == 1_096.0
    assert position["exit_reason"] == "stop_loss_inside_daily_limit_1_tick_trigger"


def test_entry_only_fills_displayed_level_one_volume(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")

    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(0.3)],
        quotes={"2330": _quote(ask_volume=1.0)},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    assert position["requested_shares"] == 3_000
    assert position["filled_shares"] == 1_000
    signal = json.loads(engine.signals_path.read_text().splitlines()[-1])
    assert signal["status"] == "partial_depth"
    assert signal["top_book_capacity_shares"] == 1_000


def test_two_sided_live_signal_keeps_each_symbols_independent_fill(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    long_row = {**_row(0.5), "symbol": "2330"}
    short_row = {
        **_row(-0.5),
        "symbol": "2317",
        "name": "鴻海",
    }
    eligibility = {
        **_eligibility(),
        "2317": LiveEligibility(
            symbol="2317",
            venue="twse",
            security_type="stock",
            eligible=True,
            short_open=True,
            covered=True,
            source_date="2026-08-13",
        ),
    }

    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[long_row, short_row],
        quotes={
            "2330": _quote(open_price=100.0, bid=99.0, ask=100.0, ask_volume=1.0)
            | {"lower_limit": 90.0, "upper_limit": 110.0},
            "2317": _quote(open_price=100.0, bid=100.0, ask=101.0, bid_volume=20.0)
            | {"lower_limit": 90.0, "upper_limit": 110.0},
        },
        eligibility=eligibility,
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    mode = engine.state["modes"][spec.market]
    by_symbol = {row["symbol"]: row for row in mode["positions"].values()}
    assert by_symbol["2330"]["filled_shares"] == 1_000
    assert by_symbol["2317"]["filled_shares"] == 20_000
    assert "execution_projection" not in mode


def test_two_sided_live_signal_keeps_executable_side_when_other_side_has_no_depth(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    eligibility = {
        **_eligibility(),
        "2317": LiveEligibility(
            symbol="2317",
            venue="twse",
            security_type="stock",
            eligible=True,
            short_open=True,
            covered=True,
            source_date="2026-08-13",
        ),
    }

    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[
            {**_row(0.5), "symbol": "2330"},
            {**_row(-0.5), "symbol": "2317"},
        ],
        quotes={
            "2330": _quote(bid=99.0, ask=100.0, ask_volume=0.0)
            | {"lower_limit": 90.0, "upper_limit": 110.0},
            "2317": _quote(bid=100.0, ask=101.0, bid_volume=20.0)
            | {"lower_limit": 90.0, "upper_limit": 110.0},
        },
        eligibility=eligibility,
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    mode = engine.state["modes"][spec.market]
    by_symbol = {row["symbol"]: row for row in mode["positions"].values()}
    assert set(by_symbol) == {"2317"}
    assert by_symbol["2317"]["filled_shares"] == 5_000
    assert by_symbol["2317"]["signed_shares"] == -5_000
    assert "execution_projection" not in mode
    assert mode["engine_status"] == "active"


def test_entry_without_displayed_volume_fails_closed(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote()
    quote.pop("ask_volume")

    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": quote},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    assert not engine.state["modes"][spec.market]["positions"]
    signal = json.loads(engine.signals_path.read_text().splitlines()[-1])
    assert signal["reason"] == "marketable_depth_unavailable"


def test_second_same_day_signal_cannot_overwrite_an_open_position(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    result = engine.register_signal(
        spec=spec,
        summary=_summary("signal-2"),
        signal_rows=[_row(-0.1)],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1),
    )

    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    assert result == "blocked"
    assert position["signed_shares"] == 1_000
    assert position["signal_id"] == "signal-1"
    mode = engine.state["modes"][spec.market]
    assert mode["signal_id"] == "signal-1"
    assert mode["last_duplicate_signal_id"] == "signal-2"
    assert mode["last_duplicate_signal_reason"] == "daily_signal_already_consumed"
    assert mode["engine_status"] == "active"


def test_next_day_signal_blocks_when_prior_position_is_unflattened(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    next_day = datetime(2026, 8, 14, 9, 1, 7, tzinfo=TAIPEI)
    summary = _summary("signal-2")
    summary["generated_at"] = datetime(2026, 8, 14, 9, 0, 5, tzinfo=TAIPEI).isoformat()
    quote = _quote()
    quote["quote_at"] = datetime(2026, 8, 14, 9, 1, 6, tzinfo=TAIPEI).isoformat()

    result = engine.register_signal(
        spec=spec,
        summary=summary,
        signal_rows=[_row(-0.1)],
        quotes={"2330": quote},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=next_day,
    )

    assert result == "blocked"
    assert (
        engine.state["modes"][spec.market]["engine_status"]
        == "critical_prior_position_unflattened"
    )


def test_new_live_session_preserves_prior_provisional_equity_provenance(tmp_path):
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    mode = engine._mode(spec)
    mode.update(session_date="2026-08-12", simulation_replay=True,
                provisional_minute_source_coverage=True,
                entry_completed_at="2026-08-12T09:01:00+08:00")
    result = engine.register_signal(spec=spec, summary=_summary(), signal_rows=[_row(0)],
        quotes={"2330": _quote()}, eligibility=_eligibility(), eligibility_coverage={},
        now=_now(9, 1, 7))
    assert result == "registered"
    mode = engine.state["modes"][spec.market]
    assert mode["simulation_replay"] is False
    assert mode["provisional_minute_source_coverage"] is False
    assert mode["cumulative_provisional_minute_source_coverage"] is True
    recovered = TwDayTradeSimulationEngine(tmp_path / "state")
    assert recovered.state["modes"][spec.market]["cumulative_provisional_minute_source_coverage"] is True


def test_first_provisional_replay_marks_cumulative_account_quality(tmp_path):
    spec = replace(_spec(tmp_path), entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
                   historical_counterfactual_provisional=True)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    summary = {**_summary(), "simulation_replay": True,
               "historical_minute_valuation": True,
               "provisional_minute_source_coverage": True,
               "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE}
    assert engine.register_signal(spec=spec, summary=summary, signal_rows=[_row(0)],
        quotes={"2330": _quote()}, eligibility=_eligibility(), eligibility_coverage={},
        now=_now(9, 1), counterfactual_open_replay=True) == "registered"
    mode = engine.state["modes"][spec.market]
    assert mode["provisional_minute_source_coverage"] is True
    assert mode["cumulative_provisional_minute_source_coverage"] is True


def test_only_one_daily_entry_is_allowed_after_the_first_is_closed(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    engine.process_quotes(
        quotes={"2330": _quote(bid=899.0, ask=900.0, last=900.0)},
        now=_now(10, 0),
    )

    result = engine.register_signal(
        spec=spec,
        summary=_summary("signal-2"),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(10, 1),
    )

    assert result == "blocked"
    mode = engine.state["modes"][spec.market]
    assert mode["signal_id"] == "signal-1"
    assert mode["last_duplicate_signal_id"] == "signal-2"
    assert mode["last_duplicate_signal_reason"] == "daily_signal_already_consumed"
    assert mode["engine_status"] == "session_flat_after_exit"


def test_positions_output_keeps_target_and_executed_layers_explicit(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")

    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    output = json.loads(engine.positions_path.read_text(encoding="utf-8"))
    mode = output["modes"][spec.market]
    assert mode["signal_id"] == "signal-1"
    assert mode["target_weights_path"].endswith("target_weights.parquet")
    assert mode["target_positions_path"].endswith("target_positions.md")
    assert mode["target_symbol_count"] == 1
    assert mode["target_risk"]["gross"] == 0.1
    assert len(mode["positions"]) == 1
    assert mode["positions"][0]["signed_shares"] == 1_000


def test_load_repairs_duplicate_signal_identity_from_event_ledger(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    engine.process_quotes(
        quotes={"2330": _quote(bid=899.0, ask=900.0, last=900.0)},
        now=_now(10, 0),
    )
    mode = engine.state["modes"][spec.market]
    mode["signal_id"] = "signal-2"
    engine._event(
        "signal_blocked",
        market=spec.market,
        signal_id="signal-2",
        reason="daily_signal_already_consumed",
    )
    engine._persist(_now(10, 1))

    restored = TwDayTradeSimulationEngine(engine.state_dir)

    restored_mode = restored.state["modes"][spec.market]
    assert restored_mode["signal_id"] == "signal-1"
    assert restored_mode["last_duplicate_signal_id"] == "signal-2"


def test_rearm_flat_session_preserves_audit_and_allows_replacement_signal(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    missing = LiveEligibility(
        symbol="2330",
        venue="twse",
        security_type="stock",
        eligible=False,
        short_open=False,
        covered=False,
        source_date="2026-08-12",
        reason="exact_session_eligibility_missing",
    )
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility={"2330": missing},
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    assert (
        engine.rearm_flat_session(
            spec.market,
            now=_now(9, 30),
            reason="official rules refreshed",
        )
        == "rearmed"
    )
    mode = engine.state["modes"][spec.market]
    assert mode["entry_completed_at"] is None
    assert mode["processed_signal_ids"] == ["signal-1"]

    replacement = _summary("signal-2")
    replacement["generated_at"] = _now(9, 30, 1).isoformat()
    quote = _quote()
    quote["quote_at"] = _now(9, 30, 2).isoformat()
    assert (
        engine.register_signal(
            spec=spec,
            summary=replacement,
            signal_rows=[_row()],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 30, 3),
        )
        == "registered"
    )
    assert next(iter(mode["positions"].values()))["entry_price"] == 1_000.0
    events = [json.loads(line) for line in engine.events_path.read_text().splitlines()]
    assert any(row["event"] == "flat_session_rearmed" for row in events)


def test_rearm_flat_session_refuses_any_position_history(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    engine.process_quotes(
        quotes={"2330": _quote(bid=899.0, ask=900.0, last=900.0)},
        now=_now(9, 10),
    )

    with pytest.raises(RuntimeError, match="position history"):
        engine.rearm_flat_session(
            spec.market,
            now=_now(9, 30),
            reason="must not double enter",
        )


@pytest.mark.parametrize("replay, hour, minute, accepted", [
    (False, 14, 0, False), (True, 14, 0, True), (True, 13, 29, False),
])
def test_postclose_never_filled_rearm_needs_explicit_completed_replay(
    tmp_path: Path, replay: bool, hour: int, minute: int, accepted: bool,
) -> None:
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    spec = _spec(tmp_path)
    engine.register_signal(
        spec=spec, summary=_summary(), signal_rows=[_row()],
        quotes={}, eligibility=_eligibility(), eligibility_coverage={}, now=_now(9, 1, 7),
    )
    kwargs = dict(now=_now(hour, minute), reason="source-pinned completed paper replay",
                  completed_session_replay=replay)
    if not accepted:
        with pytest.raises(RuntimeError, match="outside the entry window"):
            engine.rearm_flat_session(spec.market, **kwargs)
        return
    assert engine.rearm_flat_session(spec.market, **kwargs) == "rearmed"
    event = json.loads(engine.events_path.read_text().splitlines()[-1])
    assert event["recorded_at"] == _now(hour, minute).isoformat()
    assert event["completed_session_replay"] is True
    assert engine.state["modes"][spec.market]["processed_signal_ids"] == ["signal-1"]


def test_non_session_invalidation_voids_only_zero_fill_signal(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    missing = LiveEligibility(
        symbol="2330",
        venue="twse",
        security_type="stock",
        eligible=False,
        short_open=False,
        covered=False,
        source_date="2026-08-12",
        reason="exact_session_eligibility_missing",
    )
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility={"2330": missing},
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    assert (
        engine.invalidate_non_session_flat_signal(
            spec.market,
            now=_now(9, 30),
            reason="official calendar says closed",
        )
        == "invalidated"
    )
    mode = engine.state["modes"][spec.market]
    assert mode["entry_completed_at"] is None
    assert mode["session_valid"] is False
    assert mode["engine_status"] == "invalid_non_trading_session"
    assert mode["processed_signal_ids"] == ["signal-1"]
    engine.update_readiness([spec], now=_now(10, 0))
    assert mode["engine_status"] == "invalid_non_trading_session"
    events = [json.loads(line) for line in engine.events_path.read_text().splitlines()]
    assert events[-1]["event"] == "non_session_signal_invalidated"
    assert events[-1]["positions"] == 0
    assert events[-1]["fills"] == 0

    next_session = datetime(2026, 8, 14, 9, 1, 7, tzinfo=TAIPEI)
    replacement = _summary("signal-2")
    replacement["generated_at"] = datetime(
        2026, 8, 14, 9, 0, 5, tzinfo=TAIPEI
    ).isoformat()
    quote = _quote()
    quote["quote_at"] = datetime(2026, 8, 14, 9, 1, 6, tzinfo=TAIPEI).isoformat()
    assert (
        engine.register_signal(
            spec=spec,
            summary=replacement,
            signal_rows=[_row()],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=next_session,
        )
        == "registered"
    )
    assert mode["session_valid"] is True
    assert "non_session_invalidated_at" not in mode
    assert mode["blocked_reason"] is None


def test_non_session_invalidation_refuses_position_history(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    with pytest.raises(RuntimeError, match="has positions"):
        engine.invalidate_non_session_flat_signal(
            spec.market,
            now=_now(9, 30),
            reason="official calendar says closed",
        )


def test_retire_flat_mode_removes_only_state_and_keeps_audit_log(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 30))

    assert (
        engine.retire_flat_mode(
            spec.market,
            now=_now(8, 31),
            reason="mistaken extra strategy",
        )
        == "retired"
    )
    assert spec.market not in engine.state["modes"]
    events = [json.loads(line) for line in engine.events_path.read_text().splitlines()]
    assert events[-1]["event"] == "simulation_mode_retired"
    assert events[-1]["market"] == spec.market


def test_lower_limit_is_local_stop_not_immediate_sell_limit(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    engine.process_quotes(
        quotes={"2330": _quote(bid=995.0, ask=996.0, last=995.0)},
        now=_now(9, 1),
    )

    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    assert position["signed_shares"] == 1_000
    assert position["stop_order_status"] == "armed_local_trigger"


def test_stop_trigger_is_idempotent_and_uses_executable_bid(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    stop_quote = _quote(bid=899.0, ask=900.0, last=900.0)
    engine.process_quotes(quotes={"2330": stop_quote}, now=_now(10, 0))
    engine.process_quotes(quotes={"2330": stop_quote}, now=_now(10, 1))

    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    assert position["signed_shares"] == 0
    assert position["exit_price"] == 899.0
    assert position["exit_reason"] == "stop_loss_full_price_limit_trigger"
    fills = [json.loads(line) for line in engine.fills_path.read_text().splitlines()]
    assert (
        sum(row["purpose"] == "stop_loss_full_price_limit_trigger" for row in fills)
        == 1
    )


def test_1320_passive_limit_then_1324_market_force_exit(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    engine.process_quotes(
        quotes={"2330": _quote(bid=1005.0, ask=1007.0, last=1006.0)},
        now=_now(13, 20),
    )
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    assert position["eod_limit_price"] == 1007.0
    assert position["signed_shares"] == 1_000

    engine.process_quotes(
        quotes={"2330": _quote(bid=1004.0, ask=1006.0, last=1005.0)},
        now=_now(13, 21),
    )
    assert position["eod_limit_price"] == 1006.0
    assert position["eod_limit_reprice_count"] == 1
    reprice_order = [
        json.loads(line)
        for line in engine.orders_path.read_text().splitlines()
        if json.loads(line)["purpose"] == "13_20_exit_limit_reprice"
    ][-1]
    assert reprice_order["previous_price"] == 1007.0
    assert reprice_order["price"] == 1006.0
    assert reprice_order["pricing_rule"] == "follow_passive_best_until_13_24"

    engine.process_quotes(
        quotes={"2330": _quote(bid=1004.0, ask=1006.0, last=1005.0)},
        now=_now(13, 24),
    )
    assert position["signed_shares"] == 0
    assert position["exit_price"] == 1004.0
    assert position["exit_reason"] == "13_24_market_force_exit"


@pytest.mark.parametrize("fail_prior_batch", [False, True])
def test_1320_batches_late_limits_and_reprices_without_deferring_fills(
    tmp_path, monkeypatch, fail_prior_batch
):
    import stockagent.live.tw_day_trade_simulation as module
    from stockagent.live.paper_journal import open_paper_journal, publish_snapshot

    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine._order({"purpose": "retained"})
    publish_snapshot(engine.orders_path, operation="seed")
    at = _now(13, 21)
    position_ids = [f"lot-{idx}" for idx in range(738)]
    positions = {key: {
        "position_id": key, "market": "test", "symbol": key, "signed_shares": 1_000,
        "side": "long", "entry_price": 1_000.0, "sell_fee_rate": 0.002,
        "lot_size": 1_000, "eod_limit_order_status": "working", "eod_limit_price": 1_008.0,
    } for key in position_ids}
    mode = {"market": "test", "session_date": at.date().isoformat(), "positions": positions}
    fill = position_ids[400]
    positions[fill]["eod_limit_price"] = 1_005.0
    for key in position_ids[::4]:
        if key != fill:
            positions[key]["eod_limit_order_status"] = "not_submitted_no_quote"
    quotes = {key: _quote(bid=1005.0, ask=1007.0, last=1006.0) for key in positions}
    original = module._append_jsonl_many
    calls = []

    def append(path, rows):
        calls.append((path.name, len(rows)))
        if fail_prior_batch and len(calls) == 1:
            raise OSError("prior intent batch did not commit")
        original(path, rows)

    monkeypatch.setattr(module, "_append_jsonl_many", append)
    if fail_prior_batch:
        with pytest.raises(OSError, match="prior intent batch"):
            engine._fill_crossed_exit_limits(mode, quotes, at)
        assert calls == [("orders.jsonl", 400)]
        assert engine._deferred_ledger_rows is None
        assert positions[fill]["signed_shares"] == 1_000
        assert not engine.fills_path.exists()
        return

    engine._fill_crossed_exit_limits(mode, quotes, at)
    assert calls == [("orders.jsonl", 400), ("orders.jsonl", 1),
                     ("fills.jsonl", 1), ("orders.jsonl", 337)]
    with open_paper_journal(engine.orders_path, "r") as handle:
        rows = [json.loads(line) for line in handle]
    assert [row["position_id"] for row in rows[1:]] == position_ids
    assert rows[1]["purpose"] == "13_20_exit_limit_late_quote"
    assert rows[2]["purpose"] == "13_20_exit_limit_reprice"
    assert rows[401]["purpose"] == "13_20_limit_filled"
    assert len(rows) == 739
    assert positions[fill]["signed_shares"] == 0
    assert json.loads(engine.fills_path.read_text())["net_pnl_twd"] == pytest.approx(2990.0)
    assert positions[position_ids[-1]]["signed_shares"] == 1_000


def test_1320_missing_quote_places_limit_on_first_later_quote(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))

    engine.process_quotes(quotes={}, now=_now(13, 20))
    assert position["eod_limit_order_status"] == "not_submitted_no_quote"
    engine.process_quotes(
        quotes={"2330": _quote(bid=1004.0, ask=1006.0)},
        now=_now(13, 21),
    )

    assert position["eod_limit_order_status"] == "working"
    assert position["eod_limit_price"] == 1006.0
    assert position["eod_limit_submitted_at"] == _now(13, 21).isoformat(
        timespec="seconds"
    )


def test_1324_market_then_1325_limit_rod_and_1330_auction_fill(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(0.3)],
        quotes={"2330": _quote(ask_volume=3.0)},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))

    engine.process_quotes(
        quotes={"2330": _quote(bid=1004.0, ask=1006.0, bid_volume=1.0)},
        now=_now(13, 24),
    )
    assert position["signed_shares"] == 2_000
    assert position["status"] == "force_exit_partially_filled"
    mode = engine.state["modes"][spec.market]
    assert mode["force_exit_failures"] == 1
    assert mode["total_equity_twd"] - mode["initial_capital_twd"] == pytest.approx(
        mode["cumulative_realized_net_pnl_twd"] + mode["open_net_liquidation_pnl_twd"]
    )
    assert position["total_net_pnl_twd"] == pytest.approx(
        position["realized_net_pnl_twd"] + position["last_complete_net_pnl_twd"]
    )

    engine.update_readiness([spec], now=_now(14, 0))
    assert (
        engine.state["modes"][spec.market]["engine_status"]
        == "critical_unflattened_after_13_24"
    )

    engine.process_quotes(
        quotes={"2330": _quote(bid=1003.0, ask=1005.0, bid_volume=2.0)},
        now=_now(13, 25),
    )
    assert position["signed_shares"] == 2_000
    assert position["closing_auction_order_status"] == "working"

    engine.process_quotes(
        quotes={
            "2330": _quote(
                bid=1003.0,
                ask=1005.0,
                last=1004.0,
                bid_volume=2.0,
                minute_volume_lots=4.0,
            )
            | {"quote_at": _now(13, 30).isoformat()}
        },
        now=_now(13, 30),
    )
    assert position["signed_shares"] == 0
    assert position["status"] == "closed"
    assert position["total_net_pnl_twd"] == pytest.approx(
        position["realized_net_pnl_twd"]
    )
    assert mode["open_net_liquidation_pnl_twd"] == 0.0
    assert mode["total_equity_twd"] - mode["initial_capital_twd"] == pytest.approx(
        mode["cumulative_realized_net_pnl_twd"]
    )
    dashboard = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(13, 30).astimezone(ZoneInfo("UTC")),
    )
    dashboard_position = dashboard["positions"][0]
    assert dashboard_position["unrealized_net_pnl_twd"] == 0.0
    assert dashboard_position["reconciled_total_net_pnl_twd"] == pytest.approx(
        dashboard_position["realized_net_pnl_twd"]
    )
    assert dashboard_position["pnl_reconciliation_difference_twd"] == pytest.approx(0.0)
    exit_fills = [
        row
        for row in (
            json.loads(line) for line in engine.fills_path.read_text().splitlines()
        )
        if row["purpose"] in {"13_24_market_force_exit", "13_30_closing_auction_fill"}
    ]
    assert [row["quantity"] for row in exit_fills] == [1_000, 2_000]


def test_1324_retries_market_until_1325_without_reusing_minute_capacity(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(0.3)],
        quotes={"2330": _quote(ask_volume=3.0)},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    marks_before = len(engine.marks_path.read_text().splitlines())

    force_quote = _quote(
        bid=1_004.0,
        ask=1_006.0,
        bid_volume=1.0,
        minute_volume_lots=4.0,
    )
    engine.process_quotes(quotes={"2330": force_quote}, now=_now(13, 24, 1))
    assert position["signed_shares"] == 2_000
    engine.process_quotes(
        quotes={"2330": force_quote},
        now=_now(13, 24, 20),
        append_mark_history=False,
    )
    assert position["signed_shares"] == 1_000
    engine.process_quotes(
        quotes={"2330": force_quote},
        now=_now(13, 24, 40),
        append_mark_history=False,
    )
    assert position["signed_shares"] == 1_000
    assert position["force_exit_minute_capacity_shares"] == 2_000
    assert position["force_exit_minute_consumed_shares"] == 2_000
    assert len(engine.marks_path.read_text().splitlines()) == marks_before + 1

    engine.process_quotes(quotes={"2330": force_quote}, now=_now(13, 25))
    assert position["closing_auction_order_status"] == "working"
    assert engine.state["modes"][spec.market]["closing_auction_pending_count"] == 1
    assert position["closing_auction_limit_price"] == 900.0
    auction_order = next(
        row
        for row in (
            json.loads(line) for line in engine.orders_path.read_text().splitlines()
        )
        if row["purpose"] == "13_25_closing_auction_force_exit"
    )
    assert auction_order["side"] == "sell"
    assert auction_order["price"] == 900.0
    assert auction_order["quantity"] == 1_000


def test_1325_short_cover_uses_upper_limit_in_call_auction(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(-0.1)],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))

    engine.process_quotes(
        quotes={
            "2330": _quote(
                bid=998.0,
                ask=1_000.0,
                bid_volume=0.0,
                ask_volume=0.0,
                minute_volume_lots=0.0,
            )
        },
        now=_now(13, 25),
    )

    assert position["signed_shares"] == -1_000
    assert position["closing_auction_order_status"] == "working"
    assert engine.state["modes"][spec.market]["closing_auction_pending_count"] == 1
    assert position["closing_auction_limit_price"] == 1_100.0
    auction_order = next(
        row
        for row in (
            json.loads(line) for line in engine.orders_path.read_text().splitlines()
        )
        if row["purpose"] == "13_25_closing_auction_force_exit"
    )
    assert auction_order["side"] == "buy_to_cover"
    assert auction_order["price"] == 1_100.0


@pytest.mark.parametrize("target_weight", [0.1, -0.1])
def test_1330_residual_is_terminally_flattened_without_exchange_fill_claim(
    tmp_path: Path,
    target_weight: float,
) -> None:
    # Explicit legacy valuation contract, not the current executable path.
    spec = replace(_spec(tmp_path), realistic_execution=False)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(target_weight)],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))

    engine.process_quotes(
        quotes={
            "2330": _quote(
                bid_volume=0.0,
                ask_volume=0.0,
                minute_volume_lots=0.0,
                last=1_000.0,
            )
        },
        now=_now(13, 30),
    )

    mode = engine.state["modes"][spec.market]
    assert position["signed_shares"] == 0
    assert position["exit_reason"] == "13_30_terminal_ledger_flatten"
    assert position["terminal_flatten_price_source"] == "observed_session_close"
    assert position["terminal_flatten_simulation_only"] is True
    assert position["closing_auction_order_status"] == ("terminal_ledger_flattened")
    assert mode["open_position_count"] == 0
    assert mode["force_exit_failures"] == 0
    assert mode["terminal_flatten_count"] == 1
    assert mode["engine_status"] == "session_flat_after_exit"
    terminal_fill = next(
        row
        for row in (
            json.loads(line) for line in engine.fills_path.read_text().splitlines()
        )
        if row["purpose"] == "13_30_terminal_ledger_flatten"
    )
    assert terminal_fill["synthetic_terminal_ledger"] is True
    assert terminal_fill["fill_contract"] == (
        "simulation_terminal_ledger_not_exchange_fill"
    )


def test_new_signal_resets_prior_session_closing_markers(tmp_path: Path) -> None:
    spec = replace(_spec(tmp_path), realistic_execution=False)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 0))
    mode = engine.state["modes"][spec.market]
    prior = "2026-08-12T13:30:00+08:00"
    mode["closing_auction_submitted_at"] = prior
    mode["closing_auction_settled_at"] = prior
    mode["residual_conversion_completed_at"] = prior
    mode["force_exit_failures"] = 99

    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )

    mode = engine.state["modes"][spec.market]
    assert mode["closing_auction_submitted_at"] is None
    assert mode["closing_auction_settled_at"] is None
    assert mode["residual_conversion_completed_at"] is None
    assert mode["force_exit_failures"] == 0

    # Persisted stale markers must also be harmless for a process that loads
    # the current session after it has already accepted the signal.
    mode["closing_auction_submitted_at"] = prior
    mode["closing_auction_settled_at"] = prior
    mode["residual_conversion_completed_at"] = prior
    engine.process_quotes(
        quotes={
            "2330": _quote(
                bid_volume=0.0,
                ask_volume=0.0,
                minute_volume_lots=0.0,
            )
        },
        now=_now(13, 30),
    )
    assert mode["open_position_count"] == 0
    assert str(mode["closing_auction_submitted_at"]).startswith("2026-08-13")
    assert str(mode["closing_auction_settled_at"]).startswith("2026-08-13")
    assert str(mode["residual_conversion_completed_at"]).startswith("2026-08-13")


@pytest.mark.parametrize(
    ("target_weight", "expected_price"),
    [(0.1, 900.0), (-0.1, 1_100.0)],
)
def test_terminal_flatten_uses_adverse_limit_when_close_is_missing(
    tmp_path: Path,
    target_weight: float,
    expected_price: float,
) -> None:
    spec = replace(_spec(tmp_path), realistic_execution=False)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row(target_weight)],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    position = next(iter(engine.state["modes"][spec.market]["positions"].values()))

    engine.process_quotes(
        quotes={
            "2330": _quote(
                bid_volume=0.0,
                ask_volume=0.0,
                minute_volume_lots=0.0,
                last=None,
            )
        },
        now=_now(13, 30),
    )

    mode = engine.state["modes"][spec.market]
    assert position["signed_shares"] == 0
    assert position["exit_price"] == expected_price
    assert position["terminal_flatten_price_source"] == ("adverse_daily_limit_fallback")
    assert mode["terminal_flatten_degraded_count"] == 1


def test_missing_mark_carries_same_position_equity_and_flags_stale(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.register_signal(
        spec=spec,
        summary=_summary(),
        signal_rows=[_row()],
        quotes={"2330": _quote()},
        eligibility=_eligibility(),
        eligibility_coverage={},
        now=_now(9, 1, 7),
    )
    engine.process_quotes(
        quotes={"2330": _quote(bid=1005.0, ask=1006.0, last=1005.0)},
        now=_now(9, 1),
    )
    first = engine.state["modes"][spec.market]["total_equity_twd"]
    engine.process_quotes(quotes={}, now=_now(9, 2))
    mode = engine.state["modes"][spec.market]
    assert mode["total_equity_twd"] == first
    assert mode["stale_position_count"] == 1


def test_exact_session_eligibility_missing_fails_closed(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    rules = tmp_path / "rules"
    rules.mkdir()
    for name in ("twse", "tpex"):
        pl.DataFrame(
            {
                "證券代號": ["2330" if name == "twse" else "8069"],
                "暫停現股賣出後現款買進當沖註記": [""],
                "date": ["2026-08-12"],
            }
        ).write_parquet(rules / f"{name}_day_trade_eligibility.parquet")

    resolved, coverage = load_live_eligibility(
        rule_data_dir=rules,
        parquet_root=spec.parquet_root,
        symbols=["2330"],
        trading_date=date(2026, 8, 13),
    )

    assert not resolved["2330"].covered
    assert not resolved["2330"].eligible
    assert coverage["twse"]["latest_date"] == "2026-08-12"
    with pytest.raises(RuntimeError, match="target=2026-08-13 latest=2026-08-12"):
        require_exact_session_eligibility(
            rule_data_dir=rules,
            parquet_root=spec.parquet_root,
            trading_date=date(2026, 8, 13),
        )

    for path in rules.glob("*_day_trade_eligibility.parquet"):
        frame = pl.read_parquet(path).with_columns(pl.lit("2026-08-13").alias("date"))
        frame.write_parquet(path)
    coverage = require_exact_session_eligibility(
        rule_data_dir=rules,
        parquet_root=spec.parquet_root,
        trading_date=date(2026, 8, 13),
    )
    assert all(row["covered"] for row in coverage.values())


def test_exact_session_eligibility_reads_selected_partition_not_stale_physical_file(tmp_path: Path) -> None:
    from stockagent.data.working_parquet import store_table

    spec = _spec(tmp_path)
    rules = tmp_path / "rules"
    rules.mkdir()
    for venue, symbol in (("twse", "2330"), ("tpex", "8069")):
        path = rules / f"{venue}_day_trade_eligibility.parquet"
        stale = pl.DataFrame({"證券代號": [symbol],
            "暫停現股賣出後現款買進當沖註記": [""], "date": ["2026-08-12"]})
        stale.write_parquet(path)
        current = pl.concat([stale, stale.with_columns(pl.lit("2026-08-13").alias("date"))])
        store_table(path, current.to_arrow(), source_identity={"provider": "test"}, partition_rows=1)

    resolved, coverage = load_live_eligibility(
        rule_data_dir=rules, parquet_root=spec.parquet_root,
        symbols=["2330"], trading_date=date(2026, 8, 13),
    )
    assert resolved["2330"].covered and resolved["2330"].eligible
    assert {venue: row["latest_date"] for venue, row in coverage.items()} == {
        "twse": "2026-08-13", "tpex": "2026-08-13"}
    assert {venue: row["member_count"] for venue, row in coverage.items()} == {
        "twse": 1, "tpex": 1}


def test_quote_snapshot_exposes_bid_ask_and_computes_limits(tmp_path: Path) -> None:
    snapshot = PriceSnapshot(
        prices=np.asarray([100.0]),
        source="fixture",
        open_prices=np.asarray([98.0]),
        volumes=np.asarray([123.0]),
        bid_prices=np.asarray([99.9]),
        ask_prices=np.asarray([100.0]),
        bid_volumes=np.asarray([5.0]),
        ask_volumes=np.asarray([4.0]),
        reference_prices=np.asarray([100.0]),
        timestamps_ms=np.asarray([int(_now(9, 0, 1).timestamp() * 1000)]),
    )
    quotes = quote_map_from_snapshot(["2330"], snapshot, trading_date=date(2026, 8, 13))
    assert quotes["2330"]["bid"] == 99.9
    assert quotes["2330"]["ask"] == 100.0
    assert quotes["2330"]["open"] == 98.0
    assert quotes["2330"]["cumulative_volume_lots"] == 123.0
    assert quotes["2330"]["bid_volume"] == 5.0
    assert quotes["2330"]["ask_volume"] == 4.0
    assert quotes["2330"]["upper_limit"] == 110.0
    assert quotes["2330"]["lower_limit"] == 90.0


def test_etf_brackets_use_etf_ticks_at_boundary(tmp_path: Path) -> None:
    spec = replace(_spec(tmp_path), price_limit_offset_ticks=1)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    row = {**_row(), "symbol": "0050"}
    quote = {
        **_quote(open_price=48.0, bid=47.99, ask=48.0, last=48.0),
        "symbol": "0050",
        "upper_limit": 50.0,
        "lower_limit": 45.0,
    }
    evidence = replace(_eligibility()["2330"], symbol="0050", security_type="etf")
    assert (
        engine.register_signal(
            spec=spec,
            summary=_summary(),
            signal_rows=[row],
            quotes={"0050": quote},
            eligibility={"0050": evidence},
            eligibility_coverage={},
            now=_now(9, 1, 6),
        )
        == "registered"
    )
    positions = engine.state["modes"][spec.market]["positions"]
    position = next(iter(positions.values()))
    assert position["security_type"] == "etf"
    assert position["take_profit_price"] == 49.99
    assert position["stop_trigger_price"] == 45.01


def test_market_benchmarks_are_gross_buy_hold_and_tx_is_fully_collateralized(
    tmp_path: Path,
) -> None:
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    schedule = TaiwanFeeSchedule(
        commission_discount=0.2,
        minimum_commission=20.0,
        commission_rounding="half_up",
        tax_rounding="floor",
    )
    stock_quotes = {
        "0050": {
            "bid": 49.9,
            "ask": 50.0,
            "reference_price": 49.0,
            "quote_at": _now(10, 0).isoformat(),
            "source": "fixture",
        },
        "2330": {
            "bid": 999.0,
            "ask": 1_000.0,
            "reference_price": 990.0,
            "quote_at": _now(10, 0).isoformat(),
            "source": "fixture",
        },
    }
    engine.process_benchmarks(
        stock_quotes=stock_quotes,
        stock_fee_schedule=schedule,
        current_future_contract_code="TXFH6",
        current_future_quote={
            "bid": 45_000.0,
            "ask": 45_001.0,
            "previous_close": 44_900.0,
            "previous_close_date": "2026-08-12",
            "quote_at": _now(10, 0).isoformat(),
            "source": "fixture",
        },
        now=_now(10, 0),
    )

    benchmarks = engine.state["benchmarks"]
    assert benchmarks["benchmark_0050"]["initial_capital_twd"] == 49_000.0
    assert benchmarks["benchmark_0050"]["fixed_fees_twd"] == 0.0
    assert benchmarks["benchmark_0050"]["estimated_entry_cost_twd"] == 20.0
    assert benchmarks["benchmark_2330"]["initial_capital_twd"] == 990_000.0
    tx = benchmarks["benchmark_tx_continuous"]
    assert tx["initial_capital_twd"] == 44_900.0 * 200.0
    assert tx["capital_basis"] == "one_contract_full_notional_1x_no_leverage"
    assert tx["collateral_coverage_ratio"] == 1.0
    assert tx["contract_code"] == "TXFH6"
    assert tx["fixed_fees_twd"] == 0.0
    assert tx["estimated_fixed_fees_twd"] == 60.0
    assert tx["daily_return_pct"] == pytest.approx((45_000.0 / 44_900.0 - 1.0) * 100.0)
    assert tx["return_pct"] == pytest.approx(
        tx["net_pnl_twd"] / tx["initial_capital_twd"] * 100.0
    )

    # A changed Contract V2 target is not spliced until both executable legs
    # coexist: old contract bid to close and new contract ask to reopen.
    engine.process_benchmarks(
        stock_quotes=stock_quotes,
        stock_fee_schedule=schedule,
        current_future_contract_code="TXFI6",
        current_future_quote={
            "bid": 45_199.0,
            "ask": 45_200.0,
            "previous_close": 45_180.0,
            "quote_at": _now(10, 1).isoformat(),
            "source": "fixture",
        },
        previous_future_quote={},
        now=_now(10, 1),
    )
    assert tx["contract_code"] == "TXFH6"
    assert tx["roll_count"] == 0
    assert tx["valuation_source"] == "roll_waiting_for_old_bid_and_new_ask"

    engine.process_benchmarks(
        stock_quotes=stock_quotes,
        stock_fee_schedule=schedule,
        current_future_contract_code="TXFI6",
        current_future_quote={
            "bid": 45_199.0,
            "ask": 45_200.0,
            "previous_close": 45_180.0,
            "previous_close_date": "2026-08-12",
            "quote_at": _now(10, 2).isoformat(),
            "source": "fixture",
        },
        previous_future_quote={"bid": 45_150.0},
        now=_now(10, 2),
    )
    assert tx["contract_code"] == "TXFI6"
    assert tx["roll_count"] == 1
    assert tx["fixed_fees_twd"] == 0.0
    assert tx["estimated_fixed_fees_twd"] == 180.0
    assert tx["last_roll_old_bid"] == 45_150.0
    assert tx["last_roll_new_ask"] == 45_200.0
    assert len(tx["roll_history"]) == 1
    assert tx["roll_history"][0] == {
        "rolled_at": _now(10, 2).isoformat(),
        "from_contract": "TXFH6",
        "to_contract": "TXFI6",
        "old_bid": 45_150.0,
        "old_exit_price": 45_150.0,
        "old_exit_price_source": "executable_old_contract_bid",
        "official_final_settlement": None,
        "new_ask": 45_200.0,
        "old_exit_fee_twd": 60.0,
        "new_entry_fee_twd": 60.0,
        "new_previous_close": 45_180.0,
        "funding_flow_twd": 36_000.0,
        "margin_top_up_twd": 36_000.0,
        "margin_withdrawal_twd": 0.0,
    }
    payload = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(10, 2).astimezone(ZoneInfo("UTC")),
    )
    assert len(payload["benchmarks"]) == 3
    assert len(payload["benchmark_marks"]) == 9
    assert all(
        row["return_pct"]
        == pytest.approx(
            (row["total_equity_twd"] / row["initial_capital_twd"] - 1.0) * 100.0
        )
        for row in payload["benchmark_marks"]
        if row["total_equity_twd"] is not None
    )
    assert "fully collateralized" in payload["source_contract"]["comparison"]


def test_expired_tx_continuous_roll_uses_official_settlement_not_zero(
    tmp_path: Path,
) -> None:
    settlement_path = tmp_path / "tx_final_settlement.parquet"
    pl.DataFrame(
        {
            "settlement_date": [date(2026, 8, 19)],
            "option_series": ["202608"],
            "final_settlement_price": [45_123],
            "source_file": ["official-fsp.html"],
            "source_sha256": ["a" * 64],
            "source_url": ["https://www.taifex.com.tw/cht/5/futIndxFSP"],
        }
    ).write_parquet(settlement_path)
    engine = TwDayTradeSimulationEngine(
        tmp_path / "state",
        final_settlement_path=settlement_path,
    )
    schedule = TaiwanFeeSchedule()
    entry_time = datetime(2026, 8, 19, 10, 0, tzinfo=TAIPEI)
    engine.process_benchmarks(
        stock_quotes={},
        stock_fee_schedule=schedule,
        current_future_contract_code="TXFH6",
        current_future_quote={
            "bid": 45_000.0,
            "ask": 45_001.0,
            "delivery_month": "202608",
            "last_trading_date": "2026-08-19",
            "quote_at": entry_time.isoformat(),
            "source": "fixture",
        },
        now=entry_time,
    )

    # The expiring TX month stops trading at 13:30 on its last trading day.
    # Its same-calendar-day night session already belongs to the next month,
    # so the old leg must use the official FSP without waiting for midnight.
    roll_time = datetime(2026, 8, 19, 15, 0, tzinfo=TAIPEI)
    engine.process_benchmarks(
        stock_quotes={},
        stock_fee_schedule=schedule,
        current_future_contract_code="TXFI6",
        current_future_quote={
            "bid": 45_199.0,
            "ask": 45_200.0,
            "previous_close": 45_180.0,
            "previous_close_date": "2026-08-18",
            "delivery_month": "202609",
            "last_trading_date": "2026-09-16",
            "quote_at": roll_time.isoformat(),
            "source": "fixture",
        },
        previous_future_quote={
            "bid": 0.0,
            "delivery_month": "202608",
            "last_trading_date": "2026-08-19",
        },
        now=roll_time,
    )

    row = engine.state["benchmarks"]["benchmark_tx_continuous"]
    assert row["contract_code"] == "TXFI6"
    assert row["entry_price"] == 45_180.0
    assert row["roll_count"] == 1
    assert row["last_roll_old_bid"] is None
    assert row["last_roll_old_price"] == 45_123.0
    assert row["last_roll_official_final_settlement"] == 45_123.0
    assert row["last_roll_old_price_source"] == (
        "official_taifex_index_final_settlement"
    )
    assert row["realized_gross_pnl_twd"] == pytest.approx((45_123.0 - 45_001.0) * 200.0)
    # The expiry event has no fabricated sell fee; only the new-month entry
    # adds one side after the original entry fee.
    assert row["fixed_fees_twd"] == 0.0
    assert row["estimated_fixed_fees_twd"] == 120.0
    assert row["roll_history"][0]["official_final_settlement"]["price"] == 45_123.0
    assert row["net_pnl_twd"] > -100_000.0


def test_expired_tx_roll_fails_closed_when_official_settlement_is_missing(
    tmp_path: Path,
) -> None:
    missing_path = tmp_path / "missing.parquet"
    engine = TwDayTradeSimulationEngine(
        tmp_path / "state",
        final_settlement_path=missing_path,
    )
    schedule = TaiwanFeeSchedule()
    entry_time = datetime(2026, 8, 19, 10, 0, tzinfo=TAIPEI)
    engine.process_benchmarks(
        stock_quotes={},
        stock_fee_schedule=schedule,
        current_future_contract_code="TXFH6",
        current_future_quote={
            "bid": 45_000.0,
            "ask": 45_001.0,
            "delivery_month": "202608",
            "last_trading_date": "2026-08-19",
        },
        now=entry_time,
    )
    before = dict(engine.state["benchmarks"]["benchmark_tx_continuous"])

    engine.process_benchmarks(
        stock_quotes={},
        stock_fee_schedule=schedule,
        current_future_contract_code="TXFI6",
        current_future_quote={"bid": 45_199.0, "ask": 45_200.0},
        previous_future_quote={"bid": 0.0},
        now=datetime(2026, 8, 20, 9, 0, tzinfo=TAIPEI),
    )

    row = engine.state["benchmarks"]["benchmark_tx_continuous"]
    assert row["contract_code"] == "TXFH6"
    assert row["roll_count"] == 0
    assert row["realized_gross_pnl_twd"] == 0.0
    assert row["total_equity_twd"] == before["total_equity_twd"]
    assert row["valuation_stale"] is True
    assert row["valuation_source"] == (
        "roll_waiting_for_official_final_settlement_and_new_ask"
    )
    assert str(row["roll_blocked_reason"]).startswith(
        "missing_official_final_settlement_file:"
    )


def test_tx_benchmark_rebase_keeps_immutable_origin_across_contract_roll() -> None:
    source = {
        "benchmark_id": "benchmark_tx_continuous",
        "instrument_type": "continuous_long_future",
        "entry_at": "2026-08-13T10:00:00+08:00",
        "entry_price": 45_200.0,
        "origin_entry_at": "2026-08-13T10:00:00+08:00",
        "origin_entry_price": 45_000.0,
        "current_contract_entry_price": 45_200.0,
        "roll_count": 1,
        "net_pnl_twd": 1_000.0,
        "fixed_fees_twd": 180.0,
        "transaction_tax_twd": 540.0,
        "last_mark_price": 45_210.0,
        "valuation_source": "official_settlement_roll",
    }
    origin = {
        "session_date": "2026-08-13",
        "entry_at": "2026-08-13T08:45:00+08:00",
        "entry_price": 44_900.0,
        "initial_capital_twd": 701_000.0,
        "initial_fixed_fees_twd": 60.0,
        "initial_transaction_tax_twd": 180.0,
        "gross_pnl_multiplier": 200.0,
        "live_origin": {
            "entry_at": "2026-08-13T10:00:00+08:00",
            "entry_price": 45_000.0,
            "initial_fixed_fees_twd": 60.0,
            "initial_transaction_tax_twd": 180.0,
        },
    }

    row = _rebase_live_benchmark(source, origin)

    assert row["benchmark_origin_rebased"] is True
    assert row["entry_price"] == 44_900.0
    assert row["current_contract_entry_price"] == 45_200.0
    assert row["net_pnl_twd"] == 21_000.0
    assert row["total_equity_twd"] == 722_000.0
    assert row.get("benchmark_origin_error") is None


@pytest.mark.parametrize("origin_capital,expected_valid", [(8_961_200.0, True), (8_961_000.0, False)])
def test_tx_rolled_legacy_mark_proves_origin_from_retained_capital(
    origin_capital: float, expected_valid: bool
) -> None:
    source = {
        "benchmark_id": "benchmark_tx_continuous",
        "instrument_type": "continuous_long_future",
        "benchmark_accounting_contract_version": 2,
        "entry_at": "2026-08-20T12:18:43+08:00",
        "entry_price": 45_759.0,  # Rolled contract, not original entry.
        "roll_count": 1,
        "initial_capital_twd": origin_capital,
        "buy_hold_wealth_index": 1.04,
    }
    origin = {
        "entry_at": "2026-08-13T08:45:00+08:00",
        "entry_price": 34_827.0,
        "initial_capital_twd": 6_965_400.0,
        "gross_pnl_multiplier": 200.0,
        "canonical_buy_hold_wealth_at_live_origin": 1.25,
        "live_origin": {
            "entry_at": "2026-08-20T12:18:43+08:00",
            "entry_price": 44_806.0,
        },
    }

    row = _rebase_live_benchmark(source, origin)
    if expected_valid:
        assert row["benchmark_origin_rebased"] is True
        assert row["benchmark_origin_identity_source"] == "retained_origin_capital_after_roll"
        assert row["total_equity_twd"] == pytest.approx(6_965_400.0 * 1.25 * 1.04)
    else:
        assert row["benchmark_origin_error"] == "live_entry_no_longer_matches_audited_origin"
        assert row["total_equity_twd"] is None


def test_tx_benchmark_mark_persists_immutable_origin_after_roll(tmp_path: Path) -> None:
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine._append_benchmark_mark(
        {
            "benchmark_id": "benchmark_tx_continuous",
            "entry_at": "2026-08-20T12:18:43+08:00",
            "entry_price": 45_759.0,
            "origin_entry_at": "2026-08-20T12:18:43+08:00",
            "origin_entry_price": 44_806.0,
            "roll_count": 1,
        },
        now=_now(9, 25),
    )
    row = json.loads(engine.benchmark_marks_path.read_text(encoding="utf-8").splitlines()[-1])
    assert row["entry_price"] == 45_759.0
    assert row["origin_entry_price"] == 44_806.0
    assert row["origin_entry_at"] == "2026-08-20T12:18:43+08:00"


def test_tx_benchmark_rebase_uses_audited_roll_offset_without_calendar_gap() -> None:
    source = {
        "benchmark_id": "benchmark_tx_continuous",
        "instrument_type": "continuous_long_future",
        "entry_at": "2026-08-20T12:18:43+08:00",
        "entry_price": 44_806.0,
        "origin_entry_at": "2026-08-20T12:18:43+08:00",
        "origin_entry_price": 44_806.0,
        "net_pnl_twd": 1_000.0,
        "fixed_fees_twd": 60.0,
        "transaction_tax_twd": 180.0,
        "last_mark_price": 44_810.0,
        "valuation_source": "live_book",
    }
    origin = {
        "session_date": "2026-08-13",
        "entry_at": "2026-08-13T08:45:00+08:00",
        "entry_price": 45_350.0,
        "initial_capital_twd": 701_000.0,
        "initial_fixed_fees_twd": 60.0,
        "initial_transaction_tax_twd": 180.0,
        "gross_pnl_multiplier": 200.0,
        "live_net_pnl_offset_twd": -2_500.0,
        "fixed_fees_twd_to_live_origin": 120.0,
        "transaction_tax_twd_to_live_origin": 520.0,
        "live_origin": {
            "entry_at": "2026-08-20T12:18:43+08:00",
            "entry_price": 44_806.0,
            "initial_fixed_fees_twd": 60.0,
            "initial_transaction_tax_twd": 180.0,
        },
    }

    row = _rebase_live_benchmark(source, origin)

    assert row["net_pnl_twd"] == -1_500.0
    assert row["total_equity_twd"] == 699_500.0
    assert row["fixed_fees_twd"] == 120.0
    assert row["transaction_tax_twd"] == 520.0


def test_tx_benchmark_rebase_chain_links_schema2_buy_hold_wealth() -> None:
    source = {
        "benchmark_id": "benchmark_tx_continuous",
        "instrument_type": "continuous_long_future",
        "origin_entry_at": "2026-08-20T13:45:00+08:00",
        "origin_entry_price": 45_000.0,
        "entry_price": 46_000.0,
        "buy_hold_wealth_index": 1.02,
        "daily_return_pct": 0.5,
    }
    origin = {
        "session_date": "2026-08-13",
        "entry_at": "2026-08-12T13:45:00+08:00",
        "entry_price": 44_000.0,
        "initial_capital_twd": 8_800_000.0,
        "canonical_buy_hold_wealth_at_live_origin": 1.10,
        "live_origin": {
            "entry_at": "2026-08-20T13:45:00+08:00",
            "entry_price": 45_000.0,
        },
    }

    row = _rebase_live_benchmark(source, origin)

    assert row["buy_hold_wealth_index"] == pytest.approx(1.122)
    assert row["return_pct"] == pytest.approx(12.2)
    assert row["total_equity_twd"] == pytest.approx(9_873_600.0)
    assert row["daily_return_pct"] == 0.5
    assert row["counterfactual_open_replay"] is False


def test_stock_benchmark_rebase_hides_incomplete_total_return_marks() -> None:
    row = _rebase_live_benchmark(
        {
            "benchmark_id": "benchmark_0050",
            "instrument_type": "stock_buy_and_hold",
            "total_return_contract": "official_ex_date_reference_reinvestment_v1",
            "valuation_source": ("corporate_action_reference_unavailable_fail_closed"),
            "valuation_stale": True,
            "initial_capital_twd": 100_000.0,
            "total_equity_twd": 101_000.0,
            "net_pnl_twd": 1_000.0,
            "return_fraction": 0.01,
            "return_pct": 1.0,
        },
        None,
    )

    assert row["total_equity_twd"] is None
    assert row["net_pnl_twd"] is None
    assert row["return_fraction"] is None
    assert row["return_pct"] is None
    assert row["benchmark_origin_error"] == "total_return_source_incomplete"


def test_stock_benchmark_reinvests_official_actions_once(tmp_path: Path) -> None:
    reference = tmp_path / "tw_corporate_action_reference.parquet"
    pl.DataFrame(
        {
            "date": [date(2026, 8, 14), date(2026, 8, 15)],
            "symbol": ["0050", "0050"],
            "previous_close": [100.0, 95.0],
            "reference_price": [95.0, 47.5],
            "event_type": ["息", "權"],
        }
    ).write_parquet(reference)
    reference.with_suffix(".summary.json").write_text(
        json.dumps(
            {
                "coverage_complete": True,
                "failure_count": 0,
                "end_date": "2026-08-15",
            }
        ),
        encoding="utf-8",
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    schedule = TaiwanFeeSchedule(
        commission_discount=0.2,
        minimum_commission=20.0,
        commission_rounding="half_up",
        tax_rounding="floor",
    )

    def process(observed: datetime, stock_price: float) -> None:
        engine.process_benchmarks(
            stock_quotes={
                "0050": {
                    "bid": stock_price,
                    "ask": stock_price,
                    "quote_at": observed.isoformat(),
                    "source": "fixture",
                },
                "2330": {
                    "bid": 1_000.0,
                    "ask": 1_000.0,
                    "quote_at": observed.isoformat(),
                    "source": "fixture",
                },
            },
            stock_fee_schedule=schedule,
            current_future_contract_code="TXFH6",
            current_future_quote={
                "bid": 45_000.0,
                "ask": 45_000.0,
                "quote_at": observed.isoformat(),
                "source": "fixture",
            },
            corporate_action_reference_path=reference,
            now=observed,
        )

    process(datetime(2026, 8, 13, 10, 0, tzinfo=TAIPEI), 100.0)
    process(datetime(2026, 8, 15, 10, 0, tzinfo=TAIPEI), 47.5)
    row = engine.state["benchmarks"]["benchmark_0050"]
    assert row["corporate_action_factor"] == pytest.approx(100.0 / 47.5)
    assert row["adjusted_quantity"] == pytest.approx(1_000 * 100.0 / 47.5)
    assert row["corporate_action_count"] == 2
    assert row["last_corporate_action_date"] == "2026-08-15"
    assert row["corporate_action_coverage"] is True
    assert row["total_return_contract"] == (
        "official_ex_date_reference_reinvestment_v1"
    )
    first_total = row["total_equity_twd"]

    process(datetime(2026, 8, 15, 10, 1, tzinfo=TAIPEI), 47.5)
    assert row["corporate_action_count"] == 2
    assert row["corporate_action_factor"] == pytest.approx(100.0 / 47.5)
    assert row["total_equity_twd"] == pytest.approx(first_total)


def test_benchmark_actions_follow_daily_manifest_not_preserved_flat_file_or_stale_receipt(tmp_path):
    import polars as pl
    from stockagent.data.working_parquet import store_table, byte_object_receipt
    p=tmp_path/"tw_corporate_action_reference.parquet"
    day=date(2026,12,11)
    original=pl.DataFrame({"date":[day],"symbol":["0050"],"previous_close":[50.],
                           "reference_price":[49.],"event_type":["息"]})
    original.write_parquet(p)
    changed=original.with_columns(pl.lit(48.).alias("reference_price"))
    store_table(p,changed,source_identity={"contract":"test"})
    summary=p.with_suffix(".summary.json")
    def write(receipt):
        summary.write_text(json.dumps({"end_date":str(day),"schema_version":4,"coverage_complete":True,
                                       "failure_count":0,"output_receipt":receipt}))
    proof=byte_object_receipt(p)
    write(proof)
    engine=TwDayTradeSimulationEngine(tmp_path/"private")
    engine._load_corporate_actions(p)
    assert engine._corporate_action_coverage_end==day
    assert engine._corporate_actions_by_symbol["0050"][0]["reference_price"]==48.
    store_table(p,original,source_identity={"contract":"test"})
    engine._load_corporate_actions(p)
    assert engine._corporate_action_coverage_end is None and "receipt" in engine._corporate_action_load_error
    write(byte_object_receipt(p))
    engine._load_corporate_actions(p)
    assert engine._corporate_actions_by_symbol["0050"][0]["reference_price"]==49.


def test_stock_benchmark_bridges_one_live_session_with_official_reference(
    tmp_path: Path,
) -> None:
    reference = tmp_path / "tw_corporate_action_reference.parquet"
    pl.DataFrame(
        {
            "date": [date(2026, 8, 14)],
            "symbol": ["0050"],
            "previous_close": [100.0],
            "reference_price": [95.0],
            "event_type": ["息"],
        }
    ).write_parquet(reference)
    reference.with_suffix(".summary.json").write_text(
        json.dumps(
            {
                "coverage_complete": True,
                "failure_count": 0,
                "end_date": "2026-08-14",
            }
        ),
        encoding="utf-8",
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    schedule = TaiwanFeeSchedule()
    entry_time = datetime(2026, 8, 13, 10, 0, tzinfo=TAIPEI)
    mark_time = datetime(2026, 8, 17, 10, 0, tzinfo=TAIPEI)

    engine.process_benchmarks(
        stock_quotes={
            "0050": {
                "bid": 100.0,
                "ask": 100.0,
                "quote_at": entry_time.isoformat(),
                "source": "fixture",
            }
        },
        stock_fee_schedule=schedule,
        current_future_contract_code=None,
        current_future_quote={},
        corporate_action_reference_path=reference,
        now=entry_time,
    )
    live_quote = {
        "bid": 47.5,
        "ask": 47.6,
        "reference_price": 47.5,
        "reference_price_source": "twse_tpex:mis_static_limits",
        "previous_close": 95.0,
        "previous_close_date": "2026-08-14",
        "previous_close_source": "twse_official:0050_features.parquet",
        "quote_at": mark_time.isoformat(),
        "source": "fixture",
    }
    engine.process_benchmarks(
        stock_quotes={"0050": live_quote},
        stock_fee_schedule=schedule,
        current_future_contract_code=None,
        current_future_quote={},
        corporate_action_reference_path=reference,
        now=mark_time,
    )

    row = engine.state["benchmarks"]["benchmark_0050"]
    assert row["label"] == "0050 元大台灣50（含息）"
    assert row["return_type"] == "total_return"
    assert row["corporate_action_factor"] == pytest.approx(100.0 / 47.5)
    assert row["adjusted_quantity"] == pytest.approx(1_000 * 100.0 / 47.5)
    assert row["corporate_action_count"] == 2
    assert row["corporate_action_coverage"] is True
    assert row["corporate_action_coverage_end"] == "2026-08-17"
    assert row["corporate_action_status"] == (
        "official_reference_complete_with_current_session_reference"
    )
    assert row["valuation_stale"] is False
    assert row["current_session_reference_price"] == 47.5
    assert row["previous_official_close"] == 95.0
    first_total = row["total_equity_twd"]

    engine.process_benchmarks(
        stock_quotes={"0050": live_quote},
        stock_fee_schedule=schedule,
        current_future_contract_code=None,
        current_future_quote={},
        corporate_action_reference_path=reference,
        now=mark_time.replace(minute=1),
    )
    assert row["corporate_action_count"] == 2
    assert row["corporate_action_factor"] == pytest.approx(100.0 / 47.5)
    assert row["total_equity_twd"] == pytest.approx(first_total)


def test_stock_benchmark_rejects_noncontiguous_live_reference_bridge(
    tmp_path: Path,
) -> None:
    reference = tmp_path / "tw_corporate_action_reference.parquet"
    pl.DataFrame(
        {
            "date": [date(2026, 8, 13)],
            "symbol": ["0050"],
            "previous_close": [100.0],
            "reference_price": [95.0],
            "event_type": ["息"],
        }
    ).write_parquet(reference)
    reference.with_suffix(".summary.json").write_text(
        json.dumps(
            {
                "coverage_complete": True,
                "failure_count": 0,
                "end_date": "2026-08-13",
            }
        ),
        encoding="utf-8",
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine._load_corporate_actions(reference)

    factor, actions, status = engine._stock_total_return_adjustment(
        symbol="0050",
        entry_at="2026-08-12T09:00:00+08:00",
        mark_date=date(2026, 8, 17),
        current_reference_price=95.0,
        previous_close=100.0,
        previous_close_date="2026-08-14",
    )

    assert factor is None
    assert actions == []
    assert status == "current_session_previous_close_not_contiguous"


def test_same_session_stock_benchmark_does_not_require_future_close_receipt(
    tmp_path: Path,
) -> None:
    reference = tmp_path / "tw_corporate_action_reference.parquet"
    pl.DataFrame(
        {
            "date": [date(2026, 8, 14)],
            "symbol": ["0050"],
            "previous_close": [100.0],
            "reference_price": [95.0],
            "event_type": ["息"],
        }
    ).write_parquet(reference)
    reference.with_suffix(".summary.json").write_text(
        json.dumps(
            {
                "coverage_complete": True,
                "failure_count": 0,
                "end_date": "2026-08-14",
            }
        ),
        encoding="utf-8",
    )
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    observed = datetime(2026, 8, 17, 10, 0, tzinfo=TAIPEI)
    engine.process_benchmarks(
        stock_quotes={
            "0050": {
                "bid": 100.0,
                "ask": 100.1,
                "quote_at": observed.isoformat(),
                "source": "fixture",
            },
            "2330": {
                "bid": 1_000.0,
                "ask": 1_001.0,
                "quote_at": observed.isoformat(),
                "source": "fixture",
            },
        },
        stock_fee_schedule=TaiwanFeeSchedule(),
        current_future_contract_code="TXFH6",
        current_future_quote={
            "bid": 45_000.0,
            "ask": 45_001.0,
            "quote_at": observed.isoformat(),
            "source": "fixture",
        },
        corporate_action_reference_path=reference,
        now=observed,
    )

    for benchmark_id in ("benchmark_0050", "benchmark_2330"):
        row = engine.state["benchmarks"][benchmark_id]
        assert row["corporate_action_status"] == "same_session_no_action_boundary"
        assert row["corporate_action_factor"] == 1.0
        assert row["last_mark_price"] is not None
        assert row["return_pct"] is not None
        assert row["valuation_stale"] is False


def test_dashboard_history_rebases_only_selected_return_not_cumulative_assets(
    tmp_path: Path,
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    rows = [
        {
            "market": "tw_day_trade",
            "minute": "2026-08-13T10:00+08:00",
            "initial_capital_twd": 100.0,
            "total_equity_twd": 101.0,
        },
        {
            "market": "tw_day_trade",
            "minute": "2026-08-14T09:30+08:00",
            "initial_capital_twd": 100.0,
            "total_equity_twd": 102.0,
        },
        {
            "market": "tw_day_trade",
            "minute": "2026-08-14T10:00+08:00",
            "initial_capital_twd": 100.0,
            "total_equity_twd": 103.0,
        },
    ]
    (root / "marks.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )

    one_hour = build_dashboard_history_snapshot(state_dir=root, range_key="1h")
    all_time = build_dashboard_history_snapshot(state_dir=root, range_key="all")
    selected_day = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        start_date="2026-08-14",
        end_date="2026-08-14",
    )

    assert one_hour["range"] == "1h"
    assert one_hour["raw_points_in_range"] == 2
    assert [row["return_pct"] for row in one_hour["history"]] == pytest.approx(
        [0.0, (103.0 / 102.0 - 1.0) * 100.0]
    )
    assert all_time["raw_points_in_range"] == 3
    assert selected_day["start_date"] == "2026-08-14"
    assert selected_day["end_date"] == "2026-08-14"
    assert selected_day["available_start_date"] == "2026-08-13"
    assert selected_day["available_end_date"] == "2026-08-14"
    assert selected_day["raw_points_in_range"] == 2
    assert [row["return_pct"] for row in selected_day["history"]] == pytest.approx(
        [0.0, (103.0 / 102.0 - 1.0) * 100.0]
    )
    assert [
        row["cumulative_return_pct"] for row in selected_day["history"]
    ] == pytest.approx([2.0, 3.0])
    assert all("period_return_pct" not in row for row in selected_day["history"])
    assert selected_day["curve_granularity"] == "1m"
    assert selected_day["return_basis"] == "selected_range_first_visible_mark"
    assert selected_day["cumulative_return_basis"] == (
        "initial_capital_cumulative_total_equity"
    )
    assert selected_day["period_return_basis"] == "selected_range_first_visible_mark"
    assert len(selected_day["range_summary"]) == 1
    summary = selected_day["range_summary"][0]
    assert summary["series_id"] == "tw_day_trade"
    assert summary["baseline_kind"] == "first_visible_mark"
    assert summary["baseline_equity_twd"] == 102.0
    assert summary["initial_capital_twd"] == 100.0
    assert summary["end_equity_twd"] == 103.0
    assert summary["range_net_pnl_twd"] == 1.0
    assert summary["cumulative_net_pnl_twd"] == 3.0
    assert summary["cumulative_return_pct"] == pytest.approx(3.0)
    assert summary["period_return_pct"] == pytest.approx(103.0 / 102.0 * 100.0 - 100.0)
    assert summary["return_pct"] == pytest.approx(summary["period_return_pct"])
    assert summary["point_count"] == 2
    assert summary["expected_minute_points"] == 270
    assert selected_day["expected_strategy_session_points_from_09_01"] == 270


def test_dashboard_history_hides_retired_modes_and_invalidates_cached_curves(
    tmp_path: Path,
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    (root / "marks.jsonl").write_text(
        "".join(
            json.dumps(
                {
                    "market": market,
                    "minute": "2026-09-24T09:01+08:00",
                    "initial_capital_twd": 100.0,
                    "total_equity_twd": 101.0,
                }
            ) + "\n"
            for market in ("retired", "active")
        ),
        encoding="utf-8",
    )
    first = build_dashboard_history_snapshot(state_dir=root, range_key="all")
    assert {row["series_id"] for row in first["range_summary"]} == {
        "retired", "active"
    }

    (root / "state.json").write_text(
        json.dumps({"enabled_markets": ["active"]}), encoding="utf-8"
    )
    for resolution in ("sampled", "1m"):
        result = build_dashboard_history_snapshot(
            state_dir=root,
            range_key="all",
            resolution=resolution,
            history_encoding="minute_columns_v2",
        )
        assert [row["series_id"] for row in result["range_summary"]] == ["active"]
        assert result["raw_points_in_range"] == 1
        if resolution == "sampled":
            assert [row["series_id"] for row in result["history"]] == ["active"]
        else:
            assert [row["series_id"] for row in result["minute_series"]] == ["active"]


def test_dashboard_history_excludes_pre_0901_strategy_operational_mark(
    tmp_path: Path,
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    rows = [
        {
            "market": "tw_day_trade",
            "minute": "2026-09-03T09:00+08:00",
            "initial_capital_twd": 100.0,
            "total_equity_twd": 100.5,
        },
        {
            "market": "tw_day_trade",
            "minute": "2026-09-03T09:01+08:00",
            "initial_capital_twd": 100.0,
            "total_equity_twd": 101.0,
        },
    ]
    (root / "marks.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )

    payload = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        start_date="2026-09-03",
        end_date="2026-09-03",
    )

    assert payload["raw_points_in_range"] == 1
    assert [row["minute"] for row in payload["history"]] == ["2026-09-03T01:01+00:00"]


def test_dashboard_history_cache_ignores_repairs_before_selected_start(
    tmp_path: Path,
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    marks_path = root / "marks.jsonl"
    rows = [
        {
            "market": "tw_day_trade",
            "minute": "2026-08-13T10:00+08:00",
            "initial_capital_twd": 100.0,
            "total_equity_twd": 101.0,
        },
        {
            "market": "tw_day_trade",
            "minute": "2026-08-14T09:30+08:00",
            "initial_capital_twd": 100.0,
            "total_equity_twd": 102.0,
        },
    ]
    marks_path.write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )
    first = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        start_date="2026-08-14",
        end_date="2026-08-14",
    )
    assert first["range_summary"][0]["baseline_equity_twd"] == 102.0

    with marks_path.open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "market": "tw_day_trade",
                    "minute": "2026-08-13T13:30+08:00",
                    "initial_capital_twd": 100.0,
                    "total_equity_twd": 101.5,
                }
            )
            + "\n"
        )
    second = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        start_date="2026-08-14",
        end_date="2026-08-14",
    )
    assert second == first


def test_dashboard_history_cache_ignores_appends_after_an_old_selected_day(
    tmp_path: Path, monkeypatch
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    marks_path = root / "marks.jsonl"
    marks_path.write_text(
        json.dumps(
            {
                "market": "tw_day_trade",
                "minute": "2026-08-13T09:01+08:00",
                "initial_capital_twd": 100.0,
                "total_equity_twd": 101.0,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    first = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        start_date="2026-08-13",
        end_date="2026-08-13",
    )
    with marks_path.open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "market": "tw_day_trade",
                    "minute": "2026-08-14T09:01+08:00",
                    "initial_capital_twd": 100.0,
                    "total_equity_twd": 102.0,
                }
            )
            + "\n"
        )
    monkeypatch.setattr(
        dashboard_module,
        "_rows_for_sessions",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("a later live append must not reparse an immutable old day")
        ),
    )
    second = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        start_date="2026-08-13",
        end_date="2026-08-13",
    )
    assert second == first


def test_dashboard_history_memory_cache_can_be_disabled_for_gateway(
    tmp_path: Path,
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    (root / "marks.jsonl").write_text(
        json.dumps(
            {
                "market": "tw_day_trade",
                "minute": "2026-08-13T09:01+08:00",
                "initial_capital_twd": 100.0,
                "total_equity_twd": 101.0,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    with dashboard_module._HISTORY_SNAPSHOT_CACHE_LOCK:
        dashboard_module._HISTORY_SNAPSHOT_CACHE.clear()
    try:
        payload = build_dashboard_history_snapshot(
            state_dir=root,
            range_key="all",
            resolution="1m",
            use_memory_cache=False,
        )
        assert payload["returned_points"] == 1
        with dashboard_module._HISTORY_SNAPSHOT_CACHE_LOCK:
            assert dashboard_module._HISTORY_SNAPSHOT_CACHE == {}
    finally:
        with dashboard_module._HISTORY_SNAPSHOT_CACHE_LOCK:
            dashboard_module._HISTORY_SNAPSHOT_CACHE.clear()


@pytest.mark.parametrize(
    ("history_encoding", "cache_version"),
    (("minute_columns_v1", "v1"), ("minute_columns_v2", "v2")),
)
def test_lossless_history_projection_survives_process_memory_cache_loss(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    history_encoding: str,
    cache_version: str,
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache_dir))
    (root / "marks.jsonl").write_text(
        json.dumps(
            {
                "market": "tw_day_trade",
                "session_date": "2026-08-13",
                "minute": "2026-08-13T09:01+08:00",
                "initial_capital_twd": 100.0,
                "total_equity_twd": 101.0,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    first = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        resolution="1m",
        history_encoding=history_encoding,
        use_memory_cache=False,
    )
    assert first["returned_points"] == 1
    assert list(cache_dir.glob(f"history-projection-all-1m-{cache_version}-*.json.gz"))

    with dashboard_module._HISTORY_SNAPSHOT_CACHE_LOCK:
        dashboard_module._HISTORY_SNAPSHOT_CACHE.clear()

    def fail_raw_scan(_path: Path) -> object:
        raise AssertionError("an unchanged canonical projection must be restored")

    monkeypatch.setattr(dashboard_module, "_all_json_objects", fail_raw_scan)
    restored = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        resolution="1m",
        history_encoding=history_encoding,
        use_memory_cache=False,
    )
    assert restored == first


@pytest.mark.parametrize("initial", [None, "not-a-number"])
@pytest.mark.parametrize("fallback", [None, 0.0, "fraction_overflow"])
def test_dashboard_history_preserves_invalid_capital_short_circuit(tmp_path, monkeypatch, initial, fallback):
    root = tmp_path / "state"
    root.mkdir()
    row = {"market": "tw_day_trade", "minute": "2026-08-14T09:30+08:00",
           "initial_capital_twd": initial, "total_equity_twd": 10**400}
    if fallback == "fraction_overflow":
        row["return_fraction"] = 10**400
    elif fallback is not None:
        row["return_pct"] = fallback
    (root / "marks.jsonl").write_text(json.dumps(row) + "\n", encoding="utf-8")
    monkeypatch.setattr(dashboard_module, "_native_ledger_frame", lambda *args, **kwargs: None)
    kwargs = dict(state_dir=root, range_key="all", use_memory_cache=False,
                  use_persistent_cache=False, use_session_projection=False)
    if fallback is None:
        # The canonical initial-capital failure returns before touching a
        # non-representable equity when no fallback return exists.
        assert build_dashboard_history_snapshot(**kwargs)["raw_points_in_range"] == 0
    else:
        # A supplied return still follows the original fallback/field parse
        # order and fails rather than silently coercing this invalid row.
        with pytest.raises(OverflowError):
            build_dashboard_history_snapshot(**kwargs)


@pytest.mark.parametrize("product", ["tw_day_trade", "tw_overnight"])
@pytest.mark.parametrize("resolution,encoding", [
    ("sampled", "minute_columns_v1"),
    ("1m", "minute_columns_v1"),
    ("1m", "minute_columns_v2"),
])
def test_optional_native_history_storage_preserves_complete_projection(
    tmp_path, monkeypatch, product, resolution, encoding,
):
    import builtins
    import sys
    import types

    fallback = types.ModuleType("_dashboard_history_storage_fallback")
    fallback.__file__ = dashboard_module.__file__
    original_import = builtins.__import__

    def without_native_record(name, *args, **kwargs):
        if name == "msgspec":
            raise ImportError("exercise optional record fallback")
        return original_import(name, *args, **kwargs)

    fallback.__dict__["__builtins__"] = {**vars(builtins), "__import__": without_native_record}
    monkeypatch.setitem(sys.modules, fallback.__name__, fallback)
    source = Path(dashboard_module.__file__).read_bytes()
    exec(compile(source, fallback.__file__, "exec"), fallback.__dict__)
    assert fallback._NATIVE_HISTORY_POINTS is False
    root = tmp_path / "state"
    root.mkdir()
    (root / "state.json").write_text(json.dumps({"product": product}))
    marks = [
        {"market": "strategy", "minute": f"2026-08-14T{minute}+08:00",
         "initial_capital_twd": "100.0", "total_equity_twd": equity,
         "historical_minute_replay": True, "valuation_stale": index % 2,
         "missing_price_position_count": index % 2,
         "fresh_trade_notional_coverage_ratio": 0.75}
        for index, (minute, equity) in enumerate([
            ("08:59", 100), ("09:00", 101.25), ("09:01", -2),
            ("09:01", 102.5), ("13:30", 105), ("13:31", 110),
        ])
    ]
    (root / "marks.jsonl").write_text("".join(json.dumps(row) + "\n" for row in marks))
    kwargs = dict(state_dir=root, range_key="all", resolution=resolution,
                  history_encoding=encoding, use_memory_cache=False,
                  use_persistent_cache=False, use_session_projection=False)
    captures = []
    outputs = []
    for module in (dashboard_module, fallback):
        monkeypatch.setattr(module, "_native_ledger_frame", lambda *args, **kwargs: None)
        capture = {"2026-08-14": {"source_fingerprint": "fixture"}}
        outputs.append(module.build_dashboard_history_snapshot(**kwargs, _session_projection_capture=capture))
        captures.append(capture)
    assert outputs[0] == outputs[1]
    assert outputs[0]["returned_points"] > 0
    assert captures[0] == captures[1]


def test_dashboard_history_keeps_leveraged_reference_below_zero(
    tmp_path: Path,
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    (root / "benchmark_history.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "origins": {},
                "marks": [
                    {
                        "benchmark_id": "benchmark_tx_continuous",
                        "session_date": "2026-03-09",
                        "minute": "2026-03-09T08:45+08:00",
                        "initial_capital_twd": 100.0,
                        "total_equity_twd": -10.0,
                    },
                    {
                        "benchmark_id": "benchmark_tx_continuous",
                        "session_date": "2026-03-09",
                        "minute": "2026-03-09T08:46+08:00",
                        "initial_capital_twd": 100.0,
                        "total_equity_twd": -5.0,
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    result = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        start_date="2026-03-09",
        end_date="2026-03-09",
    )

    assert result["raw_points_in_range"] == 2
    assert [row["return_pct"] for row in result["history"]] == pytest.approx([0.0, 5.0])
    assert [row["cumulative_return_pct"] for row in result["history"]] == pytest.approx(
        [-110.0, -105.0]
    )


def test_dashboard_merges_actual_open_benchmark_history_and_rebases_live_marks(
    tmp_path: Path,
) -> None:
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    schedule = TaiwanFeeSchedule(
        commission_discount=0.2,
        minimum_commission=20.0,
        commission_rounding="half_up",
        tax_rounding="floor",
    )
    now_14 = datetime(2026, 8, 14, 10, 0, tzinfo=TAIPEI)
    engine.process_benchmarks(
        stock_quotes={
            "0050": {
                "bid": 49.9,
                "ask": 50.0,
                "quote_at": now_14.isoformat(),
                "source": "fixture",
            },
            "2330": {
                "bid": 999.0,
                "ask": 1_000.0,
                "quote_at": now_14.isoformat(),
                "source": "fixture",
            },
        },
        stock_fee_schedule=schedule,
        current_future_contract_code="TXFH6",
        current_future_quote={
            "bid": 45_000.0,
            "ask": 45_001.0,
            "quote_at": now_14.isoformat(),
            "source": "fixture",
        },
        now=now_14,
    )
    live = engine.state["benchmarks"]
    day_13_marks = []
    canonical_entries = {
        "benchmark_0050": (49.0, 49_000.0, 20.0, 0.0, 1_000.0),
        "benchmark_2330": (990.0, 990_000.0, 20.0, 0.0, 1_000.0),
        "benchmark_tx_continuous": (
            44_900.0,
            701_000.0,
            60.0,
            live["benchmark_tx_continuous"]["transaction_tax_twd"],
            200.0,
        ),
    }
    origins = {}
    for benchmark_id, row in live.items():
        entry, capital, entry_fee, entry_tax, multiplier = canonical_entries[
            benchmark_id
        ]
        origin_at = datetime(
            2026,
            8,
            13,
            8 if benchmark_id == "benchmark_tx_continuous" else 9,
            45 if benchmark_id == "benchmark_tx_continuous" else 0,
            tzinfo=TAIPEI,
        )
        origins[benchmark_id] = {
            "session_date": "2026-08-13",
            "entry_at": origin_at.isoformat(),
            "entry_price": entry,
            "initial_capital_twd": capital,
            "initial_fixed_fees_twd": entry_fee,
            "initial_transaction_tax_twd": entry_tax,
            "gross_pnl_multiplier": multiplier,
            "live_origin": {
                "entry_at": row["entry_at"],
                "entry_price": row["entry_price"],
                "initial_fixed_fees_twd": row["fixed_fees_twd"],
                "initial_transaction_tax_twd": row.get("transaction_tax_twd", 0.0),
            },
        }
        day_13_marks.append(
            {
                "session_date": "2026-08-13",
                "recorded_at": origin_at.isoformat(),
                "minute": origin_at.isoformat(timespec="minutes"),
                "benchmark_id": benchmark_id,
                "label": row["label"],
                "entry_at": origin_at.isoformat(),
                "entry_price": entry,
                "initial_capital_twd": capital,
                "last_mark_price": entry,
                "net_pnl_twd": -100.0,
                "total_equity_twd": capital - 100.0,
                "valuation_stale": False,
                "benchmark_origin_rebased": True,
                "counterfactual_open_replay": True,
            }
        )
    (engine.state_dir / "benchmark_history.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "origins": origins,
                "marks": day_13_marks,
            }
        ),
        encoding="utf-8",
    )

    historical = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        session_date="2026-08-13",
        now=now_14.astimezone(ZoneInfo("UTC")),
    )
    assert len(historical["benchmark_marks"]) == 3
    assert all(
        row["entry_at"].startswith("2026-08-13") for row in historical["benchmarks"]
    )

    current = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        session_date="2026-08-14",
        now=now_14.astimezone(ZoneInfo("UTC")),
    )
    by_id = {row["benchmark_id"]: row for row in current["benchmarks"]}
    assert by_id["benchmark_0050"]["entry_price"] == 49.0
    assert by_id["benchmark_0050"]["net_pnl_twd"] == pytest.approx(
        live["benchmark_0050"]["net_pnl_twd"] + 980.0
    )
    assert by_id["benchmark_tx_continuous"]["entry_price"] == 44_900.0
    assert by_id["benchmark_tx_continuous"]["net_pnl_twd"] == pytest.approx(
        live["benchmark_tx_continuous"]["net_pnl_twd"] + 20_140.0
    )
    assert all(row["benchmark_origin_rebased"] for row in current["benchmark_marks"])
    assert current["record_counts"]["benchmark_history_marks"] == 3


def test_dashboard_contains_all_sources_without_broker_secrets(tmp_path: Path, verified_dashboard_calendar) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    payload = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(8, 59).astimezone(ZoneInfo("UTC")),
    )
    assert payload["simulation_only"] is True
    assert payload["production_order_possible"] is False
    assert payload["execution_evidence"] == "local_paper_not_shioaji_order_api"
    assert "local paper execution starts at 09:00" in payload["source_contract"]["entry_fill"]
    assert "not a Shioaji simulation order" in payload["source_contract"]["entry_fill"]
    assert (
        "source-backed 09:01 minute price" in payload["source_contract"]["entry_fill"]
    )
    assert "without open-price fill" in payload["source_contract"]["entry_fill"]
    assert "live entry quantity is bounded" in payload["source_contract"]["depth_limit"]
    assert (
        "Missed-opening replay uses the official open only for sizing"
        in payload["source_contract"]["depth_limit"]
    )
    assert payload["signals"] == []
    assert payload["payload_window"]["signals"] == 0
    # Public paper-account arithmetic is not a broker identity. Check secrets
    # explicitly instead of rejecting the ordinary word "account".
    encoded = json.dumps(payload).casefold()
    for forbidden in (
        "account_id",
        "account_number",
        "broker_account",
        "api_key",
        "api_secret",
    ):
        assert forbidden not in encoded
    assert (
        payload["modes"][0]["account_performance"]["broker_buying_power_verified"]
        is False
    )


def test_dashboard_exposes_same_day_preopen_progress_and_measured_speed(
    tmp_path: Path, verified_dashboard_calendar,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 29))
    readiness_path = tmp_path / "preopen_readiness.json"
    readiness_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "run_id": "discord-process-1",
                "updated_at": _now(8, 31).isoformat(),
                "markets": {
                    "tw_day_trade": {
                        "status": "ready",
                        "started_at": _now(8, 30).isoformat(),
                        "completed_at": _now(8, 30, 30).isoformat(),
                        "elapsed_seconds": 30.0,
                        "panel_date": "2026-08-12 13:30:00",
                        "symbol_count": 3_000,
                        "live_latency": {
                            "model_inference_ms": 500.0,
                            "compute_before_publish_ms": 12_000.0,
                        },
                        "preopen_price_limits": {
                            "prepared_count": 2_400,
                            "requested_count": 3_000,
                            "missing_count": 600,
                        },
                        "same_session_eligibility": {
                            "target_date": "2026-08-13",
                            "venues": {
                                "twse": {
                                    "covered": True,
                                    "target_date": "2026-08-13",
                                    "latest_date": "2026-08-13",
                                },
                                "tpex": {
                                    "covered": True,
                                    "target_date": "2026-08-13",
                                    "latest_date": "2026-08-13",
                                },
                            },
                        },
                        "final_arm": {
                            "status": "ready",
                            "run_id": "discord-process-1",
                            "completed_at": _now(8, 55).isoformat(),
                            "live_latency": {
                                "panel_cache_hit": True,
                                "checkpoint_cache_hit": True,
                                "model_cache_hit": True,
                            },
                            "quote_prewarm": {
                                "ready": True,
                                "run_id": "discord-process-1",
                                "connection_scope": "process",
                                "requested_count": 3_000,
                                "primed_count": 3_000,
                                "resolved_count": 3_000,
                                "missing_count": 0,
                            },
                        },
                    }
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (engine.state_dir / "preopen_readiness.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "session_date": "2026-08-13",
                "status": "ready",
                "updated_at": _now(8, 55).isoformat(),
                "components": {
                    "eligibility": {
                        "status": "ready",
                        "checked_at": _now(8, 30).isoformat(),
                        "elapsed_ms": 30.0,
                        "details": {
                            "proof": "exact_session_twse_tpex_coverage",
                            "symbol_count": 3_000,
                        },
                    },
                    "shioaji_quote": {
                        "status": "ready",
                        "checked_at": _now(8, 55).isoformat(),
                        "elapsed_ms": 50.0,
                        "details": {"proof": "simulation_client_usage_probe"},
                    },
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )

    payload = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        preopen_readiness_path=readiness_path,
        now=_now(8, 59).astimezone(ZoneInfo("UTC")),
    )

    assert payload["schema_version"] == 5
    assert payload["preopen"]["status"] == "ready"
    assert payload["preopen"]["ready_count"] == 1
    assert payload["preopen"]["progress_ratio"] == 1.0
    assert payload["preopen"]["wall_elapsed_seconds"] == 30.0
    mode = payload["preopen"]["markets"][0]
    assert mode["symbols_per_second"] == 100.0
    assert mode["model_symbols_per_second"] == 6_000.0
    assert mode["price_limit_coverage_ratio"] == 0.8
    assert mode["eligibility_ready"] is True
    assert mode["final_arm_hot_ready"] is True
    assert mode["eligibility_target_date"] == "2026-08-13"
    assert payload["preopen"]["simulation"]["ready"] is True
    assert (
        payload["preopen"]["simulation"]["components"]["shioaji_quote"]["proof"]
        == "simulation_client_usage_probe"
    )
    assert payload["session_progress"]["phase"] == "preopen"


def test_dashboard_projects_unattended_guardian_without_internal_actions(
    tmp_path: Path,
) -> None:
    receipt = tmp_path / "guardian.json"
    receipt.write_text(
        json.dumps(
            {
                "status": "ready",
                "ready": True,
                "observed_at_taipei": _now(8, 45).isoformat(),
                "simulation_only": True,
                "production_order_possible": False,
                "failures": [],
                "warnings": [],
                "actions": [{"command": ["systemctl", "enable", "secret.service"]}],
                "components": {
                    "time_sync": {"ready": True},
                    "source_events": {"ready": True},
                    "runtime_sync": {"ready": True},
                    "public_dashboard": {"ready": True},
                    "post_close_flat": {"ready": True},
                    "disks": {"repository": {"ready": True}},
                },
            }
        ),
        encoding="utf-8",
    )

    projected = dashboard_module._unattended_guardian_status(
        path=receipt, observed=_now(8, 45)
    )

    assert projected["ready"] is True
    assert projected["action_count"] == 1
    assert projected["components"] == {
        "time_sync": True,
        "source_events": True,
        "runtime_sync": True,
        "public_dashboard": True,
        "post_close_flat": True,
        "disk": True,
    }
    assert "actions" not in projected
    assert "secret.service" not in json.dumps(projected)


def test_dashboard_marks_failed_preopen_as_late_recovery_after_engine_commit(
    tmp_path: Path,
) -> None:
    readiness_path = tmp_path / "preopen_readiness.json"
    readiness_path.write_text(
        json.dumps(
            {
                "schema_version": 2,
                "updated_at": _now(9, 1).isoformat(),
                "markets": {
                    "tw_day_trade": {
                        "status": "failed",
                        "started_at": _now(8, 30).isoformat(),
                        "completed_at": _now(9, 1).isoformat(),
                        "elapsed_seconds": 1_860.0,
                        "error": "BotUserError: timeout",
                    }
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    modes = [
        {
            "market": "tw_day_trade",
            "signal_market": "tw_day_trade",
            "engine_status": "active",
            "session_date": "2026-08-13",
            "signal_id": "signal-recovered",
            "entry_completed_at": _now(9, 2).isoformat(),
        }
    ]

    progress = dashboard_module._preopen_progress(
        path=readiness_path,
        modes=modes,
        observed=_now(9, 3),
    )

    assert progress["status"] == "recovered_late"
    assert progress["ready_count"] == 1
    assert progress["failed_count"] == 0
    assert progress["recovered_count"] == 1
    row = progress["markets"][0]
    assert row["status"] == "recovered_late"
    assert row["preparation_status"] == "failed"
    assert row["preparation_error"] == "BotUserError: timeout"
    assert row["recovered_signal_id"] == "signal-recovered"
    assert row["public_error_code"] == "preopen_recovered_late"


def test_dashboard_marks_post_receipt_mode_as_late_recovery_after_engine_commit(
    tmp_path: Path,
) -> None:
    readiness_path = tmp_path / "preopen_readiness.json"
    readiness_path.write_text(
        json.dumps(
            {
                "schema_version": 2,
                "updated_at": _now(8, 30).isoformat(),
                "markets": {},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    modes = [
        {
            "market": "new_mode",
            "label": "New mode",
            "signal_market": "new_mode",
            "engine_status": "active",
            "session_date": "2026-08-13",
            "signal_id": "signal-deployed-late",
            "entry_completed_at": _now(9, 1).isoformat(),
        }
    ]

    progress = dashboard_module._preopen_progress(
        path=readiness_path,
        modes=modes,
        observed=_now(11, 0),
    )

    row = progress["markets"][0]
    assert progress["status"] == "recovered_late"
    assert row["status"] == "recovered_late"
    assert row["preparation_status"] == "pending"
    assert row["recovered_signal_id"] == "signal-deployed-late"
    assert row["public_error_code"] == "preopen_recovered_late"


def test_dashboard_default_view_exposes_today_prewarm_before_first_signal(
    tmp_path: Path, verified_dashboard_calendar,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 29))
    state = json.loads(engine.state_path.read_text(encoding="utf-8"))
    state["modes"][spec.market]["session_date"] = "2026-08-12"
    engine.state_path.write_text(
        json.dumps(state) + "\n",
        encoding="utf-8",
    )
    readiness_path = tmp_path / "preopen_readiness.json"
    readiness_path.write_text(
        json.dumps(
            {
                "schema_version": 2,
                "updated_at": _now(8, 45).isoformat(),
                "markets": {
                    spec.market: {
                        "status": "ready",
                        "started_at": _now(8, 30).isoformat(),
                        "completed_at": _now(8, 45).isoformat(),
                        "elapsed_seconds": 900.0,
                        "step": 23,
                        "total": 23,
                        "message": "ready",
                        "panel_date": "2026-08-12 13:30:00",
                        "symbol_count": 3_000,
                    }
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )

    payload = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        preopen_readiness_path=readiness_path,
        now=_now(8, 46).astimezone(ZoneInfo("UTC")),
    )

    assert payload["session_date"] == "2026-08-13"
    assert payload["preopen"]["ready_count"] == 1
    assert payload["preopen"]["updated_at"] == _now(8, 45).isoformat()
    assert payload["preopen"]["simulation"]["session_date"] == "2026-08-13"
    assert payload["preopen"]["status"] == "pending"


def test_simulation_executor_preopen_receipt_requires_both_components(
    tmp_path: Path,
) -> None:
    from scripts.run_tw_day_trade_simulation import _write_preopen_readiness

    state_dir = tmp_path / "state"
    first = _write_preopen_readiness(
        state_dir,
        session_date="2026-08-13",
        component="eligibility",
        status="ready",
        observed=_now(8, 30),
        details={"proof": "exact_session_twse_tpex_coverage"},
    )
    assert first["status"] == "warming"
    ready = _write_preopen_readiness(
        state_dir,
        session_date="2026-08-13",
        component="shioaji_quote",
        status="ready",
        observed=_now(8, 55),
        details={"proof": "simulation_client_usage_probe"},
    )
    assert ready["status"] == "ready"
    assert (
        json.loads((state_dir / "preopen_readiness.json").read_text())["status"]
        == "ready"
    )


def test_dashboard_html_is_local_and_refreshes_api() -> None:
    root = Path(__file__).resolve().parents[1] / "services" / "tw_day_trade_dashboard"
    html = (root / "index.html").read_text(encoding="utf-8")
    javascript = "\n".join(
        (root / filename).read_text(encoding="utf-8")
        for filename in (
            "app.js",
            "presentation.js",
            "detail-components.js",
            "chart-renderer.js",
        )
    )
    assert "http://" not in html and "https://" not in html
    assert 'id="workflow-progress"' in html
    assert 'id="preopen-progress"' in html
    assert "fetchWithTimeout(`api/status" in javascript
    assert 'fetchWithTimeout("api/revision"' in javascript
    assert "const SERVICE_REVISION_REFRESH_MS = 1000" in javascript
    assert (
        'Dashboard.subscribeRevisions("api/updates", acceptServiceRevision, '
        "refreshServiceRevision"
    ) in javascript
    assert "服務同步" in javascript
    assert 'fetchWithTimeout(`api/${resource}?${params}`, {cache: "no-store", signal, timeoutMs})' in javascript
    for resource in ("signals", "positions", "events"):
        assert f'fetchDetailPage("{resource}", next, controller.signal)' in javascript
    assert "function renderOperations(data)" in javascript
    assert "模擬執行器盤前守門" in javascript
    assert "Shioaji usage 探測" in javascript
    assert "function compareByAbsoluteWeight(a, b)" in javascript
    assert javascript.count(".sort(compareByAbsoluteWeight)") == 1
    assert "function beginSilentTableUpdate" in javascript
    # Preserve rows within a date, clear them only on an explicit/automatic
    # date transition so yesterday's rows never appear under today's heading.
    assert javascript.count("signalRows = [];") == 2
    assert javascript.count("positionRows = [];") == 2
    assert javascript.count("eventRows = [];") == 2
    assert "location.reload" not in javascript
    assert 'window.location.pathname.startsWith("/tw-overnight/")' in javascript
    assert (
        'beginSilentTableUpdate("signal-body", "load-more-signals", append)'
        in javascript
    )
    assert (
        'beginSilentTableUpdate("position-body", "load-more-positions", append)'
        in javascript
    )
    assert (
        'beginSilentTableUpdate("event-body", "load-more-events", append)' in javascript
    )
    assert "refreshInFlight" in javascript
    assert "SIGNAL_PAGE_SIZE" in javascript
    assert "const SIGNAL_PAGE_SIZE = 100" in javascript
    assert "const POSITION_PAGE_SIZE = 100" in javascript
    assert "function hydrateDefaultPositions(data)" not in javascript
    assert 'const shouldReloadPositions = force || positionDataRevision !== detailDataRevision("positions");' in javascript
    assert "void loadChartHistory({preferCache: !force});" in javascript
    assert "if (shouldReloadPositions) void loadPositions({force});" in javascript
    assert "Promise.allSettled([signalsReady, historyReady])" not in javascript
    assert "}, 80);" in javascript
    assert "const sourceNumber" in javascript
    assert "maximumSignificantDigits" not in javascript
    assert javascript.count("maximumFractionDigits: 2") >= 5
    assert "const monetaryNumber" in javascript
    assert "const replayTimingText" in javascript
    assert "const signalTimingText" in javascript
    assert "09-03 09:01:00 · 開盤價重建；原始訊號" not in javascript
    assert "完整模型訊號已保留 · 0 股紙上成交" in javascript
    assert "資金不足一張（完整訊號已保留）" in javascript
    assert "所選交易日使用實際開盤價做反事實重建" not in javascript
    assert "maximumFractionDigits: 8" not in javascript
    assert "number(row.bid,2)" not in javascript
    assert "number(row.raw_score ?? row.score,5)" not in javascript
    assert "(pnl / initial * 100).toFixed(3)" not in javascript
    assert 'id="load-more-signals"' in html
    assert 'id="load-more-events"' in html
    assert 'id="load-more-positions"' in html
    assert 'id="signal-direction-summary"' in html
    assert "signalOpeningExecutionAudit" in javascript
    # Published prices must use the shared disclosure-aware renderer rather
    # than bypassing its withholding contract with a raw money formatter.
    assert "開盤計價 ${quoteText(row," in javascript
    assert "configured_entry_fill_policy" in javascript
    assert "市價買進／回補取第一筆較晚最佳 Ask" in javascript
    assert "市價賣出／放空取第一筆較晚最佳 Bid" in javascript
    assert "不回寫成最佳報價" in javascript
    assert 'class="compact-table position-table"' in html
    assert 'class="compact-table signal-table"' in html
    assert "<th>損益拆分／估值</th>" in html
    assert "<th>開盤計價／紙上進場</th>" in html
    assert "<th>現在市價／該檔盈虧</th>" in html
    assert "<th>損益／模式總權益</th>" in html
    assert 'class="skip-link"' in html
    assert 'aria-label="公開面板導覽"' in html
    assert 'id="overview-kpis"' in html
    assert 'id="reset-filters"' in html
    assert "function renderOverview(data)" in javascript
    assert "13:24 市價重試後有殘餘，已轉 13:25 集合競價" in javascript
    assert "13:20/13:24/13:25 退出" in javascript
    assert "區間訊號目標" in javascript
    assert "資格／整張／深度後實際成交" in javascript
    assert "方向平衡後" not in javascript
    assert "雙向整張不足・保持空倉" not in javascript
    assert "各模式已實現" in javascript
    assert "各模式未實現" in javascript
    assert "已實現＋未實現＋企業行動－持有成本，已與總權益對帳" in javascript
    assert "未實現淨清算損益" in javascript
    assert "已實現 ${money(realizedNet)}" in javascript
    assert "未實現 ${money(unrealizedNet)}" in javascript
    assert "reconciled_total_net_pnl_twd" in javascript
    assert "function resolvedPositionPnl(row = {})" in javascript
    assert 'class="mode-replay-warning" role="status"' in javascript
    assert "分鐘資料可能不完整；缺口估值延用，結果可能改變，並非券商成交" in javascript
    assert "名目 ${money(entryNotional)}" in javascript
    assert "佔該模式總權益" in javascript
    assert (
        '模式總權益 ${Number.isFinite(modeTotalEquity) ? summaryMoney(modeTotalEquity) : "—"}'
        in javascript
    )
    assert "Number(positionPnl.total) / modeTotalEquity * 100" in javascript
    assert "Number(positionPnl.total) / totalPortfolioPnl * 100" not in javascript
    assert "完整模型訊號已保留 · 0 股紙上成交" in javascript
    assert "所選交易日當沖資格未完整覆蓋" in javascript
    assert "較晚補齊的資料不會回填成假成交" in javascript
    assert "原子指標由 inotify 事件即時喚醒" in javascript
    assert 'id="latency-kpis"' in html
    assert "所選日尚無開盤樣本" in javascript
    assert "value == null ? Number.NaN : Number(value)" in javascript
    assert "這不是券商回報或交易所往返時間" in html
    assert javascript.count("const requestRange = detailRangeKey();") == 3
    assert "start_date: selectedDetailStartDate()" in javascript
    assert "end_date: selectedDetailEndDate()" in javascript
    assert 'id="detail-start-date" type="date"' in html
    assert 'id="detail-end-date" type="date"' in html
    assert (
        '$("detail-start-date").addEventListener("change", detailDateChanged)'
        in javascript
    )
    assert (
        '$("detail-end-date").addEventListener("change", detailDateChanged)'
        in javascript
    )
    assert "const DATE_FILTER_DEBOUNCE_MS = 180" in javascript
    assert "window.clearTimeout(dateFilterTimer);" in javascript
    assert "啟用模式盤前預熱測速（不等同該日執行完成）" in html
    assert "依 |持倉目標 %| 由大到小" in html
    assert "const PRICE_REFRESH_MS = 60000" in javascript
    assert "Dashboard.scheduleRefresh(() => refresh(), {" in javascript
    assert 'intervalMs: PRICE_REFRESH_MS, cadenceFromLastStart: true, refreshOnVisible: "overdue"' in javascript
    assert 'aria-label="權益曲線日期來源"' in html
    assert 'id="equity-time-range"' not in html
    assert 'id="equity-start-date"' not in html
    assert "rangeSummaryFor" in javascript
    assert "selectedDetailStartDate()" in javascript
    assert "所選期間第一個有效分鐘就是 0%" in html
    assert 'id="chart-legend"' in html
    assert 'aria-label="曲線顯示開關"' in html
    assert 'data-range="1y"' not in html
    assert 'data-range="all"' not in html
    assert "HIDDEN_EQUITY_SERIES_STORAGE_KEY" in javascript
    assert "HISTORY_CLIENT_CACHE_MS" not in javascript
    assert "chartHistoryCache" in javascript
    assert 'if (cached) return;' in javascript
    assert '"api/public-data-status"' in javascript
    assert "IntersectionObserver" in javascript
    assert "installTwPublicMonitorActivation()" in javascript
    assert "void loadChartHistory({preferCache: !force});" in javascript
    assert "if (shouldReloadSignals) void loadSignals({force});" in javascript
    assert (
        "if (shouldReloadEvents && eventViewActivated) void loadEvents({force});"
        in javascript
    )
    assert "function installEventViewActivation()" in javascript
    assert re.search(r'src="app\.js\?v=[0-9a-f]{12}"', html)
    app_fingerprint = hashlib.sha256((root / "app.js").read_bytes()).hexdigest()[:12]
    assert f'app.js?v={app_fingerprint}' in html
    for name in ("chart-renderer.js", "detail-components.js"):
        digest = hashlib.sha256((root / name).read_bytes()).hexdigest()[:12]
        assert f'{name}?v={digest}' in html
    assert 'src="../vendor/uplot/uPlot.iife.min.js?v=1.6.32"' in html
    assert "decodedMinuteHistory" not in javascript
    assert "function decodeChartHistory(payload)" in javascript
    assert 'encoding: "v2"' in javascript
    assert 'history_encoding: "minute_columns_v2"' in javascript
    assert "new global.uPlot(options, plotData, host)" in javascript
    assert "createElementNS" not in javascript
    assert "function matchesMode(" not in javascript
    assert "function matchesSymbol(" not in javascript
    assert "Dashboard.scheduleRefresh(updateClock, {intervalMs: 1000});" in javascript
    # Existing explicitly named releases and numeric versions are valid local
    # cache keys too. Only a content-addressed key claims a matching SHA.
    for asset in ("presentation.js", "detail-components.js"):
        version = re.search(r'src="' + re.escape(asset) + r'\?v=([A-Za-z0-9_.-]+)"', html)
        assert version and (root / asset).is_file()
        if re.fullmatch(r'[0-9a-f]{12}', version[1]):
            assert version[1] == hashlib.sha256((root / asset).read_bytes()).hexdigest()[:12]
    # Details default to the latest session; YTD remains an explicit action.
    assert "let followLatestSession = true;" in javascript
    assert "let followPerformanceRange = false;" in javascript
    assert 'function performanceYear(data)' in javascript
    assert 'timeZone: "Asia/Taipei"' in javascript
    assert 'id="performance-range"' in html
    assert "function chartHistoryMatchesSelection()" in javascript
    assert "不以最新即時點代替歷史曲線" in javascript
    assert "historyRows || data.marks" not in javascript
    assert "historyRows || data.benchmark_marks" not in javascript
    styles_fingerprint = hashlib.sha256((root / "styles.css").read_bytes()).hexdigest()[:12]
    assert f'href="styles.css?v={styles_fingerprint}"' in html
    assert 'class="compact-table event-table"' in html
    assert "分鐘資料可能不完整" in javascript
    assert "response.status === 429" not in javascript
    assert "秒後自動重試" not in javascript
    assert "button[data-series-id]" in javascript
    assert 'button.setAttribute("aria-pressed", String(!hidden && !button.disabled))' in javascript
    assert "refreshSummary" not in javascript


def test_dashboard_counts_only_same_day_execution_events(tmp_path: Path, verified_dashboard_calendar) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(9, 5))
    mode = engine.state["modes"][spec.market]
    mode["signal_at"] = "2026-08-12T09:00:00+08:00"
    mode["entry_completed_at"] = "2026-08-12T09:00:01+08:00"
    engine._persist(_now(9, 5))

    missing = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(9, 5).astimezone(ZoneInfo("UTC")),
    )
    assert missing["execution_records"]["executed_count"] == 0
    assert missing["modes"][0]["today_execution_status"] == "starting"
    assert missing["session_progress"]["signal_completed_modes"] == 0

    engine.events_path.write_text(
        json.dumps(
            {
                "event": "signal_blocked",
                "market": spec.market,
                "reason": "prior_position_unflattened",
                "recorded_at": _now(9, 6).isoformat(),
            }
        )
        + "\n",
        encoding="utf-8",
    )
    recorded = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(9, 6).astimezone(ZoneInfo("UTC")),
    )
    assert recorded["execution_records"]["executed_count"] == 0
    assert recorded["execution_records"]["attempted_count"] == 1
    assert recorded["execution_records"]["blocked_count"] == 1
    assert recorded["execution_records"]["all_executed"] is False
    assert recorded["modes"][0]["today_execution_status"] == "blocked"
    assert recorded["modes"][0]["today_execution_outcome"] == "blocked"
    assert recorded["operational_issues"]
    assert recorded["health"] in {"degraded", "stale"}
    assert recorded["modes"][0]["today_execution_reason"] == (
        "prior_position_unflattened"
    )
    assert recorded["session_progress"]["signal_completed_modes"] == 0

    with engine.events_path.open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "event": "signal_registered",
                    "market": spec.market,
                    "signal_id": "consumed",
                    "recorded_at": _now(9, 7).isoformat(),
                }
            )
            + "\n"
        )
        handle.write(
            json.dumps(
                {
                    "event": "signal_blocked",
                    "market": spec.market,
                    "signal_id": "duplicate",
                    "reason": "daily_signal_already_consumed",
                    "recorded_at": _now(9, 8).isoformat(),
                }
            )
            + "\n"
        )
    duplicate = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=_now(9, 8).astimezone(ZoneInfo("UTC")),
    )
    assert duplicate["execution_records"]["executed_count"] == 1
    assert duplicate["execution_records"]["blocked_count"] == 0
    assert duplicate["modes"][0]["today_execution_status"] == "completed"
    assert duplicate["modes"][0]["today_execution_outcome"] == "no_order"

    summary = build_dashboard_summary(
        state_dir=engine.state_dir,
        now=_now(9, 8).astimezone(ZoneInfo("UTC")),
    )
    assert summary["execution_records"]["executed_count"] == 1
    assert summary["modes"][0]["today_execution_status"] == "completed"
    assert "signals" not in summary
    assert "events" not in summary


def test_dashboard_date_filter_switches_all_session_ledgers(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    engine.update_readiness([spec], now=_now(8, 59))
    rows = [
        {
            "event": "signal_registered",
            "market": spec.market,
            "signal_id": "day-13",
            "recorded_at": "2026-08-13T09:01:00+08:00",
            "entry_fill_policy": ENTRY_FILL_POLICY_SYNTHETIC_OPEN_TICK,
            "entry_price_offset_ticks": 1,
            "entry_fill_is_synthetic": True,
        },
        {
            "event": "signal_blocked",
            "market": spec.market,
            "signal_id": "day-14",
            "reason": "prior_position_unflattened",
            "recorded_at": "2026-08-14T09:01:00+08:00",
        },
    ]
    engine.events_path.write_text(
        "".join(json.dumps(row) + "\n" for row in rows),
        encoding="utf-8",
    )
    engine.marks_path.write_text(
        "".join(
            json.dumps(row) + "\n"
            for row in (
                {
                    "session_date": "2026-08-13",
                    "market": spec.market,
                    "minute": "2026-08-13T13:30+08:00",
                    "initial_capital_twd": 10_000_000.0,
                    "total_equity_twd": 10_010_000.0,
                    "open_position_count": 0,
                    "stale_position_count": 0,
                },
                {
                    "session_date": "2026-08-14",
                    "market": spec.market,
                    "minute": "2026-08-14T09:01+08:00",
                    "initial_capital_twd": 10_000_000.0,
                    "total_equity_twd": 10_020_000.0,
                    "open_position_count": 0,
                    "stale_position_count": 0,
                },
            )
        ),
        encoding="utf-8",
    )

    day_13 = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        session_date="2026-08-13",
        now=datetime(2026, 8, 14, 2, 0, tzinfo=ZoneInfo("UTC")),
    )
    assert day_13["available_session_dates"] == ["2026-08-14", "2026-08-13"]
    assert day_13["session_date"] == "2026-08-13"
    assert day_13["execution_records"]["executed_count"] == 1
    assert day_13["marks"][0]["total_equity_twd"] == 10_010_000.0
    assert {event["signal_id"] for event in day_13["events"]} == {"day-13"}
    historical_mode = day_13["modes"][0]
    assert historical_mode["configured_entry_fill_policy"] == (
        ENTRY_FILL_POLICY_CAUSAL_BOOK
    )
    assert historical_mode["configured_entry_price_offset_ticks"] == 0
    assert historical_mode["configured_entry_fill_is_synthetic"] is False
    assert historical_mode["entry_fill_policy"] == (
        ENTRY_FILL_POLICY_SYNTHETIC_OPEN_TICK
    )
    assert historical_mode["entry_price_offset_ticks"] == 1
    assert historical_mode["entry_fill_is_synthetic"] is True

    day_14 = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        session_date="2026-08-14",
        now=datetime(2026, 8, 14, 2, 0, tzinfo=ZoneInfo("UTC")),
    )
    assert day_14["execution_records"]["executed_count"] == 0
    assert day_14["execution_records"]["blocked_count"] == 1
    assert day_14["marks"][0]["total_equity_twd"] == 10_020_000.0
    assert {event["signal_id"] for event in day_14["events"]} == {"day-14"}

    with pytest.raises(ValueError, match="unavailable"):
        build_dashboard_snapshot(
            state_dir=engine.state_dir,
            session_date="2026-08-12",
            now=datetime(2026, 8, 14, 2, 0, tzinfo=ZoneInfo("UTC")),
        )


def test_next_session_archives_closed_positions_for_dashboard_history(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    replay = _summary()
    replay.update(
        {
            "simulation_replay": True,
            "replay_basis": "recorded_open_to_official_close",
            "replay_source": "fixture",
            "entry_fill_contract": "retrospective_open_price",
            "entry_liquidity_assumption": "counterfactual_unbounded",
        }
    )
    assert (
        engine.register_signal(
            spec=spec,
            summary=replay,
            signal_rows=[_row()],
            quotes={"2330": _quote()},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 1, 7),
        )
        == "registered"
    )
    engine.process_quotes(
        quotes={
            "2330": _quote(bid=1_010.0, ask=1_010.0, last=1_010.0)
            | {"quote_at": _now(13, 30).isoformat()}
        },
        now=_now(13, 30),
    )

    next_day = datetime(2026, 8, 14, 9, 1, 7, tzinfo=TAIPEI)
    next_summary = dict(replay)
    next_summary["signal_id"] = "signal-2"
    next_summary["generated_at"] = datetime(
        2026, 8, 14, 9, 0, 5, tzinfo=TAIPEI
    ).isoformat()
    next_quote = _quote()
    next_quote["quote_at"] = datetime(2026, 8, 14, 9, 1, 6, tzinfo=TAIPEI).isoformat()
    assert (
        engine.register_signal(
            spec=spec,
            summary=next_summary,
            signal_rows=[_row()],
            quotes={"2330": next_quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=next_day,
        )
        == "registered"
    )

    archive = engine.position_history_dir / "2026-08-13" / "tw_day_trade.json"
    archived = json.loads(archive.read_text(encoding="utf-8"))
    assert archived["positions"][0]["status"] == "closed"
    snapshot = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        session_date="2026-08-13",
        now=datetime(2026, 8, 14, 2, 0, tzinfo=ZoneInfo("UTC")),
    )
    assert len(snapshot["positions"]) == 1
    assert snapshot["positions"][0]["session_date"] == "2026-08-13"
    assert snapshot["positions"][0]["simulation_replay"] is True
    assert snapshot["modes"][0]["simulation_replay"] is True
    registered = [
        event
        for event in snapshot["events"]
        if event.get("event") == "signal_registered"
    ]
    assert registered[0]["recorded_at"] == _now(9, 1, 7).isoformat()


def test_counterfactual_best_quote_replay_records_every_entry_at_session_open(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    replay = _summary()
    replay.update(
        {
            "generated_at": _now(9, 43, 52).isoformat(),
            "simulation_replay": True,
            "replay_basis": "actual_session_open_to_official_close",
            "replay_source": "fixture",
            "entry_fill_contract": "retrospective_observed_best_quote_counterfactual",
            "entry_liquidity_assumption": "recorded_level_one_displayed_depth",
        }
    )
    open_at = _now(9, 1)
    quote = _quote()
    quote["quote_at"] = open_at.isoformat()

    assert (
        engine.register_signal(
            spec=spec,
            summary=replay,
            signal_rows=[_row()],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=open_at,
            counterfactual_open_replay=True,
        )
        == "registered"
    )

    mode = engine.state["modes"][spec.market]
    position = next(iter(mode["positions"].values()))
    assert mode["signal_at"] == open_at.isoformat()
    assert mode["source_signal_at"] == _now(9, 43, 52).isoformat()
    assert mode["open_reconstructed_at"] == open_at.isoformat()
    assert mode["entry_completed_at"] == open_at.isoformat()
    assert position["entry_at"] == open_at.isoformat()
    assert position["entry_quote_at"] == open_at.isoformat()
    assert position["source_signal_at"] == _now(9, 43, 52).isoformat()
    assert position["open_reconstructed_at"] == open_at.isoformat()

    for path in (engine.signals_path, engine.orders_path, engine.fills_path):
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        assert rows
        assert {row["recorded_at"] for row in rows} == {open_at.isoformat()}
    fills = [json.loads(line) for line in engine.fills_path.read_text().splitlines()]
    assert {row["fill_at"] for row in fills} == {open_at.isoformat()}
    events = [json.loads(line) for line in engine.events_path.read_text().splitlines()]
    assert {row["recorded_at"] for row in events} == {open_at.isoformat()}
    assert events[-1]["source_signal_at"] == _now(9, 43, 52).isoformat()
    assert events[-1]["open_reconstructed_at"] == open_at.isoformat()
    snapshot = build_dashboard_snapshot(
        state_dir=engine.state_dir,
        now=datetime(2026, 8, 13, 2, 0, tzinfo=ZoneInfo("UTC")),
    )
    assert snapshot["modes"][0]["signal_at"] == open_at.isoformat()
    assert snapshot["modes"][0]["source_signal_at"] == _now(9, 43, 52).isoformat()
    assert snapshot["modes"][0]["open_reconstructed_at"] == open_at.isoformat()
    assert snapshot["modes"][0]["counterfactual_open_replay"] is True
    assert snapshot["positions"][0]["source_signal_at"] == _now(9, 43, 52).isoformat()


def test_counterfactual_open_replay_cannot_relax_normal_live_signal_gate(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path)
    engine = TwDayTradeSimulationEngine(tmp_path / "state")
    quote = _quote()
    quote["quote_at"] = _now(9, 0, 5).isoformat()

    assert (
        engine.register_signal(
            spec=spec,
            summary=_summary(),
            signal_rows=[_row()],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 1),
        )
        == "waiting_quote"
    )

    with pytest.raises(ValueError, match="simulation_replay=true"):
        engine.register_signal(
            spec=spec,
            summary={**_summary(), "signal_id": "unsafe-replay"},
            signal_rows=[_row()],
            quotes={"2330": quote},
            eligibility=_eligibility(),
            eligibility_coverage={},
            now=_now(9, 1),
            counterfactual_open_replay=True,
        )


def test_dashboard_jsonl_tail_and_incremental_count(
    tmp_path: Path, monkeypatch
) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache_dir))
    path = tmp_path / "events.jsonl"
    path.write_text(
        "".join(json.dumps({"index": index}) + "\n" for index in range(5)),
        encoding="utf-8",
    )
    assert [row["index"] for row in _tail(path, 2)] == [3, 4]
    assert _line_count(path) == 5
    assert len(list(cache_dir.glob("ledger-line-count-v2-*.json"))) == 1

    dashboard_module._LINE_COUNT_CACHE.pop(path.resolve(), None)
    assert _line_count(path) == 5

    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({"index": 5}) + "\n")
    assert _line_count(path) == 6
    assert [row["index"] for row in _tail(path, 2)] == [4, 5]

    path.write_text(json.dumps({"index": 9}) + "\n", encoding="utf-8")
    assert _line_count(path) == 1
    assert [row["index"] for row in _tail(path, 2)] == [9]


def test_historical_position_count_cache_reads_only_changed_files(
    tmp_path: Path, monkeypatch
) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache_dir))
    history_root = tmp_path / "position_history" / "2026-08-13"
    history_root.mkdir(parents=True)
    first_path = history_root / "mode_a.json"
    second_path = history_root / "mode_b.json"
    first_path.write_text(json.dumps({"positions": [{}, {}]}) + "\n")
    second_path.write_text(json.dumps({"positions": [{}]}) + "\n")

    assert dashboard_module._historical_position_count(tmp_path) == 3
    assert len(list(cache_dir.glob("historical-position-count-v1-*.json"))) == 1

    original_object = dashboard_module._object
    loaded: list[Path] = []

    def observe_object(path: Path) -> dict[str, object]:
        loaded.append(path)
        return original_object(path)

    monkeypatch.setattr(dashboard_module, "_object", observe_object)
    assert dashboard_module._historical_position_count(tmp_path) == 3
    assert loaded == []

    second_path.write_text(json.dumps({"positions": [{}, {}, {}]}) + "\n")
    assert dashboard_module._historical_position_count(tmp_path) == 5
    assert loaded == [second_path]


def test_session_tail_is_not_crowded_out_by_a_later_date(tmp_path: Path) -> None:
    path = tmp_path / "fills.jsonl"
    rows = [{"session_date": "2026-08-13", "index": index} for index in range(5)] + [
        {"session_date": "2026-08-14", "index": index} for index in range(500)
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")

    selected = _tail_for_session(path, 3, "2026-08-13")

    assert [row["index"] for row in selected] == [2, 3, 4]


def test_latest_session_signal_page_reuses_validated_ledger_index(
    tmp_path: Path, monkeypatch
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "state.json").write_text(
        json.dumps(
            {
                "modes": {
                    "mode_a": {
                        "session_date": "2026-08-14",
                        "target_symbol_count": 2,
                    }
                }
            }
        )
        + "\n",
        encoding="utf-8",
    )
    signals_path = state_dir / "signals.jsonl"
    rows = [
        {
            "session_date": "2026-08-13",
            "market": "mode_a",
            "symbol": "OLD",
            "target_weight": 0.9,
        },
        {
            "session_date": "2026-08-14",
            "market": "mode_a",
            "symbol": "2330",
            "target_weight": 0.1,
        },
        {
            "session_date": "2026-08-14",
            "market": "mode_a",
            "symbol": "2317",
            "target_weight": 0.0,
        },
    ]
    signals_path.write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )
    assert [
        row["symbol"]
        for row in _latest_contiguous_session_rows(
            signals_path, "2026-08-14", maximum_rows=10
        )
    ] == ["2330", "2317"]
    monkeypatch.setattr(
        dashboard_module,
        "_ledger_line_session_date",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("an unchanged indexed ledger must not be rescanned")
        ),
    )

    page = build_dashboard_signal_page(
        state_dir=state_dir,
        start_date="2026-08-14",
        end_date="2026-08-14",
        limit=10,
    )

    assert page["source_rows_scanned"] == 2
    assert {row["symbol"] for row in page["rows"]} == {"2330", "2317"}
    assert (
        page["opening_execution_audit"]["mode_a"]["model_signal_rows_complete"] is True
    )


def test_available_session_date_cache_invalidates_when_ledger_grows(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "state.json").write_text(
        json.dumps({"modes": {"mode_a": {"session_date": "2026-08-13"}}}) + "\n",
        encoding="utf-8",
    )
    signals_path = state_dir / "signals.jsonl"
    signals_path.write_text(
        json.dumps(
            {
                "session_date": "2026-08-13",
                "market": "mode_a",
                "symbol": "2330",
                "status": "ready",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    first = build_dashboard_signal_page(state_dir=state_dir, limit=10)
    assert first["available_session_dates"] == ["2026-08-13"]

    with signals_path.open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "session_date": "2026-08-14",
                    "market": "mode_a",
                    "symbol": "2317",
                    "status": "ready",
                }
            )
            + "\n"
        )

    second = build_dashboard_signal_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-14",
        limit=10,
    )
    assert [
        day for day in second["available_session_dates"] if day <= "2026-08-14"
    ] == ["2026-08-14", "2026-08-13"]
    assert second["total"] == 2


def test_ledger_session_index_survives_process_cache_loss(
    tmp_path: Path, monkeypatch
) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache_dir))
    ledger = tmp_path / "signals.jsonl"
    ledger.write_text(
        "".join(
            json.dumps({"session_date": day, "symbol": symbol}) + "\n"
            for day, symbol in (
                ("2026-08-13", "2330"),
                ("2026-08-14", "2317"),
            )
        ),
        encoding="utf-8",
    )
    cache_key = (ledger.resolve(), False)

    first = dashboard_module._ledger_session_index(ledger, recorded_at_fallback=False)
    assert first is not None
    assert set(first.spans) == {"2026-08-13", "2026-08-14"}
    assert len(list(cache_dir.glob("ledger-session-index-v1-*.json"))) == 1

    dashboard_module._LEDGER_SESSION_INDEX_CACHE.pop(cache_key, None)
    monkeypatch.setattr(
        dashboard_module,
        "_ledger_line_session_date",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("an unchanged ledger must load its durable byte index")
        ),
    )
    restored = dashboard_module._ledger_session_index(
        ledger, recorded_at_fallback=False
    )
    assert restored == first


def test_persistent_ledger_session_index_scans_only_an_appended_tail(
    tmp_path: Path, monkeypatch
) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache_dir))
    ledger = tmp_path / "signals.jsonl"
    ledger.write_text(
        json.dumps({"session_date": "2026-08-13", "symbol": "2330"}) + "\n",
        encoding="utf-8",
    )
    cache_key = (ledger.resolve(), False)
    first = dashboard_module._ledger_session_index(ledger, recorded_at_fallback=False)
    assert first is not None
    first_size = first.observed_size

    with ledger.open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps({"session_date": "2026-08-14", "symbol": "2317"}) + "\n"
        )
    dashboard_module._LEDGER_SESSION_INDEX_CACHE.pop(cache_key, None)
    observed_lines: list[bytes] = []
    original_extract = dashboard_module._ledger_line_session_date

    def observe_tail(line: bytes, *, recorded_at_fallback: bool) -> str:
        observed_lines.append(line)
        return original_extract(line, recorded_at_fallback=recorded_at_fallback)

    monkeypatch.setattr(dashboard_module, "_ledger_line_session_date", observe_tail)
    extended = dashboard_module._ledger_session_index(
        ledger, recorded_at_fallback=False
    )
    assert extended is not None
    assert extended.observed_size > first_size
    assert set(extended.spans) == {"2026-08-13", "2026-08-14"}
    assert len(observed_lines) == 1
    assert b"2026-08-14" in observed_lines[0]


def test_complete_ledger_native_reader_matches_strict_decoder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = tmp_path / "marks.jsonl"
    rows = [
        {
            "session_date": "2026-08-13",
            "market": "mode_a",
            "minute": f"2026-08-13T09:{minute:02d}+08:00",
            "total_equity_twd": 100.0 + minute,
        }
        for minute in range(1, 4)
    ]
    ledger.write_text(
        "".join(json.dumps(row) + "\n" for row in rows),
        encoding="utf-8",
    )
    monkeypatch.setattr(dashboard_module, "_COLUMNAR_LEDGER_MIN_BYTES", 1)

    assert list(dashboard_module._all_ledger_objects(ledger)) == list(
        dashboard_module._all_json_objects(ledger)
    )


def test_complete_ledger_native_reader_falls_back_on_schema_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import polars as pl

    ledger = tmp_path / "marks.jsonl"
    rows = [
        {"session_date": "2026-08-13", "value": 1},
        {"session_date": "2026-08-14", "value": {"nested": 2}},
    ]
    ledger.write_text(
        "".join(json.dumps(row) + "\n" for row in rows),
        encoding="utf-8",
    )
    monkeypatch.setattr(dashboard_module, "_COLUMNAR_LEDGER_MIN_BYTES", 1)
    monkeypatch.setattr(
        pl,
        "read_ndjson",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            pl.exceptions.ComputeError("mixed schema")
        ),
    )

    assert list(dashboard_module._all_ledger_objects(ledger)) == rows


def test_complete_ledger_native_reader_retries_late_typed_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import polars as pl

    ledger = tmp_path / "benchmark_marks.jsonl"
    rows = [
        {"session_date": "2026-08-13", "contract_code": None},
        {"session_date": "2026-08-14", "contract_code": "TXFH6"},
    ]
    ledger.write_text(
        "".join(json.dumps(row) + "\n" for row in rows),
        encoding="utf-8",
    )
    monkeypatch.setattr(dashboard_module, "_COLUMNAR_LEDGER_MIN_BYTES", 1)
    original = pl.read_ndjson
    observed_inference: list[int | None] = []

    def read_with_late_schema_retry(*args, **kwargs):
        infer_schema_length = kwargs.get("infer_schema_length")
        observed_inference.append(infer_schema_length)
        if infer_schema_length == 1_000:
            raise pl.exceptions.ComputeError("late non-null value")
        return original(*args, **kwargs)

    monkeypatch.setattr(pl, "read_ndjson", read_with_late_schema_retry)

    assert list(dashboard_module._all_ledger_objects(ledger)) == rows
    assert observed_inference == [1_000, None]


def test_complete_history_skips_redundant_session_index_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    (root / "marks.jsonl").write_text(
        json.dumps(
            {
                "market": "tw_day_trade",
                "minute": "2026-08-13T09:01+08:00",
                "initial_capital_twd": 100.0,
                "total_equity_twd": 101.0,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        dashboard_module,
        "_ledger_session_index",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("complete history must not scan a date index first")
        ),
    )

    payload = build_dashboard_history_snapshot(
        state_dir=root,
        range_key="all",
        resolution="1m",
        use_memory_cache=False,
        use_persistent_cache=False,
    )

    assert payload["available_start_date"] == "2026-08-13"
    assert payload["available_end_date"] == "2026-08-13"
    assert payload["returned_points"] == 1


def test_compact_benchmark_history_index_survives_process_cache_loss(
    tmp_path: Path, monkeypatch
) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache_dir))
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    source = state_dir / "benchmark_history.json"
    source.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "origins": {
                    "benchmark_0050": {
                        "benchmark_accounting_contract_version": 2,
                        "entry_price": 100.0,
                    }
                },
                "marks": [
                    {
                        "benchmark_id": "benchmark_0050",
                        "session_date": "2026-08-13",
                        "minute": "2026-08-13T09:00+08:00",
                        "initial_capital_twd": 100.0,
                        "total_equity_twd": 101.0,
                        "last_mark_price": 101.0,
                        "benchmark_origin_rebased": True,
                        "historical_minute_replay": True,
                        "minute_valuation_contract": "historical_last_trade_v1",
                        "valuation_source": "official_minute_close",
                        "valuation_executable": False,
                        "fresh_trade_position_count": 1,
                        "last_trade_carried_position_count": 0,
                        "missing_price_position_count": 0,
                        "fresh_trade_notional_coverage_ratio": 1.0,
                        "large_repeated_provenance": "discard from interior rows",
                    },
                    {
                        "benchmark_id": "benchmark_0050",
                        "session_date": "2026-08-13",
                        "minute": "2026-08-13T13:30+08:00",
                        "initial_capital_twd": 100.0,
                        "total_equity_twd": 102.0,
                        "last_mark_price": 102.0,
                        "benchmark_origin_rebased": True,
                        "large_repeated_provenance": "retain on session endpoint",
                    },
                ],
            }
        )
        + "\n",
        encoding="utf-8",
    )
    source_key = source.resolve()

    first = dashboard_module._benchmark_history_index(state_dir)
    assert len(first.marks) == 2
    assert len(list(cache_dir.glob("benchmark-history-index-v1-*.json.gz"))) == 1

    dashboard_module._BENCHMARK_HISTORY_INDEX_CACHE.pop(source_key, None)
    monkeypatch.setattr(
        dashboard_module,
        "_load_benchmark_history",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("an unchanged benchmark must load its compact index")
        ),
    )
    restored = dashboard_module._benchmark_history_index(state_dir)
    assert len(restored.marks) == 2
    assert "large_repeated_provenance" not in restored.marks[0]
    assert restored.marks[0]["historical_minute_replay"] is True
    assert restored.marks[0]["minute_valuation_contract"] == (
        "historical_last_trade_v1"
    )
    assert restored.marks[0]["valuation_source"] == "official_minute_close"
    assert restored.marks[0]["fresh_trade_notional_coverage_ratio"] == 1.0
    assert restored.marks[-1]["large_repeated_provenance"] == (
        "retain on session endpoint"
    )
    assert restored.origins == first.origins


@pytest.mark.parametrize("product", ["tw_day_trade", "tw_overnight"])
@pytest.mark.parametrize("view", ["signals-all", "signals-latest", "positions", "events"])
def test_detail_cache_preserves_literal_date_bounds_when_trading_sessions_are_identical(
    tmp_path: Path, monkeypatch, product: str, view: str,
) -> None:
    root = tmp_path / product
    root.mkdir()
    day = "2026-01-02"
    signal = {"session_date": day, "market": "mode_a", "signal_id": "decision",
              "symbol": "2330", "target_weight": 0.1, "status": "ready"}
    position = {"position_id": "position", "market": "mode_a", "session_date": day,
                "symbol": "2330", "signed_shares": 1000, "target_weight": 0.1}
    state = {"product": product, "enabled_markets": ["mode_a"], "modes": {"mode_a": {
        "session_date": day, "signal_id": "decision", "target_symbol_count": 1,
        "initial_capital_twd": 10_000_000, "positions": {"position": position}}}}
    (root / "state.json").write_text(json.dumps(state), encoding="utf-8")
    (root / "signals.jsonl").write_text(json.dumps(signal) + "\n", encoding="utf-8")
    order = {"session_date": day, "market": "mode_a", "symbol": "2330",
             "recorded_at": f"{day}T09:01:00+08:00", "quantity": 1000, "status": "filled"}
    (root / "orders.jsonl").write_text(json.dumps(order) + "\n", encoding="utf-8")
    monkeypatch.setattr(dashboard_module, "_available_session_dates", lambda **kwargs: [day])
    if view.startswith("signals"):
        def read(**bounds):
            return build_dashboard_signal_page(state_dir=root,
                revision_scope="latest" if view.endswith("latest") else "all", **bounds)
    else:
        reader = build_dashboard_position_page if view == "positions" else build_dashboard_event_page
        def read(**bounds):
            return reader(state_dir=root, **bounds)
    first_bounds = {"start_date": "2026-01-01", "end_date": "2026-01-04"}
    second_bounds = {"start_date": day, "end_date": "2026-01-05"}
    first = read(**first_bounds)
    second = read(**second_bounds)
    repeated = read(**first_bounds)
    assert first["total"] == second["total"] == repeated["total"] == 1
    assert first["session_dates"] == second["session_dates"] == [day]
    assert first["rows"] == second["rows"] == repeated["rows"]
    for payload, expected in ((first, first_bounds), (second, second_bounds), (repeated, first_bounds)):
        assert payload["start_date"] == expected["start_date"]
        assert payload["end_date"] == expected["end_date"]
        assert payload["session_date"] == expected["end_date"]


def test_signal_page_cache_ignores_unrelated_live_state_marks(
    tmp_path: Path, monkeypatch
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    state_path = state_dir / "state.json"
    state = {
        "modes": {
            "mode_a": {
                "session_date": "2026-08-13",
                "initial_capital_twd": 10_000_000,
                "last_mark_at": "2026-08-13T09:01:00+08:00",
            }
        }
    }
    state_path.write_text(json.dumps(state) + "\n", encoding="utf-8")
    (state_dir / "signals.jsonl").write_text(
        json.dumps(
            {
                "session_date": "2026-08-13",
                "market": "mode_a",
                "symbol": "2330",
                "target_weight": 0.1,
                "status": "ready",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    first = build_dashboard_signal_page(state_dir=state_dir, limit=10)
    assert first["total"] == 1

    state["modes"]["mode_a"]["last_mark_at"] = "2026-08-13T09:02:00+08:00"
    state_path.write_text(json.dumps(state) + "\n", encoding="utf-8")
    monkeypatch.setattr(
        dashboard_module,
        "_rows_for_sessions",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("unrelated mark update must not reparse signal rows")
        ),
    )

    second = build_dashboard_signal_page(state_dir=state_dir, limit=10)
    assert second["rows"] == first["rows"]


def test_signal_page_cache_refreshes_position_completion_without_ledger_append(
    tmp_path: Path, monkeypatch,
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    state_path = state_dir / "state.json"
    position = {
        "session_date": "2026-08-13",
        "market": "mode_a",
        "symbol": "2330",
        "signal_id": "signal-a",
        "filled_shares": 0,
        "requested_shares": 1_000,
        "entry_price": 100.0,
    }
    state = {
        "dashboard_content_revision": 1,
        "modes": {
            "mode_a": {
                "session_date": "2026-08-13",
                "initial_capital_twd": 10_000_000,
                "positions": {"position-a": position},
            }
        },
    }
    state_path.write_text(json.dumps(state) + "\n", encoding="utf-8")
    (state_dir / "signals.jsonl").write_text(
        json.dumps({
            "session_date": "2026-08-13",
            "market": "mode_a",
            "signal_id": "signal-a",
            "symbol": "2330",
            "target_weight": 0.1,
            "filled_shares": 0,
            "requested_shares": 1_000,
            "status": "partial_depth",
        }) + "\n",
        encoding="utf-8",
    )
    first = build_dashboard_signal_page(state_dir=state_dir, limit=10)
    assert first["rows"][0]["filled_shares"] == 0
    monkeypatch.setattr(
        dashboard_module,
        "_latest_contiguous_session_rows",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("a position-only update must not reread the signal ledger")
        ),
    )

    position["filled_shares"] = 1_000
    position["manual_entry_completion"] = {
        "contract": "broker_fill",
        "recorded_at": "2026-08-13T09:01:03+08:00",
        "broker_fill": True,
    }
    state_path.write_text(json.dumps(state) + "\n", encoding="utf-8")
    updated = build_dashboard_signal_page(state_dir=state_dir, limit=10)
    assert updated["rows"][0]["filled_shares"] == 1_000
    assert updated["rows"][0]["status"] == "ready"
    assert updated["rows"][0]["entry_completion_broker_fill"] is True
    assert updated["rows"][0]["position"]["filled_shares"] == 1_000

    position["signed_shares"] = 1_000
    state["dashboard_content_revision"] = 2
    position["last_mark_price"] = 103.0
    position["last_complete_net_pnl_twd"] = 2_500.0
    position["realized_net_pnl_twd"] = 20.0
    position["private_token"] = "must-not-be-published"
    state_path.write_text(json.dumps(state) + "\n", encoding="utf-8")
    repriced = build_dashboard_signal_page(state_dir=state_dir, limit=10)
    valuation = repriced["rows"][0]["position"]
    assert valuation["contract"] == "signal_ledger_valuation_v1"
    assert valuation["last_mark_price"] == 103.0
    assert valuation["reconciled_total_net_pnl_twd"] == 2_520.0
    assert "private_token" not in valuation

    position["signal_id"] = "different-signal-same-stock"
    state_path.write_text(json.dumps(state) + "\n", encoding="utf-8")
    unrelated = build_dashboard_signal_page(state_dir=state_dir, limit=10)
    assert "position" not in unrelated["rows"][0]

    state["modes"]["mode_a"]["positions"] = {}
    state_path.write_text(json.dumps(state) + "\n", encoding="utf-8")
    removed = build_dashboard_signal_page(state_dir=state_dir, limit=10)
    assert removed["rows"][0]["filled_shares"] == 0
    assert removed["rows"][0]["status"] == "partial_depth"
    assert "entry_completion_broker_fill" not in removed["rows"][0]
    assert "position" not in removed["rows"][0]


def test_identical_cold_signal_queries_coalesce_without_skipping_source_validation(
    tmp_path: Path, monkeypatch,
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    import threading

    day = "2026-08-13"
    (tmp_path / "state.json").write_text(json.dumps({"modes": {"mode_a": {
        "session_date": day, "initial_capital_twd": 10_000_000, "positions": {},
    }}}))
    (tmp_path / "signals.jsonl").write_text(json.dumps({
        "session_date": day, "market": "mode_a", "signal_id": "signal-a",
        "symbol": "2330", "target_weight": 0.1, "status": "ready",
    }) + "\n")
    source_started, release_source, second_lookup = (threading.Event() for _ in range(3))
    # The canonical signal-page path now reads complete session projections,
    # not the legacy recent-row reader. Block the actual cold source operation.
    original_reader = dashboard_module._narrow_signal_page_projection
    original_locker = dashboard_module._detail_query_lock
    reads = 0
    lookups = 0

    def reader(*args, **kwargs):
        nonlocal reads
        reads += 1
        source_started.set()
        assert release_source.wait(5)
        return original_reader(*args, **kwargs)

    def locker(*args, **kwargs):
        nonlocal lookups
        lock = original_locker(*args, **kwargs)
        lookups += 1
        if lookups == 2:
            second_lookup.set()
        return lock

    monkeypatch.setattr(dashboard_module, "_narrow_signal_page_projection", reader)
    monkeypatch.setattr(dashboard_module, "_detail_query_lock", locker)
    request = dict(state_dir=tmp_path, session_date=day, limit=10)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(build_dashboard_signal_page, **request)
        try:
            assert source_started.wait(5)
            second = pool.submit(build_dashboard_signal_page, **request)
            assert second_lookup.wait(5)
        finally:
            release_source.set()
        assert first.result(timeout=5) == second.result(timeout=5)
    assert reads == 1


def test_detail_coalescing_is_per_query_and_reentrant(tmp_path: Path) -> None:
    request = {"state_dir": tmp_path}
    same = dashboard_module._detail_query_lock("signals", request)
    assert same is dashboard_module._detail_query_lock("signals", request)
    assert same is not dashboard_module._detail_query_lock("events", request)
    assert same is not dashboard_module._detail_query_lock("signals", {**request, "symbol": "2330"})
    with same:
        assert same.acquire(blocking=False)
        same.release()


def test_historical_signal_range_skips_current_session_calendar(
    tmp_path: Path, monkeypatch
) -> None:
    today = datetime.now(TAIPEI).date()
    old_day = (today - timedelta(days=7)).isoformat()
    current_day = today.isoformat()
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "state.json").write_text(
        json.dumps({"modes": {"mode_a": {"session_date": current_day}}}),
        encoding="utf-8",
    )
    (state_dir / "signals.jsonl").write_text(
        json.dumps({
            "session_date": old_day,
            "market": "mode_a",
            "symbol": "2330",
            "target_weight": 0.1,
            "status": "ready",
        }) + "\n",
        encoding="utf-8",
    )
    calendar_calls: list[datetime] = []

    def calendar(observed: datetime, **_kwargs: object) -> dict[str, str]:
        calendar_calls.append(observed)
        return {"display_session_date": current_day}

    monkeypatch.setattr(dashboard_module, "dashboard_session_clock", calendar)
    historical = build_dashboard_signal_page(
        state_dir=state_dir, start_date=old_day, end_date=old_day,
    )
    assert historical["total"] == 1
    assert not calendar_calls

    build_dashboard_signal_page(state_dir=state_dir, session_date=current_day)
    assert calendar_calls


@pytest.mark.parametrize("columnar", [False, True])
@pytest.mark.parametrize("product", ["tw_day_trade", "tw_overnight"])
def test_signal_page_hides_zero_targets_without_changing_audit_or_ledger(
    tmp_path: Path, monkeypatch, columnar: bool, product: str,
) -> None:
    state_dir = tmp_path / product
    state_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setattr(
        dashboard_module, "_COLUMNAR_LEDGER_MIN_BYTES", 1 if columnar else 10**9,
    )
    state = {"product": product, "modes": {
        "mode_a": {"session_date": "2026-08-14", "initial_capital_twd": 10_000_000},
    }}
    (state_dir / "state.json").write_text(json.dumps(state), encoding="utf-8")
    rows = [
        {"session_date": "2026-08-13", "market": "mode_a", "signal_id": "signal",
         "symbol": symbol, "name": symbol, "target_weight": weight,
         "status": "hold" if weight == 0 else "below_one_board_lot",
         "requested_shares": 0, "filled_shares": 0}
        for symbol, weight in (
            ("ZERO", 0.0), ("ZERO_NEGATIVE", -0.0), ("ZERO_STRING", "0"),
            ("LONG", 0.2), ("TINY_SHORT", -1e-12), ("UNKNOWN", None),
        )
    ]
    signal_path = state_dir / "signals.jsonl"
    original = "".join(json.dumps(row) + "\n" for row in rows).encode()
    signal_path.write_bytes(original)
    request = dict(state_dir=state_dir, session_date="2026-08-13", limit=1)

    full = build_dashboard_signal_page(**request)
    first = build_dashboard_signal_page(**request, hide_zero_targets=True)
    second = build_dashboard_signal_page(**request, hide_zero_targets=True, offset=1)
    third = build_dashboard_signal_page(**request, hide_zero_targets=True, offset=2)
    assert full["total"] == full["opening_execution_audit"]["mode_a"]["model_signal_row_count"] == 6
    assert first["total"] == second["total"] == third["total"] == 3
    assert [page["rows"][0]["symbol"] for page in (first, second, third)] == [
        "LONG", "TINY_SHORT", "UNKNOWN",
    ]
    assert first["has_more"] and second["has_more"] and not third["has_more"]
    for page in (first, second, third):
        assert page["direction_summary"] == full["direction_summary"]
        assert page["opening_execution_audit"] == full["opening_execution_audit"]
        assert page["record_count"] == full["record_count"] == 6
        assert page["source_rows_scanned"] == full["source_rows_scanned"]
    assert build_dashboard_signal_page(**request) == full  # separate page-cache keys
    empty = build_dashboard_signal_page(**request, hide_zero_targets=True, symbol="ZERO")
    assert empty["total"] == empty["returned"] == 0
    assert empty["rows"] == [] and empty["has_more"] is False
    assert signal_path.read_bytes() == original
    assert json.loads((state_dir / "state.json").read_bytes()) == state


@pytest.mark.parametrize("batch_bytes", [1, 7, 64, 4096])
def test_complete_ledger_batches_preserve_selected_bytes_without_per_row_io(batch_bytes):
    import io

    class BlockOnly(io.BytesIO):
        def readline(self, *args):
            raise AssertionError("complete projection must use block reads")

        def tell(self):
            raise AssertionError("complete projection must not query file position per row")

    body = (json.dumps({"symbol": "2330", "name": "台積電", "value": "x" * 77}, ensure_ascii=False) + "\n").encode() * 31
    source = BlockOnly(b"not-selected\n" + body + b"also-not-selected\n")
    start = len(b"not-selected\n")
    blocks = list(dashboard_module._ledger_span_batches(source, start, start + len(body), batch_bytes=batch_bytes))
    assert b"".join(blocks) == body
    assert all(block.endswith(b"\n") for block in blocks)
    assert source.read() == b"also-not-selected\n"


def test_latest_signal_view_matches_full_projection_and_never_drops_revisions(tmp_path, monkeypatch):
    monkeypatch.setattr(dashboard_module, "_COLUMNAR_LEDGER_MIN_BYTES", 1)
    root = tmp_path / "state"
    root.mkdir()
    day = "2026-08-14"
    modes = {market: {"session_date": day, "signal_id": f"{market}-new",
        "target_symbol_count": 2, "initial_capital_twd": 2_000_000} for market in ("mode_a", "mode_b")}
    state = {"enabled_markets": list(modes), "modes": modes}
    (root / "state.json").write_text(json.dumps(state))
    rows = [{"session_date": day, "market": market, "signal_id": f"{market}-{revision}",
        "symbol": symbol, "target_weight": weight, "status": "ready" if weight else "hold",
        "ask": 100.0, "bid": 99.0, "filled_weight": 0.0, "filled_shares": 0,
        "requested_shares": 1000 if weight else 0, "sizing_open_price": 100.0,
        "execution_price": None, "reason": "ready" if weight else "zero_target_weight"}
        for revision in ("old", "new") for market in modes
        for symbol, weight in (("2330", 0.8 if revision == "old" else 0.0), ("2317", -0.2))]
    source = root / "signals.jsonl"
    original = ("".join(json.dumps(row) + "\n" for row in rows)).encode()
    source.write_bytes(original)
    request = dict(state_dir=root, session_date=day, revision_scope="latest", hide_zero_targets=True)
    fast = build_dashboard_signal_page(**request)
    assert fast["revision_scope"] == "latest"
    assert fast["total"] == fast["returned"] == 2
    assert {row["symbol"] for row in fast["rows"]} == {"2317"}
    assert all(item["model_signal_rows_complete"] for item in fast["opening_execution_audit"].values())
    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    oracle = build_dashboard_signal_page(**request, _allow_narrow_projection=False)
    for key in ("rows", "direction_summary", "opening_execution_audit", "total"):
        assert oracle[key] == fast[key]
    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    with monkeypatch.context() as patcher:
        patcher.setattr(dashboard_module, "_ledger_session_index", lambda *_args, **_kwargs: pytest.fail("latest complete decisions do not need a full ledger index"))
        patcher.setattr(dashboard_module, "_signal_page_record_count", lambda *_: pytest.fail("must not count all historical records"))
        assert build_dashboard_signal_page(**request)["rows"] == fast["rows"]
    full = build_dashboard_signal_page(**(request | {"revision_scope": "all"}))
    assert full["total"] == 6
    assert source.read_bytes() == original
    assert json.loads((root / "state.json").read_bytes()) == state
    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    modes["mode_a"]["target_symbol_count"] = 3
    (root / "state.json").write_text(json.dumps(state))
    assert dashboard_module._latest_committed_signal_rows(root, state, day=day, mode="all", maximum_scan_rows=100) is None
    incomplete = build_dashboard_signal_page(**request)
    assert incomplete["opening_execution_audit"]["mode_a"]["model_signal_rows_complete"] is False


def test_latest_signal_fast_path_accepts_committed_current_modes_while_others_lag(tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_service_sync as sync

    root = tmp_path / "state"
    root.mkdir()
    today = datetime.now(TAIPEI).date()
    day, prior = today.isoformat(), (today - timedelta(days=3)).isoformat()
    state = {"enabled_markets": ["current", "waiting"], "modes": {
        "current": {"session_date": day, "signal_id": "current-new", "target_symbol_count": 1,
                    "initial_capital_twd": 10_000_000},
        "waiting": {"session_date": prior, "signal_id": "waiting-old",
                    "target_symbol_count": 1, "initial_capital_twd": 10_000_000},
    }}
    (root / "state.json").write_text(json.dumps(state))
    (root / "signals.jsonl").write_text("".join(json.dumps(row) + "\n" for row in (
        {"session_date": prior, "market": "waiting", "signal_id": "waiting-old",
         "symbol": "2330", "target_weight": 0.1, "status": "ready"},
        {"session_date": day, "market": "current", "signal_id": "current-new",
         "symbol": "2317", "target_weight": -0.2, "status": "ready"},
    )))
    monkeypatch.setattr(dashboard_module, "_ledger_session_index",
                        lambda *_args, **_kwargs: pytest.fail("current committed rows must not index the full journal"))

    # A bare state.json is *not* an admitted request-local commit. Keep the
    # negative control and exercise the fast path only after the outer reader
    # has supplied that exact state, just as the public API requires.
    assert dashboard_module._latest_committed_signal_rows(
        root, state, day=day, mode="all", maximum_scan_rows=10,
    ) is None
    monkeypatch.setattr(sync, "captured_paper_object",
                        lambda path: dict(state) if Path(path).resolve() == (root / "state.json").resolve() else None)
    rows = dashboard_module._latest_committed_signal_rows(
        root, state, day=day, mode="all", maximum_scan_rows=10,
    )
    assert [(row["market"], row["symbol"]) for row in rows] == [("current", "2317")]
    page = build_dashboard_signal_page(state_dir=root, start_date=day, end_date=day,
                                       revision_scope="latest")
    assert [(row["market"], row["symbol"]) for row in page["rows"]] == [("current", "2317")]


def test_signal_revision_scope_latest_keeps_only_last_source_revision(tmp_path):
    root = tmp_path / "state"
    root.mkdir()
    day = "2026-11-16"
    state = {"enabled_markets": ["mode_a"], "modes": {
        "mode_a": {"session_date": day, "signal_id": "new", "target_symbol_count": 1,
                   "initial_capital_twd": 10_000_000},
    }}
    (root / "state.json").write_text(json.dumps(state))
    (root / "signals.jsonl").write_text("".join(json.dumps(row) + "\n" for row in (
        {"session_date": day, "market": "mode_a", "signal_id": "old",
         "symbol": "2330", "target_weight": 0.3, "status": "ready"},
        {"session_date": day, "market": "mode_a", "signal_id": "new",
         "symbol": "2330", "target_weight": -0.2, "status": "ready"},
    )))

    latest = build_dashboard_signal_page(state_dir=root, start_date=day, end_date=day,
                                         revision_scope="latest")
    all_revisions = build_dashboard_signal_page(state_dir=root, start_date=day, end_date=day,
                                                revision_scope="all")
    assert latest["revision_scope"] == "latest"
    assert latest["total"] == 1
    assert latest["rows"][0]["signal_id"] == "new"
    assert all_revisions["total"] == 2


def test_latest_range_reuses_verified_current_decisions_without_building_full_current_shard(tmp_path, monkeypatch):
    root, cache = tmp_path / "state", tmp_path / "cache"
    root.mkdir()
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    day_old, day_current = "2026-08-13", "2026-08-14"
    modes = {market: {"session_date": day_current, "signal_id": f"{market}-new",
             "target_symbol_count": 2, "initial_capital_twd": 2_000_000}
             for market in ("mode_a", "mode_b")}
    state = {"enabled_markets": list(modes), "modes": modes}
    (root / "state.json").write_text(json.dumps(state))
    rows = [{"session_date": day, "market": market, "signal_id": f"{market}-{revision}",
             "symbol": symbol, "name": name,
             "target_weight": (0.0 if symbol == "2330" and revision == "new" else weight),
             "status": ("blocked" if symbol == "2317" else "hold"),
             "ask": 101.0, "bid": 99.0, "filled_weight": 0.0, "filled_shares": 0,
             "requested_shares": 1000, "sizing_open_price": 100.0,
             "execution_price": None, "reason": "missing_quote"}
            for day in (day_old, day_current) for revision in ("old", "new")
            for market in modes for symbol, name, weight in (("2330", "台積電", 0.8), ("2317", "鴻海", -0.2))]
    signal_path = root / "signals.jsonl"
    original = ("".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows)).encode()
    signal_path.write_bytes(original)
    base = dict(state_dir=root, start_date=day_old, end_date=day_current, revision_scope="latest")
    options = ({"limit": 2}, {"offset": 1, "limit": 2}, {"mode": "mode_a"},
               {"symbol": "台積"}, {"status": "blocked"}, {"hide_zero_targets": True})
    # Independent full reader supplies the oracle and creates historical shards.
    expected = []
    for option in options:
        dashboard_module._SIGNAL_PAGE_CACHE.clear()
        dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()
        expected.append(build_dashboard_signal_page(**base, **option, _allow_narrow_projection=False))
    projection = dashboard_module._detail_session_projection_root(signal_path, dashboard_module._SIGNAL_PAGE_COLUMN_TYPES)
    assert projection is not None
    (projection / f"{day_current}.json").unlink()
    (projection / f"{day_current}.parquet").unlink()
    original_reader = dashboard_module._projected_ledger_session_frame

    def no_current_full_shard(*args, **kwargs):
        if kwargs.get("session_date") == day_current:
            pytest.fail("a complete current decision must not trigger the full revision shard")
        return original_reader(*args, **kwargs)

    monkeypatch.setattr(dashboard_module, "_projected_ledger_session_frame", no_current_full_shard)
    for option, oracle in zip(options, expected, strict=True):
        dashboard_module._SIGNAL_PAGE_CACHE.clear()
        dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()
        actual = build_dashboard_signal_page(**base, **option)
        for key in ("rows", "total", "returned", "has_more", "direction_summary", "opening_execution_audit"):
            assert actual[key] == oracle[key], (option, key)
    latest_cache = projection / "latest-decisions-v2" / f"{day_old}.parquet"
    assert latest_cache.is_file()
    saved = latest_cache.read_bytes()
    unchanged = latest_cache.stat().st_mtime_ns
    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()
    assert build_dashboard_signal_page(**base, **options[0])["rows"] == expected[0]["rows"]
    assert latest_cache.stat().st_mtime_ns == unchanged  # persisted source-bound cache hit
    latest_cache.write_bytes(b"corrupt derived data")
    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()
    assert build_dashboard_signal_page(**base, **options[0])["rows"] == expected[0]["rows"]
    assert latest_cache.read_bytes() == saved  # corruption rebuilt from the full verified shard
    assert signal_path.read_bytes() == original
    assert json.loads((root / "state.json").read_bytes()) == state


def test_latest_range_refuses_unbounded_fallback_after_large_shard_build_fails(tmp_path, monkeypatch):
    root, cache = tmp_path / "state", tmp_path / "cache"
    root.mkdir()
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    monkeypatch.setattr(dashboard_module, "_COLUMNAR_LEDGER_MAX_BYTES", 1)
    day_old, day_current = "2026-08-13", "2026-08-14"
    state = {"enabled_markets": ["mode_a"], "modes": {"mode_a": {
        "session_date": day_current, "signal_id": "current", "target_symbol_count": 1,
        "initial_capital_twd": 2_000_000,
    }}}
    (root / "state.json").write_text(json.dumps(state))
    rows = [{"session_date": day, "market": "mode_a", "signal_id": signal,
             "symbol": "2330", "target_weight": 0.2, "status": "ready",
             "filled_weight": 0.0, "filled_shares": 0, "requested_shares": 1000,
             "sizing_open_price": 100.0, "reason": "ready"}
            for day, signal in ((day_old, "old"), (day_current, "current"))]
    (root / "signals.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
    monkeypatch.setattr(dashboard_module, "_materialize_projected_ledger_session_bounded", lambda *_a, **_k: False)
    monkeypatch.setattr(dashboard_module, "_projected_ledger_session_frame",
                        lambda *_a, **_k: pytest.fail("unbounded fallback must not start"))
    with pytest.raises(RuntimeError, match="complete historical signal projection is not ready"):
        build_dashboard_signal_page(state_dir=root, start_date=day_old, end_date=day_current,
                                    revision_scope="latest")


def test_latest_range_deep_pages_use_the_same_bounded_projection(tmp_path, monkeypatch):
    root, cache = tmp_path / "state", tmp_path / "cache"
    root.mkdir()
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    old_day, current_day = "2026-08-13", "2026-08-14"
    state = {"enabled_markets": ["mode_a"], "modes": {"mode_a": {
        "session_date": current_day, "signal_id": "current", "target_symbol_count": 2,
        "initial_capital_twd": 2_000_000,
    }}}
    (root / "state.json").write_text(json.dumps(state))
    rows = [{"session_date": day, "market": "mode_a", "signal_id": signal,
             "symbol": f"{index:04d}", "target_weight": (index + 1) / 10_000,
             "status": "ready", "filled_weight": 0.0, "filled_shares": 0,
             "requested_shares": 1000, "sizing_open_price": 100.0, "reason": "ready"}
            for day, signal, count in ((old_day, "old", 1_150), (current_day, "current", 2))
            for index in range(count)]
    source = root / "signals.jsonl"
    original = "".join(json.dumps(row) + "\n" for row in rows)
    source.write_text(original)
    base = dict(state_dir=root, start_date=old_day, end_date=current_day, revision_scope="latest")
    options = ({"offset": 1_001, "limit": 25}, {"offset": 10**12, "limit": 25})
    oracle = []
    for option in options:
        dashboard_module._SIGNAL_PAGE_CACHE.clear()
        dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()
        oracle.append(build_dashboard_signal_page(**base, **option, _allow_narrow_projection=False))
    projection = dashboard_module._detail_session_projection_root(source, dashboard_module._SIGNAL_PAGE_COLUMN_TYPES)
    assert projection is not None
    (projection / f"{current_day}.json").unlink()
    (projection / f"{current_day}.parquet").unlink()
    original_reader = dashboard_module._projected_ledger_session_frame

    def no_current_full_shard(*args, **kwargs):
        if kwargs.get("session_date") == current_day:
            pytest.fail("deep pages must not rebuild the full current revision shard")
        return original_reader(*args, **kwargs)

    monkeypatch.setattr(dashboard_module, "_projected_ledger_session_frame", no_current_full_shard)
    for option, expected in zip(options, oracle, strict=True):
        dashboard_module._SIGNAL_PAGE_CACHE.clear()
        dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()
        actual = build_dashboard_signal_page(**base, **option)
        for key in ("rows", "total", "returned", "has_more", "direction_summary", "opening_execution_audit"):
            assert actual[key] == expected[key], (option, key)
    assert source.read_text() == original


@pytest.mark.parametrize("native", [False, True])
def test_latest_signal_native_decoder_preserves_extensions_and_corruption(tmp_path, monkeypatch, native):
    root = tmp_path
    day = "2026-08-14"
    state = {"modes": {"m": {"session_date": day, "signal_id": "s", "target_symbol_count": 1}}}
    monkeypatch.setattr(dashboard_module, "_NATIVE_HISTORY_POINTS", native and dashboard_module._NATIVE_HISTORY_POINTS)
    row = {"session_date": day, "market": "m", "signal_id": "s", "symbol": "2330", "unknown": float("nan"), "negative_zero": -0.0, "big": 2**100}
    path = root / "signals.jsonl"
    path.write_text(json.dumps(row) + "\n")
    result = dashboard_module._latest_committed_signal_rows(root, state, day=day, mode="all", maximum_scan_rows=10)
    assert result[0]["big"] == 2**100
    assert np.isnan(result[0]["unknown"])
    assert np.signbit(result[0]["negative_zero"])
    path.write_bytes(b'{broken-json}\n')
    with pytest.raises(ValueError):
        dashboard_module._latest_committed_signal_rows(root, state, day=day, mode="all", maximum_scan_rows=10)


@pytest.mark.parametrize("body,maximum", [(b"incomplete", 64), (b"abcdef\n", 6), (b"abcdef", 6)])
def test_complete_ledger_batches_reject_incomplete_or_oversized_lines(monkeypatch, body, maximum):
    import io

    monkeypatch.setattr(dashboard_module, "_MAX_LEDGER_LINE_BYTES", maximum)
    with pytest.raises(ValueError, match="incomplete|too large"):
        list(dashboard_module._ledger_span_batches(io.BytesIO(body), 0, len(body), batch_bytes=4))


def test_complete_ledger_batches_keep_exact_line_limit_and_detect_truncation(monkeypatch):
    import io

    monkeypatch.setattr(dashboard_module, "_MAX_LEDGER_LINE_BYTES", 6)
    assert b"".join(dashboard_module._ledger_span_batches(io.BytesIO(b"abcde\nx\n"), 0, 8, batch_bytes=4)) == b"abcde\nx\n"
    with pytest.raises(ValueError, match="truncated"):
        list(dashboard_module._ledger_span_batches(io.BytesIO(b"x\n"), 0, 4))


def test_bounded_complete_session_projection_matches_canonical_reader(tmp_path, monkeypatch):
    import polars as pl

    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    source = tmp_path / "signals.jsonl"
    day = "2026-08-13"
    rows = [{"session_date": day, "market": "m", "signal_id": f"s{i // 2}",
             "symbol": f"{i:04}", "target_weight": -0.0 if i == 0 else i / 100,
             "filled_shares": i, "status": "ready", "name": "台積電"}
            for i in range(10)]
    source.write_text("".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows))
    index = dashboard_module._ledger_session_index(source, recorded_at_fallback=False)
    original_batches = dashboard_module._ledger_span_batches
    monkeypatch.setattr(dashboard_module, "_ledger_span_batches",
                        lambda handle, start, end, **_kw: original_batches(handle, start, end, batch_bytes=64))
    assert dashboard_module._materialize_projected_ledger_session_bounded(
        source, index=index, session_date=day, projected_schema=dashboard_module._SIGNAL_PAGE_COLUMN_TYPES,
    )
    validated = dashboard_module._validated_projected_ledger_session_file(
        source, index=index, session_date=day, projected_schema=dashboard_module._SIGNAL_PAGE_COLUMN_TYPES,
    )
    assert validated is not None and validated.rows == len(rows)
    actual = pl.read_parquet(validated.path)
    _, oracle = dashboard_module._columnar_ledger_frame(
        source, selected_spans=[(start, end, day) for start, end in index.spans[day]],
        maximum_rows=None, projected_schema=dashboard_module._SIGNAL_PAGE_COLUMN_TYPES, minimum_bytes=0,
    )
    assert actual.equals(oracle)
    assert np.signbit(actual["target_weight"][0])
    assert "execution_price" not in actual.columns  # globally unknown stays absent


@pytest.mark.parametrize("failure", ["source_changed", "size_limit"])
def test_bounded_projection_never_publishes_incomplete_or_changed_source(tmp_path, monkeypatch, failure):
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    source = tmp_path / "signals.jsonl"
    day = "2026-08-13"
    row = {"session_date": day, "market": "m", "signal_id": "s", "symbol": "2330"}
    source.write_text(json.dumps(row) + "\n")
    index = dashboard_module._ledger_session_index(source, recorded_at_fallback=False)
    if failure == "size_limit":
        monkeypatch.setattr(dashboard_module, "_DETAIL_SESSION_PROJECTION_MAX_BYTES", 64)
    else:
        original_batches = dashboard_module._ledger_span_batches
        def changed(handle, start, end, **kwargs):
            for batch in original_batches(handle, start, end, **kwargs):
                yield batch
                with source.open("a") as output:
                    output.write(json.dumps(row) + "\n")
        monkeypatch.setattr(dashboard_module, "_ledger_span_batches", changed)
    assert not dashboard_module._materialize_projected_ledger_session_bounded(
        source, index=index, session_date=day, projected_schema=dashboard_module._SIGNAL_PAGE_COLUMN_TYPES,
    )
    projection = dashboard_module._detail_session_projection_root(source, dashboard_module._SIGNAL_PAGE_COLUMN_TYPES)
    assert not (projection / f"{day}.json").exists()


def test_complete_columnar_block_projection_preserves_disjoint_spans(tmp_path, monkeypatch):
    source = tmp_path / "signals.jsonl"
    first = b'{"symbol":"2330","value":1}\n'
    excluded = b'{"symbol":"EXCLUDED","value":100}\n'
    last = b'{"symbol":"2317","value":2}\n'
    source.write_bytes(first + excluded + last)
    monkeypatch.setattr(dashboard_module, "_COLUMNAR_LEDGER_MAX_BYTES", 1)
    result = dashboard_module._columnar_ledger_frame(source,
        selected_spans=[(0, len(first), "2026-11-04"),
                        (len(first) + len(excluded), source.stat().st_size, "2026-11-05")],
        maximum_rows=None, minimum_bytes=0,
        projected_schema={"symbol": "string", "value": "int"})
    assert result is not None
    assert result[1].to_dicts() == [{"symbol": "2330", "value": 1}, {"symbol": "2317", "value": 2}]


def test_columnar_signal_range_matches_strict_json_path(
    tmp_path: Path, monkeypatch
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "state.json").write_text(
        json.dumps(
            {
                "modes": {
                    "mode_a": {
                        "session_date": "2026-08-14",
                        "initial_capital_twd": 10_000_000,
                    }
                }
            }
        )
        + "\n",
        encoding="utf-8",
    )
    rows = [
        {
            "session_date": session_date,
            "market": "mode_a",
            "signal_id": f"signal-{session_date}",
            "symbol": symbol,
            "name": name,
            "target_weight": target_weight,
            "status": status,
            "ask": 101.0,
            "bid": 100.0,
            "filled_weight": target_weight / 2,
            "filled_shares": 1_000 if target_weight else 0,
            "requested_shares": 1_000 if target_weight else 0,
            "sizing_open_price": 100.0,
            "execution_price": 101.0 if target_weight else None,
            "reason": "ready" if target_weight else "zero_target_weight",
        }
        for session_date, symbol, name, target_weight, status in (
            ("2026-08-13", "2330", "台積電", 0.1, "ready"),
            ("2026-08-13", "2317", "鴻海", -0.3, "partial_depth"),
            ("2026-08-14", "2454", "聯發科", 0.0, "hold"),
            ("2026-08-14", "2303", "聯電", 0.2, "missing_quote"),
        )
    ]
    summary_path = state_dir / "source" / "summary.json"
    summary_path.parent.mkdir()
    summary_path.write_text(
        json.dumps({"model_explanation": {"top_feature_drivers": [
            {"feature": "volume", "weighted_abs_value": 1.25}
        ]}}),
        encoding="utf-8",
    )
    rows[3]["signal_source_path"] = str(summary_path)
    rows[3]["target_unsubmitted_shares"] = 123
    (state_dir / "signals.jsonl").write_text(
        "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows),
        encoding="utf-8",
    )

    monkeypatch.setattr(dashboard_module, "_COLUMNAR_LEDGER_MIN_BYTES", 10**9)
    strict = build_dashboard_signal_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-14",
        status="blocked",
        limit=10,
    )
    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    monkeypatch.setattr(dashboard_module, "_COLUMNAR_LEDGER_MIN_BYTES", 1)
    columnar = build_dashboard_signal_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-14",
        status="blocked",
        limit=10,
    )

    assert strict["feature_drivers_by_signal"]
    assert columnar == strict

    with monkeypatch.context() as patcher:
        patcher.setenv(
            "STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(tmp_path / "cache")
        )
        (tmp_path / "cache").mkdir()
        dashboard_module._SIGNAL_PAGE_CACHE.clear()
        timing_ms: dict[str, float] = {}
        complete = build_dashboard_signal_page(
            state_dir=state_dir,
            start_date="2026-08-13",
            end_date="2026-08-14",
            status="blocked",
            limit=10,
            maximum_scan_rows=1,
            timing_ms=timing_ms,
        )
    assert set(timing_ms) == {
        "date_selection", "cache_lookup", "source_projection", "filter",
        "summary", "page", "payload_cache", "query_singleflight_wait",
        "early_latest_signal_projection",
    }
    assert all(value >= 0 for value in timing_ms.values())
    assert complete["rows"] == strict["rows"]
    assert complete["total"] == strict["total"]
    assert complete["source_rows_scanned"] == strict["source_rows_scanned"]
    assert complete["direction_summary"] == strict["direction_summary"]
    assert complete["opening_execution_audit"] == strict["opening_execution_audit"]
    assert complete["scan_limit_reached"] is False

    # Quote-only content revisions refresh exact overlays without rebuilding
    # the immutable signal range. Source/feature changes still invalidate it.
    (state_dir / "state.json").write_text(
        json.dumps(
            {
                "dashboard_content_revision": 2,
                "modes": {
                    "mode_a": {
                        "session_date": "2026-08-14",
                        "initial_capital_twd": 10_000_000,
                    }
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    with monkeypatch.context() as patcher:
        patcher.setattr(
            dashboard_module,
            "_columnar_ledger_frame",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(
                AssertionError("unchanged ledger projection should be reused")
            ),
        )
        revised = build_dashboard_signal_page(
            state_dir=state_dir,
            start_date="2026-08-13",
            end_date="2026-08-14",
            status="blocked",
            limit=10,
    )
    assert revised == columnar
    summary_before = summary_path.stat()
    summary_path.write_text(
        json.dumps({"model_explanation": {"top_feature_drivers": [
            {"feature": "volume", "weighted_abs_value": 2.75}
        ]}}),
        encoding="utf-8",
    )
    assert summary_path.stat().st_size == summary_before.st_size
    os.utime(
        summary_path,
        ns=(summary_before.st_atime_ns, summary_before.st_mtime_ns),
    )
    monkeypatch.setattr(
        dashboard_module, "_SIGNAL_FEATURE_PAGE_CHECK_INTERVAL_SECONDS", 0.0
    )
    refreshed_explanation = build_dashboard_signal_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-14",
        status="blocked",
        limit=10,
    )
    assert refreshed_explanation["rows"] == revised["rows"]
    assert refreshed_explanation["feature_drivers_by_signal"] != (
        revised["feature_drivers_by_signal"]
    )
    with (state_dir / "signals.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "session_date": "2026-08-14",
                    "market": "mode_a",
                    "signal_id": "signal-2026-08-14-new",
                    "symbol": "2408",
                    "target_weight": 0.4,
                    "status": "missing_quote",
                    "ask": 20.0,
                    "bid": 19.9,
                    "requested_shares": 0,
                    "filled_shares": 0,
                }
            )
            + "\n"
        )
    appended = build_dashboard_signal_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-14",
        status="blocked",
        limit=10,
    )
    assert appended["total"] == revised["total"] + 1


def test_columnar_signal_range_summary_reused_across_offsets_and_invalidated(
    tmp_path: Path, monkeypatch
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache_dir))
    monkeypatch.setattr(dashboard_module, "_COLUMNAR_LEDGER_MIN_BYTES", 1)
    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()

    state_path = state_dir / "state.json"
    signal_path = state_dir / "signals.jsonl"

    def save_state(capital: int) -> None:
        state_path.write_text(
            json.dumps({"modes": {"mode_a": {
                "session_date": "2026-08-14",
                "initial_capital_twd": capital,
            }}}) + "\n",
            encoding="utf-8",
        )

    def signal(day: str, symbol: str) -> dict[str, object]:
        return {
            "session_date": day,
            "market": "mode_a",
            "signal_id": f"signal-{day}",
            "symbol": symbol,
            "target_weight": 0.1,
            "status": "ready",
            "ask": 100.0,
            "bid": 99.0,
            "filled_shares": 1_000,
            "filled_weight": 0.02 if symbol == "2330" else None,
            "requested_shares": 1_000,
            "sizing_open_price": 100.0,
            "execution_price": 100.0,
            "reason": "ready",
        }

    save_state(10_000_000)
    signal_path.write_text(
        "".join(json.dumps(signal(day, symbol)) + "\n" for day, symbol in (
            ("2026-08-13", "2330"), ("2026-08-14", "2317")
        )),
        encoding="utf-8",
    )
    summarize = dashboard_module._summarize_columnar_signals
    calls = 0

    def counted_summarize(*args, **kwargs):
        nonlocal calls
        calls += 1
        return summarize(*args, **kwargs)

    monkeypatch.setattr(
        dashboard_module, "_summarize_columnar_signals", counted_summarize
    )
    request = dict(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-14",
        limit=1,
    )
    first = build_dashboard_signal_page(**request, offset=0)
    second = build_dashboard_signal_page(**request, offset=1)
    assert calls == 1
    assert first["direction_summary"] == second["direction_summary"]
    assert first["opening_execution_audit"] == second["opening_execution_audit"]
    assert first["rows"] != second["rows"]

    with signal_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(signal("2026-08-14", "2454")) + "\n")
    appended = build_dashboard_signal_page(**request, offset=0)
    assert calls == 2
    assert appended["total"] == first["total"] + 1

    save_state(20_000_000)
    repriced = build_dashboard_signal_page(**request, offset=1)
    assert calls == 3
    assert repriced["direction_summary"]["actual"]["long_gross"] != (
        appended["direction_summary"]["actual"]["long_gross"]
    )


def test_narrow_signal_page_matches_complete_history_and_falls_back_safely(
    tmp_path: Path, monkeypatch
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache_dir))
    (state_dir / "state.json").write_text(json.dumps({"modes": {
        "mode_a": {"session_date": "2026-08-15", "initial_capital_twd": 10_000_000},
        "mode_b": {"session_date": "2026-08-15", "initial_capital_twd": 20_000_000},
    }}) + "\n", encoding="utf-8")
    rows = [
        {"session_date": "2026-08-13", "market": "mode_a", "signal_id": "old",
         "symbol": "2330", "name": "台積電", "target_weight": 0.7,
         "status": "ready", "filled_shares": 1000, "requested_shares": 1000,
         "sizing_open_price": 100, "execution_price": 101},
        {"session_date": "2026-08-13", "market": "mode_a", "signal_id": "new",
         "symbol": "2317", "name": "鴻海", "target_weight": -0.3,
         "status": "blocked", "reason": "missing_quote", "filled_shares": 0,
         "requested_shares": 1000, "signal_source_path": "/private/source.json"},
        {"session_date": "2026-08-14", "market": "mode_a", "signal_id": "today",
         "symbol": "2454", "name": "聯發科", "target_weight": 0.2,
         "status": "ready", "ask": 901, "bid": 900, "filled_shares": 1000,
         "filled_weight": 0.17,
         "requested_shares": 1000, "sizing_open_price": 900,
         "execution_price": 901, "inventory_weight_after": 0.17},
        {"session_date": "2026-08-14", "market": "mode_b", "signal_id": "other",
         "symbol": "2330", "name": "台積電", "target_weight": -0.8,
         "status": "partial_depth", "ask": 100, "bid": 99,
         "filled_shares": 500, "requested_shares": 1000,
         "sizing_open_price": 99, "execution_price": 99},
    ]
    (state_dir / "signals.jsonl").write_text(
        "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows),
        encoding="utf-8",
    )
    base = dict(
        state_dir=state_dir, start_date="2026-08-13", end_date="2026-08-14",
        maximum_scan_rows=1,
    )
    # Build exact private shards through the existing canonical path first.
    build_dashboard_signal_page(**base, _allow_narrow_projection=False)
    narrow_calls = 0
    original_narrow = dashboard_module._narrow_signal_page_projection

    def counted_narrow(*args, **kwargs):
        nonlocal narrow_calls
        narrow_calls += 1
        return original_narrow(*args, **kwargs)

    monkeypatch.setattr(dashboard_module, "_narrow_signal_page_projection", counted_narrow)
    for options in (
        {"limit": 2},
        {"offset": 1, "limit": 2},
        {"mode": "mode_a", "limit": 3},
        {"symbol": "台積", "limit": 3},
        {"status": "blocked", "limit": 3},
        {"mode": "mode_b", "offset": 1, "limit": 1},
        {"mode": "unknown", "limit": 1},
    ):
        dashboard_module._SIGNAL_PAGE_CACHE.clear()
        dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()
        expected = build_dashboard_signal_page(
            **base, **options, _allow_narrow_projection=False
        )
        dashboard_module._SIGNAL_PAGE_CACHE.clear()
        dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()
        actual = build_dashboard_signal_page(**base, **options)
        assert actual == expected
    assert narrow_calls >= 6

    root = dashboard_module._detail_session_projection_root(
        state_dir / "signals.jsonl", dashboard_module._SIGNAL_PAGE_COLUMN_TYPES
    )
    assert root is not None
    (root / "2026-08-14.parquet").write_bytes(b"corrupt")
    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    dashboard_module._SIGNAL_RANGE_SUMMARY_CACHE.clear()
    repaired = build_dashboard_signal_page(**base, limit=2)
    assert repaired["scan_limit_reached"] is False
    assert repaired["total"] == 4

    shard = root / "2026-08-14.parquet"
    external = tmp_path / "external.parquet"
    external.write_bytes(shard.read_bytes())
    shard.unlink()
    shard.symlink_to(external)
    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    untrusted_cache = build_dashboard_signal_page(**base, limit=2)
    assert untrusted_cache == repaired
    assert not shard.is_symlink()
    assert external.is_file()

    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    with monkeypatch.context() as patcher:
        patcher.setattr(dashboard_module, "_rehydrate_narrow_signal_page", lambda *_, **__: None)
        fallback = build_dashboard_signal_page(**base, limit=2)
    assert fallback == repaired

    dashboard_module._SIGNAL_PAGE_CACHE.clear()
    with monkeypatch.context() as patcher:
        patcher.setattr(dashboard_module, "_COLUMNAR_LEDGER_MAX_BYTES", 1)
        patcher.setattr(dashboard_module, "_rehydrate_narrow_signal_page", lambda *_, **__: None)
        with pytest.raises(dashboard_module.DashboardSnapshotChanged, match="signal projection changed"):
            build_dashboard_signal_page(**base, limit=2)


def test_dashboard_signal_page_filters_sorts_and_bounds_payload(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "state.json").write_text(
        json.dumps(
            {
                "modes": {
                    "mode_a": {"session_date": "2026-08-13"},
                    "mode_b": {"session_date": "2026-08-13"},
                }
            }
        )
        + "\n",
        encoding="utf-8",
    )
    rows = [
        {
            "session_date": "2026-08-12",
            "market": "mode_a",
            "symbol": "OLD",
            "target_weight": 9.0,
            "status": "ready",
        },
        {
            "session_date": "2026-08-13",
            "market": "mode_a",
            "symbol": "2330",
            "name": "台積電",
            "target_weight": 0.1,
            "status": "ready",
            "sizing_open_price": 100.0,
            "execution_price": 100.5,
            "requested_shares": 1_000,
            "filled_shares": 1_000,
        },
        {
            "session_date": "2026-08-13",
            "market": "mode_a",
            "symbol": "2317",
            "name": "鴻海",
            "target_weight": -0.3,
            "status": "missing_quote",
            "reason": "missing_quote",
        },
        {
            "session_date": "2026-08-13",
            "market": "mode_a",
            "symbol": "2454",
            "name": "聯發科",
            "target_weight": 0.2,
            "status": "partial_depth",
            "sizing_open_price": 900.0,
            "execution_price": 901.0,
            "requested_shares": 1_000,
            "filled_shares": 500,
        },
        {
            "session_date": "2026-08-13",
            "market": "mode_b",
            "symbol": "2330",
            "name": "台積電",
            "target_weight": 0.8,
            "status": "ready",
        },
    ]
    (state_dir / "signals.jsonl").write_text(
        "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows),
        encoding="utf-8",
    )

    first = build_dashboard_signal_page(
        state_dir=state_dir,
        mode="mode_a",
        offset=0,
        limit=2,
    )
    assert first["simulation_only"] is True
    assert first["production_order_possible"] is False
    assert first["total"] == 3
    assert first["has_more"] is True
    assert [row["symbol"] for row in first["rows"]] == ["2317", "2454"]
    assert first["source_rows_scanned"] == 4
    assert first["record_count"] == 5
    assert first["direction_summary"]["target"] == {
        "long_count": 2,
        "short_count": 1,
        "long_gross": pytest.approx(0.3),
        "short_gross": pytest.approx(0.3),
    }
    assert first["opening_execution_audit"]["mode_a"] == {
        "model_signal_row_count": 3,
        "zero_target_row_count": 0,
        "nonzero_signal_count": 3,
        "opening_price_covered_count": 2,
        "opening_price_missing_count": 1,
        "execution_price_covered_count": 2,
        "requested_signal_count": 2,
        "filled_signal_count": 2,
        "unfilled_signal_count": 1,
        "below_one_board_lot_count": 0,
        "missing_open_symbols": ["2317"],
        "unfilled_reason_counts": {"missing_quote": 1},
        "expected_model_signal_row_count": None,
        "model_signal_rows_complete": None,
    }

    filtered = build_dashboard_signal_page(
        state_dir=state_dir,
        mode="mode_a",
        symbol="鴻海",
        status="blocked",
        limit=10,
    )
    assert filtered["total"] == 1
    assert filtered["rows"][0]["symbol"] == "2317"

    prior = build_dashboard_signal_page(
        state_dir=state_dir,
        session_date="2026-08-12",
        limit=10,
    )
    assert prior["session_date"] == "2026-08-12"
    assert [row["symbol"] for row in prior["rows"]] == ["OLD"]

    ranged = build_dashboard_signal_page(
        state_dir=state_dir,
        start_date="2026-08-12",
        end_date="2026-08-16",
        limit=10,
    )
    assert ranged["start_date"] == "2026-08-12"
    assert ranged["end_date"] == "2026-08-16"
    assert ranged["session_dates"] == ["2026-08-12", "2026-08-13"]
    assert ranged["total"] == 5
    assert [row["symbol"] for row in ranged["rows"]] == [
        "OLD",
        "2330",
        "2317",
        "2454",
        "2330",
    ]

    ranged_first_page = build_dashboard_signal_page(
        state_dir=state_dir,
        start_date="2026-08-12",
        end_date="2026-08-16",
        limit=2,
    )
    assert [row["target_weight"] for row in ranged_first_page["rows"]] == [
        9.0,
        0.8,
    ]

    closed_weekend = build_dashboard_signal_page(
        state_dir=state_dir,
        start_date="2026-08-15",
        end_date="2026-08-16",
        limit=10,
    )
    assert closed_weekend["session_dates"] == []
    assert closed_weekend["rows"] == []


def test_dashboard_position_page_filters_an_inclusive_calendar_range(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    history_dir = state_dir / "position_history" / "2026-08-13"
    history_dir.mkdir(parents=True)
    current_position = {
        "position_id": "current-private-id",
        "session_date": "2026-08-14",
        "market": "mode_a",
        "symbol": "2330",
        "name": "台積電",
        "side": "long",
        "signed_shares": 1_000,
        "filled_shares": 1_000,
        "requested_shares": 1_000,
        "entry_price": 1_000.0,
        "target_weight": 0.1,
        "status": "open",
    }
    historical_position = {
        "position_id": "historical-private-id",
        "session_date": "2026-08-13",
        "market": "mode_b",
        "symbol": "2317",
        "name": "鴻海",
        "side": "short",
        "signed_shares": 0,
        "filled_shares": 2_000,
        "requested_shares": 2_000,
        "entry_price": 200.0,
        "target_weight": -0.2,
        "status": "closed",
    }
    (state_dir / "state.json").write_text(
        json.dumps(
            {
                "modes": {
                    "mode_a": {
                        "session_date": "2026-08-14",
                        "positions": {"current-private-id": current_position},
                    }
                }
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (history_dir / "mode_b.json").write_text(
        json.dumps(
            {
                "session_date": "2026-08-13",
                "market": "mode_b",
                "positions": [historical_position],
            }
        )
        + "\n",
        encoding="utf-8",
    )

    ranged = build_dashboard_position_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-16",
        limit=10,
    )
    assert ranged["start_date"] == "2026-08-13"
    assert ranged["end_date"] == "2026-08-16"
    assert ranged["session_dates"] == ["2026-08-13", "2026-08-14"]
    assert ranged["total"] == 2
    assert [row["symbol"] for row in ranged["rows"]] == ["2330", "2317"]

    closed = build_dashboard_position_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-16",
        status="closed",
        limit=10,
    )
    assert closed["total"] == 1
    assert closed["rows"][0]["symbol"] == "2317"


def test_dashboard_event_page_returns_all_selected_day_rows_safely(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "state.json").write_text(
        json.dumps(
            {
                "modes": {
                    "mode_a": {"session_date": "2026-08-14"},
                    "mode_b": {"session_date": "2026-08-14"},
                }
            }
        )
        + "\n",
        encoding="utf-8",
    )
    orders = [
        {
            "session_date": "2026-08-13",
            "recorded_at": "2026-08-13T09:00:00+08:00",
            "market": "mode_a",
            "symbol": "2330",
            "order_id": "private-order-1",
            "position_id": "private-position-1",
            "purpose": "entry",
            "order_type": "MKT",
            "price": 900.0,
            "quantity": 1_000,
            "status": "filled",
        },
        {
            "session_date": "2026-08-13",
            "recorded_at": "2026-08-13T09:01:00+08:00",
            "market": "mode_b",
            "symbol": "2317",
            "order_id": "private-order-2",
            "position_id": "private-position-2",
            "purpose": "entry",
            "order_type": "MKT",
            "price": 200.0,
            "quantity": 2_000,
            "status": "filled",
        },
        {
            "session_date": "2026-08-14",
            "recorded_at": "2026-08-14T09:00:00+08:00",
            "market": "mode_a",
            "symbol": "2330",
            "order_id": "later-day",
        },
    ]
    fills = [
        {
            "session_date": "2026-08-13",
            "recorded_at": "2026-08-13T09:00:00+08:00",
            "fill_at": "2026-08-13T09:00:01+08:00",
            "market": "mode_a",
            "symbol": "2330",
            "order_id": "private-order-1",
            "position_id": "private-position-1",
            "purpose": "entry",
            "price": 900.0,
            "quantity": 1_000,
        }
    ]
    for filename, rows in (("orders.jsonl", orders), ("fills.jsonl", fills)):
        (state_dir / filename).write_text(
            "".join(json.dumps(row) + "\n" for row in rows),
            encoding="utf-8",
        )

    first = build_dashboard_event_page(
        state_dir=state_dir,
        session_date="2026-08-13",
        offset=0,
        limit=2,
    )
    assert first["simulation_only"] is True
    assert first["production_order_possible"] is False
    assert first["total"] == 3
    assert first["order_total"] == 2
    assert first["fill_total"] == 1
    assert first["has_more"] is True
    assert [row["event_kind"] for row in first["rows"]] == ["order", "fill"]
    keys = set().union(*(row.keys() for row in first["rows"]))
    assert not ({"order_id", "position_id"} & keys)

    second = build_dashboard_event_page(
        state_dir=state_dir,
        session_date="2026-08-13",
        offset=2,
        limit=2,
    )
    assert second["returned"] == 1
    assert second["has_more"] is False
    filtered = build_dashboard_event_page(
        state_dir=state_dir,
        session_date="2026-08-13",
        mode="mode_a",
        symbol="2330",
        limit=10,
    )
    assert filtered["total"] == 2
    assert {row["event_kind"] for row in filtered["rows"]} == {"order", "fill"}

    ranged = build_dashboard_event_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-16",
        limit=10,
    )
    assert ranged["session_dates"] == ["2026-08-13", "2026-08-14"]
    assert ranged["total"] == 4
    assert {row["session_date"] for row in ranged["rows"]} == {
        "2026-08-13",
        "2026-08-14",
    }

    # An unchanged source reuses the bounded page; appending a new source row
    # must invalidate that page rather than hiding a new execution event.
    assert build_dashboard_event_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-16",
        limit=10,
    ) == ranged
    with (state_dir / "orders.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "session_date": "2026-08-14",
                    "recorded_at": "2026-08-14T09:02:00+08:00",
                    "market": "mode_a",
                    "symbol": "2303",
                    "purpose": "entry",
                    "quantity": 1_000,
                    "price": 50.0,
                }
            )
            + "\n"
        )
    updated = build_dashboard_event_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-16",
        limit=10,
    )
    assert updated["total"] == ranged["total"] + 1
    assert updated["scan_limit_reached"] is False
    bounded = build_dashboard_event_page(
        state_dir=state_dir,
        start_date="2026-08-13",
        end_date="2026-08-16",
        limit=10,
        maximum_scan_rows=2,
    )
    if all(bounded["source_projection_complete"].values()):
        # A complete indexed projection can answer the date range without
        # a bounded JSONL fallback and must return the complete result.
        assert bounded["scan_limit_reached"] is False
        assert bounded["total"] == updated["total"]
        assert bounded["rows"] == updated["rows"]
    else:
        assert bounded["scan_limit_reached"] is True
        assert bounded["source_rows_scanned"]["orders"] == 2


def test_detail_pages_hide_retired_paper_modes_after_config_change(
    tmp_path: Path,
) -> None:
    root = tmp_path / "state"
    root.mkdir()
    day = "2026-08-13"
    modes = {
        market: {
            "session_date": day,
            "positions": {
                market: {
                    "position_id": market,
                    "session_date": day,
                    "market": market,
                    "symbol": "2330",
                    "signed_shares": 1000,
                    "target_weight": 0.1,
                }
            },
        }
        for market in ("active", "retired")
    }
    (root / "state.json").write_text(json.dumps({"modes": modes}))
    for filename, records in (
        (
            "signals.jsonl",
            [
                {
                    "session_date": day,
                    "market": market,
                    "symbol": "2330",
                    "target_weight": 0.1,
                    "status": "ready",
                }
                for market in modes
            ],
        ),
        (
            "orders.jsonl",
            [
                {
                    "session_date": day,
                    "recorded_at": f"{day}T09:01:00+08:00",
                    "market": market,
                    "symbol": "2330",
                    "quantity": 1000,
                }
                for market in modes
            ],
        ),
        ("fills.jsonl", []),
    ):
        (root / filename).write_text(
            "".join(json.dumps(row) + "\n" for row in records)
        )
    assert build_dashboard_signal_page(
        state_dir=root, session_date=day, limit=10
    )["total"] == 2
    assert build_dashboard_event_page(
        state_dir=root, session_date=day, limit=10
    )["total"] == 2

    (root / "state.json").write_text(
        json.dumps({"modes": modes, "enabled_markets": ["active"]})
    )
    for page_builder in (
        build_dashboard_signal_page,
        build_dashboard_position_page,
        build_dashboard_event_page,
    ):
        page = page_builder(state_dir=root, session_date=day, limit=10)
        assert page["total"] == 1
        assert [row["market"] for row in page["rows"]] == ["active"]


def test_event_cold_reader_preflights_disjoint_spans_before_opening_projections(tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_dashboard as dashboard

    cache = tmp_path / "cache"
    cache.mkdir()
    root = tmp_path / "state"
    root.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    day, later = "2026-08-13", "2026-08-14"
    (root / "state.json").write_text(json.dumps({"enabled_markets": ["model"]}))

    def event(date, clock):
        return {"session_date": date, "recorded_at": f"{date}T{clock}+08:00",
                "market": "model", "symbol": "2330", "quantity": 1000, "price": 100.0, "purpose": "entry"}

    def write(name, rows):
        (root / name).write_text("".join(json.dumps(row) + "\n" for row in rows))

    write("orders.jsonl", [event(day, "09:01:00"), event(later, "09:01:00"), event(day, "10:00:00")])
    write("fills.jsonl", [event(day, "09:01:00"), event(later, "09:01:00")])
    called = []
    original = dashboard._projected_ledger_session_frame

    def tracked(source, **kwargs):
        called.append((source.name, kwargs["session_date"]))
        return original(source, **kwargs)

    monkeypatch.setattr(dashboard, "_projected_ledger_session_frame", tracked)
    page = dashboard.build_dashboard_event_page(state_dir=root, start_date=day, end_date=later, limit=10)
    assert page["order_total"] == 3 and page["fill_total"] == 2
    assert called == [("fills.jsonl", day), ("fills.jsonl", later)]
    assert page["source_projection_complete"] == {"orders": False, "fills": True}


def test_event_vector_projection_does_not_hide_conflicting_duplicate_economics(tmp_path, monkeypatch):
    from stockagent.live import paper_mode_commit, tw_day_trade_dashboard as dashboard

    cache = tmp_path / "cache"
    cache.mkdir()
    root = tmp_path / "state"
    root.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    day = "2026-08-13"
    (root / "state.json").write_text(json.dumps({"enabled_markets": ["model"]}))
    row = {"session_date": day, "recorded_at": f"{day}T09:01:00+08:00", "order_id": "fixture",
           "market": "model", "symbol": "2330", "quantity": 1000, "price": 101.0, "purpose": "exit"}
    (root / "orders.jsonl").write_text(json.dumps(row) + "\n")
    (root / "fills.jsonl").write_text(json.dumps({**row, "order_id": "other"}) + "\n")
    approval = {**row, "price": 100.0, "_duplicate_clocks": [row["recorded_at"]]}
    monkeypatch.setattr(paper_mode_commit, "recognized_rows", lambda *a, **kw: {"orders.jsonl": {"fixture": approval}})
    with pytest.raises(ValueError, match="conflicting financial values"):
        dashboard.build_dashboard_event_page(state_dir=root, session_date=day, limit=10)


def test_event_session_projections_remove_recent_row_limit_without_stale_cache(
    tmp_path: Path, monkeypatch,
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache_dir))
    (state_dir / "state.json").write_text(
        json.dumps({"modes": {"mode_a": {"session_date": "2026-08-14"}}}),
        encoding="utf-8",
    )
    orders_path = state_dir / "orders.jsonl"
    rows = [
        {"session_date": "2026-08-13", "recorded_at": "2026-08-13T09:00:00+08:00", "market": "mode_a", "symbol": "2330", "purpose": "entry", "status": "filled", "price": 100.0, "quantity": 1000},
        {"session_date": "2026-08-13", "recorded_at": "2026-08-13T09:01:00+08:00", "market": "mode_a", "symbol": "2317", "purpose": "entry", "status": "filled", "price": 200.0, "quantity": 1000},
        {"session_date": "2026-08-13", "recorded_at": "2026-08-13T09:02:00+08:00", "market": "mode_b", "symbol": "2308", "purpose": "entry", "status": "filled", "price": 0.0, "quantity": 0},
        {"session_date": "2026-08-14", "recorded_at": "2026-08-14T09:00:00+08:00", "market": "mode_a", "symbol": "2454", "purpose": "entry", "status": "filled", "price": 300.0, "quantity": 1000},
        {"session_date": "2026-08-14", "recorded_at": "2026-08-14T09:00:00+08:00", "market": "mode_a", "symbol": "2454", "purpose": "entry", "status": "filled", "price": 300.0, "quantity": 1000, "requested_quantity": 2000},
    ]
    orders_path.write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )
    with monkeypatch.context() as patcher:
        patcher.delenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR")
        reference = build_dashboard_event_page(
            state_dir=state_dir,
            start_date="2026-08-13", end_date="2026-08-14",
            limit=10, maximum_scan_rows=100,
        )
    first = build_dashboard_event_page(
        state_dir=state_dir,
        start_date="2026-08-13", end_date="2026-08-14",
        limit=10, maximum_scan_rows=1,
    )
    assert first["total"] == 4
    assert first["source_rows_scanned"]["orders"] == 5
    assert first["source_projection_complete"]["orders"] is True
    assert first["scan_limit_reached"] is False
    assert first["rows"] == reference["rows"]
    assert first["order_total"] == reference["order_total"]
    assert first["source_rows_scanned"] == reference["source_rows_scanned"]
    for options in ({"offset": 1, "limit": 1}, {"mode": "mode_a", "limit": 2}):
        with monkeypatch.context() as patcher:
            patcher.delenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR")
            expected = build_dashboard_event_page(
                state_dir=state_dir,
                start_date="2026-08-13", end_date="2026-08-14",
                maximum_scan_rows=100, **options,
            )
        actual = build_dashboard_event_page(
            state_dir=state_dir,
            start_date="2026-08-13", end_date="2026-08-14",
            maximum_scan_rows=1, **options,
        )
        assert actual["rows"] == expected["rows"]
        assert actual["total"] == expected["total"]
    projection_root = dashboard_module._detail_session_projection_root(
        orders_path, dashboard_module._EVENT_PAGE_COLUMN_TYPES
    )
    assert projection_root is not None
    old_receipt = projection_root / "2026-08-13.json"
    old_receipt_bytes = old_receipt.read_bytes()

    dashboard_module._EVENT_PAGE_CACHE.clear()
    with monkeypatch.context() as patcher:
        patcher.setattr(
            dashboard_module, "_columnar_ledger_frame",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(
                AssertionError("unchanged sessions must reuse verified projections")
            ),
        )
        reused = build_dashboard_event_page(
            state_dir=state_dir,
            start_date="2026-08-13", end_date="2026-08-14",
            limit=10, maximum_scan_rows=1,
        )
    assert reused == first

    with orders_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "session_date": "2026-08-14",
            "recorded_at": "2026-08-14T09:01:00+08:00",
            "market": "mode_a", "symbol": "2303", "purpose": "entry",
            "status": "filled", "price": 50.0, "quantity": 1000,
        }) + "\n")
    updated = build_dashboard_event_page(
        state_dir=state_dir,
        start_date="2026-08-13", end_date="2026-08-14",
        limit=10, maximum_scan_rows=1,
    )
    assert updated["total"] == 5
    assert updated["scan_limit_reached"] is False
    assert old_receipt.read_bytes() == old_receipt_bytes

    (projection_root / "2026-08-14.parquet").write_bytes(b"corrupt")
    dashboard_module._EVENT_PAGE_CACHE.clear()
    repaired = build_dashboard_event_page(
        state_dir=state_dir,
        start_date="2026-08-13", end_date="2026-08-14",
        limit=10, maximum_scan_rows=1,
    )
    assert repaired["total"] == 5
    assert repaired["scan_limit_reached"] is False

    before = orders_path.stat()
    replacement = state_dir / "replacement.jsonl"
    replacement.write_bytes(orders_path.read_bytes().replace(b'"2303"', b'"3003"'))
    os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert replacement.stat().st_size == before.st_size
    os.replace(replacement, orders_path)
    dashboard_module._EVENT_PAGE_CACHE.clear()
    replaced = build_dashboard_event_page(
        state_dir=state_dir,
        start_date="2026-08-13", end_date="2026-08-14",
        limit=10, maximum_scan_rows=1,
    )
    assert replaced["total"] == 5
    assert "3003" in {row["symbol"] for row in replaced["rows"]}
    assert "2303" not in {row["symbol"] for row in replaced["rows"]}
