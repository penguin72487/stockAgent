from copy import deepcopy
from datetime import date, datetime
import json

import pytest

from scripts.rebuild_tw_day_trade_minute_curves import missing_accepted_endpoints
from stockagent.live.public_dashboards import sanitize_tw_history
from stockagent.live.tw_day_trade_cash_valuation import (
    CASH_WAITING_MARK, CASH_WAITING_QUALITY_BIT, append_waiting_execution_cash_marks,
)
from stockagent.live.tw_day_trade_dashboard import build_dashboard_history_snapshot
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
from stockagent.live.paper_mode_snapshot import read_paper_state


DAY = date(2026, 11, 20)


def taipei(clock):
    return datetime.fromisoformat(f"{DAY}T{clock}+08:00")


@pytest.fixture
def cash_engine(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path)
    settled = "2026-11-19T13:30:05+08:00"
    engine.state["modes"] = {"valid": {
        "market": "valid", "session_date": "2026-11-19", "positions": {},
        "closing_auction_settled_at": settled, "execution_evidence_complete": True,
        "terminal_curve_mark": ["2026-11-19", 102.0, 2.0, 0.0, 0, 0, settled],
        "total_equity_twd": 102.0, "initial_capital_twd": 100.0,
        "cumulative_realized_net_pnl_twd": 2.0, "open_position_count": 0,
        "open_net_liquidation_pnl_twd": 0.0, "signal_id": "yesterday",
        "pending_entry_orders": {"1111": {"status": "cancelled_auction"}},
    }}
    engine.state["enabled_markets"] = ["valid"]
    engine._persist(taipei("08:30:02"))
    return engine


def test_cash_valuation_is_an_idempotently_committed_independent_record(cash_engine):
    engine = cash_engine
    original = deepcopy(engine.state["modes"])
    assert append_waiting_execution_cash_marks(engine, observed=taipei("08:59:00"), verified_session=DAY) == 0
    assert append_waiting_execution_cash_marks(engine, observed=taipei("09:01:02"),
                                                verified_session=date(2026, 11, 19)) == 0
    # A restart at 09:03 may observe 09:03, not invent 09:01 or 09:02.
    observed = taipei("09:03:02")
    assert append_waiting_execution_cash_marks(engine, observed=observed, verified_session=DAY) == 1
    engine._persist(observed)
    assert read_paper_state(engine.state_path)["modes"] == original
    reopened = TwDayTradeSimulationEngine(engine.state_dir)
    assert append_waiting_execution_cash_marks(reopened, observed=observed, verified_session=DAY) == 0
    assert append_waiting_execution_cash_marks(reopened, observed=taipei("13:31:00"), verified_session=DAY) == 0
    assert reopened.state["modes"]["valid"]["signal_id"] == original["valid"]["signal_id"]
    raw = [json.loads(line) for line in engine.marks_path.read_text().splitlines()]
    assert [(r["minute"], r["valuation_source"]) for r in raw] == [("2026-11-20T09:03+08:00", CASH_WAITING_MARK)]
    assert raw[0]["recorded_at"] == observed.isoformat()
    assert raw[0]["total_equity_twd"] == 102.0 and raw[0]["valuation_executable"] is False
    for path in (engine.fills_path, engine.orders_path, engine.signals_path):
        assert not path.exists() or not path.stat().st_size
    history = sanitize_tw_history(build_dashboard_history_snapshot(
        state_dir=engine.state_dir, range_key="all", start_date=str(DAY), end_date=str(DAY),
        resolution="1m", history_encoding="minute_columns_v2"))
    assert history["minute_series"][0]["quality_flags"] == [CASH_WAITING_QUALITY_BIT]
    assert history["minute_series"][0]["return_pct"] == [0.0]
    legacy = sanitize_tw_history(build_dashboard_history_snapshot(
        state_dir=engine.state_dir, range_key="all", start_date=str(DAY), end_date=str(DAY),
        resolution="1m", history_encoding="minute_columns_v1"))
    assert legacy["minute_series"][0]["points"][0][3] == CASH_WAITING_QUALITY_BIT


@pytest.mark.parametrize("unsafe", [
    {"positions": {"x": {"signed_shares": 1000}}}, {"positions": {"x": {"signed_shares": None}}},
    {"pending_entry_orders": {"x": {"status": "unverified"}}}, {"entry_retry_pending_commit": "pending"},
    {"execution_evidence_complete": False}, {"corporate_action_receivable_twd": 1.0},
    {"total_equity_twd": 99.0}, {"closing_auction_settled_at": "2026-11-19T13:20:03+08:00"},
    {"session_date": "2026-11-20"},
])
def test_unverified_cash_or_new_session_cannot_shadow_normal_execution(cash_engine, unsafe):
    cash_engine.state["modes"]["valid"].update(unsafe)
    assert append_waiting_execution_cash_marks(cash_engine, observed=taipei("09:01:00"), verified_session=DAY) == 0


def test_cash_value_is_batched_and_survives_crash_before_state_commit(cash_engine, monkeypatch):
    from stockagent.live import tw_day_trade_simulation as simulation

    engine = cash_engine
    engine.state["modes"]["valid"]["provisional_minute_source_coverage"] = True
    engine.state["modes"]["other"] = dict(engine.state["modes"]["valid"], market="other")
    engine.state["enabled_markets"] = ["valid", "other"]
    engine._persist(taipei("08:30:02"))
    native, calls = simulation._append_jsonl_many, []

    def append(path, rows):
        if path == engine.marks_path and rows:
            calls.append(len(rows))
        return native(path, rows)

    monkeypatch.setattr(simulation, "_append_jsonl_many", append)
    observed = taipei("09:01:03")
    assert append_waiting_execution_cash_marks(engine, observed=observed, verified_session=DAY) == 2
    reopened = TwDayTradeSimulationEngine(engine.state_dir)  # no state commit after the mark append
    assert append_waiting_execution_cash_marks(reopened, observed=observed, verified_session=DAY) == 0
    assert calls == [2]
    rows = [json.loads(line) for line in engine.marks_path.read_text().splitlines()]
    assert {row["market"] for row in rows} == {"valid", "other"}
    assert {row["recorded_at_basis"] for row in rows} == {"observed_live_cash_valuation"}


def test_cash_only_marks_cannot_satisfy_replay_endpoint_acceptance():
    rows = [{"session_date": str(DAY), "market": "valid", "minute": f"{DAY}T{clock}+08:00",
             "valuation_source": CASH_WAITING_MARK} for clock in ("09:01", "13:30")]
    assert missing_accepted_endpoints(rows, start=DAY, end=DAY) == [
        {"session_date": str(DAY), "market": "valid", "missing_clocks": ["09:01", "13:30"]}]
