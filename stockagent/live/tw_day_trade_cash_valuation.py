"""Observe the actual paper cash ledger without starting an execution session."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime, time
import json
import logging
import math
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo


TAIPEI = ZoneInfo("Asia/Taipei")
CASH_WAITING_MARK = "observed_paper_cash_waiting_execution_v1"
CASH_MARK_CURSOR = "waiting_execution_cash_valuation_minute"
CASH_WAITING_QUALITY_BIT = 8
FIRST_MARK, LAST_MARK = time(9, 1), time(13, 30)
_RECENT_MARK_BYTES = 128 * 1024


def _finite_number(value: Any) -> bool:
    return type(value) in (int, float) and math.isfinite(value)


def _no_working_orders(value: Any) -> bool:
    if not isinstance(value, Mapping):
        return False
    for order in value.values():
        status = order.get("status") if isinstance(order, Mapping) else None
        if not isinstance(status, str) or not (
            status in {"filled", "cancelled", "canceled"}
            or status.startswith(("cancelled_", "canceled_"))
        ):
            return False
    return True


def _cash_only_anchor(mode: Mapping, day: date) -> tuple[str, float, float] | None:
    prior = mode.get("session_date")
    try:
        prior_date = date.fromisoformat(prior)
        settled = datetime.fromisoformat(mode["closing_auction_settled_at"])
    except (KeyError, TypeError, ValueError):
        return None
    if (prior_date >= day or settled.utcoffset() is None or settled.astimezone(TAIPEI).date() != prior_date
        or settled.astimezone(TAIPEI).time() < LAST_MARK or mode.get("execution_evidence_complete") is not True
        or mode.get("production_order_possible") is True
        or any(mode.get(key) for key in ("ledger_state_divergence", "entry_retry_pending_commit",
            "research_terminal_pending_commit", "pending_entry_shares", "pending_entry_source_count",
            "pending_reduction_shares", "unresolved_exit_count",
            "closing_auction_pending_count", "corporate_action_receivable_twd", "corporate_action_payable_twd"))
        or not all(_no_working_orders(mode.get(key, {})) for key in ("pending_entry_orders", "pending_reduction_orders"))):
        return None
    positions = mode.get("positions")
    if (not isinstance(positions, Mapping) or mode.get("open_position_count") != 0
        or any(not isinstance(p, Mapping) or type(p.get("signed_shares")) is not int
            or p["signed_shares"] != 0 for p in positions.values())):
        return None
    anchor = mode.get("terminal_curve_mark")
    equity = mode.get("total_equity_twd")
    realized = mode.get("cumulative_realized_net_pnl_twd")
    initial = mode.get("initial_capital_twd")
    carry = mode.get("cumulative_carry_cost_twd", 0)
    action = mode.get("cumulative_corporate_action_net_twd", 0)
    if (not isinstance(anchor, list) or len(anchor) != 7
        or not all(_finite_number(n) for n in (equity, realized, initial, carry, action))
        or initial <= 0 or mode.get("open_net_liquidation_pnl_twd") != 0
        or anchor != [prior, equity, realized, 0, 0, 0, mode["closing_auction_settled_at"]]
        or not math.isclose(equity, initial + realized + action - carry, abs_tol=1e-7, rel_tol=1e-12)):
        return None
    return prior, equity, realized


def _retained_cash_markets(path: Path, minute_key: str) -> set[str]:
    """Recover a just-written cash batch if the owner stopped before state commit."""
    from stockagent.live.paper_journal import managed, open_paper_journal_range

    try:
        size = path.stat().st_size
    except FileNotFoundError:
        if not managed(path):
            return set()
        raise
    offset = max(0, size - _RECENT_MARK_BYTES)
    with open_paper_journal_range(path, minimum_offset=max(0, offset - 1)) as stream:
        stream.seek(offset)
        raw = stream.read(size - offset)
    rows = raw.splitlines()
    # The first row may begin before this fixed window. The owner writes the
    # cash batch just before quote liability updates and its state commit.
    markets = set()
    for line in rows[1:] if offset else rows:
        try:
            row = json.loads(line)
        except (UnicodeError, ValueError):
            continue
        if (isinstance(row, dict) and row.get("minute") == minute_key
                and row.get("valuation_source") == CASH_WAITING_MARK
                and row.get("valuation_only") is True and row.get("simulation_only") is True
                and row.get("production_order_possible") is False and isinstance(row.get("market"), str)):
            markets.add(row["market"])
    return markets


def append_waiting_execution_cash_marks(engine, *, observed: datetime, verified_session: date) -> int:
    """Use the existing owner and commit group; never advance a mode or fill an order.

    Only the minute actually being observed is eligible. A restart can resume
    this minute, but present cash proves nothing about an unobserved earlier
    minute. Normal execution marks can supersede these rows, not vice versa.
    """
    if observed.utcoffset() is None:
        raise ValueError("cash valuation requires an aware session clock")
    now = observed.astimezone(TAIPEI)
    minute = now.replace(second=0, microsecond=0)
    if now.date() != verified_session or not FIRST_MARK <= minute.time() <= LAST_MARK:
        return 0
    state = engine.state
    key = minute.isoformat(timespec="minutes")
    if (state.get("simulation_only") is not True or state.get("production_order_possible") is not False
        or state.get(CASH_MARK_CURSOR) == key or type(state.get("state_revision")) is not int
        or state["state_revision"] <= 0):
        return 0
    enabled, modes = state.get("enabled_markets"), state.get("modes")
    if not isinstance(enabled, list) or not isinstance(modes, Mapping):
        return 0
    rows = []
    for market in dict.fromkeys(enabled):
        mode = modes.get(market)
        if not isinstance(mode, Mapping) or mode.get("market") != market:
            continue
        proof = _cash_only_anchor(mode, verified_session)
        if proof is None:
            continue
        prior, equity, realized = proof
        rows.append({
            "market": market, "session_date": verified_session.isoformat(), "minute": key,
            "recorded_at": now.isoformat(timespec="seconds"), "valuation_source": CASH_WAITING_MARK,
            "recorded_at_basis": "observed_live_cash_valuation",
            "valuation_executable": False, "valuation_stale": False, "valuation_only": True,
            "anchor_session_date": prior, "anchor_settled_at": mode["closing_auction_settled_at"],
            "anchor_state_revision": state["state_revision"], "simulation_only": True,
            "production_order_possible": False, "initial_capital_twd": mode["initial_capital_twd"],
            "total_equity_twd": equity, "cumulative_realized_net_pnl_twd": realized,
            "cumulative_carry_cost_twd": mode.get("cumulative_carry_cost_twd", 0),
            "cumulative_corporate_action_net_twd": mode.get("cumulative_corporate_action_net_twd", 0),
            "cumulative_nontrade_settlement_net_pnl_twd": mode.get("cumulative_nontrade_settlement_net_pnl_twd"),
            "open_net_liquidation_pnl_twd": 0, "open_position_count": 0,
            "stale_position_count": 0, "missing_price_position_count": 0,
        })
    if not rows:
        return 0
    if not getattr(engine, "_waiting_cash_journal_reconciled", False):
        try:
            previous = _retained_cash_markets(engine.marks_path, key)
        except (ValueError, OSError) as error:
            logging.getLogger(__name__).warning("Cash observation skipped; journal tail unavailable: %s",
                                               type(error).__name__)
            return 0
        rows = [row for row in rows if row["market"] not in previous]
        engine._waiting_cash_journal_reconciled = True
    # Use the native journal writer once. This is a live cash observation,
    # even if the previous economic session used provisional replay rules.
    from stockagent.live.tw_day_trade_simulation import _append_jsonl_many
    _append_jsonl_many(engine.marks_path, rows)
    # The owner persists this alongside the same journal generation when there
    # are marks; an empty cycle does not cause extra durable writes.
    state[CASH_MARK_CURSOR] = key
    return len(rows)
