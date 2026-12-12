#!/usr/bin/env python3
"""Repair source-blocked, never-filled paper sessions by scoped ledger append.

This is not a strategy switch or a directory promotion. Original journals remain
append-only, other markets retain their state, and canonical 09:01 minute replay
owns every new simulated fill. Prepare validates an isolated candidate first.
"""
from __future__ import annotations

import argparse
from collections import Counter
from copy import deepcopy
from dataclasses import asdict, replace
from datetime import date, datetime, time, timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import uuid
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import polars as pl

from scripts.rebuild_tw_day_trade_open_price_replay import (
    DEFAULT_MINUTE_DATA_ROOTS, DEFAULT_TPEX_DAILY_OHLCV_PATH,
    DEFAULT_TWSE_DAILY_OHLCV_PATH, _atomic_json, _canonicalize_signal_rows_for_replay,
    _close_quotes, _entry_quotes, _historical_minute_valuation_quotes,
    _latest_valid_signal, _load_price_limits, _load_retained_historical_entry_books,
    _materialize_exact_session_rules, _minute_bar_rows,
    _official_open_map, _replay_historical_intraday, _sha256,
)
from scripts.run_tw_day_trade_simulation import (
    _acquire_engine_lock, _mode_specs, _research_terminal_contexts_from_loaded,
    _rule_data_dir,
)
from stockagent.live.quote_provider import (
    fetch_shioaji_current_stock_minute_bars, load_local_stock_0901_vwaps,
)
from stockagent.live.day_trade_maintenance import control_lease
from stockagent.live.market_config import SIGNAL_UPDATE_ONCE
from stockagent.live.market_status import short_file_fingerprint
from stockagent.live.paper_journal import journal_write_transaction, open_paper_journal, rebind_cloned_journals
from stockagent.live.tw_day_trade_simulation import (
    DELAYED_AUCTION_PAPER_REPLAY_CONTRACT,
    ENTRY_FILL_POLICY_0901_MINUTE_PRICE, REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
    SIMULATION_SCHEMA_VERSION, TwDayTradeSimulationEngine, _append_jsonl_many,
    PUBLISHED_REVISION_MINUTE_REPLAY_CONTRACT, PUBLISHED_REVISION_LATE_OPEN_REPLAY_CONTRACT,
    load_live_eligibility, whole_lot_target_shares,
)
from stockagent.live.opening_signal_revision import (
    SIGNAL_UPDATE_PROGRESSIVE, revision_admission, revision_fields,
)
from stockagent.live.tw_day_trade_nontrade import (
    CONTRACT as NONTRADE_CONTRACT, apply_nontrade_observation, load_pinned_finmind_ticks,
)

TAIPEI = ZoneInfo("Asia/Taipei")
SERVICE = "stockagent-tw-day-trade-simulation.service"
CONTRACT = "never_filled_missing_open_append_only_minute_repair_v1"
ORIGINAL_SIGNAL_CONTRACT = "never_filled_original_signal_append_only_minute_repair_v2"
MISSING_SESSION_CONTRACT = "missing_completed_session_append_only_minute_repair_v1"
PUBLISHED_SESSION_CONTRACT_V1 = "missing_session_published_revisions_append_only_minute_repair_v1"
PUBLISHED_SESSION_CONTRACT = "missing_session_published_revisions_append_only_minute_repair_v2"
PUBLISHED_SESSION_CONTRACTS = frozenset({PUBLISHED_SESSION_CONTRACT_V1, PUBLISHED_SESSION_CONTRACT})
CURRENT_SESSION_PUBLISHED_CONTRACT = "current_source_blocked_published_revisions_append_only_minute_repair_v1"


class MissingReplayPriceLimits(RuntimeError):
    """Dated price-limit evidence is missing for exact whole-lot targets."""

    def __init__(self, day: date, symbols: set[str]):
        self.symbols = frozenset(symbols)
        super().__init__(f"{day}: executable target legal price limits missing: {sorted(symbols)}")


ECONOMIC_KEYS = (
    "initial_capital_twd", "cumulative_realized_net_pnl_twd",
    "cumulative_commission_rebate_accrued_twd", "total_equity_twd",
    "session_sizing_nav_twd", "session_date", "signal_id", "processed_signal_ids",
    "positions", "pending_entry_orders", "pending_reduction_orders",
    "cumulative_corporate_action_net_twd", "cumulative_carry_cost_twd",
    "cumulative_nontrade_settlement_net_pnl_twd", "nontrade_settlement_count",
    "nontrade_settlement_shares",
)
POSITION_ECONOMIC_KEYS = (
    "symbol", "side", "target_weight", "requested_shares",
    "filled_shares", "signed_shares", "entry_price", "closed_shares",
    "entry_fee_twd", "realized_gross_pnl_twd", "realized_exit_fee_twd",
    "realized_net_pnl_twd", "last_complete_net_pnl_twd", "total_net_pnl_twd",
    "last_mark_price", "exit_at", "exit_price",
    "take_profit_price", "stop_trigger_price", "entry_fill_policy",
    "nontrade_settlement",
)
REPLAY_SUMMARY_FIELDS = frozenset("""
    signal_id market execution_mode asof_date generated_at signal_started_at
    signal_ready_at artifact_published_at execution_pointer_written_at
    execution_pointer_observed_at checkpoint_fingerprint config_fingerprint
    feature_cutoff_date symbol_count target_risk summary_path weights_path
    positions_markdown_path day_trade_signal_update_policy
    day_trade_signal_update_policy_fingerprint opening_signal_revision
    day_trade_opening_reference_policy day_trade_opening_reference_policy_fingerprint
    opening_coverage_gate_basis opening_input_required_count opening_input_resolved_count
    opening_missing_symbols opening_model_inputs_ready opening_no_print_active_count
    opening_price_active_count opening_price_active_symbol_count opening_price_required_count
    opening_provisional_reference_active_count opening_source_complete
    live_session_open_feature_applied live_session_open_reference_applied
    opening_entry_clock_contract initial_opening_signal_id initial_opening_publication_proof
    entry_fill_contract entry_liquidity_assumption historical_minute_valuation
    replay_basis replay_open_evidence_contract replay_source simulation_only simulation_replay
    production_order_possible published_revision_replay provisional_minute_source_coverage
    opening_repair_of_signal_id original_weights_preserved counterfactual_signal_regeneration
    missed_opening_original_policy_fingerprint missed_opening_original_signal_revision
    missed_opening_original_signal_update_policy missed_opening_recovery
""".split())


def _compact_replay_summary(summary: dict) -> dict:
    # Full originals stay byte-pinned. The executor does not consume the MB-sized
    # diagnostics/panel inventories; do not retain 163 copies of them in RAM.
    return {key: value for key, value in summary.items() if key in REPLAY_SUMMARY_FIELDS}


def _published_replay_proof(plan: dict, version: dict, *, opening_entry_at: datetime) -> dict:
    """Retain the real publication clocks and version a late-root assumption."""
    first = plan["versions"][0]
    first_published = datetime.fromisoformat(first["publication_upper_bound"])
    if first_published.utcoffset() is None or opening_entry_at.utcoffset() is None:
        raise ValueError("published replay clocks must be timezone-aware")
    late_first = first_published >= opening_entry_at
    return {
        "contract": (PUBLISHED_REVISION_LATE_OPEN_REPLAY_CONTRACT if late_first
                     else PUBLISHED_REVISION_MINUTE_REPLAY_CONTRACT),
        "plan_sha256": plan["plan_sha256"], "source_signal_id": version["signal_id"],
        "publication_upper_bound": version["publication_upper_bound"],
        "original_revision": version["opening_signal_revision"],
        **({"first_entry_is_counterfactual": True,
            "first_source_signal_id": first["signal_id"],
            "first_publication_upper_bound": first["publication_upper_bound"]} if late_first else {}),
    }


def _object(path: Path) -> dict:
    from stockagent.live.paper_mode_snapshot import read_paper_state
    value = read_paper_state(path)
    if not isinstance(value, dict):
        raise ValueError(f"expected JSON object: {path}")
    return value


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                    ensure_ascii=False).encode()).hexdigest()


def _spec_digest(spec) -> str:
    return _digest(json.dumps(asdict(spec), sort_keys=True, default=str))


def _anchor(mode: dict) -> dict:
    return {key: deepcopy(mode.get(key)) for key in ECONOMIC_KEYS}


def _outcome(mode: dict) -> dict:
    # Order/commit IDs are new audit identities on each real append. Compare
    # economic quantities/prices instead of requiring a reused candidate ID.
    result = {key: mode.get(key) for key in ECONOMIC_KEYS
              if key not in {"positions", "pending_entry_orders", "pending_reduction_orders"}}
    result["positions"] = {key: {name: value.get(name) for name in POSITION_ECONOMIC_KEYS}
                           for key, value in mode.get("positions", {}).items()}
    for name in ("pending_entry_orders", "pending_reduction_orders"):
        result[name] = {key: {field: value.get(field) for field in
                       ("symbol", "side", "requested_shares", "remaining_shares", "status")}
                       for key,value in (mode.get(name) or {}).items()}
    return deepcopy(result)


def _inventory_anchor(mode: dict) -> dict:
    """Prove a mark-only bridge has no unseen entry, exit or cash change."""
    keys = ("initial_capital_twd", "cumulative_realized_net_pnl_twd",
            "cumulative_commission_rebate_accrued_twd", "cumulative_carry_cost_twd",
            "cumulative_corporate_action_net_twd", "session_date", "signal_id")
    result = {key: mode.get(key) for key in keys}
    fields = set(POSITION_ECONOMIC_KEYS) - {"last_complete_net_pnl_twd", "total_net_pnl_twd", "last_mark_price"}
    result["positions"] = {key: {field: value.get(field) for field in fields}
                           for key, value in mode.get("positions", {}).items()}
    return result


def _write_private_paper_seed(root: Path, market: str, mode: dict) -> None:
    # A scoped replay starts from a deliberately reduced private state. Carry
    # the same explicit capability boundary as the native durable receipt.
    # Never let a missing/unknown capability be interpreted as paper-only by
    # the downstream verifier.
    _atomic_json(root / "state.json", {
        "schema_version": SIMULATION_SCHEMA_VERSION,
        "simulation_only": True,
        "production_order_possible": False,
        "modes": {market: deepcopy(mode)},
        "enabled_markets": [market],
    })


def continue_reconciled_inventory(engine, *, proofs: list[dict], day: date, bars: dict,
                                  source_proof: dict, official_prices: dict,
                                  recorded_at: datetime, research_source_context: dict | None = None) -> dict:
    """Private completed-session continuation; never recreate an earlier fill.

    Caller owns source pins, capacity/engine leases and atomic cutover. Cancel
    pending additions explicitly, never retroactively trade them. Only full
    minutes strictly after the retained state observation may be consumed.
    """
    from stockagent.live.paper_signal_commit_recovery import reconcile_verified_no_execution
    from stockagent.live.tw_day_trade_simulation import HISTORICAL_BRACKET_FULL_CROSS_CONTRACT

    if (recorded_at.tzinfo is None or recorded_at < datetime.combine(day, time(13, 35), tzinfo=TAIPEI)
            or engine.state.get("simulation_only") is not True
            or engine.state.get("production_order_possible") is not False):
        raise ValueError("continuation requires an isolated completed paper session")
    markets = [proof["market"] for proof in proofs]
    if not markets or len(markets) != len(set(markets)):
        raise ValueError("invalid continuation market scope")
    originals = {key: deepcopy(engine.state["modes"][key]) for key in markets}
    starts = {}
    for proof in proofs:
        reconcile_verified_no_execution(engine, proof, recorded_at=recorded_at)
        mode = engine.state["modes"][proof["market"]]
        cutoff = datetime.fromisoformat(mode["last_mark_at"])
        if cutoff.tzinfo is None or cutoff.date() != day or cutoff.time() >= time(13, 30):
            raise ValueError("invalid retained inventory observation boundary")
        starts[proof["market"]] = cutoff
        context = {"contract": "post_interruption_retained_inventory_minute_replay_v1",
            "session_date": str(day), "completed_after": cutoff.isoformat(),
            "reconstructed_at": recorded_at.isoformat(), "original_entries_unchanged": True,
            "original_signal_id": mode["signal_id"], "source_proof_sha256": _digest(source_proof),
            "simulation_only": True, "broker_orders": False,
            "scope": "retained_inventory_reductions_only_not_missing_signal_reconstruction"}
        for kind in ("pending_entry_orders", "pending_reduction_orders"):
            for order in (mode.get(kind) or {}).values():
                if order.get("status") == "working":
                    order.update(status="cancelled_offline_inventory_recovery", cancelled_at=recorded_at.isoformat())
        mode.update(historical_execution_continuation=context, historical_minute_valuation=True,
            simulation_replay=True, replay_basis=context["scope"],
            historical_bracket_cross_assumption=HISTORICAL_BRACKET_FULL_CROSS_CONTRACT,
            pending_entry_shares=0)
        engine._event("retained_inventory_replay_started", recorded_at=recorded_at,
                      market=proof["market"], session_date=str(day), continuation=context)
    def terminal_quotes():
        return {symbol: {"session_close_evidence": {"session_date": str(day), "symbol": symbol,
                "price": row["price"], "source": row["source"], "source_sha256": row["source_sha256"],
                "source_path": row["source_path"], "price_basis": row["price_basis"]}}
                for symbol, row in official_prices.items() if row.get("price") is not None}
    _replay_historical_intraday(engine, markets=markets, bars=bars, trading_date=day,
        start_after_by_market=starts, terminal_close_quote_provider=terminal_quotes,
        research_source_context=research_source_context)
    outcomes = {}
    for key in markets:
        mode, original = engine.state["modes"][key], originals[key]
        if set(mode["positions"]) != set(original["positions"]):
            raise RuntimeError("inventory continuation created or removed an acquisition cohort")
        for pid, position in mode["positions"].items():
            for field in ("signal_id", "target_weight", "entry_at", "entry_price", "filled_shares", "entry_fee_twd"):
                if position.get(field) != original["positions"][pid].get(field):
                    raise RuntimeError(f"continuation changed an original acquisition: {key}/{pid}/{field}")
            if original["positions"][pid].get("signed_shares"):
                position["historical_execution_continuation"] = mode["historical_execution_continuation"]
        engine._archive_mode_positions(mode, archived_at=recorded_at)
        outcomes[key] = {"remaining_positions": sum(bool(p.get("signed_shares")) for p in mode["positions"].values()),
                         "total_equity_twd": mode.get("total_equity_twd"),
                         "cumulative_realized_net_pnl_twd": mode.get("cumulative_realized_net_pnl_twd")}
    engine._persist(recorded_at)
    return {"contract": "post_interruption_retained_inventory_minute_replay_v1", "modes": outcomes,
            "all_flat": all(item["remaining_positions"] == 0 for item in outcomes.values()),
            "original_entries_unchanged": True, "source_proof": source_proof}


def verify_inventory_continuation(*, before: dict, after: dict, fills: list[dict],
                                  bars: dict, official_prices: dict, day: date) -> dict:
    """Independent quantity, price, fee and NAV proof for retained inventory."""
    from collections import defaultdict
    from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT, HISTORICAL_BRACKET_FULL_CROSS_CONTRACT
    grouped = defaultdict(list)
    orders = set()
    for fill in fills:
        key = (fill.get("market"), fill.get("position_id"))
        old = before["modes"].get(key[0], {}).get("positions", {}).get(key[1])
        if not old or not old.get("signed_shares") or fill.get("session_date") != str(day):
            raise ValueError("continuation has an extra or out-of-session disposal")
        if fill.get("purpose") == "entry" or fill.get("simulation_only") is not True or fill.get("broker_fill") is not False:
            raise ValueError("continuation must contain labelled paper disposals only")
        quantity, price = fill.get("quantity"), float(fill["price"])
        if type(quantity) is not int or quantity <= 0 or not math.isfinite(price) or price <= 0:
            raise ValueError("invalid continuation quantity or price")
        if fill["order_id"] in orders:
            raise ValueError("duplicate continuation order identity")
        orders.add(fill["order_id"])
        effective = datetime.fromisoformat(fill["fill_at"])
        context = fill.get("historical_execution_continuation") or {}
        recorded = datetime.fromisoformat(fill["recorded_at"])
        reconstructed = datetime.fromisoformat(context["reconstructed_at"])
        # Existing canonical rows declare whole seconds. Treat that as an
        # interval, never invent fractional precision or backdate a price.
        recording_matches = recorded >= reconstructed or (
            "." not in fill["recorded_at"].split("T", 1)[1]
            and recorded <= reconstructed < recorded + timedelta(seconds=1))
        if (effective.date() != day or effective <= datetime.fromisoformat(before["modes"][key[0]]["last_mark_at"])
                or effective != datetime.fromisoformat(fill["effective_at"])
                or not recording_matches):
            raise ValueError("continuation confuses retained, effective or reconstruction clocks")
        if not float(old["lower_limit"]) <= price <= float(old["upper_limit"]):
            raise ValueError("continuation execution violates original legal price bands")
        bar = bars.get(old["symbol"], {}).get(effective.isoformat(timespec="minutes"))
        contract = fill.get("fill_contract")
        if contract == TERMINAL_CLOSE_UNLIMITED_CONTRACT:
            if (effective.time() != time(13, 30) or before["modes"][key[0]].get("terminal_close_contract") != contract
                    or price != official_prices.get(old["symbol"], {}).get("price")):
                raise ValueError("terminal close differs from the original contract or official source")
        elif not bar or not float(bar["low"]) <= price <= float(bar["high"]):
            raise ValueError("continuation execution has no matching observed minute range")
        if contract == HISTORICAL_BRACKET_FULL_CROSS_CONTRACT:
            evidence = fill["bracket_cross_evidence"]
            side, kind = old["side"], evidence["bracket"]
            stop_cross = (float(bar["low"]) < float(old["stop_trigger_price"]) if side == "long"
                          else float(bar["high"]) > float(old["stop_trigger_price"]))
            profit_cross = (float(bar["high"]) > float(old["take_profit_price"]) if side == "long"
                            else float(bar["low"]) < float(old["take_profit_price"]))
            if not (stop_cross if kind == "stop_loss" else profit_cross and not stop_cross):
                raise ValueError("historical full-exit assumption lacks its strict cross")
        direction = 1 if old["side"] == "long" else -1
        prefix = "cash_" if old.get("margin_carry_contract") else ""
        rate = float(old[prefix + ("sell_fee_rate" if direction > 0 else "buy_fee_rate")])
        gross_fee = quantity * price * rate
        rebate = quantity * price * float(old.get("commission_rebate_rate") or 0)
        gross_pnl = direction * quantity * (price - float(old.get("inventory_basis_price", old["entry_price"])))
        allocated = float(old["remaining_entry_fee_twd"]) * quantity / abs(int(old["signed_shares"]))
        research = float(((fill.get("research_close_expense") or {}).get("cost") or {}).get("amount_twd") or 0)
        expected = {"gross_fee_and_tax_twd":gross_fee, "commission_rebate_accrued_twd":rebate,
                    "fee_and_tax_twd":gross_fee-rebate, "gross_pnl_twd":gross_pnl,
                    "entry_fee_allocated_twd":allocated, "net_pnl_twd":gross_pnl-allocated-gross_fee+rebate-research}
        if any(not math.isclose(float(fill[k]),v,abs_tol=1e-6,rel_tol=1e-12) for k,v in expected.items()):
            raise ValueError("independent continuation fee/PnL formula differs")
        grouped[key].append(fill)
    result = {}
    for market, original in before["modes"].items():
        mode = after["modes"][market]
        if set(mode["positions"]) != set(original["positions"]):
            raise ValueError("continuation changed acquisition cohort identities")
        for pid, old in original["positions"].items():
            current = mode["positions"][pid]
            if sum(f["quantity"] for f in grouped[(market,pid)]) != abs(int(old.get("signed_shares") or 0)) or current.get("signed_shares"):
                raise ValueError("continuation did not exactly dispose the retained inventory")
            for key in ("entry_at","entry_price","entry_fee_twd","filled_shares","signal_id","target_weight"):
                if current.get(key) != old.get(key):
                    raise ValueError("continuation changed an original acquisition")
        delta = math.fsum(f["net_pnl_twd"] for (key,_),rows in grouped.items() if key==market for f in rows)
        if not math.isclose(float(mode["cumulative_realized_net_pnl_twd"]),float(original["cumulative_realized_net_pnl_twd"])+delta,
                            rel_tol=1e-12,abs_tol=1e-6):
            raise ValueError("continuation cumulative PnL differs from appended disposals")
        expected_nav = (float(mode["initial_capital_twd"])+float(mode["cumulative_realized_net_pnl_twd"])
                        +float(mode.get("cumulative_corporate_action_net_twd") or 0)-float(mode.get("cumulative_carry_cost_twd") or 0))
        if not math.isclose(float(mode["total_equity_twd"]),expected_nav,rel_tol=1e-12,abs_tol=1e-6):
            raise ValueError("continuation cash NAV is inconsistent")
        result[market] = {"disposed_positions":sum(bool(p.get("signed_shares")) for p in original["positions"].values()),
                          "added_exit_net_pnl_twd":delta,"final_equity_twd":mode["total_equity_twd"],"remaining_positions":0}
    return {"contract":"independent_retained_inventory_continuation_audit_v1", "markets":result,
            "verified_exit_rows":len(fills),"original_entries_unchanged":True,"broker_orders":False}


def _handoff_gap_minutes(path: Path, manifest: dict) -> list[datetime]:
    cutoff = datetime.fromisoformat(manifest["current_capture"]["completed_through"])
    applied = datetime.fromisoformat(manifest["applied_at"])
    first_live = None
    with open_paper_journal(path) as handle:
        handle.seek(manifest["journal_prefix_bytes"]["marks.jsonl"])
        for line in handle:
            if not line.endswith(b"\n"):
                break
            row = json.loads(line)
            if row.get("market") != manifest["market"] or row.get("session_date") != cutoff.date().isoformat():
                continue
            recorded = datetime.fromisoformat(row["recorded_at"])
            if recorded >= applied:
                first_live = datetime.fromisoformat(row["minute"])
                break
    if first_live is None:
        raise RuntimeError("no resumed live mark yet; wait for the canonical service")
    return [cutoff + timedelta(minutes=offset) for offset in
            range(1, int((first_live-cutoff).total_seconds()//60))]


def _require_empty_target(mode: dict, *, preserve_original_signal: bool = False) -> None:
    # Even closed position history is disallowed: this path must never become
    # an implicit same-day repeated-entry or fill-replacement mechanism.
    if mode.get("positions") or mode.get("ledger_state_divergence"):
        raise RuntimeError("repair target has position history or ledger divergence")
    requested = int(mode.get("entry_requested_shares") or 0)
    if int(mode.get("entry_filled_shares") or 0) or (requested and not preserve_original_signal):
        raise RuntimeError("repair target already requested/filled inventory")
    if mode.get("pending_entry_orders") or mode.get("pending_reduction_orders"):
        raise RuntimeError("repair target has pending orders")
    if mode.get("engine_status") != "flat_no_executable_signal":
        raise RuntimeError("only source-blocked consumed no-order sessions are repairable")
    if preserve_original_signal:
        reasons = mode.get("signal_reason_counts") or {}
        if not (
            requested > 0 and int(mode.get("entry_unfilled_shares") or 0) == requested
            and mode.get("simulation_replay") is True
            and mode.get("counterfactual_open_replay") is True
            and mode.get("entry_fill_contract") == REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE
            and int(reasons.get("quote_not_after_signal") or 0) > 0
            and not (set(reasons) - {"quote_not_after_signal", "below_one_board_lot", "zero_target_weight"})
        ):
            raise RuntimeError("original-signal repair requires a never-filled minute-replay clock failure")


def _require_current_source_blocked_target(mode: dict, day: date) -> None:
    """Admit only a consumed, never-ordered session blocked by missing rules."""
    if str(mode.get("session_date") or "") != str(day) or not mode.get("entry_completed_at"):
        raise RuntimeError("current-session repair requires the consumed signal of the target session")
    if (mode.get("positions") or mode.get("pending_entry_orders") or mode.get("pending_reduction_orders")
            or mode.get("ledger_state_divergence") or mode.get("entry_retry_pending_commit")
            or int(mode.get("entry_requested_shares") or 0)
            or int(mode.get("entry_filled_shares") or 0)
            or int(mode.get("entry_fill_count") or 0)
            or int(mode.get("open_position_count") or 0)
            or int(mode.get("pending_entry_shares") or 0)
            or int(mode.get("pending_reduction_shares") or 0)):
        raise RuntimeError("current-session repair requires no positions, orders or fills")
    reasons = mode.get("signal_reason_counts") or {}
    if (not isinstance(reasons, dict) or int(reasons.get("exact_session_eligibility_missing") or 0) <= 0
            or set(reasons) - {"exact_session_eligibility_missing", "zero_target_weight", "below_one_board_lot"}):
        raise RuntimeError("current-session repair requires an exact-session rule source block")


def _has_live_fill(state_dir: Path, market: str, session: str) -> bool:
    # The dashboard's verified session-span index is already maintained for
    # this append-only journal. A full 2026 history scan merely to prove one
    # date empty needlessly contends with the live paper owner. Keep exact
    # journal-head/generation fences and never treat an index error as no fill.
    from stockagent.live.tw_day_trade_dashboard import _tail_for_session
    from stockagent.live.paper_journal import managed as managed_journal
    from stockagent.service_layout import service_path

    path = state_dir / "fills.jsonl"
    if not path.is_file():
        if managed_journal(path):
            raise RuntimeError("managed fills projection is missing")
        return False
    key = "STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR"
    previous = os.environ.get(key)
    canonical = service_path("tw_day_trade_simulation")
    if previous is None and state_dir.resolve() == canonical.resolve():
        cache = service_path("tw_day_trade_dashboard_indexes", area="cache")
        if cache.is_dir():
            os.environ[key] = str(cache)
    try:
        rows = _tail_for_session(path, None, session)
    finally:
        if previous is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = previous
    return any(str(row.get("market") or "") == market
               and int(row.get("quantity") or 0) > 0 for row in rows)


class _ScopedRepairEngine(TwDayTradeSimulationEngine):
    """Keep the native paper economics; bound only the no-prior-fill guard."""

    def _session_has_fill(self, market: str, session_date: str) -> bool:
        return _has_live_fill(self.state_dir, market, session_date)


def _manual_terminal_settlement(mode: dict, day: date, observed_at: datetime | None):
    """Validate an explicitly authorized paper adjustment, not an auction fill.

    The immutable completion events are checked by the caller together with
    the original cancellation events. Never manufacture closing_auction clocks.
    """
    value = mode.get("manual_close_settlement")
    if not isinstance(value, dict) or observed_at is None or observed_at.utcoffset() is None:
        raise ValueError("manual settlement needs a current aware observation")
    contract = value.get("contract")
    if contract not in ("user_authorized_official_close_paper_settlement_v1",
                        "retained_prior_session_research_paper_close_v1"):
        raise ValueError("unsupported manual settlement evidence contract")
    prior = date.fromisoformat(str(mode["session_date"]))
    settled = datetime.fromisoformat(str(value["recorded_at"]))
    if (prior >= day or value.get("session_date") != prior.isoformat()
            or settled.utcoffset() is None or settled > observed_at
            or settled < datetime.combine(prior, time(13, 30), TAIPEI)
            or value.get("broker_fill") is not False
            or type(value.get("remaining_count")) is not int or value["remaining_count"] != 0
            or type(value.get("settled_count")) is not int or value["settled_count"] <= 0):
        raise ValueError("invalid manual settlement identity or clocks")
    operations = value.get("operations")
    if not isinstance(operations, list) or not operations:
        raise ValueError("manual settlement has no operations")
    expected = {}
    for op in operations:
        stamp = datetime.fromisoformat(str(op["recorded_at"]))
        identity = op.get("operation_id")
        if (not isinstance(identity, str) or not identity or identity in expected
                or op.get("contract") != contract or op.get("broker_fill") is not False
                or op.get("session_date") != prior.isoformat()
                or type(op.get("settled_count")) is not int or op["settled_count"] <= 0
                or stamp.utcoffset() is None or stamp > settled
                or stamp < datetime.combine(prior, time(13, 30), TAIPEI)):
            raise ValueError("invalid manual settlement operation")
        expected[identity] = op
    if (sum(op["settled_count"] for op in expected.values()) != value["settled_count"]
            or max(datetime.fromisoformat(op["recorded_at"]) for op in expected.values()) != settled):
        raise ValueError("manual settlement operation totals differ")
    return prior, settled, expected


def _previous_terminal_orders_proven(
    mode: dict, day: date, events_path: Path | None, *,
    completed_same_day_at: datetime | None = None,
    terminal_entry_validator=None,
    promoted_replay_state_dir: Path | None = None,
    allow_after_close_reload: bool = False,
) -> bool:
    """Admit retained, independently evidenced terminal orders.

    The engine retains cancelled quantities and zero-change inventory targets
    for audit.  Their presence is not proof of an active order, but neither is
    a status string alone proof that the prior session was safely settled.
    Same-day proof is opt-in and requires an actual observation after the
    recorded close; missing-session append keeps the strictly-prior default.
    """
    if promoted_replay_state_dir is not None and completed_same_day_at is not None:
        from stockagent.live import day_trade_addition
        promoted_completed_replay_orders_proof = getattr(
            day_trade_addition, "promoted_completed_replay_orders_proof", None)
        if promoted_completed_replay_orders_proof is not None and promoted_completed_replay_orders_proof(
                promoted_replay_state_dir, mode, now=completed_same_day_at,
                **({"allow_after_close_reload": True} if allow_after_close_reload else {})) is not None:
            return True
    manual_operations = {}
    try:
        if not mode.get("closing_auction_settled_at"):
            prior, settled, manual_operations = _manual_terminal_settlement(mode, day, completed_same_day_at)
        else:
            prior = date.fromisoformat(str(mode["session_date"]))
            settled = datetime.fromisoformat(str(mode["closing_auction_settled_at"]))
        if (prior > day or settled.utcoffset() is None
                or (not manual_operations and (settled.astimezone(TAIPEI).date() != prior
                    or settled.astimezone(TAIPEI).time().replace(tzinfo=None) < time(13, 30)))):
            return False
        if prior == day:
            if (completed_same_day_at is None or completed_same_day_at.utcoffset() is None
                    or completed_same_day_at.astimezone(TAIPEI).date() != prior
                    or settled > completed_same_day_at
                    or mode.get("engine_status") != "session_flat_after_exit"):
                return False
        elif completed_same_day_at is not None and (completed_same_day_at.utcoffset() is None
                                                     or settled > completed_same_day_at):
            return False
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
    prior_configuration_block = (mode.get("engine_status") == "blocked_mode_configuration"
                                 and prior < day)
    if (mode.get("execution_evidence_complete") is not True
            or (not prior_configuration_block and mode.get("engine_status") not in {
                "waiting_signal", "waiting_09_00_signal", "session_flat_after_exit",
                # After today's close the engine labels a flat, older session
                # session_complete. This is only a presentation state: the
                # independent settlement, order and event proofs below remain
                # mandatory before any missing-session append.
                "session_complete", "waiting_trading_day",
            })
            or any(type(mode.get(key)) is not int or mode[key] != 0 for key in (
                "pending_entry_shares", "pending_entry_source_count", "pending_reduction_shares",
                "closing_auction_pending_count", "unresolved_exit_count"))):
        return False
    positions = mode.get("positions")
    consumed = mode.get("processed_signal_ids")
    signal_id, market = mode.get("signal_id"), mode.get("market")
    if (not isinstance(positions, dict) or any(not isinstance(p, dict)
            or type(p.get("signed_shares")) is not int or p["signed_shares"] != 0
            for p in positions.values()) or not isinstance(consumed, list)
            or not all(isinstance(s, str) for s in consumed)
            or not isinstance(signal_id, str) or signal_id not in consumed
            or not isinstance(market, str) or not market):
        return False

    required = Counter()
    for field in ("pending_entry_orders", "pending_reduction_orders"):
        orders = mode.get(field)
        if not isinstance(orders, dict):
            return False
        for symbol, order in orders.items():
            if not isinstance(symbol, str) or not symbol or not isinstance(order, dict):
                return False
            status, remaining = order.get("status"), order.get("remaining_shares")
            if type(remaining) is not int or remaining < 0:
                return False
            if status == "filled" and remaining == 0:
                if field == "pending_entry_orders" and order.get("sizing_pending") is False:
                    continue
                if field == "pending_reduction_orders":
                    reductions = mode.get("signal_reductions")
                    progress = reductions.get(symbol) if isinstance(reductions, dict) else None
                    requested = order.get("requested_shares")
                    sequence = order.get("sequence")
                    try:
                        signal_at = datetime.fromisoformat(str(order.get("signal_at")))
                        if (isinstance(progress, dict) and type(requested) is int and requested > 0
                                and type(sequence) is int and sequence > 0
                                and type(progress.get("requested_shares")) is int
                                and type(progress.get("filled_shares")) is int
                                and progress["requested_shares"] == requested
                                and progress["filled_shares"] == requested
                                and signal_at.utcoffset() is not None
                                and signal_at.astimezone(TAIPEI).date() == prior
                                and signal_at.astimezone(TAIPEI).time().replace(tzinfo=None) < time(13, 20)
                                and str(order.get("signal_at")) == str(mode.get("signal_at"))):
                            continue
                    except (TypeError, ValueError, OverflowError):
                        pass
                return False
            if field == "pending_entry_orders":
                position = order.get("position")
                if (not isinstance(position, dict) or position.get("symbol") != symbol
                        or position.get("market") != market or position.get("session_date") != prior.isoformat()
                        or not isinstance(position.get("signal_id"), str)
                        or position["signal_id"] not in consumed
                        or type(order.get("sizing_pending")) is not bool):
                    return False
                if position["signal_id"] != signal_id:
                    try:
                        order_signal_at = datetime.fromisoformat(str(position["signal_at"]))
                        if order_signal_at.utcoffset() is None:
                            return False
                        local = order_signal_at.astimezone(TAIPEI)
                        if local.date() != prior or local.time().replace(tzinfo=None) >= time(13, 20):
                            return False
                    except (KeyError, TypeError, ValueError, OverflowError):
                        return False
                if status == "inventory_target_retained":
                    if remaining != 0 or order["sizing_pending"] or position.get("requested_shares") != 0:
                        return False
                    continue
                if status == "cancelled_entry_price_guard":
                    if (terminal_entry_validator is None or completed_same_day_at is None
                            or not terminal_entry_validator(order, mode, now=completed_same_day_at)):
                        return False
                    continue
                if (status != "cancelled_exit_priority" or (order["sizing_pending"]
                        and (remaining != 0 or position.get("requested_shares") != 0))):
                    return False
                # A later, already consumed after-close signal may replace the
                # mode's current signal ID. The retained order still belongs
                # to its own intraday signal, not that later publication.
                required[(position["signal_id"], "entry", symbol, remaining)] += 1
            else:
                try:
                    signal_at = datetime.fromisoformat(str(order["signal_at"]))
                    requested = order["requested_shares"]
                    if (status != "cancelled_exit_priority" or signal_at.utcoffset() is None
                            or signal_at.astimezone(TAIPEI).date() != prior
                            or signal_at.astimezone(TAIPEI).time().replace(tzinfo=None) >= time(13, 20)
                            or str(order["signal_at"]) != str(mode.get("signal_at"))
                            or type(requested) is not int or requested < remaining):
                        return False
                except (KeyError, TypeError, ValueError, OverflowError):
                    return False
                # The canonical cancellation event records reduction quantities,
                # but not their symbols; the immutable state retains the latter.
                # Reduction rows do not retain a signal ID; keep the stricter
                # current-signal binding rather than inferring an older one.
                required[(signal_id, "reduction", "", remaining)] += 1
    if not required and not manual_operations:
        return True
    if events_path is None:
        return False
    observed = Counter()
    manual_observed = set()
    try:
        with open_paper_journal(events_path) as handle:
            for line in handle:
                if not line.endswith(b"\n"):
                    continue
                row = json.loads(line)
                if row.get("event") == "manual_paper_close_settlement_completed":
                    op = manual_operations.get(row.get("operation_id"))
                    if op is not None:
                        stamp = datetime.fromisoformat(str(row.get("recorded_at")))
                        # Engine events canonically serialize at second precision;
                        # state preserves the original microseconds.
                        expected_stamp = datetime.fromisoformat(op["recorded_at"]).replace(microsecond=0)
                        if (stamp == expected_stamp and stamp.utcoffset() is not None
                                and row.get("contract") == op["contract"]
                                and row.get("session_date") == prior.isoformat()
                                and row.get("simulation_only") is True
                                and row.get("production_order_possible") is False
                                and type(row.get("remaining_count")) is int and row["remaining_count"] == 0
                                and type(row.get("settled_count")) is int
                                and row["settled_count"] >= op["settled_count"]):
                            manual_observed.add(row["operation_id"])
                    continue
                if (row.get("event") != "signal_revision_exit_priority" or row.get("market") != market
                        or row.get("signal_id") not in consumed):
                    continue
                stamp = datetime.fromisoformat(str(row.get("recorded_at")))
                if (stamp.utcoffset() is None or stamp.astimezone(TAIPEI).date() != prior
                        or stamp.astimezone(TAIPEI).time().replace(tzinfo=None) < time(13, 20)
                        or stamp > settled or not isinstance(row.get("cancelled"), list)):
                    continue
                for item in row["cancelled"]:
                    if (isinstance(item, dict) and item.get("kind") in {"entry", "reduction"}
                            and type(item.get("shares")) is int and item["shares"] >= 0):
                        symbol = item.get("symbol", "") if item["kind"] == "entry" else ""
                        observed[(row["signal_id"], item["kind"], symbol, item["shares"])] += 1
    except (OSError, TypeError, ValueError, json.JSONDecodeError, AttributeError):
        return False
    return (manual_observed == set(manual_operations)
            and all(observed[key] >= count for key, count in required.items()))


def _require_evidenced_cutover_orders(
    state: dict, events_path: Path, *, now: datetime, terminal_entry_validator,
    promoted_replay_state_dir: Path | None = None,
) -> None:
    """Do not admit retained order labels without same-owner settlement proof."""
    if not isinstance(state, dict) or not isinstance(state.get("modes"), dict):
        raise ValueError("invalid cutover mode state")
    if now.utcoffset() is None:
        raise ValueError("cutover observation clock must have a timezone")
    for market, mode in state["modes"].items():
        if not isinstance(mode, dict):
            raise ValueError(f"invalid cutover mode: {market}")
        groups = (mode.get("pending_entry_orders", {}), mode.get("pending_reduction_orders", {}))
        if not all(isinstance(group, dict) for group in groups):
            raise ValueError(f"invalid cutover orders: {market}")
        if not any(groups):
            continue
        if (mode.get("market") != market or not _previous_terminal_orders_proven(
                mode, now.astimezone(TAIPEI).date(), events_path,
                completed_same_day_at=now, terminal_entry_validator=terminal_entry_validator,
                promoted_replay_state_dir=promoted_replay_state_dir)):
            raise ValueError(f"unproven terminal paper orders: {market}")


def _completed_prior_replay_proof(
    mode: dict, day: date, events_path: Path | None, *, observed: datetime,
) -> dict | None:
    """Reuse the exact promoted account/close proof for a private historical append.

    A provisional prior replay can be flat and terminal without complete market
    evidence. Its hash-pinned close proves only that its order intentions ended.
    It does not authorize live execution or change how the next session is armed.
    """
    if events_path is None or observed.utcoffset() is None:
        return None
    local = observed.astimezone(TAIPEI)
    after_close = local.time() >= time(13, 40)
    if (local < datetime.combine(day, time(13, 40), tzinfo=TAIPEI)
            or not (after_close or local.time() < time(9))):
        return None
    from stockagent.live.day_trade_addition import promoted_completed_replay_orders_proof

    proof = promoted_completed_replay_orders_proof(
        events_path.parent, mode, now=local, allow_after_close_reload=after_close)
    if (not isinstance(proof, dict)
            or proof.get("contract") != "promoted_completed_replay_terminal_orders_v1"
            or proof.get("market") != mode.get("market")
            or proof.get("session_date") != mode.get("session_date")
            or proof.get("account_and_execution_intentions_unchanged") is not True
            or proof.get("source_or_runtime_readiness_claimed") is not False
            or proof.get("broker_fill_claimed") is not False):
        return None
    # The evidence's reload-window label is not part of its financial identity;
    # prepare after close and apply before the next open can reuse the evidence.
    return {key: value for key, value in proof.items() if key != "admission_scope"}


def _require_missing_session_target(
    mode: dict, day: date, *, events_path: Path | None = None, observed: datetime | None = None,
) -> dict | None:
    """Append a new session, never rearm or replace a previously traded one."""
    previous = str(mode.get("session_date") or "")
    if not previous or date.fromisoformat(previous) >= day:
        raise RuntimeError("missing-session append requires a strictly later session")
    positions = mode.get("positions")
    if (mode.get("ledger_state_divergence") or mode.get("entry_retry_pending_commit")
            or not isinstance(positions, dict) or any(not isinstance(position, dict)
                or type(position.get("signed_shares")) is not int or position["signed_shares"] != 0
                for position in positions.values())):
        raise RuntimeError("missing-session append requires flat, reconciled prior inventory")
    order_groups = [mode.get(name, {}) for name in ("pending_entry_orders", "pending_reduction_orders")]
    if not all(isinstance(group, dict) for group in order_groups):
        raise RuntimeError("missing-session append cannot bypass malformed pending orders")
    orders = [order for group in order_groups for order in group.values()]
    if not any(not (isinstance(order, dict) and order.get("status") == "filled"
                   and type(order.get("remaining_shares")) is int and order["remaining_shares"] == 0
                   and order.get("sizing_pending") is False) for order in orders):
        return None
    # Reuse the native cutover's exact price-guard proof. A retained rejected
    # entry is not a working order, but its quote, original bracket and clock
    # still have to prove the rejection. The strictly-prior check above stays.
    from scripts.reload_tw_day_trade_services_if_flat import terminal_entry_price_rejection
    checked_at = observed or datetime.now(TAIPEI)
    if _previous_terminal_orders_proven(mode, day, events_path,
                                       completed_same_day_at=checked_at,
                                       terminal_entry_validator=terminal_entry_price_rejection):
        return None
    proof = _completed_prior_replay_proof(mode, day, events_path, observed=checked_at)
    if proof is None:
        raise RuntimeError("missing-session append cannot bypass active or unknown pending orders")
    return proof


def _missing_session_proof(spec, day: date, summary_path: Path) -> dict:
    summary = _object(summary_path)
    weights_path = summary_path.with_name("target_weights.parquet")
    proof = summary.get("counterfactual_artifact_proofs") or {}
    if (summary.get("counterfactual_signal_regeneration") is not True
            or summary.get("simulation_only") is not True
            or summary.get("production_order_possible") is not False
            or summary.get("live_session_open_feature_applied") is not True
            or str(summary.get("replay_effective_signal_at") or "")[:10] != str(day)
            or summary.get("config_fingerprint") != short_file_fingerprint(Path(spec.config_path))
            or summary.get("checkpoint_fingerprint") != short_file_fingerprint(Path(spec.checkpoint_path))
            or proof.get("weights_sha256") != _sha256(weights_path)):
        raise RuntimeError("missing-session append requires a pinned selected-model counterfactual")
    return {"session_date": str(day), "signal_id": summary["signal_id"],
            "summary_path": str(summary_path.resolve()), "summary_sha256": _sha256(summary_path),
            "weights_path": str(weights_path.resolve()), "weights_sha256": _sha256(weights_path),
            "config_fingerprint": summary["config_fingerprint"],
            "checkpoint_fingerprint": summary["checkpoint_fingerprint"],
            "signal_started_at": summary.get("signal_started_at") or summary.get("generated_at"),
            "generated_at": summary.get("generated_at"), "original_weights_preserved": False}


def _spec(market: str, markets_dir: Path, live_dir: Path, published_revisions: bool = False,
          *, single_counterfactual: bool = False):
    # The native engine admits an enabled research-cost mode only after
    # verifying its promoted accounting against this exact live ledger.
    # Repair must use the same admission, not reject every mode because one
    # enabled mode needs that proof, and never silently drop the cost.
    specs, configs, errors = _mode_specs(
        markets_dir, promoted_research_state_dir=live_dir,
    )
    if errors:
        raise RuntimeError(f"mode configuration errors: {errors}")
    spec = next(value for value in specs if value.market == market)
    if single_counterfactual and published_revisions:
        raise ValueError("one reconstructed decision cannot replace published progressive revisions")
    if single_counterfactual:
        spec = replace(spec, signal_update_policy=SIGNAL_UPDATE_ONCE)
    return replace(spec, entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
                   entry_price_offset_ticks=0,
                   historical_progressive_revision_replay=published_revisions), configs[market]


def _published_revision_inventory(spec, day: date, *, current_source_blocked: bool = False) -> dict:
    """Pin every intraday publication, including independently restarted roots.

    Original roots are audited separately. The repair's new lineage is explicit
    and never edits, relabels or claims registration of the source artifacts.
    """
    from stockagent.live.market_status import short_file_fingerprint
    paths = sorted(spec.live_output_dir.glob(f"{day}*/**/summary.json"))
    versions, excluded, seen, lineages = [], [], set(), {}
    for path in paths:
        before = _sha256(path)
        summary = _object(path)
        if _sha256(path) != before:
            raise RuntimeError(f"source changed during scan: {path}")
        revision = summary.get("opening_signal_revision")
        if not revision:
            # Completed-close caches are not intraday decisions. Do not quietly
            # classify malformed opening artifacts as an off-hours cache.
            if summary.get("live_session_open_reference_applied") or summary.get("live_session_open_feature_applied"):
                raise RuntimeError(f"unclassified opening artifact: {path}")
            excluded.append({"path": str(path.resolve()), "sha256": before})
            continue
        stamp = datetime.fromisoformat(str(summary["execution_pointer_written_at"]))
        artifact = datetime.fromisoformat(str(summary["artifact_published_at"]))
        generated = datetime.fromisoformat(str(summary["generated_at"]))
        started = datetime.fromisoformat(str(summary["signal_started_at"]))
        if (stamp.utcoffset() != timedelta(hours=8) or stamp.date() != day
                or not time(9) <= stamp.time() < time(13, 20)
                or generated > artifact
                or started > artifact
                or started >= generated + timedelta(seconds=1)):
            raise RuntimeError(f"invalid publication clocks: {path}")
        if (summary.get("market") != str(spec.signal_market or spec.market)
                or summary.get("execution_mode") != "tw_day_trade"
                or summary.get("asof_date", "")[:10] != str(day)
                or summary.get("config_fingerprint") != short_file_fingerprint(Path(spec.config_path))
                or summary.get("checkpoint_fingerprint") != short_file_fingerprint(Path(spec.checkpoint_path))):
            raise RuntimeError(f"published strategy identity differs: {path}")
        signal_id = str(summary["signal_id"])
        weights = path.with_name("target_weights.parquet")
        if signal_id in seen or not weights.is_file():
            raise RuntimeError(f"duplicate/incomplete publication: {path}")
        seen.add(signal_id)
        versions.append({"signal_id": signal_id, "summary_path": str(path.resolve()),
            "weights_path": str(weights.resolve()), "summary_sha256": before,
            "weights_sha256": _sha256(weights), "publication_upper_bound": max(stamp, artifact).isoformat(),
            "execution_pointer_written_at": stamp.isoformat(),
            "publication_clock_anomalies": ["artifact_after_pointer"] if artifact > stamp else [],
            "artifact_published_at": artifact.isoformat(), "signal_started_at": started.isoformat(),
            "opening_signal_revision": revision,
            **{key: summary[key] for key in ("config_fingerprint", "checkpoint_fingerprint",
                "day_trade_signal_update_policy", "day_trade_signal_update_policy_fingerprint")}})
    versions.sort(key=lambda row: (row["publication_upper_bound"], row["signal_id"]))
    previous_root = None
    for row in versions:
        summary = row
        root = row["opening_signal_revision"]["root_signal_id"]
        old = lineages.get(root, {})
        _, error = revision_admission(policy=SIGNAL_UPDATE_PROGRESSIVE, summary=summary,
                                      mode=old, session_date=str(day))
        revision = row["opening_signal_revision"]
        prior = old.get("opening_signal_revision")
        if (error or (not prior and revision["index"] != 0)
                or (prior and (revision["index"] != prior["index"] + 1
                    or revision["parent_signal_id"] != old["signal_id"]))
                or root != previous_root and root in lineages):
            raise RuntimeError(f"non-contiguous/interleaved original revision lineage: {row['signal_id']}: {error}")
        lineages[root] = {"session_date": str(day), "entry_completed_at": row["publication_upper_bound"],
            "signal_id": row["signal_id"], "opening_signal_revision": revision,
            "day_trade_signal_update_policy": SIGNAL_UPDATE_PROGRESSIVE,
            "config_fingerprint": summary["config_fingerprint"],
            "checkpoint_fingerprint": summary["checkpoint_fingerprint"]}
        previous_root = root
    if not versions or versions[0]["opening_signal_revision"]["index"] != 0:
        raise RuntimeError("no complete original published lineage")
    after = sorted(spec.live_output_dir.glob(f"{day}*/**/summary.json"))
    for changed in set(paths) ^ set(after):
        if changed in paths or _object(changed).get("opening_signal_revision"):
            raise RuntimeError("intraday source membership changed during scan")
    # Admit only the latest decision visible before a full completed interval.
    # Superseded versions remain inspectable; they are not fabricated fills.
    selected = {versions[0]["signal_id"]: datetime.combine(day, time(9, 1), tzinfo=TAIPEI).isoformat()}
    current, cursor = versions[0]["signal_id"], 0
    for offset in range(2, 260):  # last entry minute 13:19, exit priority 13:20
        end = datetime.combine(day, time(9), tzinfo=TAIPEI) + timedelta(minutes=offset)
        while cursor + 1 < len(versions) and datetime.fromisoformat(
                versions[cursor + 1]["publication_upper_bound"]) <= end - timedelta(minutes=1):
            cursor += 1
        if versions[cursor]["signal_id"] != current:
            current = versions[cursor]["signal_id"]
            selected[current] = end.isoformat()
    for row in versions:
        row["effective_entry_at"] = selected.get(row["signal_id"])
        row["disposition"] = ("completed_minute_target_revision" if row["effective_entry_at"]
                              else "retained_not_executed_superseded_or_exit_priority")
    result = {"contract": (CURRENT_SESSION_PUBLISHED_CONTRACT if current_source_blocked
                           else PUBLISHED_SESSION_CONTRACT), "session_date": str(day),
        "market": spec.market, "simulation_only": True, "production_order_possible": False,
        "original_weights_preserved": True, "original_publication_clocks_preserved": True,
        "first_entry_assumption": "explicit_counterfactual_09_01_not_intraminute_fill_evidence",
        "later_entry_assumption": "latest_published_target_before_full_minute_start",
        "publication_count": len(versions), "selected_revision_count": len(selected),
        "source_lineage_count": len(lineages), "versions": versions, "excluded_close_caches": excluded}
    result["plan_sha256"] = _digest({key: value for key, value in result.items() if key != "excluded_close_caches"})
    return result


def _requested_completed_day(args, *, now: datetime | None = None) -> date:
    now = now or datetime.now(TAIPEI)
    if now.utcoffset() is None:
        raise ValueError("completed-session observation requires a timezone")
    now = now.astimezone(TAIPEI)
    requested = getattr(args, "session_date", None)
    day = date.fromisoformat(requested) if requested else now.date()
    if datetime.combine(day, time(13, 31), tzinfo=TAIPEI) > now:
        raise RuntimeError("published revision repair requires a completed session")
    if getattr(args, "scheduled_completed_session_recovery", False):
        from stockagent.live.shioaji_schedule import completed_tw_stock_recovery_session

        if day != completed_tw_stock_recovery_session(now, parquet_root=ROOT / "data_tw_public"):
            raise RuntimeError("scheduled repair requires the latest completed session outside live priority")
    elif getattr(args, "repair_current_session", False) and day != now.date():
        raise RuntimeError("manual current-session published repair requires today's completed session")
    return day


def _published_official_open_coverage(symbols, opens, no_trade):
    """Unknown official open and explicitly proven nontrade are not equivalent."""
    unavailable = set(symbols) - opens.keys()
    return {
        "official_open_unavailable_symbols": sorted(unavailable),
        "official_no_trade_symbols": sorted(unavailable & no_trade),
        "unverified_official_open_symbols": sorted(unavailable - no_trade),
    }


def _official_twse_oddlot_only_symbols(raw_root: Path, day: date, symbols: set[str]) -> tuple[set[str], list[dict]]:
    """Prove no ordinary-board print without adopting an odd-lot price."""
    from downloader.download_tw_public_data import (
        TWSE_ODDLOT_PROOF_SPECS, _parse_historical_response_content, twse_report_trade_totals,
    )
    from scripts.settle_tw_day_trade_official_close import official_closes

    paths = {name: raw_root / name / f"{day}.json" for name in TWSE_ODDLOT_PROOF_SPECS}
    if not symbols or not all(path.is_file() for path in paths.values()):
        return set(), []
    daily, pins = official_closes(raw_root, day, exchanges=("twse",))
    tables = []
    for name, path in paths.items():
        raw = path.read_bytes()
        frame, _ = _parse_historical_response_content(TWSE_ODDLOT_PROOF_SPECS[name], day, raw, "json")
        tables.append({row["證券代號"]: row for row in frame.iter_rows(named=True)})
        pins.append({"path": str(path.resolve()), "sha256": hashlib.sha256(raw).hexdigest()})

    verified = set()
    for symbol in symbols:
        whole = (daily.get(symbol) or {}).get("official_row") or {}
        if not all(whole.get(field) == "--" for field in ("開盤價", "最高價", "最低價", "收盤價")):
            continue
        combined = twse_report_trade_totals(whole)
        odd = [twse_report_trade_totals(table.get(symbol, {})) for table in tables]
        if (combined is not None and all(value > 0 for value in combined)
                and all(bucket is not None for bucket in odd)
                and tuple(map(sum, zip(*odd, strict=True))) == combined):
            verified.add(symbol)
    return (verified, pins) if verified else (set(), [])


def _published_open_coverage_with_oddlot_proof(symbols, opens, no_trade, day):
    coverage = _published_official_open_coverage(symbols, opens, no_trade)
    oddlot, pins = _official_twse_oddlot_only_symbols(ROOT / "data_tw_public/raw", day,
                                                     set(coverage["unverified_official_open_symbols"]))
    return {**_published_official_open_coverage(symbols, opens, no_trade | oddlot),
            "official_oddlot_only_symbols": sorted(oddlot)}, pins


def _opening_minute_coverage(day: date, bars: dict) -> dict:
    """Separate source clock coverage from opening fills or availability at 09:01."""
    start = datetime.combine(day, time(9, 1), tzinfo=TAIPEI)
    first_key = start.isoformat(timespec="minutes")
    last_key = datetime.combine(day, time(13, 30), tzinfo=TAIPEI).isoformat(timespec="minutes")
    late = {}
    on_time = []
    for symbol, minutes in sorted(bars.items()):
        observed = min((key for key, bar in minutes.items()
                        if first_key <= key <= last_key and float(bar["volume_shares"]) > 0), default=None)
        if observed == first_key:
            on_time.append(symbol)
        elif observed is not None:
            late[symbol] = datetime.fromisoformat(observed).isoformat(timespec="seconds")
    return {"clock_basis": "downloaded_positive_volume_right_label_not_trade_tick",
            "observed_0901_symbols": on_time, "first_positive_minute_after_0901": late}


def plan_published_revisions(args) -> dict:
    """Source/price inventory only; no account/journal mutation or API calls."""
    spec, _ = _spec(args.market, args.markets_dir, args.live_dir, True)
    day = _requested_completed_day(args)
    mode = _object(args.live_dir / "state.json")["modes"][args.market]
    current_source_blocked = getattr(args, "repair_current_session", False)
    prior_terminal = None
    if current_source_blocked:
        _require_current_source_blocked_target(mode, day)
    else:
        prior_terminal = _require_missing_session_target(mode, day, events_path=args.live_dir / "events.jsonl")
    if _has_live_fill(args.live_dir, args.market, str(day)):
        raise RuntimeError("published revision repair requires an unfilled completed session")
    plan = _published_revision_inventory(spec, day, current_source_blocked=current_source_blocked)
    first = plan["versions"][0]
    rows = pl.read_parquet(first["weights_path"]).to_dicts()
    opens, counts, no_trade = _official_open_map([spec], {spec.market: (
        datetime.fromisoformat(first["publication_upper_bound"]), Path(first["summary_path"]),
        Path(first["weights_path"]), _object(Path(first["summary_path"])), rows)}, day,
        twse_daily_ohlcv_path=DEFAULT_TWSE_DAILY_OHLCV_PATH,
        tpex_daily_ohlcv_path=DEFAULT_TPEX_DAILY_OHLCV_PATH)
    symbols, unavailable = set(), set()
    for version in plan["versions"]:
        if not version["effective_entry_at"]:
            continue  # keep the original version in the plan, but it has no executable minute
        for row in pl.read_parquet(version["weights_path"], columns=["symbol", "target_weight"]).to_dicts():
            symbol, weight = str(row["symbol"]), float(row["target_weight"] or 0)
            if not weight:
                continue
            if symbol not in opens:
                unavailable.add(symbol)
            elif whole_lot_target_shares(weight, float(mode["total_equity_twd"]), opens[symbol], spec.lot_size) > 0:
                symbols.add(symbol)
    roots = tuple((*getattr(args, "minute_data_root", []), *DEFAULT_MINUTE_DATA_ROOTS))
    bars, proof = _minute_bar_rows(roots, trading_date=day, symbols=symbols)
    missing = sorted(symbols - bars.keys())
    coverage, oddlot_pins = _published_open_coverage_with_oddlot_proof(unavailable, opens, no_trade, day)
    inventory = {"plan_sha256": plan["plan_sha256"], "session_date": str(day),
        "sizing_nav_twd": mode["total_equity_twd"], "official_open_source_counts": counts,
        **coverage, "minute_symbols": sorted(symbols),
        "official_oddlot_source_pins": oddlot_pins,
        "missing_minute_symbols": missing, "local_source_proof": proof,
        "opening_minute_coverage": _opening_minute_coverage(day, bars),
        "prior_completed_replay_orders": prior_terminal,
        "simulation_only": True, "production_order_possible": False, "ledger_modified": False}
    args.operation_root.mkdir(parents=True, exist_ok=True)
    _atomic_json(args.operation_root / "published_revision_plan.json", plan)
    _atomic_json(args.operation_root / "source_inventory.json", inventory)
    pl.DataFrame({"symbol": missing}, schema={"symbol": pl.String}).write_csv(args.operation_root / "missing_minute_symbols.csv")
    return {"publication_count": plan["publication_count"], "selected_revision_count": plan["selected_revision_count"],
        "source_lineage_count": plan["source_lineage_count"], "minute_symbols": len(symbols),
        "missing_minute_symbols": len(missing), **coverage,
        "plan_sha256": plan["plan_sha256"], "ledger_modified": False}


def _source_block_proof(spec, day: date, signal_id: str, *, preserve_original_signal: bool = False) -> dict:
    _stamp, summary_path, weights_path, summary, rows = _latest_valid_signal(
        spec, day, preferred_signal_id=signal_id,
    )
    raw = [row for row in rows if abs(float(row.get("model_weight") or 0)) > 0]
    if preserve_original_signal:
        selected = [row for row in rows if abs(float(row.get("target_weight") or 0)) > 0]
        if (str(summary.get("signal_id")) != signal_id or not selected
                or any(not (float(row.get("open_price") or 0) > 0) for row in selected)):
            raise RuntimeError(f"{day}: original executable signal identity/opening prices missing")
    else:
        if not raw or any(abs(float(row.get("target_weight") or 0)) > 0 for row in rows):
            raise RuntimeError(f"{day}: original signal is not a lost nonzero-model signal")
        if not any(not (float(row.get("open_price") or 0) > 0) for row in raw):
            raise RuntimeError(f"{day}: original signal does not prove selected opening prices missing")
    return {"session_date": day.isoformat(), "signal_id": signal_id,
            "summary_path": str(summary_path.resolve()), "summary_sha256": _sha256(summary_path),
            "weights_path": str(weights_path.resolve()), "weights_sha256": _sha256(weights_path),
            "config_fingerprint": summary.get("config_fingerprint"),
            "checkpoint_fingerprint": summary.get("checkpoint_fingerprint"),
            "signal_started_at": summary.get("signal_started_at") or summary.get("generated_at"),
            "generated_at": summary.get("generated_at"),
            "raw_nonzero_count": len(raw), "original_weights_preserved": preserve_original_signal}


def _assert_source_pins(pins: list[dict]) -> None:
    for pin in pins:
        if _sha256(Path(pin["path"])) != pin["sha256"]:
            raise RuntimeError(f"repair source changed: {pin['path']}")


def _pin_official_daily_sources(paths: tuple[Path, ...]) -> tuple[dict, list[dict]]:
    """Pin the selected logical generations, not preserved legacy file names."""
    from stockagent.data.parquet_lineage import ParquetLineage
    from stockagent.data.working_parquet import reference_path

    lineages, pins = {}, []
    for path in paths:
        with ParquetLineage(path) as lineage:
            lineages[str(path.absolute())] = lineage.identity
            if lineage.identity["kind"] == "partitioned":
                pins.extend({"path": member, "sha256": digest}
                            for member, _size, digest in lineage.source.fingerprints())
            else:
                pins.append({"path": str(lineage.source.path),
                             "sha256": lineage.identity["sha256"]})
            pointer = reference_path(path)
            if pointer.is_file():
                pins.append({"path": str(pointer.resolve()), "sha256": _sha256(pointer)})
    return lineages, pins


def _verified_finmind_replay_sources(roots: list[str], day: date) -> tuple[list[dict], list[dict]]:
    """Verify explicitly selected private projections and retain their inputs."""
    from scripts import prepare_finmind_tw_day_trade_repair_source as kbar_source
    from scripts import prepare_finmind_tw_day_trade_tick_repair_source as tick_source

    sources, pins = [], []
    for value in roots:
        root = Path(value).resolve(strict=True)
        marker = root / kbar_source.MANIFEST
        contract = _object(marker).get("contract")
        if contract == kbar_source.CONTRACT:
            proof = kbar_source.verify(root)
        elif contract == tick_source.CONTRACT:
            proof = tick_source.verify(root)
        else:
            raise ValueError("unknown private FinMind replay source contract")
        if proof["session_date"] != day.isoformat():
            raise RuntimeError("FinMind replay projection belongs to another session")
        marker_pin = {"path": str(marker), "sha256": _sha256(marker)}
        sources.append({"root": str(root), "contract": proof["contract"],
                        "manifest_sha256": marker_pin["sha256"],
                        "output_path": proof["output"]["path"],
                        "summary": proof["summary"]})
        pins.extend([marker_pin, {"path": proof["output"]["path"], "sha256": proof["output"]["sha256"]},
                     *({"path": item["path"], "sha256": item["sha256"]} for item in proof["source_pins"])])
    return sources, pins


def _verified_finmind_price_limits(root_value: str, day: date, price_limit_dir: Path) -> tuple[dict, list[dict]]:
    """Verify a selected private limits projection and its complete provenance."""
    from scripts.prepare_finmind_tw_day_trade_price_limits import MANIFEST, verify

    root = Path(root_value).resolve(strict=True)
    if root != price_limit_dir.resolve(strict=True):
        raise RuntimeError("FinMind price-limit projection differs from the selected limits directory")
    proof = verify(root)
    if (proof["session_date"] != day.isoformat()
            or Path(proof["output"]["path"]).resolve() != root / f"{day}.parquet"):
        raise RuntimeError("FinMind price-limit projection belongs to another session")
    marker = root / MANIFEST
    marker_pin = {"path": str(marker), "sha256": _sha256(marker)}
    source = {"root": str(root), "contract": proof["contract"],
              "manifest_sha256": marker_pin["sha256"], "summary": proof["summary"]}
    pins = [marker_pin, {"path": proof["output"]["path"], "sha256": proof["output"]["sha256"]},
            *({"path": item["path"], "sha256": item["sha256"]} for item in proof["source_pins"])]
    return source, pins


def _official_tpex_next_session_limits(root: Path, day: date, missing: set[str]) -> tuple[dict, dict, list[dict]]:
    """Recover only published up/down bounds for exact missing TPEx equities."""
    from stockagent.data.tw_minute_unit_evidence import pin_official_market_inputs, read_official_dated_report
    from stockagent.live.market_status import tw_stock_day_decision

    symbols = {s for s in missing if len(s) == 4 and s.isascii() and s.isdigit()}
    if not symbols or tw_stock_day_decision(day, parquet_root=root).status != "actual_open":
        return {}, {}, []
    previous = day - timedelta(days=1)
    for _ in range(32):
        state = tw_stock_day_decision(previous, parquet_root=root).status
        if state == "actual_open":
            break
        if state != "closed":
            return {}, {}, []
        previous -= timedelta(days=1)
    else:
        return {}, {}, []

    records = {r["day"]: r for r in pin_official_market_inputs(root, {str(previous), str(day)}) if r["venue"] == "tpex"}
    if records.keys() != {str(previous), str(day)}:
        return {}, {}, []
    old, current = ({row["代號"]: row for row in read_official_dated_report(records[str(d)])
                     .filter(pl.col("代號").is_in(sorted(symbols))).iter_rows(named=True)} for d in (previous, day))

    def price(row: dict, field: str) -> float | None:
        try:
            value = float(str(row.get(field)).replace(",", ""))
        except (TypeError, ValueError):
            return None
        return value if math.isfinite(value) and value > 0 else None

    bounds = {}
    for symbol in sorted(old.keys() & current.keys()):
        before, after = old[symbol], current[symbol]
        upper, lower = price(before, "次日漲停價"), price(before, "次日跌停價")
        high, low = price(after, "最高"), price(after, "最低")
        if None not in (upper, lower, high, low) and lower <= low <= high <= upper and lower < upper:
            bounds[symbol] = {"symbol": symbol, "upper_limit_price": upper, "lower_limit_price": lower,
                              "reference_price": price(before, "次日參考價")}
    if not bounds:
        return {}, {}, []
    pins = [{"path": r["path"], "sha256": r["sha256"]} for r in records.values()]
    proof = {"contract": "tpex_dated_next_session_price_bounds_v1", "report_session": str(previous),
             "target_session": str(day), "symbols": sorted(bounds), "source_pins": pins}
    return bounds, proof, pins


def _require_unconsumed_repair_identity(source: dict, summary: dict, anchor: dict,
                                        *, published: bool) -> None:
    """A consumed source decision is expected for a blocked published session.

    Only the newly generated repair identity must be unconsumed. For the
    single-original-signal contract, retain the older strict source guard.
    """
    original_id = str(summary["signal_id"])
    repair_id = str(source["repair_signal_id"])
    consumed = set(anchor.get("processed_signal_ids") or [])
    if published and not repair_id.startswith(f"{original_id}:published-minute-repair:"):
        raise RuntimeError("published repair identity differs from the pinned original signal")
    if repair_id in consumed or (not published and original_id in consumed):
        raise RuntimeError("replacement identity was already consumed")


def _prepared_sessions(manifest: dict, spec, live, *, fetch_current: bool) -> tuple[list[dict], list[dict]]:
    result, pins = [], []
    roots = tuple(Path(value) for value in manifest["minute_roots"])
    now = datetime.now(TAIPEI)
    preserve_original = manifest.get("preserve_original_signal") is True
    append_missing = manifest.get("append_missing_session") is True
    current_source_blocked = manifest.get("repair_current_session") is True
    published = manifest.get("published_revisions") is True
    for source in manifest["sessions"]:
        day = date.fromisoformat(source["session_date"])
        summary_path = Path(source["summary_path"])
        weights_path = summary_path.with_name("target_weights.parquet")
        summary = _object(summary_path)
        rows = pl.read_parquet(weights_path).to_dicts()
        original = source["original"]
        revision_rows = []
        if published:
            plan = manifest["published_revision_plan"]
            for version in plan["versions"]:
                for key in ("summary", "weights"):
                    path = Path(version[f"{key}_path"])
                    if _sha256(path) != version[f"{key}_sha256"]:
                        raise RuntimeError(f"original published artifact changed: {path}")
                    pins.append({"path": str(path), "sha256": version[f"{key}_sha256"]})
                if version["effective_entry_at"]:
                    revision_rows.append((version, _compact_replay_summary(_object(Path(version["summary_path"]))),
                        pl.read_parquet(version["weights_path"]).to_dicts()))
            rows_for_prices = [row for _, _, version_rows in revision_rows for row in version_rows]
        else:
            rows_for_prices = rows
        if preserve_original:
            if _sha256(weights_path) != original["weights_sha256"] or _sha256(summary_path) != original["summary_sha256"]:
                raise RuntimeError(f"{day}: original signal changed")
            summary = {**summary, "signal_id": source["repair_signal_id"]}
        for key in ("config_fingerprint", "checkpoint_fingerprint"):
            if summary.get(key) != original[key]:
                raise RuntimeError(f"{day}: repair changed {key}")
        original_symbols = pl.read_parquet(original["weights_path"], columns=["symbol"])["symbol"].to_list()
        if [row["symbol"] for row in rows] != original_symbols:
            raise RuntimeError(f"{day}: repair changed model universe/order")
        symbols = {str(row["symbol"]) for row in rows_for_prices if abs(float(row.get("target_weight") or 0)) > 0}
        if not symbols:
            raise RuntimeError(f"{day}: regenerated signal still has no targets")
        _require_unconsumed_repair_identity(source, summary, manifest["anchor"],
                                            published=published)
        opens = {str(row["symbol"]): float(row["open_price"]) for row in rows
                 if row.get("open_price") is not None and float(row["open_price"]) > 0}
        if published:
            daily_paths = (DEFAULT_TWSE_DAILY_OHLCV_PATH, DEFAULT_TPEX_DAILY_OHLCV_PATH)
            before_lineages, _ = _pin_official_daily_sources(daily_paths)
            opens, open_counts, no_trade = _official_open_map([spec], {spec.market: (
                datetime.fromisoformat(plan["versions"][0]["publication_upper_bound"]), summary_path,
                weights_path, summary, rows)}, day,
                twse_daily_ohlcv_path=DEFAULT_TWSE_DAILY_OHLCV_PATH,
                tpex_daily_ohlcv_path=DEFAULT_TPEX_DAILY_OHLCV_PATH)
            after_lineages, daily_pins = _pin_official_daily_sources(daily_paths)
            if after_lineages != before_lineages:
                raise RuntimeError("official daily source changed during replay preparation")
            if fetch_current:
                source["official_daily_lineages"] = after_lineages
            elif source.get("official_daily_lineages") != after_lineages:
                raise RuntimeError("official daily source changed after candidate preparation")
            pins.extend(daily_pins)
            coverage, oddlot_pins = _published_open_coverage_with_oddlot_proof(symbols, opens, no_trade, day)
            if not fetch_current and source.get("official_oddlot_source_pins", []) != oddlot_pins:
                raise RuntimeError("official odd-lot evidence changed after candidate preparation")
            source["official_oddlot_source_pins"] = oddlot_pins
            no_trade |= set(coverage["official_oddlot_only_symbols"])
            pins.extend(oddlot_pins)
            source.update(coverage)
            source["official_open_source_counts"] = open_counts
            if unresolved := coverage["unverified_official_open_symbols"]:
                raise RuntimeError(f"{day}: official open unresolved for {len(unresolved)} target symbols: "
                                   f"{unresolved}; no partial replay is accepted")
            symbols &= opens.keys()
        if not symbols <= opens.keys():
            raise RuntimeError(f"{day}: selected model opening prices still missing")
        price_limit_dir = Path(manifest.get("price_limit_dir", ROOT / "artifacts/live/tw_price_limits"))
        if manifest.get("finmind_price_limit_source_root"):
            limit_lineage, limit_pins = _verified_finmind_price_limits(
                manifest["finmind_price_limit_source_root"], day, price_limit_dir)
            if not fetch_current and source.get("finmind_price_limit_source_lineage") != limit_lineage:
                raise RuntimeError("FinMind price-limit lineage changed after candidate preparation")
            source["finmind_price_limit_source_lineage"] = limit_lineage
            pins.extend(limit_pins)
        limit_path = price_limit_dir / f"{day}.parquet"
        limits = _load_price_limits(limit_path)
        # Keep every original model row, but do not fetch prices for targets
        # which cannot buy even one lot at the frozen session NAV.
        if preserve_original or append_missing or current_source_blocked:
            nav = float(manifest["anchor"]["total_equity_twd"] if append_missing
                        else manifest["anchor"]["session_sizing_nav_twd"])
            symbols = {str(row["symbol"]) for row in rows_for_prices if str(row["symbol"]) in opens
                       and abs(float(row.get("target_weight") or 0)) > 0 and whole_lot_target_shares(
                float(row.get("target_weight") or 0), nav, opens[str(row["symbol"])], spec.lot_size
            ) > 0}
            if not symbols:
                raise RuntimeError(f"{day}: original targets have no whole-lot orders")
        if published:
            official_limits, official_limit_proof, official_limit_pins = _official_tpex_next_session_limits(
                ROOT / "data_tw_public", day, symbols - limits.keys())
            if not fetch_current and source.get("tpex_price_limit_source_lineage", {}) != official_limit_proof:
                raise RuntimeError("official TPEx price-limit lineage changed after preparation")
            if official_limits:
                source["tpex_price_limit_source_lineage"] = official_limit_proof
                limits.update(official_limits)
                pins.extend(official_limit_pins)
        if missing_limits := symbols - limits.keys():
            raise MissingReplayPriceLimits(day, missing_limits)
        source_lineages, source_pins = _verified_finmind_replay_sources(
            manifest.get("finmind_replay_source_roots", []), day)
        if source_lineages:
            source["finmind_replay_source_lineages"] = source_lineages
            pins.extend(source_pins)
        completed = source.get("completed_through")
        if completed:
            cutoff = datetime.fromisoformat(completed)
        else:
            cutoff = datetime.combine(day, time(13, 30), tzinfo=TAIPEI)
            if day == now.date():
                cutoff = min(cutoff, now.replace(second=0, microsecond=0)-timedelta(minutes=1))
            source["completed_through"] = cutoff.isoformat()
        books, book_proof = load_local_stock_0901_vwaps(roots, sorted(symbols), trading_date=day)
        bars, bar_proof = _minute_bar_rows(roots, trading_date=day, symbols=symbols)
        from scripts.prepare_finmind_tw_day_trade_repair_source import SPARSE_COVERAGE_CONTRACT

        for lineage in source_lineages:
            lot_proof = lineage["summary"].get("board_lot_coverage") or {}
            if lot_proof.get("contract") != SPARSE_COVERAGE_CONTRACT:
                continue
            for file in bar_proof.get("source_files", []):
                if file["path"] == lineage["output_path"]:
                    # Never certify a symbol whose price path was actually
                    # chosen from a different tape (even on the same date).
                    qualified = set(file["symbols"]) & lot_proof["symbols"].keys()
                    if qualified:
                        file["reconciled_no_trade_symbols"] = sorted(qualified)
        first_key = datetime.combine(day, time(9, 1), tzinfo=TAIPEI).isoformat(timespec="minutes")
        last_key = cutoff.isoformat(timespec="minutes")
        missing = (symbols - bars.keys() if published else
                   {symbol for symbol in symbols if symbol not in books
                    or first_key not in bars.get(symbol, {}) or last_key not in bars.get(symbol, {})})
        if fetch_current:
            source["minute_source_before"] = {"requested_symbols": sorted(symbols), "missing_symbols": sorted(missing),
                                               "source_files": bar_proof.get("source_files", [])}
        if missing and (preserve_original or append_missing or current_source_blocked):
            raise RuntimeError(f"{day}: use canonical download_shioaji_tw_minute_kbars.py for missing local paths: {sorted(missing)}")
        if day == now.date() and fetch_current and missing:
            fetched, fetch_proof = fetch_shioaji_current_stock_minute_bars(
                sorted(missing), trading_date=day, completed_through=cutoff,
            )
            if fetch_proof["resolved_symbols"] != len(missing) or fetch_proof["error_counts"]:
                raise RuntimeError(f"current minute acquisition incomplete: {fetch_proof}")
            capture = Path(manifest["operation_root"]) / "minute_sources" / uuid.uuid4().hex
            path = capture / f"trade_date={day}" / "data.parquet"
            path.parent.mkdir(parents=True)
            pl.DataFrame(fetched).write_parquet(path)
            fetch_proof.update({"received_at": datetime.now(TAIPEI).isoformat(),
                                "path": str(path), "sha256": _sha256(path)})
            _atomic_json(path.with_suffix(".receipt.json"), fetch_proof)
            # A newer immutable capture wins; never overwrite earlier source evidence.
            roots = (capture, *roots)
            manifest["minute_roots"] = [str(root) for root in roots]
            books, book_proof = load_local_stock_0901_vwaps(roots, sorted(symbols), trading_date=day)
            bars, bar_proof = _minute_bar_rows(roots, trading_date=day, symbols=symbols)
            manifest["current_capture"] = fetch_proof
        if day == now.date() and fetch_current:
            manifest["current_capture"] = {**manifest.get("current_capture", {}),
                "completed_through": cutoff.isoformat(), "local_first": True,
                "queried_symbols": sorted(missing) if not preserve_original else [],
                "source_files": bar_proof.get("source_files", [])}
        if fetch_current:
            source["minute_source_after"] = {"resolved_symbols": sorted(bars), "source_files": bar_proof.get("source_files", [])}
        if published:
            minute_coverage = _opening_minute_coverage(day, bars)
            if not fetch_current and source.get("opening_minute_coverage", minute_coverage) != minute_coverage:
                raise RuntimeError(f"{day}: first traded minute evidence changed after replay preparation")
            source["opening_minute_coverage"] = minute_coverage
        if (not published and set(books) != symbols) or set(bars) != symbols:
            raise RuntimeError(f"{day}: missing 09:01/minute path for {sorted(symbols-set(books))}")
        if preserve_original and any(first_key not in bars[symbol] or last_key not in bars[symbol] for symbol in symbols):
            raise RuntimeError(f"{day}: replay source does not cover both 09:01 and {cutoff:%H:%M}")
        end_at = cutoff.timetz().replace(tzinfo=None)
        if preserve_original:
            retained, retained_proof = _load_retained_historical_entry_books(
                historical_book_root=Path(manifest["live_dir"])/"missed_opening_0901_prices",
                trading_date=day, allow_missing=True,
            )
            # Retain the original source-backed first-minute VWAP when present;
            # the newly acquired KBars supply the rest of the session path.
            for symbol in symbols & retained.keys():
                entry = retained[symbol]
                stamp = datetime.fromisoformat(str(entry.get("quote_at") or ""))
                if (stamp.utcoffset() != timedelta(hours=8) or stamp != datetime.combine(day, time(9, 1), tzinfo=TAIPEI)
                        or entry.get("execution_price_0901_method") not in {"minute_vwap", "minute_close"}):
                    raise RuntimeError(f"{day}/{symbol}: invalid retained first-minute evidence clock/method")
                books[symbol] = entry
            book_proof["retained_entry_source"] = retained_proof
            if not retained_proof.get("source_missing"):
                pins.append({"path": retained_proof["source_path"], "sha256": retained_proof["source_sha256"]})
        rule_source = _rule_data_dir(live, spec)
        rule_capture = Path(manifest["operation_root"]) / "exact_session_rules" / str(day)
        rule_receipt = rule_capture / "source_receipt.json"
        if fetch_current:
            rule_proof = _materialize_exact_session_rules(
                source_root=rule_source, destination_root=rule_capture, trading_date=day)
            _atomic_json(rule_receipt, rule_proof)
        else:
            rule_proof = _object(rule_receipt)
        eligibility, coverage = load_live_eligibility(
            rule_data_dir=rule_capture, parquet_root=spec.parquet_root,
            symbols=[str(row["symbol"]) for row in rows], trading_date=day,
        )
        if any(not eligibility[symbol].covered for symbol in symbols):
            raise RuntimeError(f"{day}: exact-session selected eligibility unavailable")
        for proof in rule_proof.values():
            pins.extend([{"path": proof["raw_path"], "sha256": proof["raw_sha256"]},
                         {"path": proof["normalized_path"], "sha256": proof["normalized_sha256"]}])
        observed = datetime.combine(day, time(9, 1), tzinfo=TAIPEI)
        quotes, quote_proof = _entry_quotes(
            rows, limits, quote_at=observed, spec=spec,
            canonical_open_by_symbol=opens, canonical_open_source="repaired_source_backed_session_open",
            historical_books=books,
        )
        replay_summary = {**summary,
                          "signal_started_at": original["signal_started_at"],
                          "source_generated_at": summary.get("generated_at"),
                          "source_signal_started_at": summary.get("signal_started_at"),
                          "summary_path": str(summary_path), "weights_path": str(weights_path),
                          "simulation_replay": True, "historical_minute_valuation": True,
                          "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
                          "replay_basis": manifest.get("contract", CONTRACT), "replay_source": "source_pinned_completed_minute_ohlcv",
                          "replay_effective_signal_at": observed.isoformat(),
                          "opening_repair_of_signal_id": original["signal_id"],
                          "opening_repair_source_generated_at": original.get("generated_at"),
                          "counterfactual_signal_regeneration": not preserve_original,
                          "original_weights_preserved": preserve_original,
                          "repair_recorded_at": manifest["created_at"],
                          "provisional_minute_source_coverage": manifest.get("provisional_minute_source_coverage") is True,
                          "simulation_only": True}
        if manifest.get("single_counterfactual") is True:
            if not append_missing or published or spec.signal_update_policy != SIGNAL_UPDATE_ONCE:
                raise RuntimeError("single counterfactual policy is restricted to an isolated missing-session replay")
            # The independently generated artifact has no original live
            # revision. Only the isolated replay uses the historical clock
            # and once-only paper execution; retain the actual source clocks.
            effective = datetime.fromisoformat(str(summary["replay_effective_signal_at"]))
            if effective.utcoffset() is None or effective.astimezone(TAIPEI).date() != day or effective > observed:
                raise RuntimeError("counterfactual signal has no exact historical decision coordinate")
            replay_summary.update(signal_started_at=effective.isoformat(),
                replay_signal_started_at_basis="simulated_session_coordinate_not_observed_signal",
                day_trade_signal_update_policy=spec.signal_update_policy,
                counterfactual_source_revision=replay_summary.pop("opening_signal_revision", None))
            replay_summary.pop("day_trade_signal_update_policy_fingerprint", None)
        revisions = []
        if published:
            prior = None
            for version, original_summary, version_rows in revision_rows:
                repaired_id = f"{version['signal_id']}:published-minute-repair:{source['repair_token']}"
                fields = revision_fields(policy=SIGNAL_UPDATE_PROGRESSIVE, signal_id=repaired_id,
                    input_fingerprint=_digest({"source_signal_id": version["signal_id"],
                        "original_input_fingerprint": version["opening_signal_revision"]["input_fingerprint"],
                        "weights_sha256": version["weights_sha256"]}), previous=prior)
                fields["opening_signal_revision"]["trigger"] = "source_pinned_published_target_minute_replay"
                derived = {**original_summary, **fields, "signal_id": repaired_id,
                    "summary_path": version["summary_path"], "weights_path": version["weights_path"],
                    "simulation_replay": True, "historical_minute_valuation": True,
                    "entry_fill_contract": REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
                    "replay_basis": manifest["contract"],
                    "replay_source": "source_pinned_completed_minute_ohlcv",
                    "replay_effective_signal_at": version["effective_entry_at"],
                    "opening_repair_of_signal_id": version["signal_id"],
                    "original_weights_preserved": True, "counterfactual_signal_regeneration": False,
                    "repair_recorded_at": manifest["created_at"], "simulation_only": True,
                    "provisional_minute_source_coverage": manifest.get("provisional_minute_source_coverage") is True,
                    "production_order_possible": False,
                    "published_revision_replay": _published_replay_proof(plan, version, opening_entry_at=observed)}
                prior = derived
                revisions.append({"summary": derived, "rows": _canonicalize_signal_rows_for_replay(version_rows, opens),
                                  "observed": datetime.fromisoformat(version["effective_entry_at"])})
            replay_summary, rows = revisions[0]["summary"], revisions[0]["rows"]
        for path in (summary_path, weights_path, limit_path,
                     Path(original["summary_path"]), Path(original["weights_path"])):
            pins.append({"path": str(path.resolve()), "sha256": _sha256(path)})
        for pin in bar_proof.get("source_files", []):
            pins.append({"path": pin["path"], "sha256": pin["sha256"]})
        result.append({"day": day, "observed": observed, "summary": replay_summary,
                       "rows": rows if (preserve_original or published) else _canonicalize_signal_rows_for_replay(rows, opens),
                       "quotes": quotes, "eligibility": eligibility, "coverage": coverage,
                       "bars": bars, "end_at": end_at, "book_proof": book_proof,
                       "bar_proof": bar_proof, "quote_proof": quote_proof,
                       "research_source_context": {"price_limit_path": str(limit_path.resolve()),
                           "price_limit_sha256": _sha256(limit_path), "intraday_replay": bar_proof},
                       "rule_data_dir": rule_source, "rule_proof": rule_proof,
                       "nontrade_tick_receipt": manifest.get("nontrade_tick_receipt")})
        if published:
            result[-1]["revisions"] = revisions[1:]
    return result, pins


def _isolated_prior_mode(mode: dict, original: dict, *, candidate_positions_path: Path) -> dict:
    # Restore only the path that the isolated engine necessarily redirects.
    # The candidate must begin with byte/value-equivalent financial state.
    if (mode.get("executed_positions_path") != str(candidate_positions_path)
            or "executed_positions_path" not in original
            or {k: v for k, v in mode.items() if k != "executed_positions_path"}
            != {k: v for k, v in original.items() if k != "executed_positions_path"}):
        raise RuntimeError("isolated candidate does not retain the proved prior account")
    return original


def _execute(engine: TwDayTradeSimulationEngine, spec, sessions: list[dict], *, reason: str,
             prior_events_path: Path | None = None, promoted_prior_mode: dict | None = None) -> list[dict]:
    market = spec.market
    completed_replay = reason in {ORIGINAL_SIGNAL_CONTRACT, CURRENT_SESSION_PUBLISHED_CONTRACT} and all(
        item["end_at"] == time(13, 30) for item in sessions)
    if reason in {MISSING_SESSION_CONTRACT, *PUBLISHED_SESSION_CONTRACTS}:
        if len(sessions) != 1 or sessions[0]["end_at"] != time(13, 30):
            raise RuntimeError("missing-session append requires one completed session")
        prior = engine.state["modes"][market]
        if promoted_prior_mode is not None:
            prior = _isolated_prior_mode(prior, promoted_prior_mode,
                                         candidate_positions_path=engine.positions_path)
        _require_missing_session_target(prior, sessions[0]["day"],
                                        events_path=prior_events_path or engine.state_dir / "events.jsonl")
        if engine._session_has_fill(market, str(sessions[0]["day"])):
            raise RuntimeError("missing-session append found existing target fills")
    else:
        if reason == CURRENT_SESSION_PUBLISHED_CONTRACT:
            if len(sessions) != 1:
                raise RuntimeError("current-session published repair requires one completed session")
            _require_current_source_blocked_target(engine.state["modes"][market], sessions[0]["day"])
            if engine._session_has_fill(market, str(sessions[0]["day"])):
                raise RuntimeError("current-session published repair found existing target fills")
        engine.rearm_flat_session(market, now=datetime.now(TAIPEI), reason=reason,
                                 completed_session_replay=completed_replay)
    accepted = []
    for item in sessions:
        result = engine.register_signal(
            spec=spec, summary=item["summary"], signal_rows=item["rows"], quotes=item["quotes"],
            eligibility=item["eligibility"], eligibility_coverage=item["coverage"],
            now=item["observed"], counterfactual_open_replay=True,
        )
        if result != "registered":
            raise RuntimeError(f"{item['day']}: registration failed: {result}")
        engine.begin_deferred_ledger_writes()
        mode = engine.state["modes"][market]
        if item.get("nontrade_tick_receipt"):
            mode["nontrade_settlement_count"] = 0
            mode["nontrade_settlement_shares"] = 0
        # This is an explicitly re-played historical session. An inherited
        # terminal cash-mark cache must not suppress this journal's 13:30 row.
        mode.pop("terminal_curve_mark", None)
        mode["opening_repair"] = {
            "contract": reason, "original_signal_id": item["summary"]["opening_repair_of_signal_id"],
            "original_signal_at": item["summary"]["signal_started_at"],
            "regenerated_artifact_at": item["summary"]["generated_at"],
            "recorded_at": datetime.now(TAIPEI).isoformat(),
            "effective_entry_at": item["observed"].isoformat(),
            "simulation_only": True, "live_opening_slo_claim": False,
            "original_weights_preserved": item["summary"].get("original_weights_preserved", False),
        }
        if item["summary"].get("replay_signal_started_at_basis") == "simulated_session_coordinate_not_observed_signal":
            mode["opening_repair"].update(original_signal_at=None,
                  source_inference_started_at=item["summary"].get("source_signal_started_at"),
                  simulated_signal_at=item["summary"]["signal_started_at"])
        # The entry price is VWAP; the initial asset mark is that same completed
        # minute's Close, with net-liquidation fees, not merely the entry price.
        engine._mark_mode(market, item["observed"], _historical_minute_valuation_quotes(
            mode, item["bars"], observed=item["observed"]), append_history=True)
        def closing():
            if reason not in {PUBLISHED_SESSION_CONTRACT, CURRENT_SESSION_PUBLISHED_CONTRACT}:
                _require_no_known_delayed_closing_trade(
                    engine.state["modes"][market], item["bars"], item["day"]
                )
            quotes, proof = _close_quotes(engine, {market: spec}, trading_date=item["day"],
                quote_at=datetime.combine(item["day"], time(13, 30), tzinfo=TAIPEI),
                twse_daily_ohlcv_path=DEFAULT_TWSE_DAILY_OHLCV_PATH,
                tpex_daily_ohlcv_path=DEFAULT_TPEX_DAILY_OHLCV_PATH,
                official_raw_root=item["rule_data_dir"] / "raw")
            if reason in {PUBLISHED_SESSION_CONTRACT, CURRENT_SESSION_PUBLISHED_CONTRACT}:
                item["delayed_close_quotes"] = _separate_delayed_auction_quotes(
                    engine.state["modes"][market], item["bars"], item["bar_proof"]["source_files"],
                    item["day"], quotes)
                proof["delayed_auction_symbols"] = sorted(item["delayed_close_quotes"])
                if item.get("nontrade_tick_receipt"):
                    settlement = _settle_missing_close_nontrade(
                        engine, engine.state["modes"][market], item, quotes)
                    proof["nontrade_settlement"] = settlement
            item["closing_proof"] = proof
            return quotes
        remaining_revisions = {revision["observed"]: revision for revision in item.get("revisions", [])}
        consumed_revisions = []
        def update_targets(observed):
            revision = remaining_revisions.pop(observed, None)
            if revision is None:
                return
            status = engine.register_signal(spec=spec, summary=revision["summary"],
                signal_rows=revision["rows"], quotes={}, eligibility=item["eligibility"],
                eligibility_coverage=item["coverage"], now=observed, counterfactual_open_replay=True)
            if status != "registered":
                raise RuntimeError(f"published revision {revision['summary']['signal_id']}: {status}")
            consumed_revisions.append(revision["summary"]["published_revision_replay"]["source_signal_id"])
        _replay_historical_intraday(engine, markets=[market], bars=item["bars"],
            trading_date=item["day"], end_at=item["end_at"],
            terminal_close_quote_provider=closing if (item["day"] < datetime.now(TAIPEI).date()
                or reason in {MISSING_SESSION_CONTRACT, *PUBLISHED_SESSION_CONTRACTS,
                              CURRENT_SESSION_PUBLISHED_CONTRACT}) else None,
            research_source_context=(item["research_source_context"]
                if spec.research_short_limit_up_close_penalty_rate else None),
            **({"before_completed_minute": update_targets} if item.get("revisions") else {}))
        if remaining_revisions:
            raise RuntimeError("published revisions were not completely replayed")
        persisted_at = datetime.combine(item["day"], item["end_at"], tzinfo=TAIPEI)
        if item.get("delayed_close_quotes"):
            persisted_at = datetime.combine(item["day"], time(13, 33), tzinfo=TAIPEI)
            engine.process_quotes(quotes=item["delayed_close_quotes"], now=persisted_at,
                                  markets=[market], persist=False)
            item["delayed_auction_event_at"] = persisted_at.isoformat()
        if mode.get("nontrade_settlement_count"):
            # Flat accounting inventory is not evidence that every exit was
            # filled, even if the normal terminal routine made the mode flat.
            mode["execution_evidence_complete"] = False
        engine.flush_deferred_ledger_writes()
        engine._persist(persisted_at)
        mode = engine.state["modes"][market]
        if item["end_at"] == time(13, 30) and int(mode["open_position_count"]):
            raise RuntimeError(f"{item['day']}: completed replay not flat")
        accepted.append({"session_date": str(item["day"]), "signal_id": mode["signal_id"],
                         "entry_requested_shares": mode.get("entry_requested_shares"),
                         "entry_filled_shares": mode.get("entry_filled_shares"),
                         "total_equity_twd": mode["total_equity_twd"],
                         "cumulative_realized_net_pnl_twd": mode["cumulative_realized_net_pnl_twd"],
                         "open_position_count": mode["open_position_count"],
                         "completed_through": item["end_at"].isoformat(),
                         **({"delayed_auction_event_at": item["delayed_auction_event_at"]}
                            if item.get("delayed_auction_event_at") else {}),
                         "closing_proof": item.get("closing_proof"),
                         "eligibility_source_proof": item.get("rule_proof"),
                         **({"later_revisions_applied": len(consumed_revisions),
                             "original_revision_signal_ids": consumed_revisions} if item.get("revisions") else {})})
    return accepted


def _settle_missing_close_nontrade(engine, mode: dict, item: dict, terminal_quotes: dict) -> dict:
    """Book explicitly authorized residuals without adding order/fill rows.

    A missing closing-minute observation is not evidence of a closing fill.
    Record the source's actual last-observation clock separately from the
    assumed 13:30 bookkeeping clock; preserve any genuine earlier partial exit.
    """
    day = item["day"]
    at = datetime.combine(day, time(13, 30), tzinfo=TAIPEI)
    key = at.isoformat(timespec="minutes")
    positions = [p for p in (mode.get("positions") or {}).values()
                 if int(p.get("signed_shares") or 0)
                 and str(p.get("symbol") or "") not in (item.get("delayed_close_quotes") or {})
                 and key not in (item["bars"].get(str(p.get("symbol") or "")) or {})]
    if not positions:
        return {"contract": NONTRADE_CONTRACT, "position_count": 0, "settled_shares": 0,
                "simulation_only": True, "exchange_fill": False, "broker_fill": False}
    symbols = {str(p["symbol"]) for p in positions}
    official = {}
    for symbol in symbols:
        evidence = (terminal_quotes.get(symbol) or {}).get("session_close_evidence") or {}
        if (evidence.get("session_date") != str(day) or evidence.get("symbol") != symbol
                or evidence.get("price_basis") != "official_session_close"
                or evidence.get("source") not in {"twse_official_daily_close", "tpex_official_daily_close"}
                or not evidence.get("source_path") or _sha256(Path(evidence["source_path"])) != evidence.get("source_sha256")):
            raise RuntimeError(f"{day}/{symbol}: missing pinned traded official close evidence")
        official[symbol] = float(evidence["price"])
    observed, pins = load_pinned_finmind_ticks(Path(item["nontrade_tick_receipt"]),
                                                day=day, symbols=symbols, official_closes=official)
    staged = []
    for p in positions:
        symbol = str(p["symbol"])
        reference = observed[symbol]
        expense = None
        if int(p["signed_shares"]) < 0 and mode.get("research_short_limit_up_close_penalty_rate"):
            proof = terminal_quotes[symbol]["session_close_evidence"]
            price = float(proof["price"])
            upper = float(p["upper_limit"])
            context = item["research_source_context"]
            target = {symbol: {"price": price, "upper_limit": upper,
                               "official_close_evidence": proof}}
            quote = _research_terminal_contexts_from_loaded(
                observed=at, targets=target,
                limit_path=Path(context["price_limit_path"]),
                limit_sha=context["price_limit_sha256"],
                bars=item["bars"], coverage=item["bar_proof"])[symbol]
            expense = engine._research_terminal_expense(mode, p, price=price,
                proof=proof, quote=quote, effective_at=at)
            if expense["cost"]["amount_twd"] != 0:
                raise RuntimeError(f"{day}/{symbol}: nontrade research cost is not verified zero")
        staged.append((p, symbol, reference, expense))
    settled_shares = 0
    zero_cost_symbols = []
    for p, symbol, reference, expense in staged:
        quantity = abs(int(p["signed_shares"]))
        apply_nontrade_observation(engine, mode, p, day=day, reference=reference,
            official_evidence=terminal_quotes[symbol]["session_close_evidence"],
            research_close_expense=expense)
        settled_shares += quantity
        if expense is not None:
            zero_cost_symbols.append(symbol)
        terminal_quotes.pop(symbol, None)
    item["nontrade_source_pins"] = pins
    return {"contract": NONTRADE_CONTRACT, "position_count": len(positions), "settled_shares": settled_shares,
            "symbols": sorted(symbols), "research_zero_cost_proven_symbols": sorted(zero_cost_symbols),
            "source_pins": pins, "simulation_only": True,
            "exchange_fill": False, "broker_fill": False}


def _require_no_known_delayed_closing_trade(mode: dict, bars: dict, day: date) -> None:
    """Do not use a known 13:33 auction as an executable 13:30 close.

    A 13:33 positive-volume bar is evidence of a delayed closing trade, not a
    13:30 quote. The existing completed-session replay ends at 13:30, so open
    affected positions require a later-settlement-aware replay before apply.
    A missing 13:33 bar does not independently prove no delay.
    """
    key = datetime.combine(day, time(13, 33), tzinfo=TAIPEI).isoformat(timespec="minutes")
    delayed = sorted({str(position.get("symbol") or "")
        for position in (mode.get("positions") or {}).values()
        if int(position.get("signed_shares") or 0)
        and key in (bars.get(str(position.get("symbol") or "")) or {})})
    if delayed:
        raise RuntimeError(
            f"{day}: 13:33 delayed closing trade cannot be settled at 13:30: {delayed}"
        )


def _separate_delayed_auction_quotes(mode: dict, bars: dict, source_files: list[dict],
                                    day: date, terminal_quotes: dict) -> dict:
    """Defer only source-verified 13:33 bars; never backdate their prices."""
    key = datetime.combine(day, time(13, 33), tzinfo=TAIPEI).isoformat(timespec="minutes")
    ordinary = datetime.combine(day, time(13, 30), tzinfo=TAIPEI).isoformat(timespec="minutes")
    held = {str(position.get("symbol") or "") for position in (mode.get("positions") or {}).values()
            if int(position.get("signed_shares") or 0)}
    delayed = {}
    for symbol in sorted(held):
        bar = (bars.get(symbol) or {}).get(key)
        if bar is None:
            continue
        if ordinary in (bars.get(symbol) or {}):
            raise RuntimeError(f"{day}/{symbol}: ambiguous 13:30 and 13:33 closing observations")
        candidates = [item for item in source_files if symbol in (item.get("symbols") or [])]
        if len(candidates) != 1:
            raise RuntimeError(f"{day}/{symbol}: delayed auction source ownership is ambiguous")
        candidate = candidates[0]
        path = Path(candidate["path"]).resolve(strict=True)
        if _sha256(path) != candidate.get("sha256"):
            raise RuntimeError(f"{day}/{symbol}: delayed auction source changed")
        frame = pl.read_parquet(path).filter(pl.col("symbol") == symbol)
        def local_clock(row):
            stamp = row.get("ts")
            if not isinstance(stamp, datetime):
                return None
            return stamp.replace(tzinfo=TAIPEI) if stamp.tzinfo is None else stamp.astimezone(TAIPEI)
        matching = [row for row in frame.to_dicts() if (stamp := local_clock(row)) is not None
                    and stamp.date() == day and stamp.time() == time(13, 33)]
        if len(matching) != 1:
            raise RuntimeError(f"{day}/{symbol}: exact delayed auction source row missing")
        row = matching[0]
        close, volume = float(bar["close"]), float(bar["volume_shares"])
        if (not math.isfinite(close) or close <= 0 or not math.isfinite(volume) or volume <= 0
                or not math.isclose(float(row["Close"]), close, rel_tol=0, abs_tol=1e-9)
                or not math.isclose(float(row["volume_shares"]), volume, rel_tol=0, abs_tol=1e-6)):
            raise RuntimeError(f"{day}/{symbol}: delayed auction bar differs from its source")
        quote = terminal_quotes.get(symbol) or {}
        official = quote.get("session_close_evidence") or {}
        try:
            official_price = float(official.get("price"))
        except (TypeError, ValueError):
            official_price = math.nan
        if not math.isclose(official_price, close, rel_tol=0, abs_tol=1e-9):
            raise RuntimeError(f"{day}/{symbol}: delayed auction differs from official closing price")
        stamp = datetime.combine(day, time(13, 33), tzinfo=TAIPEI)
        delayed[symbol] = {**quote, "delayed_paper_auction": {
            "contract": DELAYED_AUCTION_PAPER_REPLAY_CONTRACT, "session_date": str(day),
            "symbol": symbol, "source_minute_at": stamp.isoformat(), "observed_close": close,
            "volume_shares": volume, "source_path": str(path), "source_sha256": candidate["sha256"],
            "clock_basis": "historical_source_minute_label_not_broker_match"}}
        terminal_quotes.pop(symbol, None)
    return delayed


def _curve_proof(path: Path, market: str, sessions: list[dict], *, require_unique: bool = False) -> list[dict]:
    points = {str(item["day"]): {} for item in sessions}
    with open_paper_journal(path, "r", encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            stamp = str(row.get("minute") or "")
            if row.get("market") == market and stamp[:10] in points:
                at = stamp[:16]
                seen = points[stamp[:10]]
                if require_unique and at in seen:
                    raise RuntimeError(f"duplicate completed replay minute: {market}/{at}")
                seen[at] = row
    proof = []
    for item in sessions:
        count = (item["end_at"].hour-9)*60+item["end_at"].minute
        expected = {(item["observed"]+timedelta(minutes=i)).isoformat(timespec="minutes")[:16]
                    for i in range(count)}
        if item.get("delayed_auction_event_at"):
            expected.add(str(item["delayed_auction_event_at"])[:16])
        actual = set(points[str(item["day"])])
        if actual != expected:
            raise RuntimeError(f"{item['day']}: minute curve mismatch {len(actual)}/{len(expected)}")
        proof.append({"session_date": str(item["day"]), "unique_minute_points": len(actual),
                      "expected_minute_points": len(expected), "start": "09:01",
                      "end": item["end_at"].strftime("%H:%M"),
                      **({"delayed_auction_event_at": item["delayed_auction_event_at"]}
                         if item.get("delayed_auction_event_at") else {})})
    return proof


def prepare(args) -> dict:
    root = args.operation_root.resolve()
    manifest_path = root / "ledger_repair_manifest.json"
    if manifest_path.exists():
        raise FileExistsError("repair manifest exists; inspect/verify it before another operation")
    published = getattr(args, "published_revisions", False)
    provisional = getattr(args, "provisional_incomplete_minute_data", False)
    nontrade_receipt = getattr(args, "nontrade_tick_receipt", None)
    if provisional and not published:
        raise ValueError("incomplete-minute authorization applies only to published-revision replay")
    if nontrade_receipt and (not published or not provisional or args.market not in {
            "tw_day_trade_100m", "tw_day_trade_v8_annual_log_cash",
            "tw_day_trade_unit_mgda_2m_20261103", "tw_day_trade_unit_mgda"}):
        raise ValueError("nontrade settlement requires an explicitly selected provisional mode")
    single_counterfactual = not published and bool(getattr(args, "append_missing_session", False))
    spec, live = (_spec(args.market, args.markets_dir, args.live_dir, True) if published
                  else _spec(args.market, args.markets_dir, args.live_dir,
                             **({"single_counterfactual": True} if single_counterfactual else {})))
    mode = _object(args.live_dir / "state.json")["modes"][args.market]
    preserve_original = getattr(args, "preserve_original_signal", False)
    current_source_blocked = getattr(args, "repair_current_session", False)
    if current_source_blocked and (not published or preserve_original or getattr(args, "append_missing_session", False)):
        raise ValueError("current-session repair requires published revisions only")
    append_missing = getattr(args, "append_missing_session", False) or (published and not current_source_blocked)
    if append_missing and preserve_original:
        raise ValueError("missing-session append cannot rearm an original signal")
    paths = sorted(args.signal_summary, key=lambda path: _object(path)["asof_date"])
    plan = None
    explicit_completed_append = append_missing and bool(getattr(args, "session_date", None))
    target_day = (_requested_completed_day(args) if published or explicit_completed_append
                  else datetime.now(TAIPEI).date())
    if published:
        if paths or preserve_original:
            raise ValueError("published revision repair cannot collapse to a supplied single signal")
        plan = _object(root / "published_revision_plan.json")
        if plan.get("session_date") != str(target_day):
            raise RuntimeError("published revision plan is for another session")
        if plan["plan_sha256"] != _published_revision_inventory(
                spec, target_day, current_source_blocked=current_source_blocked)["plan_sha256"]:
            raise RuntimeError("published revision plan/source membership changed; re-inventory")
        paths = [Path(plan["versions"][0]["summary_path"])]
    prior_terminal = None
    if append_missing:
        if len(paths) != 1 or str(_object(paths[0])["asof_date"])[:10] != str(target_day):
            raise RuntimeError("missing-session append requires the selected completed session")
        prior_terminal = _require_missing_session_target(mode, target_day,
                                                        events_path=args.live_dir / "events.jsonl")
    elif current_source_blocked:
        if len(paths) != 1 or str(_object(paths[0])["asof_date"])[:10] != str(target_day):
            raise RuntimeError("current-session published repair requires the consumed session's original signal")
        _require_current_source_blocked_target(mode, target_day)
    else:
        _require_empty_target(mode, preserve_original_signal=preserve_original)
    contract = (CURRENT_SESSION_PUBLISHED_CONTRACT if current_source_blocked else
                PUBLISHED_SESSION_CONTRACT if published else MISSING_SESSION_CONTRACT if append_missing else
                ORIGINAL_SIGNAL_CONTRACT if preserve_original else CONTRACT)
    manifest = {"schema_version": 2 if preserve_original else 1, "contract": contract, "simulation_only": True,
                "preserve_original_signal": preserve_original,
                "append_missing_session": append_missing,
                "single_counterfactual": single_counterfactual,
                "repair_current_session": current_source_blocked,
                "published_revisions": published,
                "provisional_minute_source_coverage": bool(provisional),
                "nontrade_tick_receipt": str(nontrade_receipt.resolve(strict=True)) if nontrade_receipt else None,
                "spec_sha256": _spec_digest(spec),
                "production_order_possible": False, "market": args.market,
                "live_dir": str(args.live_dir.resolve()), "operation_root": str(root),
                "price_limit_dir": str(getattr(args, "price_limit_dir", ROOT / "artifacts/live/tw_price_limits").resolve()),
                "finmind_price_limit_source_root": str(args.finmind_price_limit_source_root.resolve())
                    if getattr(args, "finmind_price_limit_source_root", None) else None,
                "created_at": datetime.now(TAIPEI).isoformat(), "anchor": _anchor(mode),
                "finmind_replay_source_roots": [str(path.resolve()) for path in
                                                getattr(args, "finmind_replay_source_root", [])],
                "minute_roots": [str(path.resolve()) for path in
                                 (*getattr(args, "finmind_replay_source_root", []),
                                  *getattr(args, "minute_data_root", []), *DEFAULT_MINUTE_DATA_ROOTS)], "sessions": []}
    if published:
        manifest["published_revision_plan"] = plan
    if prior_terminal is not None:
        manifest["prior_completed_replay_orders"] = prior_terminal
    if preserve_original and (len(paths) != 1 or str(mode["session_date"]) != str(datetime.now(TAIPEI).date())
                              or datetime.now(TAIPEI).time() < time(13, 31)):
        raise RuntimeError("original-signal repair is scoped to one completed current-session replay")
    for path in paths:
        summary = _object(path)
        day = date.fromisoformat(str(summary["asof_date"])[:10])
        if _has_live_fill(args.live_dir, args.market, str(day)):
            raise RuntimeError(f"{day}: live target has existing fills")
        if published:
            first = plan["versions"][0]
            original = {**first, "config_fingerprint": summary["config_fingerprint"],
                "checkpoint_fingerprint": summary["checkpoint_fingerprint"], "generated_at": summary["generated_at"]}
            original_id = original["signal_id"]
        elif append_missing:
            original = _missing_session_proof(spec, day, path)
            original_id = original["signal_id"]
        elif day == datetime.now(TAIPEI).date():
            original_id = str(mode["signal_id"])
        else:
            original_id = str(_object(args.live_dir/"position_history"/str(day)/f"{args.market}.json")["signal_id"])
        if not append_missing and not current_source_blocked:
            original = _source_block_proof(spec, day, original_id, preserve_original_signal=preserve_original)
        if preserve_original and (day != datetime.now(TAIPEI).date() or path.resolve() != Path(original["summary_path"])):
            raise RuntimeError("original-signal repair must use the exact consumed original artifact")
        token = uuid.uuid4().hex[:12]
        manifest["sessions"].append({"session_date": str(day), "summary_path": str(path.resolve()),
                                     "repair_signal_id": (f"{original_id}:published-minute-repair:{token}" if published
                                                          else f"{original_id}:minute-repair:{token}"),
                                     "repair_token": token, "original": original})
    if not manifest["sessions"] or (not append_missing and manifest["sessions"][-1]["session_date"] != mode["session_date"]):
        raise ValueError("repair must end at the current empty session")
    if len({row["session_date"] for row in manifest["sessions"]}) != len(manifest["sessions"]):
        raise ValueError("duplicate repair session")
    sessions, pins = _prepared_sessions(manifest, spec, live, fetch_current=True)
    candidate = args.live_dir.with_name(args.live_dir.name+f".opening-repair-{uuid.uuid4().hex}.candidate")
    candidate.mkdir()
    _write_private_paper_seed(candidate, args.market, mode)
    candidate_engine = _ScopedRepairEngine(candidate, publication_clock=lambda: datetime.now(TAIPEI))
    accepted = _execute(candidate_engine, spec, sessions, reason=contract,
                        prior_events_path=args.live_dir / "events.jsonl",
                        promoted_prior_mode=mode if prior_terminal is not None else None)
    if preserve_original and (accepted[0]["entry_requested_shares"] != int(mode["entry_requested_shares"])
                              or accepted[0]["entry_filled_shares"] != accepted[0]["entry_requested_shares"]):
        raise RuntimeError("original-signal replay did not complete the same requested whole-lot target")
    curves = (_curve_proof(candidate/"marks.jsonl", args.market, sessions, require_unique=True)
              if published else _curve_proof(candidate/"marks.jsonl", args.market, sessions))
    if published:
        from stockagent.live.tw_day_trade_service_sync import committed_paper_read_guard, load_service_sync
        from scripts.verify_tw_day_trade_scoped_repair import (
            verify_published_fill_accounting, verify_minute_source_coverage,
        )
        # Validate the consumer's real contract during preparation, before a
        # later scheduled apply allocates space or requests a service stop.
        with committed_paper_read_guard(candidate):
            state = _object(candidate / "state.json")
            receipt = load_service_sync(candidate)
            if any(snapshot.get("simulation_only") is not True
                   or snapshot.get("production_order_possible") is not False
                   for snapshot in (state, receipt)):
                raise RuntimeError("scoped candidate is not explicitly paper-only")
        with open_paper_journal(candidate / "fills.jsonl") as handle:
            fills = [json.loads(line) for line in handle if line.endswith(b"\n")]
        with open_paper_journal(candidate / "events.jsonl") as handle:
            nontrade_events = [row for line in handle if line.endswith(b"\n")
                               if (row := json.loads(line)).get("event") == "nontrade_last_observed_accounting_settlement"]
        manifest["candidate_fill_accounting"] = verify_published_fill_accounting(
            candidate_engine.state["modes"][args.market], fills, day=str(sessions[0]["day"]),
            plan=plan, bars=sessions[0]["bars"],
            prior_realized=float(manifest["anchor"]["cumulative_realized_net_pnl_twd"]),
            terminal_close_sources=(accepted[0].get("closing_proof") or {}).get("terminal_close_sources", []),
            minute_source_files=sessions[0]["bar_proof"]["source_files"],
            nontrade_events=nontrade_events,
            require_observed_terminal_minute=bool(provisional))
        with open_paper_journal(candidate / "marks.jsonl") as handle:
            marks = [json.loads(line) for line in handle if line.endswith(b"\n")]
        manifest["candidate_minute_source_coverage"] = verify_minute_source_coverage(
            candidate_engine.state["modes"][args.market], marks, market=args.market,
            day=str(sessions[0]["day"]), source_files=sessions[0]["bar_proof"]["source_files"],
            allow_unverified_gaps=bool(provisional), bars=sessions[0]["bars"] if provisional else None)
        manifest["candidate_files_sha256"] = {name: _sha256(candidate / name) for name in
            ("state.json", "signals.jsonl", "orders.jsonl", "fills.jsonl", "marks.jsonl", "events.jsonl")}
    for item in accepted:
        for source in (item.get("closing_proof") or {}).get("terminal_close_sources", []):
            pins.append({"path": source["path"], "sha256": source["sha256"]})
    for item in sessions:
        pins.extend(item.get("nontrade_source_pins") or [])
    for source in (args.markets_dir / f"{args.market}.yaml", Path(spec.config_path)):
        pins.append({"path": str(source.resolve()), "sha256": _sha256(source)})
    if preserve_original or append_missing or current_source_blocked:
        for source in (Path(__file__), ROOT/"scripts/rebuild_tw_day_trade_open_price_replay.py",
                       ROOT/"stockagent/live/tw_day_trade_simulation.py", Path(spec.checkpoint_path),
                       *((ROOT/"stockagent/live/tw_day_trade_nontrade.py",) if nontrade_receipt else ()),
                       *((ROOT/"scripts/verify_tw_day_trade_scoped_repair.py",) if published else ())):
            pins.append({"path": str(source.resolve()), "sha256": _sha256(source)})
    _assert_source_pins(pins)
    manifest.update({"candidate_dir": str(candidate.resolve()), "source_pins": pins,
                     "candidate_sessions": accepted, "minute_curves": curves,
                     "candidate_final_outcome": _outcome(candidate_engine.state["modes"][args.market]),
                     "status": "candidate_validated_not_applied"})
    _atomic_json(manifest_path, manifest)
    return {key: manifest[key] for key in ("status", "market", "candidate_dir", "candidate_sessions", "minute_curves")}


def apply(args) -> dict:
    with control_lease(owner=f"scoped-minute-repair:{args.market}", timeout_seconds=0.0):
        return _apply_locked(args)


def _apply_cutoff(manifest: dict, sessions: list[dict]) -> datetime:
    """Use pinned completed-session time for historical appends, not a live capture."""
    capture = manifest.get("current_capture") or {}
    if manifest.get("append_missing_session") is True:
        if len(sessions) != 1 or sessions[0]["end_at"] != time(13, 30):
            raise RuntimeError("historical append requires one complete 13:30 session")
        cutoff = datetime.combine(sessions[0]["day"], sessions[0]["end_at"], tzinfo=TAIPEI)
        if capture and datetime.fromisoformat(capture["completed_through"]) != cutoff:
            raise RuntimeError("historical capture cutoff differs from the pinned session")
        return cutoff
    if not capture.get("completed_through"):
        raise RuntimeError("current-session repair lacks a pinned capture cutoff")
    cutoff = datetime.fromisoformat(capture["completed_through"])
    if len(sessions) != 1 or cutoff.date() != sessions[0]["day"]:
        raise RuntimeError("capture cutoff belongs to another session")
    return cutoff


def _apply_locked(args) -> dict:
    path = args.operation_root.resolve()/"ledger_repair_manifest.json"
    manifest = _object(path)
    if manifest["status"] != "candidate_validated_not_applied":
        raise RuntimeError("only a newly validated candidate can be applied; inspect interrupted receipts")
    if manifest["market"] != args.market or manifest["live_dir"] != str(args.live_dir.resolve()):
        raise ValueError("repair target identity mismatch")
    spec, live = (_spec(args.market, args.markets_dir, args.live_dir, True) if manifest.get("published_revisions")
                  else _spec(args.market, args.markets_dir, args.live_dir,
                             **({"single_counterfactual": True} if manifest.get("single_counterfactual") is True else {})))
    if manifest.get("spec_sha256") and _spec_digest(spec) != manifest["spec_sha256"]:
        raise RuntimeError("repair execution configuration changed after candidate preparation")
    _assert_source_pins(manifest["source_pins"])
    sessions, pins = _prepared_sessions(manifest, spec, live, fetch_current=False)
    _assert_source_pins(pins)
    cutoff = _apply_cutoff(manifest, sessions)
    preserve_original = manifest.get("preserve_original_signal") is True
    append_missing = manifest.get("append_missing_session") is True
    current_source_blocked = manifest.get("repair_current_session") is True
    replay_day = sessions[0]["day"] if len(sessions) == 1 else None
    completed_at = (datetime.combine(replay_day, time(13, 31), tzinfo=TAIPEI)
                    if replay_day is not None else None)
    completed_replay = (((preserve_original and manifest.get("contract") == ORIGINAL_SIGNAL_CONTRACT)
                         or (append_missing and manifest.get("contract") in {MISSING_SESSION_CONTRACT, *PUBLISHED_SESSION_CONTRACTS})
                         or (current_source_blocked and manifest.get("contract") == CURRENT_SESSION_PUBLISHED_CONTRACT))
                        and replay_day is not None and completed_at <= datetime.now(TAIPEI)
                        and (not preserve_original or replay_day == datetime.now(TAIPEI).date())
                        and cutoff == datetime.combine(replay_day, time(13, 30), tzinfo=TAIPEI)
                        and sessions[0]["end_at"] == time(13, 30))
    if datetime.now(TAIPEI)-cutoff > timedelta(minutes=3) and not completed_replay:
        raise RuntimeError("current-session candidate is stale; refresh sources and revalidate before applying")
    active = subprocess.run(["systemctl", "is-active", "--quiet", SERVICE]).returncode == 0
    lock = None
    try:
        if active:
            subprocess.run(["systemctl", "stop", SERVICE], check=True)
        lock = _acquire_engine_lock(args.live_dir)
        engine = _ScopedRepairEngine(args.live_dir, publication_clock=lambda: datetime.now(TAIPEI))
        mode = engine.state["modes"][args.market]
        if append_missing:
            prior_terminal = _require_missing_session_target(
                mode, sessions[0]["day"], events_path=args.live_dir / "events.jsonl")
            if prior_terminal != manifest.get("prior_completed_replay_orders"):
                raise RuntimeError("prior terminal-order evidence changed after candidate preparation")
        elif current_source_blocked:
            _require_current_source_blocked_target(mode, sessions[0]["day"])
        else:
            _require_empty_target(mode, preserve_original_signal=preserve_original)
        if _anchor(mode) != manifest["anchor"]:
            raise RuntimeError("target economic state advanced after candidate preparation")
        for item in sessions:
            if engine._session_has_fill(args.market, str(item["day"])):
                raise RuntimeError("target received fills after preparation")
        before = deepcopy(engine.state)
        others = {key: _digest(value) for key,value in before["modes"].items() if key != args.market}
        _atomic_json(args.operation_root/"state_before_apply.json", before)
        histories = {}
        for item in sessions:
            history = args.live_dir / "position_history" / str(item["day"]) / f"{args.market}.json"
            if history.is_file():
                histories[str(item["day"])] = _object(history)
        _atomic_json(args.operation_root/"position_history_before_apply.json", histories)
        manifest["journal_prefix_bytes"] = {name: (args.live_dir/name).stat().st_size for name in
                                            ("signals.jsonl", "orders.jsonl", "fills.jsonl", "marks.jsonl", "events.jsonl")}
        manifest.update({"status": "applying", "apply_started_at": datetime.now(TAIPEI).isoformat()})
        _atomic_json(path, manifest)
        accepted = _execute(engine, spec, sessions, reason=manifest.get("contract", CONTRACT))
        if _outcome(engine.state["modes"][args.market]) != manifest["candidate_final_outcome"]:
            raise RuntimeError("applied economics differ from validated candidate")
        if others != {key: _digest(value) for key,value in engine.state["modes"].items() if key != args.market}:
            raise RuntimeError("non-target market state changed during scoped repair")
        manifest.update({"status": "applied", "applied_at": datetime.now(TAIPEI).isoformat(),
                         "applied_sessions": accepted, "non_target_modes_unchanged": True,
                         "original_journals_retained": True})
        _atomic_json(path, manifest)
    except Exception as exc:
        if manifest.get("status") == "applying":
            manifest.update({"status": "apply_interrupted_requires_audit",
                             "failed_at": datetime.now(TAIPEI).isoformat(),
                             "error_type": type(exc).__name__, "error": str(exc)})
            _atomic_json(path, manifest)
        raise
    finally:
        if lock is not None:
            lock.close()
        if active:
            subprocess.run(["systemctl", "start", SERVICE], check=True)
    return {key: manifest[key] for key in ("status", "applied_at", "applied_sessions", "non_target_modes_unchanged")}


def recover_interrupted(args) -> dict:
    """Recover only this tool's interrupted append, via an isolated exchange.

    No live journal is truncated or edited. The entire interrupted directory
    survives as rollback evidence; pre-operation journal bytes are retained in
    the reconstructed directory. Existing unrelated account economics must
    still equal the saved pre-apply state.
    """
    from scripts.promote_tw_day_trade_replay import _exchange_directories
    from scripts.verify_tw_day_trade_scoped_repair import prefix_sha256

    root = args.operation_root.resolve()
    path = root / "ledger_repair_manifest.json"
    original = _object(path)
    recoverable_contract = (original.get("append_missing_session") is True
        and (original.get("contract") in {MISSING_SESSION_CONTRACT, *PUBLISHED_SESSION_CONTRACTS}
             or (original.get("contract") is None and original.get("published_revisions") is not True))) or (
        original.get("repair_current_session") is True
        and original.get("contract") == CURRENT_SESSION_PUBLISHED_CONTRACT)
    if (original.get("status") != "apply_interrupted_requires_audit"
            or not recoverable_contract
            or original.get("market") != args.market
            or original.get("live_dir") != str(args.live_dir.resolve())
            or (root / "interrupted_manifest.json").exists()):
        raise RuntimeError("recovery requires one exact, previously unaudited interrupted completed-session append")
    before = _object(root / "state_before_apply.json")
    baseline = _object(root / "journal_prefix_baseline.json")
    revised = deepcopy(original)
    revisions = []
    allowed_code = {Path(__file__).resolve(), (ROOT / "scripts/rebuild_tw_day_trade_open_price_replay.py").resolve()}
    for pin in revised["source_pins"]:
        source = Path(pin["path"])
        current = _sha256(source)
        if current != pin["sha256"]:
            if source.resolve() not in allowed_code:
                raise RuntimeError(f"interrupted recovery source changed: {source}")
            revisions.append({"path": str(source), "previous_sha256": pin["sha256"], "sha256": current})
            pin["sha256"] = current
    _assert_source_pins(revised["source_pins"])
    spec, live = (_spec(args.market, args.markets_dir, args.live_dir, True) if original.get("published_revisions")
                  else _spec(args.market, args.markets_dir, args.live_dir,
                                 **({"single_counterfactual": True} if original.get("single_counterfactual") is True else {})))
    if _spec_digest(spec) != original["spec_sha256"]:
        raise RuntimeError("interrupted recovery changed execution configuration")
    sessions, pins = _prepared_sessions(revised, spec, live, fetch_current=False)
    _assert_source_pins(pins)
    candidate = args.live_dir.with_name(args.live_dir.name + f".recovery-{uuid.uuid4().hex}.candidate")
    active = subprocess.run(["systemctl", "is-active", "--quiet", SERVICE]).returncode == 0
    lock = None
    with control_lease(owner=f"interrupted-minute-repair:{args.market}", timeout_seconds=0.0):
        try:
            if active:
                subprocess.run(["systemctl", "stop", SERVICE], check=True)
            lock = _acquire_engine_lock(args.live_dir)
            state = _object(args.live_dir / "state.json")
            for market, mode in state["modes"].items():
                if mode.get("ledger_state_divergence") or any(int(p.get("signed_shares") or 0)
                        for p in (mode.get("positions") or {}).values()):
                    raise RuntimeError(f"recovery requires reconciled flat accounts: {market}")
                if market != args.market and _anchor(mode) != _anchor(before["modes"][market]):
                    raise RuntimeError(f"non-target account advanced after interrupted append: {market}")
            if state["modes"][args.market].get("signal_id") != sessions[0]["summary"]["signal_id"]:
                raise RuntimeError("interrupted target has a different accepted decision")
            for name, proof in baseline["journals"].items():
                if prefix_sha256(args.live_dir / name, proof["prefix_bytes"]) != proof["sha256"]:
                    raise RuntimeError(f"original journal prefix changed before recovery: {name}")
            needed = sum(p.stat().st_size for p in args.live_dir.rglob("*") if p.is_file())
            if shutil.disk_usage(args.live_dir).free < needed + 1024**3:
                raise RuntimeError("insufficient disk for a recoverable isolated ledger copy")
            shutil.copytree(args.live_dir, candidate, ignore=lambda _dir, names: {
                name for name in names if name.endswith(".lock") or name.endswith(".tmp")})
            rebind_cloned_journals(args.live_dir, candidate)
            for name, proof in baseline["journals"].items():
                # This is a new isolated projection, never a live source file.
                with journal_write_transaction(candidate / name, operation="replace"), (candidate / name).open("r+b") as handle:
                    handle.truncate(original["journal_prefix_bytes"][name])
                    handle.flush()
                    os.fsync(handle.fileno())
            # Root execution/recovery watermarks must match the same original
            # journal prefix, not point into the retained failed transaction.
            _atomic_json(candidate / "state.json", deepcopy(before))
            history_before = _object(root / "position_history_before_apply.json")
            for item in sessions:
                history = candidate / "position_history" / str(item["day"]) / f"{args.market}.json"
                if str(item["day"]) in history_before:
                    _atomic_json(history, history_before[str(item["day"])])
                elif history.exists():
                    history.unlink()  # Generated failed-transaction projection; live original remains retained.
            engine = _ScopedRepairEngine(candidate, publication_clock=lambda: datetime.now(TAIPEI))
            accepted = _execute(engine, spec, sessions, reason=original.get("contract", MISSING_SESSION_CONTRACT))
            if _outcome(engine.state["modes"][args.market]) != original["candidate_final_outcome"]:
                raise RuntimeError("recovery differs from the original validated financial candidate")
            for market, mode in engine.state["modes"].items():
                if market != args.market and _anchor(mode) != _anchor(before["modes"][market]):
                    raise RuntimeError(f"recovery changed non-target account economics: {market}")
            _curve_proof(candidate / "marks.jsonl", args.market, sessions)
            for name, proof in baseline["journals"].items():
                if prefix_sha256(candidate / name, proof["prefix_bytes"]) != proof["sha256"]:
                    raise RuntimeError(f"recovery did not preserve original journal prefix: {name}")
            _assert_source_pins(revised["source_pins"])
            _atomic_json(root / "interrupted_manifest.json", original)
            _exchange_directories(args.live_dir, candidate)
            revised.update(status="applied", applied_at=datetime.now(TAIPEI).isoformat(),
                applied_sessions=accepted, non_target_modes_unchanged=True, original_journals_retained=True,
                atomic_recovery={"rollback_directory": str(candidate.resolve()),
                    "interrupted_manifest_path": str(root / "interrupted_manifest.json"),
                    "interrupted_manifest_sha256": _sha256(root / "interrupted_manifest.json"),
                    "implementation_revisions": revisions, "broker_orders": 0,
                    "original_validated_outcome_preserved": True})
            _atomic_json(path, revised)
        finally:
            if lock is not None:
                lock.close()
            if active:
                subprocess.run(["systemctl", "start", SERVICE], check=True)
    return {key: revised[key] for key in ("status", "applied_at", "applied_sessions", "atomic_recovery")}


def bridge_marks(args) -> dict:
    """Append source-backed valuation holes at replay/live handoff only.

    This never writes state, positions, fills or orders and never replaces a
    resumed live mark. An inventory/cash change requires a full audited replay,
    not this deliberately narrow mark-only fast path.
    """
    root = args.operation_root.resolve()
    receipt_path = root / "mark_bridge_receipt.json"
    if receipt_path.exists():
        return _object(receipt_path)
    manifest = _object(root / "ledger_repair_manifest.json")
    if (manifest.get("status") != "applied" or manifest["market"] != args.market
            or manifest["live_dir"] != str(args.live_dir.resolve())):
        raise RuntimeError("mark bridge requires the exact applied repair")
    minutes = _handoff_gap_minutes(args.live_dir / "marks.jsonl", manifest)
    if not minutes:
        receipt = {"status": "no_handoff_gap", "minutes": [], "orders_fills_state_untouched": True}
        _atomic_json(receipt_path, receipt)
        return receipt
    baseline = _object(Path(manifest["candidate_dir"]) / "state.json")["modes"][args.market]
    current = _object(args.live_dir / "state.json")["modes"][args.market]
    if _inventory_anchor(current) != _inventory_anchor(baseline):
        raise RuntimeError("inventory/cash changed; mark-only bridge requires a full audit")
    symbols = sorted({str(p["symbol"]) for p in baseline.get("positions", {}).values()
                      if int(p.get("signed_shares") or 0)})
    capture = root / "mark_bridge" / uuid.uuid4().hex
    capture.mkdir(parents=True)
    if symbols:
        rows, acquisition = fetch_shioaji_current_stock_minute_bars(
            symbols, trading_date=minutes[-1].date(), completed_through=minutes[-1])
        if acquisition["resolved_symbols"] != len(symbols) or acquisition["error_counts"]:
            raise RuntimeError("handoff minute acquisition incomplete")
        source = capture / f"trade_date={minutes[-1].date()}" / "data.parquet"
        source.parent.mkdir()
        pl.DataFrame(rows).write_parquet(source)
        bars, proof = _minute_bar_rows((capture,), trading_date=minutes[-1].date(), symbols=set(symbols))
    else:
        bars, acquisition, proof = {}, {}, {}
    staging = capture / "mark_projection"
    _write_private_paper_seed(staging, args.market, baseline)
    engine = TwDayTradeSimulationEngine(staging)
    for minute in minutes:
        engine._mark_mode(args.market, minute, _historical_minute_valuation_quotes(
            engine.state["modes"][args.market], bars, observed=minute), append_history=True)
    with open_paper_journal(engine.marks_path, "r", encoding="utf-8") as stream:
        bridged = [json.loads(line) for line in stream.read().splitlines()]
    if len(bridged) != len(minutes):
        raise RuntimeError("handoff bridge did not produce every requested minute")
    if _inventory_anchor(_object(args.live_dir / "state.json")["modes"][args.market]) != _inventory_anchor(baseline):
        raise RuntimeError("inventory/cash advanced during mark acquisition")
    receipt = {"status": "marks_bridged", "recorded_at": datetime.now(TAIPEI).isoformat(),
               "market": args.market, "minutes": [stamp.isoformat() for stamp in minutes],
               "acquisition": acquisition, "source_proof": proof,
               "orders_fills_state_untouched": True, "simulation_only": True}
    _atomic_json(capture / "source_receipt.json", receipt)
    _append_jsonl_many(args.live_dir / "marks.jsonl", [
        {**row, "handoff_mark_repair": True, "handoff_repair_receipt": str(capture / "source_receipt.json")}
        for row in bridged])
    _atomic_json(receipt_path, receipt)
    return receipt


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan-published-revisions", "prepare", "apply", "recover-interrupted", "bridge-marks", "status"))
    parser.add_argument("--market", default="tw_day_trade_multi_basis_22")
    parser.add_argument("--session-date", type=str,
                        help="Exact completed session for published-revision or missing-session candidate preparation.")
    parser.add_argument("--live-dir", type=Path, default=ROOT/"artifacts/live/tw_day_trade_simulation")
    parser.add_argument("--markets-dir", type=Path, default=ROOT/"services/discord_bot/markets")
    parser.add_argument("--operation-root", type=Path, required=True)
    parser.add_argument("--signal-summary", type=Path, action="append", default=[])
    parser.add_argument("--minute-data-root", type=Path, action="append", default=[],
                        help="Additional canonical collector roots, checked before default local sources.")
    parser.add_argument("--finmind-replay-source-root", type=Path, action="append", default=[],
                        help="Explicit private FinMind projection; verify native and official lineage before use.")
    parser.add_argument("--price-limit-dir", type=Path, default=ROOT / "artifacts/live/tw_price_limits",
                        help="Receipt-backed exact-session static limits; original snapshots stay untouched.")
    parser.add_argument("--finmind-price-limit-source-root", type=Path,
                        help="Verify and pin an explicitly selected private FinMind limits projection.")
    parser.add_argument("--preserve-original-signal", action="store_true",
                        help="Repair a never-filled completed minute replay without model inference or weight changes.")
    parser.add_argument("--append-missing-session", action="store_true",
                        help="Append today's missing completed session after flat prior history; never replace existing fills.")
    parser.add_argument("--published-revisions", action="store_true",
                        help="Use a pinned all-lineage published-revision plan for the missing completed session.")
    parser.add_argument("--repair-current-session", action="store_true",
                        help="Explicitly repair today's consumed, rule-source-blocked, never-ordered session after close.")
    parser.add_argument("--provisional-incomplete-minute-data", action="store_true",
                        help="Explicitly authorized published replay only: keep source gaps provisional; never fill a gap.")
    parser.add_argument("--nontrade-tick-receipt", type=Path,
                        help="Explicit authorization: non-fill bookkeeping at the last observed source trade.")
    args = parser.parse_args()
    if args.finmind_replay_source_root and args.action != "prepare":
        parser.error("--finmind-replay-source-root is selected during prepare and pinned for apply")
    if args.session_date and not ((args.published_revisions and args.action in {"plan-published-revisions", "prepare"})
                                  or (args.append_missing_session and args.action == "prepare")):
        parser.error("--session-date requires a published-revision plan or scoped missing-session preparation")
    if args.finmind_price_limit_source_root and args.action != "prepare":
        parser.error("--finmind-price-limit-source-root is selected during prepare and pinned for apply")
    if args.provisional_incomplete_minute_data and (args.action != "prepare" or not args.published_revisions):
        parser.error("--provisional-incomplete-minute-data requires prepare --published-revisions")
    if args.repair_current_session and (args.action not in {"plan-published-revisions", "prepare", "apply"}
                                       or (args.action != "apply" and not args.published_revisions)):
        parser.error("--repair-current-session requires a published-revisions plan or prepare")
    if args.nontrade_tick_receipt and (args.action != "prepare" or not args.provisional_incomplete_minute_data):
        parser.error("--nontrade-tick-receipt requires an explicitly provisional prepare")
    result = plan_published_revisions(args) if args.action == "plan-published-revisions" else prepare(args) if args.action == "prepare" else apply(args) if args.action == "apply" else recover_interrupted(args) if args.action == "recover-interrupted" else bridge_marks(args) if args.action == "bridge-marks" else _object(
        args.operation_root/"ledger_repair_manifest.json")
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
