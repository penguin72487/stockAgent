#!/usr/bin/env python3
"""Validate and atomically promote a rebuilt TW day-trade paper ledger."""

from __future__ import annotations

import argparse
import ctypes
from datetime import date, datetime, timedelta
import fcntl
import json
import math
import os
from pathlib import Path
import sys
from typing import Any, Callable, Mapping
import uuid
from zoneinfo import ZoneInfo

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.data.tw_price_rules import move_price_ticks_numpy
from stockagent.live.benchmark_history_projection import load_benchmark_projection
from stockagent.live.paper_journal import open_paper_journal
from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT
from scripts.rebuild_tw_day_trade_minute_curves import (
    MINUTE_CONTRACT as MINUTE_CURVE_CONTRACT,
    MINUTE_SESSION_POINTS as MINUTE_CURVE_SESSION_POINTS,
    historical_minute_mark_has_source,
    minute_curve_scope_failures,
)


TAIPEI = ZoneInfo("Asia/Taipei")
AT_FDCWD = -100
RENAME_EXCHANGE = 2
HYBRID_ENTRY_POLICY = "causal_best_quote_else_adverse_open_tick"
HYBRID_REPLAY_CONTRACT = (
    "retrospective_historical_best_quote_else_adverse_open_tick_counterfactual"
)
PAPER_MARKET_ENTRY_POLICY = "market_at_best_quote_else_adverse_open_tick"
PAPER_MARKET_REPLAY_CONTRACT = (
    "retrospective_historical_best_quote_market_else_adverse_open_tick_counterfactual"
)
OFFICIAL_OPEN_ENTRY_POLICY = "official_open_at_09_01"
OFFICIAL_OPEN_REPLAY_CONTRACT = (
    "retrospective_official_session_open_at_09_01_counterfactual"
)
MINUTE_VWAP_0901_ENTRY_POLICY = "official_open_signal_0900_execute_0901_vwap"
MINUTE_VWAP_0901_REPLAY_CONTRACT = (
    "retrospective_official_open_signal_at_09_00_observed_09_01_minute_vwap_counterfactual"
)
MINUTE_PRICE_0901_REPLAY_CONTRACT = (
    "retrospective_official_open_signal_at_09_00_observed_minute_price_"
    "50pct_volume_sweep_until_exit_window_nav_counterfactual_v4"
)
PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACT = (
    "retrospective_prior_paper_fill_else_09_01_minute_price_"
    "full_target_no_liquidity_claim_v1"
)
PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACT_V2 = (
    "retrospective_prior_paper_fill_else_09_01_positive_volume_minute_price_"
    "full_target_no_liquidity_claim_v2"
)
PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACTS = frozenset({
    PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACT,
    PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACT_V2,
})


def _verified_prior_paper_manifest(
    candidate: Path, receipt: dict[str, Any], failures: list[str]
) -> dict[str, dict[str, Any]]:
    """Require an immutable source snapshot that survives atomic exchange."""
    try:
        from scripts.stage_tw_day_trade_prior_paper_source import verify
        return verify(candidate, receipt)
    except (OSError, ValueError, TypeError, KeyError) as exc:
        failures.append(f"prior paper-fill manifest invalid: {exc}")
        return {}
MINUTE_PRICE_0901_REPLAY_CONTRACTS = {
    MINUTE_VWAP_0901_REPLAY_CONTRACT,
    MINUTE_PRICE_0901_REPLAY_CONTRACT,
    *PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACTS,
    "retrospective_official_open_signal_at_09_00_observed_09_01_"
    "minute_price_volume_capped_nav_counterfactual_v3",
    "retrospective_official_open_signal_at_09_00_observed_09_01_minute_price_counterfactual_v2",
}


class ReplayValidationError(RuntimeError):
    """Retain every failed gate for an inspectable, non-promotable receipt."""

    def __init__(self, failures: list[str]) -> None:
        self.failures = list(failures)
        super().__init__(
            f"replay promotion validation failed ({len(failures)} failures): "
            + "; ".join(failures[:50])
        )


def _sha256(path: Path) -> str:
    from stockagent.live.paper_validation_hash import paper_input_sha256
    return paper_input_sha256(path)


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _load_object(path: Path) -> dict[str, Any]:
    from stockagent.live.paper_mode_snapshot import read_paper_state
    payload = read_paper_state(path)
    if not isinstance(payload, dict):
        raise ValueError(f"JSON root is not an object: {path}")
    return payload


def _promotion_input_hashes(candidate: Path) -> dict[str, str]:
    """Bind the complete promoted history, not only its terminal state."""
    return {str(path.relative_to(candidate)): _sha256(path)
            for path in sorted(candidate.rglob("*"))
            if path.is_file() and not path.name.startswith(".")}


def _validate_minute_curve_coverage(
    candidate: Path,
    *,
    completed_session_dates: list[str],
    expected_markets: set[str],
    failures: list[str],
    require_carried_parity: bool = False,
) -> dict[str, Any]:
    """Require every completed replay session to ship a minute-grain curve."""

    if not completed_session_dates:
        return {
            "required": False,
            "completed_session_dates": [],
            "validated_rows": 0,
        }
    receipt_path = candidate / "minute_curve_receipt.json"
    marks_path = candidate / "marks.jsonl"
    benchmark_path = candidate / "benchmark_history.json"
    if not receipt_path.is_file():
        failures.append(
            "minute_curve_receipt.json is required for every completed replay session"
        )
        return {
            "required": True,
            "completed_session_dates": completed_session_dates,
            "validated_rows": 0,
        }
    try:
        receipt = _load_object(receipt_path)
    except (OSError, TypeError, ValueError, json.JSONDecodeError) as exc:
        failures.append(f"invalid minute_curve_receipt.json: {type(exc).__name__}:{exc}")
        return {
            "required": True,
            "completed_session_dates": completed_session_dates,
            "validated_rows": 0,
        }

    strategy = receipt.get("strategy")
    strategy = strategy if isinstance(strategy, dict) else {}
    coverage = receipt.get("coverage_after_fetch")
    coverage = coverage if isinstance(coverage, dict) else {}
    outputs = receipt.get("outputs")
    outputs = outputs if isinstance(outputs, dict) else {}
    if require_carried_parity:
        # Ledger arithmetic alone cannot detect using an execution High/Low
        # instead of the retained minute Close for inventory valuation.
        if not (
            receipt.get("carried_inventory_revalued_from_unchanged_executions") is True
            and receipt.get("independent_carried_valuation_parity_required") is True
            and receipt.get("independent_carried_valuation_parity_passed") is True
            and strategy.get("differing_original_equity_points") == 0
            and isinstance(strategy.get("maximum_original_equity_difference_twd"), (float, int))
            and 0 <= strategy["maximum_original_equity_difference_twd"] <= 1e-6
        ):
            failures.append("carried-history promotion requires independent minute valuation parity")
        fills_path = candidate / "fills.jsonl"
        if not fills_path.is_file() or receipt.get("unchanged_fills_sha256") != _sha256(fills_path):
            failures.append("carried minute valuation changed the accepted fills ledger")
    expected_rows = (
        len(completed_session_dates)
        * len(expected_markets)
        * MINUTE_CURVE_SESSION_POINTS
    )
    if receipt.get("simulation_only") is not True:
        failures.append("minute curve receipt is not simulation_only=true")
    if receipt.get("production_order_possible") is not False:
        failures.append("minute curve receipt does not prohibit production orders")
    if str(receipt.get("minute_contract") or "") != MINUTE_CURVE_CONTRACT:
        failures.append("minute curve receipt has the wrong one-minute contract")
    if receipt.get("linear_interpolation_used") is not False:
        failures.append("minute curve receipt permits linear interpolation")
    opening_revalued = receipt.get("opening_marks_revalued_at_completed_minute") is True
    from scripts.rebuild_tw_day_trade_minute_curves import opening_assumption_policy
    first_bar_revalued = receipt.get("opening_marks_revalued_with_disclosed_first_bar_exceptions") is True
    policy = opening_assumption_policy(first_bar_revalued)
    cost_revalued = receipt.get("opening_marks_revalued_with_disclosed_cost_exceptions") is True
    if first_bar_revalued and cost_revalued:
        failures.append("opening reference assumption policies cannot be mixed")
    cost_revalued = cost_revalued or first_bar_revalued
    if cost_revalued:
        cost_proof = strategy.get(policy["key"]) or {}
        readback = strategy.get(policy["readback"]) or {}
        if (opening_revalued or cost_proof.get("contract") != policy["contract"]
                or not cost_proof.get("authorized_targets")
                or readback.get("contract") != policy["contract"]
                or readback.get("verified_symbol_points") != len(cost_proof["authorized_targets"])
                or readback.get("market_observation_verified") is not False
                or readback.get("financial_journals_changed") is not False):
            failures.append("provisional opening cost valuation lacks explicit independent assumption acceptance")
        if first_bar_revalued and readback.get("later_bar_source_verified") is not True:
            failures.append("first-bar opening valuation lacks independent native source readback")
    if opening_revalued or cost_revalued:
        if receipt.get("accepted_13_30_endpoints_preserved") is not True:
            failures.append("minute revaluation did not preserve accepted 13:30 endpoints")
        fills_path = marks_path.parent / "fills.jsonl"
        if not fills_path.is_file() or receipt.get("unchanged_fills_sha256") != _sha256(fills_path):
            failures.append("minute revaluation changed the accepted fills ledger")
    elif receipt.get("accepted_09_01_strategy_and_13_30_endpoints_preserved") is not True:
        failures.append("minute curve receipt did not preserve accepted endpoints")
    if int(coverage.get("missing_pairs") or 0) != 0:
        failures.append("minute curve receipt still has missing symbol-date pairs")
    failures.extend(minute_curve_scope_failures(
        receipt,
        completed_session_dates=completed_session_dates,
        expected_markets=expected_markets,
    ))

    for path, key in (
        (marks_path, "marks"),
        (benchmark_path, "benchmark_history"),
    ):
        output = outputs.get(key)
        output = output if isinstance(output, dict) else {}
        if not path.is_file():
            failures.append(f"minute curve output is missing: {path.name}")
        elif str(output.get("sha256") or "") != _sha256(path):
            failures.append(f"minute curve output hash mismatch: {path.name}")

    observed: dict[tuple[str, str], set[str]] = {}
    duplicate_rows = 0
    duplicate_samples: list[str] = []
    unverified_interior_rows = 0
    unverified_interior_samples: list[str] = []
    cost_symbols: set[tuple[str, str, str]] = set()
    cost_points: set[tuple[str, str]] = set()
    if marks_path.is_file():
        with open_paper_journal(marks_path, "r", encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, start=1):
                try:
                    row = json.loads(line)
                except (TypeError, ValueError, json.JSONDecodeError):
                    failures.append(f"marks.jsonl:{line_number}: invalid JSON")
                    continue
                if not isinstance(row, dict):
                    continue
                session_date = str(row.get("session_date") or "")
                market = str(row.get("market") or "")
                if session_date not in completed_session_dates or market not in expected_markets:
                    continue
                minute = str(row.get("minute") or "")
                assumed = row.get(policy["key"])
                if row.get(opening_assumption_policy(not first_bar_revalued)["key"]) is not None:
                    failures.append("unapproved opening assumption policy in marks")
                if assumed is not None:
                    if (not cost_revalued or minute != f"{session_date}T09:01+08:00"
                            or not isinstance(assumed, dict)
                            or assumed.get("contract") != cost_proof.get("contract")
                            or row.get("valuation_stale") is not True
                            or row.get("valuation_executable") is not False):
                        failures.append("provisional opening cost row has invalid scope or disclosure")
                    else:
                        cost_points.add((market, minute))
                        cost_symbols.update((market, session_date, str(p.get("symbol") or ""))
                                            for p in assumed.get("cohorts", []) if isinstance(p, dict))
                        if first_bar_revalued and (
                                assumed.get("uses_later_observation") is not True
                                or assumed.get("causal_0901_market_observation") is not False
                                or not assumed.get("cohorts")
                                or any(not isinstance(p, dict) or not isinstance(p.get("reference_bar"), dict)
                                    or p["reference_bar"].get("session_date") != session_date
                                    or p["reference_bar"].get("symbol") != p.get("symbol")
                                    or not minute < str(p["reference_bar"].get("source_minute") or "") <= f"{session_date}T13:30+08:00"
                                    for p in assumed["cohorts"])):
                            failures.append("later first-bar valuation lost its actual source clock or retrospective disclosure")
                minutes = observed.setdefault((session_date, market), set())
                if minute in minutes:
                    duplicate_rows += 1
                    if len(duplicate_samples) < 20:
                        duplicate_samples.append(f"{session_date}:{market}:{minute}")
                minutes.add(minute)
                if (
                    (minute[11:16] != "13:30" if opening_revalued or cost_revalued
                     else minute[11:16] not in {"09:01", "13:30"})
                    and not (cost_revalued and assumed is not None)
                    and not historical_minute_mark_has_source(row)
                ):
                    unverified_interior_rows += 1
                    if len(unverified_interior_samples) < 20:
                        unverified_interior_samples.append(
                            f"{session_date}:{market}:{minute}"
                        )
    if cost_revalued and cost_symbols != {tuple(item) for item in cost_proof.get("authorized_targets", [])}:
        failures.append("provisional opening cost marks differ from their explicitly authorized symbols")
    for session_date in completed_session_dates:
        base = datetime.fromisoformat(f"{session_date}T09:01:00+08:00")
        expected_minutes = {
            (base + timedelta(minutes=offset)).isoformat(timespec="minutes")
            for offset in range(MINUTE_CURVE_SESSION_POINTS)
        }
        for market in expected_markets:
            actual = observed.get((session_date, market), set())
            if actual != expected_minutes:
                failures.append(
                    f"{session_date}/{market}: minute curve does not contain exactly "
                    "09:01 through 13:30"
                )
    if unverified_interior_rows:
        failures.append(
            "minute curve contains interior rows without auditable historical "
            f"price provenance: {unverified_interior_rows}; "
            f"sample={unverified_interior_samples}"
        )
    if duplicate_rows:
        failures.append(
            f"minute curve contains duplicate minute rows: {duplicate_rows}; "
            f"sample={duplicate_samples}"
        )
    return {
        "required": True,
        "contract": str(receipt.get("minute_contract") or ""),
        "completed_session_dates": completed_session_dates,
        "points_per_session_mode": MINUTE_CURVE_SESSION_POINTS,
        "opening_marks_revalued_at_completed_minute": opening_revalued,
        **({policy["key"]: {**readback,
            "verified_minute_points": len(cost_points),
            "points": [list(item) for item in sorted(cost_points)]}} if cost_revalued else {}),
        "validated_rows": sum(len(values) for values in observed.values()),
        "audited_historical_interior_rows": (
            len(completed_session_dates) * len(expected_markets) * 268
            - unverified_interior_rows
        ),
        "unverified_historical_interior_rows": unverified_interior_rows,
        "duplicate_minute_rows": duplicate_rows,
        "receipt_sha256": _sha256(receipt_path),
    }


def _validate_benchmarks(
    state_dir: Path, *, completed_session_dates: list[str],
) -> dict[str, Any]:
    """Shared maintenance/promotion gate: date coverage is not an envelope claim."""
    source_path = state_dir / "benchmark_history.json"
    source_sha256 = _sha256(source_path)
    projection = load_benchmark_projection(
        state_dir=state_dir,
        source_path=source_path,
        selected_sessions=completed_session_dates,
    )
    if projection is not None and projection.source_sha256 == source_sha256:
        marks = projection.marks
    else:
        marks = _load_object(source_path).get("marks")
        if not isinstance(marks, list):
            raise RuntimeError("benchmark history has no marks")
    expected_sessions = set(completed_session_dates)
    contracts = {
        "benchmark_0050": ("09:00", "13:30", 271),
        "benchmark_2330": ("09:00", "13:30", 271),
        "benchmark_tx_continuous": ("08:45", "13:44", 300),
    }
    by_benchmark: dict[str, dict[str, list[str]]] = {
        benchmark_id: {} for benchmark_id in contracts
    }
    for row in marks:
        if not isinstance(row, dict):
            continue
        benchmark_id = str(row.get("benchmark_id") or "")
        session_date = str(row.get("session_date") or "")
        if benchmark_id in by_benchmark and session_date in expected_sessions:
            by_benchmark[benchmark_id].setdefault(session_date, []).append(
                str(row.get("minute") or "")
            )
    counts = {}
    for benchmark_id, (first_clock, last_clock, expected_points) in contracts.items():
        by_session = by_benchmark[benchmark_id]
        if set(by_session) != expected_sessions:
            raise RuntimeError(f"{benchmark_id} missing completed sessions: {sorted(expected_sessions - set(by_session))[:20]}")
        for session_date, minutes in by_session.items():
            if len(minutes) != expected_points or len(set(minutes)) != expected_points:
                raise RuntimeError(f"{benchmark_id}:{session_date} minute count {len(minutes)}/{len(set(minutes))} != {expected_points}")
            clocks = sorted(value[11:16] for value in minutes)
            if clocks[0] != first_clock or clocks[-1] != last_clock:
                raise RuntimeError(f"{benchmark_id}:{session_date} minute boundary {clocks[0]}..{clocks[-1]} != {first_clock}..{last_clock}")
            first = datetime.fromisoformat(f"{session_date}T{first_clock}:00+08:00")
            expected = {first + timedelta(minutes=i) for i in range(expected_points)}
            try:
                observed = {datetime.fromisoformat(value) for value in minutes}
            except ValueError as exc:
                raise RuntimeError(f"{benchmark_id}:{session_date} invalid minute timestamp") from exc
            if observed != expected:
                raise RuntimeError(f"{benchmark_id}:{session_date} incomplete exact one-minute grid")
        counts[benchmark_id] = sum(map(len, by_session.values()))
    return {"completed_session_dates": completed_session_dates,
            "points_per_session": {key: value[2] for key, value in contracts.items()}, "rows": counts}


def _validate_hybrid_signal_ledger(
    candidate: Path,
    *,
    expected_best_quote_fills: int,
    expected_synthetic_fallback_fills: int,
    failures: list[str],
) -> dict[str, int]:
    path = candidate / "signals.jsonl"
    if not path.is_file():
        failures.append("hybrid replay has no signals.jsonl audit ledger")
        return {"best_quote_fills": 0, "synthetic_fallback_fills": 0}
    exact_count = 0
    fallback_count = 0
    with open_paper_journal(path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                failures.append(f"signals.jsonl:{line_number}: invalid JSON")
                continue
            policy = str(row.get("entry_fill_policy") or "")
            if policy not in {HYBRID_ENTRY_POLICY, PAPER_MARKET_ENTRY_POLICY}:
                continue
            filled_shares = int(row.get("filled_shares") or 0)
            if filled_shares <= 0:
                continue
            side = str(row.get("side") or "")
            execution_price = float(row.get("execution_price") or math.nan)
            is_fallback = row.get("synthetic_fallback_fill") is True
            if is_fallback:
                fallback_count += 1
                if (
                    row.get("synthetic_fill") is not True
                    or row.get("status") != "forced_synthetic_fill"
                    or int(row.get("entry_price_offset_ticks") or 0) != 1
                    or row.get("entry_price_source")
                    != "official_daily_session_open:adverse_one_legal_tick_fallback"
                ):
                    failures.append(
                        f"signals.jsonl:{line_number}: malformed adverse-tick fallback"
                    )
                    continue
                if (
                    policy == PAPER_MARKET_ENTRY_POLICY
                    and row.get("paper_market_fill") is not True
                ):
                    failures.append(
                        f"signals.jsonl:{line_number}: paper fallback is not labelled"
                    )
                sizing_price = float(row.get("sizing_open_price") or math.nan)
                session_date = str(row.get("session_date") or "")
                direction = 1 if side == "long" else -1 if side == "short" else 0
                if direction == 0 or not math.isfinite(sizing_price):
                    failures.append(
                        f"signals.jsonl:{line_number}: fallback has invalid side/open"
                    )
                    continue
                expected_price = float(
                    move_price_ticks_numpy(
                        np.asarray([sizing_price], dtype=np.float64),
                        direction,
                        np.asarray([session_date]),
                    )[0]
                )
                lower = float(row.get("lower_limit") or math.nan)
                upper = float(row.get("upper_limit") or math.nan)
                if math.isfinite(lower):
                    expected_price = max(expected_price, lower)
                if math.isfinite(upper):
                    expected_price = min(expected_price, upper)
                if not math.isclose(
                    execution_price, expected_price, rel_tol=0.0, abs_tol=1e-9
                ):
                    failures.append(
                        f"signals.jsonl:{line_number}: fallback price is not adverse one tick"
                    )
            else:
                exact_count += 1
                price_key = "ask" if side == "long" else "bid"
                quote_price = float(row.get(price_key) or math.nan)
                source_quote_at = str(row.get("historical_source_quote_at") or "")
                try:
                    source_time = datetime.fromisoformat(source_quote_at)
                except ValueError:
                    source_time = None
                common_invalid = bool(
                    row.get("synthetic_fill") is not False
                    or row.get("status") not in {"ready", "partial_depth"}
                    or not math.isclose(
                        execution_price, quote_price, rel_tol=0.0, abs_tol=1e-9
                    )
                    or source_time is None
                    or source_time.date().isoformat()
                    != str(row.get("session_date") or "")
                    or source_time.hour != 9
                    or source_time.minute != 0
                )
                depth_invalid = bool(
                    policy == HYBRID_ENTRY_POLICY
                    and int(row.get("top_book_capacity_shares") or 0) < filled_shares
                )
                paper_market_invalid = bool(
                    policy == PAPER_MARKET_ENTRY_POLICY
                    and (
                        row.get("paper_market_fill") is not True
                        or filled_shares != int(row.get("requested_shares") or 0)
                    )
                )
                if common_invalid or depth_invalid or paper_market_invalid:
                    failures.append(
                        f"signals.jsonl:{line_number}: malformed historical best-quote fill"
                    )
    if exact_count != expected_best_quote_fills:
        failures.append(
            f"signals ledger best-quote fills={exact_count} receipt={expected_best_quote_fills}"
        )
    if fallback_count != expected_synthetic_fallback_fills:
        failures.append(
            "signals ledger fallback fills="
            f"{fallback_count} receipt={expected_synthetic_fallback_fills}"
        )
    return {
        "best_quote_fills": exact_count,
        "synthetic_fallback_fills": fallback_count,
    }


def _validate_official_open_signal_ledger(
    candidate: Path,
    *,
    expected_fills: int,
    failures: list[str],
) -> dict[str, int]:
    path = candidate / "signals.jsonl"
    if not path.is_file():
        failures.append("official-open replay has no signals.jsonl audit ledger")
        return {"official_open_fills": 0}
    fill_count = 0
    with open_paper_journal(path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                failures.append(f"signals.jsonl:{line_number}: invalid JSON")
                continue
            if str(row.get("entry_fill_policy") or "") != OFFICIAL_OPEN_ENTRY_POLICY:
                continue
            filled_shares = int(row.get("filled_shares") or 0)
            if filled_shares <= 0:
                continue
            fill_count += 1
            try:
                execution_price = float(row.get("execution_price"))
                sizing_open = float(row.get("sizing_open_price"))
                recorded_at = datetime.fromisoformat(str(row.get("recorded_at")))
            except (TypeError, ValueError):
                failures.append(
                    f"signals.jsonl:{line_number}: malformed official-open fill"
                )
                continue
            if (
                row.get("counterfactual_open_price_fill") is not True
                or row.get("synthetic_fill") is not False
                or row.get("synthetic_fallback_fill") is not False
                or row.get("paper_market_fill") is not False
                or int(row.get("entry_price_offset_ticks") or 0) != 0
                or not math.isclose(
                    execution_price, sizing_open, rel_tol=0.0, abs_tol=1e-9
                )
                or recorded_at.hour != 9
                or recorded_at.minute != 1
            ):
                failures.append(
                    f"signals.jsonl:{line_number}: official-open/09:01 contract mismatch"
                )
    if fill_count != expected_fills:
        failures.append(
            f"signals ledger official-open fills={fill_count} receipt={expected_fills}"
        )
    return {"official_open_fills": fill_count}


def _validate_official_open_fill_ledger(
    candidate: Path,
    *,
    expected_fills: int,
    failures: list[str],
) -> dict[str, int]:
    path = candidate / "fills.jsonl"
    if not path.is_file():
        failures.append("official-open replay has no fills.jsonl audit ledger")
        return {"fill_ledger_official_open_fills": 0}
    fill_count = 0
    with open_paper_journal(path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                failures.append(f"fills.jsonl:{line_number}: invalid JSON")
                continue
            if (
                str(row.get("purpose") or "") != "entry"
                or str(row.get("fill_contract") or "")
                != OFFICIAL_OPEN_REPLAY_CONTRACT
            ):
                continue
            fill_count += 1
            try:
                price = float(row.get("price"))
                fill_at = datetime.fromisoformat(str(row.get("fill_at")))
            except (TypeError, ValueError):
                failures.append(
                    f"fills.jsonl:{line_number}: malformed official-open fill"
                )
                continue
            if (
                str(row.get("entry_fill_policy") or "")
                != OFFICIAL_OPEN_ENTRY_POLICY
                or int(row.get("entry_price_offset_ticks") or 0) != 0
                or row.get("counterfactual_open_price_fill") is not True
                or row.get("synthetic_fill") is not False
                or row.get("synthetic_fallback_fill") is not False
                or row.get("paper_market_fill") is not False
                or not math.isfinite(price)
                or price <= 0.0
                or fill_at.hour != 9
                or fill_at.minute != 1
            ):
                failures.append(
                    f"fills.jsonl:{line_number}: official-open/09:01 contract mismatch"
                )
    if fill_count != expected_fills:
        failures.append(
            f"fills ledger official-open fills={fill_count} receipt={expected_fills}"
        )
    return {"fill_ledger_official_open_fills": fill_count}


def _verify_absent_0901_prices(candidate: Path, pairs: set[tuple[str, str]]) -> dict[str, Any]:
    """No execution quote is not a download failure, but must have source proof.

    A returned, receipt-verified session may start trading after 09:01. Never
    backdate its later first trade. Missing session receipts still fail closed.
    """
    from collections import defaultdict
    import polars as pl
    from scripts.rebuild_tw_day_trade_minute_curves import MinutePriceStore
    receipt = _load_object(candidate / "minute_curve_receipt.json")
    roots = [Path(row["root"]) for row in receipt.get("local_minute_sources", [])]
    store = MinutePriceStore(roots, (), require_receipts=True)
    path_pairs: dict[Path, set[tuple[str, str]]] = defaultdict(set)
    found, executable = set(), set()
    for symbol, day in sorted(pairs):
        for root in store.kbar_roots:
            for path in store._chunk_paths(root, symbol, day):
                path_pairs[path].add((symbol, day))
                found.add((symbol, day))
    for path, selected in path_pairs.items():
        days = sorted({date.fromisoformat(day) for _, day in selected})
        schema = pl.read_parquet_schema(path)
        volume = "volume_shares" if "volume_shares" in schema else "Volume"
        observed = (pl.scan_parquet(path).filter(pl.col("date").is_in(days)
            & (pl.col("ts").dt.hour() == 9) & (pl.col("ts").dt.minute() == 1)
            & (pl.col(volume).is_null() | ~pl.col(volume).is_finite() | (pl.col(volume) != 0)))
            .select("date").unique().collect())
        # A positive-volume row with a corrupt price is also a repair, not an
        # accepted absence. Do not filter it out just because Close is invalid.
        executable.update((path.parent.name, str(day)) for day in observed["date"].to_list())
    store.assert_sources_unchanged()
    missing, contradicting = pairs - found, pairs & executable
    if missing or contradicting:
        raise RuntimeError(f"09:01 unavailable-price source proof failed: missing={len(missing)} {sorted(missing)[:10]}; positive_volume={len(contradicting)} {sorted(contradicting)[:10]}")
    return {"receipt_verified_absent_price_pairs": len(pairs), "source_files_checked": len(path_pairs),
            "contract": "receipt_verified_session_without_0901_trade_no_fill_v1",
            "raw_tick_source_signatures": {str(path): signature for path, signature in store._verified_raw_tick_signatures.items()},
            "source_signatures": {str(path): signature for path, (signature, _) in store._verified_chunk_dates.items()}}


def _validate_0901_minute_price_signal_ledger(
    candidate: Path,
    *,
    expected_fills: int,
    failures: list[str],
    require_capacity: bool = False,
    allow_receipted_absence: bool = False,
    expected_prior_fills: int = 0,
    prior_manifest: dict[str, dict[str, Any]] | None = None,
    allow_verified_provisional_open: bool = False,
) -> dict[str, Any]:
    path = candidate / "signals.jsonl"
    if not path.is_file():
        failures.append("09:01 minute-price replay has no signals.jsonl audit ledger")
        return {"minute_price_0901_fills": 0, "minute_vwap_0901_fills": 0}
    fill_count = 0
    prior_count = 0
    absent_pairs: set[tuple[str, str]] = set()
    with open_paper_journal(path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                failures.append(f"signals.jsonl:{line_number}: invalid JSON")
                continue
            if str(row.get("entry_fill_policy") or "") != MINUTE_VWAP_0901_ENTRY_POLICY:
                continue
            if row.get("historical_open_fallback_fill") is True and allow_verified_provisional_open:
                # This is checked separately against the paired paper entry,
                # source receipt and independent accounting audit. It is not
                # an observed 09:01 minute fill and must not enter that count.
                continue
            if row.get("prior_paper_fill_reused") is True:
                prior_count += 1
                prior = (prior_manifest or {}).get(
                    "|".join((str(row.get("session_date") or ""),
                              str(row.get("market") or ""),
                              str(row.get("symbol") or "")))
                )
                try:
                    prior_at = datetime.fromisoformat(str(row.get("prior_paper_fill_at")))
                    price = float(row.get("execution_price"))
                    valid_prior = (
                        row.get("reason") in {
                            "counterfactual_full_target_from_prior_paper_fill",
                            "account_nav_budget_exhausted",
                        }
                        and row.get("entry_price_method") == "prior_paper_fill"
                        and row.get("counterfactual_0901_price_fill") is False
                        and row.get("simulation_replay") is True
                        and prior_at.date().isoformat() == str(row.get("session_date"))
                        and prior_at.hour == 9 and prior_at.minute in {0, 1}
                        and math.isfinite(price) and price > 0
                        and 0 < int(row.get("filled_shares") or 0) <= int(row.get("requested_shares") or 0)
                        and isinstance(prior, dict)
                        and math.isclose(price, float(prior["price"]), rel_tol=0.0, abs_tol=1e-8)
                        and row.get("prior_paper_fill_at") == prior["fill_at"]
                    )
                except (TypeError, ValueError):
                    valid_prior = False
                if not valid_prior:
                    failures.append(f"signals.jsonl:{line_number}: invalid prior paper-fill reuse")
                continue
            if require_capacity and int(row.get("requested_shares") or 0) > 0 and row.get("reason") in {
                "observed_09_01_minute_price_unavailable", "observed_09_01_minute_liquidity_unavailable",
            }:
                # A verified zero-volume minute can legitimately have no fill;
                # absent price/volume evidence is a separate data-health gate.
                volume = row.get("minute_kbar_volume_lots")
                if volume is None or row.get("execution_price") is None:
                    if (allow_receipted_absence and int(row.get("filled_shares") or 0) == 0
                            and int(row.get("reduction_filled_shares") or 0) == 0):
                        absent_pairs.add((str(row.get("symbol") or ""), str(row.get("session_date") or "")))
                    else:
                        failures.append(f"signals.jsonl:{line_number}: unresolved v3 entry source")
            if int(row.get("filled_shares") or 0) <= 0:
                continue
            fill_count += 1
            if require_capacity:
                try:
                    volume = float(row.get("minute_kbar_volume_lots"))
                    nav = float(row.get("sizing_nav_twd"))
                    capacity = int(math.floor(volume * .5)) * 1000
                    valid = (math.isfinite(volume) and volume >= 0 and math.isfinite(nav) and nav > 0
                             and int(row["filled_shares"]) <= capacity
                             and row.get("filled_weight_basis") == "session_start_account_nav")
                except (TypeError, ValueError, OverflowError):
                    valid = False
                if not valid:
                    failures.append(f"signals.jsonl:{line_number}: missing or exceeded v3 NAV/liquidity proof")
            try:
                execution_price = float(row.get("execution_price"))
                sizing_open = float(row.get("sizing_open_price"))
                recorded_at = datetime.fromisoformat(str(row.get("recorded_at")))
            except (TypeError, ValueError):
                failures.append(
                    f"signals.jsonl:{line_number}: malformed 09:01 minute-price fill"
                )
                continue
            source = str(row.get("entry_price_source") or "")
            method = str(row.get("entry_price_method") or "minute_vwap")
            if (
                row.get("counterfactual_0901_price_fill") is not True
                or row.get("counterfactual_open_price_fill") is not False
                or row.get("synthetic_fill") is not False
                or row.get("synthetic_fallback_fill") is not False
                or row.get("paper_market_fill") is not False
                or int(row.get("entry_price_offset_ticks") or 0) != 0
                or not math.isfinite(execution_price)
                or execution_price <= 0.0
                or not math.isfinite(sizing_open)
                or sizing_open <= 0.0
                or "0901" not in source.replace(":", "").replace("_", "")
                or method not in {"minute_vwap", "minute_close"}
                or recorded_at.hour != 9
                or recorded_at.minute != 1
            ):
                failures.append(
                    f"signals.jsonl:{line_number}: 09:00-open/09:01-minute-price contract mismatch"
                )
    if fill_count != expected_fills:
        failures.append(
            f"signals ledger 09:01 minute-price fills={fill_count} receipt={expected_fills}"
        )
    if prior_count != expected_prior_fills:
        failures.append(
            f"signals ledger prior-paper fills={prior_count} receipt={expected_prior_fills}"
        )
    absence = None
    if absent_pairs:
        try:
            absence = _verify_absent_0901_prices(candidate, absent_pairs)
        except (OSError, ValueError, RuntimeError) as exc:
            failures.append(str(exc))
    return {
        "minute_price_0901_fills": fill_count,
        "minute_vwap_0901_fills": fill_count,
        "prior_paper_fills": prior_count,
        "absent_execution_price_validation": absence,
    }


def _validate_provisional_open_assumptions(
    candidate: Path, *, expected_by_session_market: Mapping[tuple[str, str], int],
    failures: list[str],
) -> dict[str, Any]:
    """Reconcile disclosed assumptions; this is *not* source authorization.

    The caller must additionally require the independent full-range source and
    accounting audit, as well as an explicit per-market publication opt-in.
    """
    from stockagent.live.tw_day_trade_simulation import (
        HISTORICAL_OPEN_FALLBACK_CONTRACT, entry_price_guard_reason,
    )

    rows: dict[str, dict[tuple[str, str, str], dict[str, Any]]] = {}
    for name in ("signals", "fills"):
        selected: dict[tuple[str, str, str], dict[str, Any]] = {}
        path = candidate / f"{name}.jsonl"
        if not path.is_file():
            failures.append(f"{name} ledger missing for provisional open reconciliation")
            rows[name] = selected
            continue
        with open_paper_journal(path, "r", encoding="utf-8") as stream:
            for line_number, line in enumerate(stream, start=1):
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    failures.append(f"{name}.jsonl:{line_number}: invalid JSON")
                    continue
                if row.get("historical_open_fallback_fill") is not True:
                    continue
                key = tuple(str(row.get(field) or "") for field in ("session_date", "market", "symbol"))
                if not all(key) or key in selected:
                    failures.append(f"{name}.jsonl:{line_number}: duplicate or incomplete provisional entry")
                    continue
                selected[key] = row
        rows[name] = selected

    signals, fills = rows["signals"], rows["fills"]
    if signals.keys() != fills.keys():
        failures.append("provisional open assumptions do not have one matching signal and fill")
    counts: dict[tuple[str, str], int] = {}
    for key in signals.keys() & fills.keys():
        signal, fill = signals[key], fills[key]
        day, market, symbol = key
        counts[(day, market)] = counts.get((day, market), 0) + 1
        proof = signal.get("historical_open_fallback_evidence")
        try:
            stamp = datetime.fromisoformat(str(signal["recorded_at"]))
            fill_stamp = datetime.fromisoformat(str(fill["fill_at"]))
            quantity, requested = int(signal["filled_shares"]), int(signal["requested_shares"])
            price, sizing_open, nav = (float(signal[field]) for field in
                                       ("execution_price", "sizing_open_price", "sizing_nav_twd"))
            side = signal.get("side")
            same_values = (
                stamp == fill_stamp and stamp.date().isoformat() == day
                and stamp.hour == 9 and stamp.minute == 1 and stamp.second == 0
                and stamp.utcoffset() == timedelta(hours=8)
                and quantity == signal["filled_shares"] == fill.get("quantity")
                and quantity > 0 and quantity % 1000 == 0 and quantity <= requested
                and all(math.isfinite(value) and value > 0 for value in (price, sizing_open, nav))
                and math.isclose(price, sizing_open, rel_tol=0, abs_tol=1e-8)
                and math.isclose(price, float(fill["price"]), rel_tol=0, abs_tol=1e-8)
                and quantity * price <= nav + 1e-6
                and signal.get("filled_weight_basis") == "session_start_account_nav"
                and side in {"long", "short"}
                and signal.get("action") == ("BUY" if side == "long" else "SELL")
                and entry_price_guard_reason(side=side, price=price,
                    take_profit_price=signal.get("take_profit_price"),
                    stop_trigger_price=signal.get("stop_trigger_price")) is None
                and signal.get("take_profit_price") == fill.get("take_profit_price")
                and signal.get("stop_trigger_price") == fill.get("stop_trigger_price")
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            same_values = False
        disclosure = (
            isinstance(proof, dict) and proof == fill.get("historical_open_fallback_evidence")
            and proof.get("contract") == HISTORICAL_OPEN_FALLBACK_CONTRACT
            and proof.get("session_date") == day and proof.get("symbol") == symbol
            and proof.get("simulation_only") is True and proof.get("broker_fill") is False
            and proof.get("exchange_fill") is False and proof.get("opening_time_known") is False
            and proof.get("full_quantity_assumed") is True
            and signal.get("reason") == "counterfactual_official_open_when_0901_unavailable"
            and fill.get("purpose") == "entry" and fill.get("simulation_only") is True
            and fill.get("fill_contract") == HISTORICAL_OPEN_FALLBACK_CONTRACT
            and all(row.get("simulation_replay") is True
                    and row.get("counterfactual_0901_price_fill") is False
                    and row.get("counterfactual_open_price_fill") is False
                    and row.get("synthetic_fill") is False
                    and row.get("synthetic_fallback_fill") is False
                    and row.get("paper_market_fill") is False
                    and row.get("entry_price_method") == "official_open_fallback_assumption"
                    and row.get("entry_price_source") == "official_daily_session_open_assumed_for_0901"
                    and row.get("entry_price_guard_contract") == "strict_inside_original_take_profit_stop_loss_v1"
                    and row.get("entry_price_offset_ticks") == 0 for row in (signal, fill))
        )
        if not same_values or not disclosure:
            failures.append(f"{day}/{market}/{symbol}: inconsistent provisional open assumption")
    expected = {key: int(value) for key, value in expected_by_session_market.items() if value}
    if counts != expected:
        failures.append("provisional open signal/fill counts do not match session receipts")
    return {"assumption_entries": len(fills), "by_session_market": {
        "|".join(key): value for key, value in sorted(counts.items())}}


def _validate_provisional_signal_lineage(
    candidate: Path, *, receipt: Mapping[str, Any], market: str,
    checkpoint_fingerprint: str,
) -> dict[str, Any]:
    """Pin every retrospective signal and its opening input through cutover."""
    preflight_path = (candidate / "signal_preflight.json").resolve(strict=True)
    preflight_hash = _sha256(preflight_path)
    if (receipt.get("signal_preflight") or {}).get("sha256") != preflight_hash:
        raise ValueError("provisional signal preflight hash differs from replay receipt")
    preflight = _load_object(preflight_path)
    artifacts = preflight.get("artifacts")
    sessions = receipt.get("sessions")
    if (preflight.get("contract") != "exact_selected_signal_preflight_v1"
            or preflight.get("status") != "accepted_sources_only"
            or preflight.get("simulation_only") is not True
            or preflight.get("production_order_possible") is not False
            or preflight.get("execution_or_minute_coverage_accepted") is not False
            or preflight.get("failures") != [] or not isinstance(artifacts, list)
            or not isinstance(sessions, list) or not sessions
            or type(preflight.get("expected_signals")) is not int
            or preflight["expected_signals"] != len(sessions)
            or preflight.get("accepted_signals") != len(sessions)
            or len(artifacts) != len(sessions) or not checkpoint_fingerprint):
        raise ValueError("provisional signal preflight scope or source contract is invalid")
    expected: dict[str, Mapping[str, Any]] = {}
    for session in sessions:
        if not isinstance(session, Mapping) or not isinstance(session.get("modes"), list):
            raise ValueError("invalid provisional signal session")
        day = str(session.get("session_date") or "")
        modes = session["modes"]
        if day in expected or len(modes) != 1 or modes[0].get("market") != market:
            raise ValueError("provisional signal sessions are duplicate or have a different market")
        expected[day] = modes[0]
    source_hashes = {str(preflight_path): preflight_hash}
    seen: set[str] = set()
    for item in artifacts:
        if not isinstance(item, Mapping):
            raise ValueError("invalid provisional signal artifact")
        day = str(item.get("session_date") or "")
        if day not in expected or day in seen or item.get("market") != market:
            raise ValueError("provisional signal artifact has wrong or duplicate session")
        seen.add(day)
        row = expected[day]
        for field in ("signal_id", "summary_path", "summary_sha256", "weights_path", "weights_sha256"):
            if not item.get(field) or item.get(field) != row.get(field):
                raise ValueError(f"provisional signal {field} differs from replay session")
        paths = {}
        for field in ("summary", "weights", "open_input"):
            raw = Path(str(item.get(field + "_path") or ""))
            if not raw.is_absolute():
                raise ValueError("provisional signal source path must be absolute")
            path = raw.resolve(strict=True)
            digest = str(item.get(field + "_sha256") or "")
            if len(digest) != 64 or _sha256(path) != digest:
                raise ValueError(f"provisional signal source hash changed: {field}")
            if str(path) in source_hashes and source_hashes[str(path)] != digest:
                raise ValueError("conflicting provisional signal source hashes")
            source_hashes[str(path)] = digest
            paths[field] = path
        if (paths["summary"].name != "summary.json"
                or paths["weights"].parent != paths["summary"].parent
                or paths["weights"].name not in {"target_weights.parquet", "execution_weights.json"}):
            raise ValueError("provisional signal summary and weights are not the same artifact")
        summary = _load_object(paths["summary"])
        provenance = summary.get("counterfactual_open_provenance") or {}
        if (summary.get("market") != market or summary.get("signal_id") != item["signal_id"]
                or summary.get("checkpoint_fingerprint") != checkpoint_fingerprint
                or summary.get("counterfactual_signal_regeneration") is not True
                or summary.get("simulation_only") is not True
                or summary.get("production_order_possible") is not False
                or provenance.get("source") != "official_daily_session_open"
                or str(provenance.get("input_path") or "") != str(item["open_input_path"])
                or provenance.get("input_sha256") != item["open_input_sha256"]):
            raise ValueError("provisional signal identity, checkpoint or open input differs")
    if seen != set(expected):
        raise ValueError("provisional signal source set is incomplete")
    if any(_sha256(Path(path)) != digest for path, digest in source_hashes.items()):
        raise RuntimeError("provisional signal source changed during validation")
    return {"signal_count": len(seen), "source_hashes": source_hashes,
            "retrospective_not_live_publication": True}


def _validate_0901_minute_price_fill_ledger(
    candidate: Path,
    *,
    expected_fills: int,
    failures: list[str],
    expected_prior_fills: int = 0,
    expected_post_0901_sweep_fills: int = 0,
    expected_sweep_by_session: Mapping[tuple[str, str], tuple[int, int]] | None = None,
    prior_manifest: dict[str, dict[str, Any]] | None = None,
) -> dict[str, int]:
    path = candidate / "fills.jsonl"
    if not path.is_file():
        failures.append("09:01 minute-price replay has no fills.jsonl audit ledger")
        return {
            "fill_ledger_minute_price_0901_fills": 0,
            "fill_ledger_minute_vwap_0901_fills": 0,
        }
    fill_count = 0
    prior_count = 0
    post_0901_sweep_count = 0
    reduction_sweep_fill_rows = 0
    sweep_usage: dict[tuple[str, str, str, str], tuple[int, int]] = {}
    reduction_sweep_buckets: set[tuple[str, str, str, str]] = set()
    opened_positions: set[tuple[str, str, str]] = set()
    entry_sweeps_by_session: dict[tuple[str, str], int] = {}
    with open_paper_journal(path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                failures.append(f"fills.jsonl:{line_number}: invalid JSON")
                continue
            purpose = str(row.get("purpose") or "")
            fill_contract = str(row.get("fill_contract") or "")
            is_sweep = (
                row.get("counterfactual_minute_sweep_fill") is True
                and fill_contract == MINUTE_PRICE_0901_REPLAY_CONTRACT
            )
            if not is_sweep and (
                purpose != "entry"
                or fill_contract not in MINUTE_PRICE_0901_REPLAY_CONTRACTS
            ):
                continue
            if row.get("prior_paper_fill_reused") is True:
                prior_count += 1
                prior = (prior_manifest or {}).get(
                    "|".join((str(row.get("session_date") or ""),
                              str(row.get("market") or ""),
                              str(row.get("symbol") or "")))
                )
                try:
                    fill_at = datetime.fromisoformat(str(row.get("fill_at")))
                    price = float(row.get("price"))
                    valid_prior = (
                        row.get("entry_price_method") == "prior_paper_fill"
                        and row.get("counterfactual_0901_price_fill") is False
                        and row.get("simulation_replay") is True
                        and fill_at.isoformat(timespec="seconds") == row.get("prior_paper_fill_at")
                        and fill_at.date().isoformat() == row.get("session_date")
                        and fill_at.hour == 9 and fill_at.minute in {0, 1}
                        and math.isfinite(price) and price > 0
                        and int(row.get("quantity") or 0) > 0
                        and isinstance(prior, dict)
                        and math.isclose(price, float(prior["price"]), rel_tol=0.0, abs_tol=1e-8)
                        and row.get("prior_paper_fill_at") == prior["fill_at"]
                    )
                except (TypeError, ValueError):
                    valid_prior = False
                if not valid_prior:
                    failures.append(f"fills.jsonl:{line_number}: invalid prior paper-fill reuse")
                else:
                    opened_positions.add((
                        str(row.get("session_date") or ""),
                        str(row.get("market") or ""),
                        str(row.get("position_id") or ""),
                    ))
                continue
            if is_sweep:
                post_0901_sweep_count += 1
                if purpose == "next_signal_inventory_delta_minute_sweep":
                    reduction_sweep_fill_rows += 1
                try:
                    price = float(row.get("price"))
                    fill_at = datetime.fromisoformat(str(row.get("fill_at")))
                    volume = float(row.get("observed_minute_volume_lots"))
                    quantity = int(row.get("quantity") or 0)
                    capacity = int(math.floor(volume * 0.5)) * 1000
                    position_key = (
                        str(row.get("session_date") or ""),
                        str(row.get("market") or ""),
                        str(row.get("position_id") or ""),
                    )
                    valid_sweep = (
                        str(row.get("entry_fill_policy") or "")
                        == MINUTE_VWAP_0901_ENTRY_POLICY
                        and str(row.get("entry_price_method") or "")
                        == "minute_vwap"
                        and row.get("simulation_replay") is True
                        and math.isfinite(price)
                        and price > 0.0
                        and math.isfinite(volume)
                        and volume > 0.0
                        and 0 < quantity <= capacity
                        and (
                            purpose == "entry"
                            or (
                                purpose == "entry_completion"
                                and position_key in opened_positions
                            )
                            or purpose
                            == "next_signal_inventory_delta_minute_sweep"
                        )
                        and fill_at.date().isoformat()
                        == str(row.get("session_date") or "")
                        and (fill_at.hour, fill_at.minute) >= (9, 2)
                        and (fill_at.hour, fill_at.minute) < (13, 20)
                    )
                except (TypeError, ValueError, OverflowError):
                    valid_sweep = False
                if not valid_sweep:
                    failures.append(
                        f"fills.jsonl:{line_number}: invalid post-09:01 minute sweep"
                    )
                else:
                    key = (
                        str(row.get("session_date") or ""),
                        str(row.get("market") or ""),
                        str(row.get("symbol") or ""),
                        fill_at.isoformat(timespec="minutes"),
                    )
                    used, recorded_capacity = sweep_usage.get(key, (0, capacity))
                    sweep_usage[key] = (used + quantity, min(recorded_capacity, capacity))
                    if purpose == "entry":
                        opened_positions.add(position_key)
                    elif purpose == "next_signal_inventory_delta_minute_sweep":
                        reduction_sweep_buckets.add(key)
                    if purpose != "next_signal_inventory_delta_minute_sweep":
                        session_key = key[:2]
                        entry_sweeps_by_session[session_key] = (
                            entry_sweeps_by_session.get(session_key, 0) + 1
                        )
                continue
            fill_count += 1
            try:
                price = float(row.get("price"))
                fill_at = datetime.fromisoformat(str(row.get("fill_at")))
            except (TypeError, ValueError):
                failures.append(
                    f"fills.jsonl:{line_number}: malformed 09:01 minute-price fill"
                )
                continue
            if (
                str(row.get("entry_fill_policy") or "")
                != MINUTE_VWAP_0901_ENTRY_POLICY
                or row.get("counterfactual_0901_price_fill") is not True
                or row.get("counterfactual_open_price_fill") is not False
                or row.get("synthetic_fill") is not False
                or row.get("synthetic_fallback_fill") is not False
                or row.get("paper_market_fill") is not False
                or str(row.get("entry_price_method") or "minute_vwap")
                not in {"minute_vwap", "minute_close"}
                or not math.isfinite(price)
                or price <= 0.0
                or fill_at.hour != 9
                or fill_at.minute != 1
            ):
                failures.append(
                    f"fills.jsonl:{line_number}: 09:01 minute-price contract mismatch"
                )
            else:
                opened_positions.add((
                    str(row.get("session_date") or ""),
                    str(row.get("market") or ""),
                    str(row.get("position_id") or ""),
                ))
    for key, (used, capacity) in sweep_usage.items():
        if used > capacity:
            failures.append(
                "fills ledger post-09:01 shared minute capacity exceeded: "
                f"{key} used={used} capacity={capacity}"
            )
    if fill_count != expected_fills:
        failures.append(
            f"fills ledger 09:01 minute-price fills={fill_count} receipt={expected_fills}"
        )
    if prior_count != expected_prior_fills:
        failures.append(
            f"fills ledger prior-paper fills={prior_count} receipt={expected_prior_fills}"
        )
    # Reduction counters in the replay receipt count one symbol/minute order
    # attempt, while one attempt can close multiple carried position IDs and
    # therefore append multiple fill rows.  Entry counters are per fill row.
    entry_sweep_fill_count = post_0901_sweep_count - reduction_sweep_fill_rows
    receipt_counter_units = entry_sweep_fill_count + len(reduction_sweep_buckets)
    if expected_sweep_by_session is not None:
        reduction_by_session: dict[tuple[str, str], int] = {}
        for key in reduction_sweep_buckets:
            session_key = key[:2]
            reduction_by_session[session_key] = reduction_by_session.get(session_key, 0) + 1
        for key in sorted(set(expected_sweep_by_session) | set(entry_sweeps_by_session)
                          | set(reduction_by_session)):
            observed = (entry_sweeps_by_session.get(key, 0), reduction_by_session.get(key, 0))
            expected = expected_sweep_by_session.get(key, (0, 0))
            if observed != expected:
                failures.append(
                    f"{key[0]}/{key[1]}: minute-sweep session counts "
                    f"ledger={observed} receipt={expected}"
                )
    if receipt_counter_units != expected_post_0901_sweep_fills:
        failures.append(
            "fills ledger post-09:01 receipt counter units="
            f"{receipt_counter_units} receipt={expected_post_0901_sweep_fills} "
            f"fill_rows={post_0901_sweep_count}"
        )
    return {
        "fill_ledger_minute_price_0901_fills": fill_count,
        "fill_ledger_minute_vwap_0901_fills": fill_count,
        "fill_ledger_prior_paper_fills": prior_count,
        "fill_ledger_post_0901_minute_sweep_fills": post_0901_sweep_count,
        "fill_ledger_post_0901_receipt_counter_units": receipt_counter_units,
    }


def _validate_rebuild(
    candidate: Path,
    *,
    expected_markets: set[str],
    allow_current_open_session: bool = False,
    allow_margin_carry: bool = False,
    allow_provisional_research_market: str | None = None,
) -> dict[str, Any]:
    from stockagent.live.day_trade_addition import CONTRACT as ADDITION_CONTRACT, validate_addition
    if _load_object(candidate / "rebuild_receipt.json").get("contract") == ADDITION_CONTRACT:
        if allow_current_open_session or allow_margin_carry or allow_provisional_research_market:
            raise ValueError("additive validation keeps component-specific completed-session contracts")
        return validate_addition(candidate, expected_markets=expected_markets)
    if allow_provisional_research_market is not None and (
        expected_markets != {allow_provisional_research_market}
        or allow_current_open_session or allow_margin_carry
    ):
        raise ValueError("provisional research requires one exact completed-session market")
    input_hashes = _promotion_input_hashes(candidate)
    receipt_path = candidate / "rebuild_receipt.json"
    state_path = candidate / "state.json"
    receipt = _load_object(receipt_path)
    state = _load_object(state_path)
    failures: list[str] = []
    if receipt.get("simulation_only") is not True:
        failures.append("rebuild receipt is not simulation_only=true")
    if receipt.get("production_order_possible") is not False:
        failures.append("rebuild receipt does not prohibit production orders")
    replay_contract = receipt.get("replay_contract")
    receipt_entry_contract = (
        str(replay_contract.get("entry") or "")
        if isinstance(replay_contract, dict)
        else ""
    )
    if receipt_entry_contract == PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACT_V2:
        # The v1 verifier does not independently re-check v2's causal opening
        # reference and positive-volume source receipts. Do not silently use
        # its weaker legacy acceptance for the new contract.
        failures.append(
            "v2 replay requires an independent causal-reference and "
            "positive-volume source audit before promotion"
        )
    modes = state.get("modes")
    if not isinstance(modes, dict):
        failures.append("state.modes is not an object")
        modes = {}
    if set(modes) != expected_markets:
        failures.append(f"mode set={sorted(modes)} expected={sorted(expected_markets)}")
    margin_audit = None
    terminal_unlimited = isinstance(replay_contract, dict) and replay_contract.get("terminal_close_contract") == TERMINAL_CLOSE_UNLIMITED_CONTRACT
    strict_intraday_audit = None
    if terminal_unlimited and not allow_margin_carry:
        from scripts.audit_tw_day_trade_margin_replay import audit
        strict_intraday_audit = audit(candidate, require_margin_carry=False)
        if not strict_intraday_audit.get("full_requested_range_passed"):
            failures.append(f"strict intraday full source/accounting audit failed: {strict_intraday_audit.get('errors')}")
    provisional_research = allow_provisional_research_market is not None
    provisional_signal_lineage = None
    if provisional_research:
        from stockagent.live.tw_day_trade_simulation import (
            HISTORICAL_BRACKET_FULL_CROSS_CONTRACT, HISTORICAL_OPEN_FALLBACK_CONTRACT,
        )
        open_fallback = receipt.get("historical_open_fallback_assumption")
        daily_close_fallback = receipt.get("official_daily_close_reference_when_minute_missing", False)
        if (receipt.get("provisional_minute_source_coverage") is not True
                or open_fallback not in (None, HISTORICAL_OPEN_FALLBACK_CONTRACT)
                or receipt.get("historical_bracket_cross_assumption") != HISTORICAL_BRACKET_FULL_CROSS_CONTRACT
                # A stricter approved scenario may decline both fallback
                # prices. The independent audit verifies their actual use;
                # do not require the replay to invent unsupported fills.
                or type(daily_close_fallback) is not bool
                or (daily_close_fallback and open_fallback != HISTORICAL_OPEN_FALLBACK_CONTRACT)
                or receipt_entry_contract != MINUTE_PRICE_0901_REPLAY_CONTRACT
                or not terminal_unlimited
                or not strict_intraday_audit
                or strict_intraday_audit.get("provisional_minute_source_coverage") is not True
                or not strict_intraday_audit.get("full_requested_range_passed")):
            failures.append("provisional research requires its explicit assumptions and full independent source/accounting audit")
        try:
            selected_mode = modes.get(allow_provisional_research_market) or {}
            provisional_signal_lineage = _validate_provisional_signal_lineage(
                candidate, receipt=receipt, market=allow_provisional_research_market,
                checkpoint_fingerprint=str(selected_mode.get("checkpoint_fingerprint") or ""),
            )
        except (OSError, TypeError, ValueError, RuntimeError) as exc:
            failures.append(f"provisional signal lineage failed: {exc}")
    if allow_margin_carry:
        from scripts.audit_tw_day_trade_margin_replay import audit
        from stockagent.live.tw_day_trade_simulation import MARGIN_CARRY_CONTRACT
        from stockagent.live.tw_share_replacement import ODD_LOT_BOARD_PRICE
        if allow_current_open_session:
            failures.append("carried-history promotion requires completed sessions")
        if (not isinstance(replay_contract, dict) or replay_contract.get("residual") != MARGIN_CARRY_CONTRACT
                or replay_contract.get("odd_lot_execution_policy") != ODD_LOT_BOARD_PRICE
                or any(m.get("margin_carry_contract") != MARGIN_CARRY_CONTRACT
                       or m.get("odd_lot_execution_policy") != ODD_LOT_BOARD_PRICE for m in modes.values())):
            failures.append("carried-history promotion requires the explicit margin and odd-lot contracts")
        else:
            margin_audit = audit(candidate)
            if not margin_audit.get("full_requested_range_passed"):
                failures.append(f"carried-history full source/accounting audit failed: {margin_audit.get('errors')}")

    sessions = receipt.get("sessions")
    if not isinstance(sessions, list) or not sessions:
        failures.append("rebuild has no sessions")
        sessions = []
    session_dates: list[str] = []
    registrations = 0
    best_quote_fills = 0
    synthetic_fallback_fills = 0
    official_open_fills = 0
    minute_vwap_0901_fills = 0
    minute_price_0901_fills = 0
    prior_paper_fills = 0
    post_0901_sweep_fills = 0
    post_0901_reductions_by_market: dict[str, int] = {}
    post_0901_sweep_by_session: dict[tuple[str, str], tuple[int, int]] = {}
    provisional_opens_by_session: dict[tuple[str, str], int] = {}
    current_date = datetime.now(TAIPEI).date().isoformat()
    current_open_session: str | None = None
    for session_index, session in enumerate(sessions):
        if not isinstance(session, dict):
            failures.append("malformed session receipt")
            continue
        session_date = str(session.get("session_date") or "")
        session_dates.append(session_date)
        if receipt_entry_contract in PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACTS:
            intraday = session.get("intraday_replay") or {}
            if (intraday.get("contract")
                    != "historical_1m_ohlcv_full_target_counterfactual_no_liquidity_claim_v1"
                    or intraday.get("minute_volume_participation") is not None):
                failures.append(f"{session_date}: full-target intraday receipt is inconsistent")
        close = session.get("close")
        close_status = close.get("status") if isinstance(close, dict) else None
        is_allowed_current_open = bool(
            allow_current_open_session
            and session_index == len(sessions) - 1
            and session_date == current_date
            and close_status == "current_session_left_open_for_live_service"
        )
        if is_allowed_current_open:
            current_open_session = session_date
        elif close_status != "settled_official_close" and not (
            allow_margin_carry and close_status == "assumed_margin_inventory_carried"
            and margin_audit and margin_audit.get("full_requested_range_passed")
        ) and not (
            provisional_research and strict_intraday_audit
            and strict_intraday_audit.get("full_requested_range_passed")
            and close_status in {"session_flat_no_broker_fill_claim",
                                 "session_flat_with_nontrade_book_assumptions"}
        ):
            failures.append(f"{session_date}: session is not settled at official close")
        mode_rows = session.get("modes")
        if not isinstance(mode_rows, list):
            failures.append(f"{session_date}: modes is not a list")
            continue
        observed_markets = {
            str(row.get("market") or "") for row in mode_rows if isinstance(row, dict)
        }
        if observed_markets != expected_markets:
            failures.append(
                f"{session_date}: modes={sorted(observed_markets)} "
                f"expected={sorted(expected_markets)}"
            )
        for row in mode_rows:
            if not isinstance(row, dict):
                continue
            market = str(row.get("market") or "")
            if row.get("register_result") != "registered":
                failures.append(
                    f"{session_date}/{market}: register_result="
                    f"{row.get('register_result')!r}"
                )
            else:
                registrations += 1
            entry = row.get("entry")
            if isinstance(entry, dict):
                policy = str(entry.get("entry_fill_policy") or "")
                fill_count = int(entry.get("entry_fill_count") or 0)
                exact_count = int(entry.get("entry_best_quote_fill_count") or 0)
                fallback_count = int(
                    entry.get("entry_synthetic_fallback_fill_count") or 0
                )
                official_open_count = int(
                    entry.get("entry_official_open_fill_count") or 0
                )
                minute_vwap_0901_count = int(
                    entry.get("entry_0901_vwap_fill_count") or 0
                )
                minute_close_0901_count = int(
                    entry.get("entry_0901_close_fill_count") or 0
                )
                minute_price_0901_count = int(
                    entry.get("entry_0901_minute_price_fill_count")
                    or minute_vwap_0901_count
                    or 0
                )
                prior_paper_count = int(entry.get("entry_prior_paper_fill_reused_count") or 0)
                best_quote_fills += exact_count
                synthetic_fallback_fills += fallback_count
                official_open_fills += official_open_count
                minute_vwap_0901_fills += minute_vwap_0901_count
                minute_price_0901_fills += minute_price_0901_count
                prior_paper_fills += prior_paper_count
                if policy == MINUTE_VWAP_0901_ENTRY_POLICY:
                    if receipt_entry_contract not in MINUTE_PRICE_0901_REPLAY_CONTRACTS:
                        failures.append(
                            f"{session_date}/{market}: 09:01 minute-price replay contract is not explicit"
                        )
                    provisional_count = fill_count - minute_price_0901_count - prior_paper_count
                    if provisional_research and provisional_count >= 0:
                        provisional_opens_by_session[(session_date, market)] = provisional_count
                    elif provisional_count != 0:
                        failures.append(
                            f"{session_date}/{market}: 09:01 minute-price fill counts do not reconcile"
                        )
                    if (
                        receipt_entry_contract != MINUTE_VWAP_0901_REPLAY_CONTRACT
                        and minute_vwap_0901_count + minute_close_0901_count
                        != minute_price_0901_count
                    ):
                        failures.append(
                            f"{session_date}/{market}: 09:01 VWAP+Close method counts do not reconcile"
                        )
                    if (
                        entry.get("entry_fill_is_synthetic") is True
                        or fallback_count
                        or official_open_count
                    ):
                        failures.append(
                            f"{session_date}/{market}: 09:01 minute-price fill uses a forbidden synthetic fallback"
                        )
                if policy == OFFICIAL_OPEN_ENTRY_POLICY:
                    if receipt_entry_contract != OFFICIAL_OPEN_REPLAY_CONTRACT:
                        failures.append(
                            f"{session_date}/{market}: official-open replay contract is not explicit"
                        )
                    if official_open_count != fill_count:
                        failures.append(
                            f"{session_date}/{market}: official-open fill counts do not reconcile"
                        )
                    if entry.get("entry_fill_is_synthetic") is True or fallback_count:
                        failures.append(
                            f"{session_date}/{market}: official-open fill uses a synthetic tick"
                        )
                if policy in {HYBRID_ENTRY_POLICY, PAPER_MARKET_ENTRY_POLICY}:
                    required_contract = (
                        PAPER_MARKET_REPLAY_CONTRACT
                        if policy == PAPER_MARKET_ENTRY_POLICY
                        else HYBRID_REPLAY_CONTRACT
                    )
                    if receipt_entry_contract != required_contract:
                        failures.append(
                            f"{session_date}/{market}: replay contract is not explicit"
                        )
                    if exact_count + fallback_count != fill_count:
                        failures.append(
                            f"{session_date}/{market}: exact+fallback fill counts do not reconcile"
                        )
                elif fallback_count or entry.get("entry_fill_is_synthetic") is True:
                    failures.append(
                        f"{session_date}/{market}: synthetic fallback is not labelled hybrid"
                    )
            if is_allowed_current_open:
                if (
                    not isinstance(entry, dict)
                    or entry.get("engine_status") != "active"
                ):
                    failures.append(
                        f"{session_date}/{market}: current entry is not active"
                    )
            else:
                after_close = row.get("after_close")
                if (
                    not isinstance(after_close, dict)
                    or (int(after_close.get("open_position_rows") or 0) != 0 and not allow_margin_carry)
                ):
                    failures.append(f"{session_date}/{market}: not flat after close")
                if receipt_entry_contract == MINUTE_PRICE_0901_REPLAY_CONTRACT and isinstance(after_close, dict):
                    if int(after_close.get("terminal_flatten_count") or 0) and not terminal_unlimited:
                        failures.append(f"{session_date}/{market}: v3 uses synthetic terminal flatten")
            terminal_entry = (
                row.get("current_open") if is_allowed_current_open else row.get("after_close")
            )
            if not isinstance(terminal_entry, dict):
                terminal_entry = entry if isinstance(entry, dict) else {}
            current_sweep_counts = (
                int(terminal_entry.get("entry_post_0901_minute_price_fill_count") or 0),
                int(terminal_entry.get("rebalance_reduction_post_0901_fill_count") or 0),
            )
            # register_signal resets entry completions each session; carried
            # inventory reduction attempts remain lifetime counters. Never
            # compare a daily entry count against yesterday's daily count.
            prior_reductions = post_0901_reductions_by_market.get(market, 0)
            if current_sweep_counts[0] < 0 or current_sweep_counts[1] < prior_reductions:
                failures.append(
                    f"{session_date}/{market}: cumulative minute-sweep counters regressed"
                )
            post_0901_reductions_by_market[market] = current_sweep_counts[1]
            post_0901_sweep_by_session[(session_date, market)] = (
                current_sweep_counts[0], current_sweep_counts[1] - prior_reductions,
            )

    if session_dates != sorted(set(session_dates)):
        failures.append("session dates are duplicated or not strictly increasing")
    post_0901_sweep_fills = sum(
        entry_count + reduction_count
        for entry_count, reduction_count in post_0901_sweep_by_session.values()
    )

    final_open_positions: dict[str, int] = {}
    ending_equity: dict[str, float] = {}
    for market, mode_value in modes.items():
        mode = mode_value if isinstance(mode_value, dict) else {}
        mode_policy = str(mode.get("entry_fill_policy") or "")
        mode_is_hybrid = mode_policy == HYBRID_ENTRY_POLICY
        mode_is_paper_market = mode_policy == PAPER_MARKET_ENTRY_POLICY
        mode_is_official_open = mode_policy == OFFICIAL_OPEN_ENTRY_POLICY
        mode_is_0901_vwap = mode_policy == MINUTE_VWAP_0901_ENTRY_POLICY
        if mode_policy == "synthetic_open_tick" or (
            mode.get("entry_fill_is_synthetic") is True
            and not (mode_is_hybrid or mode_is_paper_market)
        ):
            failures.append(
                f"{market}: legacy synthetic open-tick replay cannot be promoted"
            )
        if mode_is_hybrid and receipt_entry_contract != HYBRID_REPLAY_CONTRACT:
            failures.append(f"{market}: hybrid final state has no matching receipt")
        if (
            mode_is_paper_market
            and receipt_entry_contract != PAPER_MARKET_REPLAY_CONTRACT
        ):
            failures.append(
                f"{market}: paper-market final state has no matching receipt"
            )
        if (
            mode_is_official_open
            and receipt_entry_contract != OFFICIAL_OPEN_REPLAY_CONTRACT
        ):
            failures.append(
                f"{market}: official-open final state has no matching receipt"
            )
        if (
            mode_is_0901_vwap
            and receipt_entry_contract not in MINUTE_PRICE_0901_REPLAY_CONTRACTS
        ):
            failures.append(
                f"{market}: 09:01 minute-price final state has no matching receipt"
            )
        positions = mode.get("positions")
        if not isinstance(positions, dict):
            positions = {}
        open_count = sum(
            int(position.get("signed_shares") or 0) != 0
            for position in positions.values()
            if isinstance(position, dict)
        )
        final_open_positions[str(market)] = open_count
        if current_open_session is None and open_count and not allow_margin_carry:
            failures.append(f"{market}: final open positions={open_count}")
        if current_open_session is not None:
            if str(mode.get("session_date") or "") != current_open_session:
                failures.append(
                    f"{market}: final session_date is not {current_open_session}"
                )
            if mode.get("engine_status") != "active":
                failures.append(f"{market}: final current-session engine is not active")
            if mode.get("counterfactual_open_replay") is not True:
                failures.append(
                    f"{market}: current session is not counterfactual replay"
                )
            allowed_contracts = {"retrospective_observed_best_quote_counterfactual"}
            if mode_is_hybrid:
                allowed_contracts.add(HYBRID_REPLAY_CONTRACT)
            if mode_is_paper_market:
                allowed_contracts.add(PAPER_MARKET_REPLAY_CONTRACT)
            if mode_is_official_open:
                allowed_contracts.add(OFFICIAL_OPEN_REPLAY_CONTRACT)
            if mode_is_0901_vwap:
                allowed_contracts.update(MINUTE_PRICE_0901_REPLAY_CONTRACTS)
            if mode.get("entry_fill_contract") not in allowed_contracts:
                failures.append(f"{market}: current entry fill contract is invalid")
            if mode.get("entry_fill_is_synthetic") is not False and not (
                mode_is_hybrid or mode_is_paper_market
            ):
                failures.append(
                    f"{market}: current entries are not received-book fills"
                )
            for symbol, position_value in positions.items():
                position = position_value if isinstance(position_value, dict) else {}
                if int(position.get("signed_shares") or 0) == 0:
                    continue
                for price_key in ("entry_price", "sizing_open_price"):
                    try:
                        value = float(position.get(price_key))
                    except (TypeError, ValueError):
                        value = float("nan")
                    if not (value > 0.0 and value < float("inf")):
                        failures.append(
                            f"{market}/{symbol}: invalid {price_key}={value!r}"
                        )
                if position.get("counterfactual_open_replay") is not True:
                    failures.append(
                        f"{market}/{symbol}: position is not counterfactual replay"
                    )
                if mode_is_0901_vwap and (
                    (position.get("counterfactual_0901_price_fill") is not True
                     and position.get("counterfactual_minute_sweep_fill") is not True
                     and position.get("prior_paper_fill_reused") is not True)
                    or position.get("counterfactual_open_price_fill") is not False
                ):
                    failures.append(
                        f"{market}/{symbol}: position is not an observed minute-price fill"
                    )
                if (
                    position.get("entry_fill_is_synthetic") is not False
                    and not (mode_is_hybrid or mode_is_paper_market)
                ):
                    failures.append(
                        f"{market}/{symbol}: position is not a received-book fill"
                    )
        ending_equity[str(market)] = float(mode.get("total_equity_twd") or 0.0)

    signal_ledger_validation = {
        "best_quote_fills": best_quote_fills,
        "synthetic_fallback_fills": synthetic_fallback_fills,
    }
    if receipt_entry_contract in {
        HYBRID_REPLAY_CONTRACT,
        PAPER_MARKET_REPLAY_CONTRACT,
    }:
        signal_ledger_validation = _validate_hybrid_signal_ledger(
            candidate,
            expected_best_quote_fills=best_quote_fills,
            expected_synthetic_fallback_fills=synthetic_fallback_fills,
            failures=failures,
        )
    elif receipt_entry_contract == OFFICIAL_OPEN_REPLAY_CONTRACT:
        signal_ledger_validation = _validate_official_open_signal_ledger(
            candidate,
            expected_fills=official_open_fills,
            failures=failures,
        )
        signal_ledger_validation.update(
            _validate_official_open_fill_ledger(
                candidate,
                expected_fills=official_open_fills,
                failures=failures,
            )
        )
    elif receipt_entry_contract in MINUTE_PRICE_0901_REPLAY_CONTRACTS:
        prior_manifest = (
            _verified_prior_paper_manifest(candidate, receipt, failures)
            if receipt_entry_contract in PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACTS
            else {}
        )
        expected_minute_price_fills = (
            minute_price_0901_fills
            if receipt_entry_contract != MINUTE_VWAP_0901_REPLAY_CONTRACT
            else minute_vwap_0901_fills
        )
        signal_ledger_validation = _validate_0901_minute_price_signal_ledger(
            candidate,
            expected_fills=expected_minute_price_fills,
            failures=failures,
            require_capacity=receipt_entry_contract == MINUTE_PRICE_0901_REPLAY_CONTRACT,
            allow_receipted_absence=allow_margin_carry or terminal_unlimited,
            expected_prior_fills=prior_paper_fills,
            prior_manifest=prior_manifest,
            allow_verified_provisional_open=provisional_research,
        )
        signal_ledger_validation.update(
            _validate_0901_minute_price_fill_ledger(
                candidate,
                expected_fills=expected_minute_price_fills,
                failures=failures,
                expected_prior_fills=prior_paper_fills,
                expected_post_0901_sweep_fills=post_0901_sweep_fills,
                expected_sweep_by_session=post_0901_sweep_by_session,
                prior_manifest=prior_manifest,
            )
        )
        if provisional_research:
            assumptions = _validate_provisional_open_assumptions(
                candidate, expected_by_session_market=provisional_opens_by_session,
                failures=failures,
            )
            signal_ledger_validation["provisional_open_assumptions"] = assumptions
            signal_ledger_validation["provisional_signal_lineage"] = provisional_signal_lineage
            if (not strict_intraday_audit or assumptions["assumption_entries"]
                    != strict_intraday_audit.get("official_open_0901_assumption_entries")):
                failures.append("provisional open entries differ from the independent source audit")

    completed_session_dates = [
        session_date
        for session_date in session_dates
        if session_date != current_open_session
    ]
    minute_curve_validation = _validate_minute_curve_coverage(
        candidate,
        completed_session_dates=completed_session_dates,
        expected_markets=expected_markets,
        failures=failures,
        require_carried_parity=allow_margin_carry,
    )
    benchmark_validation = None
    if allow_margin_carry:
        try:
            benchmark_validation = _validate_benchmarks(candidate, completed_session_dates=completed_session_dates)
        except (OSError, ValueError, RuntimeError) as exc:
            failures.append(f"carried-history benchmark minute coverage failed: {exc}")

    if input_hashes != _promotion_input_hashes(candidate):
        failures.append("candidate history changed during validation")
    if failures:
        raise ReplayValidationError(failures)
    return {
        "session_dates": session_dates,
        "promotion_input_hashes": input_hashes,
        "session_count": len(session_dates),
        "registrations": registrations,
        "best_quote_fills": best_quote_fills,
        "synthetic_fallback_fills": synthetic_fallback_fills,
        "official_open_fills": official_open_fills,
        "minute_vwap_0901_fills": minute_vwap_0901_fills,
        "minute_price_0901_fills": minute_price_0901_fills,
        "prior_paper_fills": prior_paper_fills,
        "signal_ledger_validation": signal_ledger_validation,
        "minute_curve_validation": minute_curve_validation,
        "benchmark_minute_validation": benchmark_validation,
        "mode_set": sorted(expected_markets),
        "final_open_positions": final_open_positions,
        "margin_carry_audit": margin_audit,
        "strict_intraday_audit": strict_intraday_audit,
        "provisional_research": ({
            "market": allow_provisional_research_market,
            "official_open_assumptions": signal_ledger_validation["provisional_open_assumptions"]["assumption_entries"],
            "nontrade_book_assumptions": strict_intraday_audit.get("provisional_nontrade_accounting_assumptions"),
            "complete_minute_source_coverage_verified": strict_intraday_audit.get("complete_minute_source_coverage_verified"),
            "source_gaps_may_change_results": True,
            "broker_or_exchange_execution_claimed": False,
        } if provisional_research else None),
        "ending_equity_twd": ending_equity,
        "allow_current_open_session": bool(allow_current_open_session),
        "current_open_session": current_open_session,
        "rebuild_receipt_sha256": _sha256(receipt_path),
        "state_sha256": _sha256(state_path),
    }


def _acquire_engine_lock(directory: Path):
    path = directory / ".engine.lock"
    path.touch(exist_ok=True)
    handle = path.open("a+", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise RuntimeError(
            f"paper ledger still has a live writer: {directory}"
        ) from None
    return handle


def _cutover_blockers(
    live: Path, candidate: Path, expected_markets: set[str], *, added_markets: set[str] | None = None
) -> list[str]:
    """Check the mutable live boundary separately from candidate validity.

    A replay can be internally valid but still be unsafe to publish when the
    paper engine has since advanced to a later session.  This check is run
    both before draining the writer and again under its lock.
    """

    live_path = live / "state.json"
    if not live_path.is_file():
        return [f"live paper state is missing: {live_path}"]
    live_state = _load_object(live_path)
    live_modes = live_state.get("modes") or {}
    candidate_modes = _load_object(candidate / "state.json").get("modes") or {}
    blockers: list[str] = []
    # Exclude a retired account only when it is absent from the explicitly
    # expected roster. A previously failed configuration may have hidden an
    # otherwise configured mode; validated restoration must not hide it again.
    retired = {m for m, row in live_modes.items()
               if row.get("configured_enabled") is False
               and isinstance(live_state.get("enabled_markets"), list)
               and m not in live_state["enabled_markets"]
               and m not in expected_markets}
    added = added_markets or set()
    aborted = None
    if added:
        from stockagent.live.day_trade_addition import validate_aborted_activation
        receipt = _load_object(candidate / "rebuild_receipt.json")
        if receipt.get("aborted_activation"):
            try:
                aborted = validate_aborted_activation(candidate, live=live)
            except (OSError, KeyError, TypeError, ValueError) as exc:
                blockers.append(f"aborted activation recovery is not valid: {exc}")
    if not added.issubset(expected_markets) or (added & set(live_modes) and aborted is None):
        blockers.append("added modes must be new members of the exact candidate mode set")
    # Only the separately validated never-funded aborted addition may already
    # have its new ID in live state. A restored historical mode is not an
    # addition and must remain in the ordinary roster/inventory checks.
    superseded_additions = added & set(live_modes) if aborted is not None else set()
    if set(live_modes) - retired - superseded_additions != expected_markets - added:
        blockers.append(
            f"live mode set differs from expected: {sorted(live_modes)}"
        )
    for market in sorted(expected_markets & set(live_modes)):
        live_mode = live_modes[market]
        candidate_mode = candidate_modes.get(market) or {}
        if int(live_mode.get("open_position_count") or 0) != 0 or any(
            int(position.get("signed_shares") or 0) != 0
            for position in (live_mode.get("positions") or {}).values()
            if isinstance(position, dict)
        ):
            blockers.append(f"{market}: live paper inventory remains open")
        live_date = str(live_mode.get("session_date") or "")
        candidate_date = str(candidate_mode.get("session_date") or "")
        if live_date and (
            not candidate_date
            or date.fromisoformat(candidate_date) < date.fromisoformat(live_date)
        ):
            blockers.append(
                f"{market}: candidate session {candidate_date or 'missing'} "
                f"precedes live session {live_date}"
            )
    if added:
        from stockagent.live.day_trade_addition import CONTRACT as ADDITION_CONTRACT
        receipt = _load_object(candidate / "rebuild_receipt.json")
        if receipt.get("contract") != ADDITION_CONTRACT or added != {receipt.get("added_market")}:
            blockers.append("added-mode cutover requires the matching independently validated additive receipt")
        else:
            from stockagent.live.day_trade_addition import (
                LEDGERS, evidence_path, retained_accounts_match,
                retained_quiescent_readiness_proof, sha,
            )
            prior = _load_object(evidence_path(candidate, receipt["prior_state"]))
            retained_live = {m: row for m, row in live_modes.items() if aborted is None or m not in added}
            if (not retained_accounts_match(prior.get("modes"), retained_live)
                    and retained_quiescent_readiness_proof(prior.get("modes"), retained_live,
                        observed_at=datetime.now(TAIPEI)) is None):
                blockers.append("retained live accounts changed after the additive snapshot")
            try:
                from scripts.repair_tw_day_trade_flat_opening import _require_evidenced_cutover_orders
                from scripts.reload_tw_day_trade_services_if_flat import terminal_entry_price_rejection
                _require_evidenced_cutover_orders(
                    {"modes": retained_live}, live / "events.jsonl", now=datetime.now(TAIPEI),
                    terminal_entry_validator=terminal_entry_price_rejection,
                )
            except (OSError, TypeError, ValueError) as exc:
                blockers.append(f"retained terminal paper orders are not proven: {exc}")
            # A flat heartbeat is harmless; losing an intervening decision,
            # order, fill, event or latency receipt is not. Recheck the complete
            # original byte streams again under the ordinary cutover locks.
            proofs = receipt.get("retained_execution_prefixes") or {}
            if aborted is not None:
                proofs = aborted["streams"]
            for name in LEDGERS:
                source = live / name
                proof = proofs.get(name)
                if proof is None:
                    changed = source.is_file() and source.stat().st_size > 0
                else:
                    changed = (not source.is_file()
                               or source.stat().st_size != proof["bytes"]
                               or sha(source) != proof["sha256"])
                if changed:
                    blockers.append(f"retained live execution bytes changed after the additive snapshot: {name}")
    return blockers


def _exchange_directories(left: Path, right: Path) -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    renameat2 = libc.renameat2
    renameat2.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    renameat2.restype = ctypes.c_int
    result = renameat2(
        AT_FDCWD,
        os.fsencode(left),
        AT_FDCWD,
        os.fsencode(right),
        RENAME_EXCHANGE,
    )
    if result != 0:
        error_number = ctypes.get_errno()
        raise OSError(error_number, os.strerror(error_number))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-dir", type=Path, required=True)
    parser.add_argument("--candidate-dir", type=Path, required=True)
    parser.add_argument(
        "--expected-market",
        action="append",
        required=True,
        help="Repeat once for every and only intended active paper mode.",
    )
    parser.add_argument(
        "--allow-current-open-session",
        action="store_true",
        help=(
            "Permit only the final Taipei-today session to remain open after "
            "validating its explicitly recorded counterfactual fill contract."
        ),
    )
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="Validate the candidate and print acceptance without exchanging directories.",
    )
    parser.add_argument(
        "--validation-receipt", type=Path,
        help="With --validate-only, atomically save the read-only acceptance proof outside both ledgers.",
    )
    parser.add_argument("--allow-margin-carry", action="store_true",
                        help="Explicit user-approved carried-history contract; requires full source/accounting audit and a flat old live account.")
    parser.add_argument("--added-market", action="append", default=[],
                        help="Explicit independent-mode addition, with retained-account/execution parity proof.")
    return parser


def _revalidate_margin_sources(candidate: Path, acceptance: dict[str, Any]) -> None:
    """Recheck the exact source evidence after expensive validation and drain."""
    audit = acceptance.get("margin_carry_audit") or acceptance.get("strict_intraday_audit")
    for name, digest in audit["source_hashes"].items():
        if _sha256(candidate / name) != digest:
            raise RuntimeError(f"audited carried candidate changed: {name}")
    for name, digest in audit["corporate_action_source_hashes"].items():
        if _sha256(Path(name)) != digest:
            raise RuntimeError(f"audited corporate-action source changed: {name}")
    for name, digest in audit.get("terminal_close_source_hashes", {}).items():
        if _sha256(Path(name)) != digest:
            raise RuntimeError(f"audited terminal close source changed: {name}")
    for field in ("official_open_fallback_source_hashes", "research_close_source_hashes",
                  "nontrade_source_hashes", "finmind_projection_source_hashes"):
        sources = audit.get(field, {})
        if not isinstance(sources, dict):
            raise ValueError(f"invalid audited source hash set: {field}")
        for name, digest in sources.items():
            if _sha256(Path(name)) != digest:
                raise RuntimeError(f"audited {field} source changed: {name}")
    calendar = audit.get("official_calendar_verification")
    if calendar is not None:
        if (not isinstance(calendar, dict) or not calendar.get("path")
                or not calendar.get("sha256")):
            raise ValueError("invalid audited official calendar evidence")
        # Resolve the same receipt-bound logical table as the audit. A
        # preserved legacy Parquet file is not the selected working generation.
        from scripts.audit_tw_day_trade_margin_replay import _verify_calendar_coverage
        try:
            current_calendar = _verify_calendar_coverage(
                _load_object(candidate / "rebuild_receipt.json"),
                acceptance["session_dates"], prefix=False,
            )
        except (OSError, KeyError, TypeError, ValueError, RuntimeError) as exc:
            raise RuntimeError(f"audited official calendar changed before cutover: {exc}") from exc
        if current_calendar != calendar:
            raise RuntimeError("audited official calendar changed before cutover")
    for name, expected in audit.get("minute_source_signatures", {}).items():
        stat = Path(name).stat()
        if [stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns] != list(expected):
            raise RuntimeError(f"audited fill-minute source changed: {name}")
    signal_lineage = acceptance["signal_ledger_validation"].get("provisional_signal_lineage") or {}
    signal_sources = signal_lineage.get("source_hashes", {})
    if not isinstance(signal_sources, dict):
        raise ValueError("invalid audited provisional signal source hashes")
    for name, digest in signal_sources.items():
        if _sha256(Path(name)) != digest:
            raise RuntimeError(f"audited provisional signal source changed: {name}")
    absence = acceptance["signal_ledger_validation"].get("absent_execution_price_validation") or {}
    for name, expected in absence.get("source_signatures", {}).items():
        path = Path(name)
        actual = [[p.stat().st_size, p.stat().st_mtime_ns, p.stat().st_ctime_ns]
                  for p in (path, path.with_suffix(".receipt.json"))]
        if actual != [list(value) for value in expected]:
            raise RuntimeError(f"audited absent-minute source changed: {name}")
    for name, expected in absence.get("raw_tick_source_signatures", {}).items():
        stat = Path(name).stat()
        if [stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns] != list(expected):
            raise RuntimeError(f"audited raw tick source changed: {name}")


def _revalidate_promotion_sources(candidate: Path, acceptance: dict[str, Any], *, margin_carry: bool) -> None:
    if margin_carry:
        _revalidate_margin_sources(candidate, acceptance)
        return
    component_acceptance = acceptance.get("new_component_acceptance")
    audited = component_acceptance or acceptance
    if not audited.get("strict_intraday_audit"):
        return
    component = candidate
    if component_acceptance:
        from stockagent.live.day_trade_addition import evidence_path
        component = evidence_path(candidate, _load_object(candidate / "rebuild_receipt.json")["new_mode_component"])
    _revalidate_margin_sources(component, audited)


def _require_added_runtime_policy(candidate: Path, added_markets: set[str]) -> None:
    """Validation may use disabled staging; actual cutover may not."""
    from stockagent.live.market_config import load_market_config
    from stockagent.live.market_status import short_file_fingerprint
    state = _load_object(candidate / "state.json")
    rebuild = _load_object(candidate / "rebuild_receipt.json")
    for market in added_markets:
        config = load_market_config(REPO_ROOT / "services/discord_bot/markets" / f"{market}.yaml")
        mode = state["modes"][market]
        if (config.market != market or not config.enabled or not config.day_trade_simulation_enabled
                or not config.day_trade_strict_intraday or config.day_trade_residual_margin_conversion
                or not config.day_trade_terminal_liquidation_unlimited_capacity
                or mode.get("terminal_close_contract") != TERMINAL_CLOSE_UNLIMITED_CONTRACT
                or mode.get("margin_carry_contract") is not None):
            raise RuntimeError(f"independent runtime paper/strict-close policy differs: {market}")
        if (not config.checkpoint_path or str(mode.get("checkpoint_fingerprint") or "")
                != short_file_fingerprint(Path(config.checkpoint_path))):
            raise RuntimeError(f"independent runtime checkpoint differs from accepted replay: {market}")
        authorization = rebuild.get("provisional_research_publication") or {}
        if "research_model" in authorization:
            from stockagent.live.day_trade_addition import _pin_research_model
            if (_pin_research_model(mode) != authorization["research_model"]
                    or Path(config.checkpoint_path).resolve() != Path(mode["checkpoint_path"]).resolve()
                    or Path(config.config_path).resolve() != Path(mode["config_path"]).resolve()):
                raise RuntimeError(f"independent research model source differs at cutover: {market}")


def _main_impl(*, before_exchange: Callable[[], None] | None = None, argv=None) -> None:
    args = build_parser().parse_args(argv)
    if args.validation_receipt is not None and not args.validate_only:
        raise ValueError("--validation-receipt requires --validate-only")
    live = args.live_dir.resolve(strict=True)
    candidate = args.candidate_dir.resolve(strict=True)
    if live == candidate or live in candidate.parents or candidate in live.parents:
        raise ValueError("live and candidate directories must be separate siblings")
    if live.stat().st_dev != candidate.stat().st_dev:
        raise RuntimeError("atomic directory exchange requires the same filesystem")
    if args.validation_receipt is not None:
        output = args.validation_receipt.resolve()
        if output.is_relative_to(live) or output.is_relative_to(candidate):
            raise ValueError("validation receipt must be outside both ledgers")
    expected_markets = {str(value).strip() for value in args.expected_market}
    if not expected_markets or "" in expected_markets:
        raise ValueError("--expected-market values must be non-empty")
    try:
        acceptance = _validate_rebuild(
            candidate,
            expected_markets=expected_markets,
            allow_current_open_session=bool(args.allow_current_open_session),
            allow_margin_carry=bool(args.allow_margin_carry),
        )
    except ReplayValidationError as exc:
        if args.validation_receipt is not None:
            _atomic_json(args.validation_receipt, {
                "status": "failed_validation", "cutover": {"ready": False},
                "failure_count": len(exc.failures), "failures": exc.failures,
                "candidate_directory": str(candidate),
            })
        raise
    added_markets = set(getattr(args, "added_market", ()) or ())
    cutover_blockers = _cutover_blockers(live, candidate, expected_markets, added_markets=added_markets)
    if args.validate_only:
        result = {
            "status": "validated" if not cutover_blockers else "validated_not_promotable",
            "acceptance": acceptance,
            "cutover": {"ready": not cutover_blockers, "blockers": cutover_blockers},
        }
        if args.validation_receipt is not None:
            _atomic_json(args.validation_receipt, result)
        print(
            json.dumps(
                result,
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            )
        )
        return

    if cutover_blockers:
        raise RuntimeError("replay cutover blocked: " + "; ".join(cutover_blockers))

    # Reject expired source evidence while the old writer is still serving.
    # The same fence is required again under both writer locks.
    _revalidate_promotion_sources(candidate, acceptance, margin_carry=args.allow_margin_carry)

    # The service coordinator can drain writers only AFTER expensive source
    # validation, avoiding minutes of needless Gateway downtime. The callback
    # cannot bypass validation; the exact inputs are rechecked under locks.
    if before_exchange is not None:
        before_exchange()
    live_lock = _acquire_engine_lock(live)
    candidate_lock = _acquire_engine_lock(candidate)
    exchanged = False
    try:
        # Recheck under both writer locks. A source-backed carried candidate
        # must never erase a still-open pre-existing live account.
        if acceptance["promotion_input_hashes"] != _promotion_input_hashes(candidate):
            raise RuntimeError("candidate history changed after validation")
        locked_blockers = _cutover_blockers(live, candidate, expected_markets, added_markets=added_markets)
        if locked_blockers:
            raise RuntimeError(
                "replay cutover changed while draining: "
                + "; ".join(locked_blockers)
            )
        if _sha256(candidate / "state.json") != acceptance["state_sha256"] or _sha256(candidate / "rebuild_receipt.json") != acceptance["rebuild_receipt_sha256"]:
            raise RuntimeError("candidate changed after validation")
        if added_markets:
            _require_added_runtime_policy(candidate, added_markets)
            # Keep the retained candidate byte/value exact. Only disclose the
            # proven source-side calendar projection; the restarted engine
            # remains responsible for fresh readiness and eligibility.
            from stockagent.live.day_trade_addition import (
                evidence_path, retained_quiescent_readiness_proof,
            )
            addition_receipt = _load_object(candidate / "rebuild_receipt.json")
            prior_modes = _load_object(evidence_path(candidate, addition_receipt["prior_state"]))["modes"]
            live_modes = _load_object(live / "state.json")["modes"]
            projection = retained_quiescent_readiness_proof(prior_modes,
                {market: live_modes[market] for market in prior_modes}, observed_at=datetime.now(TAIPEI))
            if projection is not None:
                acceptance["retained_source_readiness_projection"] = projection
        if args.allow_margin_carry:
            from stockagent.live.market_config import load_market_config
            from stockagent.live.tw_share_replacement import ODD_LOT_BOARD_PRICE
            for market in expected_markets:
                config = load_market_config(REPO_ROOT / "services/discord_bot/markets" / f"{market}.yaml")
                if not config.day_trade_residual_margin_conversion or config.day_trade_odd_lot_execution_policy != ODD_LOT_BOARD_PRICE:
                    raise RuntimeError(f"runtime margin/odd-lot policy not enabled: {market}")
                candidate_mode = _load_object(candidate / "state.json")["modes"][market]
                if (candidate_mode.get("terminal_close_contract") == TERMINAL_CLOSE_UNLIMITED_CONTRACT
                        and not config.day_trade_terminal_liquidation_unlimited_capacity):
                    raise RuntimeError(f"runtime terminal close policy not enabled: {market}")
        _revalidate_promotion_sources(candidate, acceptance, margin_carry=args.allow_margin_carry)
        _exchange_directories(live, candidate)
        exchanged = True
        promotion_receipt = {
            "schema_version": 3,
            "promoted_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
            "simulation_only": True,
            "production_order_possible": False,
            "promotion_method": "same_filesystem_atomic_directory_exchange",
            "live_directory": str(live),
            "rollback_directory": str(candidate),
            "acceptance": acceptance,
        }
        _atomic_json(live / "promotion_receipt.json", promotion_receipt)
    except Exception:
        if exchanged:
            _exchange_directories(live, candidate)
        raise
    finally:
        candidate_lock.close()
        live_lock.close()

    print(
        json.dumps(
            {
                "status": "promoted",
                "live_directory": str(live),
                "rollback_directory": str(candidate),
                "acceptance": acceptance,
            },
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        )
    )


def main(*, before_exchange: Callable[[], None] | None = None, argv=None) -> None:
    from stockagent.live.paper_validation_hash import validation_hash_scope
    with validation_hash_scope():
        _main_impl(before_exchange=before_exchange, argv=argv)


if __name__ == "__main__":
    main()
