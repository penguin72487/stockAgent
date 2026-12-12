#!/usr/bin/env python3
"""Prepare one-TX research accounts on the observed full-history holiday-flat scope."""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import UTC, date, datetime
import json
from pathlib import Path
import sys

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json, sha256_file
from scripts.build_tw_derivative_v5_account_review import pinned
from scripts.build_tx_account_mark_reference import write_account_event_replay
from scripts.prepare_tx_one_contract_research_window import assemble, by_month_day
from stockagent.data.tw_futures_holiday_flat_scope import read_flat_holiday_scope
from stockagent.data.walkforward import build_expanding_year_folds
from stockagent.training.futures_tx_reporting import TX_FLAT_HOLIDAY_REPORT_PLAN


_FEE = {
    "exchange_fee_twd": 20.0, "broker_fee_twd": 40.0,
    "fee_evidence": "Declared fixed NT$60 per trade in the retained TX research case",
}
_SETTLEMENT_FEE = {
    "exchange_fee_twd": 8.0, "broker_fee_twd": 0.0,
    "fee_evidence": "TAIFEX cash delivery fee used in the retained TX research case, with no extra research expiry charge",
}
_ASSUMPTIONS = [
    "Use source-certified one-minute outright TX trades for opening, closing before an excluded holiday, and re-entry.",
    "Carry one contract through the admitted observations; stay flat through the excluded account events.",
    "Book the official settlement marks and final fixing in the existing 17:30 and 14:30 research order; broker posting times are outside this study.",
    "Use declared fixed research commissions and historically dated statutory tax; individual broker commissions are outside this study.",
    "External margin top-ups are separate from trading P&L and time-weighted returns.",
]


def _load_inputs(projection, review, market_readback, scope_path, scope_sha):
    decision_proof = json.loads(review.read_bytes())
    financial_proof = json.loads(projection.read_bytes())
    if (financial_proof["contract"] != "tw_tx_v22_verified_remote_financial_projection_v1"
            or financial_proof["financial_sha256"] != {
                "daily/continuous_daily.parquet": decision_proof["financial_daily_sha256"],
                "rules/rules.parquet": decision_proof["financial_rules_sha256"],
            }):
        raise ValueError("financial projection differs from the approved futures release")
    parent = projection.parent
    objects = {name: pinned({**info, "path": str(parent / name)}) for name, info in financial_proof["files"].items()}
    calendar = pl.read_parquet(objects["source_dates.parquet"])
    decisions = calendar.filter(~pl.col("accounting_only_date"))["date"]
    scope_doc = json.loads(scope_path.read_bytes())
    gaps_path = pinned(scope_doc["outputs"]["excluded_account_days"])
    gaps = pl.read_parquet(gaps_path)
    scope = read_flat_holiday_scope(
        scope_path, scope_sha, decisions.to_numpy(), required_exclusions=set(gaps["account_date"].cast(pl.String)),
    )
    account_days = calendar.filter(pl.col("accounting_only_date"))["date"].to_list()
    if not set(account_days).issubset(scope.excluded_dates):
        raise ValueError("TX source calendar has an unexpected nonmarket settlement date")
    market_proof = json.loads(market_readback.read_bytes())
    market_path = pinned(market_proof["market_event_inputs"])
    market = pl.read_parquet(market_path)
    if market["date"].to_list() != decisions.to_list():
        raise ValueError("TX market events must cover precisely the source decision calendar")
    return decision_proof, objects, account_days, market_path, market, gaps_path, gaps


def build(projection, review, market_readback, scope_path, scope_sha, output, report):
    if output.exists() or report.exists():
        raise FileExistsError("use fresh TX holiday replay paths")
    proof, objects, account_days, market_path, market, gaps_path, gaps = _load_inputs(
        projection, review, market_readback, scope_path, scope_sha,
    )
    dates = market["date"].to_numpy()
    folds = build_expanding_year_folds(dates, min_train_years=1, val_years=1, split_start_year=2011)
    if len(dates) != 3850 or len(folds) != 14:
        raise ValueError("TX replay requires the fixed full-history 3850-date, 14-fold scope")
    tests = {str(fold.fold_id): (int(fold.test_indices[0]), int(fold.test_indices[-1]) + 1) for fold in folds}
    raw_marks = market.to_dicts()
    daily_frame = pl.read_parquet(objects["tx_daily.parquet"])
    rules_frame = pl.read_parquet(objects["tx_rules.parquet"])
    keys = ["date", "physical_contract"]
    if not daily_frame.select(keys).sort(keys).equals(rules_frame.select(keys).sort(keys)):
        raise ValueError("TX financial projection daily prices and margin do not cover the same physical lives")
    daily = by_month_day(daily_frame)
    rules = by_month_day(rules_frame)
    roll_rows = market.filter(pl.col("cash_settlement_event"))
    rolls = {row["date"]: row for row in roll_rows.iter_rows(named=True)}
    pre_expiry = {(row["date"], row["pre_expiry_contract"]): row for row in rolls.values()}
    ends = set(gaps["last_market_date"])
    starts = set(gaps["next_market_date"])
    by_day = {row["date"]: row["contract"] for row in raw_marks}
    start_dates = {raw_marks[first]["date"] for first, _ in tests.values()}
    target = starts | ends | start_dates | {raw_marks[0]["date"]}
    sources = (projection, review, market_readback, scope_path, gaps_path, market_path, *objects.values())
    pins = {str(p.resolve()): sha256_file(p) for p in sources}
    output.mkdir(parents=True)
    observed = {}
    for clock in ("08:45", "09:00"):
        tag = clock.replace(":", "")
        entry = pinned(proof["outputs"][f"eligible_prior_listing_{tag}"])
        quotes = pl.scan_parquet(entry).filter(
            pl.col("date").is_in(sorted(target)) & pl.col("physical_contract").str.starts_with("TX:")
            & (pl.col("entry_volume") >= 1)
        ).with_columns(
            pl.col("physical_contract").str.extract(r"^TX:(\d{6})@").alias("contract"),
        ).collect()
        quote_book = by_month_day(quotes)
        absent = sorted(day for day in target if (day, by_day[day]) not in quote_book)
        if absent:
            raise ValueError(f"TX {clock} misses independently observed boundary trades on {absent}")
        boundary = {day: quote_book[day, by_day[day]] for day in target}
        shared = dict(daily=daily, rules=rules, pre_expiry=pre_expiry, rolls=rolls, clock=clock,
                      opening_fee=_FEE, settlement_fee=_SETTLEMENT_FEE,
                      marks_source_sha256=pins[str(market_path.resolve())])
        events, initial_capital = assemble(
            raw_marks, opening=boundary[raw_marks[0]["date"]], **shared,
            holiday_exits={day: boundary[day] for day in ends},
            holiday_reentries={day: boundary[day] for day in starts},
        )
        events_by_date = defaultdict(list)
        for event in events:
            events_by_date[date.fromisoformat(event["time"][:10])].append(event)
        evidence = {**pins, str(entry.resolve()): sha256_file(entry)}
        clock_root = output / tag
        clock_root.mkdir()

        def write_window(name, first, stop, *, independent=False):
            owned = [row["date"] for row in raw_marks[first:stop]]
            window_events = [item for day in owned for item in events_by_date[day]]
            capital = initial_capital
            event_plan = {}
            if first:
                opening, capital = assemble([raw_marks[first]], opening=boundary[owned[0]], **shared)
                if independent:
                    event_plan["independent_opening"] = opening[0]
                else:
                    window_events.insert(0, opening[0])
            event_plan.update({
                "contract": "tx_one_contract_dated_account_event_plan_research_v1",
                "decision_dates": [str(day) for day in owned],
                "account_only_dates": [str(day) for day in account_days if owned[0] <= day <= owned[-1]],
                "flat_market_dates": [str(day) for day in owned if day in ends],
                "events": window_events, "initial_capital_twd": capital,
                "source_sha256": evidence, "research_assumptions": _ASSUMPTIONS,
            })
            plan_path = clock_root / f"events_{name}.json"
            atomic_write_json(plan_path, event_plan)
            replay_dir = clock_root / name
            receipt = write_account_event_replay(plan_path, sha256_file(plan_path), replay_dir)
            replay = replay_dir / "tx_one_contract_replay.json"
            context = json.loads((replay_dir / "tx_one_contract_context.json").read_bytes())
            return {"path": str(replay.relative_to(clock_root)), "sha256": sha256_file(replay),
                    "context": context}, receipt

        _, full = write_window("full_market", 0, len(raw_marks))
        continuous, deployment = write_window("deployment", tests["1"][0], len(raw_marks))
        independents = {fold: write_window(f"fold_{fold}", *window, independent=True)[0]
                        for fold, window in tests.items()}
        plan = clock_root / "report_plan.json"
        atomic_write_json(plan, {
            "contract": TX_FLAT_HOLIDAY_REPORT_PLAN, "decision_time": clock,
            "holiday_exclusion_scope_sha256": scope_sha,
            "flat_market_dates": [str(day) for day in sorted(ends)],
            "independent_folds": independents, "continuous": continuous,
        })
        observed[clock] = {
            "report_plan": str(plan.resolve()), "report_plan_sha256": sha256_file(plan),
            "verified_fold_replays": len(independents), "full_market": full, "deployment": deployment,
            "flat_gap_exit_days": len(ends), "verified_boundary_trades": len(boundary),
        }
    result = {"contract": TX_FLAT_HOLIDAY_REPORT_PLAN, "observed_at_utc": datetime.now(UTC).isoformat(),
              "market_sessions": len(dates), "excluded_holiday_dates": gaps.height, "clocks": observed,
              "actual_broker_cost_and_posting_verified": False, "training_started": False,
              "method": _ASSUMPTIONS}
    atomic_write_json(report, result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("projection", "review", "market-readback", "scope-path", "output", "report"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    parser.add_argument("--scope-sha", required=True)
    print(json.dumps(build(**vars(parser.parse_args())), ensure_ascii=False))


if __name__ == "__main__":
    main()
