#!/usr/bin/env python3
"""Build one TX benchmark account shared by the full walk-forward test horizon."""

from __future__ import annotations

import argparse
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
from scripts.prepare_tw_futures_flat_holiday_tx import _load_inputs
from scripts.prepare_tx_one_contract_research_window import assemble, by_month_day
from stockagent.data.tw_futures_benchmark import (
    TX_ONE_CONTRACT_INITIAL_MARGIN_POLICY,
    TxOneContractReplayContext,
    tx_one_contract_replay_from_payload,
)
from stockagent.data.walkforward import build_expanding_year_folds
from stockagent.training.futures_tx_reporting import TX_CONTINUOUS_MARGIN_REPORT_PLAN


def build(projection, review, market_readback, scope_path, scope_sha, output):
    proof, objects, account_days, mark_path, market, gap_path, _ = _load_inputs(
        projection, review, market_readback, scope_path, scope_sha,
    )
    dates = market["date"].to_numpy()
    folds = build_expanding_year_folds(dates, min_train_years=1, val_years=1, split_start_year=2011)
    if len(dates) != 3850 or len(folds) != 14:
        raise ValueError("the continuous TX study requires the 3,850-session input and all 14 folds")
    first = min(int(fold.test_indices[0]) for fold in folds)
    stop = max(int(fold.test_indices[-1]) for fold in folds) + 1
    windows = {str(fold.fold_id): [int(fold.test_indices[0]) - first,
                                   int(fold.test_indices[-1]) + 1 - first]
               for fold in folds}
    daily_frame, rule_frame = (pl.read_parquet(objects[name]) for name in ("tx_daily.parquet", "tx_rules.parquet"))
    keys = ["date", "physical_contract"]
    if not daily_frame.select(keys).sort(keys).equals(rule_frame.select(keys).sort(keys)):
        raise ValueError("TX financial prices and margin requirements differ in physical contract coverage")
    daily, rules = by_month_day(daily_frame), by_month_day(rule_frame)
    rolls = {row["date"]: row for row in market.filter(pl.col("cash_settlement_event")).iter_rows(named=True)}
    pre_expiry = {(day, row["pre_expiry_contract"]): row for day, row in rolls.items()}
    marks = market.slice(first, stop - first).to_dicts()
    opening_day = marks[0]["date"]
    opening_contract = daily[opening_day, marks[0]["contract"]]["physical_contract"]
    sources = (projection, review, market_readback, scope_path, gap_path, mark_path, *objects.values())
    pins = {str(path.resolve()): sha256_file(path) for path in sources}
    opening_fee = dict(exchange_fee_twd=20., broker_fee_twd=40.,
                       fee_evidence="User's research network order commission NT$60 per TX")
    expiry_fee = dict(exchange_fee_twd=8., broker_fee_twd=52.,
                      fee_evidence="User's TX cash delivery commission equals the network order total NT$60")
    output.mkdir(parents=True, exist_ok=False)
    results = {}
    for clock in ("08:45", "09:00"):
        tag = clock.replace(":", "")
        entry = pinned(proof["outputs"][f"eligible_prior_listing_{tag}"])
        opening = pl.scan_parquet(entry).filter(
            (pl.col("date") == opening_day) & (pl.col("physical_contract") == opening_contract)
        ).collect()
        if opening.height != 1:
            raise ValueError(f"missing unique TX opening evidence for {clock}: {opening_day}")
        events, capital = assemble(
            marks, daily, rules, pre_expiry, rolls,
            opening=opening.row(0, named=True), clock=clock, opening_fee=opening_fee,
            settlement_fee=expiry_fee, marks_source_sha256=pins[str(mark_path.resolve())],
            fund_opening_margin_changes=True,
        )
        clock_root = output / tag
        event_plan = clock_root / "events.json"
        atomic_write_json(event_plan, {
            "contract": "tx_one_contract_dated_account_event_plan_research_v1",
            "account_policy": TX_ONE_CONTRACT_INITIAL_MARGIN_POLICY,
            "decision_dates": [str(row["date"]) for row in marks],
            "account_only_dates": [str(day) for day in account_days if opening_day < day < marks[-1]["date"]],
            "events": events,
            "initial_capital_twd": capital,
            "source_sha256": {**pins, str(entry.resolve()): sha256_file(entry)},
            "research_assumptions": [
                "One long TX contract from the first strategy test day, at the retained outright opening reference.",
                "At expiry use the official final settlement for the old contract and the observed next-contract minute VWAP.",
                "Reserve one initial margin during replacement, carrying the expired contract's pending cash settlement separately.",
                "Book exchange marks on actual trading sessions. Keep the same position through closed sessions.",
                "Keep profits in cash, top up to the full effective initial margin, and exclude deposits from returns.",
            ],
        })
        replay_dir = clock_root / "deployment"
        receipt = write_account_event_replay(event_plan, sha256_file(event_plan), replay_dir)
        replay_path = replay_dir / "tx_one_contract_replay.json"
        context = json.loads((replay_dir / "tx_one_contract_context.json").read_bytes())
        replay = tx_one_contract_replay_from_payload(json.loads(replay_path.read_bytes()),
                                                    context=TxOneContractReplayContext(**context))
        final_equity = replay["equity_twd"]
        cash = replay["external_deposit_twd"]
        net = replay["gross_pnl_twd"] - replay["transaction_and_settlement_cost_twd"]
        np.testing.assert_allclose(np.diff(np.r_[capital, final_equity]) - cash, net, rtol=0., atol=2e-8)
        market_nodes = replay["market_session_mask"]
        market_contracts = replay["end_contract_months"][market_nodes]
        original_margins = np.asarray([
            rules[row["date"], str(contract).split(":")[1]]["settlement_initial"]
            for row, contract in zip(marks, market_contracts, strict=True)
        ])
        if (np.any(final_equity[market_nodes] < original_margins - 1e-8)
                or np.any(replay["end_contract_months"] == "")
                or np.any(replay["close_trade_count"])
                or int(replay["open_trade_count"].sum()) != receipt["rolls"] + 1
                or np.any(net[~market_nodes]) or np.any(cash[~market_nodes])):
            raise ValueError(f"TX continuous account did not maintain one fully funded contract for {clock}")
        plan = clock_root / "report_plan.json"
        atomic_write_json(plan, {
            "contract": TX_CONTINUOUS_MARGIN_REPORT_PLAN,
            "decision_time": clock,
            "fold_windows": windows,
            "continuous": {"path": str(replay_path.relative_to(clock_root)), "sha256": sha256_file(replay_path),
                           "context": context},
        })
        results[tag] = {
            "first_test_date": str(opening_day), "last_test_date": str(marks[-1]["date"]),
            "decision_days": len(marks), "aligned_account_only_days": int((~market_nodes).sum()),
            "verified_rolls": receipt["rolls"], "initial_margin_twd": capital,
            "max_one_contract_margin_twd": float(replay["peak_reserved_margin_twd"].max()),
            "external_deposit_twd": float(cash.sum()),
            "trading_pnl_twd": float(net.sum()),
            "commission_and_transaction_tax_twd": float(replay["transaction_and_settlement_cost_twd"].sum()),
            "final_equity_twd": float(final_equity[-1]),
            "time_weighted_return": float(np.expm1(replay["benchmark_log_returns"].sum())),
            "report_plan": str(plan.resolve()), "report_plan_sha256": sha256_file(plan),
        }
    report = {"contract": TX_CONTINUOUS_MARGIN_REPORT_PLAN, "source_decision_days": len(dates),
              "folds": len(folds), "cases": results}
    atomic_write_json(output / "summary.json", report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("projection", "review", "market-readback", "scope-path", "output"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    parser.add_argument("--scope-sha", required=True)
    print(json.dumps(build(**vars(parser.parse_args())), ensure_ascii=False))


if __name__ == "__main__":
    main()
