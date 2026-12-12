#!/usr/bin/env python3
"""Render the continuous TX benchmark against completed dated strategy ledgers."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import time
from types import SimpleNamespace

import numpy as np

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.backtest import report
from stockagent.training.futures_account_artifact_contract import (
    FUTURES_ACCOUNT_ARTIFACT_ABI,
    FUTURES_ACCOUNT_PREFIX,
)
from stockagent.training.futures_tx_reporting import (
    TX_CONTINUOUS_MARGIN_REPORT_PLAN,
    load_tx_account_report_plan,
)


def read_json(path):
    return json.loads(path.read_bytes())


def artifact_identity(path):
    value = path.stat()
    return value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns


def read_return_rows(path, tx, mode_details, *, archive_sha=None):
    """Read the small report projection of an already completed ledger archive."""
    identity = artifact_identity(path)
    if archive_sha is not None and sha256_file(path) != archive_sha:
        raise ValueError(f"stitched strategy archive differs from its publication receipt: {path}")
    prefix = FUTURES_ACCOUNT_PREFIX
    with np.load(path, allow_pickle=False) as archive:
        dates = archive[prefix + "dates"]
        decisions = archive[prefix + "decision_dates"]
        mask = archive[prefix + "account_only_mask"]
        strategy = archive[prefix + "strategy_returns"].astype(np.float64)
        turnover = archive[prefix + "turnovers"].astype(np.float64)
        bindings = {
            "abi": FUTURES_ACCOUNT_ARTIFACT_ABI,
            "event_source_fingerprint": mode_details["futures_account_source_fingerprint"],
            "execution_release_fingerprint": mode_details["futures_execution_release_fingerprint"],
            "calendar_fingerprint": tx["account_calendar_fingerprint"],
            "expected_calendar_fingerprint": tx["account_calendar_fingerprint"],
        }
        if any(archive[prefix + key].item() != expected for key, expected in bindings.items()):
            raise ValueError(f"strategy source, execution, or calendar pin differs: {path}")
    if (artifact_identity(path) != identity
            or not np.array_equal(dates, tx["dates"])
            or not np.array_equal(decisions, tx["decision_dates"])
            or mask.dtype != np.bool_
            or not np.array_equal(mask, ~tx["market_session_mask"])
            or strategy.shape != dates.shape or turnover.shape != dates.shape
            or np.isnan(strategy).any() or np.isposinf(strategy).any()
            or not np.isfinite(turnover).all()):
        raise ValueError(f"strategy return rows do not match the pinned TX calendar: {path}")
    binding = {"path": str(path), "bytes": identity[1], "mtime_ns": identity[2],
               "daily_log_return_sha256": hashlib.sha256(strategy.tobytes()).hexdigest()}
    if archive_sha is not None:
        binding["archive_sha256"] = archive_sha
    return dates, strategy, turnover, binding


def summarize(dates, strategy, benchmark, turnover):
    result = report._build_plot_result(strategy, benchmark)
    result.turnovers = turnover
    metrics = report.compute_metrics(result)
    reference = report.compute_metrics(report._build_plot_result(benchmark, benchmark))
    return {"date_start": str(dates[0]), "date_end": str(dates[-1]), "account_days": len(dates),
            "strategy": metrics, "tx": reference}


def write_comparison(stage, prefix, label, rows, tx):
    dates, strategy, turnover = rows
    benchmark = tx["benchmark_log_returns"]
    report.plot_fold_first_year_returns_log10(
        [dates], [strategy], [benchmark], stage / f"{prefix}_equity_log10.png",
        scope_label=label, benchmark_label=report.TX_CONTINUOUS_MARGIN_LABEL,
        show_all_folds=prefix == "first_year",
    )
    with (stage / f"{prefix}_daily.csv").open("w", encoding="utf-8", newline="") as handle:
        columns = ("dates", "market_session_mask", "end_contract_months", "open_trade_count",
                   "cash_settlement_mask", "gross_pnl_twd", "transaction_and_settlement_cost_twd",
                   "external_deposit_twd", "cumulative_external_deposit_twd", "equity_twd",
                   "peak_reserved_margin_twd", "benchmark_log_returns")
        writer = csv.writer(handle)
        writer.writerow((*columns, "strategy_log_returns", "strategy_turnover", "tx_nav", "strategy_nav"))
        writer.writerows(zip(*(tx[key] for key in columns), strategy, turnover,
                             report._safe_equity_for_plot(benchmark),
                             report._safe_equity_for_plot(strategy), strict=True))
    summary = summarize(dates, strategy, benchmark, turnover)
    summary.update(initial_equity_twd=tx["incoming_equity_twd"],
                   initial_cumulative_external_deposit_twd=tx["incoming_cumulative_external_deposit_twd"],
                   trading_pnl_twd=float(np.sum(tx["gross_pnl_twd"] - tx["transaction_and_settlement_cost_twd"])),
                   commission_and_tax_twd=float(np.sum(tx["transaction_and_settlement_cost_twd"])),
                   external_deposit_twd=float(tx["external_deposit_twd"].sum()),
                   end_equity_twd=float(tx["equity_twd"][-1]), rolls=int(tx["cash_settlement_mask"].sum()),
                   tx_daily_return_correlation=(float(np.corrcoef(strategy, benchmark)[0, 1])
                                                if np.isfinite(strategy).all()
                                                and strategy.std() and benchmark.std() else None))
    return summary


def refresh(strategy_root, output_root, plan, clock, *, scope):
    progress_path = strategy_root / "progress.json"
    if not progress_path.is_file():
        return {"state": "waiting_for_training"}
    progress = read_json(progress_path)
    last_fold_only = scope != "history"
    selected = [14] if scope == "fold14" else sorted(plan.folds)
    finished = progress["fold"]["completed_ids"]
    if not finished or (last_fold_only and progress["state"] != "complete"):
        return {"state": "waiting_for_completed_folds"}
    if finished != selected[:len(finished)]:
        raise ValueError("completed strategy folds are not a prefix of the requested study")
    if last_fold_only:
        if finished != selected:
            raise ValueError("completed strategy run is missing the final fold")
        finished = [14]
    manifest_path = strategy_root / "run_manifest.json"
    manifest = read_json(manifest_path)
    if (manifest["execution_mode"] != "tw_stock_context_futures_portfolio"
            or manifest["selected_fold_ids"] != selected
            or not manifest["decision_clock"].startswith(clock + "_")):
        raise ValueError("strategy manifest does not match the requested clock and folds")
    mode_details = manifest["mode_details"]
    coverage_path = strategy_root / "walkforward_deployment_coverage.json"
    if not last_fold_only:
        if not coverage_path.is_file():
            return {"state": "waiting_for_stitched_publication"}
        coverage = read_json(coverage_path)
        if coverage["stitched_fold_ids"] != finished:
            return {"state": "waiting_for_stitched_publication"}
        if (coverage["fabricated_gap_rows"] != 0
                or any(coverage[key] != mode_details[key] for key in (
                    "futures_account_source_fingerprint", "futures_execution_release_fingerprint",
                ))):
            raise ValueError("completed stitched coverage differs from the run manifest")
    pinned_inputs = {str(manifest_path): sha256_file(manifest_path)}
    if not last_fold_only:
        pinned_inputs[str(coverage_path)] = sha256_file(coverage_path)
    destination = output_root / f"through-fold-{finished[-1]:02d}"
    receipt_path = destination / "report_receipt.json"
    if receipt_path.is_file() and read_json(receipt_path)["inputs_sha256"] != pinned_inputs:
        revision = hashlib.sha256(json.dumps(pinned_inputs, sort_keys=True).encode()).hexdigest()[:10]
        destination = destination.with_name(f"{destination.name}-{revision}")
        receipt_path = destination / receipt_path.name
    if receipt_path.is_file():
        receipt = read_json(receipt_path)
        if (receipt["inputs_sha256"] != pinned_inputs or receipt["tx_report_plan_sha256"] != plan.sha256
                or any(sha256_file(destination / name) != digest
                       for name, digest in receipt["outputs_sha256"].items())):
            raise ValueError(f"existing report failed independent readback: {destination}")
        return {"state": "ready", "folds": finished, "report": str(destination)}
    output_root.mkdir(parents=True, exist_ok=True)
    series = []
    bindings = []
    with tempfile.TemporaryDirectory(dir=output_root, prefix=".tx-continuous-report-") as directory:
        staged = Path(directory) / "report"
        staged.mkdir()
        for fold in finished:
            fold_root = strategy_root / f"fold_{fold:02d}"
            marker_path = fold_root / "fold_complete.json"
            marker = read_json(marker_path)
            if (marker["status"] != "complete" or marker["fold_id"] != fold
                    or marker["backtest_npz"] != "test_backtest.npz"):
                raise ValueError(f"invalid completed strategy fold: {fold_root}")
            tx = plan.independent(fold)
            days = tx["decision_dates"]
            if (len(days) != marker["test_rows"] or str(days[0]) != marker["test_date_start"]
                    or str(days[-1]) != marker["test_date_end"]):
                raise ValueError(f"completed strategy fold has different test dates: {fold_root}")
            dates, strategy, turnover, binding = read_return_rows(
                fold_root / marker["backtest_npz"], tx, mode_details,
            )
            bindings.append({**binding, "fold": fold, "completion_sha256": sha256_file(marker_path)})
            if last_fold_only:
                summaries = {"fold_test": write_comparison(
                    staged, "fold_test", "Fold 14 Strategy Test / Continuous TX",
                    (dates, strategy, turnover), tx,
                )}
            else:
                first_year = dates.astype("datetime64[Y]") == days[0].astype("datetime64[Y]")
                series.append((dates[first_year], strategy[first_year], turnover[first_year]))
        if not last_fold_only:
            full_tx, _ = plan.continuous_replay
            stitched_dates = full_tx["decision_dates"][:coverage["rows"]]
            tx = plan.stitched(stitched_dates, require_account_start=True)
            if (str(stitched_dates[-1]) != coverage["date_end"]
                    or str(stitched_dates[0]) != coverage["date_start"]
                    or np.count_nonzero(~tx["market_session_mask"]) != coverage["account_only_event_rows"]):
                raise ValueError("stitched coverage and continuous TX account range differ")
            dates, strategy, turnover, binding = read_return_rows(
                strategy_root / "walkforward_deployment_backtest.npz", tx, mode_details,
                archive_sha=coverage["dated_replay_archive_sha256"],
            )
            bindings.append(binding)
            first_year_rows = tuple(np.concatenate(column) for column in zip(*series, strict=True))
            if not np.array_equal(first_year_rows[0], dates):
                raise ValueError("first test years do not cover the stitched TX account calendar")
            summaries = {
                "first_year": write_comparison(staged, "first_year", "Fold Test (Strategy Resets) / Continuous TX",
                                               first_year_rows, tx),
                "stitched": write_comparison(staged, "stitched", "Stitched Strategy / Continuous TX",
                                             (dates, strategy, turnover), tx),
            }
        atomic_write_json(staged / "metrics.json", summaries)
        if any(sha256_file(Path(path)) != digest for path, digest in pinned_inputs.items()):
            raise ValueError("training report inputs changed while rendering")
        atomic_write_json(staged / receipt_path.name, {
            "contract": TX_CONTINUOUS_MARGIN_REPORT_PLAN,
            "decision_time": clock,
            "folds": finished,
            "strategy_root": str(strategy_root),
            "inputs_sha256": pinned_inputs,
            "strategy_projections": bindings,
            "tx_report_plan_sha256": plan.sha256,
            "tx_replay_sha256": plan.continuous.sha256,
            "outputs_sha256": {path.name: sha256_file(path) for path in staged.iterdir()},
        })
        staged.rename(destination)
    return {"state": "ready", "folds": finished, "report": str(destination)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", nargs=4, action="append", required=True,
                        metavar=("CLOCK", "SCOPE", "TRAINING_ROOT", "REPORT_SUBDIR"))
    parser.add_argument("--plan-root", required=True, type=Path)
    parser.add_argument("--plan-summary-sha", required=True)
    parser.add_argument("--output-root", required=True, type=Path)
    parser.add_argument("--poll-seconds", type=int)
    args = parser.parse_args()
    if args.poll_seconds is not None and args.poll_seconds <= 0:
        parser.error("poll interval must be positive")
    summary_path = args.plan_root / "summary.json"
    if sha256_file(summary_path) != args.plan_summary_sha:
        parser.error("pinned TX plan summary changed")
    summary = read_json(summary_path)
    plans = {}
    for tag, scope, _, report_subdir in args.case:
        if (tag not in {"0845", "0900"} or scope not in {"history", "control14", "fold14"}
                or Path(report_subdir).is_absolute() or ".." in Path(report_subdir).parts):
            parser.error("invalid study clock, report scope or subdirectory")
        if tag not in plans:
            clock = f"{tag[:2]}:{tag[2:]}"
            plan = load_tx_account_report_plan(SimpleNamespace(
                tw_futures_tx_account_report_plan_path=args.plan_root / tag / "report_plan.json",
                tw_futures_tx_account_report_plan_sha256=summary["cases"][tag]["report_plan_sha256"],
                tw_futures_portfolio_decision_time=clock,
            ))
            if plan.continuous_replay[0]["account_policy"] is None:
                parser.error("report plan does not select continuous full initial margin")
            plans[tag] = (clock, plan)
    while True:
        cases = {}
        for tag, scope, raw_strategy, report_subdir in args.case:
            clock, plan = plans[tag]
            try:
                cases[report_subdir] = refresh(Path(raw_strategy), args.output_root / report_subdir,
                                               plan, clock, scope=scope)
            except (ValueError, KeyError, OSError) as error:
                cases[report_subdir] = {"state": "error", "error": str(error)}
        atomic_write_json(args.output_root / "report_status.json", cases)
        print(json.dumps(cases, ensure_ascii=False), flush=True)
        if args.poll_seconds is None:
            sys.exit(int(any(row["state"] == "error" for row in cases.values())))
        if all(row.get("folds", [])[-1:] == [14] for row in cases.values()):
            return
        time.sleep(args.poll_seconds)


if __name__ == "__main__":
    main()
