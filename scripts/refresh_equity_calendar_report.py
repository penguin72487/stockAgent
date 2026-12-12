#!/usr/bin/env python3
"""Render a versioned daily-display report from an immutable backtest artifact.

This is a report-only operation. Dated-futures and FIFO archives still require
their pinned source context and are rejected by the canonical loader if absent.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path
import sys

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stockagent.backtest import report
from stockagent.training.trainer import _load_backtest_artifact


TX_REPORT_CONTRACT = "source_bound_tx_one_contract_account_session_display_v1"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for part in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(part)
    return digest.hexdigest()


def _pinned_json(path: Path, expected_sha256: str) -> tuple[dict, dict]:
    path = path.resolve(strict=True)
    if path.stat().st_size > 128 * 1024**2:
        raise ValueError("report context or replay exceeds the bounded JSON size")
    digest = _sha256(path)
    if digest != expected_sha256:
        raise ValueError("report input SHA-256 differs from the independently supplied pin")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or _sha256(path) != digest:
        raise ValueError("report input must remain an unchanged JSON object")
    return value, {"path": str(path), "sha256": digest}


def _load_account_context(path: Path, expected_sha256: str):
    from stockagent.training.futures_account_artifact import (
        FuturesAccountArtifactContext, _validate_context,
    )

    value, pin = _pinned_json(path, expected_sha256)
    if set(value) != set(FuturesAccountArtifactContext.__dataclass_fields__):
        raise ValueError("dated account report context fields differ")
    for key in ("universe", "initial_quantities"):
        if not isinstance(value[key], list):
            raise ValueError("dated account report context requires JSON array axes")
        value[key] = tuple(value[key])
    context = FuturesAccountArtifactContext(**value)
    _validate_context(context)
    return context, pin


def _load_tx_replay(path: Path, expected_sha256: str, context_path: Path,
                    context_sha256: str, *, start: int | None = None, stop: int | None = None):
    from stockagent.data.tw_futures_benchmark import (
        TxOneContractReplayContext, tx_one_contract_continuous_report_segment,
        tx_one_contract_replay_from_payload,
    )

    context_value, context_pin = _pinned_json(context_path, context_sha256)
    if set(context_value) != set(TxOneContractReplayContext.__dataclass_fields__):
        raise ValueError("TX report context fields differ")
    context = TxOneContractReplayContext(**context_value)
    context.validate()
    payload, replay_pin = _pinned_json(path, expected_sha256)
    if (start is None) != (stop is None):
        raise ValueError("a continuous TX report segment requires both decision bounds")
    if start is None:
        replay = tx_one_contract_replay_from_payload(payload, context=context)
    else:
        replay = tx_one_contract_continuous_report_segment(
            payload, context=context, start=start, stop=stop,
        )
    return replay, [context_pin, replay_pin]


def _verify_pins(pins: list[dict]) -> None:
    if any(_sha256(Path(pin["path"])) != pin["sha256"] for pin in pins):
        raise ValueError("report source changed before publication")


def _session_coverage(days: np.ndarray, expected_path: Path | None) -> dict:
    if expected_path is None:
        return {"status": "not_independently_verified", "missing_expected_dates": []}
    expected_path = expected_path.resolve(strict=True)
    expected_hash = _sha256(expected_path)
    expected_raw = json.loads(expected_path.read_text(encoding="utf-8"))
    if not isinstance(expected_raw, list) or not all(isinstance(x, str) for x in expected_raw):
        raise ValueError("expected dates must be a JSON array of ISO date strings")
    expected = np.asarray(expected_raw, dtype="datetime64[D]")
    if np.isnat(expected).any() or np.any(expected[1:] <= expected[:-1]):
        raise ValueError("expected dates must be valid, unique and increasing")
    if not len(expected) or expected[0] > days[0] or expected[-1] < days[-1]:
        raise ValueError("expected date source does not span the observed account interval")
    expected = expected[(expected >= days[0]) & (expected <= days[-1])]
    if not len(expected):
        raise ValueError("expected date source has no coverage inside the observed interval")
    missing = np.setdiff1d(expected, days)
    if len(missing):
        raise ValueError(f"missing expected account marks: {missing.astype(str).tolist()}")
    coverage = {"status": "expected_dates_present", "source_identity": str(expected_path),
                "source_sha256": expected_hash, "expected_dates_checked": int(len(expected)),
                "missing_expected_dates": [],
                "additional_account_dates": np.setdiff1d(days, expected).astype(str).tolist()}
    if _sha256(expected_path) != expected_hash:
        raise ValueError("expected date source changed during the coverage check")
    return coverage


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backtest", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--source-identity", required=True)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--benchmark-label")
    parser.add_argument("--scope-label")
    parser.add_argument("--expected-account-dates-json", type=Path,
                        help="Independently sourced session dates to check inside the observed interval")
    parser.add_argument("--futures-account-context", type=Path,
                        help="Independently pinned incoming account/source context; never extracted from the archive")
    parser.add_argument("--futures-account-context-sha256")
    parser.add_argument("--tx-one-contract-replay", type=Path)
    parser.add_argument("--tx-one-contract-replay-sha256")
    parser.add_argument("--tx-one-contract-context", type=Path)
    parser.add_argument("--tx-one-contract-context-sha256")
    parser.add_argument("--tx-decision-start", type=int)
    parser.add_argument("--tx-decision-stop", type=int)
    args = parser.parse_args(argv)
    if bool(args.futures_account_context) != bool(args.futures_account_context_sha256):
        parser.error("dated account context requires its independently supplied SHA-256")
    tx_arguments = (args.tx_one_contract_replay, args.tx_one_contract_replay_sha256,
                    args.tx_one_contract_context, args.tx_one_contract_context_sha256)
    has_tx = any(value is not None for value in tx_arguments)
    if has_tx and (not all(tx_arguments) or args.futures_account_context is None):
        parser.error("TX replay requires all replay/context pins and the dated strategy account context")
    if not has_tx and (args.tx_decision_start is not None or args.tx_decision_stop is not None):
        parser.error("TX decision bounds require a pinned continuous replay")
    if not has_tx and not args.benchmark_label:
        parser.error("the original backtest benchmark requires its explicit label")
    source = args.backtest.resolve(strict=True)
    source_hash = _sha256(source)
    if source_hash != args.expected_sha256:
        raise ValueError("backtest artifact SHA-256 differs from the requested source")
    pins = [{"path": str(source), "sha256": source_hash}]
    context = None
    if args.futures_account_context is not None:
        context, pin = _load_account_context(
            args.futures_account_context, args.futures_account_context_sha256,
        )
        pins.append(pin)
    result, dates = _load_backtest_artifact(source, futures_account_context=context)
    if _sha256(source) != source_hash:
        raise ValueError("backtest artifact changed during canonical loading")
    replay = None
    if has_tx:
        replay, replay_pins = _load_tx_replay(
            args.tx_one_contract_replay, args.tx_one_contract_replay_sha256,
            args.tx_one_contract_context, args.tx_one_contract_context_sha256,
            start=args.tx_decision_start, stop=args.tx_decision_stop,
        )
        pins.extend(replay_pins)
        if args.benchmark_label not in (None, report.tx_one_contract_benchmark_label(replay)):
            parser.error("a one-contract report must use its one-contract funding-aware benchmark label")
    report_options = {"futures_benchmark_replay": replay}
    account = report._account_metric_rows(result, dates, **report_options)
    if account is None:
        account_dates = dates
        strategy_returns = report._clean_log_returns(result.strategy_returns)
        benchmark_returns = report._clean_log_returns(result.benchmark_returns)
        turnovers = np.asarray(result.turnovers, dtype=np.float64)
    else:
        account_dates, strategy_returns, benchmark_returns, turnovers = account

    strategy = report._trading_session_equity_display(account_dates, report._safe_equity_for_plot(strategy_returns))
    benchmark = report._trading_session_equity_display(account_dates, report._safe_equity_for_plot(benchmark_returns))
    if strategy is None or benchmark is None:
        raise ValueError("daily account display requires unique, ordered, midnight account dates")
    days, strategy_nav = strategy
    if not np.array_equal(days, benchmark[0]) or len(turnovers) != len(days):
        raise ValueError("strategy and benchmark account dates do not align")
    coverage = _session_coverage(days, args.expected_account_dates_json)
    if coverage.get("source_identity") is not None:
        pins.append({"path": coverage["source_identity"], "sha256": coverage["source_sha256"]})
    metrics = report.compute_metrics(result, **report_options)
    benchmark_label = report.tx_one_contract_benchmark_label(replay) if has_tx else args.benchmark_label
    scope_label = args.scope_label or (
        "Full-Horizon Fold Test (Reset State)"
        if has_tx and replay["account_scope"] == "independent_window_reset"
        else "Canonical Stitched Walk-Forward Deployment"
    )
    _verify_pins(pins)

    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=False)
    with (output / "equity_account_sessions.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["date", "strategy_equity", "benchmark_equity", "strategy_log_return",
                         "benchmark_log_return", "simulated_turnover", "no_simulated_trade"])
        for day, value, base, ret, base_ret, turnover in zip(
                days, strategy_nav, benchmark[1], strategy_returns, benchmark_returns, turnovers, strict=True):
            writer.writerow([str(day), float(value), float(base), float(ret), float(base_ret),
                             float(turnover), bool(turnover == 0)])

    report.plot_equity_curve(result, dates, output / "walkforward_equity_curve.png",
                             scope_label=scope_label, benchmark_label=benchmark_label, **report_options)
    report.plot_equity_curve_log(result, dates, output / "walkforward_equity_curve_log.png",
                                 scope_label=scope_label, benchmark_label=benchmark_label, **report_options)
    files = ["equity_account_sessions.csv", "walkforward_equity_curve.png", "walkforward_equity_curve_log.png"]
    if has_tx:
        (output / "annual_report.txt").write_text(
            report.generate_annual_report(result, dates, **report_options),
            encoding="utf-8",
        )
        report.plot_annual_performance(result, dates, output / "annual_performance.png",
                                       benchmark_label=benchmark_label, **report_options)
        (output / "performance_summary.json").write_text(
            json.dumps(metrics, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8",
        )
        with (output / "tx_one_contract_account.csv").open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            columns = ("dates", "end_contract_months", "gross_pnl_twd",
                       "transaction_and_settlement_cost_twd", "external_deposit_twd",
                       "cumulative_external_deposit_twd", "equity_twd", "benchmark_log_returns")
            writer.writerow(columns)
            writer.writerows(zip(*(replay[key] for key in columns), strict=True))
        files.extend(["annual_report.txt", "annual_performance.png", "performance_summary.json",
                      "tx_one_contract_account.csv"])
    _verify_pins(pins)
    receipt = {
        "report_contract": report.TRADING_SESSION_EQUITY_DISPLAY_CONTRACT,
        "source_identity": args.source_identity,
        "source_sha256": source_hash,
        "report_code_sha256": _sha256(ROOT / "stockagent/backtest/report.py"),
        "generator_sha256": _sha256(Path(__file__)),
        "account_mark_count": int(len(days)),
        "first_date": str(days[0]), "last_date": str(days[-1]),
        "session_coverage": coverage,
        "positive_simulated_turnover_marks": int(np.count_nonzero(np.asarray(turnovers) > 0)),
        "benchmark_label": benchmark_label,
        "scope_label": scope_label,
        "input_pins": pins,
        "account_metrics": metrics,
        "display_rule": "observed account marks only; no dates, prices, returns or fills inferred",
        "outputs_sha256": {name: _sha256(output / name) for name in files},
    }
    if has_tx:
        receipt.update(
            benchmark_report_contract=TX_REPORT_CONTRACT,
            benchmark_name_zh="大台一口持續轉倉，外部補款不列交易獲利",
            benchmark_account_scope=replay["account_scope"],
            benchmark_segment_contract=replay.get("segment_contract"),
            original_backtest_benchmark_changed=False,
            source_or_execution_admitted_by_report=False,
            optimizer_or_training_contract_changed=False,
            benchmark_external_deposits_counted_as_profit=False,
        )
    else:
        receipt["unchanged_account_metrics"] = metrics
    (output / "account_session_display_receipt.json").write_text(
        json.dumps(receipt, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8"
    )
    print(json.dumps({"output": str(output), **receipt}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
