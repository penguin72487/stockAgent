import json
import csv
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from scripts import refresh_equity_calendar_report as renderer
from scripts import watch_calendar_equity_reports as watcher


def test_session_coverage_rejects_missing_expected_dates_and_allows_account_only_dates(tmp_path):
    expected = tmp_path / "stock_sessions.json"
    expected.write_text(json.dumps(["2026-01-02", "2026-01-05", "2026-01-06", "2026-01-08"]))
    days = np.array(["2026-01-02", "2026-01-05", "2026-01-06", "2026-01-07"], dtype="datetime64[D]")
    check = renderer._session_coverage(days, expected)
    assert check["expected_dates_checked"] == 3
    assert check["additional_account_dates"] == ["2026-01-07"]
    with pytest.raises(ValueError, match="2026-01-05"):
        renderer._session_coverage(days[[0, 2, 3]], expected)
    with pytest.raises(ValueError, match="does not span"):
        renderer._session_coverage(np.array(["2026-01-02", "2026-01-09"], dtype="datetime64[D]"), expected)
    assert renderer._session_coverage(days, None)["status"] == "not_independently_verified"


def test_observer_waits_for_completion_and_publishes_once(tmp_path, monkeypatch):
    root = tmp_path / "study"
    attempt = root / "_capacity" / "case" / "attempt-00"
    training = attempt / "training"
    training.mkdir(parents=True)
    progress = training / "progress.json"
    progress.write_text(json.dumps({"state": "running", "phase": "training"}))
    (attempt / "config.yaml").write_text("trading:\n  tw_futures_portfolio_benchmark_mode: tx_front_rolling_1x_gross\n")
    source = training / "walkforward_deployment_backtest.npz"
    source.write_bytes(b"immutable backtest")
    (training / "walkforward_deployment_coverage.json").write_text(
        json.dumps({"stitched_fold_ids": [1], "fabricated_gap_rows": 0})
    )
    assert watcher.scan([root], tmp_path / "renderer.py")[0]["state"] == "waiting_for_training_completion"

    calls = []

    def fake_render(command, **kwargs):
        calls.append(command)
        output = Path(command[command.index("--output-dir") + 1])
        output.mkdir()
        names = ["equity_account_sessions.csv", "walkforward_equity_curve.png", "walkforward_equity_curve_log.png"]
        for name in names:
            (output / name).write_text(name)
        (output / "account_session_display_receipt.json").write_text(json.dumps({
            "report_contract": watcher.CONTRACT,
            "source_sha256": watcher._sha256(source),
            "outputs_sha256": {name: watcher._sha256(output / name) for name in names},
        }))
        return SimpleNamespace(returncode=0, stderr="")

    monkeypatch.setattr(watcher.subprocess, "run", fake_render)
    progress.write_text(json.dumps({"state": "complete", "phase": "complete"}))
    assert watcher.scan([root], tmp_path / "renderer.py")[0]["state"] == "published"
    assert watcher.scan([root], tmp_path / "renderer.py")[0]["state"] == "verified_existing"
    assert len(calls) == 1
    assert not list(training.glob(".calendar-display-*"))
    source.write_bytes(b"changed backtest")
    result = watcher.scan([root], tmp_path / "renderer.py")[0]
    assert result["state"] == "error"
    assert "different contract or source" in result["error"]
    assert len(calls) == 1


@pytest.fixture
def pinned_tx_report_case(tmp_path, monkeypatch):
    import torch
    from stockagent.data.tw_futures_benchmark import (
        TxOneContractReplayContext, tx_one_contract_replay_input_fingerprint,
        tx_one_contract_replay_payload,
    )
    from stockagent.training.futures_account_artifact import FuturesAccountArtifactContext
    from stockagent.training.trainer import _save_backtest_artifact
    from test_tw_futures_account_evaluator import _case, _evaluate

    monkeypatch.setenv("STOCKAGENT_EVAL_BACKTEST_COMPILE", "0")
    source, weights, decisions = _case()
    calendar = source.calendar
    tensor, _ = _evaluate(source, weights, decisions, chunk_rows=1, history=True,
                          benchmark_returns=torch.log(torch.tensor([1.1, 1.2])))
    context = FuturesAccountArtifactContext(
        universe=source.universe, event_source_fingerprint=source.fingerprint,
        execution_release_fingerprint="2" * 64, expected_calendar_fingerprint=calendar.fingerprint,
        initial_capital=1000., initial_equity_scale=1., initial_alive=True,
        initial_quantities=(0,) * len(source.universe),
    )
    result = tensor.to_numpy(futures_account_context=context)
    backtest = tmp_path / "dated.npz"
    _save_backtest_artifact(backtest, result, calendar.decision_dates, futures_account_context=context)
    events = []
    for day, kind, price, margin in (
        (calendar.dates[0], "open", 100, 100), (calendar.dates[0], "mark", 105, 100),
        (calendar.dates[1], "mark", 102, 150), (calendar.dates[2], "mark", 102, 150),
    ):
        clock = "09:00:01" if kind == "open" else "13:45:00"
        events.append(dict(time=f"{day}T{clock}+08:00", event=kind, contract="201602",
                           price=price, price_evidence="synthetic test", margin_twd=margin,
                           margin_evidence="synthetic test", cost_twd=0))
    replay_context = TxOneContractReplayContext("a" * 64, "b" * 64, calendar.fingerprint,
        tx_one_contract_replay_input_fingerprint(events, initial_capital_twd=100,
                                                 multiplier_twd_per_point=1))
    payload = tx_one_contract_replay_payload(events, calendar=calendar, context=replay_context,
                                            initial_capital_twd=100, multiplier_twd_per_point=1)
    paths = {}
    for name, value in (("account", asdict(context)), ("replay_context", asdict(replay_context)),
                        ("replay", payload)):
        path = tmp_path / f"{name}.json"
        path.write_text(json.dumps(value, ensure_ascii=False, allow_nan=False))
        paths[name] = path
    args = ["--backtest", str(backtest), "--source-identity", str(backtest),
            "--expected-sha256", renderer._sha256(backtest),
            "--futures-account-context", str(paths["account"]),
            "--futures-account-context-sha256", renderer._sha256(paths["account"]),
            "--tx-one-contract-replay", str(paths["replay"]),
            "--tx-one-contract-replay-sha256", renderer._sha256(paths["replay"]),
            "--tx-one-contract-context", str(paths["replay_context"]),
            "--tx-one-contract-context-sha256", renderer._sha256(paths["replay_context"])]
    return result, context, backtest, calendar, paths, args


def test_renderer_uses_one_funding_aware_replay_for_all_outputs(tmp_path, pinned_tx_report_case, capsys):
    result, context, backtest, calendar, paths, args = pinned_tx_report_case
    before = renderer._sha256(backtest)
    output = tmp_path / "report"
    renderer.main(args + ["--output-dir", str(output)])
    capsys.readouterr()
    receipt = json.loads((output / "account_session_display_receipt.json").read_text())
    assert receipt["benchmark_report_contract"] == renderer.TX_REPORT_CONTRACT
    assert not receipt["benchmark_external_deposits_counted_as_profit"]
    assert not receipt["source_or_execution_admitted_by_report"]
    assert receipt["account_mark_count"] == 3
    assert receipt["account_metrics"]["cumulative_benchmark"] == pytest.approx(.02)
    summary = json.loads((output / "performance_summary.json").read_text())
    assert summary == receipt["account_metrics"]
    assert "2.00%" in (output / "annual_report.txt").read_text()
    assert "32.00%" not in (output / "annual_report.txt").read_text()
    with (output / "equity_account_sessions.csv").open() as handle:
        rows = list(csv.DictReader(handle))
    assert [row["date"] for row in rows] == calendar.dates.astype(str).tolist()
    np.testing.assert_allclose([float(row["benchmark_equity"]) for row in rows], [1.05, 1.02, 1.02])
    with (output / "tx_one_contract_account.csv").open() as handle:
        funding = list(csv.DictReader(handle))
    np.testing.assert_allclose([float(row["external_deposit_twd"]) for row in funding], [0, 48, 0])
    np.testing.assert_allclose([float(row["equity_twd"]) for row in funding], [105, 150, 150])
    for name, digest in receipt["outputs_sha256"].items():
        assert renderer._sha256(output / name) == digest
        if name.endswith(".png"):
            assert (output / name).read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
    assert renderer._sha256(backtest) == before
    restored, _ = renderer._load_backtest_artifact(backtest, futures_account_context=context)
    np.testing.assert_array_equal(restored.benchmark_returns, result.benchmark_returns)
    segment, _ = renderer._load_tx_replay(
        paths["replay"], renderer._sha256(paths["replay"]),
        paths["replay_context"], renderer._sha256(paths["replay_context"]), start=1, stop=2,
    )
    assert segment["segment_contract"] == "tx_verified_continuous_report_segment_v1"
    np.testing.assert_array_equal(segment["dates"], calendar.dates[1:])
    np.testing.assert_allclose(segment["external_deposit_twd"], [48, 0])
    assert np.expm1(segment["decision_log_returns"].sum()) == pytest.approx(102 / 105 - 1)


@pytest.mark.parametrize("damage", ["replay_hash", "source_context", "calendar", "mislabel"])
def test_renderer_refuses_mismatched_replay_before_writing(tmp_path, pinned_tx_report_case, damage):
    _, _, _, _, paths, args = pinned_tx_report_case
    if damage == "replay_hash":
        path = paths["replay"]
        path.write_text(path.read_text() + "\n")
    elif damage == "source_context":
        path = paths["replay_context"]
        value = json.loads(path.read_text())
        value["event_source_fingerprint"] = "c" * 64
        path.write_text(json.dumps(value))
        args[args.index("--tx-one-contract-context-sha256") + 1] = renderer._sha256(path)
    elif damage == "calendar":
        path = paths["account"]
        value = json.loads(path.read_text())
        value["expected_calendar_fingerprint"] = "c" * 64
        path.write_text(json.dumps(value))
        args[args.index("--futures-account-context-sha256") + 1] = renderer._sha256(path)
    else:
        args += ["--benchmark-label", "Benchmark (1x gross)"]
    output = tmp_path / "refused"
    with pytest.raises((ValueError, SystemExit)):
        renderer.main(args + ["--output-dir", str(output)])
    assert not output.exists()
