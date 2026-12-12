"""Counterexamples use tiny synthetic files, never production model inference."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from PIL import Image

from scripts import explainability_offline_checks as checks


def write(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(body))


def csv(path, **fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(fields).write_csv(path)


def portfolio(root):
    folder = root / "explainability/fold_01_test"
    days = ["2025-01-02", "2025-01-03"]
    ck = root / "fold_01/checkpoint_best.pt"
    ck.parent.mkdir()
    ck.write_bytes(b"unloaded test checkpoint")
    meta = {
        "fold_id": 1,
        "split": "test",
        "first_test_year_only": True,
        "sampled_date_coverage": 1.0,
        "config_lookback": 2,
        "sample_rows": 2,
        "split_rows": 2,
        "test_years": [2025, 2026],
        "date_start": days[0],
        "date_end": days[-1],
        "ordered_explained_dates_sha256": hashlib.sha256(
            np.asarray(days, dtype="datetime64[D]").astype("<i8").tobytes()
        ).hexdigest(),
        "checkpoint_sha256": hashlib.sha256(ck.read_bytes()).hexdigest(),
    }
    write(folder / "summary.json", {"metadata": meta, "rows": 2, "attribution_lookback": 2})
    csv(
        folder / "daily_portfolio.csv",
        date=days,
        gross_exposure=[0.5, 0.25],
        net_exposure=[0.5, -0.25],
        long_gross=[0.5, 0.0],
        short_gross=[0.0, 0.25],
        strategy_log_return=[0.05, -0.05],
        market_log_return=[0.1, 0.15],
    )
    csv(
        folder / "decision_inventory.csv",
        date=[days[0], days[0], days[1], days[1]],
        symbol=["0050", "50"] * 2,
        weight=[0.5, 0.0, 0.0, -0.25],
        abs_weight=[0.5, 0.0, 0.0, 0.25],
        future_log_return=[0.1, 0.0, 0.1, 0.2],
        tradable=[True, False, True, True],
        selected_for_attribution=[True, False, False, True],
        nonzero_position=[True, False, False, True],
    )
    csv(
        folder / "position_distribution.csv",
        side=["all_nonzero", "long", "short"],
        count=[2, 1, 1],
        mean_abs_weight=[0.375, 0.5, 0.25],
    )
    c = {
        "sample_rows": 2,
        "symbols_per_row": 2,
        "decision_inventory_rows": 4,
        "expected_decision_inventory_rows": 4,
        "eligible_nonzero_positions": 2,
        "attributed_positions": 2,
        "position_count_coverage": 1.0,
        "gross_exposure_coverage": 1.0,
        "expected_feature_time_cells": 4,
        "gradient_feature_time_cells": 4,
        "integrated_gradients_feature_time_cells": 4,
        "perturbation_feature_time_cells": 4,
    }
    pl.DataFrame([c]).write_csv(folder / "explainability_completeness.csv")
    for label, value in (
        ("gradient", "grad_x_input_abs"),
        ("integrated_gradients", "integrated_gradients_abs"),
        ("perturbation", "weight_abs_delta"),
    ):
        csv(folder / f"feature_importance_{label}.csv", feature=["f", "g"], **{value: [1.0, 0.0]})
        csv(
            folder / f"feature_time_{label}.csv",
            feature=["f", "g"] * 2,
            lookback_index=[0, 0, 1, 1],
            lookback_from_end=[1, 1, 0, 0],
            **{value: [1.0, 0.0, 1.0, 0.0]},
        )
    return folder


@pytest.mark.parametrize(
    "defect", ["date_symbol", "feature_time_key", "selection", "weight_return", "checkpoint", "fake_coverage"]
)
def test_actual_portfolio_axes_and_coverage_not_file_presence(tmp_path, defect):
    f = portfolio(tmp_path)
    assert checks._fold_inventory(tmp_path, 1)["positions"] == 2
    if defect == "checkpoint":
        (tmp_path / "fold_01/checkpoint_best.pt").write_bytes(b"different checkpoint")
    elif defect == "feature_time_key":
        p = f / "feature_time_gradient.csv"
        data = pl.read_csv(p).with_columns(pl.Series("feature", ["f", "f", "f", "g"]))
        data.write_csv(p)
    elif defect == "fake_coverage":
        p = f / "explainability_completeness.csv"
        pl.read_csv(p).with_columns(pl.lit(0.9).alias("gross_exposure_coverage")).write_csv(p)
    elif defect == "weight_return":
        p = f / "daily_portfolio.csv"
        pl.read_csv(p).with_columns(pl.lit(0.0).alias("strategy_log_return")).write_csv(p)
    else:
        p = f / "decision_inventory.csv"
        frame = pl.read_csv(p, schema_overrides={"symbol": pl.String})
        replacement = (
            pl.Series("symbol", ["0050", "0050", "0050", "50"])
            if defect == "date_symbol"
            else pl.lit(True).alias("selected_for_attribution")
        )
        frame.with_columns(replacement).write_csv(p)
    assert not checks._inspect(checks._fold_inventory, tmp_path, 1)["ok"]


def test_figures_require_declared_standard_and_paper_files_to_decode(tmp_path):
    items = [{"path": p, "expected": True, "status": "ok"} for p in ("plots/feature.png", "plots_paper/cell.png")]
    for row in items:
        p = tmp_path / row["path"]
        p.parent.mkdir()
        Image.new("RGB", (12, 12)).save(p)
    write(tmp_path / "plot_validation.json", items)
    summary = {
        "plot_validation": {
            "expected": 2,
            "checked": 2,
            "passed": 2,
            "failed": 0,
            "manifest": "plot_validation.json",
        }
    }
    assert checks._pngs(tmp_path, summary) == {"figures": 2, "paper_figures": 1}
    (tmp_path / "plots_paper/cell.png").write_bytes(b"not an image")
    assert not checks._inspect(checks._pngs, tmp_path, summary)["ok"]
    (tmp_path / "plots_paper/cell.png").unlink()
    assert not checks._inspect(checks._pngs, tmp_path, summary)["ok"]


def screening(root):
    from scripts.screen_explainability_features import _METHODS, _aggregate, _importance_frame

    dst = root / "feature_screening_first_test_year"
    for fold in (1, 2):
        native = dst / f"fold_{fold:02}_test"
        native.mkdir(parents=True)
        ck = root / f"fold_{fold:02d}/checkpoint_best.pt"
        ck.parent.mkdir()
        ck.write_bytes(str(fold).encode())
        write(
            native / "summary.json",
            {
                "fold_id": fold,
                "split": "test",
                "rows": 3,
                "split_rows": 3,
                "first_test_year_only": True,
                "date_start": "2025-01-02",
                "date_end": "2025-12-31",
                "test_year": 2025,
                "sampled_date_coverage": 1.0,
                "checkpoint_info": {"checkpoint_sha256": hashlib.sha256(ck.read_bytes()).hexdigest()},
            },
        )
        for name, filename, measure in _METHODS:
            x = [0.0, 0.0] if name == "gradient" or fold == 1 else [1e-22, 0.0]
            _importance_frame(np.asarray(x), ["tiny", "unused"], measure).write_csv(native / filename)
    return _aggregate(
        [1, 2], ["tiny", "unused"], screening_root=dst, explainability_root=root / "explainability", reusable=set()
    )


@pytest.mark.parametrize(
    "defect",
    [
        "drop_feature",
        "omit_fold",
        "false_disable",
        "raw_mismatch",
        "duplicate",
        "mean_share",
        "wrong_scope",
        "wrong_year",
        "wrong_checkpoint",
    ],
)
def test_recompute_screening_from_every_method_fold_and_exact_values(tmp_path, defect):
    p = screening(tmp_path)
    assert checks._screening(tmp_path, [1, 2])["disable_candidates"] == 1
    if defect in {"drop_feature", "false_disable", "mean_share"}:
        table = pl.read_csv(p)
        if defect == "drop_feature":
            table = table.head(1)
        elif defect == "mean_share":
            table = table.with_columns(pl.lit(0.0).alias("ig_mean_share"))
        else:
            table = table.with_columns(pl.lit(True).alias("disable_candidate"))
        table.write_csv(p)
    elif defect == "wrong_scope":
        s = p.parent / "feature_screening_summary.json"
        body = json.loads(s.read_text())
        body["per_fold_rows"] = {"1": 3, "9": 3}
        write(s, body)
    elif defect == "wrong_checkpoint":
        (tmp_path / "fold_01/checkpoint_best.pt").write_bytes(b"unrelated")
    elif defect == "wrong_year":
        s = p.parent / "fold_01_test/summary.json"
        body = json.loads(s.read_text())
        body["date_end"] = "2026-01-01"
        write(s, body)
    elif defect == "raw_mismatch":
        s = p.parent / "fold_02_test/feature_importance_integrated_gradients.csv"
        pl.read_csv(s).with_columns(pl.lit(0.0).alias("integrated_gradients_abs")).write_csv(s)
    else:
        s = p.parent / "all_folds_ig.csv"
        frame = pl.read_csv(s)
        (
            frame.filter(pl.col("fold") == 1)
            if defect == "omit_fold"
            else pl.concat([frame.head(3), frame.head(1)])
        ).write_csv(s)
    assert not checks._inspect(checks._screening, tmp_path, [1, 2])["ok"]


def cross(root):
    base = root / "explainability"
    fd = base / "fold_01_test"
    out = fd / "abstract_cross_asset_transmission"
    t = out / "tables"
    ck = root / "fold_01/checkpoint_best.pt"
    ck.parent.mkdir()
    ck.write_bytes(b"fixture")
    timing = dict(
        fold_id=1,
        split="test",
        test_year=2025,
        sample_rows=2,
        split_rows=2,
        exhaustive_dates=True,
        first_test_year_only=True,
        date_start="2025-01-02",
        date_end="2025-01-03",
        checkpoint=str(ck),
        sources=2,
        targets=2,
    )
    coverage = {
        "folds": "all_configured",
        "checkpoint": "canonical_checkpoint_best",
        "split": "test",
        "test_years": "first_calendar_year_only",
        "dates": "all_valid_after_in_split_lookback",
    }
    write(
        base / "cross_asset_run_manifest.json",
        dict(
            coverage_contract=coverage,
            artifact_contract={
                "compact_artifacts": True,
                "numeric_edges": "canonical_parquet_with_lookup",
                "graph_nodes": "all",
                "graph_edges": "all",
                "top_k_graph_figures": False,
            },
            folds=[1],
            fold_timings=[timing],
        ),
    )
    write(fd / "cross_asset_runner_timing.json", timing)
    capture = {"name": "actual_layer", "query_tokens": 2, "key_tokens": 2}
    write(
        out / "abstract_cross_asset_summary.json",
        dict(
            artifact_layout="compact_numeric_edges",
            enabled=True,
            rows=2,
            num_symbols=2,
            sources=2,
            targets=2,
            shocks=["gap"],
            shock_summaries=[{"shock": "gap"}],
            attention_available=True,
            settings={"validated_transmission": True},
            attention_capture_rows=[capture],
        ),
    )
    (out / "matrices").mkdir()
    np.save(out / "matrices/attention_flow.npy", np.ones((2, 2), dtype=np.float32))
    csv(t / "attention_capture_summary.csv", **{k: [v] for k, v in capture.items()})
    for ax in ("source", "target"):
        csv(
            t / (ax + "_lookup.csv"),
            **{ax + "_position": [0, 1], ax + "_index": [0, 1], ax + "_symbol": ["0050", "50"]},
        )
    csv(t / "shock_lookup.csv", shock_index=[0], shock=["gap"])
    csv(t / "graph_node_metrics.csv", symbol_index=[0, 1], pagerank=[0.5, 0.5])
    csv(t / "role_embeddings.csv", symbol_index=[0, 1], symbol=["0050", "50"], role_x=[1, 3], role_y=[-2, 0])
    edge = t / "edge_metrics.parquet"
    pl.DataFrame(
        dict(
            source_index=[0, 0, 1, 1],
            target_index=[0, 1, 0, 1],
            shock_index=[0] * 4,
            weight_residual_abs=[0.0, 1.0, 2.0, 3.0],
            validated_transmission=[0.0, 1 / 3, 2 / 3, 1.0],
        )
    ).write_parquet(edge)
    return edge


@pytest.mark.parametrize("defect", ["missing", "duplicate", "nonfinite", "graph", "attention", "finite_but_wrong"])
def test_cross_manifest_is_not_payload(tmp_path, defect):
    p = cross(tmp_path)
    assert checks._cross(tmp_path, [1])["members"][1]["declared_edge_rows"] == 4
    frame = pl.read_parquet(p)
    if defect == "missing":
        p.unlink()
    elif defect == "duplicate":
        pl.concat([frame.head(3), frame.head(1)]).write_parquet(p)
    elif defect == "nonfinite":
        frame.with_columns(pl.lit(float("inf")).alias("validated_transmission")).write_parquet(p)
    elif defect == "graph":
        csv(p.parent / "graph_node_metrics.csv", symbol_index=[0], pagerank=[1.0])
    elif defect == "attention":
        (p.parent.parent / "matrices/attention_flow.npy").unlink()
    else:
        frame.with_columns(pl.lit(0.1).alias("validated_transmission")).write_parquet(p)
    assert not checks._inspect(checks._cross, tmp_path, [1])["ok"]


def test_empty_or_duplicate_requested_folds_never_pass(tmp_path):
    for folds in ([], [1, 1], [True]):
        with pytest.raises(ValueError):
            checks.offline_checks(tmp_path, folds)
