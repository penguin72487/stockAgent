"""Read-only verification of saved research outputs; never loads the model or starts a GPU job."""

from __future__ import annotations

import json
import math
from datetime import date
from pathlib import Path
import re

import numpy as np
import polars as pl

from stockagent.live.score_attribution_store import generation


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _inspect(fn, *args):
    try:
        return {"ok": True, **fn(*args)}
    except (
        OSError,
        ValueError,
        LookupError,
        AttributeError,
        EOFError,
        TypeError,
        OverflowError,
        pl.exceptions.PolarsError,
    ) as exc:
        return {"ok": False, "reason": f"{type(exc).__name__}: {str(exc)[:220]}"}


def _json(path):
    before = generation(path)
    _require(before[2] <= 16 * 1024**2, "oversized research receipt")
    value = json.loads(path.read_bytes())
    _require(before == generation(path), "research receipt changed during audit")
    return value


def _csv(path, columns, *, kinds=None):
    before = generation(path)
    frame = pl.read_csv(path, columns=list(columns), schema_overrides=kinds or {})
    _require(frame.height > 0 and before == generation(path), f"empty or changed {path.name}")
    _require(not sum(frame.null_count().row(0)), f"null values in {path.name}")
    return frame


def _finite(frame, col, *, positive=False):
    values = frame[col].cast(pl.Float64).to_numpy()
    _require(np.isfinite(values).all() and (not positive or (values >= 0).all()), f"invalid {col}")
    return values


def _fold_inventory(root, fold):
    from stockagent.explainability import _explained_dates_digest, _read_checkpoint_sha256

    folder = root / "explainability" / f"fold_{fold:02d}_test"
    summary = _json(folder / "summary.json")
    m = summary["metadata"]
    daily_fields = (
        "gross_exposure",
        "net_exposure",
        "long_gross",
        "short_gross",
        "strategy_log_return",
        "market_log_return",
    )
    daily = _csv(folder / "daily_portfolio.csv", ["date", *daily_fields], kinds={"date": pl.String})
    days = daily["date"].to_list()
    _require(
        type(m.get("fold_id")) is int
        and m["fold_id"] == fold
        and m["split"] == "test"
        and m["first_test_year_only"] is True
        and m["sampled_date_coverage"] == 1
        and m["sample_rows"] == m["split_rows"] == summary["rows"] == len(days),
        "incomplete first-test-year rows",
    )
    _require(
        days == sorted(set(days))
        and m["date_start"] == days[0]
        and m["date_end"] == days[-1]
        and all(date.fromisoformat(d).year == min(m["test_years"]) for d in days)
        and _explained_dates_digest(days) == m["ordered_explained_dates_sha256"],
        "wrong actual dates/order/digest",
    )
    checkpoint = root / f"fold_{fold:02d}" / "checkpoint_best.pt"
    _require(
        re.fullmatch("[a-f0-9]{64}", str(m["checkpoint_sha256"]))
        and _read_checkpoint_sha256(checkpoint) == m["checkpoint_sha256"],
        "checkpoint digest mismatch",
    )
    cframe = _csv(
        folder / "explainability_completeness.csv",
        [
            "sample_rows",
            "symbols_per_row",
            "decision_inventory_rows",
            "expected_decision_inventory_rows",
            "eligible_nonzero_positions",
            "attributed_positions",
            "position_count_coverage",
            "gross_exposure_coverage",
            "expected_feature_time_cells",
            "gradient_feature_time_cells",
            "integrated_gradients_feature_time_cells",
            "perturbation_feature_time_cells",
        ],
    )
    _require(cframe.height == 1, "ambiguous fold completeness")
    c = cframe.row(0, named=True)
    path = folder / "decision_inventory.csv"
    before = generation(path)
    scan = pl.scan_csv(path, schema_overrides={"symbol": pl.String, "date": pl.String})
    mask, selected, weight = pl.col("tradable"), pl.col("selected_for_attribution"), pl.col("weight")
    future = pl.col("future_log_return")
    eligible = mask & (weight != 0)
    schema = scan.collect_schema()
    _require(
        all(schema[n] == pl.Boolean for n in ("tradable", "selected_for_attribution", "nonzero_position")),
        "invalid holdings booleans",
    )
    day_stats = (
        scan.group_by("date")
        .agg(
            pl.len().alias("rows"),
            pl.col("symbol").n_unique().alias("symbols"),
            pl.any_horizontal(
                pl.col(
                    "symbol",
                    "date",
                    "weight",
                    "abs_weight",
                    "future_log_return",
                    "tradable",
                    "selected_for_attribution",
                    "nonzero_position",
                ).is_null()
            )
            .sum()
            .alias("nulls"),
            (
                (~weight.is_finite())
                | (~future.is_finite())
                | (weight.abs() != pl.col("abs_weight"))
                | (selected != eligible)
                | ((weight != 0) != pl.col("nonzero_position"))
                | (pl.col("symbol") == "")
            )
            .sum()
            .alias("bad"),
            eligible.sum().alias("positions"),
            (mask & (weight > 0)).sum().alias("long_count"),
            (mask & (weight < 0)).sum().alias("short_count"),
            weight.abs().filter(eligible).sum().alias("gross_exposure"),
            weight.filter(mask).sum().alias("net_exposure"),
            weight.filter(mask & (weight > 0)).sum().alias("long_gross"),
            (-weight.filter(mask & (weight < 0)).sum()).alias("short_gross"),
            (weight * future).filter(mask).sum().alias("strategy_log_return"),
            (future.filter(mask).sum() / mask.sum().clip(lower_bound=1)).alias("market_log_return"),
        )
        .sort("date")
        .collect(engine="streaming")
    )
    distinct_symbols = scan.select(pl.col("symbol").n_unique()).collect(engine="streaming").item()
    _require(generation(path) == before, "decision inventory changed")
    n = c["symbols_per_row"]
    _require(
        day_stats["date"].to_list() == days
        and type(n) is int
        and n > 0
        and n == distinct_symbols
        and day_stats["rows"].min() == day_stats["rows"].max() == day_stats["symbols"].min() == n
        and not day_stats["nulls"].sum()
        and not day_stats["bad"].sum(),
        "duplicate/missing date-symbol, invalid holding or selection",
    )
    positions = int(day_stats["positions"].sum())
    gross = float(day_stats["gross_exposure"].sum())
    for field in daily_fields:
        _require(
            np.allclose(_finite(daily, field), day_stats[field].to_numpy(), rtol=2e-5, atol=3e-7),
            "daily portfolio does not reconcile: " + field,
        )
    if positions:
        dist = _csv(folder / "position_distribution.csv", ["side", "count", "mean_abs_weight"])
        pools = {
            "all_nonzero": (positions, gross),
            "long": (int(day_stats["long_count"].sum()), day_stats["long_gross"].sum()),
            "short": (int(day_stats["short_count"].sum()), day_stats["short_gross"].sum()),
        }
        _require(
            dist.height == dist["side"].n_unique()
            and set(dist["side"]) == {s for s, (n, _) in pools.items() if n},
            "position distribution side coverage differs",
        )
        for side, num, average in dist.iter_rows():
            count, amount = pools[side]
            _require(
                num == count and math.isclose(average, amount / count, rel_tol=2e-5, abs_tol=1e-11),
                "position distribution disagrees with holdings",
            )
    _require(
        c["sample_rows"] == len(days)
        and c["decision_inventory_rows"] == c["expected_decision_inventory_rows"] == n * len(days)
        and c["attributed_positions"] == c["eligible_nonzero_positions"] == positions
        and c["position_count_coverage"] == (1.0 if positions else 0.0)
        and math.isclose(c["gross_exposure_coverage"], gross / max(gross, 1e-12), rel_tol=1e-5, abs_tol=1e-8),
        "reported and actual position/gross coverage differ",
    )
    lookback = m["config_lookback"]
    _require(
        type(lookback) is int and lookback > 0 and summary["attribution_lookback"] == lookback, "partial lookback"
    )
    methods = (
        ("gradient", "grad_x_input_abs", "gradient"),
        ("integrated_gradients", "integrated_gradients_abs", "integrated_gradients"),
        ("perturbation", "weight_abs_delta", "perturbation"),
    )
    features = None
    for method, value, label in methods:
        frame = _csv(folder / f"feature_importance_{method}.csv", ["feature", value], kinds={"feature": pl.String})
        _finite(frame, value, positive=True)
        names = set(frame["feature"])
        _require(
            "" not in names and (features is None or features == names) and frame.height == len(names),
            "missing/duplicate feature",
        )
        features = names
        matrix = _csv(
            folder / f"feature_time_{method}.csv",
            ["feature", "lookback_index", "lookback_from_end", value],
            kinds={"feature": pl.String},
        )
        _finite(matrix, value, positive=True)
        cells = len(names) * lookback
        _require(
            set(matrix["feature"]) == names
            and set(matrix["lookback_index"]) == set(range(lookback))
            and matrix.select("feature", "lookback_index").is_duplicated().sum() == 0
            and (matrix["lookback_from_end"] == lookback - 1 - matrix["lookback_index"]).all()
            and cells == matrix.height == c["expected_feature_time_cells"] == c[label + "_feature_time_cells"],
            "missing, duplicate, or wrong time-feature coordinate",
        )
    return {
        "date_count": len(days),
        "symbol_count": n,
        "feature_count": len(features),
        "lookback": lookback,
        "positions": positions,
        "gross": gross,
        "feature_time_cells_per_method": len(features) * lookback,
    }


def _pngs(folder, summary):
    from stockagent.explainability import _validate_explainability_plots

    manifest = summary["plot_validation"]
    _require(manifest["manifest"] == "plot_validation.json", "unexpected figure manifest")
    declared = _json(folder / "plot_validation.json")
    expected, listed = set(), set()
    _require(type(declared) is list and declared, "missing figure list")
    for row in declared:
        path = Path(row["path"])
        _require(
            len(path.parts) >= 2
            and path.parts[0] in ("plots", "plots_paper")
            and path.suffix == ".png"
            and (folder / path).resolve().is_relative_to(folder.resolve())
            and path.as_posix() not in listed
            and row["status"] == "ok"
            and type(row["expected"]) is bool,
            "invalid recorded figure",
        )
        listed.add(path.as_posix())
        if row["expected"]:
            expected.add(path.as_posix())
    _require(
        expected
        and manifest["expected"] == len(expected)
        and manifest["checked"] == manifest["passed"] == len(listed)
        and manifest["failed"] == 0,
        "figure counts inconsistent",
    )
    decoded = _validate_explainability_plots(folder, expected)
    _require(
        {r["path"] for r in decoded} == listed and all(r["status"] == "ok" for r in decoded),
        "missing, changed or undecodable PNG",
    )
    return {"figures": len(decoded), "paper_figures": sum(p.startswith("plots_paper/") for p in listed)}


def _diagnostics(folder, summary):
    from stockagent.explainability import _j_lens_completeness_frame

    def lens():
        info = summary["j_lens"]
        if (
            info.get("enabled") is True
            and info.get("status") == "unsupported_model"
            and any("J-Lens requires named Transformer blocks" in str(w) for w in summary.get("warnings", []))
        ):
            return {
                "applicable": False,
                "reason": "producer explicitly records incompatible layers/score head; not a verified J-lens result",
            }
        _require(
            info.get("enabled") is True and info.get("complete_no_top_k") is True, "no complete J-lens result"
        )
        names = (
            "transport",
            "layer_summary",
            "dimension_readout",
            "date_readout",
            "stock_readout",
            "lookback_readout",
            "token_readout",
            "faithfulness",
        )
        frames = {
            "j_lens_" + name: pl.read_csv(folder / ("j_lens_" + name + ".csv"))
            for name in names
            if (folder / ("j_lens_" + name + ".csv")).is_file()
        }
        actual = _j_lens_completeness_frame(frames).row(0, named=True)
        reported = pl.read_csv(folder / "j_lens_completeness.csv")
        _require(
            reported.height == 1
            and reported.row(0, named=True) == actual
            and actual["layers"] > 0
            and actual["d_model"] > 0
            and actual["transport_cell_coverage"] == actual["dimension_cell_coverage"] == 1
            and actual["faithfulness_layers"] == actual["layers"],
            "J-lens actual and declared coverage differ",
        )
        for name, axes in (
            ("transport", ["layer", "input_dim", "output_dim"]),
            ("dimension_readout", ["layer", "input_dim"]),
        ):
            matrix = frames["j_lens_" + name]
            _require(
                not matrix.select(axes).is_duplicated().any()
                and matrix["layer"].n_unique() == actual["layers"]
                and all(set(matrix[axis]) == set(range(actual["d_model"])) for axis in axes[1:]),
                "wrong J-lens coordinate or duplicated cell",
            )
        _finite(frames["j_lens_transport"], "jacobian")
        return {"layers": actual["layers"], "dimension_cells": actual["dimension_cells_actual"]}

    def numerical(name, col):
        data = _csv(folder / (name + ".csv"), [col])
        values = _finite(data, col)
        if col == "finite_fraction":
            _require(((0 <= values) & (values <= 1)).all(), "invalid finite fraction")
        if col == "shap_abs":
            _require(
                (values >= 0).all()
                and summary.get("shap_enabled") is True
                and summary.get("shap_mode") == "score_head_surrogate",
                "invalid surrogate SHAP",
            )
        return {"rows": data.height}

    def umap():
        records = summary["aux_projection_summary"]
        _require(
            summary.get("umap_enabled") is True and isinstance(records, list) and records,
            "no enabled projection inventory",
        )
        seen = set()
        for entry in records:
            name = entry["name"]
            _require(
                isinstance(name, str)
                and re.fullmatch(r"[A-Za-z0-9_.-]+", name)
                and name not in seen
                and entry["method"] == "cuml_umap",
                "duplicate/invalid projection",
            )
            seen.add(name)
            data = _csv(folder / "aux_projections" / (name + ".csv"), ["tensor", "umap_x", "umap_y"])
            _require(
                set(data["tensor"]) == {name}
                and data.height == entry["sampled_points"]
                and data.height <= entry["original_points"],
                "UMAP projection axis differs",
            )
            _finite(data, "umap_x")
            _finite(data, "umap_y")
        return {"projection_count": len(seen)}

    return {
        "j_lens": _inspect(lens),
        "regime": _inspect(numerical, "regime_analysis", "mean_strategy_log_return"),
        "surrogate_shap": _inspect(numerical, "shap_components", "shap_abs"),
        "aux": _inspect(numerical, "aux_summary", "finite_fraction"),
        "umap": _inspect(umap),
        "pngs": _inspect(_pngs, folder, summary),
    }


def _screening(root, folds):
    from scripts.screen_explainability_features import _METHODS, _read_importance
    from stockagent.explainability import _read_checkpoint_sha256

    folder = root / "feature_screening_first_test_year"
    s = _json(folder / "feature_screening_summary.json")
    n = s["feature_count"]
    _require(
        s["folds"] == folds
        and s["first_test_year_only"] is True
        and type(n) is int
        and n > 0
        and s["methods"] == ["gradient", "ig"]
        and set(s["per_fold_rows"]) == set(map(str, folds))
        and all(type(v) is int and v > 0 for v in s["per_fold_rows"].values())
        and sum(s["per_fold_rows"].values()) == s["total_rows"],
        "screening fold, row or feature scope mismatch",
    )
    name = s["aggregate_file"]
    _require(name == f"feature_importance_{len(folds)}folds.csv", "unexpected aggregate")
    cols = ["feature", "zero_in_all_folds", "disable_candidate"]
    for mode, _, _ in _METHODS:
        cols.extend(
            mode + "_" + s
            for s in (
                "folds",
                "max_value",
                "max_share",
                "nonzero_folds",
                "mean_share",
                "median_share",
                "best_rank",
            )
        )
    aggregate = _csv(
        folder / name,
        cols + ["max_share_any_method_fold", "max_fraction_of_uniform_share"],
        kinds={"feature": pl.String},
    ).sort("feature")
    feats = aggregate["feature"].to_list()
    _require(
        len(feats) == len(set(feats)) == n and "" not in feats, "incomplete or duplicate screening feature axis"
    )
    can_disable = np.ones(n, dtype=bool)
    max_share = np.zeros(n)
    checkpoint_shas = {
        fold: _read_checkpoint_sha256(root / f"fold_{fold:02d}" / "checkpoint_best.pt") for fold in folds
    }
    for method, filename, col in _METHODS:
        all_rows = _csv(
            folder / f"all_folds_{method}.csv",
            ["feature", "fold", col, "share", "rank"],
            kinds={"feature": pl.String},
        )
        _require(
            all_rows.height == n * len(folds) and set(all_rows["fold"]) == set(folds),
            "incomplete fold by feature matrix",
        )
        values, shares, ranks = [], [], []
        for fold in folds:
            part = all_rows.filter(pl.col("fold") == fold).sort("feature")
            _require(
                part["feature"].to_list() == feats and set(part["rank"]) == set(range(1, n + 1)),
                "invalid per-fold feature or rank axes",
            )
            v = _finite(part, col, positive=True)
            w = _finite(part, "share", positive=True)
            _require(
                np.allclose(w, v / v.sum() if v.sum() else np.zeros(n), rtol=1e-6, atol=1e-9)
                and np.all(np.diff(part.sort("rank")["share"].to_numpy()) <= 0),
                "per-fold shares or ranks disagree",
            )
            # Reuse and freshly calculated fold artifacts have different owners;
            # match the individual raw values, not merely a filename or manifest.
            matched = False
            for owner in (folder, root / "explainability"):
                fd = owner / f"fold_{fold:02d}_test"
                try:
                    native = _read_importance(fd / filename, feats, col).sort("feature")
                    sm = _json(fd / "summary.json")
                    m = sm.get("metadata", sm)
                    nr = s["per_fold_rows"][str(fold)]
                    test_year = min(m["test_years"]) if "test_years" in m else m["test_year"]
                    start, end = (date.fromisoformat(m[k]) for k in ("date_start", "date_end"))
                    digest = m.get("checkpoint_sha256") or (m.get("checkpoint_info") or {}).get(
                        "checkpoint_sha256"
                    )
                    if (
                        m.get("fold_id") == fold
                        and m.get("split") == "test"
                        and m.get("first_test_year_only") is True
                        and m.get("split_rows") == nr
                        and sm.get("rows", m.get("sample_rows")) == nr
                        and m.get("sampled_date_coverage") == 1.0
                        and start <= end
                        and start.year == end.year == test_year
                        and digest == checkpoint_shas[fold]
                        and np.array_equal(native[col].to_numpy(), v)
                        and np.array_equal(native["share"].to_numpy(), w)
                    ):
                        matched = True
                        break
                except (ValueError, KeyError, OSError, TypeError, pl.exceptions.PolarsError):
                    continue
            _require(matched, "no matching original complete fold importance")
            values.append(v)
            shares.append(w)
            ranks.append(part["rank"].to_numpy())
        val, share, rank = np.asarray(values), np.asarray(shares), np.asarray(ranks)
        for label, want in (
            ("folds", np.full(n, len(folds))),
            ("nonzero_folds", (val > 0).sum(axis=0)),
            ("max_value", val.max(axis=0)),
            ("max_share", share.max(axis=0)),
            ("best_rank", rank.min(axis=0)),
        ):
            _require(
                np.array_equal(aggregate[method + "_" + label].to_numpy(), want),
                f"aggregate disagrees with {method}_{label}",
            )
        for label, want in (("mean_share", share.mean(axis=0)), ("median_share", np.median(share, axis=0))):
            _require(
                np.allclose(aggregate[method + "_" + label].to_numpy(), want, rtol=1e-12, atol=1e-15),
                f"incorrect {method}_{label}",
            )
        can_disable &= (val == 0).all(axis=0)
        max_share = np.maximum(max_share, share.max(axis=0))
    _require(
        all(
            aggregate.schema[k] == pl.Boolean and np.array_equal(aggregate[k].to_numpy(), can_disable)
            for k in ("disable_candidate", "zero_in_all_folds")
        )
        and s["disable_candidates"] == s["zero_in_all_folds"] == int(can_disable.sum())
        and np.array_equal(aggregate["max_share_any_method_fold"].to_numpy(), max_share)
        and np.allclose(
            aggregate["max_fraction_of_uniform_share"].to_numpy(), max_share * n, rtol=1e-12, atol=1e-15
        ),
        "exact-zero rule or aggregate shares disagree",
    )
    return {
        "feature_count": n,
        "method_feature_folds": 2 * n * len(folds),
        "disable_candidates": int(can_disable.sum()),
    }


def _compact_table(base, name, columns):
    candidates = [p for p in (base / (name + ".parquet"), base / (name + ".csv")) if p.is_file()]
    _require(len(candidates) == 1, "missing or ambiguous compact table: " + name)
    path = candidates[0]
    kinds = {c: pl.String for c in columns if c.endswith("symbol") or c == "shock"}
    if path.suffix == ".csv":
        return _csv(path, columns, kinds=kinds)
    before = generation(path)
    frame = pl.read_parquet(path, columns=columns)
    _require(
        frame.height and not sum(frame.null_count().row(0)) and generation(path) == before,
        "empty, null or changed " + name,
    )
    return frame


def _cross(root, folds):
    import pyarrow.parquet as pq

    base = root / "explainability"
    run = _json(base / "cross_asset_run_manifest.json")
    _require(
        run["coverage_contract"]
        == {
            "folds": "all_configured",
            "checkpoint": "canonical_checkpoint_best",
            "split": "test",
            "test_years": "first_calendar_year_only",
            "dates": "all_valid_after_in_split_lookback",
        }
        and run["folds"] == folds
        and [r["fold_id"] for r in run["fold_timings"]] == folds,
        "cross-asset timing roster or coverage contract differs",
    )
    artifact = run["artifact_contract"]
    _require(
        artifact["compact_artifacts"] is True
        and artifact["numeric_edges"] == "canonical_parquet_with_lookup"
        and artifact["graph_nodes"] == "all"
        and artifact["graph_edges"] == "all"
        and artifact["top_k_graph_figures"] is False,
        "wrong cross-asset artifact layout",
    )
    rows = {}
    for recorded in run["fold_timings"]:
        fold = recorded["fold_id"]
        folder = base / f"fold_{fold:02d}_test"
        native = _json(folder / "cross_asset_runner_timing.json")
        fields = (
            "fold_id",
            "split",
            "test_year",
            "sample_rows",
            "split_rows",
            "first_test_year_only",
            "exhaustive_dates",
            "date_start",
            "date_end",
            "checkpoint",
            "sources",
            "targets",
        )
        _require(
            all(recorded[k] == native[k] for k in fields)
            and native["split"] == "test"
            and native["first_test_year_only"] is True
            and native["exhaustive_dates"] is True
            and native["sample_rows"] == native["split_rows"] > 0
            and native["date_start"] <= native["date_end"]
            and date.fromisoformat(native["date_start"]).year
            == native["test_year"]
            == date.fromisoformat(native["date_end"]).year
            and Path(native["checkpoint"]).parts[-2:] == (f"fold_{fold:02d}", "checkpoint_best.pt")
            and (root / f"fold_{fold:02d}" / "checkpoint_best.pt").is_file(),
            "missing or mismatched original fold timing/checkpoint",
        )
        folder = folder / "abstract_cross_asset_transmission"
        t = folder / "tables"
        sm = _json(folder / "abstract_cross_asset_summary.json")
        _require(
            sm["artifact_layout"] == "compact_numeric_edges"
            and sm["enabled"] is True
            and sm["rows"] == native["sample_rows"]
            and sm["sources"] == native["sources"] > 0
            and sm["targets"] == native["targets"] > 0,
            "missing or inconsistent cross-asset fold output",
        )
        lookups = {}
        axes = {}
        for label in ("source", "target"):
            pos, idx, name = (label + "_" + suffix for suffix in ("position", "index", "symbol"))
            v = _compact_table(t, label + "_lookup", [pos, idx, name]).sort(pos)
            _require(
                v.height == sm[label + "s"]
                and v[pos].to_list() == list(range(v.height))
                and v[idx].n_unique() == v.height
                and v[name].n_unique() == v.height
                and v[idx].min() >= 0
                and v[idx].max() < sm["num_symbols"],
                "invalid " + label + " lookup",
            )
            lookups[label] = set(v[idx].to_list())
            axes[label] = {val: pos for pos, val in enumerate(v[idx].to_list())}
        shocks = _compact_table(t, "shock_lookup", ["shock_index", "shock"]).sort("shock_index")
        names = shocks["shock"].to_list()
        _require(
            shocks["shock_index"].to_list() == list(range(shocks.height))
            and len(set(names)) == len(names)
            and names == [r["shock"] for r in sm["shock_summaries"]]
            and set(names) == set(sm["shocks"]),
            "incomplete or duplicate shock axis",
        )
        captures = sm["attention_capture_rows"]
        _require(
            sm.get("attention_available") is True
            and isinstance(captures, list)
            and captures
            and sm["settings"]["validated_transmission"] is True,
            "no original attention capture ledger",
        )
        capture_fields = ["name", "query_tokens", "key_tokens"]
        stored_captures = _compact_table(t, "attention_capture_summary", capture_fields)
        _require(
            stored_captures.rows() == [tuple(row[key] for key in capture_fields) for row in captures]
            and stored_captures["query_tokens"].min() > 0
            and stored_captures["key_tokens"].min() > 0,
            "attention capture rows disagree with the original",
        )
        ap = folder / "matrices/attention_flow.npy"
        aw = generation(ap)
        attention = np.load(ap, mmap_mode="r", allow_pickle=False)
        _require(
            attention.shape == (sm["sources"], sm["targets"]) and attention.dtype == np.float32,
            "attention matrix axes differ",
        )
        amax = 0.0
        for start in range(0, attention.shape[0], 32):
            chunk = attention[start : start + 32]
            _require(np.isfinite(chunk).all(), "nonfinite attention matrix")
            amax = max(amax, float(np.max(np.abs(chunk))))
        edges = t / "edge_metrics.parquet"
        before = generation(edges)
        keys = ["source_index", "target_index", "shock_index"]
        columns = keys + ["weight_residual_abs", "validated_transmission"]
        with pq.ParquetFile(edges) as file:
            total = file.metadata.num_rows
            _require(
                total == sm["sources"] * sm["targets"] * len(names)
                and total > 0
                and set(columns) <= set(file.schema_arrow.names),
                "edge payload cardinality or schema differs from source × target × shock",
            )
            sampled = 0
            frames = []
            # Full small outputs; on multi-million-edge archives honor the
            # reported sample scope without materializing the S² universe.
            if total <= 65536:
                batches = file.iter_batches(batch_size=65536, columns=columns)
            else:
                batches = (
                    next(file.iter_batches(batch_size=1024, row_groups=[g], columns=columns), None)
                    for g in sorted({0, file.num_row_groups - 1})
                )
            for batch in batches:
                _require(batch is not None, "empty sampled edge row group")
                f = pl.from_arrow(batch)
                sampled += f.height
                _require(
                    not sum(f.null_count().row(0))
                    and not f.select(keys).is_duplicated().any()
                    and set(f["source_index"]) <= lookups["source"]
                    and set(f["target_index"]) <= lookups["target"]
                    and set(f["shock_index"]) <= set(range(len(names))),
                    "invalid sampled edge key",
                )
                _finite(f, "validated_transmission", positive=True)
                _finite(f, "weight_residual_abs", positive=True)
                frames.append(f)
        selected = pl.concat(frames)
        _require(not selected.select(keys).is_duplicated().any(), "duplicated cross-group edge key")
        if sampled == total:
            for group in selected.partition_by("shock_index"):
                resid = _finite(group, "weight_residual_abs", positive=True)
                norm = (
                    (resid / resid.max()).astype(np.float32)
                    if resid.max()
                    else np.zeros_like(resid, dtype=np.float32)
                )
                ai = np.array([axes["source"][k] for k in group["source_index"]])
                aj = np.array([axes["target"][k] for k in group["target_index"]])
                a = (
                    (np.abs(attention[ai, aj]).astype(np.float64) / amax).astype(np.float32)
                    if amax
                    else np.zeros_like(norm)
                )
                _require(
                    np.allclose(group["validated_transmission"].to_numpy(), norm * a, rtol=2e-6, atol=1e-8),
                    "transmission disagrees with shock residual × independently read attention",
                )
        _require(generation(edges) == before, "edge payload changed during audit")
        _require(generation(ap) == aw, "attention matrix changed during audit")
        graph = _compact_table(t, "graph_node_metrics", ["symbol_index", "pagerank"])
        _require(
            graph["symbol_index"].n_unique() == graph.height
            and set(graph["symbol_index"]) == lookups["source"] | lookups["target"],
            "missing graph nodes",
        )
        _finite(graph, "pagerank")
        role = _compact_table(t, "role_embeddings", ["symbol_index", "symbol", "role_x", "role_y"])
        _require(
            role.height == role["symbol"].n_unique() == role["symbol_index"].n_unique() == sm["num_symbols"]
            and set(role["symbol_index"]) == set(range(role.height)),
            "role embeddings omit or duplicate original symbols",
        )
        _finite(role, "role_x")
        _finite(role, "role_y")
        rows[fold] = {
            "declared_edge_rows": total,
            "edge_rows_sampled": sampled,
            "full_saved_edge_reduction": sampled == total,
            "node_count": graph.height,
            "shocks": len(names),
            "role_rows": role.height,
        }
    return {"members": rows, "observed_folds": folds}


def _stability(base, folds):
    path = base / "paper_fold_stability" / "paper_tables" / "fold_feature_attribution_long.csv"
    table = _csv(
        path, ["feature", "fold_id", "gradient_value", "integrated_gradients_value"], kinds={"feature": pl.String}
    )
    _require(set(folds) <= set(table["fold_id"]), "missing fold stability results")
    for fold in folds:
        group = table.filter(pl.col("fold_id") == fold).sort("feature")
        _require(group["feature"].n_unique() == group.height, "duplicate stability feature")
        for method, value, aggregate in (
            ("gradient", "grad_x_input_abs", "gradient_value"),
            ("integrated_gradients", "integrated_gradients_abs", "integrated_gradients_value"),
        ):
            original = _csv(
                base / f"fold_{fold:02d}_test" / f"feature_importance_{method}.csv",
                ["feature", value],
                kinds={"feature": pl.String},
            ).sort("feature")
            _require(
                group["feature"].to_list() == original["feature"].to_list()
                and np.allclose(
                    _finite(group, aggregate, positive=True),
                    _finite(original, value, positive=True),
                    rtol=1e-8,
                    atol=0,
                ),
                "fold stability does not match original importance rows",
            )
    return {"fold_ids": sorted(set(table["fold_id"])), "requested_folds": folds}


def offline_checks(root: Path, fold_ids):
    """Selectable saved research run. Structural/numeric audits are not independent model re-execution."""
    root = Path(root)
    folds = list(fold_ids)
    _require(
        bool(folds) and all(type(n) is int and n >= 0 for n in folds) and folds == sorted(set(folds)),
        "expected distinct ordered fold IDs",
    )
    base = root / "explainability"
    portfolio = {}
    diagnostics = {}
    for fold in folds:
        folder = base / f"fold_{fold:02d}_test"
        portfolio[fold] = _inspect(_fold_inventory, root, fold)
        try:
            summary = _json(folder / "summary.json")
            diagnostics[fold] = _diagnostics(folder, summary)
        except (OSError, ValueError, TypeError, KeyError) as exc:
            diagnostics[fold] = {"summary": {"ok": False, "reason": str(exc)[:220]}}
    cross = _inspect(_cross, root, folds)
    screen = _inspect(_screening, root, folds)
    stable = _inspect(_stability, base, folds)
    scope = "selected saved fold artifacts only; no independent model rerun or all-experiment coverage implied"
    return {
        "offline_portfolio": {
            "status": "sample_pass" if all(r["ok"] for r in portfolio.values()) else "incomplete",
            "folds": portfolio,
            "scope": scope,
        },
        "offline_diagnostics": {
            "status": "sample_pass"
            if stable["ok"] and all(s["ok"] for m in diagnostics.values() for s in m.values())
            else "incomplete",
            "folds": diagnostics,
            "fold_stability": stable,
            "scope": scope,
        },
        "offline_screening": {
            "status": "sample_pass" if screen["ok"] else "incomplete",
            "folds": folds,
            **screen,
            "scope": scope,
        },
        "cross_asset": {
            "status": "sample_pass" if cross["ok"] else "incomplete",
            "folds": folds,
            **cross,
            "scope": "all supplied fold artifacts and lookups; edge footer counts plus explicitly sampled numeric rows; no full scenario rerun",
        },
    }
