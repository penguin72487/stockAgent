"""Read-only training history projections and their dashboard schema."""

from __future__ import annotations

from bisect import bisect_left
from functools import lru_cache
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat

from stockagent.live.training_backtest_day import project_full_curve_days, project_saved_positions, write_day_projection
from stockagent.live.training_monitor import (
    _file_token, _mapping, _number, _read_file, _read_json, _timestamp,
    dataset_version, live_key_for_path, project_epoch_rows, training_experiment_key,
)
from stockagent.live.training_monitor_detail import CONTRACT as DETAIL_CONTRACT


HISTORY_ROOT = Path("/var/lib/stockagent-training-history")
CATALOG_CONTRACT = "stockagent_training_history_v1"
PROJECTION_VERSION = "history_projection_v1"
PARTITIONED = "partitioned_v1"
MAX_INDEX_BYTES = 24 * 1024**2
MAX_LOSS_EPOCHS = 100_000
MAX_CHART_POINTS = 8192
# Budget the epoch index, three Loss columns, dated linear/log curves and metadata.
_DETAIL_JSON_BUDGET = MAX_LOSS_EPOCHS * (8 + 3 * 32) + MAX_CHART_POINTS * (36 + 4 * 32) + 1024**2
NORMAL_DETAIL_BYTES = 1 << (_DETAIL_JSON_BUDGET - 1).bit_length()
MAX_RUN_BYTES = 2 * NORMAL_DETAIL_BYTES
MAX_LEGACY_RUN_BYTES = 256 * 1024**2
MAX_CONTROL_BYTES = 8 * 1024**2
MAX_LOSS_BYTES = 256 * 1024**2
RUN_KEY = re.compile(r"h-[0-9a-f]{32}")
FOLD_NAME = re.compile(r"fold_([0-9]{1,3})")
HEX = re.compile(r"[0-9a-f]{64}")
FIELDS = ("cumulative_return", "cagr", "sharpe", "sortino", "calmar", "max_drawdown")
RUN_FILES = {"run_manifest.json", "training_manifest.json", "summary.json", "progress.json",
             "walkforward_first_year_fold_metrics.png", "walkforward_first_year_cumulative_returns_log10.png",
             "walkforward_deployment_coverage.json"}
FOLD_FILES = {"fold_complete.json", "metrics.json", "daily_portfolio_returns.parquet", "daily_portfolio_returns.csv", "test_backtest.npz",
              "mode_artifact_contract.json", "equity_curve_log.png", "annual_report.txt", "model.pt",
              "checkpoint_best.pt", "epoch_curve.jsonl", "test_backtest_symbols.json"}
CURVE_FILES = {"epoch_curve.jsonl", "epoch_curve_every1.png"}
PRUNE = {".git", "__pycache__", "runtime-cache", "cache", "tensor-cache", ".staging"}


def _clean_text(value, maximum=200):
    return "".join(ch for ch in value[:maximum] if ch.isprintable()) if isinstance(value, str) else None


def _day(value):
    return value[:10] if isinstance(value, str) and re.match(r"\d{4}-\d{2}-\d{2}", value) else None


def _count(value):
    return value if type(value) is int and value >= 0 else None


def _years(value):
    return value if isinstance(value, list) and all(type(x) is int and 1900 <= x < 2200 for x in value) else []


def _metrics(values):
    return {key: _number(values.get(key)) for key in FIELDS}


def _load(raw, default):
    try:
        data = json.loads(raw)
        return data if isinstance(data, type(default)) else default
    except (ValueError, UnicodeError, RecursionError):
        return default


def _name(parent, leaf):
    return f"{parent}/{leaf}" if parent else leaf


def interesting(name):
    path = PurePosixPath(name)
    return ((path.name in FOLD_FILES and FOLD_NAME.fullmatch(path.parent.name))
            or path.name in CURVE_FILES or path.name in RUN_FILES)


class DirectorySource:
    def __init__(self, root, source, logical="", *, on_demand=()):
        from stockagent.data_sync.working_set_policy import walk_metadata

        self.root = Path(root).absolute()
        self.source = source
        self.logical = logical
        self.files = {}
        self.skipped_mounts = set()
        leaves = RUN_FILES | FOLD_FILES | CURVE_FILES
        for entry in walk_metadata(self.root, on_demand, skipped=self.skipped_mounts, prune=PRUNE):
            if entry.name not in leaves:
                continue
            name = Path(entry.path).relative_to(self.root).as_posix()
            if not interesting(name):
                continue
            try:
                info = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            if info.st_size and stat.S_ISREG(info.st_mode):
                self.files[name] = {"size": info.st_size, "identity": (info.st_ino, info.st_size, info.st_mtime_ns)}

    def read(self, name, limit):
        return _read_file(self.root / name, limit=limit) if name in self.files else b""

    def returns(self, name):
        # The native NPZ reader seeks only the small date and return columns.
        return self.root / name if name in self.files else None


def loss_series(raw):
    """Use the three reported losses, including scheduled gaps and test scope."""
    return project_epoch_rows(io.BytesIO(raw), max_epochs=MAX_LOSS_EPOCHS, require_schema=False)


def return_rows(source, files):
    import numpy as np

    parquet = files.get("daily_portfolio_returns.parquet")
    if parquet:
        import polars as pl

        raw = source.read(parquet, MAX_CONTROL_BYTES)
        if raw:
            frame = pl.read_parquet(io.BytesIO(raw), columns=["date", "portfolio_return", "benchmark_return"])
            return (frame["date"].to_numpy(), frame["portfolio_return"].to_numpy(), frame["benchmark_return"].to_numpy())
    csv = files.get("daily_portfolio_returns.csv")
    if csv:
        import polars as pl

        raw = source.read(csv, MAX_CONTROL_BYTES)
        if raw:
            frame = pl.read_csv(io.BytesIO(raw), columns=["date", "portfolio_return", "benchmark_return"], try_parse_dates=True)
            return (frame["date"].to_numpy(), frame["portfolio_return"].to_numpy(), frame["benchmark_return"].to_numpy())
    archive = files.get("test_backtest.npz")
    supplied = source.returns(archive) if archive else None
    if supplied is not None:
        with np.load(supplied, allow_pickle=False) as data:
            return data["dates"], data["strategy_returns"], data["benchmark_returns"]
    return None


def summarize_returns(rows, expected=None):
    import numpy as np
    from stockagent.backtest import report

    dates, strategy, bench = rows
    dates, strategy, bench = (np.asarray(x) for x in (dates, strategy, bench))
    if (dates.ndim != 1 or not len(dates) or dates.dtype.kind not in "MU"
            or strategy.shape != dates.shape or bench.shape != dates.shape
            or strategy.dtype.kind not in "fiu" or bench.dtype.kind not in "fiu"):
        raise ValueError("invalid dated return arrays")
    dates = dates.astype("datetime64[ns]")
    if (np.isnat(dates).any() or np.any(dates[1:] <= dates[:-1]) or np.isnan(strategy).any()
            or np.isnan(bench).any() or np.isposinf(strategy).any() or np.isposinf(bench).any()):
        raise ValueError("inconsistent dated return rows")
    labels = dates.astype("datetime64[D]").astype(str).tolist()
    if expected and (labels[0] != expected.get("start") or labels[-1] != expected.get("end")):
        raise ValueError("return window differs from completion marker")
    if len(set(labels)) != len(labels):
        labels = dates.astype(str).tolist()  # Legacy intraday archives retain full time precision.
    strategy, bench = report._clean_log_returns(strategy), report._clean_log_returns(bench)
    count = int((dates.astype("datetime64[Y]") == dates[0].astype("datetime64[Y]")).sum())
    scopes = {}
    for key, size in (("first_year", count), ("full", len(dates))):
        lhs, rhs = strategy[:size], bench[:size]
        scopes[key] = {"start": labels[0], "end": labels[size - 1], "rows": size,
                       "strategy": _metrics(report.compute_metrics(report._build_plot_result(lhs, rhs))),
                       "tx": _metrics(report.compute_metrics(report._build_plot_result(rhs, rhs))),
                       "log_return": [_number(report._total_log_return(lhs)), _number(report._total_log_return(rhs))]}
    return {"scopes": scopes, "nav": [labels, report._safe_equity_for_plot(strategy).tolist(),
                                     report._safe_equity_for_plot(bench).tolist()],
            "log_nav": [labels, report._safe_log10_equity_for_plot(strategy).tolist(),
                        report._safe_log10_equity_for_plot(bench).tolist()],
            "first_year_returns": [labels[:count], strategy[:count].tolist(), bench[:count].tolist()]}


def first_year_review(folds):
    """Mirror the report's stable date ownership and cumulative log10 NAV."""
    import numpy as np
    from stockagent.backtest import report

    by_date = {}
    for fold in folds:
        for day, strategy, benchmark in zip(*(fold.get("first_year_returns") or [[], [], []]), strict=True):
            by_date.setdefault(day, (strategy, benchmark))
    if not by_date:
        return None
    dates = sorted(by_date)
    left, right = np.array([by_date[day] for day in dates], dtype=np.float64).T
    return {"log_nav": [dates, report._safe_log10_equity_for_plot(left).tolist(),
                        report._safe_log10_equity_for_plot(right).tolist()],
            "folds": [f["fold"] for f in folds if f.get("first_year_returns")]}


def _chart_indices(series, boundary=None):
    """Retain the endpoints and extrema of both lines at screen resolution."""
    size = len(series[0])
    if size <= MAX_CHART_POINTS:
        return range(size)
    keep = set()
    if boundary and boundary < size:
        keep.update((boundary - 1, boundary))
    buckets = (MAX_CHART_POINTS - 2) // 6
    step = (size + buckets - 1) // buckets
    for start in range(0, size, step):
        end = min(start + step, size)
        window = range(start, end)
        keep.update((start, end - 1))
        for line in series[1:]:
            keep.add(min(window, key=line.__getitem__))
            keep.add(max(window, key=line.__getitem__))
    return sorted(keep)


def _fold_projection(fold):
    result = {"loss": fold.get("loss"), "test_curve_scopes": fold.get("test_curve_scopes", [])}
    log_nav = fold.get("log_nav")
    if log_nav:
        first_year = fold["summary"]["scopes"]["first_year"]["rows"]
        indices = _chart_indices(log_nav, first_year)
        result.update(dates=[log_nav[0][i] for i in indices],
                      log=[[line[i] for i in indices] for line in log_nav[1:]],
                      linear=[[line[i] for i in indices] for line in fold["nav"][1:]],
                      plot_rows={"first_year": bisect_left(indices, first_year), "full": len(indices)})
    return result


def _fold_path(root, run, fold):
    return root / "folds" / f"{run}-{fold:03d}.json"


def _review_path(root, run):
    return root / "reviews" / (run + ".json")


def write_history_projection(root, record):
    from downloader.artifact_io import atomic_write_json

    run = record["id"]
    rows = []
    for fold in record["folds"]:
        atomic_write_json(_fold_path(root, run, fold["fold"]), _fold_projection(fold), compact=True)
        write_day_projection(root, run, fold["fold"], record["fingerprint"], fold.get("days", {}))
        rows.append({key: value for key, value in fold.items() if key in {"fold", "summary", "identity", "locations"}})
    review = record.get("year_review")
    if review:
        series = review["log_nav"]
        indices = _chart_indices(series)
        atomic_write_json(_review_path(root, run), {"log_nav": [[line[i] for i in indices] for line in series],
                                                  "rows": len(series[0]), "folds": review["folds"]}, compact=True)
    header = {key: value for key, value in record.items() if key not in {"folds", "year_review"}}
    atomic_write_json(root / "runs" / (run + ".json"), {**header, "layout": PARTITIONED,
                      "folds": rows, "has_review": bool(review)}, compact=True)


def migrate_history_projections(root):
    """Upgrade old derived records while the history writer lock is held."""
    migrated = 0
    for path in sorted((root / "runs").glob("h-*.json")):
        if not RUN_KEY.fullmatch(path.stem):
            continue
        record = _read_json(path, limit=MAX_LEGACY_RUN_BYTES)
        if record.get("id") != path.stem:
            raise ValueError(f"unreadable training projection {path.name}")
        if record.get("layout") != PARTITIONED:
            write_history_projection(root, record)
            migrated += 1
    return migrated


def _benchmark_label(manifest, artifact_contract):
    tx = _mapping(artifact_contract.get("tx_account_report"))
    if tx.get("contract") == "tw_futures_tx_continuous_initial_margin_report_plan_v1":
        return "大台一口無限轉倉"
    if tx.get("contract") == "tw_futures_tx_flat_holiday_account_report_plan_v1":
        return "大台一口（原報表假日平倉）"
    label = _clean_text(tx.get("label"))
    return label or "原報表基準"


def _source_groups(source):
    runs = {}
    for key in source.files:
        leaf = PurePosixPath(key)
        match = FOLD_NAME.fullmatch(leaf.parent.name)
        if match and leaf.name in FOLD_FILES:
            parent = str(leaf.parent.parent)
            name = "" if parent == "." else parent
            runs.setdefault(name, {}).setdefault(int(match[1]), {})[leaf.name] = key
    return runs


def build_training_records(source, known=None, *, groups=None):
    """Yield committed folds from one inventory. Checkpoints are listed by metadata."""
    from zipfile import BadZipFile

    groups = _source_groups(source) if groups is None else groups
    for parent, fold_files in sorted(groups.items()):
        manifest_raw = source.read(_name(parent, "run_manifest.json"), MAX_CONTROL_BYTES)
        manifest_raw = manifest_raw or source.read(_name(parent, "training_manifest.json"), MAX_CONTROL_BYTES)
        manifest = _load(manifest_raw, {})
        if manifest.get("run_mode") not in (None, "train"):
            continue
        legacy = _load(source.read(_name(parent, "summary.json"), MAX_CONTROL_BYTES), [])
        legacy = {row.get("fold_id"): row for row in legacy if isinstance(row, dict) and type(row.get("fold_id")) is int}
        progress = _load(source.read(_name(parent, "progress.json"), MAX_CONTROL_BYTES), {})
        completed = _mapping(progress.get("fold")).get("completed_ids")
        known_completed = set(n for n in completed if type(n) is int) if isinstance(completed, list) else None
        selected = manifest.get("selected_fold_ids")
        selected = {n for n in selected if type(n) is int} if isinstance(selected, list) else None
        rows = []
        benchmark = set()
        logical = str(PurePosixPath(source.logical) / parent)
        for fold, files in sorted(fold_files.items()):
            if (known_completed is not None and fold not in known_completed) or (selected is not None and fold not in selected):
                continue
            marker = _load(source.read(files.get("fold_complete.json", ""), MAX_CONTROL_BYTES), {})
            metrics = _load(source.read(files.get("metrics.json", ""), MAX_CONTROL_BYTES), {})
            marked = marker.get("status") == "complete" and marker.get("fold_id") == fold
            legacy_complete = not marker and fold in legacy and metrics.get("fold_id", fold) == fold
            tested = _mapping(metrics.get("test_metrics")) or _mapping(legacy.get(fold, {}).get("test_metrics"))
            has_returns = any(name in files for name in ("test_backtest.npz", "daily_portfolio_returns.parquet", "daily_portfolio_returns.csv"))
            if not ((marked or legacy_complete) and tested and has_returns):
                continue
            years = _years(marker.get("train_years")) or _years(metrics.get("train_years")) or _years(legacy.get(fold, {}).get("train_years"))
            group = "train_" + "-".join(map(str, years)) if years else ""
            curve_path = files.get("epoch_curve.jsonl") or (_name(_name(parent, group), "epoch_curve.jsonl") if group else None)
            if curve_path not in source.files:
                curve_path = None
            fold_identity = [source.files[files[key]].get("sha256", source.files[files[key]].get("identity"))
                             for key in ("fold_complete.json", "metrics.json", "daily_portfolio_returns.parquet") if key in files]
            if curve_path:
                fold_identity.append(source.files[curve_path].get("sha256", source.files[curve_path].get("identity")))
            summary = {"fold": fold, "state": "complete", "best_val_loss": _number(metrics.get("best_val_loss")),
                       "train_years": years, "val_years": _years(marker.get("val_years")) or _years(metrics.get("val_years")),
                       "reported_strategy": _metrics(tested), "loss_rows": 0, "scopes": None}
            start, end = _day(marker.get("test_date_start")), _day(marker.get("test_date_end"))
            summary["test_window"] = {"start": start, "end": end} if start and end else None
            locations = {location: str(PurePosixPath(source.logical) / files[key])
                         for key, location in (("metrics.json", "metrics"), ("test_backtest.npz", "backtest"),
                                               ("equity_curve_log.png", "report"), ("annual_report.txt", "annual_report"),
                                               ("model.pt", "model"), ("checkpoint_best.pt", "best_checkpoint")) if key in files}
            if curve_path:
                locations["curve"] = str(PurePosixPath(source.logical) / curve_path)
            contract = _load(source.read(files.get("mode_artifact_contract.json", ""), MAX_CONTROL_BYTES), {})
            benchmark.add(_benchmark_label(manifest, contract))
            rows.append({"fold": fold, "summary": summary, "files": files, "locations": locations,
                         "curve": curve_path, "identity": fold_identity})
        if not rows:
            continue
        manifest_sha = hashlib.sha256(manifest_raw).hexdigest() if manifest_raw else None
        # Preserve different models/data versions even when the enclosing study name agrees.
        fingerprint = hashlib.sha256(repr((logical, manifest_sha, PROJECTION_VERSION,
                                          [row["identity"] for row in rows])).encode()).hexdigest()
        version = dataset_version(manifest)
        revision = known(logical, manifest_sha, fingerprint) if known else None
        if revision:
            yield revision
            continue
        for row in rows:
            path = row.pop("curve")
            curve, scopes = loss_series(source.read(path, MAX_LOSS_BYTES)) if path else (None, [])
            row["loss"] = curve
            row["test_curve_scopes"] = scopes
            row["summary"]["loss_rows"] = len(curve[0]) if curve else 0
            files = row.pop("files")
            try:
                trace = return_rows(source, files)
                if trace:
                    comparison = summarize_returns(trace, row["summary"]["test_window"])
                    row["summary"]["scopes"] = comparison.pop("scopes")
                    row.update(comparison)
            except (OSError, ValueError, TypeError, KeyError, BadZipFile):
                row["returns_unavailable"] = True
            if row.get("nav"):
                try:
                    row["days"] = project_saved_positions(source, files, trace)
                except (OSError, ValueError, TypeError, KeyError, BadZipFile):
                    pass
                if len(row["nav"][0]) > MAX_CHART_POINTS and not row.get("days"):
                    row["days"] = project_full_curve_days(row["nav"], row["log_nav"])
        yield {"logical": logical, "manifest_sha": manifest_sha, "fingerprint": fingerprint, "dataset": version,
               "model": _clean_text(manifest.get("model_name")), "family": _clean_text(manifest.get("product_family")),
               "execution_mode": _clean_text(manifest.get("execution_mode")),
               "clock": _clean_text(manifest.get("decision_clock"), 48), "started_at": _timestamp(manifest.get("started_at")),
               "source": source.source, "benchmark": next(iter(benchmark)) if len(benchmark) == 1 else "各折原報表基準",
               "folds": rows, "year_review": first_year_review(rows)}


@lru_cache(maxsize=4)
def _read_history_index(path, token):
    index = _read_json(path, limit=MAX_INDEX_BYTES)
    if index.get("contract") == CATALOG_CONTRACT and _file_token(path) == token:
        by_experiment = {}
        for row in index.get("rows", []):
            if key := training_experiment_key(row.get("location"), row.get("started_at")):
                by_experiment.setdefault(key, []).append(row)
        index["by_experiment"] = by_experiment
        return index
    return {}


def history_index(root):
    path = root / "index.json"
    token = _file_token(path)
    return _read_history_index(path, token) if token else {}


def read_history_catalog(*, root=None, include_locations=False):
    index = history_index(HISTORY_ROOT if root is None else root)
    if index.get("contract") != CATALOG_CONTRACT:
        return {"contract": CATALOG_CONTRACT, "rows": [], "observed_at": None, "sources": {}}
    cols = {"id", "name", "study", "dataset", "fold_ids", "loss_folds", "return_folds", "sources", "model", "family", "clock", "started_at", "live_key"}
    if include_locations:
        cols.add("location")
    rows = [{**{key: value for key, value in row.items() if key in cols},
             "experiment": training_experiment_key(row.get("location"), row.get("started_at"))}
            for row in index.get("rows", [])]
    return {**{key: index.get(key) for key in ("contract", "observed_at", "sources")}, "rows": rows}


def read_history_record(root, run):
    if not RUN_KEY.fullmatch(run):
        return {}
    record = _read_json(root / "runs" / (run + ".json"), limit=MAX_RUN_BYTES)
    return record if record.get("id") == run and record.get("folds") else {}


def read_history_experiment(run, fold=None, *, root=None, include_locations=False, live_root=None, record=None):
    root = HISTORY_ROOT if root is None else root
    record = read_history_record(root, run) if record is None else record
    if not record or record.get("id") != run:
        return None
    rows = record["folds"]
    if fold is None:
        fold = rows[-1]["fold"]
    selected = next((row for row in rows if row["fold"] == fold), None)
    if selected is None:
        return None
    # A live correction may replace the older embedded TX comparator only for
    # the same original manifest and the same completed-fold coverage.
    key = record.get("live_key") or live_key_for_path(record["logical"])
    if key and record.get("manifest_sha"):
        from stockagent.live.training_monitor_detail import detail_root, read_index, read_training_experiment

        live_root = detail_root() if live_root is None else live_root
        current = _mapping(read_index(live_root).get("runs")).get(key, {})
        finished = [item["fold"] for item in current.get("folds", []) if item["summary"]["state"] == "complete"]
        if current.get("manifest_sha") == record["manifest_sha"] and finished == [item["fold"] for item in rows]:
            updated = read_training_experiment(key, fold, root=live_root, include_locations=include_locations, include_in_progress=False)
            if updated["view"] and updated["view"].get("year_review"):
                updated["view"]["history"] = True
                return updated
    if record.get("layout") == PARTITIONED:
        curve = _read_json(_fold_path(root, run, fold), limit=MAX_RUN_BYTES)
        dates = curve.get("dates")
        nav = [dates, *curve["linear"]] if dates else None
        log_nav = [dates, *curve["log"]] if dates else None
        review = _read_json(_review_path(root, run), limit=MAX_RUN_BYTES) if record.get("has_review") else None
    else:
        curve = selected
        nav, log_nav, review = curve.get("nav"), curve.get("log_nav"), record.get("year_review")
    view = {"name": record["name"], "clock": record.get("clock"), "folds": [row["summary"] for row in rows],
            "selected_fold": fold, "record_ready": True, "revision": record["fingerprint"],
            "loss": curve.get("loss"), "test_curve_scopes": curve.get("test_curve_scopes", []),
            "nav": nav, "log_nav": log_nav, "year_review": review, "plot_rows": curve.get("plot_rows"),
            "benchmark": record["benchmark"], "dataset": record["dataset"], "model": record.get("model"),
            "started_at": record.get("started_at"), "history": True}
    if include_locations:
        view["locations"] = {"run": record["logical"], "reports": [], "fold": selected["locations"],
                             "source": record["source"]}
    return {"contract": DETAIL_CONTRACT, "feed_state": "archived", "observed_at": record.get("observed_at"),
            "refresh_seconds": None, "view": view}
