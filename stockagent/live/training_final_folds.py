"""Read-only comparison of the last completed test of each training run."""

from __future__ import annotations

from collections import Counter
from functools import lru_cache
import hashlib
import json
from pathlib import Path, PurePosixPath

from stockagent.live import training_history as history, training_monitor_detail as detail
from stockagent.live.training_live import _market as _execution_market
from stockagent.live.training_monitor import _file_token, _mapping, _number, _read_file, training_experiment_key


CONTRACT = "stockagent_training_final_folds_v1"
METRICS = {"return": "cumulative_return", "mdd": "max_drawdown", "cagr": "cagr", "sharpe": "sharpe",
           "sortino": "sortino", "calmar": "calmar"}
MARKET_GROUPS = {"tw-day-trade": "stocks", "tw-overnight": "stocks", "tw-cash": "stocks",
                 "tw-futures": "futures", "tw-single-stock-futures": "futures", "tw-index-futures": "futures",
                 "tw-futures-options": "futures", "tw-options": "futures", "us-equity": "us", "crypto": "crypto",
                 "other": "other"}


def _logical(path):
    if not isinstance(path, str):
        return None
    parts = PurePosixPath(path.removeprefix("artifacts/")).parts
    if len(parts) >= 2 and parts[0] in {"markets", "ablations"} and ".." not in parts:
        return "/".join(parts)
    return None


def _manifest(repo, logical, expected_sha):
    if not expected_sha:
        return {}
    for name in ("run_manifest.json", "training_manifest.json"):
        raw = _read_file(repo / "artifacts" / logical / name, limit=history.MAX_CONTROL_BYTES)
        if raw and hashlib.sha256(raw).hexdigest() == expected_sha:
            return history._load(raw, {})
    return {}


def _category(row, manifest=None):
    manifest = manifest or {}
    family = (manifest.get("product_family") or row.get("family") or "").lower()
    clock = manifest.get("decision_clock") or row.get("clock") or ""
    configuration = _mapping(manifest.get("configuration"))
    mode = manifest.get("execution_mode") or row.get("execution_mode") or _mapping(configuration.get("trading")).get("execution_mode")
    location = row["location"].lower()
    case = PurePosixPath(location).name
    if "options" in family:
        return "tw-futures-options" if "futures" in family else "tw-options"
    if "single_stock_futures" in family:
        return "tw-single-stock-futures"
    if family.startswith("taiwan_index_futures_"):
        return "tw-index-futures"
    if "futures" in family or "taifex" in family:
        return "tw-futures"
    if isinstance(mode, str):
        if mode == "tw_index_futures_day":
            return "tw-index-futures"
        if (execution := _execution_market(mode, _mapping(configuration.get("data")))) != "other":
            return execution
    if family == "taiwan_stock_etf":
        if clock in {"observed_session_open", "completed_right_labelled_1m_bar"}:
            return "tw-day-trade"
        if clock.startswith("configured_completed_intraday_bar_plus_prior_"):
            return "tw-overnight"
        if clock == "completed_prior_session_plus_observed_open":
            return "tw-cash"
    if "crypto" in family or case in {"crypto", "btc"} or any(key in location for key in ("bybit", "binance", "/crypto/")):
        return "crypto"
    if "tw_index_derivatives_day" in location:
        return "tw-futures-options"
    if any(key in location for key in ("tw_futures", "taifex")):
        return "tw-futures"
    if any(key in location for key in ("tw_day_trade", "tw_minute")):
        return "tw-day-trade"
    if "tw_overnight" in location:
        return "tw-overnight"
    if family == "taiwan_stock_etf" or case in {"tw", "tw_boost"} or "tw_public" in location:
        return "tw-cash"
    if "us_stock" in family or case in {"us", "us_boost"} or "/us/" in location:
        return "us-equity"
    return "other"


def _measure(summary, side="strategy"):
    full = _mapping(_mapping(summary.get("scopes")).get("full"))
    data = _mapping(full.get(side))
    source = "curve"
    if side == "strategy" and any(_number(data.get(key)) is None for key in ("cumulative_return", "max_drawdown")):
        data = _mapping(summary.get("reported_strategy"))
        source = "report"
    values = {key: _number(data.get(field)) for key, field in METRICS.items()}
    total, mdd = values["return"], values["mdd"]
    if total is None or mdd is None or total < -1.00000001 or abs(mdd) > 1.00000001:
        return None
    window = full if source == "curve" else _mapping(summary.get("test_window"))
    return {**values, "mdd": abs(mdd), "start": window.get("start"), "end": window.get("end"), "metric_source": source}


@lru_cache(maxsize=4)
def _history_sources(repo, root, token):
    catalog = history.read_history_catalog(root=root, include_locations=True) if token else {"rows": []}
    sources = []
    missing = 0
    for row in catalog["rows"]:
        logical = _logical(row.get("location"))
        record = history.read_history_record(root, row["id"]) if logical else None
        if not record:
            missing += 1
            continue
        sha = record.get("manifest_sha")
        manifest = _manifest(repo, logical, sha)
        selected = manifest.get("selected_fold_ids")
        plan = max((fold for fold in selected if type(fold) is int and 0 <= fold <= 999), default=None) if isinstance(selected, list) else None
        metadata = {**row, "execution_mode": record.get("execution_mode")}
        sources.append((row["experiment"], (logical, sha) if sha else None, plan,
                        {**row, "category": _category(metadata, manifest)}, record["folds"], record.get("observed_at") or ""))
    return catalog, sources, missing


def _benchmarks(index):
    points = []
    identifiers = set()
    for alias in ("control-0845", "control-0900"):
        run = _mapping(index.get("runs")).get(alias, {})
        plan = detail.published_folds(alias, run)
        if not plan:
            continue
        last = max(plan)
        row = next((fold for fold in run.get("folds", ()) if fold["fold"] == last and fold["summary"]["state"] == "complete"), None)
        if not row or not any(report.get("kind") == "history" and last in report.get("folds", ()) for report in run.get("reports", ())):
            continue
        values = _measure(row["summary"], "tx")
        if not values:
            continue
        identity = (values["start"], values["end"], *(round(values[key], 12) if values[key] is not None else None for key in METRICS))
        if identity in identifiers:
            continue
        identifiers.add(identity)
        points.append({"key": "tx-" + alias, "id": alias, "name": "大台一口無限轉倉", "market": "benchmark", "category": "benchmark", "fold": last,
                       "study": "補滿原始保證金，補款不計交易獲利", "planned": True, **values})
    return points


def _points(catalog_sources, monitor):
    groups, aliases = {}, {}
    for experiment, content, plan, row, folds, stamp in catalog_sources:
        key = experiment or aliases.get(content) or row["id"]
        if content:
            aliases.setdefault(content, key)
        groups.setdefault(key, []).append((False, plan, row, folds, stamp))

    for alias, run in _mapping(monitor.get("runs")).items():
        logical = _logical(run.get("location"))
        planned = detail.published_folds(alias, run)
        if not logical or not planned:
            continue
        key = training_experiment_key(logical, run.get("started_at")) or aliases.get((logical, run.get("manifest_sha"))) or alias
        row = {"id": alias, "location": logical, "name": f"{run['clock']} {run['name']}",
               "study": PurePosixPath(logical).parts[1], "dataset": run.get("dataset"), "family": None}
        row["category"] = _category(row)
        groups.setdefault(key, []).append((True, max(planned), row, run["folds"], monitor.get("observed_at") or ""))

    points = []
    omitted = Counter()
    for key, cohort in groups.items():
        planned = max((plan for _, plan, *_ in cohort if plan is not None), default=None)
        complete = [(fresh, row, folds, stamp, fold) for fresh, _, row, folds, stamp in cohort
                    for fold in folds if fold["summary"]["state"] == "complete"]
        target = planned if planned is not None else max((fold["fold"] for *_, fold in complete), default=None)
        candidates = [(fresh, row, folds, stamp, fold) for fresh, row, folds, stamp, fold in complete if fold["fold"] == target]
        scored = []
        for fresh, row, folds, stamp, fold in candidates:
            if values := _measure(fold["summary"]):
                scored.append(((values["metric_source"] == "curve", fresh, len(folds), stamp, row["id"]), row, values))
        if not scored:
            omitted["missing_metrics" if candidates else "incomplete"] += 1
            continue
        _, row, values = max(scored, key=lambda item: item[0])
        version = _mapping(row.get("dataset")).get("fingerprint")
        # A known run's archive can retain product metadata that its live fold summary lacks.
        category = next((meta["category"] for live, _, meta, *_ in cohort if not live and meta["category"] != "other"), row["category"])
        points.append({"key": key, "id": key if key.startswith(("e-", "h-")) else row["id"],
                       "name": row["name"], "study": row["study"], "market": MARKET_GROUPS[category], "category": category,
                       "fold": target, "planned": planned is not None,
                       "dataset": version[:12] if isinstance(version, str) and history.HEX.fullmatch(version) else None, **values})
    points.sort(key=lambda row: (row["start"] or "", row["end"] or "", row["market"], row["study"], row["name"], row["key"]))
    return points, omitted


def final_fold_version(history_root=None, detail_root=None):
    history_root = history.HISTORY_ROOT if history_root is None else history_root
    detail_root = detail.detail_root() if detail_root is None else detail_root
    return _file_token(history_root / "index.json"), _file_token(detail_root / "index.json")


def read_final_fold_results(repo: Path, *, history_root=None, detail_root=None):
    history_root = history.HISTORY_ROOT if history_root is None else history_root
    detail_root = detail.detail_root() if detail_root is None else detail_root
    archive, archived_rows, missing = _history_sources(repo, history_root, _file_token(history_root / "index.json"))
    monitor = detail.read_index(detail_root)
    points, skipped = _points(archived_rows, monitor)
    benchmarks = _benchmarks(monitor)
    sources = _mapping(archive.get("sources"))
    coverage = {"incomplete": skipped["incomplete"], "missing_metrics": skipped["missing_metrics"], "unreadable_records": missing,
                "unreadable_archives": sum(_mapping(sources.get(key)).get("unreadable", 0) for key in ("cold", "bulk")),
                "planned": sum(row["planned"] for row in points)}
    payload = {"points": points, "benchmarks": benchmarks, "coverage": coverage}
    revision = hashlib.sha256(json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    return {"contract": CONTRACT, "revision": revision, **payload,
            "history_at": archive.get("observed_at"), "monitor_at": monitor.get("observed_at"),
            "monitor_state": monitor.get("source_state", "waiting")}
