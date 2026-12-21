"""Project fold artifacts for the training dashboard without serving the files."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import sys
from types import SimpleNamespace
from zipfile import BadZipFile

from stockagent.live.training_backtest_day import (
    PROJECTION_VERSION, day_file, futures_symbol_source, project_full_curve_days, project_futures_days,
)
from stockagent.live.training_monitor import (
    ADAPTIVE_CASH_DETAIL, ADAPTIVE_STUDY, ARCHITECTURE, CASE_LABELS, CLOCKS, FOLD14_RECOVERY, FULL, GROUP_PATTERN, RECOVERY_CASES,
    RATE_STUDY, RATE_CASH, RATE_DIGEST, ENVELOPE_STUDY, ENVELOPE_DIGEST, ENVELOPE_ORDER,
    JEPA_STUDY, JEPA_DIGEST, JEPA_ORDER,
    CONTROL_STUDY, CONTROL_DIGEST, CONTROL_ORDER,
    COMPOSE_STUDY, COMPOSE_DIGEST, COMPOSE_ORDER,
    SNAPSHOT_PATH, WALK_FORWARD_APPEND_FOLDS, WALK_FORWARD_APPEND_LABELS, _document, _file_token, _mapping,
    _number, _read_file, _read_json, _timestamp, _valid_fold_list,
    dataset_version, read_epoch_curve, scheduled_artifact_root, snapshot_freshness, training_experiment_key,
)


CONTRACT = "stockagent_training_experiment_v1"
TX_CONTRACT = "tw_futures_tx_continuous_initial_margin_report_plan_v1"
TX_OUTPUT = Path("artifacts/markets/tw_futures_continuous_tx_baseline_20261124_v1")
TX_RELEASES = Path("artifacts/code_releases/tw_futures_continuous_tx_20261124_v1")
TX_INPUT = Path("data_tw_index_futures/research/tx_continuous_initial_margin_20261124_v1")
CASH_TX_PLAN = TX_INPUT.parent / "tx_continuous_initial_margin_through_20261208_v2/0900/report_plan.json"
CASH_TX_SHA = "6c7ca5ae78d76a743efbfa6c845353794f370b985856b2710182239a35950830"
ADAPTIVE_CASH_PACKET_SHA = "22c34f4474980820a2f3b18051311d417af52a87250bec0b35a0f8e7fe4607ba"
MAX_RECORD_BYTES = 4 * 1024**2
MAX_EPOCHS = 10_000
METRICS = ("cumulative_return", "cagr", "sharpe", "sortino", "calmar", "max_drawdown")
LEGACY_RUN_KEY = re.compile(r"(?:control-(?:0845|0900)|(?:recovery-)?(?:0845|0900)-[a-z0-9_]{1,64})")


def experiment_folds(run):
    if run == ADAPTIVE_CASH_DETAIL or run in RATE_CASH.values():
        return (10,)
    if run in {"control-0845", "control-0900"}:
        return tuple(range(1, 15))
    if run.startswith("recovery-"):
        return (14,) if run.removeprefix("recovery-").replace("-", "/", 1) in RECOVERY_CASES else ()
    clock, _, case = run.partition("-")
    if clock in CLOCKS and case in WALK_FORWARD_APPEND_LABELS:
        return WALK_FORWARD_APPEND_FOLDS
    return (14,) if clock in CLOCKS and case in CASE_LABELS else ()


def detail_root(output=SNAPSHOT_PATH):
    return output.with_suffix(".experiments")


def record_file(root, run, fold):
    return root / f"{run}.{fold:02d}.json"


def read_index(root):
    index = _read_json(root / "index.json", limit=MAX_RECORD_BYTES)
    return index if index.get("contract") == CONTRACT else {}


def published_folds(run, entry):
    if not LEGACY_RUN_KEY.fullmatch(run):
        return ()
    rows = entry.get("folds", ())
    return tuple(row["fold"] for row in rows if type(row.get("fold")) is int and 0 <= row["fold"] <= 999) or experiment_folds(run)


def _loss_curve(path):
    return read_epoch_curve(path, max_epochs=MAX_EPOCHS)


def _metrics(value):
    value = _mapping(value)
    return {key: _number(value.get(key)) for key in METRICS}


def _iso_date(value):
    return value if isinstance(value, str) and re.fullmatch(r"20\d{2}-\d{2}-\d{2}", value) else None


def _window(marker, prefix):
    start = _iso_date(marker.get(f"{prefix}_date_start"))
    end = _iso_date(marker.get(f"{prefix}_date_end"))
    return {"start": start, "end": end} if start and end and start <= end else None


class ContinuousTxComparison:
    """Use the same pinned report code, return rows and account as the queue."""

    def __init__(self, repo):
        self.repo = repo
        request = _read_json(repo / ARCHITECTURE / "request-continuous-tx-and-unit-mgda.json")
        self.spec = _mapping(request.get("continuous_tx_report_upgrade"))
        self.runtime = _mapping(_mapping(request.get("tx_benchmark_runtime")).get("report"))
        self.plans = {}
        self.manifests = {}
        self.manifest_digests = {}
        self.reporting = None

    def plan_sha(self, clock):
        return _mapping(_mapping(self.spec.get("plans")).get(clock)).get("sha256")

    def identity(self, clock):
        plan = self.repo / TX_INPUT / clock / "report_plan.json"
        replay = plan.parent / "deployment/tx_one_contract_replay.json"
        return (self.runtime.get("sha256", self.spec.get("release_sha256")), self.plan_sha(clock),
                _file_token(plan), _file_token(replay))

    def _reporting(self):
        if self.reporting is None:
            receipt = Path(self.spec["release"]).resolve(strict=True)
            if receipt.name != "release.json" or not receipt.is_relative_to(self.repo / TX_RELEASES):
                raise ValueError("unknown continuous TX reporting release")
            raw = _read_file(receipt, limit=MAX_RECORD_BYTES)
            if not raw or hashlib.sha256(raw).hexdigest() != self.spec["release_sha256"]:
                raise ValueError("continuous TX reporting release differs from its pin")
            if self.runtime:
                runtime_receipt = Path(self.runtime["receipt"]).resolve(strict=True)
                if (runtime_receipt.name != "release.json"
                        or not runtime_receipt.is_relative_to(self.repo / "artifacts/code_releases")):
                    raise ValueError("unknown continuous TX report runtime")
                raw = _read_file(runtime_receipt, limit=MAX_RECORD_BYTES)
                if not raw or hashlib.sha256(raw).hexdigest() != self.runtime["sha256"]:
                    raise ValueError("continuous TX report runtime differs from its pin")
                overlay = _mapping(_document(raw).get("source_overlay"))
                if (overlay.get("base_receipt") != str(receipt)
                        or overlay.get("base_receipt_sha256") != self.spec["release_sha256"]):
                    raise ValueError("continuous TX report runtime has a different base release")
                receipt = runtime_receipt
            source = receipt.parent / "remote-acceptance/source"
            sys.path.insert(0, str(source))
            from scripts.refresh_tw_futures_continuous_tx_reports import read_return_rows, report, summarize
            from stockagent.training.futures_tx_reporting import load_tx_account_report_plan

            self.reporting = (read_return_rows, report, summarize, load_tx_account_report_plan)
        return self.reporting

    def manifest(self, run_root):
        if run_root not in self.manifests:
            raw = _read_file(run_root / "run_manifest.json", limit=MAX_RECORD_BYTES)
            self.manifests[run_root] = _document(raw)
            self.manifest_digests[run_root] = hashlib.sha256(raw).hexdigest() if raw else None
        return self.manifests[run_root]

    def compare(self, run_root, clock, marker, selected, *, include_days=False):
        read_return_rows, report, summarize, load_plan = self._reporting()
        if (run_root == self.repo / ADAPTIVE_STUDY / "cash0900/adaptive"
                or any(run_root == self.repo / (COMPOSE_STUDY if k in COMPOSE_ORDER else
                                                CONTROL_STUDY if k in CONTROL_ORDER else
                                                JEPA_STUDY if k in JEPA_ORDER else
                                                ENVELOPE_STUDY if k in ENVELOPE_ORDER else RATE_STUDY) / k
                       for k in RATE_CASH)):
            if clock != "0900" or tuple(selected) != (10,):
                raise ValueError("unexpected cash fold")
            return self._cash_comparison(run_root, marker, load_plan, include_days)
        day_clock = f"{clock[:2]}:{clock[2:]}"
        if clock not in self.plans:
            path = self.repo / TX_INPUT / clock / "report_plan.json"
            spec = self.spec["plans"][clock]
            if Path(spec["path"]) != path or _read_json(path).get("contract") != TX_CONTRACT:
                raise ValueError("the report does not use the continuous TX account")
            self.plans[clock] = load_plan(SimpleNamespace(
                tw_futures_tx_account_report_plan_path=path, tw_futures_tx_account_report_plan_sha256=spec["sha256"],
                tw_futures_portfolio_decision_time=day_clock,
            ))
        manifest = self.manifest(run_root)
        if (manifest.get("selected_fold_ids") != list(selected)
                or manifest.get("execution_mode") != "tw_stock_context_futures_portfolio"
                or not str(manifest.get("decision_clock")).startswith(day_clock + "_")):
            raise ValueError("training manifest does not bind this experiment")
        fold = marker["fold_id"]
        tx = self.plans[clock].independent(fold)
        decisions = tx["decision_dates"]
        if (len(decisions) != marker.get("test_rows") or str(decisions[0]) != marker.get("test_date_start")
                or str(decisions[-1]) != marker.get("test_date_end")):
            raise ValueError("training fold and continuous TX decision dates differ")
        path = run_root / f"fold_{fold:02d}" / "test_backtest.npz"
        dates, strategy, turnover, _ = read_return_rows(path, tx, manifest["mode_details"])
        benchmark = tx["benchmark_log_returns"]
        year_rows = int((dates.astype("datetime64[Y]") == decisions[0].astype("datetime64[Y]")).sum())
        result = self._paired_metrics(dates, strategy, turnover, benchmark, year_rows)
        if include_days:
            try:
                result["days"] = project_futures_days(path, dates, strategy, turnover, tx, futures_symbol_source(self.repo, manifest))
            except (OSError, ValueError, TypeError, KeyError, BadZipFile):
                pass
        return result

    def _cash_comparison(self, root, marker, load_plan, include_days):
        """Match by dates, not fold numbers. Stock fold 10 spans four more dates than the original TX tape."""
        import numpy as np
        from io import BytesIO

        manifest = self.manifest(root)
        if (manifest.get("execution_mode") != "tw_day_trade" or manifest.get("selected_fold_ids") != [10]
                or marker.get("fold_id") != 10 or marker.get("test_rows") != 181):
            raise ValueError("unbound stock report")
        raw = _read_file(root / "fold_10/test_backtest.npz", limit=32 * 1024**2)
        digest = ADAPTIVE_CASH_PACKET_SHA
        for folder, owner in ((RATE_STUDY,RATE_DIGEST),(ENVELOPE_STUDY,ENVELOPE_DIGEST),
                              (JEPA_STUDY,JEPA_DIGEST),(CONTROL_STUDY,CONTROL_DIGEST),
                              (COMPOSE_STUDY,COMPOSE_DIGEST)):
            if not root.is_relative_to(self.repo / folder):
                continue
            proof = _read_json(root / "rate-proof.json")
            if (proof.get("request_sha256") != owner
                    or proof.get("case") != str(root.relative_to(self.repo / folder))
                    or proof.get("manifest_sha256") != self.manifest_digests[root]):
                raise ValueError("unverified decision-rate account")
            digest = proof.get("test_sha256")
        if not raw or hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError("different stock account")
        with np.load(BytesIO(raw), allow_pickle=False) as z:
            dates = z["dates"].astype("datetime64[D]")
            strategy = z["strategy_returns"].astype("float64")
            turnover = z["turnovers"].astype("float64")
            if (float(z["carry_segment_initial_nav"].reshape(-1)[0]) != 10_000_000
                    or float(z["carry_initial_capital"].item()) != 10_000_000):
                raise ValueError("cash comparison requires the original reset capital")
        plan = load_plan(SimpleNamespace(tw_futures_tx_account_report_plan_path=self.repo / CASH_TX_PLAN,
                                         tw_futures_tx_account_report_plan_sha256=CASH_TX_SHA,
                                         tw_futures_portfolio_decision_time="09:00"))
        tx = plan.independent(14)
        if (dates.shape != (181,) or not np.array_equal(dates, tx["decision_dates"][:len(dates)])
                or str(dates[0]) != marker["test_date_start"] or str(dates[-1]) != marker["test_date_end"]
                or strategy.shape != dates.shape or turnover.shape != dates.shape):
            raise ValueError("cash and TX dates do not agree")
        use = tx["dates"] <= dates[-1]
        # Match the dated account convention: inter-session P&L belongs
        # to the next decision day. Do not include later benchmark rows.
        benchmark = np.bincount(np.searchsorted(dates, tx["dates"][use]),
                                weights=tx["benchmark_log_returns"][use], minlength=len(dates))
        result = self._paired_metrics(dates, strategy, turnover, benchmark, len(dates))
        if include_days:
            result["days"] = project_full_curve_days(result["nav"], result["log_nav"])
        return result

    def _paired_metrics(self, dates, strategy, turnover, benchmark, year_rows):
        _, report, summarize, _ = self._reporting()
        scopes = {}
        for scope, count in (("first_year", year_rows), ("full", len(dates))):
            values = summarize(dates[:count], strategy[:count], benchmark[:count], turnover[:count])
            scopes[scope] = {"start": values["date_start"], "end": values["date_end"], "rows": count,
                             "strategy": _metrics(values["strategy"]), "tx": _metrics(values["tx"]),
                             "log_return": [_number(report._total_log_return(series[:count])) for series in (strategy, benchmark)]}
        labels = dates.astype(str).tolist()
        return {"scopes": scopes, "nav": [labels, report._safe_equity_for_plot(strategy).tolist(),
                                          report._safe_equity_for_plot(benchmark).tolist()],
                "log_nav": [labels, report._safe_log10_equity_for_plot(strategy).tolist(),
                             report._safe_log10_equity_for_plot(benchmark).tolist()],
                "first_year_returns": [labels[:year_rows], report._clean_log_returns(strategy[:year_rows]).tolist(),
                                       report._clean_log_returns(benchmark[:year_rows]).tolist()],
                "days": {}}


def _published_reports(repo, run_root, clock, tx):
    status = _read_json(repo / TX_OUTPUT / "report_status.json")
    reports = []
    for subdir, kind, filename in ((clock, "history", "first_year_equity_log10.png"),
                                  (f"comparisons/{clock}/control", "fold14", "fold_test_equity_log10.png")):
        entry = _mapping(status.get(subdir))
        if entry.get("state") != "ready" or not isinstance(entry.get("report"), str):
            continue
        folder = Path(entry["report"])
        if (folder.parent != repo / TX_OUTPUT / subdir
                or not re.fullmatch(r"through-fold-[0-9]{2}(?:-[0-9a-f]{10})?", folder.name)):
            continue
        receipt = _read_json(folder / "report_receipt.json")
        folds = receipt.get("folds")
        if (receipt.get("contract") == TX_CONTRACT and receipt.get("strategy_root") == str(run_root)
                and receipt.get("tx_report_plan_sha256") == tx.plan_sha(clock)
                and receipt.get("decision_time") == f"{clock[:2]}:{clock[2:]}"
                and _valid_fold_list(folds, range(1, 15)) and folds == entry.get("folds") and folds
                and filename in _mapping(receipt.get("outputs_sha256")) and _file_token(folder / filename)):
            reports.append({"kind": kind, "folds": folds, "location": str(folder.relative_to(repo))})
    return reports


def _full_daily_comparison(comparison):
    dates, _, _ = comparison["nav"]
    days = comparison["days"]
    if not dates or list(days) != dates:
        return None
    for day in days.values():
        for kind in ("strategy", "benchmark"):
            side = day[kind]
            if _number(side.get("pnl")) is None or not isinstance(side.get("positions"), list):
                return None
    return comparison


def _fold_record(repo, root, clock, fold, selected, raw_progress, known, tx, tx_identity, include_days, *, recovery_state=None):
    progress = _mapping(raw_progress)
    scope = _mapping(progress.get("fold"))
    completed = scope.get("completed_ids")
    trusted = progress.get("schema_version") == 1 and scope.get("selected_ids") == list(selected)
    require_days = recovery_state is not None
    done = (trusted and _valid_fold_list(completed, selected) and fold in completed
            and recovery_state in (None, "complete"))
    current = trusted and scope.get("id") == fold and progress.get("state") in ("running", "failed")
    state = "complete" if done else progress["state"] if current else "pending"
    if recovery_state == "failed":
        state = "failed"
    if not done:
        group = _mapping(progress.get("group")).get("name") if current else None
        path = root / group / "epoch_curve.jsonl" if isinstance(group, str) and GROUP_PATTERN.fullmatch(group) else None
        token = _file_token(path) if path is not None else None
        revision = hashlib.sha256(repr(("unfinished_fold_v1", state, group, token)).encode()).hexdigest()
        row = {"fold": fold, "revision": revision}
        if revision == known:
            return row
        curve, scopes = read_epoch_curve(path, max_epochs=MAX_EPOCHS, identity=token)
        locations = {"curve": str(path.relative_to(repo))} if curve else {}
        return {**row, "reusable": True,
                "summary": {"fold": fold, "state": state, "loss_rows": len(curve[0]) if curve else 0},
                "record": {"revision": revision, "loss": curve, "test_curve_scopes": scopes, "locations": locations}}
    folder = root / f"fold_{fold:02d}"
    marker_path = folder / "fold_complete.json"
    marker = _read_json(marker_path) if done else {}
    marker_ready = (marker.get("status") == "complete" and marker.get("fold_id") == fold
                    and marker.get("backtest_npz") == "test_backtest.npz"
                    and marker.get("metrics_json") == "metrics.json")
    years = marker.get("train_years")
    group = _mapping(progress.get("group")).get("name") if current else None
    if marker_ready and isinstance(years, list) and all(type(year) is int for year in years):
        group = "train_" + "-".join(map(str, years))
    group_root = root / group if isinstance(group, str) and GROUP_PATTERN.fullmatch(group) else None
    files = {"metrics": folder / "metrics.json", "backtest": folder / "test_backtest.npz",
             "report": folder / "equity_curve_log.png", "annual_report": folder / "annual_report.txt",
             "model": folder / "model.pt", "best_checkpoint": folder / "checkpoint_best.pt"}
    if group_root is not None:
        files.update(curve=group_root / "epoch_curve.jsonl", curve_plot=group_root / "epoch_curve_every1.png",
                     resume_checkpoint=group_root / "checkpoint_last.pt")
    tokens = {key: _file_token(path) for key, path in files.items()}
    contract_path = folder / "mode_artifact_contract.json"
    revision = hashlib.sha256(repr(("complete_history_v2", state, group, _file_token(marker_path), _file_token(contract_path), tokens,
                                   _file_token(root / "run_manifest.json"), tx_identity)).encode()).hexdigest()
    if revision == known and not include_days:
        return {"fold": fold, "revision": revision}
    if revision == known:
        days = {}
        if marker_ready:
            try:
                comparison = tx.compare(root, clock, marker, selected, include_days=True)
                if not require_days or _full_daily_comparison(comparison):
                    days = comparison["days"]
            except (OSError, ImportError, ValueError, TypeError, KeyError, BadZipFile):
                pass
        return {"fold": fold, "revision": revision, "days": days}

    # Completed or running model files are observed by metadata only.
    locations = {key: str(path.relative_to(repo)) for key, path in files.items()
                 if tokens[key] and (marker_ready or key in {"curve", "curve_plot", "resume_checkpoint", "best_checkpoint"})}
    curve, loss_scopes = _loss_curve(files.get("curve"))
    metrics = _read_json(files["metrics"]) if marker_ready and tokens["metrics"] else {}
    raw_strategy = _mapping(metrics.get("test_metrics")) if metrics.get("fold_id") == fold else {}
    comparison = None
    if marker_ready and tokens["backtest"]:
        try:
            comparison = tx.compare(root, clock, marker, selected, include_days=include_days or require_days)
            if require_days:
                comparison = _full_daily_comparison(comparison)
        except (OSError, ImportError, ValueError, TypeError, KeyError, BadZipFile):
            # The original strategy metrics have their own publication boundary.
            # Never substitute the legacy comparator when the official TX input fails.
            pass
    report_contract = _mapping(_read_json(contract_path).get("tx_account_report")) if marker_ready else {}
    if report_contract.get("contract") == TX_CONTRACT and report_contract.get("plan_sha256") == tx.plan_sha(clock):
        if "report" in locations:
            locations["continuous_report"] = locations.pop("report")
    summary = {"fold": fold, "state": state, "loss_rows": len(curve[0]) if curve else 0,
               "best_val_loss": _number(metrics.get("best_val_loss")),
               "test_window": _window(marker, "test"), "reported_strategy": _metrics(raw_strategy) if raw_strategy else None,
               "scopes": comparison["scopes"] if comparison else None}
    # Keep retrying visible but unverified completed results. Ordinary polls reuse the stable records.
    return {"fold": fold, "revision": revision, "reusable": not done or comparison is not None,
            **({"days": comparison["days"]} if (include_days or require_days) and comparison else {}),
            "summary": summary, "record": {"revision": revision, "loss": curve,
                                            "test_curve_scopes": loss_scopes, "locations": locations,
                                            **({key: comparison[key] for key in ("nav", "log_nav", "first_year_returns")}
                                               if comparison else {})}}


def collect_experiments(repo, raw, known, known_days=None):
    """Send chart arrays only for folds whose verified source generation changed."""
    tx = ContinuousTxComparison(repo)
    result = {}
    runs = [(f"control-{clock}", clock, FULL / clock, _mapping(raw["controls"].get(clock)), "完整期間對照")
            for clock in CLOCKS]
    jobs = _mapping(_mapping(raw.get("queue")).get("jobs"))
    carried = set()
    closed_fits = set()
    forward_periods = {}
    for key, study in raw["order"]:
        clock, case = key.split("/")
        run = f"{clock}-{case}"
        location = scheduled_artifact_root(key, study, raw.get("queue"))
        progress = _mapping(raw["runs"].get(key))
        job = _mapping(jobs.get(key))
        if clock=="dual" and job.get("report_run"):
            from stockagent.live.training_forward_report import case_record, study_periods
            study_root=(repo/location).parents[1]
            if study_root not in forward_periods:
                forward_periods[study_root]=study_periods(study_root,job["report_request_sha256"],job.get("state")=="complete")
            result[run]=case_record(repo,location,job,CASE_LABELS[case],key,forward_periods[study_root],_mapping(known.get(run)))
            continue
        if (job.get("state") == "complete" and job.get("artifact_state") == "previous_observer_only"
                and not progress.get("progress")):
            carried.add(run)
        name = CASE_LABELS[case]
        if clock == "cash0900":
            run = RATE_CASH.get(key, ADAPTIVE_CASH_DETAIL)
            name = "現股當沖 · " + name
            clock = "0900"
        if study == "walk_forward_append" and job.get("closed_fit") is True:
            closed_fits.add(run)
            name += "（至 2026-09-24，追加期間回測待驗收）"
        runs.append((run, clock, location, progress, name))
    recovery = {}
    for key, item in _mapping(raw.get("recovery")).items():
        if key not in RECOVERY_CASES:
            continue
        clock, case = key.split("/")
        run = f"recovery-{clock}-{case}"
        recovery[run] = item["state"]
        progress = _mapping(item.get("raw"))
        if item["state"] == "complete" and not progress.get("progress"):
            carried.add(run)
        runs.append((run, clock, FOLD14_RECOVERY / key, progress, CASE_LABELS[case] + "（第 14 折重跑）"))
    known_days = known_days or {}
    pending = []
    for run, _, _, raw_progress, _ in runs:
        progress = _mapping(raw_progress.get("progress"))
        completed = _mapping(progress.get("fold")).get("completed_ids")
        if isinstance(completed, list):
            pending.extend((run, fold) for fold in completed if type(fold) is int and fold in experiment_folds(run)
                           and str(fold) not in known_days.get(run, ()))
    selected_days = set(sorted(pending, key=lambda item: (
        str(item[1]) in _mapping(known.get(item[0])),
        item[0] not in {"0845-adaptive", "0900-adaptive"},
        item[0] not in recovery, -item[1]))[:4])
    tx_sources = {clock: tx.identity(clock) for clock in CLOCKS}
    for run, clock, location, progress, name in runs:
        if run in carried:
            result[run] = {"retained_completion": True, "location": str(location)}
            continue
        root = repo / location
        selected = WALK_FORWARD_APPEND_FOLDS[:-1] if run in closed_fits else experiment_folds(run)
        saved = _mapping(known.get(run))
        manifest = tx.manifest(root)
        # Dual-clock forward studies may have no local fold artifacts yet.
        tx_token = tx_sources[clock] if selected else None
        if run == ADAPTIVE_CASH_DETAIL or run in RATE_CASH.values():
            plan = repo / CASH_TX_PLAN
            tx_token = (CASH_TX_SHA, ADAPTIVE_CASH_PACKET_SHA, _file_token(plan),
                        _file_token(plan.parent / "deployment/tx_one_contract_replay.json"))
            if run in RATE_CASH.values():
                tx_token += (_file_token(root / "rate-proof.json"),)
        result[run] = {"name": name, "clock": f"{clock[:2]}:{clock[2:]}", "location": str(location),
                       "dataset": dataset_version(manifest), "manifest_sha": tx.manifest_digests[root],
                       "started_at": _timestamp(manifest.get("started_at")),
                       "reports": _published_reports(repo, root, clock, tx) if len(selected) > 1 else [],
                       "folds": [_fold_record(repo, root, clock, fold, selected, progress.get("progress"),
                                              saved.get(str(fold)), tx, tx_token, (run, fold) in selected_days,
                                              recovery_state=recovery.get(run))
                                 for fold in selected]}
        if run in recovery:
            result[run]["recovery_state"] = recovery[run]
    return result


def _retained_tx_benchmark(root, index, entry, fold, summary):
    """Read a verified control benchmark for the same clock, fold and test window."""
    clock = entry.get("clock")
    window = _mapping(summary.get("test_window"))
    if clock not in ("08:45", "09:00") or not window:
        return None
    control_id = f"control-{clock.replace(':', '')}"
    control = _mapping(_mapping(index.get("runs")).get(control_id))
    source_data, control_data = (_mapping(item.get("dataset")) for item in (entry, control))
    if (control.get("clock") != clock
            or any(not source_data.get(key) or source_data[key] != control_data.get(key) for key in ("from", "to", "dates"))):
        return None
    reference = next((row for row in control.get("folds", ()) if row["fold"] == fold), None)
    if not reference:
        return None
    proof = reference["summary"]
    if proof["state"] != "complete" or proof.get("test_window") != window:
        return None
    fields = ("start", "end", "rows", "tx")
    scopes = {name: {key: scope[key] for key in fields}
              for name, scope in _mapping(proof.get("scopes")).items()
              if name in ("first_year", "full") and all(key in _mapping(scope) for key in fields)}
    if not scopes:
        return None
    path = record_file(root, control_id, fold)
    identity = _file_token(path)
    if not identity or reference.get("local_identity") != list(identity):
        return None
    data = _read_json(path, limit=MAX_RECORD_BYTES)
    if data.get("revision") != reference["revision"] or _file_token(path) != identity:
        return None
    curves = {}
    for key in ("nav", "log_nav"):
        series = data.get(key)
        if (not isinstance(series, list) or len(series) != 3
                or not all(isinstance(series[i], list) for i in (0, 2))
                or not series[0] or len(series[0]) != len(series[2])):
            return None
        curves[key] = [series[0], series[2]]
    return {"run": control_id, "revision": reference["revision"], "scopes": scopes, **curves}


def _published_daily_projection(root, run, row):
    months = row.get("day_months", [])
    return (bool(months) and row.get("day_projection_version") == PROJECTION_VERSION
            and all(_file_token(day_file(root, run, row["fold"], month)) for month in months))


def read_training_experiment(run, fold=None, *, root=None, include_locations=False, include_in_progress=True, index=None):
    root = detail_root() if root is None else root
    index = read_index(root) if index is None else index
    entry = _mapping(_mapping(index.get("runs")).get(run))
    selected = published_folds(run, entry)
    if not selected or (fold is not None and fold not in selected):
        raise ValueError("unknown training experiment or fold")
    feed = snapshot_freshness(index)
    view = None
    if entry:
        complete = [item for item in entry["folds"] if item["summary"]["state"] == "complete"]
        running = [item for item in entry["folds"] if item["summary"]["state"] == "running"]
        failed = [item for item in entry["folds"] if item["summary"]["state"] == "failed"]
        available = entry["folds"] if include_in_progress else complete
        default = (running or complete or failed) if include_in_progress else complete
        current = next((item for item in available if item["fold"] == fold), None) if fold is not None else (
            default[-1] if default else None)
        fold = current["fold"] if current else None
        folds = [item for item in available if item is current or item["summary"]["state"] != "pending"]
        data = _read_json(record_file(root, run, fold), limit=MAX_RECORD_BYTES) if current else {}
        synced = not current or bool(data and data.get("revision") == current["revision"])
        summaries = [dict(item["summary"]) for item in folds]
        if current and current["summary"]["state"] == "running":
            from stockagent.live.training_live import read_training_live_loss

            active = read_training_live_loss(run=run, fold=fold,
                                             experiment=training_experiment_key(entry["location"], entry.get("started_at")))
            row = next(item for item in summaries if item["fold"] == fold)
            if active and active["loss"]:
                data = {**data, **{key: active[key] for key in ("revision", "loss", "test_curve_scopes")}}
                synced = True
                row["loss_rows"] = len(data["loss"][0])
                feed.update(feed_state=active["feed_state"], observed_at=active["observed_at"])
            if not active or active["feed_state"] != "fresh":
                row["state"] = "incomplete"
        view = {"name": entry["name"], "clock": entry["clock"], "folds": summaries, "completed_folds": len(complete),
                "selected_fold": fold, "record_ready": synced, "revision": data.get("revision") if synced else None,
                "dataset": entry.get("dataset"), "planned_folds": len(entry["folds"]),
                "year_review": entry.get("year_review"), "benchmark": "大台一口無限轉倉", "continuous_tx": True,
                **{key: data.get(key) if synced else None for key in ("loss", "test_curve_scopes", "nav", "log_nav")}}
        if entry.get("recovery_state") and current and current["summary"]["state"] == "complete":
            if not _published_daily_projection(root, run, current):
                view.update(nav=None, log_nav=None, record_ready=False)
        elif current and synced and current["summary"]["state"] == "complete" and not view["nav"]:
            reference = _retained_tx_benchmark(root, index, entry, fold, current["summary"])
            if reference is not None:
                view["benchmark_fallback"] = reference
            recovery_run = "recovery-" + run
            recovery = _mapping(_mapping(index.get("runs")).get(recovery_run))
            if state := recovery.get("recovery_state"):
                rows = recovery.get("folds", ())
                chart_ready = bool(rows and rows[0]["summary"].get("scopes")
                                   and _published_daily_projection(root, recovery_run, rows[0]))
                view["curve_recovery"] = {"run": recovery_run, "state": state, "chart_ready": chart_ready}
        if include_locations:
            view["locations"] = {"run": entry["location"], "reports": entry["reports"],
                                 "fold": data.get("locations", {}) if synced else {}}
    return {"contract": CONTRACT, **feed, "view": view}
