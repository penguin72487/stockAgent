"""Resolve a training run and its folds across live and historical projections."""

from __future__ import annotations

from stockagent.live import training_history as history, training_live as live, training_monitor_detail as detail
from stockagent.live.training_monitor import EXPERIMENT_KEY, _mapping, _read_json, snapshot_freshness, training_experiment_key


def _run_key(record):
    return training_experiment_key(record.get("logical", record.get("location")), record.get("started_at"))


def _live_jobs(path):
    return [(node, job) for node in live._snapshot(path, None) for job in node["jobs"] if isinstance(job, dict)]


def _archive_records(root, experiment, requested):
    if requested:
        yield requested
    if not experiment:
        return
    matches = []
    for row in history.history_index(root).get("by_experiment", {}).get(experiment, ()):
        run = row.get("id", "")
        if run == requested.get("id"):
            continue
        record = history.read_history_record(root, run)
        if _run_key(record) == experiment:
            matches.append(record)
    yield from sorted(matches, key=lambda item: (len(item["folds"]), item.get("observed_at") or ""), reverse=True)


def _observed_rows(path, experiment, current):
    saved = _read_json(live.observed_experiment_file(path, experiment), limit=1024**2) if experiment else {}
    last = _mapping(saved.get("last")) if saved.get("experiment") == experiment else {}
    retained = {}
    for observed in _mapping(saved.get("folds") if last else None).values():
        job = _mapping(observed.get("job"))
        fold = _mapping(job.get("fold")).get("id")
        if job.get("experiment") == experiment and type(fold) is int and 0 <= fold <= 999:
            retained[fold] = ({"node": observed["node"], "state": "archived", "observed_at": observed["observed_at"]},
                              job, live.observed_fold_file(path, experiment, fold))
    if current:
        node, job = current
        last = {"node": node["node"], "observed_at": node["observed_at"], "job": job}
        if (fold := _mapping(job.get("fold")).get("id")) is not None:
            prior = retained.get(fold)
            if prior and not job.get("curve_revision"):
                retained[fold] = (node, {**job, "curve_revision": prior[1].get("curve_revision")}, prior[2])
            else:
                retained[fold] = (node, job, None)
    return last, retained


def _live_summary(fold, node, job):
    state = job["state"]
    if state != "failed" and (node["state"] != "fresh" or state in {"complete", "pending"}):
        state = "incomplete"
    return {"fold": fold, "state": state, "loss_rows": 0}


def read_experiment(run=None, fold=None, *, node=None, job_id=None, include_locations=False,
                    history_root=None, detail_root=None, live_path=None):
    """Return one selected fold, with navigation to every admitted fold of the run."""
    history_root = history.HISTORY_ROOT if history_root is None else history_root
    detail_root = detail.detail_root() if detail_root is None else detail_root
    live_path = live.SNAPSHOT_PATH if live_path is None else live_path
    jobs = _live_jobs(live_path)
    index = detail.read_index(detail_root)
    entries = _mapping(index.get("runs"))
    if run and EXPERIMENT_KEY.fullmatch(run):
        from stockagent.live.training_forward_report import read_case
        report = read_case(index, detail_root, run, fold, include_locations)
        if report is not None:
            return report
    requested = {}
    legacy = None
    current = None
    experiment = None
    if node is not None:
        matching = [(owner, job) for owner, job in jobs if owner["node"] == node and job.get("id") == job_id]
        current = matching[0] if len(matching) == 1 else None
        alias = _read_json(live.observed_job_file(live_path, node, job_id))
        experiment = (current[1].get("experiment") if current else None) or alias.get("experiment")
    elif EXPERIMENT_KEY.fullmatch(run):
        experiment = run
    elif history.RUN_KEY.fullmatch(run):
        requested = history.read_history_record(history_root, run)
        if not requested:
            return None
        experiment = _run_key(requested)
    else:
        legacy = run
        entry = _mapping(entries.get(legacy))
        allowed = detail.published_folds(legacy, entry)
        if not allowed or (fold is not None and fold not in allowed):
            raise ValueError("unknown training experiment or fold")
        experiment = _run_key(entry)

    if experiment and EXPERIMENT_KEY.fullmatch(experiment):
        if not current:
            matching = [(owner, job) for owner, job in jobs if job.get("experiment") == experiment]
            current = matching[0] if len(matching) == 1 else None
        if not legacy:
            matching = [key for key, entry in entries.items() if detail.LEGACY_RUN_KEY.fullmatch(key) and _run_key(entry) == experiment]
            legacy = matching[0] if len(matching) == 1 else None
    else:
        experiment = None

    observed, live_rows = _observed_rows(live_path, experiment, current)
    if not (observed or experiment or legacy or requested):
        return None
    rows = {}
    for record in _archive_records(history_root, experiment, requested):
        for row in record["folds"]:
            if row["summary"]["state"] == "complete":
                rows.setdefault(row["fold"], ("archive", record, row["summary"]))
    entry = _mapping(entries.get(legacy))
    for row in entry.get("folds", []):
        number = row["fold"]
        summary = row["summary"]
        if (summary["state"] == "complete" and summary.get("scopes")) or (
                number not in rows and (summary["state"] != "pending" or number == fold)):
            rows[number] = ("legacy", legacy, summary)
    for number, live_row in live_rows.items():
        if number not in rows or rows[number][2]["state"] != "complete":
            rows[number] = ("live", live_row, _live_summary(number, *live_row[:2]))
    if not rows and not (entry or observed):
        return detail.read_training_experiment(legacy, fold, root=detail_root, index=index,
                                               include_locations=include_locations) if legacy else None

    job = _mapping(observed.get("job"))
    active_fold = _mapping(job.get("fold")).get("id") if current else None
    done = [number for number in rows if rows[number][2]["state"] == "complete"]
    if fold not in rows:
        selected = active_fold if active_fold in rows else max(done or rows, default=None)
    else:
        selected = fold
    source, proof, summary = rows.get(selected, (None, None, None))
    result = None
    backtest_run = None
    if source == "archive":
        backtest_run = proof["id"]
        result = history.read_history_experiment(backtest_run, selected, root=history_root, live_root=detail_root,
                                                 record=proof, include_locations=include_locations)
    elif source == "legacy":
        backtest_run = legacy if summary["state"] == "complete" else None
        result = detail.read_training_experiment(legacy, selected, root=detail_root, index=index,
                                                 include_locations=include_locations)
    elif source == "live":
        host, active_job, retained_curve = proof
        payload = live.project_job_loss(live_path, host, active_job, observed_path=retained_curve)
        loss = payload["loss"]
        view = {name: payload[name] for name in ("revision", "loss", "test_curve_scopes")}
        view["record_ready"] = bool(loss)
        summary = {**summary, "loss_rows": len(loss[0]) if loss else 0}
        result = {"contract": detail.CONTRACT, "feed_state": payload["feed_state"], "observed_at": payload["observed_at"],
                  "refresh_seconds": live.REFRESH_SECONDS, "view": view}

    if result is None:
        result = {"contract": detail.CONTRACT, **snapshot_freshness(index), "view": {}}
    view = dict(result.get("view") or {})
    native = next((row for row in view.get("folds", []) if row["fold"] == selected), None)
    summaries = [native or summary if number == selected else rows[number][2] for number in sorted(rows)]
    planned = _mapping(job.get("fold")).get("total") or len(entry.get("folds", []))
    view.update(name=entry.get("name") or view.get("name") or job.get("name") or requested.get("name"),
                clock=entry.get("clock") or view.get("clock"), folds=summaries, selected_fold=selected,
                completed_folds=len(done), planned_folds=max(planned, len(rows)) if planned else view.get("planned_folds"),
                dataset=view.get("dataset") or entry.get("dataset") or job.get("dataset"), node=observed.get("node"),
                live_epoch=_mapping(job.get("epoch")).get("current") if current and selected == active_fold else None,
                unavailable_fold=fold if fold is not None and fold != selected else None, backtest_run=backtest_run)
    return {**result, "run": experiment or run, "view": view}
