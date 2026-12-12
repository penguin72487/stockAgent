#!/usr/bin/env python3
"""Repair missing macro plan membership and enqueue tails in the SAME manifest.

This is a planner, not a second downloader. Existing OpenBB workers, provider
quotas, retries and atomic Parquet writer execute every queued task. Superseded
plans retain their evidence; verified task IDs can be reattached without a
network call. Current-revision tails are labelled followups, never edits to the
pinned initial archive end date.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
from datetime import UTC, date, datetime, timedelta
import json
from pathlib import Path

import pyarrow.parquet as pq

from downloader.artifact_io import atomic_write_json
from downloader.download_openbb_archive import Manifest, PlannerContext, _load_openbb, _plan_endpoint, make_task, load_country_codes
from downloader.openbb_eia_history import ENDPOINT as ENERGY_ENDPOINT, ROUTES as ENERGY_ROUTES
from downloader.openbb_fred_deltas import release_work

PROVIDERS = frozenset({"eia", "imf", "oecd", "uncomtrade"})


def footer_evidence(path: Path, expected_rows: int) -> dict:
    try:
        file = pq.ParquetFile(path)
        if file.metadata.num_rows != expected_rows or expected_rows <= 0:
            return {"valid": False, "reason": "row_count_mismatch"}
        first, last = [], []
        for name in ["date", "period", "timestamp", "time", "time_period"]:
            index = file.schema_arrow.get_field_index(name)
            if index < 0:
                continue
            for i in range(file.metadata.num_row_groups):
                stats = file.metadata.row_group(i).column(index).statistics
                if stats and stats.has_min_max:
                    first.append(str(stats.min))
                    last.append(str(stats.max))
            if first:
                break
        return {"valid": True, "rows": expected_rows, "first_observation": min(first, default=None),
                "last_observation": max(last, default=None), "validation": "footer_and_row_count; not full content or PIT audit"}
    except Exception as exc:
        return {"valid": False, "reason": type(exc).__name__}


def tail_kwargs(kwargs: dict, end: str) -> dict | None:
    if not kwargs.get("end_date") or not kwargs.get("start_date"):
        return None  # discovery/snapshot routes retain their own ownership
    previous_end = date.fromisoformat(str(kwargs["end_date"])[:10])
    if previous_end >= date.fromisoformat(end):
        return None
    frequency = ('monthly' if kwargs.get('category') == 'retail_prices' else
                 str(kwargs.get("frequency", "daily")).lower())
    overlap = (previous_end - timedelta(days=31)).isoformat()
    if frequency in {"annual", "year", "yearly"}:
        overlap = f"{previous_end.year - 2}-01-01"
    elif frequency in {"quarter", "quarterly", "month", "monthly"}:
        overlap = f"{previous_end.year - 1}-01-01"
    return {**kwargs, "start_date": max(str(kwargs["start_date"]), overlap),
            "end_date": end}


def build_work(manifest: Manifest, context: PlannerContext, *, end: str, cursors: dict | None = None) -> tuple[list, list, list]:
    cursors = cursors if cursors is not None else {}
    restore, tails, report = [], [], []
    commands = {**context.commands, ENERGY_ENDPOINT: ["eia"]}
    for raw_endpoint, providers in sorted(commands.items()):
        if not set(providers) & PROVIDERS and raw_endpoint.lstrip(".") != "economy.export_destinations":
            continue
        endpoint = raw_endpoint.lstrip(".")
        if endpoint == ENERGY_ENDPOINT:
            tasks = [make_task(context, endpoint, name, {"dataset": name, "start_date": "1900-01-01", "end_date": context.end_date}, ("eia",))
                     for name in ENERGY_ROUTES]
        else:
            tasks, decision = _plan_endpoint(context, raw_endpoint, providers)
            if decision.decision != "included":
                report.append({"endpoint": endpoint, "state": decision.decision, "reason": decision.reason})
                continue
        for task in tasks:
            if endpoint == "economy.gdp.forecast":
                # New source/precision contract gets new immutable task IDs.
                # Preserve the old SDK's edition/truncated-positive-only shards
                # as evidence instead of silently overwriting their meaning.
                task = make_task(context, endpoint, task.scope_key + "/adapter=latest_signed_raw_v1", task.kwargs, task.providers)
            if endpoint == 'commodity.petroleum_status_report' and '/adapter=official_eia_dnav_prices_v1' in task.scope_key:
                successor=make_task(context,endpoint,task.scope_key+'/transport_retry=v1',task.kwargs,task.providers)
                # A repaired source becomes this dataset's incremental base.
                # Never revive its retained failed predecessor on every timer.
                if manifest.connection.execute('SELECT 1 FROM tasks WHERE task_id=?',(successor.task_id,)).fetchone():
                    task=successor
                # The old archive's 2000 boundary is a local planning choice,
                # not the start of the official workbook. Fetch its older
                # prefix once without requesting the accepted base again.
                first = date.fromisoformat(task.kwargs['start_date'])
                if first > date(1900, 1, 1):
                    prefix_scope = (f"category={task.kwargs['category']}/table={task.kwargs.get('table', 'all')}"
                                    f'/adapter=official_eia_dnav_prices_v1/history-prefix-before={first}')
                    prefix = make_task(context, endpoint, prefix_scope, {
                        **task.kwargs, 'start_date':'1900-01-01',
                        'end_date':(first-timedelta(days=1)).isoformat()}, task.providers)
                    prefix_row = manifest.connection.execute(
                        'SELECT active,status FROM tasks WHERE task_id=?', (prefix.task_id,)).fetchone()
                    if prefix_row is None or not prefix_row['active']:
                        restore.append(prefix)
                    report.append({'endpoint':endpoint,'scope':prefix_scope,'task_id':prefix.task_id,
                                   'status':prefix_row['status'] if prefix_row else 'missing_from_manifest',
                                   'history_scope':'official_workbook_prefix_without_base_overlap'})
            row = manifest.connection.execute("SELECT active,status,rows,output_path,selected_provider FROM tasks WHERE task_id=?", (task.task_id,)).fetchone()
            evidence = footer_evidence(Path(row["output_path"]), int(row["rows"])) if row and row["status"] == "success" else {}
            entry = {"endpoint": endpoint, "scope": task.scope_key, "task_id": task.task_id,
                     "providers": task.providers, "active": bool(row["active"]) if row else False,
                     "status": row["status"] if row else "missing_from_manifest", "stored": evidence}
            if endpoint == "economy.export_destinations":
                entry["history_scope"] = "Latest available annual export destinations; UN Comtrade fallback preview is not global trade history"
            if not row or not row["active"]:
                if row and row["status"] == "success" and not evidence.get("valid"):
                    entry["repair_state"] = "invalid_source_requires_archive_repair"
                else:
                    restore.append(task)
            boundary = task.kwargs
            cursor = cursors.get(task.task_id, {})
            if cursor.get("task_id"):
                tail_row = manifest.connection.execute("SELECT active,status,rows,output_path,scope_key,error FROM tasks WHERE task_id=?",
                                                       (cursor["task_id"],)).fetchone()
                if tail_row and tail_row["status"] == "success" and footer_evidence(Path(tail_row["output_path"]), int(tail_row["rows"]))["valid"]:
                    boundary = cursor["kwargs"]
                elif tail_row and tail_row["status"] == "empty":
                    # The canonical worker accepted an authoritative empty
                    # window. Advance the checked boundary (not data-through),
                    # retaining overlap so later publications are still fetched.
                    boundary = cursor["kwargs"]
                elif (tail_row and tail_row['status'] == 'failed' and endpoint == 'commodity.petroleum_status_report'
                      and 'Excel file format cannot be determined' in str(tail_row['error'])
                      and task.providers == ('eia',)):
                    from downloader.openbb_eia_petroleum import LEGACY_CONTRACT, LEGACY_MEMBERS
                    if cursor['kwargs'].get('category') in LEGACY_MEMBERS and '/adapter=' not in tail_row['scope_key']:
                        replacement = make_task(context, endpoint, tail_row['scope_key']+'/adapter='+LEGACY_CONTRACT,
                                                cursor['kwargs'], task.providers)
                        restore.append(replacement)
                        entry.update(supersedes_failed_task=cursor['task_id'], incremental_state='official_workbook_repair')
                        cursor.update(task_id=replacement.task_id)
                    else:
                        entry['incremental_state'] = 'existing_followup_failed'
                    report.append(entry)
                    continue
                elif (tail_row and tail_row["status"] == "failed"
                      and tail_kwargs(task.kwargs, cursor["kwargs"]["end_date"]) != cursor["kwargs"]):
                    # One bounded repair of the old daily-window assumption.
                    # Keep the failure receipt, replace only this exact task
                    # with a frequency-aware query, never reset all failures.
                    entry["supersedes_failed_task"] = cursor["task_id"]
                elif tail_row:
                    # Pending/error followup is owned by the existing worker.
                    # A fresh timer date must not clone the unresolved work.
                    entry["incremental_state"] = "existing_followup_" + str(tail_row["status"])
                    report.append(entry)
                    continue
            updated = tail_kwargs(boundary, end)
            if updated and evidence.get("valid"):
                # Fixed daily task identity. Repeated timer invocations cannot
                # create duplicate requests for the same endpoint/scope/day.
                scope = task.scope_key + f"/incremental={end}"
                if endpoint == 'commodity.petroleum_status_report':
                    from downloader.openbb_eia_petroleum import LEGACY_CONTRACT, LEGACY_MEMBERS
                    if updated.get('category') in LEGACY_MEMBERS:
                        scope += '/adapter=' + LEGACY_CONTRACT
                tail = make_task(context, endpoint, scope, updated, task.providers)
                tails.append(tail)
                cursors[task.task_id] = {"task_id": tail.task_id, "kwargs": updated}
            report.append(entry)
    # Older incremental cycles can still reference the SDK's retired OECD
    # dataflow version even after the base scope was upgraded. Repair only
    # failed 404 queries, with new immutable task identities for raw/signed
    # values. Never reset successful shards or subscription/other errors.
    token = manifest.meta_value('active_plan_token')
    if token:
        from downloader.openbb_eia_petroleum import TABLES as EIA_PRICE_TABLES, CONTRACT as EIA_PRICE_CONTRACT
        for row in manifest.connection.execute(
                "SELECT task_id,scope_key,kwargs_json,providers_json,error FROM tasks WHERE active=1 "
                "AND plan_token=? AND status='failed' AND endpoint='commodity.petroleum_status_report'", (token,)):
            kwargs = json.loads(row['kwargs_json'])
            if kwargs.get('category') not in EIA_PRICE_TABLES or json.loads(row['providers_json']) != ['eia']:
                continue
            scope = row['scope_key']
            if '/adapter=' in scope:
                if (EIA_PRICE_CONTRACT not in scope or '/transport_retry=' in scope
                        or 'EIA official history workbook unavailable' not in str(row['error'])):
                    continue
                repaired = make_task(context,'commodity.petroleum_status_report',
                    scope+'/transport_retry=v1',kwargs,('eia',))
                restore.append(repaired)
                report.append({'endpoint':repaired.endpoint,'task_id':repaired.task_id,
                    'scope':repaired.scope_key,'supersedes_failed_task':row['task_id'],
                    'state':'EIA_public_workbook_transient_transport_repair','reason':'bounded_native_transient_retries'})
                continue
            repaired = make_task(context, 'commodity.petroleum_status_report',
                scope + '/adapter=' + EIA_PRICE_CONTRACT, kwargs, ('eia',))
            restore.append(repaired)
            report.append({'endpoint': repaired.endpoint, 'task_id': repaired.task_id,
                'scope': repaired.scope_key, 'supersedes_failed_task': row['task_id'],
                'state': 'failed_legacy_EIA_price_contract_repair', 'reason': EIA_PRICE_CONTRACT})
        failed = manifest.connection.execute(
            "SELECT task_id,scope_key,kwargs_json,providers_json,error FROM tasks "
            "WHERE active=1 AND plan_token=? AND status='failed' AND endpoint='economy.gdp.forecast'",
            (token,)).fetchall()
        for row in failed:
            if ('/adapter=latest_signed_raw_v1' in row['scope_key'] or '404' not in str(row['error'])
                    or json.loads(row['providers_json']) != ['oecd']):
                continue
            repaired = make_task(context, 'economy.gdp.forecast',
                row['scope_key'] + '/adapter=latest_signed_raw_v1', json.loads(row['kwargs_json']), ('oecd',))
            restore.append(repaired)
            report.append({'endpoint': repaired.endpoint, 'task_id': repaired.task_id,
                'scope': repaired.scope_key, 'supersedes_failed_task': row['task_id'],
                'state': 'failed_legacy_incremental_contract_repair',
                'reason': 'retired_OECD_SDK_dataflow_version; new_raw_signed_adapter_identity'})
    return restore, tails, report


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("data_openBB"))
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--apply", action="store_true")
    parser.add_argument('--fred-only', action='store_true', help='Queue only incremental FRED release work in the active archive')
    parser.add_argument("--end-date", default=date.today().isoformat())
    args = parser.parse_args(argv)
    root = args.output_dir
    lock = (root / "_state/public_priority.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        print(json.dumps({'state': 'deferred', 'reason': 'priority_planner_busy',
                          'plan_written': False, 'network_requests': 0}))
        return 75
    pinned_end = (root / "_state/archive_end_date.txt").read_text().strip()
    _, schemas, commands = _load_openbb(args.env_file)
    context = PlannerContext(schemas, commands, root, "2000-01-01", pinned_end,
                             [], [], [], [], load_country_codes(), None, set(), (), None, show_progress=False)
    # The collector owns schema installation. A telemetry or enqueue pass on
    # its live database must not claim the writer for bootstrap migrations.
    manifest = Manifest(root / "_state/openbb_archive.sqlite3", open_existing=True)
    try:
        token = manifest.meta_value("active_plan_token")
        if not token:
            raise RuntimeError("No canonical active plan; refusing a second archive")
        cursor_path = root / "_state/public_priority_cursors.json"
        cursors = json.loads(cursor_path.read_text()) if cursor_path.is_file() else {}
        restore, tails, entries = ([], [], []) if args.fred_only else build_work(
            manifest, context, end=args.end_date, cursors=cursors)
        if 'economy.fred_search' in commands or '.economy.fred_search' in commands:
            try:
                fred, fred_summary = release_work(manifest, context, token, end=args.end_date,
                                                   cursors=cursors, make_task=make_task)
            except (OSError, ValueError) as error:
                fred, fred_summary = [], {'endpoint': 'economy.fred_series', 'state': 'frontier_not_ready',
                                           'reason': type(error).__name__}
            tails.extend(fred)
            entries.append(fred_summary)
        if args.apply:
            # No reconcile/deactivate operation, no status reset and no new
            # worker: preserve the running archive and existing good shards.
            if manifest.meta_value("active_plan_token") != token:
                raise RuntimeError("Archive plan changed during repair; retry without modifying the new plan")
            queued = restore + tails
            for offset in range(0, len(queued), 256):
                manifest.connection.execute("BEGIN IMMEDIATE")
                if manifest.meta_value("active_plan_token") != token:
                    raise RuntimeError("Archive plan changed while queuing incremental work")
                manifest.upsert_tasks(queued[offset:offset+256], plan_token=token, task_source="followup")
            for entry in entries:
                if entry.get("supersedes_failed_task"):
                    manifest.connection.execute("UPDATE tasks SET active=0 WHERE task_id=? AND status='failed' AND plan_token=?",
                                                (entry["supersedes_failed_task"], token))
            manifest.connection.commit()
            for entry in entries:
                proof = entry.get('completed_wave_query_readback')
                if proof:
                    day = date.fromisoformat(entry['checked_through']).isoformat()
                    tag = hashlib.sha256((token + '\0' + proof['view_signature']).encode()).hexdigest()[:24]
                    receipt = root / '_state' / 'fred_completed_waves' / f'{day}-{tag}.json'
                    if not receipt.exists():
                        atomic_write_json(receipt, {'contract':'openbb_fred_completed_wave_v1',
                            'plan_token':token, 'checked_through':day, 'catalog_pages':entry['catalog_page_status'],
                            'observations':entry['observation_status'], 'query_readback':proof}, durable=True)
            atomic_write_json(cursor_path, cursors)
            if restore or tails:
                # A sleeping archive must not wait for an unrelated FMP quota
                # reset before accepting new EIA/IMF/OECD work. Atomic signal
                # after the committed upsert; the worker polls only its stat.
                atomic_write_json(root / "_state/public_priority_queue_event.json",
                                  {"plan_token": token, "updated_at_utc": datetime.now(UTC).isoformat(),
                                   "tasks": len(restore) + len(tails)})
        payload = {"updated_at_utc": datetime.now(UTC).isoformat(), "mode": "applied" if args.apply else "plan",
                   "active_plan_token": token, "pinned_initial_end": pinned_end, "incremental_end": args.end_date,
                   "restored_or_missing_tasks": len(restore), "incremental_tasks": len(tails),
                   "network_requests": 0, "history_complete": False, "datasets": entries}
        plan_name = 'fred_incremental_plan.json' if args.fred_only else 'public_priority_plan.json'
        # Both planners observe the same queue. Keep a bounded rate history so
        # an archive round transition cannot dominate the whole-wave forecast.
        previous = []
        for name in ('fred_incremental_plan.json', 'public_priority_plan.json'):
            try:
                other = json.loads((root / '_state' / name).read_bytes())
                if other.get('active_plan_token') == token:
                    previous.extend((other['updated_at_utc'], item) for item in other['datasets']
                                    if isinstance(item, dict) and item.get('mode') == 'fred_release_incremental_v1')
            except (OSError, KeyError, TypeError, ValueError):
                continue
        for entry in entries:
            samples = [(stamp, item) for stamp, item in previous if entry.get('mode') == 'fred_release_incremental_v1'
                       and entry.get('checked_through') == item.get('checked_through')]
            if samples:
                stamp, prior = max(samples, key=lambda sample: sample[0])
                counts = prior.get('observation_status') or {}
                entry['previous_observation_sample'] = {'at_utc': stamp,
                    'resolved': sum(counts.get(key, {}).get('tasks', 0) for key in ('success', 'empty'))}
                history = []
                for sample_stamp, item in samples:
                    previous_counts = item.get('observation_status') or {}
                    history.extend(item.get('observation_samples') or [])
                    history.extend([item.get('previous_observation_sample') or {}, {
                        'at_utc':sample_stamp, 'resolved':sum(previous_counts.get(key, {}).get('tasks', 0)
                                                            for key in ('success','empty'))}])
                by_quarter_hour = {}
                for point in sorted((p for p in history if isinstance(p,dict)), key=lambda p: str(p.get('at_utc',''))):
                    try:
                        observed = datetime.fromisoformat(point['at_utc'])
                        age = datetime.fromisoformat(payload['updated_at_utc']) - observed
                    except (KeyError, TypeError, ValueError):
                        continue
                    if type(point.get('resolved')) is int and 0 <= age.total_seconds() <= 8 * 3600:
                        by_quarter_hour.setdefault(int(observed.timestamp())//900, point)
                entry['observation_samples'] = list(by_quarter_hour.values())
        atomic_write_json(root / '_state' / plan_name, payload)
        print(json.dumps({k:v for k,v in payload.items() if k != "datasets"}))
    finally:
        manifest.connection.close()
        lock.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
