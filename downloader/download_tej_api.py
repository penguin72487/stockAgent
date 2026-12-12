"""Canonical trial-API CLI; licensed rows remain under data_tej, never public."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
import hashlib
import json
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_json, sha256_file
from downloader.dataset_lock import exclusive_dataset_lock
from downloader.tej_api import TejAPIError, TejTrialAPI, connect
from downloader.tej_api_catalog import collect_catalog, publish_catalog, write_csv


def inventory(api: TejTrialAPI, output: Path, *, refresh: bool = False) -> dict:
    account = api.authenticate()
    path = output / "catalog.json"
    catalog = json.loads(path.read_text()) if path.exists() and not refresh else collect_catalog(
        entitled_table_ids=tuple(account["tables"]))
    if set(t["tableId"] for t in catalog["tables"]) != set(account["tables"]):
        raise TejAPIError("catalog_and_current_entitlements_differ")
    catalog.update(account_entitlements_verified=True, licensed_data_requested=True,
                   account_scope_verified_at_utc=api.now().isoformat())
    scopes = []
    for table in catalog["tables"]:
        identifier = table["tableId"]
        metadata_path = api.root / "metadata" / (identifier.split("/")[1] + ".json")
        meta = json.loads(metadata_path.read_text()) if metadata_path.exists() and not refresh else api.metadata(identifier)
        has_date = "mdate" in meta.get("filters", [])
        pages = [api.page(identifier, {"opts.sort": "mdate." + order} if has_date else {}, wanted_rows=1)
                 for order in (("asc", "desc") if has_date else ("asc",))]
        first, last = pages[0]["first_date"], pages[-1]["last_date"]
        state = "verified_nonempty" if all(page["rows"] for page in pages) else "verified_empty_query"
        table.update(actual_first=first, actual_last=last, access_state=state)
        if identifier in {"TRAIL/TAAPRRENT", "TRAIL/TAAPRTRAN", "TRAIL/TALANDTR"}:
            table["frequency"] = "event"
        grant = account["tables"][identifier]
        scopes.append({"table_id": identifier, "name": str(table["cName"]).strip(),
                       "access_state": state, "permission_start_year": grant.get("dataStartYear"),
                       "permission_end_year": grant.get("dataEndYear"),
                       "first_observed": first, "last_observed": last,
                       "primary_keys_declared": json.dumps(meta.get("primaryKey", [])),
                       "native_fields": len(meta.get("columns", [])),
                       "frequency": table["frequency"], "rows_estimate_catalog": table["rowCount"],
                       "history_complete": False, "last_verified_utc": api.now().isoformat()})
        print(json.dumps({"table_id": identifier, "access_state": state, "first": first,
                          "last": last, "licensed_rows_observed": sum(p["rows"] for p in pages)}, ensure_ascii=False), flush=True)
    report = publish_catalog(catalog, output)
    write_csv(output / "account_table_scopes.csv", scopes)
    atomic_write_json(api.root / "scope_inventory.json", {"observed_at_utc": api.now().isoformat(), "tables": scopes})
    report.update(entitled_tables=len(account["tables"]), verified_nonempty=sum(
        s["access_state"] == "verified_nonempty" for s in scopes), licensed_rows_observed_this_inventory=sum(
        2 if s["first_observed"] else 1 for s in scopes if s["access_state"] == "verified_nonempty"))
    atomic_write_json(output / "summary.json", report)
    return report


def _task_id(table: str, params: dict) -> str:
    return hashlib.sha256(json.dumps([table, params], sort_keys=True).encode()).hexdigest()[:32]


def seed_queue(api: TejTrialAPI, catalog: dict) -> dict:
    # Every authorized table gets work, including empty catalogue estimates.
    # Date partitions reduce pagination-cap risk without excluding entities.
    inserted = 0
    from downloader.tej_value_priority import installed_priority
    with closing(connect(api.root)) as con, con:
        for table in catalog["tables"]:
            identifier = table["tableId"]
            if table["access_state"] not in {"verified_nonempty", "verified_empty_query"}:
                raise TejAPIError("actual_table_scope_probe_required")
            first, last = table.get("actual_first"), table.get("actual_last")
            count = int(table.get("rowCount") or 0)
            params_list = [{}]
            if first and last and table["frequency"] != "current_snapshot" and count > 10_000:
                lower, upper = date.fromisoformat(first[:10]), date.fromisoformat(last[:10])
                span = (upper - lower).days + 1
                width = max(1, min(31, 25_000 * span // max(1, count)))
                params_list = []
                while lower <= upper:
                    if table["frequency"].startswith("quarterly") or table["frequency"] == "monthly":
                        jump = 3 if table["frequency"].startswith("quarterly") else 1
                        month_index = lower.year * 12 + lower.month - 1 + jump
                        next_month = date(month_index // 12, month_index % 12 + 1, 1)
                        end = min(upper, next_month - timedelta(days=1))
                    else:
                        end = min(upper, lower + timedelta(days=width - 1))
                    params_list.append({"mdate.gte": lower.isoformat(), "mdate.lte": end.isoformat(),
                                        "opts.sort": "coid.asc"})
                    lower = end + timedelta(days=1)
                if identifier in {"TRAIL/TAIM1A", "TRAIL/TAIM1AQ"}:
                    # Quarter boundaries cluster long-form accounting rows;
                    # shorter day windows alone cannot reduce these bursts.
                    bounds = ["0", *(str(x) for x in range(10, 100))]
                    intervals = [{"coid.lt": bounds[0]},
                                 *({"coid.gte": lo, "coid.lt": hi} for lo, hi in zip(bounds, bounds[1:])),
                                 {"coid.gte": bounds[-1]}]
                    params_list = [{**params, **interval} for params in params_list for interval in intervals]
            priority = 0 if table["frequency"] in {"reference", "current_snapshot"} else 1 if count <= 50_000 else 2
            priority = installed_priority(con, identifier, priority)
            for params in params_list:
                inserted += con.execute("INSERT OR IGNORE INTO tasks(id,table_id,params_json,priority,state) VALUES(?,?,?,?,'pending')",
                    (_task_id(identifier, params), identifier, json.dumps(params, sort_keys=True), priority)).rowcount
    return {"tasks_inserted": inserted, "all_entitled_tables_queued": len(catalog["tables"])}


def requeue_rejected_pages_once(api: TejTrialAPI, task_ids: list[str]) -> dict:
    """Recheck exact, confirmed HTTP-400 cursor requests once through the owner.

    A rejected response is not an unknown submission or a successful page.
    Preserve its request, cursor, previous pages, row count and priority. If
    the same cursor is rejected again it returns to blocked; its new private
    HTTP diagnostic can then identify the vendor's actual reason.
    Caller holds the canonical API lock; this function sends no requests.
    """
    import re
    if not task_ids or len(set(task_ids)) != len(task_ids) or any(
            not isinstance(item, str) or not re.fullmatch(r'[0-9a-f]{32}', item) for item in task_ids):
        raise ValueError('Distinct exact TEJ API task IDs required')
    checked = api.now().isoformat()
    queued, already = [], []
    with closing(connect(api.root)) as con, con:
        con.execute('''CREATE TABLE IF NOT EXISTS rejected_page_rechecks (
            task_id TEXT NOT NULL, request_id TEXT NOT NULL, table_id TEXT NOT NULL,
            queued_at_utc TEXT NOT NULL, original_intent_sha256 TEXT NOT NULL,
            PRIMARY KEY(task_id,request_id))''')
        for task_id in task_ids:
            task = con.execute('SELECT * FROM tasks WHERE id=?', (task_id,)).fetchone()
            if task is None:
                raise ValueError('Exact rejected task is missing')
            task = dict(task)
            req_id = task.get('active_request_id')
            if not isinstance(req_id, str) or not re.fullmatch(r'[0-9a-f]{32}', req_id):
                raise ValueError('Exact original rejected request required')
            if con.execute('SELECT 1 FROM rejected_page_rechecks WHERE task_id=? AND request_id=?',
                           (task_id, req_id)).fetchone():
                already.append(task_id)
                continue
            request = con.execute('SELECT account,state,actual_rows FROM requests WHERE id=?', (req_id,)).fetchone()
            intent_path = api.root / 'requests' / (req_id + '.intent.json')
            if (task['state'] != 'blocked' or task['error_code'] != 'query_rejected'
                    or not task.get('cursor') or task.get('query_rows', 0) <= 0
                    or request is None or request['account'] != api._account_id
                    or request['state'] != 'http_400' or request['actual_rows'] != 0
                    or con.execute('SELECT 1 FROM pages WHERE request_id=?', (req_id,)).fetchone()
                    or intent_path.is_symlink() or not intent_path.is_file() or intent_path.stat().st_size > 65536):
                raise ValueError('Only an exact captured HTTP-400 cursor rejection may be rechecked')
            raw = intent_path.read_bytes()
            intent = json.loads(raw)
            if intent.get('request_id') != req_id or intent.get('task_id') != task_id:
                raise ValueError('Original HTTP intent identity differs')
            con.execute('INSERT INTO rejected_page_rechecks VALUES(?,?,?,?,?)',
                        (task_id, req_id, task['table_id'], checked, hashlib.sha256(raw).hexdigest()))
            changed = con.execute("UPDATE tasks SET state='retry',error_code='query_rejected_probe_requeued', "
                                  "next_attempt_utc=? WHERE id=? AND state='blocked' AND active_request_id=?",
                                  (checked, task_id, req_id)).rowcount
            if changed != 1:
                raise ValueError('Original rejection changed during requeue')
            queued.append(task_id)
    return {'queued': queued, 'already_queued': already, 'provider_requests_sent': 0,
            'original_request_and_pages_preserved': True}


def _partition_at_cap(con, task: dict, receipt: dict, api: TejTrialAPI) -> str:
    # A capped query is not complete. Partition into explicit disjoint filters;
    # never reset an opaque cursor to evade the per-query limit.
    params = json.loads(task["params_json"])
    low, high = params.get("mdate.gte"), params.get("mdate.lte")
    if low and high and low < high:
        middle = date.fromisoformat(low) + (date.fromisoformat(high) - date.fromisoformat(low)) // 2
        parts = [{**params, "mdate.lte": middle.isoformat()},
                 {**params, "mdate.gte": (middle + timedelta(days=1)).isoformat()}]
    else:
        # Use a returned actual code as the lexicographic boundary. Both
        # halves cover the parent entity interval; no current-stock list can
        # silently drop delisted entities. A single huge entity stays visible.
        import pyarrow.parquet as pq
        if not receipt.get("parquet_path"):
            return "requires_entity_partition"
        frame = pq.read_table(api.root / receipt["parquet_path"], columns=["coid"])
        codes = sorted({value for value in frame.column(0).to_pylist() if isinstance(value, str)})
        if len(codes) < 2:
            return "requires_entity_partition"
        boundary = codes[len(codes) // 2]
        parts = [{**params, "coid.lt": boundary}, {**params, "coid.gte": boundary}]
    for part in parts:
        from downloader.tej_incremental import partition_child
        child_id = partition_child(con, task['id'], task['table_id'], part, _task_id(task['table_id'], part))
        con.execute("INSERT OR IGNORE INTO tasks(id,table_id,params_json,priority,state) VALUES(?,?,?,?,'pending')",
                    (child_id, task["table_id"], json.dumps(part, sort_keys=True), task["priority"]))
        from downloader.provider_priority import inherit
        inherit(con, task['id'], [child_id])
    return "superseded_disjoint_partition"


def repartition_expired_cursor(api: TejTrialAPI, task_id: str) -> dict:
    """Replace one proven expired-cursor scope with complete disjoint children.

    Original pages and the rejected cursor stay immutable evidence. Children
    repeat their full scope because this provider did not declare a unique
    native key for these tables; a partial page cannot prove a safe resume key.
    """
    import re
    import pyarrow.parquet as pq
    if not isinstance(task_id,str) or not re.fullmatch(r'[0-9a-f]{32}',task_id):
        raise ValueError('Exact TEJ task ID required')
    with closing(connect(api.root)) as con, con:
        row=con.execute('SELECT * FROM tasks WHERE id=?',(task_id,)).fetchone()
        if row is None:
            raise ValueError('Exact cursor task missing')
        task=dict(row);rid=task.get('active_request_id')
        request=con.execute('SELECT account,state,actual_rows FROM requests WHERE id=?',(rid,)).fetchone()
        if (task['state']!='blocked' or task['error_code']!='query_rejected' or not task.get('cursor')
                or task.get('query_rows',0)<=0 or request is None or request['account']!=api._account_id
                or request['state']!='http_400' or request['actual_rows']!=0
                or not isinstance(rid,str) or not re.fullmatch(r'[0-9a-f]{32}',rid)):
            raise ValueError('Exact blocked HTTP-400 cursor task required')
        diag=api.root/'diagnostics'/(rid+'.http-error.json');intent=api.root/'requests'/(rid+'.intent.json')
        if any(p.is_symlink() or not p.is_file() or p.stat().st_size>65536 for p in (diag,intent)):
            raise ValueError('Exact bounded source rejection and request required')
        diagnostic=json.loads(diag.read_bytes()); prepared=json.loads(intent.read_bytes())
        try:
            source_error=json.loads(diagnostic.get('body_preview') or '')['error']
        except (ValueError,KeyError,TypeError):
            raise ValueError('Source cursor-expiry reason unavailable') from None
        from downloader.tej_api_catalog import BASE
        from downloader.http_transport import sanitized_url
        params=json.loads(task['params_json']);expected={**params,'opts.cursor_id':task['cursor']}
        if (diagnostic.get('request_id')!=rid or diagnostic.get('task_id')!=task_id
                or diagnostic.get('http_status')!=400 or source_error!={
                    'code':'PARM01','message':'Cursor Id不存在(opts.cursor_id)。'}
                or prepared.get('request_id')!=rid or prepared.get('task_id')!=task_id
                or prepared.get('endpoint')!=sanitized_url(BASE+'/api/datatables/'+task['table_id']+'.json')
                or prepared.get('params')!=expected):
            raise ValueError('Exact source cursor-expiry proof differs')
        page=con.execute('SELECT * FROM pages WHERE task_id=? ORDER BY rowid DESC LIMIT 1',(task_id,)).fetchone()
        if page is None:
            raise ValueError('Original cursor page not retained')
        receipt_path=api.root/page['receipt_path']
        if (not receipt_path.resolve().is_relative_to(api.root) or receipt_path.is_symlink()
                or not receipt_path.is_file() or receipt_path.stat().st_size>4*1024**2):
            raise ValueError('Original cursor receipt unavailable')
        receipt=json.loads(receipt_path.read_bytes())
        if (receipt.get('request_id')!=page['request_id'] or receipt.get('task_id')!=task_id
                or receipt.get('table_id')!=task['table_id'] or receipt.get('rows')!=page['rows']
                or receipt.get('raw_path')!=page['raw_path'] or receipt.get('parquet_path')!=page['parquet_path']
                or receipt.get('next_cursor')!=task['cursor'] or not receipt.get('parquet_path')):
            raise ValueError('Original page does not bind the rejected cursor')
        for name in ('raw','parquet'):
            path=api.root/receipt.get(name+'_path','')
            if (not path.resolve().is_relative_to(api.root) or path.is_symlink() or not path.is_file()
                    or sha256_file(path)!=receipt.get(name+'_sha256')):
                raise ValueError('Original cursor page checksum differs')
        metadata_path=api.root/'metadata'/(task['table_id'].split('/')[1]+'.json')
        if metadata_path.is_symlink() or not metadata_path.is_file() or metadata_path.stat().st_size>4*1024**2:
            raise ValueError('Source filter metadata unavailable')
        metadata=json.loads(metadata_path.read_bytes());filters=metadata.get('filters',[])
        lower,upper=params.get('mdate.gte'),params.get('mdate.lte')
        parts=None
        if isinstance(lower,str) and isinstance(upper,str) and 'mdate' in filters:
            try:
                lo,hi=date.fromisoformat(lower),date.fromisoformat(upper)
                if params.get('mdate.lt'):
                    hi=min(hi,date.fromisoformat(params['mdate.lt'])-timedelta(days=1))
            except (ValueError,TypeError):
                raise ValueError('Original date bounds cannot be repartitioned') from None
            if lo<hi:
                boundary=(lo+(hi-lo)//2+timedelta(days=1)).isoformat()
                # Keep the parent's <= upper bound on BOTH children, and use
                # < / >= at midnight so intraday timestamps are never lost.
                parts=[{**params,'mdate.lt':boundary},{**params,'mdate.gte':boundary}]
        if parts is None:
            lo,hi=params.get('coid.gte'),params.get('coid.lt')
            if not isinstance(lo,str) or not isinstance(hi,str) or lo>=hi or 'coid' not in filters:
                raise ValueError('Cannot prove a disjoint bounded entity partition')
            frame=pq.read_table(api.root/receipt['parquet_path'],columns=['coid'])
            values=frame.column(0).to_pylist()
            if any(not isinstance(v,str) or not lo<=v<hi for v in values):
                raise ValueError('Source entity values differ from original bounds')
            codes=sorted(set(values))
            if len(codes)<2:
                raise ValueError('One entity requires a finer verified source key')
            boundary=codes[len(codes)//2]
            if not lo<boundary<hi:
                raise ValueError('Entity split is outside original bounds')
            parts=[{**params,'coid.lt':boundary},{**params,'coid.gte':boundary}]
        from downloader.tej_incremental import partition_child
        from downloader.provider_priority import inherit
        children=[]
        for part in parts:
            child=partition_child(con,task_id,task['table_id'],part,_task_id(task['table_id'],part))
            con.execute("INSERT OR IGNORE INTO tasks(id,table_id,params_json,priority,state) VALUES(?,?,?,?,'pending')",
                        (child,task['table_id'],json.dumps(part,sort_keys=True),task['priority']))
            inherit(con,task_id,[child]);children.append(child)
        con.execute('''CREATE TABLE IF NOT EXISTS expired_cursor_repartitions (
            task_id TEXT NOT NULL,request_id TEXT NOT NULL,created_at_utc TEXT NOT NULL,
            diagnostic_sha256 TEXT NOT NULL,original_receipt_sha256 TEXT NOT NULL,
            child_ids_json TEXT NOT NULL,PRIMARY KEY(task_id,request_id))''')
        con.execute('INSERT INTO expired_cursor_repartitions VALUES(?,?,?,?,?,?)',
                    (task_id,rid,api.now().isoformat(),sha256_file(diag),sha256_file(receipt_path),json.dumps(children)))
        changed=con.execute("UPDATE tasks SET state='superseded_disjoint_partition',error_code='cursor_expired_repartitioned',"
                            "next_attempt_utc=NULL WHERE id=? AND state='blocked' AND active_request_id=?",
                            (task_id,rid)).rowcount
        if changed!=1:
            raise ValueError('Cursor task changed before disjoint partition')
    return {'state':'superseded_disjoint_partition','task_id':task_id,'child_ids':children,
            'original_pages_preserved':True,'provider_requests_sent':0,
            'full_child_scope_refetch_required':True}


def refresh_exhausted_row_quota(api: TejTrialAPI, budget: dict, now: datetime) -> tuple[dict, bool]:
    """Recheck uncertain quota; a verified full daily counter waits for rollover.

    The account-info request reserves zero data rows and still uses the same
    account call ledger. A fresh server counter is necessary, but is not by
    itself sufficient to bypass unknown local request reservations.
    """
    if budget['rows_remaining'] or not budget['calls_remaining']:
        return budget,False
    with closing(connect(api.root)) as con:
        account = api._account(con)
    try:
        stamp = datetime.fromisoformat(account['observed_at_utc']) if account else None
        local_day = now.astimezone(ZoneInfo('Asia/Taipei')).date()
        snapshot = budget.get('official_usage_snapshot') or {}
        stat_ms = snapshot.get('lastStatTime')
        stat = datetime.fromtimestamp(stat_ms / 1000, UTC) if type(stat_ms) is int and stat_ms > 0 else None
        if (stamp is not None and stamp.tzinfo is not None and stamp <= now
                and stamp.astimezone(ZoneInfo('Asia/Taipei')).date() == local_day
                and stat is not None and stat <= now and stat.astimezone(ZoneInfo('Asia/Taipei')).date() == local_day
                and type(snapshot.get('todayRows')) is int
                and snapshot['todayRows'] >= budget['quota']['rows_per_day']):
            return budget, False
        due = (stamp is None or stamp.tzinfo is None or (now-stamp).total_seconds() >= 900
               or now.astimezone(ZoneInfo('Asia/Taipei')).date()
               != stamp.astimezone(ZoneInfo('Asia/Taipei')).date())
    except (ValueError, TypeError, KeyError, OSError, OverflowError):
        due = True
    if not due:
        return budget,False
    api.authenticate()
    with closing(connect(api.root)) as con:
        return api.budget(con,api.now()),True


def run_queue(api: TejTrialAPI, *, max_pages: int = 500, incremental_config: dict | None = None) -> dict:
    # Received source pages must still be recovered locally without quota.
    # Global inventory/ranking is useful only when this owner can acquire new
    # pages; never pay that cost before a quota/cooldown/auth short circuit.
    api.recover_saved_pages()
    from downloader.tej_incremental import seed_api
    seed_api(api, incremental_config)
    with closing(connect(api.root)) as con:
        before = api.budget(con, api.now())
        cooldown = api.cooldown_until(con)
    if cooldown and cooldown > api.now():
        result = {**status(api), "pages_received_this_run": 0, "reason": "provider_cooldown",
                  "next_attempt_utc": cooldown.isoformat()}
        atomic_write_json(api.root / "worker_status.json", result)
        return result
    refreshed_account = False
    if not before['rows_remaining'] and before['calls_remaining']:
        try:
            before,refreshed_account = refresh_exhausted_row_quota(api, before, api.now())
        except TejAPIError as exc:
            result = {**status(api), 'pages_received_this_run':0, 'reason':str(exc)}
            atomic_write_json(api.root/'worker_status.json', result)
            return result
    if not before["rows_remaining"] or not before["calls_remaining"]:
        result = {**status(api), "pages_received_this_run": 0, "reason": "waiting_quota"}
        atomic_write_json(api.root / "worker_status.json", result)
        return result
    try:
        if not refreshed_account:
            api.authenticate()
    except TejAPIError as exc:
        result = {**status(api), "pages_received_this_run": 0, "reason": str(exc)}
        atomic_write_json(api.root / "worker_status.json", result)
        return result
    # The Smart Wizard owner refreshes both installed priority tables in its
    # nonblocking local background. Reuse the last committed ordering here:
    # scanning all providers while holding the API lock stalls paid quota use.
    attempted = 0
    scoped_rejections: dict[str,int] = {}
    consecutive_scoped_rejections = 0
    expired_cursor_repartitions = 0
    reason = "bounded_batch_finished"
    for _ in range(max_pages):
        now = api.now()
        with closing(connect(api.root)) as con:
            # Stored source receipts from an interrupted local commit can be
            # adopted locally; do not repeat a successful provider response.
            for row in con.execute("SELECT * FROM tasks WHERE state='running' OR "
                    "(state='blocked' AND error_code IN ('local_materialization_failed',"
                    "'received_response_requires_local_recovery','pagination_cursor_did_not_advance'))").fetchall():
                page = con.execute("SELECT * FROM pages WHERE request_id=?", (row["active_request_id"],)).fetchone()
                if page:
                    receipt = json.loads((api.root / page["receipt_path"]).read_text())
                    _advance(con, dict(row), receipt, api)
                    con.commit()
                else:
                    received = con.execute("SELECT state FROM requests WHERE id=?", (row["active_request_id"],)).fetchone()
                    if received and received[0] == 'received':
                        con.execute("UPDATE tasks SET state='blocked',error_code='received_response_requires_local_recovery' WHERE id=?", (row["id"],))
                    elif row["state"] == 'running':
                        con.execute("UPDATE tasks SET state='pending' WHERE id=?", (row["id"],))
                    con.commit()
            budget = api.budget(con, now)
            task = con.execute("SELECT * FROM tasks WHERE state IN ('pending','retry') AND "
                "(next_attempt_utc IS NULL OR next_attempt_utc<=?) AND "
                "(cursor IS NULL OR COALESCE(page_size,10000)<=?) ORDER BY priority,table_id,id LIMIT 1",
                (now.isoformat(), budget["rows_remaining"])).fetchone()
            from downloader.provider_priority import queued_candidate
            requested = queued_candidate(con, now.isoformat(), provider='tej_api',
                where="tasks.state IN ('pending','retry') AND (next_attempt_utc IS NULL OR next_attempt_utc<=?) "
                      "AND (cursor IS NULL OR COALESCE(page_size,10000)<=?)",
                args=(now.isoformat(), budget['rows_remaining']))
            from downloader.tej_incremental import PRIORITY as incremental_priority
            if requested is not None and (task is None or task['priority'] > incremental_priority):
                task = requested
            if not task:
                reason = "queue_idle_or_waiting_retry"; break
            task = dict(task)
            if not budget["rows_remaining"] or not budget["calls_remaining"]:
                reason = "waiting_quota"; break
            con.execute("UPDATE tasks SET state='running' WHERE id=?", (task["id"],)); con.commit()
        params = json.loads(task["params_json"])
        if task["cursor"]:
            params["opts.cursor_id"] = task["cursor"]
        try:
            receipt = api.page(task["table_id"], params,
                wanted_rows=min(task['page_size'] or 10_000, 50_000 - task["query_rows"]), task_id=task["id"])
            with closing(connect(api.root)) as con, con:
                _advance(con, task, receipt, api)
            attempted += 1
            consecutive_scoped_rejections = 0
        except (TejAPIError, OSError, ValueError, ArithmeticError) as exc:
            code = str(exc) if isinstance(exc, TejAPIError) else "local_materialization_failed"
            retryable = code in {"transient_provider_error", "unknown_transport_outcome", "waiting_quota", "provider_cooldown"}
            with closing(connect(api.root)) as con, con:
                retry_at = now + timedelta(minutes=10 if code not in {"waiting_quota", "provider_cooldown"} else 60)
                cooldown = api.cooldown_until(con)
                if cooldown and cooldown > now and (code in {"waiting_quota", "provider_cooldown"} or cooldown > retry_at):
                    retry_at = cooldown
                con.execute("UPDATE tasks SET state=?,error_code=?,next_attempt_utc=? WHERE id=?",
                    ("retry" if retryable else "blocked", code, retry_at.isoformat(), task["id"]))
            if code in {'query_rejected','table_or_endpoint_missing'}:
                # This exact scope is blocked and its source diagnostic is
                # retained. Keep serving other work, but stop a repeated
                # rejection pattern instead of burning the entire call quota.
                scoped_rejections[code] = scoped_rejections.get(code,0)+1
                if code == 'query_rejected':
                    try:
                        repartition_expired_cursor(api,task['id'])
                    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error):
                        pass  # Unverified scopes stay blocked with their evidence.
                    else:
                        expired_cursor_repartitions += 1
                        consecutive_scoped_rejections = 0
                        continue
                consecutive_scoped_rejections += 1
                if consecutive_scoped_rejections < 3:
                    continue
                reason = 'repeated_scope_rejections'
                break
            reason = code
            break
    result = status(api)
    result.update(pages_received_this_run=attempted, reason=reason,
                  scoped_rejections_this_run=scoped_rejections,
                  expired_cursor_repartitions_this_run=expired_cursor_repartitions,
                  priority_refresh_owner='smart_wizard_background_last_committed_order')
    atomic_write_json(api.root / "worker_status.json", result)
    return result


def _advance(con, task: dict, receipt: dict, api: TejTrialAPI) -> None:
    if not con.execute("INSERT OR IGNORE INTO applied_pages VALUES(?)", (receipt["request_id"],)).rowcount:
        return
    query_rows = task["query_rows"] + receipt["rows"]
    page_size = task.get('page_size') or receipt.get('page_bound', 10_000)
    state = "pending" if receipt["next_cursor"] else "complete"
    if query_rows >= 50_000 or receipt['next_cursor'] and query_rows + page_size > 50_000:
        state = _partition_at_cap(con, task, receipt, api)
    con.execute("UPDATE tasks SET state=?,cursor=?,query_rows=?,actual_rows=actual_rows+?,page_size=?,error_code=NULL,next_attempt_utc=NULL WHERE id=?",
        (state, receipt["next_cursor"], query_rows, receipt["rows"], page_size, task["id"]))


def status(api: TejTrialAPI) -> dict:
    with closing(connect(api.root)) as con:
        budget = api.budget(con, api.now())
        states = dict(con.execute("SELECT state,COUNT(*) FROM tasks GROUP BY state"))
        totals = con.execute("SELECT COUNT(*),COALESCE(SUM(rows),0) FROM pages").fetchone()
        priority = con.execute("SELECT value FROM meta WHERE key='acquisition_value_priority'").fetchone()
        from downloader.tej_incremental import summary
        incrementals = summary(con, api=True)
    return {"contract": "tej_trial_native_pages_v1", "observed_at_utc": api.now().isoformat(),
            "quota": budget, "task_states": states, "stored_pages": totals[0], "stored_rows": totals[1],
            "history_complete": False, "licensed_rows_public": False,
            "acquisition_priority": json.loads(priority[0]) if priority else None,
            "incremental": incrementals}


def publish_financial_reference_fields(api: TejTrialAPI, output: Path) -> dict:
    """Expose field definitions, not financial observations or account identity.

    The financial API uses acc_code/acc_value long rows. Counting just those
    schema columns hides its available accounting concepts. A complete source
    dictionary still does not prove that every concept has nonnull history.
    """
    import pyarrow.parquet as pq
    with closing(connect(api.root)) as con:
        pages = list(con.execute("SELECT p.parquet_path FROM pages p JOIN tasks t ON p.task_id=t.id "
            "WHERE t.table_id='TRAIL/TAIACC' AND t.state='complete' AND t.params_json='{}'"))
    if not pages:
        return {"account_dictionary_state": "waiting_complete_native_query", "provider_requests_sent": 0}
    definitions = {}
    for page in pages:
        for row in pq.read_table(api.root / page[0], columns=['id', 'code', 'cname', 'ename', 'unit']).to_pylist():
            identity = (row['id'], row['code'])
            if identity in definitions and definitions[identity] != row:
                raise TejAPIError('account_dictionary_conflicting_definitions')
            definitions[identity] = row
    rows = [{"financial_table": table, "dictionary_table": "TRAIL/TAIACC",
             "dictionary_id": row['id'], "acc_code": row['code'], "label_zh": row['cname'],
             "label_en": row['ename'], "source_unit_code": row['unit'],
             "reference_state": "source_dictionary_definition_not_value_history",
             "historical_nonnull_values_verified": False,
             "wizard_exclusion": "none_long_wide_key_unit_review_required"}
            for table in ('TRAIL/TAIM1A', 'TRAIL/TAIM1AQ')
            for identity, row in sorted(definitions.items()) if identity[0] == 'TAIM1A']
    if not rows:
        raise TejAPIError('account_dictionary_expected_family_missing')
    write_csv(output / 'financial_account_fields.csv', rows)
    return {"account_dictionary_state": "complete_native_query", "accounting_concepts": len(rows) // 2,
            "financial_series_definitions": len(rows), "provider_requests_sent": 0,
            "all_concept_histories_complete": False}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("inventory", "seed", "run", "status", "allocate", "reindex", "enable-allocation", "recover", "reference-fields", "recheck-rejected", "repartition-expired"))
    parser.add_argument("--root", type=Path, default=Path("data_tej/api_trial_v1"))
    parser.add_argument("--env", type=Path, default=Path(".env"))
    parser.add_argument("--output", type=Path, default=Path("artifacts/data_quality/tej_trial_api_inventory_2026-10-04"))
    parser.add_argument("--refresh", action="store_true")
    parser.add_argument("--max-pages", type=int, default=500)
    parser.add_argument('--task-id', action='append', default=[], help='Exact rejected task ID; repeat for each sample')
    args = parser.parse_args(argv)
    if (args.action in {'recheck-rejected','repartition-expired'}) != bool(args.task_id):
        parser.error('--task-id is required only for exact rejected-cursor actions')
    # The client constructor opens and can migrate the SQLite queue. Admit the
    # actual provider workspace before credentials, locks, or local writes.
    if args.action == 'status':
        # Status remains available during ordinary low-space conditions, but
        # its legacy client opens SQLite, so it must respect a pending handoff.
        from stockagent.data_sync.desync_snapshots import SnapshotError
        from stockagent.data_sync.provider_workspace import check_path
        try:
            check_path(args.root.absolute())
        except (OSError, ValueError, SnapshotError):
            print(json.dumps({'state': 'deferred', 'reason': 'provider_workspace_unavailable',
                              'retryable': True, 'provider_calls': 0}))
            return 75
    else:
        from scripts.check_acquisition_capacity import check_dispatch
        deferred = check_dispatch(args.root, report_admitted=False)
        if deferred:
            return deferred
    with exclusive_dataset_lock(args.root.resolve() / ".api.lock", provider="tej-api", timeout_seconds=5):
        api = TejTrialAPI.from_env(args.root, args.env)
        if args.action == "inventory":
            result = inventory(api, args.output, refresh=args.refresh)
        elif args.action == "seed":
            result = seed_queue(api, json.loads((args.output / "catalog.json").read_text()))
        elif args.action == "run":
            if not 1 <= args.max_pages <= 500:
                parser.error("max-pages must be 1..500")
            config_path = Path(__file__).resolve().parents[1] / 'configs/tej_history.json'
            incremental = json.loads(config_path.read_text()).get('incremental')
            result = run_queue(api, max_pages=args.max_pages, incremental_config=incremental)
        elif args.action == "allocate":
            from downloader.tej_api_ownership import write_allocation_plan
            result = write_allocation_plan(json.loads((args.output / "catalog.json").read_text()), args.root.parent, args.output)
        elif args.action == "reindex":
            from downloader.tej_api_ownership import reindex_price_receipts
            result = reindex_price_receipts(api.root)
        elif args.action == "enable-allocation":
            from downloader.tej_api_ownership import enable_exact_allocation
            result = enable_exact_allocation(args.root.parent)
        elif args.action == "recover":
            result = api.recover_saved_pages()
        elif args.action == "reference-fields":
            result = publish_financial_reference_fields(api, args.output)
        elif args.action == 'recheck-rejected':
            result = requeue_rejected_pages_once(api, args.task_id)
        elif args.action == 'repartition-expired':
            result = {'results':[repartition_expired_cursor(api,task_id) for task_id in args.task_id]}
        else:
            result = status(api)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
