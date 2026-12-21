"""Bounded verification/recovery inside the existing FinMind owner queues.

No network, quota bucket, or alternative scheduler. Call mutation only while
holding that lane's worker.lock; original receipts and queue rows are retained.
"""
from __future__ import annotations

from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import sqlite3

from downloader.artifact_io import atomic_write_json
from downloader.finmind_parent_recovery import _local_path, _transaction
from downloader.parquet_integrity import parquet_receipt_error


def inspect_completed(root: Path, task: dict) -> tuple[str | None, bytes | None]:
    path = _local_path(root, task.get("receipt_path"))
    if path is None:
        return "unsafe_or_missing_receipt_path", None
    raw = None
    try:
        raw = path.read_bytes()
        receipt = json.loads(raw)
        if not isinstance(receipt, dict) or any(
            receipt.get(key) != task[key] for key in ("dataset", "data_id", "partition", "rows")
        ) or receipt.get("status") != "complete":
            return "receipt_identity_or_rows_mismatch", raw
        error = parquet_receipt_error(root, receipt)
        if path.read_bytes() != raw:
            return "receipt_changed_during_check", raw
        return error, raw
    except (OSError, ValueError):
        return "unreadable_receipt", raw


def _cold_candidates(root, tasks):
    """Only original frozen paths. A changed local head is never a fallback."""
    candidates = {}
    for task in tasks:
        if task['dataset'] != 'USStockPriceMinute':
            continue
        relative = task.get('receipt_path')
        if not isinstance(relative, str) or not relative.startswith('receipts/USStockPriceMinute/'):
            continue
        path = _local_path(root, relative)
        if path is None or path.is_symlink():
            candidates[task['integrity_rowid']] = (None, task)
            continue
        try:
            path.lstat()
        except FileNotFoundError:
            candidates[task['integrity_rowid']] = (path, task)
        except OSError:
            candidates[task['integrity_rowid']] = (None, task)
    return candidates


# Cold evidence is separate from the request queue. The queue owner still
# controls all repair. No lost lock, index miss or I/O exception creates work.
from contextlib import contextmanager
import os
import zipfile
import zlib

_COLD_TABLE = 'finmind_integrity_cold_v1'
_COLD_ERRORS = (OSError, ValueError, RuntimeError, KeyError, TypeError, sqlite3.Error,
                EOFError, zipfile.BadZipFile, zlib.error)


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _ticket(task):
    return _digest([task[k] for k in ('dataset','data_id','partition','receipt_path','rows','state')])


def _names(root, candidates):
    names = {}
    for row, (path, task) in candidates.items():
        if path is None or not isinstance(task['data_id'], str) or not isinstance(task['partition'], str):
            continue
        bucket = hashlib.sha256(task['data_id'].encode()).hexdigest()[:12] if task['data_id'] else 'all'
        filename = task['partition'] + '.json'
        relative = 'receipts/USStockPriceMinute/' + bucket + '/' + filename
        if ('/' not in filename and task['receipt_path'] == relative
                and path.absolute() == root.absolute()/relative and path.resolve() == path.absolute()
                and not os.path.lexists(path)):
            names[row] = 'complement/' + relative
    return names


@contextmanager
def _index(root):
    """Fail immediately on publisher contention. No direct ZIP dependency here."""
    from stockagent.data_sync import finmind_history_reader as h, workspace_volume as v
    from stockagent.data_sync import provider_workspace
    from stockagent.data_sync.cold_primary import pin_read_batch
    if root.absolute() != provider_workspace.ROOT/'data_finmind/complement':
        raise ValueError('unregistered owner')
    c = v.configuration()
    v.check(c=c)
    cold = Path(c['cold_root'])/'.local-state/private-history'
    pin = h.reader_pin()
    generation = h._signature(pin)
    lock = cold/'.local-state/locks/publish-retention-global.lock'
    lock_id = h._signature(lock)
    with pin_read_batch(Path(c['cold_root'])), h.packed._try_publication_lock(lock, shared=True):
        fixed = h._receipt_versions.resolve(cold, pin, generation)
        doc = Path(c['mount_point'])/'migration'/h.STATE/(fixed.manifest_sha256+'.json')
        with h.open_index(cold, fixed, doc) as (db, binding):
            version = _digest([fixed.manifest_sha256, generation, binding, h._signature(doc.with_suffix('.sqlite'))])
            yield h, db, version, cold, fixed, doc
        if not fixed.current() or h._signature(pin) != generation or h._signature(lock) != lock_id:
            raise RuntimeError('reader authority changed')


def _workset(h, db, names):
    rows = h._indexed_files(db, tuple(dict.fromkeys(names.values())), missing_ok=True)
    return {r['path']: r for r in rows}


def _pack(entry):
    obj = entry['storage'].get('object_sha256')
    if (entry['storage']['kind'] not in ('pack', 'blob') or not isinstance(obj, str)
            or len(obj) != 64 or any(x not in '0123456789abcdef' for x in obj)):
        raise ValueError('not a single physical object')
    return obj


def _exists(connection):
    return bool(connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                                   (_COLD_TABLE,)).fetchone())


def _plan_cold(connection, root, tasks, repair):
    candidates = _cold_candidates(root, tasks)
    if not candidates:
        return {}
    decisions = {rid: ('identity_deferred', '', '', '') for rid in candidates}
    try:
        names = _names(root, candidates)
        if names:
            with _index(root) as (h, db, version, *_):
                indexed = _workset(h, db, names)
                for rid, name in names.items():
                    row = indexed.get(name)
                    if row is None:
                        decisions[rid] = ('receipt_absent_from_pin', version, '', name)
                    else:
                        decisions[rid] = ('receipt_pending', version, _pack(row), name)
    except _COLD_ERRORS as exc:
        decisions = dict.fromkeys(candidates, ('reader_deferred', '', '', type(exc).__name__))
    found = _exists(connection)
    previous = {}
    if found:
        for rid in decisions:
            old = connection.execute(
                'SELECT ticket,stage,version,object,detail FROM finmind_integrity_cold_v1 WHERE task_id=?',
                (rid,)).fetchone()
            if old:
                previous[rid] = tuple(old)
    changes = []
    for rid, (path, task) in candidates.items():
        old = previous.get(rid)
        ticket = _ticket(task)
        stage, version, obj, detail = decisions[rid]
        if path is not None and os.path.lexists(path):
            decisions[rid] = ('identity_deferred', '', '', 'head changed')
        elif (old and old[0] == ticket and old[2] == version and version
              and stage == 'receipt_pending' and old[1] in ('payload_pending','payload_absent_from_pin','verified')):
            decisions[rid] = old[1:]
        record = (ticket, *decisions[rid])
        if old != record:
            # An unavailable reader does not invalidate completed same-version evidence.
            if old and old[0] == ticket and old[2] and not decisions[rid][1]:
                continue
            changes.append((rid, *record))
    if changes and repair:
        # Only the original queue owner enters this section. No ZIP, provider
        # request, mount or file validation under a queue write transaction.
        with _transaction(connection):
            connection.execute("""CREATE TABLE IF NOT EXISTS finmind_integrity_cold_v1 (
                task_id INTEGER PRIMARY KEY, ticket TEXT NOT NULL, stage TEXT NOT NULL,
                version TEXT NOT NULL, object TEXT NOT NULL, detail TEXT NOT NULL)""")
            connection.execute("""CREATE INDEX IF NOT EXISTS idx_finmind_cold_object_v1
                ON finmind_integrity_cold_v1(stage,version,object)""")
            connection.executemany('INSERT OR REPLACE INTO finmind_integrity_cold_v1 VALUES (?,?,?,?,?,?)', changes)
    return {rid: row[0] for rid, row in decisions.items()}


def verify_cold_object(connection, root, *, stage, version, object_sha256):
    """Explicit owner-only cold turn. One object, one authority, no task writes."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if stage not in ('receipt_pending','payload_pending') or connection.in_transaction:
        raise ValueError('require a committed cold turn')
    cursor = connection.execute(
        "SELECT t.rowid AS integrity_rowid, t.*, e.ticket AS cold_ticket,e.detail AS cold_detail "
        "FROM finmind_integrity_cold_v1 e CROSS JOIN tasks t ON t.rowid=e.task_id "
        "WHERE e.stage=? AND e.version=? AND e.object=?", (stage,version,object_sha256))
    fields = [item[0] for item in cursor.description]
    tasks = [dict(zip(fields,row)) for row in cursor.fetchall()]
    tasks = [r for r in tasks if r['state']=='complete' and r['cold_ticket']==_ticket(r)]
    if not tasks:
        return {'checked':0,'updated':0,'reason':'no_current_tickets'}
    changes = []
    try:
        names = _names(root, _cold_candidates(root, tasks))
        if len(names) != len(tasks):
            raise ValueError('receipt still active or changed')
        with _index(root) as (h, db, active, cold, fixed, doc):
            if active != version:
                raise ValueError('fixed version changed')
            receipts = stage == 'receipt_pending'
            requests = names if receipts else {
                r['integrity_rowid']: json.loads(r['cold_detail'])['name'] for r in tasks}
            index = _workset(h, db, requests)
            if not all(_pack(index[n]) == object_sha256 for n in requests.values()):
                raise ValueError('object no longer matches proof')
            # The production reader separately verifies length, CRC, member
            # hash, fixed inventory and mount. No content survives this call.
            if receipts:
                paths = tuple(root / name.removeprefix('complement/') for name in requests.values())
                values = h.retained_receipts(root, paths)
                data = dict(zip(requests.values(), values, strict=True))
                refs = {}
                for task in tasks:
                    rid = task['integrity_rowid']
                    raw = data[requests[rid]]
                    receipt = json.loads(raw)
                    if (not isinstance(receipt,dict) or receipt.get('status')!='complete'
                            or any(receipt.get(k)!=task[k] for k in ('dataset','data_id','partition','rows'))):
                        raise ValueError('receipt identity mismatch')
                    digest = receipt['sha256']
                    if len(digest)!=64 or any(x not in '0123456789abcdef' for x in digest):
                        raise ValueError('invalid payload digest')
                    path = Path(names[rid])
                    payload = 'parquet/USStockPriceMinute/'+path.parent.name+'/'+task['partition']+'/'+digest+'.parquet'
                    if receipt.get('parquet_path') != payload:
                        raise ValueError('payload path mismatch')
                    refs[rid] = dict(name='complement/'+payload, size=receipt['parquet_size_bytes'],
                                     sha256=digest, receipt=hashlib.sha256(raw).hexdigest())
                ix = _workset(h,db,{rid:r['name'] for rid,r in refs.items()})
            else:
                data = h._read_indexed_bytes(cold, fixed, doc, tuple(dict.fromkeys(requests.values())))
            for task in tasks:
                rid = task['integrity_rowid']
                if receipts:
                    ref = refs[rid]
                    obj = ix.get(ref['name'])
                    if obj is None:
                        next_stage, next_object = 'payload_absent_from_pin',''
                    else:
                        if (obj['size'],obj['sha256']) != (ref['size'],ref['sha256']):
                            raise ValueError('payload metadata mismatch')
                        next_stage, next_object = 'payload_pending',_pack(obj)
                    detail = json.dumps(ref,sort_keys=True,separators=(',',':'))
                else:
                    ref = json.loads(task['cold_detail'])
                    raw = data[ref['name']]
                    if (len(raw)!=ref['size'] or hashlib.sha256(raw).hexdigest()!=ref['sha256']
                            or pq.ParquetFile(pa.BufferReader(raw)).metadata.num_rows!=task['rows']):
                        raise ValueError('payload content mismatch')
                    next_stage, next_object, detail = 'verified',object_sha256,task['cold_detail']
                changes.append((next_stage,next_object,detail,rid,task['cold_ticket'],stage,version,object_sha256))
        if len(_names(root,_cold_candidates(root,tasks))) != len(tasks):
            raise ValueError('receipt generation changed')
    except _COLD_ERRORS + (pa.ArrowException,) as exc:
        return {'checked':len(tasks),'updated':0,'deferred':type(exc).__name__}
    with _transaction(connection):
        updated = connection.executemany(
            'UPDATE finmind_integrity_cold_v1 SET stage=?,object=?,detail=? '
            'WHERE task_id=? AND ticket=? AND stage=? AND version=? AND object=?', changes).rowcount
    return {'checked':len(tasks),'updated':updated}


def audit_queue(connection: sqlite3.Connection, root: Path, *, after_rowid: int = 0,
                limit: int = 512, repair: bool = False,
                datasets: tuple[str, ...] = ()) -> dict:
    if limit < 1 or limit > 10000:
        raise ValueError("integrity batch limit must be 1..10000")
    query = "SELECT rowid AS integrity_rowid,* FROM tasks WHERE state='complete' AND rows>0 AND rowid>?"
    params: list = [after_rowid]
    if datasets:
        query += " AND dataset IN (" + ",".join("?" for _ in datasets) + ")"
        params.extend(datasets)
    query += " ORDER BY rowid LIMIT ?"
    cursor = connection.execute(query, (*params, limit))
    names = [field[0] for field in cursor.description]
    tasks = [dict(zip(names, row)) for row in cursor.fetchall()]
    failures = []
    cold = _plan_cold(connection, root, tasks, repair)
    unverified = []
    for task in tasks:
        archived = task['integrity_rowid'] in cold
        if archived:
            stage = cold[task['integrity_rowid']]
            if stage == 'verified':
                continue
            unverified.append([task['integrity_rowid'],stage])
            if stage in ('receipt_pending','payload_pending'):
                continue
            error, raw = stage, None
        else:
            error, raw = inspect_completed(root, task)
        if error is None:
            continue
        item = {key: task[key] for key in ("dataset", "data_id", "partition", "receipt_path")}
        item.update(error=error, requeued=False)
        # Concurrent changes are not proof of permanent corruption.
        if repair and not archived and "changed_during_check" not in error:
            with _transaction(connection):
                current = connection.execute(
                    "SELECT rowid AS integrity_rowid,* FROM tasks WHERE rowid=?",
                    (task["integrity_rowid"],),
                )
                found = current.fetchone()
                latest = dict(zip([field[0] for field in current.description], found)) if found else None
                checked_error, checked_raw = inspect_completed(root, task)
                if latest == task and checked_error == error and checked_raw == raw:
                    connection.execute("""CREATE TABLE IF NOT EXISTS local_integrity_audit (
                        id INTEGER PRIMARY KEY, observed_at_utc TEXT NOT NULL,
                        dataset TEXT NOT NULL,data_id TEXT NOT NULL,partition TEXT NOT NULL,
                        reason TEXT NOT NULL,prior_task_json TEXT NOT NULL,receipt_bytes BLOB,
                        receipt_sha256 TEXT)""")
                    record = connection.execute(
                        "INSERT INTO local_integrity_audit (observed_at_utc,dataset,data_id,partition,"
                        "reason,prior_task_json,receipt_bytes,receipt_sha256) VALUES (?,?,?,?,?,?,?,?)",
                        (datetime.now(UTC).isoformat(), task["dataset"], task["data_id"], task["partition"],
                         error, json.dumps(task, sort_keys=True), raw,
                         hashlib.sha256(raw).hexdigest() if raw is not None else None),
                    )
                    connection.execute(
                        "UPDATE tasks SET state='pending',next_attempt_at_utc=NULL,error_code=?,"
                        "priority=MIN(priority,1) WHERE rowid=?",
                        (f"local_integrity:{error}", task["integrity_rowid"]),
                    )
                    item.update(requeued=True, audit_id=record.lastrowid)
        failures.append(item)
    return {"schema_version": 1, "observed_at_utc": datetime.now(UTC).isoformat(),
            "checked": len(tasks), "failed": len(failures),
            "cold_verified": sum(v == "verified" for v in cold.values()),
            "cold_missing": sum(v.endswith("_absent_from_pin") for v in cold.values()),
            "cold_deferred": len(unverified),
            "cold_unverified": unverified,
            "cold_registry": _COLD_TABLE if cold else None,
            "requeued": sum(row["requeued"] for row in failures), "failures": failures,
            "last_rowid": tasks[-1]["integrity_rowid"] if tasks else after_rowid,
            "end_of_sweep": len(tasks) < limit,
            "proof_scope": ("local_or_fixed_verified_only_excludes_cold_unverified" if cold else
                            "current_receipt_bytes_rows_sha256_not_source_completeness_or_pit")}



def _cold_step(connection, root, previous):
    """One original-owner turn. No access to market APIs or task creation."""
    if connection.in_transaction or not _exists(connection):
        return None
    # Index seek after the previous physical object. A transient busy object
    # cannot monopolize subsequent turns. Wrap separately for each stage.
    previous = previous if isinstance(previous, dict) else {}
    raw = previous.get('cursor')
    cursors = raw.copy() if isinstance(raw, dict) else {}
    order = ('payload_pending','receipt_pending')
    if previous.get('stage') == 'payload_pending':
        order = order[::-1]
    for stage in order:
        cursor = cursors.get(stage)
        if not (type(cursor) is list and len(cursor) == 2 and
                all(type(k) is str and len(k) == 64 and set(k) <= set("0123456789abcdef") for k in cursor)):
            cursor = ['', '']
        sql = ("SELECT version,object FROM finmind_integrity_cold_v1 "
               "WHERE stage=? AND (version,object)>(?,?) ORDER BY version,object LIMIT 1")
        row = connection.execute(sql, (stage,*cursor)).fetchone()
        if not row and cursor != ['', '']:
            row = connection.execute(sql, (stage,'','')).fetchone()
        if row:
            version, obj = row
            cursors[stage] = [version,obj]
            info = verify_cold_object(connection, root, stage=stage,version=version,object_sha256=obj)
            return dict(stage=stage,cursor=cursors,**info)
    return None


def audit_completed_batch(connection: sqlite3.Connection, root: Path, *, limit: int = 512) -> dict:
    """Resume a rotating audit on each normal worker batch, without full rescans."""
    path = root / "integrity_status.json"
    try:
        previous = json.loads(path.read_text())
        cursor = int(previous.get("cursor", 0))
    except (OSError, ValueError, TypeError, AttributeError):
        previous, cursor = {}, 0
    result = audit_queue(connection, root, after_rowid=cursor, limit=limit, repair=True)
    result.update(cursor=0 if result["end_of_sweep"] else result["last_rowid"],
                  completed_sweeps=int(previous.get("completed_sweeps", 0)) + int(result["end_of_sweep"]),
                  total_requeued=int(previous.get("total_requeued", 0)) + result["requeued"])
    if root.absolute() == Path('/root/stockAgent/data_finmind/complement'):
        previous_step = previous.get('cold_turn')
        try:
            step = _cold_step(connection, root, previous_step)
        except _COLD_ERRORS as exc:
            step = dict(deferred=type(exc).__name__,updated=0)
        if step is not None:
            result["cold_turn"] = step
        elif previous_step and connection.in_transaction:
            result["cold_turn"] = dict(previous_step, deferred="queue_transaction", updated=0)
    atomic_write_json(path, result)
    return result
