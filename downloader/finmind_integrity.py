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
from contextlib import closing, contextmanager
from concurrent.futures import ThreadPoolExecutor
import subprocess
import sys
import threading
import time
import os
import zipfile
import zlib

_OWNER_ROOT = Path('/root/stockAgent/data_finmind/complement')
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
    if stage not in ('receipt_pending','payload_pending') or connection.in_transaction:
        raise ValueError('require a committed cold turn')
    cursor = connection.execute(
        "SELECT t.rowid AS integrity_rowid, t.*, e.ticket AS cold_ticket,e.detail AS cold_detail "
        "FROM finmind_integrity_cold_v1 e CROSS JOIN tasks t ON t.rowid=e.task_id "
        "WHERE e.stage=? AND e.version=? AND e.object=?", (stage,version,object_sha256))
    fields = [item[0] for item in cursor.description]
    tasks = [dict(zip(fields,row)) for row in cursor.fetchall()]
    info, changes = _prepare_cold(root, tasks, stage, version, object_sha256)
    info['updated'] = _accept_cold(connection, changes)
    return info


def _prepare_cold(root, tasks, stage, version, object_sha256, *, stamp=None, stop=None):
    # Only this side does cold file I/O. It cannot mutate the owner database.
    import pyarrow as pa
    import pyarrow.parquet as pq
    tasks = [r for r in tasks if r['state']=='complete' and r['cold_ticket']==_ticket(r)]
    if not tasks:
        return {'checked':0,'updated':0,'reason':'no_current_tickets'}, []
    changes = []
    try:
        names = _names(root, _cold_candidates(root, tasks))
        if len(names) != len(tasks):
            raise ValueError('receipt still active or changed')
        with _index(root) as (h, db, active, cold, fixed, doc):
            if active != version:
                raise ValueError('fixed version changed')
            if stop is not None and stop.is_set():
                raise RuntimeError('audit owner closing')
            if stamp is not None:
                current = tuple((str(p), h._signature(p)) for p in (
                    fixed.pin, fixed.manifest_path, doc, doc.with_suffix('.sqlite')))
                if stamp and current != stamp[0]:
                    raise RuntimeError('audit authority changed')
                if not stamp:
                    stamp.append(current)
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
                changes.append((next_stage,next_object,detail,rid,task['cold_ticket'],stage,version,
                                object_sha256,task['cold_detail'],rid,task['dataset'],task['data_id'],
                                task['partition'],task['receipt_path'],task['rows']))
        if len(_names(root,_cold_candidates(root,tasks))) != len(tasks):
            raise ValueError('receipt generation changed')
    except _COLD_ERRORS + (pa.ArrowException,) as exc:
        return {'checked':len(tasks),'updated':0,'deferred':type(exc).__name__}, []
    return {'checked':len(tasks),'updated':0}, changes


def _accept_cold(connection, changes):
    if not changes:
        return 0
    if connection.in_transaction:
        raise ValueError('cannot adopt inside an open queue transaction')
    with _transaction(connection):
        updated = connection.executemany(
            'UPDATE finmind_integrity_cold_v1 SET stage=?,object=?,detail=? '
            'WHERE task_id=? AND ticket=? AND stage=? AND version=? AND object=? AND detail=? '
            "AND EXISTS (SELECT 1 FROM tasks t WHERE t.rowid=? AND t.state='complete' "
            'AND t.dataset=? AND t.data_id=? AND t.partition=? AND t.receipt_path=? AND t.rows=?)',
            changes).rowcount
    return updated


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



def _pending_window(db, stage, cursor, offset, limit):
    """Use the stage/version/object/rowid index, with one non-overlapping wrap."""
    if not (isinstance(cursor, list) and len(cursor) == 2 and
            all(isinstance(x, str) and len(x) == 64 for x in cursor)):
        cursor, offset = ['', ''], 0
    if type(offset) is not int or not 0 <= offset < 2**63:
        offset = 0
    rows = []
    for relation in ('>', '<='):
        if len(rows) >= limit or (relation == '<=' and not cursor[0]):
            break
        query = (
            'SELECT e.version,e.object,e.ticket AS cold_ticket,e.detail AS cold_detail,'
            't.rowid AS integrity_rowid,t.dataset,t.data_id,t.partition,t.receipt_path,t.rows,t.state '
            'FROM finmind_integrity_cold_v1 e INDEXED BY idx_finmind_cold_object_v1 '
            'CROSS JOIN tasks t ON t.rowid=e.task_id '
            'WHERE e.stage=? AND (e.version,e.object,e.task_id)' + relation + '(?,?,?) '
            'ORDER BY e.version,e.object,e.task_id LIMIT ?')
        found = db.execute(query, (stage, *cursor, offset, limit - len(rows)))
        fields = [x[0] for x in found.description]
        rows.extend(dict(zip(fields, r)) for r in found.fetchall())
    return rows


def _queue_identity(root):
    path = root / 'queue.sqlite3'
    if path.is_symlink() or path.resolve(strict=True) != path:
        raise ValueError('redirected queue')
    st = path.stat()
    return st.st_dev, st.st_ino


def _cold_window(root, generation, previous, limit, stop):
    """No provider calls or writes. Close SQLite before touching a ZIP."""
    started = time.monotonic()
    if root != _OWNER_ROOT or _queue_identity(root) != generation:
        raise RuntimeError('owner generation changed')
    previous = previous if isinstance(previous, dict) else {}
    cursors = dict(previous.get('cursor') or {})
    offsets = dict(previous.get('cursor_rows') or {})
    stages = ('receipt_pending', 'payload_pending')
    path = root / 'queue.sqlite3'
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=0)) as db:
        db.execute('PRAGMA query_only=ON')
        db.set_progress_handler(stop.is_set, 1000)
        # Look ahead one window to avoid splitting the last physical pack.
        pending = {s: _pending_window(db, s, cursors.get(s), offsets.get(s), 2 * limit)
                   for s in stages}
    summary = dict(checked=0, updated=0, objects=0, deferred_objects=0,
                   cursor=cursors, cursor_rows=offsets, by_stage={})
    stamp, changes = [], []
    for stage in stages:
        groups = {}
        consumed = 0
        for row in pending[stage]:
            groups.setdefault((row['version'], row['object']), []).append(row)
        for (version, obj), tasks in groups.items():
            if stop.is_set():
                raise RuntimeError('owner closing')
            if consumed >= limit:
                break
            info, updates = _prepare_cold(root, tasks, stage, version, obj,
                                          stamp=stamp, stop=stop)
            changes.extend(updates)
            consumed += len(tasks)
            cursors[stage] = [version, obj]
            offsets[stage] = tasks[-1]['integrity_rowid']
            summary['stage'] = stage
            summary['objects'] += 1
            summary['checked'] += info['checked']
            if 'deferred' in info:
                summary['deferred_objects'] += 1
                summary['deferred'] = info['deferred']
        summary['by_stage'][stage] = consumed
    summary['read_seconds'] = round(time.monotonic() - started, 6)
    return summary, stamp, changes


_SWEEP_CODE = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
_SWEEP_CMD = 'from downloader.finmind_integrity import _child_window; _child_window()'


def _child_window():
    """Separate interpreter, ZIP slot and GIL. No inherited owner handles."""
    generation, previous, limit, code = json.loads(sys.stdin.buffer.read())
    started = time.monotonic()
    try:
        if code != _SWEEP_CODE:
            result = (dict(previous, deferred='worker_version_changed', checked=0, updated=0), [], [])
        else:
            result = _cold_window(_OWNER_ROOT, tuple(generation), previous, limit, threading.Event())
    except Exception as exc:
        result = (dict(previous, deferred=type(exc).__name__, updated=0, checked=0,
                       read_seconds=round(time.monotonic() - started, 6)), [], [])
    sys.stdout.buffer.write(json.dumps(result, separators=(',', ':')).encode())


def _exchange(child, request):
    raw, _ = child.communicate(request)
    if child.returncode:
        raise RuntimeError('cold reader exited')
    return json.loads(raw)


def _still_missing(root, relative):
    # Only a positive ENOENT under an unredirected parent is eligible.
    path = root / relative
    try:
        path.lstat()
    except FileNotFoundError:
        return path.is_relative_to(root) and path.resolve() == path
    except OSError:
        pass
    return False


class ColdOwner:
    """A single read-only child inside the existing Complement owner lock.

    Only the original queue connection adopts results. An independent writer
    would invalidate the status reader's PRAGMA data_version on every window.
    """
    def __init__(self, root):
        self.root = Path(root).absolute()
        self.pending = self.generation = self.child = None
        self.closed = False
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix='finmind-cold')

    def _accept(self, db, future):
        from stockagent.data_sync import finmind_history_reader as h
        info, stamp, changes = future.result()
        if changes:
            (claims,) = stamp
            if (len(claims) != 4 or any(h._signature(Path(p)) != tuple(sig) for p, sig in claims)):
                info.update(deferred='authority_changed', stale=len(changes))
                return info
            valid = [x for x in changes if _still_missing(self.root, x[-2])]
            info['updated'] = _accept_cold(db, valid)
            info['stale'] = len(changes) - info['updated']
        return info

    def poll(self, db, root, previous, limit):
        if self.closed or root.absolute() != self.root or self.root != _OWNER_ROOT:
            raise ValueError('unregistered or closed owner')
        if db.in_transaction:
            return None
        if self.pending is not None and not self.pending.done():
            return dict(previous or {}, running=True)
        if not _exists(db):
            return None
        identity = _queue_identity(self.root)
        if self.generation is None:
            if Path(db.execute('PRAGMA database_list').fetchone()[2]) != self.root/'queue.sqlite3':
                raise ValueError('unexpected queue connection')
            self.generation = identity
        if self.generation != identity:
            raise RuntimeError('owner queue changed')
        info = dict(previous or {}, checked=0, updated=0)
        if self.pending is not None:
            done, self.pending = self.pending, None
            try:
                info = self._accept(db, done)
            except Exception as exc:
                # An isolated proof failure can never fail a network batch.
                info.update(deferred=type(exc).__name__)
        if not db.execute("SELECT 1 FROM finmind_integrity_cold_v1 "
                          "WHERE stage IN ('receipt_pending','payload_pending') LIMIT 1").fetchone():
            return dict(info, running=False)
        checkpoint = {k: info[k] for k in ('cursor', 'cursor_rows') if k in info}
        request = json.dumps([identity, checkpoint, limit, _SWEEP_CODE]).encode()
        self.child = subprocess.Popen(
            [sys.executable, '-B', '-c', _SWEEP_CMD], cwd=Path(__file__).resolve().parents[1],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            close_fds=True)
        self.pending = self.pool.submit(_exchange, self.child, request)
        return dict(info, running=True, started_at_utc=datetime.now(UTC).isoformat(), pid=self.child.pid)

    def close(self):
        self.closed = True
        # A child owns only a read-only SQLite connection or a read lease.
        # Never wait for slow cold media or for the publisher on shutdown.
        if self.child is not None and self.child.poll() is None:
            self.child.terminate()
            try:
                self.child.wait(timeout=1)
            except subprocess.TimeoutExpired:
                self.child.kill()
        self.pool.shutdown(wait=True, cancel_futures=False)
        self.pending = self.child = None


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


def audit_completed_batch(connection: sqlite3.Connection, root: Path, owner=None, *, limit: int = 512) -> dict:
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
    if root.absolute() == _OWNER_ROOT:
        previous_step = previous.get('cold_turn')
        try:
            if owner is None:
                step = _cold_step(connection, root, previous_step)
            else:
                step = owner.poll(connection, root, previous_step, limit)
        except _COLD_ERRORS as exc:
            step = dict(deferred=type(exc).__name__,updated=0)
        if step is not None:
            result["cold_turn"] = step
        elif previous_step and connection.in_transaction:
            result["cold_turn"] = dict(previous_step, deferred="queue_transaction", updated=0)
    atomic_write_json(path, result)
    return result
