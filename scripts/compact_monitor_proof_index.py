#!/usr/bin/env python3
"""Explicit lossless private proof-node repack under the canonical writer lock.

Raw data, task values, proof roots and receipts are unchanged. Vacuum is only
available for replaceable Monitor indexes, with a coherent retained backup and
complete logical readback. OpenBB's authoritative manifest is never vacuumed.
"""
import argparse
from contextlib import nullcontext
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import time

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from stockagent.live.incremental_proof_map import ProofMap,canonical_node_body


def _encode(value):
    return json.dumps(value,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def logical_digest(c,*,nodes_only=False):
    digest=hashlib.sha256();counts={}
    tables=[r[0] for r in c.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
    if nodes_only:tables=['incremental_proof_nodes']
    for table in tables:
        quoted='"'+table.replace('"','""')+'"';info=c.execute('PRAGMA table_info('+quoted+')').fetchall()
        keys=[r[1] for r in sorted(info,key=lambda r:r[5]) if r[5]] or [r[1] for r in info]
        query=c.execute('SELECT * FROM '+quoted+' ORDER BY '+','.join('"'+key.replace('"','""')+'"' for key in keys))
        columns=[r[0] for r in query.description];count=0;digest.update(_encode([table,columns]))
        for row in query:
            values=list(row)
            if table=='incremental_proof_nodes':
                slot=columns.index('body');values[slot]=canonical_node_body(values[slot])
            body=_encode([v.hex() if isinstance(v,bytes) else v for v in values])
            digest.update(len(body).to_bytes(8,'little'));digest.update(body);count+=1
        counts[table]=count
    return dict(sha256=digest.hexdigest(),table_rows=counts)


def _route(namespace,kind):
    if kind=='source' and (namespace in ('source.owners','source.scopes') or namespace.startswith(('source.files:','source.declared:'))):return 'sha256'
    if kind=='bar':
        if namespace.startswith('finmind.tasks:'):return 'digest_or_sha256'
        if namespace.startswith(('finmind.','source.declared:aux:finmind:')):return 'sha256'
    if kind=='openbb':
        if namespace=='openbb.segment.files':return 'digest_or_sha256'
        if namespace.startswith(('openbb.segment.','source.declared:aux:openbb:','source.files:aux:openbb:')):return 'sha256'
    return None


def compact(database,*,kind,backup=None,owner_lock=None,vacuum=False):
    database=Path(database)
    if vacuum and kind=='openbb':raise ValueError('authoritative OpenBB manifest cannot be vacuumed by this owner')
    if backup is None:raise ValueError('coherent retained backup required')
    backup=Path(backup)
    if backup.exists():raise FileExistsError(backup)
    if kind=='source':
        from stockagent.live.source_event_bootstrap import active_owner
        if active_owner(database):raise ValueError('source observer is still the active owner')
    elif owner_lock is None:raise ValueError('canonical owner lock required')
    context=Path(owner_lock).open('a+b') if owner_lock else nullcontext(None)
    started=time.perf_counter();cpu=time.process_time()
    with context as held:
        if held is not None:fcntl.flock(held.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        c=sqlite3.connect(database,timeout=5.)
        try:
            c.execute('PRAGMA synchronous=FULL')
            before=dict(file_bytes=database.stat().st_size,freelist_pages=c.execute('PRAGMA freelist_count').fetchone()[0])
            # No producer can change this private index while its owner is
            # stopped/locked. Preserve all original committed rows first.
            backup.parent.mkdir(parents=True,exist_ok=True)
            backup_kind='complete_private_index'
            with sqlite3.connect(backup) as target:
                if kind=='openbb':
                    # Only these physical node encodings are modified. Do
                    # not duplicate the authoritative multi-GB task ledger.
                    target.execute(c.execute("SELECT sql FROM sqlite_schema WHERE name='incremental_proof_nodes'").fetchone()[0])
                    target.executemany('INSERT INTO incremental_proof_nodes VALUES(?,?,?,?,?)',
                        c.execute('SELECT * FROM incremental_proof_nodes ORDER BY namespace,prefix'))
                    target.execute('CREATE TABLE owner_bindings(name TEXT PRIMARY KEY,body BLOB,sha256 TEXT)')
                    for table in ('l1_segment_facts_head_v1','l1_segment_audit_head_v1'):
                        if c.execute('SELECT 1 FROM sqlite_schema WHERE name=?',(table,)).fetchone():
                            for body,digest in c.execute('SELECT body,sha256 FROM '+table):
                                target.execute('INSERT INTO owner_bindings VALUES(?,?,?)',(table,body,digest))
                    backup_kind='exact_changed_node_encodings_and_unchanged_owned_roots'
                else:c.backup(target)
            with backup.open('rb') as stream:
                os.fsync(stream.fileno());backup_sha=hashlib.file_digest(stream,'sha256').hexdigest()
            digest_before=logical_digest(c,nodes_only=kind=='openbb')
            results={}
            with c:
                c.execute('BEGIN IMMEDIATE')
                namespaces=[r[0] for r in c.execute('SELECT DISTINCT namespace FROM incremental_proof_nodes')]
                for namespace in namespaces:
                    route=_route(namespace,kind)
                    if route is not None:
                        results[namespace]=ProofMap(c,namespace,route=route,storage='zlib').repack_storage()
            if vacuum:
                c.execute('VACUUM')
                if c.execute('PRAGMA journal_mode').fetchone()[0]=='wal':
                    checkpoint=c.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
                    if checkpoint[0]:raise RuntimeError('private index still has a pinned WAL reader')
            digest_after=logical_digest(c,nodes_only=kind=='openbb')
            if digest_before!=digest_after:raise RuntimeError('complete canonical private readback differs')
            if vacuum and c.execute('PRAGMA quick_check').fetchall()!=[('ok',)]:raise RuntimeError('private SQLite quick_check failed')
            after=dict(file_bytes=database.stat().st_size,freelist_pages=c.execute('PRAGMA freelist_count').fetchone()[0])
            return dict(database=str(database),kind=kind,before=before,after=after,backup=str(backup),backup_sha256=backup_sha,backup_kind=backup_kind,
                        before_logical=digest_before,after_logical=digest_after,canonical_values_equal=True,namespaces=results,
                        wall_seconds=time.perf_counter()-started,cpu_seconds=time.process_time()-cpu,
                        source_payloads_deleted=0,source_task_rows_written=0,vacuum=vacuum)
        finally:c.close()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('database','backup','owner-lock','output'):p.add_argument('--'+name,type=Path,required=name!='owner-lock')
    p.add_argument('--kind',choices=('bar','source','openbb'),required=True)
    p.add_argument('--vacuum',action='store_true');args=p.parse_args()
    from stockagent.data_sync.workspace_volume import admit
    admission=admit(args.database.stat().st_size*3)
    workspace=Path(admission['mount_point'])
    if not args.backup.absolute().is_relative_to(workspace):raise ValueError('backup must use the admitted E workspace')
    args.backup.parent.mkdir(parents=True,exist_ok=True);os.environ['SQLITE_TMPDIR']=str(args.backup.parent)
    result=compact(args.database,kind=args.kind,backup=args.backup,owner_lock=args.owner_lock,vacuum=args.vacuum)
    result['admission']=admission
    from downloader.artifact_io import atomic_write_json
    atomic_write_json(args.output,result)
    print(json.dumps({k:result[k] for k in ['kind','before','after','wall_seconds','cpu_seconds','canonical_values_equal']}))


if __name__=='__main__':main()
