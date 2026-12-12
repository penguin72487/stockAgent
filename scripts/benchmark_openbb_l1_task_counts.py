#!/usr/bin/env python3
"""Complete status publication/readback with all captured active-plan count inputs.

Capture uses one read-only source transaction. The private SQLite projection
contains EVERY qualifying task's actual ID, endpoint, plan and row count, not
a sample. Member/segment aggregate observations are replayed unchanged. Trials
include task SQL/proof checks, full Parquet/JSON publication and independent
readback; source capture, other aggregate SQL, views and footer I/O are outside
the timed comparison. No production database, provider or limits are changed.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack, closing
from datetime import datetime, UTC
import hashlib
import json
from pathlib import Path
import sqlite3
import statistics
import sys
import time
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import compact_openbb_l1 as owner
from scripts.openbb_l1_source_journal import _install_journal
from stockagent.data_sync import workspace_volume


def sha(path):
    result = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(8 * 1024**2), b''):
            result.update(block)
    return result.hexdigest()


def save(path, value):
    with Path(path).open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
    Path(path).chmod(0o600)


def normalized(payload):
    value = dict(payload)
    for key in ('stage_seconds', 'task_count_audit', 'member_count_audit'):
        value.pop(key, None)
    for key in ('query_database', 'status_parquet'):
        value[key] = Path(value[key]).name
    return value


def capture(workspace, source):
    database = workspace/'count-inputs.sqlite3'
    observed = {}
    with closing(sqlite3.connect(source.absolute().as_uri()+'?mode=ro', uri=True)) as reader:
        reader.row_factory = sqlite3.Row
        reader.execute('PRAGMA query_only=ON')
        reader.execute('BEGIN')
        token = owner._active_plan_token(reader)
        member, grouped = owner.member_endpoint_counts, owner._grouped_counts

        def members(*args, **kwargs):
            value = member(*args, **kwargs)
            observed['members'] = value
            return value

        def segments(*args, **kwargs):
            value = grouped(*args, **kwargs)
            observed['segments'] = {key:dict(row) for key,row in value.items()}
            return value

        with patch.object(owner, 'member_endpoint_counts', members), patch.object(owner, '_grouped_counts', segments):
            reference = owner._write_status(reader, workspace/'source-observation', (),
                stale_segments=0, new_segments=0, deferred_query_views={}, incremental_member_counts=True)
        with closing(sqlite3.connect(database)) as writer:
            writer.executescript('''CREATE TABLE tasks(task_id TEXT PRIMARY KEY, endpoint TEXT,
                rows INTEGER, plan_token TEXT, active INTEGER DEFAULT 1, status TEXT DEFAULT 'success',
                output_path TEXT, updated_at TEXT);
                CREATE TABLE archive_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL,updated_at TEXT);''')
            if token is not None:
                writer.execute('INSERT INTO archive_meta VALUES(?,?,NULL)', ('active_plan_token', token))
            hint = f' INDEXED BY {owner.TASK_COMPACTION_INDEX}' if token is not None else ''
            clause, parameters = (' AND t.plan_token=?', [token]) if token is not None else ('', [])
            query = (f'SELECT t.task_id,t.endpoint,t.rows,t.plan_token FROM tasks AS t{hint} '
                     "WHERE t.active=1 AND t.status='success'"+clause)
            cursor, count = reader.execute(query, parameters), 0
            while rows := cursor.fetchmany(8192):
                writer.executemany('INSERT INTO tasks(task_id,endpoint,rows,plan_token) VALUES(?,?,?,?)', rows)
                count += len(rows)
            writer.commit()
            writer.execute(f'CREATE INDEX {owner.TASK_COMPACTION_INDEX} ON tasks(plan_token,endpoint,task_id,rows) '
                           "WHERE active=1 AND status='success'")
            writer.commit()
            _install_journal(writer, count_plan_changes=True)
        if count != reference['success_files']:
            raise ValueError('complete task count projection differs from source observation')
    value = dict(database=str(database), tasks=count, observed=observed,
                 reference=reference, source_transaction='one_read_only_SQLite_snapshot',
                 source_fields=['task_id','endpoint','rows','plan_token'],
                 omitted_task_fields='not source observations; unused nullable columns in the count-only projection')
    save(workspace/'inputs.json', value)
    return value


def transaction(connection, directory, capsule, *, incremental):
    import polars as pl
    with patch.object(owner, 'member_endpoint_counts', lambda *a,**kw: capsule['observed']['members']), \
            patch.object(owner, '_grouped_counts', lambda *a,**kw: capsule['observed']['segments']):
        start, cpu = time.perf_counter(), time.process_time()
        payload = owner._write_status(connection, directory, (), stale_segments=0, new_segments=0,
            deferred_query_views={}, incremental_member_counts=True, incremental_task_counts=incremental)
        body = (directory/'_state/l1_compaction_latest.json').read_bytes()
        stored = json.loads(body)
        frame = pl.read_parquet(directory/'catalog/l1_compaction_status.parquet')
        if stored != payload or frame.to_dicts() != payload['endpoint_status']:
            raise ValueError('complete independent publication readback differs')
        expected = normalized(capsule['reference'])
        if normalized(payload) != expected:
            raise ValueError('complete status values differ from the source observation')
        result = dict(wall_seconds=time.perf_counter()-start, cpu_seconds=time.process_time()-cpu,
                      task_count_audit=payload['task_count_audit'], stage_seconds=payload['stage_seconds'],
                      public_semantic_sha256=hashlib.sha256(json.dumps(expected,sort_keys=True,
                          separators=(',',':'),allow_nan=False).encode()).hexdigest(),
                      json_bytes=len(body), endpoint_rows=frame.height)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace',type=Path,required=True)
    parser.add_argument('--source',type=Path,default=ROOT/'data_openBB/_state/openbb_archive.sqlite3')
    parser.add_argument('--replay',type=Path,help='reuse a retained, hash-pinned complete input projection')
    args = parser.parse_args()
    workspace_volume.admit(4*1024**3)
    args.workspace.mkdir(mode=0o700,parents=True,exist_ok=False)
    paths = [Path(__file__),Path(owner.__file__),ROOT/'scripts/openbb_l1_status_counts.py',
             ROOT/'scripts/openbb_l1_source_journal.py']
    code = {str(path):sha(path) for path in paths}
    started = time.perf_counter()
    capsule = json.loads(args.replay.read_bytes()) if args.replay else None
    fixed_clock = capsule['reference']['generated_at_utc'] if capsule else datetime.now(UTC).isoformat()
    with patch.object(owner,'_now',lambda:fixed_clock):
        capsule = capsule or capture(args.workspace,args.source)
        setup = dict(capture_wall_seconds=time.perf_counter()-started)
        database = Path(capsule['database'])
        if not args.replay:
            with closing(sqlite3.connect(database)) as writer:
                writer.row_factory = sqlite3.Row
                setup['bootstrap'] = transaction(writer,args.workspace/'bootstrap',capsule,incremental=True)
        else:
            accepted = json.loads(args.replay.with_name('comparison.json').read_bytes())
            if accepted['database_sha256'] != sha(database):
                raise ValueError('retained input differs from its completed acceptance')
            setup['bootstrap'] = {'state':'retained_completed_input_proof'}
        database.chmod(0o400)
        pinned = sha(database)
        trials = []
        for index,variant in enumerate(('full','proof','proof','full')):
            with closing(sqlite3.connect(database.absolute().as_uri()+'?mode=ro',uri=True)) as reader:
                reader.row_factory = sqlite3.Row
                value = transaction(reader,args.workspace/f'case-{index}',capsule,incremental=variant=='proof')
            if variant=='proof' and value['task_count_audit']['state']!='unchanged_journal_reused':
                raise ValueError('candidate did not use a fully bound unchanged input proof')
            trials.append(dict(variant=variant,**value))
            print(json.dumps(trials[-1]),flush=True)
    if pinned!=sha(database) or code!={str(path):sha(path) for path in paths}:
        raise ValueError('retained input or implementation changed during comparison')
    result = dict(contract='openbb_all_task_count_status_publication_readback_abba_v1',scope=__doc__,
        state='verified',tasks=capsule['tasks'],setup=setup,trials=trials,code=code,
        database_sha256=pinned,production_writes=0,provider_calls=0,resource_limits_changed=False,
        medians={kind:{key:statistics.median(row[key] for row in trials if row['variant']==kind)
                       for key in ('wall_seconds','cpu_seconds')} for kind in ('full','proof')})
    save(args.workspace/'comparison.json',result)
    print(json.dumps({'state':result['state'],'tasks':result['tasks'],'medians':result['medians']}),flush=True)


if __name__=='__main__':
    main()
