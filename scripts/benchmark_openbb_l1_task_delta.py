#!/usr/bin/env python3
"""Whole captured task-status workflow: mutation, publication and readback.

Every captured successful task remains in scope. Other member/segment SQL is
replayed from its original complete observation; footer/view I/O and source
capture are excluded. Only a private SQLite copy is mutated. Cold enrollment
is recorded separately and uses streamed, memory-bounded construction.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import resource
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from scripts import benchmark_openbb_l1_task_counts as replay
from scripts import compact_openbb_l1 as owner
from scripts.openbb_l1_status_counts import task_endpoint_counts
from scripts.openbb_l1_task_counts import incremental_task_counts,cache_path
from stockagent.data_sync import workspace_volume


def save(path,value):
    Path(path).write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')


def io():
    return {k:int(v) for line in Path('/proc/self/io').read_text().splitlines() for k,v in [line.split(':')]}


def task_sql(connection):
    token=owner._active_plan_token(connection)
    sql="SELECT t.endpoint,COUNT(*),SUM(t.rows) FROM tasks AS t WHERE t.active=1 AND t.status='success'"
    if token is not None:return sql+' AND t.plan_token=? GROUP BY t.endpoint',[token]
    return sql+' GROUP BY t.endpoint',[]


def child(args):
    capsule=json.loads(args.inputs.read_bytes());fixture=json.loads((args.workspace/'fixture.json').read_bytes())
    database=Path(fixture['database'])
    with closing(sqlite3.connect(database,timeout=60.)) as connection:
        connection.row_factory=sqlite3.Row
        sql,parameters=task_sql(connection)
        # Bring the private index to the previous trial's committed source.
        # This synchronization is outside the named one-batch workflow.
        incremental_task_counts(connection,sql,parameters)
        keys=fixture['changed_ids'];marks=','.join('?' for _ in keys)
        values={r[0]:r[1] for r in connection.execute('SELECT task_id,rows FROM tasks WHERE task_id IN ('+marks+')',keys)}
        old=[values[k] for k in keys]
        new=old[-1:]+old[:-1] if args.change=='rows' else old
        before=io();wall,cpu=time.perf_counter(),time.process_time()
        with connection:
            connection.executemany('UPDATE tasks SET rows=?,updated_at=? WHERE task_id=?',
                [(v,'benchmark-trial-'+str(args.index),k) for k,v in zip(keys,new,strict=True)])
        after=io();writer=dict(wall_seconds=time.perf_counter()-wall,cpu_seconds=time.process_time()-cpu,
            io_delta={k:after[k]-before[k] for k in before})
        def selected(*a,**kw):
            kw['incremental']=args.trial=='incremental'
            return task_endpoint_counts(*a,**kw)
        with patch.object(owner,'task_endpoint_counts',selected),patch.object(owner,'_now',lambda:capsule['reference']['generated_at_utc']):
            value=replay.transaction(connection,args.workspace/f'case-{args.index}',capsule,incremental=True)
        after=io()
        value.update(variant=args.trial,writer=writer,
            complete_wall_seconds=time.perf_counter()-wall,complete_cpu_seconds=time.process_time()-cpu,
            complete_io_delta={k:after[k]-before[k] for k in before},
            peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024,changed_tasks=len(keys))
        save(args.workspace/f'trial-{args.index}.json',value)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace',type=Path,required=True)
    parser.add_argument('--inputs',type=Path,required=True)
    parser.add_argument('--change',choices=('clock','rows'),default='rows')
    parser.add_argument('--trial',choices=('baseline','incremental'))
    parser.add_argument('--index',type=int)
    args=parser.parse_args()
    if args.trial:return child(args)
    capsule=json.loads(args.inputs.read_bytes());source=Path(capsule['database'])
    expected=json.loads(args.inputs.with_name('comparison.json').read_bytes())['database_sha256']
    if replay.sha(source)!=expected:raise ValueError('retained input bytes changed')
    workspace_volume.admit(source.stat().st_size+8*1024**3)
    args.workspace.mkdir(parents=True,mode=0o700,exist_ok=False)
    code_paths=[Path(__file__),Path(replay.__file__),Path(owner.__file__),
        *(ROOT/'scripts'/n for n in ('openbb_l1_status_counts.py','openbb_l1_task_counts.py','openbb_l1_source_journal.py','openbb_l1_unassigned_index.py')),
        ROOT/'stockagent/live/incremental_proof_map.py']
    code={str(p):replay.sha(p) for p in code_paths}
    for p in code_paths:
        target=args.workspace/'code'/p.relative_to(ROOT);target.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(p,target)
    database=args.workspace/'source-copy.sqlite3';shutil.copyfile(source,database);database.chmod(0o600)
    with closing(sqlite3.connect(database)) as c:
        c.row_factory=sqlite3.Row;c.execute('PRAGMA journal_mode=WAL')
        sql,parameters=task_sql(c)
        token=parameters[0] if parameters else None
        clause='' if token is None else ' AND plan_token=?'
        positive=c.execute("SELECT task_id,endpoint FROM tasks WHERE active=1 AND status='success' AND rows>0"+clause+' LIMIT 1',parameters).fetchone()
        if positive is None:raise ValueError('captured input has no positive rows')
        picked=c.execute("SELECT task_id,rows FROM tasks WHERE active=1 AND status='success' AND endpoint=?"+clause+' LIMIT 100',
                         [positive['endpoint'],*parameters]).fetchall()
        keys=list(dict.fromkeys([positive['task_id'],*(r['task_id'] for r in picked)]))[:100]
        before=io();wall,cpu=time.perf_counter(),time.process_time();audit={}
        print(json.dumps({'phase':'initial_private_index','tasks':capsule['tasks']}),flush=True)
        incremental_task_counts(c,sql,parameters,audit=audit)
        after=io()
        setup={'wall_seconds':time.perf_counter()-wall,'cpu_seconds':time.process_time()-cpu,
            'io_delta':{k:after[k]-before[k] for k in before},'audit':audit,
            'private_index_bytes':cache_path(c).stat().st_size,
            'peak_rss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024}
        save(args.workspace/'initialization.json',setup)
    save(args.workspace/'fixture.json',{'database':str(database),'source_sha256':expected,'tasks':capsule['tasks'],'changed_ids':keys,'change':args.change})
    trials=[]
    for index,variant in enumerate(('baseline','incremental','incremental','baseline','incremental','baseline','baseline','incremental')):
        command=[sys.executable,str(Path(__file__).resolve()),'--workspace',str(args.workspace),'--inputs',str(args.inputs),
                 '--change',args.change,'--trial',variant,'--index',str(index)]
        result=subprocess.run(command,capture_output=True,text=True)
        (args.workspace/f'trial-{index}.log').write_text(result.stdout+result.stderr)
        if result.returncode:raise RuntimeError(f'trial {index} failed; retained its log')
        value=json.loads((args.workspace/f'trial-{index}.json').read_bytes());trials.append(value)
        print(json.dumps({k:value[k] for k in ('variant','complete_wall_seconds','complete_cpu_seconds','changed_tasks')}),flush=True)
    unchanged=code=={str(p):replay.sha(p) for p in code_paths} and replay.sha(source)==expected
    parity=len({t['public_semantic_sha256'] for t in trials})==1
    value={'state':'verified' if unchanged and parity else 'mismatch','boundary':__doc__,'tasks':capsule['tasks'],'change':args.change,
        'initialization':setup,'trials':trials,'code':code,'code_and_source_unchanged':unchanged,'complete_status_parity':parity,
        'production_writes':0,'provider_calls':0,'resource_limits_changed':False,
        'medians':{v:{k:statistics.median(t[k] for t in trials if t['variant']==v) for k in ('complete_wall_seconds','complete_cpu_seconds')}
                   for v in ('baseline','incremental')}}
    save(args.workspace/'comparison.json',value);print(json.dumps({'state':value['state'],'medians':value['medians']}),flush=True)
    if value['state']!='verified':raise ValueError('comparison did not verify')


if __name__=='__main__':main()
