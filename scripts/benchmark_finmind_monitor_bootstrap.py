#!/usr/bin/env python3
"""Compare initial task-ledger algorithms, including commit/full SQL readback.

Generated rows and a fixed source queue are separate from native acquisition.
This is an enrollment subphase; resident-actor/full-monitor results are measured
by benchmark_incremental_runtime.py and must be reported alongside it.
"""
import argparse
from datetime import date,timedelta
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time


def save(path,value):path.write_text(json.dumps(value,sort_keys=True,indent=2)+'\n')
def checksum(c):
    digest=hashlib.sha256();counts={}
    for table, in c.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name").fetchall():
        columns=c.execute('PRAGMA table_info('+table+')').fetchall()
        keys=[r[1] for r in sorted(columns,key=lambda r:r[5]) if r[5]]
        cursor=c.execute('SELECT * FROM '+table+(' ORDER BY '+','.join(keys) if keys else ' ORDER BY rowid'))
        digest.update(table.encode());count=0
        for row in cursor:
            for value in row:
                tag,data=(b'b',value) if isinstance(value,bytes) else (b'n',b'') if value is None else (b'i',str(value).encode()) if isinstance(value,int) else (b's',value.encode())
                digest.update(tag+len(data).to_bytes(8,'little')+data)
            count+=1
        counts[table]=count
    return digest.hexdigest(),counts


def worker(args):
    from downloader.finmind_monitor_contributions import QueueContributions
    started=time.perf_counter();cpu=time.process_time();c=sqlite3.connect(args.database)
    obj=QueueContributions(c,'sponsor',args.workspace/'data_finmind/sponsor/queue.sqlite3',allowed={'D','E'},daily={'D','E'},root=args.workspace)
    facts=obj.update();c.commit();prepared=time.perf_counter()
    digest,counts=checksum(c);c.close()
    save(args.output,dict(variant=args.variant,wall_seconds=time.perf_counter()-started,cpu_seconds=time.process_time()-cpu,
        enrollment_seconds=prepared-started,complete_private_readback_seconds=time.perf_counter()-prepared,
        logical_sha256=digest,table_counts=counts,facts=facts,metrics=obj.metrics,database_bytes=args.database.stat().st_size,
        peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024))


def parent(args):
    from downloader.finmind_monitor_contributions import install_journal
    args.workspace.mkdir(parents=True,exist_ok=False);args.output.mkdir(parents=True,exist_ok=False)
    path=args.workspace/'data_finmind/sponsor/queue.sqlite3';path.parent.mkdir(parents=True)
    with sqlite3.connect(path) as c:
        c.execute('CREATE TABLE tasks(dataset TEXT NOT NULL,data_id TEXT NOT NULL,partition TEXT NOT NULL,state TEXT NOT NULL,rows INTEGER NOT NULL,first_data_date TEXT,last_data_date TEXT,receipt_path TEXT,PRIMARY KEY(dataset,data_id,partition))')
        c.execute('CREATE INDEX selected ON tasks(dataset,state,rows)');install_journal(c)
        def rows():
            for n in range(args.tasks):
                day=date(2020,1,1)+timedelta(days=n%1500);multi=n%20==0
                yield ('E' if multi else 'D',str(n),'p','complete',n%10+1,str(day),str(day+timedelta(days=int(multi))),f'receipts/{n}.json')
        c.executemany('INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?)',rows())
    results=[];repeats={'baseline':0,'incremental':0}
    for variant in ('baseline','incremental','incremental','baseline'):
        code=args.baseline if variant=='baseline' else args.candidate;n=repeats[variant];repeats[variant]+=1
        target=args.output/f'{variant}_{n}.json';database=args.workspace/f'{variant}_{n}.sqlite3'
        command=[sys.executable,str(Path(__file__).resolve()),'--phase','worker','--code-root',str(code),'--workspace',str(args.workspace),
                 '--database',str(database),'--output',str(target),'--variant',variant]
        before=resource.getrusage(resource.RUSAGE_CHILDREN);started=time.perf_counter()
        with target.with_suffix('.log').open('wb') as stream:subprocess.run(command,env=dict(os.environ,PYTHONPATH=str(code)),cwd=code,stdout=stream,stderr=subprocess.STDOUT,check=True)
        after=resource.getrusage(resource.RUSAGE_CHILDREN);value=json.loads(target.read_bytes())
        value.update(process_wall_seconds=time.perf_counter()-started,process_cpu_seconds=after.ru_utime+after.ru_stime-before.ru_utime-before.ru_stime)
        results.append(value);save(args.output/'results.json',dict(flows=results))
        print(json.dumps({key:value[key] for key in ('variant','process_wall_seconds','process_cpu_seconds','logical_sha256')}),flush=True)
    assert len({v['logical_sha256'] for v in results})==1
    save(args.output/'results.json',dict(flows=results,all_private_values_and_nodes_equal=True,
        scope='initial task-ledger + commit + complete private SQL readback; generated source; no resident actor in this subphase'))


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--phase',choices=('parent','worker'),default='parent')
    for name in ('code-root','baseline','candidate','workspace','database','output'):p.add_argument('--'+name,type=lambda v:Path(v).absolute())
    p.add_argument('--variant');p.add_argument('--tasks',type=int,default=100000);args=p.parse_args()
    sys.path.insert(0,str(args.code_root or Path(__file__).resolve().parents[1]))
    worker(args) if args.phase=='worker' else parent(args)
