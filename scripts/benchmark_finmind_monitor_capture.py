#!/usr/bin/env python3
"""Measure source journal write amplification with the current task schema.

Only schema/index SQL is read from the native queue. All rows and writes are
generated in a separate workspace. ABBA order retains every slower trial;
capture costs supplement, rather than replace, complete owner benchmarks.
"""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import time


def run(args):
    from downloader.finmind_monitor_contributions import install_journal,EVENTS,LEGACY_TRIGGERS,TRIGGERS
    args.workspace.mkdir(parents=True,exist_ok=False)
    with sqlite3.connect(args.source.resolve().as_uri()+'?mode=ro',uri=True) as c:
        schema=c.execute("SELECT type,name,sql FROM sqlite_schema WHERE tbl_name='tasks' AND sql IS NOT NULL AND type IN ('table','index') ORDER BY type DESC,name").fetchall()
    assert sum(kind=='table' for kind,_,_ in schema)==1
    table=next(sql for kind,_,sql in schema if kind=='table')
    indexes=[sql for kind,_,sql in schema if kind=='index']
    seed=args.workspace/'seed.sqlite3'
    with sqlite3.connect(seed) as c:
        c.execute(table)
        c.executemany('INSERT INTO tasks(dataset,data_id,partition,kind,priority,state,rows,first_data_date,last_data_date,receipt_path) VALUES(?,?,?,?,?,?,?,?,?,?)',
            [('TaiwanStockPrice',str(n),'p','history',1,'complete',2,'2026-01-01','2026-01-02',f'receipts/{n}.json') for n in range(args.tasks)])
        for sql in indexes:c.execute(sql)
    setup={};connections={};results=[]
    try:
        for variant in ('baseline','incremental'):
            path=args.workspace/(variant+'.sqlite3');c=sqlite3.connect(path)
            with sqlite3.connect(seed) as source:source.backup(c)
            c.execute('PRAGMA journal_mode=WAL');c.execute('PRAGMA synchronous=FULL')
            before=time.perf_counter();cpu=time.process_time()
            if variant=='incremental' or args.baseline_capture:
                install_journal(c)
                if variant=='baseline' and args.baseline_capture:
                    for name in TRIGGERS:c.execute('DROP TRIGGER '+name)
                    for sql in LEGACY_TRIGGERS.values():c.execute(sql)
                c.commit()
            setup[variant]=dict(wall_seconds=time.perf_counter()-before,cpu_seconds=time.process_time()-cpu)
            connections[variant]=c
        for mode in ('reschedule','complete_values','unchanged_values'):
            repeats=dict.fromkeys(connections,0)
            for variant in ('baseline','incremental','incremental','baseline')*(args.repeats//2):
                c=connections[variant];repeat=repeats[variant];repeats[variant]+=1
                sql=("UPDATE tasks SET next_attempt_at_utc=? WHERE dataset='TaiwanStockPrice' AND data_id=? AND partition='p'" if mode=='reschedule' else
                     "UPDATE tasks SET rows=? WHERE dataset='TaiwanStockPrice' AND data_id=? AND partition='p'")
                value=f'2026-12-{repeat+1:02}' if mode=='reschedule' else (3+repeat if mode=='complete_values' else 2+args.repeats)
                start=time.perf_counter();cpu=time.process_time()
                for n in range(args.updates):
                    c.execute(sql,(value,str(n%args.tasks)))
                    if (n+1)%args.commit_every==0:c.commit()
                c.commit()
                result=dict(variant=variant,mode=mode,repeat=repeat,updates=args.updates,
                    wall_seconds=time.perf_counter()-start,cpu_seconds=time.process_time()-cpu,
                    source_sum=c.execute('SELECT SUM(rows) FROM tasks').fetchone()[0],
                    journal_rows=c.execute(f'SELECT COUNT(*) FROM {EVENTS}').fetchone()[0] if variant=='incremental' or args.baseline_capture else 0,
                    database_bytes=(args.workspace/(variant+'.sqlite3')).stat().st_size,
                    wal_bytes=(args.workspace/(variant+'.sqlite3-wal')).stat().st_size)
                results.append(result)
        for mode in ('reschedule','complete_values','unchanged_values'):
            for repeat in range(args.repeats):
                pair=[r for r in results if r['mode']==mode and r['repeat']==repeat]
                assert len(pair)==2 and pair[0]['source_sum']==pair[1]['source_sum']
        vm={}
        for variant,c in connections.items():
            vm[variant]={}
            for name,sql in [('reschedule',"UPDATE tasks SET next_attempt_at_utc='future' WHERE dataset='TaiwanStockPrice' AND data_id='0' AND partition='p'"),
                             ('complete_values',"UPDATE tasks SET rows=rows+1 WHERE dataset='TaiwanStockPrice' AND data_id='0' AND partition='p'")]:
                rows=c.execute('EXPLAIN '+sql).fetchall()
                vm[variant][name]=dict(opcodes=len(rows),trigger_programs=sum(row[1]=='Program' for row in rows),
                    json_key_functions=sum(row[1]=='Function' and str(row[5]).startswith('json_array(') for row in rows))
        value=dict(schema_sha256=hashlib.sha256(json.dumps(schema).encode()).hexdigest(),schema_objects=len(schema),sqlite_vm=vm,
            setup=setup,flows=results,tasks=args.tasks,commit_every=args.commit_every,all_source_values_equal=True,
            baseline_capture=args.baseline_capture,
            scope='generated rows, native task table/index definitions, SQLite FULL/WAL; no native data writes')
        args.output.write_text(json.dumps(value,ensure_ascii=False,sort_keys=True,indent=2)+'\n')
        print(json.dumps({'trials':len(results),'all_source_values_equal':True,'output':str(args.output)}))
    finally:
        for c in connections.values():c.close()


if __name__=='__main__':
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('source','workspace','output'):p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--tasks',type=int,default=20000);p.add_argument('--updates',type=int,default=2000);p.add_argument('--commit-every',type=int,default=100)
    p.add_argument('--baseline-capture',action='store_true',help='Baseline uses the exact known v2 capture, candidate v3; otherwise baseline has no capture.')
    p.add_argument('--repeats',type=int,default=2)
    args=p.parse_args()
    if args.repeats<2 or args.repeats%2:p.error('--repeats must be a positive multiple of two')
    run(args)
