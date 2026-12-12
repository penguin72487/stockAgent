#!/usr/bin/env python3
"""Native-sized segment/scope enrollment replay, with a true resident actor.

Reads the native segment metadata once; original Parquet bytes remain in place
behind a private read alias. Writes only isolated SQL/event indexes. This is
the enrollment component, not full native task auditing/compaction or payload
SQL. Complete fixture compaction/readback is measured by the separate driver.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import sqlite3
import subprocess
import sys
import time


def encode(value):return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def save(path,value):path.write_bytes(encode(value)+b'\n')
def process(pid):
    values=Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()
    status=dict(line.split(':',1) for line in Path(f'/proc/{pid}/status').read_text().splitlines() if ':' in line)
    return dict(cpu_seconds=(int(values[11])+int(values[12]))/os.sysconf('SC_CLK_TCK'),rss_bytes=int(status['VmRSS'].split()[0])*1024)


def worker(args):
    from scripts.openbb_l1_segment_events import SegmentEvents
    from scripts import compact_openbb_l1 as compactor
    from stockagent.live import incremental_proof_map as maps
    start=time.perf_counter();cpu=time.process_time()
    c=sqlite3.connect(args.manifest);c.row_factory=sqlite3.Row
    events=SegmentEvents(c,repository=args.root,output_dir=args.root/'data_openBB',socket_path=args.socket,
                        contract=compactor._segment_event_contract(len(os.sched_getaffinity(0)),'-1',True))
    enrolled=time.perf_counter()-start
    assert events.facts.files.size==args.count==len(events.candidates)
    checksums={}
    for table in ['l1_segment_facts_v1','l1_segment_groups_v1','l1_segment_logicalpaths_v1',
                  'l1_segment_scope_outbox_v1','l1_segment_fact_dirty_v1','l1_segment_audit_pending_v1',
                  'incremental_proof_nodes','incremental_ordered_nodes']:
        digest=hashlib.sha256();count=0
        # Rows are PK ordered for these WITHOUT ROWID stores. Use explicit
        # column ordering for the shared ordered-node table as well.
        info=c.execute('PRAGMA table_info('+table+')').fetchall()
        primary=[row[1] for row in sorted(info,key=lambda r:r[5]) if row[5]]
        where=" WHERE namespace NOT LIKE 'source.files:%'" if table=='incremental_proof_nodes' else ''
        cursor=c.execute('SELECT * FROM '+table+where+' ORDER BY '+','.join(primary))
        columns=[r[0] for r in cursor.description]
        for row in cursor:
            values=list(row)
            if table=='incremental_proof_nodes':
                slot=columns.index('body');values[slot]=getattr(maps,'canonical_node_body',lambda b:b)(values[slot])
            digest.update(encode([v.hex() if isinstance(v,bytes) else v for v in values])+b'\n');count+=1
        checksums[table]=dict(rows=count,sha256=digest.hexdigest())
    proof=events.frame.owner('aux:openbb:l1:derivatives')
    mirror=None
    if events.head.get('source_mirror')==1:
        def node_digest(connection):
            digest=hashlib.sha256();count=0;physical=0
            for prefix,body,hashed,size in connection.execute('SELECT prefix,body,digest,size FROM incremental_proof_nodes WHERE namespace=? ORDER BY prefix',(proof.namespace,)):
                physical+=len(body);body=maps.canonical_node_body(body)
                digest.update(encode([prefix,body.hex(),hashed,size])+b'\n');count+=1
            return dict(sha256=digest.hexdigest(),nodes=count),physical
        mirrored,physical=node_digest(c);current,_=node_digest(events.frame.connection)
        assert mirrored==current,'complete source mirror differs'
        mirror=dict(**mirrored,physical_body_bytes=physical,all_source_nodes_equal=True)
    receipt=dict(enrollment_seconds=enrolled,wall_seconds=time.perf_counter()-start,cpu_seconds=time.process_time()-cpu,
                 peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024,
                 source_owner_root=[proof.root,proof.size],facts_root=[events.facts.files.root,events.facts.files.size],
                 path_root=[events.paths.root,events.paths.size],declared_root=[events.declared.root,events.declared.size],
                 complete_private_readback=checksums,endpoint_statistics=events.facts.endpoint_statistics(),
                 metrics=events.metrics,database_bytes=args.manifest.stat().st_size,
                 source_mirror_readback=mirror,footer_or_payload_readback=False)
    save(args.result,receipt);events.close();c.close()


def parent(args):
    from scripts.openbb_l1_segment_events import FIELDS
    args.output.mkdir(parents=True,exist_ok=False);args.workspace.mkdir(parents=True,exist_ok=False)
    if args.reuse_cohort:
        if not args.cohort_receipt:raise ValueError('retained cohort receipt required')
        root=args.reuse_cohort/'logical';seed=args.reuse_cohort/'seed.sqlite3'
        cohort=json.loads(args.cohort_receipt.read_bytes());count=cohort['segments']
        cohort['retained_seed_sha256']=hashlib.sha256(seed.read_bytes()).hexdigest()
        save(args.output/'source_cohort.json',cohort)
    else:
        root=args.workspace/'logical';(root/'data_openBB').mkdir(parents=True)
        source=args.native.resolve();native_root=source.parent.parent
        (root/'data_openBB/compact_l1').symlink_to(native_root/'compact_l1',target_is_directory=True)
        seed=args.workspace/'seed.sqlite3';digest=hashlib.sha256();count=0
        with sqlite3.connect(source.as_uri()+'?mode=ro',uri=True) as original,sqlite3.connect(seed) as c:
            c.execute('CREATE TABLE archive_meta(key TEXT PRIMARY KEY,value TEXT,updated_at TEXT)')
            c.execute('CREATE TABLE l1_compaction_segments(segment_id TEXT PRIMARY KEY,endpoint TEXT NOT NULL,'
                'output_path TEXT NOT NULL UNIQUE,source_files INTEGER NOT NULL,source_rows INTEGER NOT NULL,'
                'source_bytes INTEGER NOT NULL,output_rows INTEGER NOT NULL,output_bytes INTEGER NOT NULL,'
                'schema_fingerprint TEXT NOT NULL,updated_at TEXT NOT NULL,status TEXT NOT NULL)')
            cursor=original.execute('SELECT '+','.join(FIELDS)+" FROM l1_compaction_segments WHERE status='success' ORDER BY segment_id")
            while rows:=cursor.fetchmany(800):
                transformed=[]
                for row in rows:
                    digest.update(encode(list(row))+b'\n');values=list(row)
                    relative=Path(values[2]).relative_to(args.native.parent.parent/'compact_l1')
                    values[2]=str(root/'data_openBB/compact_l1'/relative)
                    transformed.append(values);count+=1
                c.executemany('INSERT INTO l1_compaction_segments VALUES(?,?,?,?,?,?,?,?,?,?,?)',transformed)
        save(args.output/'source_cohort.json',dict(native=str(args.native),segments=count,source_row_sha256=digest.hexdigest(),
            source_payloads_modified=False,scope='actual segment metadata and file identities, isolated enrollment component'))
    results=[]
    for variant in args.variants:
        code=args.baseline if variant=='baseline' else args.candidate
        database=args.workspace/(variant+'.sqlite3');shutil.copyfile(seed,database)
        source_db=args.workspace/(variant+'-source.sqlite3');endpoint=args.workspace/(variant+'.sock')
        log=(args.output/(variant+'_actor.log')).open('wb');start=time.perf_counter()
        actor=subprocess.Popen([sys.executable,str(code/'scripts/observe_monitor_sources.py'),'--root',str(root),
            '--database',str(source_db),'--socket',str(endpoint)],cwd=code,env=dict(os.environ,PYTHONPATH=str(code)),stdout=log,stderr=subprocess.STDOUT)
        try:
            while not endpoint.exists():
                if actor.poll() is not None:raise RuntimeError('isolated actor failed')
                time.sleep(.05)
            before=resource.getrusage(resource.RUSAGE_CHILDREN);started=time.perf_counter()
            target=args.output/(variant+'.json')
            command=[sys.executable,str(Path(__file__).resolve()),'--worker','--code-root',str(code),'--root',str(root),
                '--manifest',str(database),'--socket',str(endpoint),'--count',str(count),'--result',str(target)]
            with target.with_suffix('.log').open('wb') as stream:subprocess.run(command,cwd=code,env=dict(os.environ,PYTHONPATH=str(code)),stdout=stream,stderr=subprocess.STDOUT,check=True)
            after=resource.getrusage(resource.RUSAGE_CHILDREN);actor_state=process(actor.pid)
            result=json.loads(target.read_bytes());result.update(variant=variant,complete_wall_seconds=time.perf_counter()-start,
                producer_process_wall_seconds=time.perf_counter()-started,producer_process_cpu_seconds=after.ru_utime+after.ru_stime-before.ru_utime-before.ru_stime,
                actor=actor_state,source_index_bytes=source_db.stat().st_size)
            result['total_cpu_seconds']=result['producer_process_cpu_seconds']+actor_state['cpu_seconds']
            results.append(result);save(args.output/'results.json',dict(flows=results,scope='native-sized enrollment component, complete private readback and resident actor'))
            print(json.dumps(dict(variant=variant,wall=result['complete_wall_seconds'],cpu=result['total_cpu_seconds'])),flush=True)
        finally:
            last=resource.getrusage(resource.RUSAGE_CHILDREN);actor.terminate();actor.wait();usage=resource.getrusage(resource.RUSAGE_CHILDREN)
            save(args.output/(variant+'_actor_lifetime.json'),dict(complete_lifetime_cpu_seconds=usage.ru_utime+usage.ru_stime-last.ru_utime-last.ru_stime))
            log.close()
    if len(results)==2:
        a,b=results
        for key in ['source_owner_root','facts_root','path_root','declared_root','complete_private_readback','endpoint_statistics']:
            assert a[key]==b[key],key
    save(args.output/'results.json',dict(flows=results,all_canonical_values_and_roots_equal=True if len(results)==2 else None,
         scope='native-sized enrollment component; separate complete fixture workflow includes footer, SQL and public readback'))


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--worker',action='store_true')
    for name in ['native','baseline','candidate','workspace','output','code-root','root','manifest','socket','result','reuse-cohort','cohort-receipt']:
        p.add_argument('--'+name,type=Path)
    p.add_argument('--count',type=int)
    p.add_argument('--variants',nargs='+',choices=('baseline','incremental'),default=['baseline','incremental'])
    args=p.parse_args()
    for name,value in vars(args).items():
        if isinstance(value,Path):setattr(args,name,value.absolute())
    sys.path.insert(0,str(args.code_root or Path(__file__).resolve().parents[1]))
    if args.worker:worker(args)
    else:parent(args)
