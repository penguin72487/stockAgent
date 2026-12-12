#!/usr/bin/env python3
"""Complete OpenBB maintenance + full SQL readback, including resident actor.

Generated engineering Parquet/task/member fixtures are independent of native
archives. Both arms run canonical source, footer, pending, view and status
owners; only the new arm enables segment event proofs. Setup/cold/idle costs
are retained, as are every query result, source hash and negative trial.
"""
from datetime import datetime,UTC,date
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


def save(path,value):
    path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(value,ensure_ascii=False,sort_keys=True,indent=2)+'\n');path.chmod(0o600)
def sha(value):return hashlib.sha256(value).hexdigest()
def proc(pid):
    fields=Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()
    status=dict(line.split(':',1) for line in Path(f'/proc/{pid}/status').read_text().splitlines() if ':' in line)
    io={key:int(n) for key,n in (line.split(':') for line in Path(f'/proc/{pid}/io').read_text().splitlines())}
    return dict(cpu_seconds=(int(fields[11])+int(fields[12]))/os.sysconf('SC_CLK_TCK'),rss_bytes=int(status['VmRSS'].split()[0])*1024,
                read_bytes=io['read_bytes'],write_bytes=io['write_bytes'])


def fixture(root,n,grouped=False):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from downloader.download_openbb_archive import Manifest,DownloadTask,TaskResult
    from scripts import compact_openbb_l1 as compactor
    output=root/'data_openBB';state=output/'_state/openbb_archive.sqlite3'
    output.mkdir(parents=True);seed=output/'seed.parquet'
    pq.write_table(pa.table({'date':[date(2026,1,1),date(2026,1,2)],'value':[1.,2.]}),seed,compression='zstd')
    endpoint=compactor.SCHEMA_GROUPED_ENDPOINT if grouped else 'equity.price.historical';now=datetime.now(UTC).isoformat()
    task=DownloadTask(task_id='template',endpoint=endpoint,category='equity',scope_key='template',kwargs={'symbol':'template'},
                      providers=('yfinance',),output_path=str(seed))
    m=Manifest(state);m.upsert_tasks([task],plan_token='fixture-plan');m.set_meta_value('active_plan_token','fixture-plan');m.claim([task]);m.complete(TaskResult(task,'success','yfinance',2,str(seed),1));m.close()
    c=compactor._open_manifest(state)
    source=c.execute("SELECT * FROM tasks WHERE task_id='template'");columns=[value[0] for value in source.description];sample=list(source.fetchone())
    c.execute("DELETE FROM tasks WHERE task_id='template'");c.commit()
    metadata=pq.ParquetFile(seed).metadata
    schema=pq.ParquetFile(seed).schema_arrow.remove_metadata();fingerprint=sha(schema.serialize().to_pybytes());size=seed.stat().st_size
    uncompressed=sum(metadata.row_group(i).total_byte_size for i in range(metadata.num_row_groups))
    src=output/'source';dst=compactor._segment_output(output,endpoint,'').parent;src.mkdir();dst.mkdir(parents=True)
    tasks=[];segments=[];members=[]
    for i in range(n):
        identity=sha(f'fixture-{i}'.encode());segment_id=identity[:24]
        source_path=src/f'{identity}.parquet';target=dst/f'segment-{segment_id}.parquet'
        shutil.copyfile(seed,source_path);shutil.copyfile(seed,target)
        row=sample.copy()
        for key,value in dict(task_id=identity,scope_key=str(i),kwargs_json=json.dumps({'symbol':str(i)}),output_path=str(source_path),updated_at=now).items():row[columns.index(key)]=value
        tasks.append(row)
        segments.append((segment_id,endpoint,str(target),sha(identity.encode()),1,2,size,uncompressed,2,size,1,fingerprint,'date','2026-01-01','2026-01-02','zstd','success',None,now,now))
        members.append((identity,endpoint,segment_id,str(source_path),2,size,uncompressed,source_path.stat().st_mtime_ns,now))
    with c:
        c.executemany('INSERT INTO tasks('+','.join(columns)+') VALUES('+','.join('?' for _ in columns)+')',tasks)
        c.executemany('INSERT INTO l1_compaction_segments VALUES('+','.join('?' for _ in segments[0])+')',segments)
        c.executemany('INSERT INTO l1_compaction_members VALUES('+','.join('?' for _ in members[0])+')',members)
    c.close();return {'segments':n,'source_tasks':n,'expected_rows':2*n,'expected_sum':3*n,'source':'generated_engineering_fixture'}


def grow_fixture(args):
    import pyarrow.parquet as pq
    from scripts import compact_openbb_l1 as compactor
    output=args.root/'data_openBB';seed=output/'seed.parquet'
    endpoint=compactor.SCHEMA_GROUPED_ENDPOINT if args.grouped_sec else 'equity.price.historical'
    identity=sha(f'fixture-{args.segments+args.repeat}'.encode());segment_id=identity[:24]
    source_path=output/'source'/f'{identity}.parquet'
    target=compactor._segment_output(output,endpoint,segment_id)
    shutil.copyfile(seed,source_path);shutil.copyfile(seed,target)
    now=datetime.now(UTC).isoformat();size=seed.stat().st_size
    with pq.ParquetFile(seed) as p:
        fingerprint=sha(p.schema_arrow.remove_metadata().serialize().to_pybytes())
        uncompressed=sum(p.metadata.row_group(i).total_byte_size for i in range(p.metadata.num_row_groups))
    c=compactor._open_manifest(output/'_state/openbb_archive.sqlite3')
    cursor=c.execute('SELECT * FROM tasks LIMIT 1');columns=[v[0] for v in cursor.description];row=list(cursor.fetchone())
    for key,value in dict(task_id=identity,scope_key=identity,kwargs_json=json.dumps({'symbol':identity}),output_path=str(source_path),updated_at=now).items():row[columns.index(key)]=value
    with c:
        c.execute('INSERT INTO tasks('+','.join(columns)+') VALUES('+','.join('?' for _ in columns)+')',row)
        c.execute('INSERT INTO l1_compaction_segments VALUES('+','.join('?' for _ in range(20))+')',
            (segment_id,endpoint,str(target),sha(identity.encode()),1,2,size,uncompressed,2,size,1,fingerprint,'date','2026-01-01','2026-01-02','zstd','success',None,now,now))
        c.execute('INSERT INTO l1_compaction_members VALUES('+','.join('?' for _ in range(9))+')',
            (identity,endpoint,segment_id,str(source_path),2,size,uncompressed,source_path.stat().st_mtime_ns,now))
    c.close()


def pipeline(args):
    from scripts import compact_openbb_l1 as compactor
    from scripts.openbb_l1_metadata_proof import MetadataProofCache
    from scripts.openbb_l1_status_counts import install_member_count_proof,baseline_member_count_proof
    from scripts.openbb_l1_unassigned_index import install_unassigned_index,baseline_unassigned_index
    import duckdb
    output=args.root/'data_openBB';state=output/'_state/openbb_archive.sqlite3';os.chdir(args.root)
    c=compactor._open_manifest(state);events=None;stages={};started=time.perf_counter()
    try:
        if args.variant=='incremental' or args.baseline_incremental:
            from scripts.openbb_l1_segment_events import SegmentEvents
            events=SegmentEvents(c,repository=args.root,output_dir=output,socket_path=args.socket,
                contract=compactor._segment_event_contract(len(os.sched_getaffinity(0)),'-1',args.grouped_sec))
        metadata_args={'lazy':True,'event_bound':events.contract} if events is not None else {}
        metadata=MetadataProofCache(c,contract=f'{compactor.DERIVATIVE_METADATA_AUDIT_POLICY}:{compactor.SCHEMA_IDENTITY_REVISION}',**metadata_args)
        view_proofs={} if args.grouped_sec else None
        if events is not None and view_proofs is not None:view_proofs=compactor.EventViewProofs(events,metadata)
        install_member_count_proof(c);install_unassigned_index(c)
        plan=compactor.prepare_source_audit(c,state,contract_fingerprint=compactor._source_audit_fingerprint(),count_plan_changes=True,
                                           force_full=args.mode=='cold',incremental_only=args.mode!='cold')
        if plan.mode=='repair_required':raise RuntimeError(plan.reason)
        baseline_member_count_proof(c);baseline_unassigned_index(c)
        report={};source_audit={}
        incremental_args={'segment_events':events} if events is not None else {}
        stale,count=compactor._mark_stale_segments(c,(),changed_task_ids=plan.task_ids if plan.mode=='incremental' else None,
                    metadata_proofs=metadata,view_proofs=view_proofs,timing=stages,metadata_audit=report,**incremental_args)
        if count:raise AssertionError('fixture metadata became stale')
        compactor.finish_source_audit(c,state,plan)
        shards=compactor._load_unassigned_shards(c,(),limit=32768,show_progress=False,incremental_index=True)
        if shards:raise AssertionError('fixture has unassigned sources')
        view_audit={};before=time.perf_counter()
        views,deferred,seconds,actions=compactor._publish_views(c,output/'openbb_l1.duckdb',threads=len(os.sched_getaffinity(0)),memory_limit='-1',
                                  incremental_view_publication=True,publication_proof_audit=view_audit,
                                  schema_grouped_sec_views=args.grouped_sec,view_proofs=view_proofs,**incremental_args)
        stages['views']=time.perf_counter()-before
        status=compactor._write_status(c,output,(),stale_segments=0,new_segments=0,deferred_query_views=deferred,
                    incremental_member_counts=True,incremental_task_counts=True,**incremental_args,
                    derivative_metadata_audit=report,view_endpoint_actions=actions)
        before=time.perf_counter()
        with duckdb.connect(str(output/'openbb_l1.duckdb'),read_only=True,config={'threads':len(os.sched_getaffinity(0)),'memory_limit':'-1'}) as d:
            catalog=d.execute('SELECT * FROM l1_catalog ORDER BY endpoint').fetchall()
            endpoint=compactor.SCHEMA_GROUPED_ENDPOINT if args.grouped_sec else 'equity.price.historical'
            query=d.execute('SELECT COUNT(*),SUM(value),MIN(date),MAX(date) FROM '+compactor._view_name(endpoint)).fetchall()
        import pyarrow.parquet as pq
        public_status=pq.read_table(output/'catalog/l1_compaction_status.parquet').to_pylist()
        segments=args.segments+(args.repeat+1 if args.mode=='grow' else 0)
        if query[0][:2]!=(2*segments,float(3*segments)):raise AssertionError(query)
        logical=dict(query=[[str(value) if isinstance(value,date) else value for value in row] for row in query],
                     counts={k:status[k] for k in ('compacted_files','compacted_rows','success_files','success_rows','active_segments','pending_files','pending_rows')})
        save(args.result.with_suffix('.readback.json'),dict(query=logical['query'],status=public_status,catalog=[list(row) for row in catalog]))
        # Actual serialized readback is checked, including every catalog row.
        if json.loads(args.result.with_suffix('.readback.json').read_bytes())['query']!=logical['query']:raise ValueError('SQL/public readback changed')
        stages['full_sql_public_readback']=time.perf_counter()-before
        save(args.result,dict(variant=args.variant,mode=args.mode,repeat=args.repeat,stages=stages,wall_inside=time.perf_counter()-started,
             logical=logical,logical_sha256=sha(json.dumps(logical,sort_keys=True).encode()),metadata=report,view_proof=view_audit,
             source_mode=plan.mode,source_changes=len(plan.task_ids),peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024))
    finally:
        if events:events.close()
        c.close()


def child(args,code,root,endpoint,variant,mode,repeat,phase,result):
    command=[sys.executable,str(Path(__file__).resolve()),'--phase',phase,'--code-root',str(code),'--root',str(root),'--socket',str(endpoint),
             '--variant',variant,'--mode',mode,'--repeat',str(repeat),'--segments',str(args.segments),'--result',str(result)]
    if args.grouped_sec:command.append('--grouped-sec')
    if args.baseline_incremental:command.append('--baseline-incremental')
    before=resource.getrusage(resource.RUSAGE_CHILDREN);started=time.perf_counter()
    with result.with_suffix('.log').open('wb') as stream:subprocess.run(command,cwd=code,env=dict(os.environ,PYTHONPATH=str(code)),stdout=stream,stderr=subprocess.STDOUT,check=True)
    after=resource.getrusage(resource.RUSAGE_CHILDREN)
    return dict(wall_seconds=time.perf_counter()-started,cpu_seconds=after.ru_utime+after.ru_stime-before.ru_utime-before.ru_stime,
                input_blocks=after.ru_inblock-before.ru_inblock,output_blocks=after.ru_oublock-before.ru_oublock)


def parent(args):
    args.output.mkdir(parents=True,exist_ok=False);actors={};results=[];preparation={}
    save(args.output/'code_sha256.json',{variant:{str(p.relative_to(code)):sha(p.read_bytes()) for folder in ('scripts','stockagent','downloader')
         for p in (code/folder).rglob('*.py')} for variant,code in (('baseline',args.baseline),('incremental',args.candidate))})
    try:
        for variant,code in (('baseline',args.baseline),('incremental',args.candidate)):
            root=args.workspace/variant;wall,cpu=time.perf_counter(),time.process_time()
            if args.reuse_workspace:
                if not root.is_dir():raise ValueError('retained engineering fixture missing')
                preparation[variant]={'state':'retained_engineering_fixture','segments':args.segments}
            else:preparation[variant]=fixture(root,args.segments,args.grouped_sec)
            preparation[variant].update(wall_seconds=time.perf_counter()-wall,cpu_seconds=time.process_time()-cpu)
            endpoint=root/'source.sock';stream=(args.output/(variant+'_actor.log')).open('wb');started=time.perf_counter()
            p=subprocess.Popen([sys.executable,str(code/'scripts/observe_monitor_sources.py'),'--root',str(root),'--database',str(root/'source.sqlite3'),'--socket',str(endpoint),*(['--reconcile'] if args.reuse_workspace else [])],
                               cwd=code,env=dict(os.environ,PYTHONPATH=str(code)),stdout=stream,stderr=subprocess.STDOUT)
            actors[variant]=(p,stream,root,code,endpoint)
            probe_cpu=0.
            while True:
                if p.poll() is not None:raise ValueError('fixture actor exited')
                try:
                    probe=child(args,code,root,endpoint,variant,'cold',0,'ready',args.output/(variant+'_ready.json'))
                    probe_cpu+=probe['cpu_seconds'];break
                except subprocess.CalledProcessError:
                    if time.perf_counter()-started>300:raise
                    time.sleep(.02)
            preparation[variant]['actor_startup']={'wall_seconds':time.perf_counter()-started,'final_ready_probe_cpu_seconds':probe_cpu,**proc(p.pid)}
            for phase in (('recovery','warmup') if args.reuse_workspace else ('cold','warmup')):
                before=proc(p.pid);target=args.output/f'{variant}_{phase}.json'
                flow=child(args,code,root,endpoint,variant,phase,0,'pipeline',target);after=proc(p.pid)
                result=json.loads(target.read_bytes());result.update(flow=flow,actor_cpu_seconds=after['cpu_seconds']-before['cpu_seconds'],actor_rss_bytes=after['rss_bytes'])
                result['total_cpu_seconds']=flow['cpu_seconds']+result['actor_cpu_seconds'];results.append(result)
                save(args.output/'results.json',dict(preparation=preparation,flows=results))
        for mode in args.modes:
            repeat={'baseline':0,'incremental':0}
            for variant in ('baseline','incremental','incremental','baseline'):
                p,stream,root,code,endpoint=actors[variant];n=repeat[variant];repeat[variant]+=1
                before=proc(p.pid);wall=time.perf_counter()
                writer=child(args,code,root,endpoint,variant,mode,n,'mutate',args.output/f'{variant}_{mode}_{n}_writer.json')
                target=args.output/f'{variant}_{mode}_{n}.json';flow=child(args,code,root,endpoint,variant,mode,n,'pipeline',target);after=proc(p.pid)
                result=json.loads(target.read_bytes());result.update(writer=writer,flow=flow,end_to_end_wall_seconds=time.perf_counter()-wall,
                     actor_cpu_seconds=after['cpu_seconds']-before['cpu_seconds'],actor_rss_bytes=after['rss_bytes'])
                result['total_cpu_seconds']=writer['cpu_seconds']+flow['cpu_seconds']+result['actor_cpu_seconds'];results.append(result)
                save(args.output/'results.json',dict(preparation=preparation,flows=results))
                print(json.dumps({k:result[k] for k in ('variant','mode','repeat','end_to_end_wall_seconds','total_cpu_seconds')}),flush=True)
        compared={}
        for value in results:
            key=(value['mode'],value['repeat'])
            if compared.setdefault(key,value['logical_sha256'])!=value['logical_sha256']:
                raise ValueError('full SQL/public values differ between trials: '+repr(key))
        before={name:proc(value[0].pid) for name,value in actors.items()};time.sleep(10)
        save(args.output/'idle_10_seconds.json',{name:{key:proc(value[0].pid)[key]-before[name][key] for key in before[name] if key!='rss_bytes'} for name,value in actors.items()})
        save(args.output/'results.json',dict(preparation=preparation,flows=results,all_logical_values_equal=True))
    finally:
        for variant,(p,stream,root,code,endpoint) in actors.items():
            final=proc(p.pid);old=resource.getrusage(resource.RUSAGE_CHILDREN);started=time.perf_counter();p.terminate()
            try:
                p.wait(timeout=30);new=resource.getrusage(resource.RUSAGE_CHILDREN)
                total_cpu=new.ru_utime+new.ru_stime-old.ru_utime-old.ru_stime
                save(args.output/(variant+'_actor_lifetime.json'),{**final,'complete_lifetime_cpu_seconds':total_cpu,
                    'shutdown_cpu_seconds_approx':total_cpu-final['cpu_seconds'],'shutdown_wall_seconds':time.perf_counter()-started})
            except subprocess.TimeoutExpired:p.kill();p.wait();raise
            finally:stream.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--phase',default='parent',choices=('parent','pipeline','mutate','ready'))
    for key in ('code-root','root','socket','result','baseline','candidate','workspace','output'):parser.add_argument('--'+key,type=Path)
    parser.add_argument('--variant',choices=('baseline','incremental'));parser.add_argument('--segments',type=int,default=12000)
    parser.add_argument('--grouped-sec',action='store_true')
    parser.add_argument('--reuse-workspace',action='store_true')
    parser.add_argument('--baseline-incremental',action='store_true',help='Both arms use segment event proofs; isolate changes between incremental releases.')
    parser.add_argument('--modes',nargs='*',choices=('unchanged','touch','grow'),default=['unchanged','touch','grow'])
    parser.add_argument('--mode',default='unchanged');parser.add_argument('--repeat',type=int,default=0);args=parser.parse_args()
    for key in ('code_root','root','socket','result','baseline','candidate','workspace','output'):
        value=getattr(args,key)
        if value is not None:setattr(args,key,value.absolute())
    sys.path.insert(0,str(args.code_root or Path(__file__).resolve().parents[1]))
    if args.phase=='pipeline':pipeline(args)
    elif args.phase=='ready':
        from stockagent.live.source_event_index import SourceFrame
        with SourceFrame.live(args.root,args.socket) as frame:save(args.result,frame.head)
    elif args.phase=='mutate':
        if args.mode=='touch':
            from scripts import compact_openbb_l1 as compactor
            endpoint='regulators.sec.filing_headers' if args.grouped_sec else 'equity.price.historical'
            folder=compactor._segment_output(args.root/'data_openBB',endpoint,'').parent;path=next(folder.iterdir())
            os.utime(path,ns=(path.stat().st_atime_ns,time.time_ns()))
        elif args.mode=='grow':grow_fixture(args)
    else:parent(args)
