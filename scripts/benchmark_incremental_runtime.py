#!/usr/bin/env python3
"""Real writer + resident observer + complete inventory/publish/readback A/B.

Engineering fixtures contain generated dates/numbers, never financial source
observations. Independent producer processes include imports and interpreter
startup in parent accounting. Actor startup, idle and all per-flow CPU are
reported separately and together. No production sources or caps are changed.
"""
from __future__ import annotations

import argparse
from datetime import date,datetime,UTC
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import socket
import sqlite3
import subprocess
import sys
import time


def encode(value):return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def sha(value):return hashlib.sha256(value).hexdigest()
def save(path,value):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_bytes(encode(value)+b'\n');path.chmod(0o600)


def proc(pid):
    stat=Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split();ticks=os.sysconf('SC_CLK_TCK')
    status=dict(line.split(':',1) for line in Path(f'/proc/{pid}/status').read_text().splitlines() if ':' in line)
    io=dict((key,int(value)) for key,value in (line.split(':') for line in Path(f'/proc/{pid}/io').read_text().splitlines()))
    return dict(cpu_seconds=(int(stat[11])+int(stat[12]))/ticks,rss_bytes=int(status['VmRSS'].split()[0])*1024,
                read_bytes=io['read_bytes'],write_bytes=io['write_bytes'],rchar=io['rchar'],wchar=io['wchar'])


def feature_file(root,index,columns,version=0):
    import pyarrow as pa
    import pyarrow.parquet as pq
    folder=root/'data_finlab/datasets';folder.mkdir(parents=True,exist_ok=True)
    rows=2 if not version else 3
    values={'date':[date(2026,1,i+1) for i in range(rows)]}
    values.update({f'f{index:05}_{n:03}':[float(index+n),None]+([float(version)] if version else []) for n in range(columns)})
    path=folder/f'{index:05}.parquet';temporary=path.with_suffix('.new')
    pq.write_table(pa.table(values),temporary,compression='zstd');os.replace(temporary,path)


def fixture(root,*,files,columns,receipts,incremental,finlab_public_receipts=False):
    wall,cpu=time.perf_counter(),time.process_time()
    for n in range(files):feature_file(root,n,columns)
    if finlab_public_receipts:
        # Exercise both date and public consumers of the same source receipt.
        # Wide source metadata is deliberately retained in the source fixture.
        for n in range(files):
            save(root/f'data_finlab/receipts/{n:05}.json',dict(dataset=f'price:fixture{n:05}',
                status='downloaded_unverified_for_pit',rows=2,rows_with_values=2,
                non_null_values=columns,parquet_path=f'datasets/{n:05}.parquet',
                source_index_dtype='datetime64[ns]',first_non_null_source_index='2026-01-01',
                last_non_null_source_index='2026-01-02',fetched_at_utc='2026-01-03T00:00:00+00:00',
                fields=[{'name':f'f{n:05}_{i:03}','type':'double','metadata':'engineering fixture'} for i in range(columns)]))
    save(root/'data_tw_shioaji_history/summary.json',{})
    save(root/'configs/data_product_granularities.json',{})
    index=root/'data_finlab/intraday/market_index.sqlite3';index.parent.mkdir(parents=True,exist_ok=True)
    with sqlite3.connect(index) as c:
        c.execute('CREATE TABLE partitions(kind TEXT,status TEXT,rows INTEGER,trade_date TEXT,symbol TEXT)')
    import pyarrow as pa
    import pyarrow.parquet as pq
    for provider in ('sponsor','complement'):
        base=root/'data_finmind'/provider;(base/'receipts').mkdir(parents=True);(base/'payloads').mkdir()
        c=sqlite3.connect(base/'queue.sqlite3');c.execute('PRAGMA journal_mode=WAL')
        c.execute('CREATE TABLE tasks(dataset TEXT NOT NULL,data_id TEXT NOT NULL,partition TEXT NOT NULL,kind TEXT NOT NULL,'
                  'priority INTEGER NOT NULL,state TEXT NOT NULL,next_attempt_at_utc TEXT,last_attempt_at_utc TEXT,'
                  'rows INTEGER NOT NULL DEFAULT 0,bytes INTEGER NOT NULL DEFAULT 0,first_data_date TEXT,last_data_date TEXT,receipt_path TEXT,error_code TEXT,'
                  'PRIMARY KEY(dataset,data_id,partition))')
        records=[]
        for n in range(receipts):
            pq.write_table(pa.table({'date':[date(2026,1,1),date(2026,1,2)],'value':[float(n),None]}),base/f'payloads/{n}.parquet')
            save(base/f'receipts/{n}.json',{'parquet_path':f'payloads/{n}.parquet'})
            records.append(('TaiwanStockPrice',str(n),'p','history',1,'complete',None,None,2,0,'2026-01-01','2026-01-02',f'receipts/{n}.json',None))
        c.executemany('INSERT INTO tasks VALUES('+','.join('?' for _ in range(14))+')',records);c.commit()
        if incremental:
            from downloader.finmind_monitor_contributions import install_journal
            install_journal(c);c.commit()
        c.close()
    return dict(wall_seconds=time.perf_counter()-wall,cpu_seconds=time.process_time()-cpu,files=files,unique_fields=files*columns+1,
                finmind_receipts=2*receipts,source='generated_engineering_fixture')


def mutate(args):
    root=args.root
    if args.mode=='unchanged':return
    if args.mode=='queue':
        for provider in ('sponsor','complement'):
            with sqlite3.connect(root/'data_finmind'/provider/'queue.sqlite3') as c:
                c.execute('UPDATE tasks SET rows=rows+1 WHERE CAST(data_id AS INTEGER)<1000')
        return
    import pyarrow.parquet as pq
    def change(index):
        path=root/'data_finlab/datasets'/f'{index:05}.parquet'
        version=0 if path.exists() and pq.ParquetFile(path).metadata.num_rows==3 else 1
        feature_file(root,index,args.columns,version)
    if args.mode in ('sparse','burst'):
        for n in range(24 if args.mode=='burst' else 1):change(0)
    elif args.mode=='grow':feature_file(root,args.files+args.repeat,args.columns,args.repeat+1)
    elif args.mode=='broad':
        for n in range(min(args.files,300)):change(n)
    if args.mode in ('sparse','burst','grow'):
        import pyarrow as pa
        import pyarrow.parquet as pq
        for provider in ('sponsor','complement'):
            base=root/'data_finmind'/provider;target=base/'payloads/0.parquet';temporary=target.with_suffix('.new')
            count=2 if pq.ParquetFile(target).metadata.num_rows==3 else 3
            pq.write_table(pa.table({'date':[date(2026,1,i+1) for i in range(count)],'value':[0.,None]+([1.] if count==3 else [])}),temporary)
            os.replace(temporary,target)
            with sqlite3.connect(base/'queue.sqlite3') as c:
                c.execute("UPDATE tasks SET rows=?,last_data_date=? WHERE data_id='0'",(count,f'2026-01-{count:02}'))
                if args.mode=='grow':
                    number=c.execute('SELECT MAX(CAST(data_id AS INTEGER))+1 FROM tasks').fetchone()[0]
                    pq.write_table(pa.table({'date':[date(2026,1,1),date(2026,1,2)],'value':[0.,1.]}),base/f'payloads/{number}.parquet')
                    save(base/f'receipts/{number}.json',{'parquet_path':f'payloads/{number}.parquet'})
                    c.execute('INSERT INTO tasks VALUES('+','.join('?' for _ in range(14))+')',
                        ('TaiwanStockPrice',str(number),'p','history',1,'complete',None,None,2,0,'2026-01-01','2026-01-02',f'receipts/{number}.json',None))


def worker(args):
    os.environ['STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET']=str(args.socket)
    os.environ['STOCKAGENT_BAR_CACHE_FORMAT']='sqlite_v1'
    if args.variant=='incremental' or args.baseline_incremental:os.environ['STOCKAGENT_FINMIND_MONITOR_EVENTS']='1'
    else:os.environ.pop('STOCKAGENT_FINMIND_MONITOR_EVENTS',None)
    from stockagent.live.data_monitor_inventory import InventorySnapshot,build_record_inventory
    from scripts import snapshot_data_refresh_services as owner
    from stockagent.live.data_monitor_dashboard import feature_source_metadata_sha256
    from stockagent.live.data_monitor_feature_projection import read_feature_snapshot
    from stockagent.live.source_event_consumers import acknowledge
    owner.REPO_ROOT=args.root
    wall=time.perf_counter();cpu_started=time.process_time();stages={};cpu_stages={};snapshot=InventorySnapshot(args.root)
    kw=dict(refresh=True,snapshot=snapshot,capture_features=True,incremental_store=True,incremental_metadata=True,incremental_stats=True,incremental_schemas=True)
    if args.variant=='incremental' or args.baseline_incremental:kw['incremental_headers']=True
    records=build_record_inventory(args.root,**kw);stages['record']=time.perf_counter()-wall
    cpu_stages['record']=time.process_time()-cpu_started
    output=args.root/'artifacts/live/data_monitor/public_status.json'
    bar_start=time.perf_counter();bar_cpu=time.process_time()
    bars=owner._catalog_snapshot(output,name='bar',builder=owner.build_bar_inventory,observed=datetime(2026,1,5,tzinfo=UTC),
                                audit_seconds=30.,record_inventory=records,inventory_snapshot=snapshot)
    stages['bar']=time.perf_counter()-bar_start
    cpu_stages['bar']=time.process_time()-bar_cpu
    if bars['collection']['source_errors']:raise ValueError(bars['collection'])
    status={'sources':[]};metadata=feature_source_metadata_sha256(status,snapshot.selected)
    complete_status=None
    if args.finlab_public_receipts:
        public_start=time.perf_counter();public_cpu=time.process_time()
        from stockagent.live import data_monitor_dashboard as dashboard
        options=dict(now=datetime(2026,1,5,tzinfo=UTC),refresh_services={},shioaji_status={},openbb_status={},
                     record_inventory=records,bar_inventory=bars,tick_inventory={})
        import inspect
        if 'finlab_receipts' in inspect.signature(dashboard.build_data_monitor_public_status).parameters:
            options['finlab_receipts']=getattr(snapshot,'finlab_receipts',None)
        complete_status=dashboard.build_data_monitor_public_status(args.root,**options)
        owner._atomic_json(output,complete_status,compact=True)
        if json.loads(output.read_bytes())!=complete_status:raise ValueError('complete public status readback differs')
        stages['complete_public_status']=time.perf_counter()-public_start
        cpu_stages['complete_public_status']=time.process_time()-public_cpu
    feature_start=time.perf_counter();feature_cpu=time.process_time();features=output.with_name('feature_inventory.json')
    publication=owner.publish_feature_inventory_snapshot(args.root,features,snapshot=snapshot,public_status=status,
                 feature_revision=records['feature_revision'],source_metadata_sha256=metadata,
                 expected_source_observation_root=records['source_observation_root'],factored=True)
    stages['feature_publish']=time.perf_counter()-feature_start
    cpu_stages['feature_publish']=time.process_time()-feature_cpu
    read_start=time.perf_counter();read_cpu=time.process_time();full=read_feature_snapshot(features)
    public=json.loads(full.body)
    # Export, durable write, actual complete read and parse are in the timing.
    export=features.with_name('complete_public_readback.json')
    with export.open('wb') as stream:stream.write(full.body);stream.flush();os.fsync(stream.fileno())
    read_body=export.read_bytes()
    if read_body!=full.body:raise ValueError('complete public readback differs')
    checked=json.loads(read_body)
    logical={'datasets':records['datasets'],'fields':checked['rows'],'bars':bars['groups']}
    if complete_status is not None:
        # Keep all raw public values above. Wall-clock telemetry cannot be an
        # A/B logical-value oracle; exclude only this measured duration.
        compared_status={**complete_status,'bar_inventory':{
            **complete_status['bar_inventory'],'collection':{
                key:value for key,value in complete_status['bar_inventory']['collection'].items()
                if key!='cold_work_seconds'}}}
        logical['complete_public_status']=compared_status
    digest=sha(encode(logical))
    stages['full_readback_and_comparison']=time.perf_counter()-read_start
    cpu_stages['full_readback_and_comparison']=time.process_time()-read_cpu
    ack=acknowledge(snapshot.source_frame,['record','features','dates'])
    if snapshot.source_frame:snapshot.source_frame.close()
    if getattr(snapshot,'record_frame',None):snapshot.record_frame.close()
    value=dict(variant=args.variant,mode=args.mode,repeat=args.repeat,wall_inside_after_imports=time.perf_counter()-wall,stages=stages,cpu_stages=cpu_stages,
               fields=len(checked['rows']),logical_sha256=digest,full_public_sha256=sha(read_body),full_public_bytes=len(read_body),
               bar_collection=bars['collection'],record_audit=records.get('event_record_audit'),record_timing=records.get('timing_ms'),
               publication=publication,source_ack=ack,peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024)
    save(args.result,value)


def child(args,code,root,endpoint,variant,mode,repeat,phase,result):
    command=[sys.executable,str(Path(__file__).resolve()),'--phase',phase,'--code-root',str(code),'--root',str(root),'--socket',str(endpoint),
             '--variant',variant,'--mode',mode,'--repeat',str(repeat),'--files',str(args.files),'--columns',str(args.columns),'--result',str(result)]
    if args.baseline_incremental:command.append('--baseline-incremental')
    if args.finlab_public_receipts:command.append('--finlab-public-receipts')
    env=dict(os.environ,PYTHONPATH=str(code))
    start=time.perf_counter();before=resource.getrusage(resource.RUSAGE_CHILDREN)
    with result.with_suffix('.log').open('wb') as stream:
        subprocess.run(command,cwd=code,env=env,stdout=stream,stderr=subprocess.STDOUT,check=True)
    after=resource.getrusage(resource.RUSAGE_CHILDREN)
    return dict(wall_seconds=time.perf_counter()-start,cpu_seconds=(after.ru_utime+after.ru_stime)-(before.ru_utime+before.ru_stime),
                input_blocks=after.ru_inblock-before.ru_inblock,output_blocks=after.ru_oublock-before.ru_oublock)


def start_notified_observer(code,root,endpoint,log,*,reconcile):
    """Use the same READY notification as systemd; avoid spawning probe loops."""
    address=endpoint.with_name('notify.sock')
    if address.exists():raise ValueError('retained benchmark notification socket')
    channel=socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM);channel.bind(str(address));channel.settimeout(.5)
    command=[sys.executable,str(code/'scripts/observe_monitor_sources.py'),'--root',str(root),
             '--database',str(root/'source_events.sqlite3'),'--socket',str(endpoint)]
    if reconcile:command.append('--reconcile')
    p=None
    try:
        p=subprocess.Popen(command,cwd=code,env=dict(os.environ,PYTHONPATH=str(code),NOTIFY_SOCKET=str(address)),
                           stdout=log,stderr=subprocess.STDOUT)
        deadline=time.monotonic()+300
        while time.monotonic()<deadline:
            if p.poll() is not None:raise RuntimeError('fixture observer exited before READY')
            try:message=channel.recv(65536)
            except socket.timeout:continue
            if b'READY=1' in message.splitlines():return p
        raise TimeoutError('fixture observer readiness timeout')
    except BaseException:
        if p is not None and p.poll() is None:p.terminate();p.wait(timeout=30)
        raise
    finally:
        channel.close();address.unlink()


def main(args):
    out=args.output;out.mkdir(parents=True,exist_ok=True)
    manifest=json.loads((args.source_manifest or out/'baseline_source_manifest.json').read_bytes())['files'];baseline=out/'baseline_runtime'
    if not baseline.exists():
        for name in manifest:
            source=args.baseline/name
            if not source.is_file():continue
            target=baseline/name;target.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(source,target)
    args.baseline=baseline
    frozen=out/'candidate_runtime'
    if not frozen.exists():
        names=set(manifest)
        for folder in ('scripts','stockagent','downloader','test'):
            names.update(str(p.relative_to(args.candidate)) for p in (args.candidate/folder).rglob('*.py'))
        for name in names:
            source=args.candidate/name
            if not source.is_file():continue
            target=frozen/name;target.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(source,target)
    args.candidate=frozen
    save(out/'code_sha256.json',{variant:{str(p.relative_to(code)):sha(p.read_bytes()) for folder in ('scripts','stockagent','downloader')
                               for p in (code/folder).rglob('*.py')}
                            for variant,code in (('baseline',args.baseline),('incremental',args.candidate))})
    actors={};results=[];preparation={};parent_cpu=time.process_time();all_start=time.perf_counter()
    args.workspace.mkdir(parents=True,exist_ok=True)
    try:
        for variant,code in (('baseline',args.baseline),('incremental',args.candidate)):
            root=args.workspace/variant
            if args.reuse_workspace:
                if not root.is_dir():raise ValueError('retained engineering fixture missing')
                preparation[variant]={'state':'retained_engineering_fixture','initial_file_count':args.files}
            else:
                if root.exists():raise ValueError('benchmark fixture exists; choose a fresh workspace')
                preparation[variant]=fixture(root,files=args.files,columns=args.columns,receipts=args.receipts,incremental=False,
                    finlab_public_receipts=args.finlab_public_receipts)
                if variant=='incremental' or args.baseline_incremental:
                    preparation[variant]['source_capture_setup']=child(args,code,root,root/'source.sock',variant,'cold',0,'setup',out/(variant+'_capture_setup.json'))
            endpoint=root/'source.sock';log=(out/(variant+'_actor.log')).open('wb')
            actor_start=time.perf_counter()
            p=start_notified_observer(code,root,endpoint,log,reconcile=args.reuse_workspace)
            actors[variant]=(p,log,root,code,endpoint)
            # Readiness is a real protocol barrier, not socket path existence.
            probe=out/(variant+'_ready.json')
            r=child(args,code,root,endpoint,variant,'unchanged',0,'ready',probe)
            initial=proc(p.pid)
            preparation[variant]['actor_startup']={'wall_seconds':time.perf_counter()-actor_start,**initial}
            phase=('initial_recovery' if args.recovery_trials else 'recovery') if args.reuse_workspace else 'cold'
            before=proc(p.pid);target=out/(variant+'_'+phase+'.json')
            flow=child(args,code,root,endpoint,variant,phase,0,'worker',target);after=proc(p.pid)
            value=json.loads(target.read_bytes());value.update(flow=flow,actor_delta={key:after[key]-before[key] for key in before if key!='rss_bytes'},actor_rss_bytes=after['rss_bytes'])
            value['total_cpu_seconds']=flow['cpu_seconds']+value['actor_delta']['cpu_seconds'];results.append(value)
            save(out/'full_workflow_results.json',{'preparation':preparation,'flows':results})
        for mode in args.modes:
            repeats={'baseline':0,'incremental':0}
            for variant in ('baseline','incremental','incremental','baseline'):
                p,log,root,code,endpoint=actors[variant];repeat=repeats[variant];repeats[variant]+=1
                before=proc(p.pid);start=time.perf_counter()
                writer=child(args,code,root,endpoint,variant,mode,repeat,'mutate',out/f'{mode}_{repeat}_{variant}_writer.json')
                target=out/f'{mode}_{repeat}_{variant}.json';flow=child(args,code,root,endpoint,variant,mode,repeat,'worker',target);after=proc(p.pid)
                value=json.loads(target.read_bytes());value.update(writer=writer,flow=flow,end_to_end_wall_seconds=time.perf_counter()-start,
                    actor_delta={key:after[key]-before[key] for key in before if key!='rss_bytes'},actor_rss_bytes=after['rss_bytes'])
                value['total_cpu_seconds']=flow['cpu_seconds']+writer['cpu_seconds']+value['actor_delta']['cpu_seconds'];results.append(value)
                save(out/'full_workflow_results.json',{'preparation':preparation,'flows':results})
                print(json.dumps({'variant':variant,'mode':mode,'repeat':repeat,'wall':value['end_to_end_wall_seconds'],'cpu_all':value['total_cpu_seconds']}),flush=True)
        # Real same-code recovery after both variants have committed their own
        # initial state. Include shutdown, readiness clients, re-enrollment and
        # the complete producer/readback; never compare a warm flow to restart.
        recovery_repeats={'baseline':0,'incremental':0}
        for variant in ('baseline','incremental','incremental','baseline')*args.recovery_trials:
            p,log,root,code,endpoint=actors[variant];repeat=recovery_repeats[variant];recovery_repeats[variant]+=1
            start=time.perf_counter();final=proc(p.pid);children=resource.getrusage(resource.RUSAGE_CHILDREN)
            p.terminate();p.wait(timeout=30);after_shutdown=resource.getrusage(resource.RUSAGE_CHILDREN);log.close()
            lifetime=(after_shutdown.ru_utime+after_shutdown.ru_stime)-(children.ru_utime+children.ru_stime)
            shutdown_cpu=max(0.,lifetime-final['cpu_seconds'])
            save(out/f'{variant}_before_recovery_{repeat}_actor_lifetime.json',
                 {**final,'complete_lifetime_cpu_seconds':lifetime,'shutdown_cpu_seconds_approx':shutdown_cpu})
            log=(out/f'{variant}_recovery_{repeat}_actor.log').open('wb');actor_start=time.perf_counter()
            p=start_notified_observer(code,root,endpoint,log,reconcile=True)
            actors[variant]=(p,log,root,code,endpoint)
            ready=child(args,code,root,endpoint,variant,'recovery',repeat,'ready',out/f'{variant}_recovery_{repeat}_ready.json')
            ready_cpu=ready['cpu_seconds'];ready_attempts=1
            enrollment={'wall_seconds':time.perf_counter()-actor_start,**proc(p.pid),
                        'readiness_client_cpu_seconds':ready_cpu,'readiness_attempts':ready_attempts}
            target=out/f'recovery_{repeat}_{variant}.json'
            flow=child(args,code,root,endpoint,variant,'recovery',repeat,'worker',target);after=proc(p.pid)
            value=json.loads(target.read_bytes());value.update(flow=flow,actor_startup=enrollment,
                actor_delta={k:v for k,v in after.items() if k!='rss_bytes'},actor_rss_bytes=after['rss_bytes'],
                end_to_end_wall_seconds=time.perf_counter()-start,previous_actor_shutdown_cpu_seconds=shutdown_cpu,
                total_cpu_seconds=flow['cpu_seconds']+after['cpu_seconds']+ready_cpu+shutdown_cpu)
            results.append(value);save(out/'full_workflow_results.json',{'preparation':preparation,'flows':results})
            print(json.dumps({'variant':variant,'mode':'recovery','repeat':repeat,'wall':value['end_to_end_wall_seconds'],
                              'cpu_all':value['total_cpu_seconds']}),flush=True)
        before={name:proc(value[0].pid) for name,value in actors.items()};time.sleep(10)
        idle={name:{key:proc(value[0].pid)[key]-before[name][key] for key in before[name] if key!='rss_bytes'} for name,value in actors.items()}
        compared={}
        for value in results:
            key=(value['mode'],value['repeat']);previous=compared.setdefault(key,value['logical_sha256'])
            if value['logical_sha256']!=previous:raise ValueError('full logical readback A/B differs: '+repr(key))
        total=dict(preparation=preparation,flows=results,idle_10_seconds=idle,all_logical_values_equal=True,
                   scope='real generated files, true resident actor, fresh writers/producers, complete public readback; native production observation is separate',
                   wall_seconds=time.perf_counter()-all_start,parent_cpu_seconds=time.process_time()-parent_cpu)
        save(out/'full_workflow_results.json',total)
    finally:
        for variant,(p,log,root,code,endpoint) in actors.items():
            try:
                final=proc(p.pid);old=resource.getrusage(resource.RUSAGE_CHILDREN);end_started=time.perf_counter()
                p.terminate();p.wait(timeout=30);new=resource.getrusage(resource.RUSAGE_CHILDREN)
                total_cpu=(new.ru_utime+new.ru_stime)-(old.ru_utime+old.ru_stime)
                save(out/(variant+'_actor_lifetime.json'),{**final,'complete_lifetime_cpu_seconds':total_cpu,
                     'shutdown_cpu_seconds_approx':total_cpu-final['cpu_seconds'],'shutdown_wall_seconds':time.perf_counter()-end_started})
            finally:log.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--phase',default='parent',choices=('parent','worker','mutate','ready','setup'))
    for name in ('code-root','root','socket','result','workspace','output','baseline','candidate'):parser.add_argument('--'+name,type=Path)
    parser.add_argument('--source-manifest',type=Path)
    parser.add_argument('--reuse-workspace',action='store_true',help='Explicitly re-enroll the stopped fixture actor; retain and measure the complete recovery flow.')
    parser.add_argument('--baseline-incremental',action='store_true',help='Compare two incremental implementations instead of the legacy full baseline.')
    parser.add_argument('--recovery-trials',type=int,choices=range(0,5),default=0,
                        help='Additional complete ABBA blocks with actual same-code observer restarts.')
    parser.add_argument('--finlab-public-receipts',action='store_true',help='Include FinLab receipts and complete public status publication/readback in each flow.')
    parser.add_argument('--variant',choices=('baseline','incremental'));parser.add_argument('--mode',default='unchanged')
    parser.add_argument('--repeat',type=int,default=0);parser.add_argument('--files',type=int,default=1800)
    parser.add_argument('--columns',type=int,default=50);parser.add_argument('--receipts',type=int,default=1200)
    parser.add_argument('--modes',nargs='*',choices=('unchanged','sparse','grow','broad','burst','queue'),default=['unchanged','sparse','grow','broad','burst'])
    args=parser.parse_args()
    for name,value in vars(args).items():
        if isinstance(value,Path):setattr(args,name,value.absolute())
    if args.code_root:sys.path.insert(0,str(args.code_root))
    else:sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
    if args.phase=='worker':worker(args)
    elif args.phase=='mutate':mutate(args)
    elif args.phase=='ready':
        from stockagent.live.source_event_index import SourceFrame
        with SourceFrame.live(args.root,args.socket) as frame:save(args.result,frame.head)
    elif args.phase=='setup':
        from downloader.finmind_monitor_contributions import install_journal
        for provider in ('sponsor','complement'):
            with sqlite3.connect(args.root/'data_finmind'/provider/'queue.sqlite3') as c:install_journal(c)
        save(args.result,{'source_capture_installed':True,'code_root':str(args.code_root)})
    else:main(args)
