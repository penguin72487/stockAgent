#!/usr/bin/env python3
"""Frozen real date observations: complete private-cache update + full readback.

The fixture is the set of audited files in one retained cache, not a financial
rollup. Source identities/member identities are replayed; no provider SQL,
filesystem freshness, kernel observer or new date-column decoding is timed.
Every trial includes lock/read/build/write and complete logical cache readback.
First SQL/source/date-index enrollment is recorded separately, never hidden.
"""
import argparse
from datetime import UTC,datetime
import hashlib
import importlib.util
import json
import os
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
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
from stockagent import private_json
from stockagent.live import bar_inventory as bars
from stockagent.live.incremental_kv_cache import IncrementalCache,read_cache_snapshot
from stockagent.live.incremental_proof_map import ProofMap,install
from scripts import snapshot_data_refresh_services as producer


def sha(body):return hashlib.sha256(body).hexdigest()
def encode(value):return private_json.compact_sorted_bytes(value)
def io():return {k:int(v) for k,v in (line.split(':') for line in Path('/proc/self/io').read_text().splitlines())}
def save(path,value):path.write_bytes(encode(value))


def trial(args):
    raw=args.seed.read_bytes();initial=private_json.loads(raw)
    spec=importlib.util.spec_from_file_location('retained_bar',args.baseline_bar)
    baseline=importlib.util.module_from_spec(spec);spec.loader.exec_module(baseline)
    module=baseline if args.trial=='baseline' else bars
    entries={p:v for p,v in initial['dates'].items() if 'bitmap' in v and v.get('signature') is not None
             and v.get('audit_version')==bars._DATE_AUDIT_VERSION
             and v.get('date_chunk_policy',bars._date_chunk_policy())==bars._date_chunk_policy()
             and v.get('member_date_policy',bars._date_member_policy())==bars._date_member_policy()}
    paths=list(map(Path,sorted(entries)));identities={p:v['signature'] for p,v in entries.items()}
    for v in entries.values():
        for p,identity in v.get('members',[]):
            if p in identities and identities[p]!=identity:raise ValueError('recorded member identities conflict')
            identities[p]=identity
    if not paths:raise ValueError('empty date fixture')
    directory=args.workspace;directory.mkdir(parents=True,exist_ok=True)
    output=directory/'public_status.json';cache_path=output.with_name('bar_inventory_cache.json');cache_path.write_bytes(raw)
    setup=None;proof=None
    if args.trial=='incremental':
        started,cpu,oldio=time.perf_counter(),time.process_time(),io()
        c=sqlite3.connect(directory/'recorded-source.sqlite3');install(c)
        proof=ProofMap(c,'recorded-date-source')
        proof.update({p:sha(encode([v['signature'],v.get('members',[])])) for p,v in entries.items()});c.commit()
        class Frame:
            head={'epoch':'recorded-date-fixture','sequence':0,'source_mode':'recorded_observation_replay'}
            selected={'date-fixture':paths}
            def identity(self,path):return identities[str(path)]
            def owner(self,owner):return proof
        source=Frame()
        with IncrementalCache(cache_path,('sources','dates','date_groups','date_chunks')) as cache:
            previous=cache.read();census=bars._DateCensus(previous,10.,source_frame=source)
            with patch.object(bars,'_signature',lambda p:identities.get(str(p))):
                first=census.collect(paths,group='date-fixture')
            cache.publish(previous)
        currentio=io();setup=dict(wall_seconds=time.perf_counter()-started,cpu_seconds=time.process_time()-cpu,
            io_delta={k:currentio[k]-oldio[k] for k in oldio},cache_bytes=sum(p.stat().st_size for p in directory.iterdir() if p.is_file()))
    else:source=None
    def update(root,*,previous,now,audit_seconds):
        census=module._DateCensus(previous,audit_seconds,**({'source_frame':source} if source else {}))
        facts=census.collect(paths,**({'group':'date-fixture'} if source else {}))
        return facts,{**previous,'cycle':previous.get('cycle',0)+1}
    wall,cpu,oldio=time.perf_counter(),time.process_time(),io()
    with patch.dict(os.environ,{'STOCKAGENT_BAR_CACHE_FORMAT':'sqlite_v1' if source else 'legacy_json'}), \
         patch.object(module,'_signature',lambda p:identities.get(str(p))), \
         patch.object(module,'_project_dates',lambda *a,**k:(_ for _ in ()).throw(AssertionError('unrecorded date read'))):
        facts=producer._catalog_snapshot(output,name='bar',builder=update,observed=datetime.now(UTC),audit_seconds=10.)
    background=dict(wall_seconds=time.perf_counter()-wall,cpu_seconds=time.process_time()-cpu)
    persisted=read_cache_snapshot(cache_path)
    decoded=private_json.loads(persisted.body)
    expected={**initial,'cycle':initial.get('cycle',0)+1}
    if decoded!=expected:raise ValueError('complete logical cache readback differs')
    currentio=io()
    value=dict(variant=args.trial,wall_seconds=time.perf_counter()-wall,cpu_seconds=time.process_time()-cpu,
        background=background,initialization=setup,io_delta={k:currentio[k]-oldio[k] for k in oldio},
        peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024,
        files=len(paths),input_bytes=len(raw),facts=facts,logical_cache_sha256=sha(encode(decoded)),
        descriptor_bytes=cache_path.stat().st_size,representation=persisted.representation)
    save(directory/'trial.json',value);print(json.dumps({k:value[k] for k in ('variant','wall_seconds','cpu_seconds','files')}),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace',type=Path,required=True);parser.add_argument('--seed',type=Path,required=True)
    parser.add_argument('--baseline-bar',type=Path,required=True);parser.add_argument('--trial',choices=('baseline','incremental'))
    args=parser.parse_args()
    if args.trial:return trial(args)
    args.workspace.mkdir(parents=True,exist_ok=False)
    with args.seed.open('rb') as stream:
        before=os.fstat(stream.fileno());raw=stream.read();after=os.fstat(stream.fileno())
    signature=lambda v:[v.st_dev,v.st_ino,v.st_size,v.st_mtime_ns,v.st_ctime_ns]
    if signature(before)!=signature(after):raise ValueError('held cache changed')
    if private_json.loads(raw).get('version')!=1:raise ValueError('a complete retained legacy cache is required')
    seed=args.workspace/'input.json';seed.write_bytes(raw)
    pins=[Path(__file__),Path(bars.__file__),Path(producer.__file__),args.baseline_bar,
          ROOT/'stockagent/live/incremental_kv_cache.py',ROOT/'stockagent/live/incremental_date_groups.py',
          ROOT/'stockagent/live/incremental_proof_map.py',ROOT/'stockagent/live/tick_inventory.py']
    code={str(p):sha(p.read_bytes()) for p in pins};trials=[]
    for i,arm in enumerate(('baseline','incremental','incremental','baseline')):
        directory=args.workspace/str(i)
        child=subprocess.run([sys.executable,str(Path(__file__).resolve()),'--workspace',str(directory),
            '--seed',str(seed),'--baseline-bar',str(args.baseline_bar),'--trial',arm],capture_output=True,text=True)
        directory.mkdir(exist_ok=True);(directory/'stdout.log').write_text(child.stdout);(directory/'stderr.log').write_text(child.stderr)
        if child.returncode:raise RuntimeError('date trial failed; retained log: '+str(directory))
        value=json.loads((directory/'trial.json').read_bytes());trials.append(value)
        print(child.stdout.strip(),flush=True)
    same=len({(sha(encode(v['facts'])),v['logical_cache_sha256']) for v in trials})==1
    unchanged=code=={str(p):sha(Path(p).read_bytes()) for p in code}
    result=dict(state='verified' if same and unchanged else 'mismatch',scope=__doc__,trials=trials,code=code,
        complete_parity=same,code_unchanged=unchanged,input_sha256=sha(raw),held_source_signature=signature(before),
        medians={arm:{k:statistics.median(t[k] for t in trials if t['variant']==arm) for k in ('wall_seconds','cpu_seconds')}
                 for arm in ('baseline','incremental')})
    save(args.workspace/'comparison.json',result);print(json.dumps({'state':result['state'],'medians':result['medians']}),flush=True)


if __name__=='__main__':main()
