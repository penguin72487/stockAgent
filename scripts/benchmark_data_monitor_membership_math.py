#!/usr/bin/env python3
"""Fresh-process ABBA: frozen real generations, complete publish + readback.

The inherited capture helper replays *stored* source identities, not current
filesystem freshness. Baseline module is a retained pre-change source copy.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import importlib.util
import json
from pathlib import Path
import statistics
import shutil
import subprocess
import sys
import time
from unittest.mock import patch
import hashlib
import sqlite3

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import benchmark_data_monitor_count_delta as replay
from stockagent import private_json
from stockagent.data_sync import workspace_volume
from stockagent.live import data_monitor_feature_shards as shards


class RecordedSources:
    """Replay pinned historical identities/events; this is not live freshness.

    Initial source proof enrollment is measured separately. The timed workflow
    still includes the original complete identity replay in both arms, then
    applies the recorded delta. Kernel event capture / RPC is outside scope.
    """
    def __init__(self,capsule,directory,*,enabled):
        wall,cpu=time.perf_counter(),time.process_time()
        self.capsule,self.enabled=capsule,enabled
        self.paths=[replay.selected(capsule[key]) for key in ('first','second')]
        self.identities=[]
        for key in ('first','second'):
            body=replay.read_record_cache(Path(capsule[key]['descriptor']),compact_schemas=True,share_stats=True,immutable_stats=True)
            self.identities.append({path:entry['file_identity'] for path,entry in body['files'].items()})
        self.changes={}
        for owner in self.paths[0].keys()|self.paths[1].keys():
            before={str(p):self.identities[0][str(p)] for p in self.paths[0].get(owner,[])}
            after={str(p):self.identities[1][str(p)] for p in self.paths[1].get(owner,[])}
            self.changes[owner]={p for p in before.keys()|after.keys() if before.get(p)!=after.get(p)}
        self.c=sqlite3.connect(directory/'recorded-source-proofs.sqlite3') if enabled else None
        self.proofs={};self.epoch='recorded:'+hashlib.sha256(json.dumps(capsule,sort_keys=True).encode()).hexdigest()
        if enabled:
            from stockagent.live.incremental_proof_map import install,ProofMap
            install(self.c)
            for owner,paths in self.paths[0].items():
                proof=ProofMap(self.c,'recorded-source:'+owner)
                proof.update({str(p):hashlib.sha256(private_json.compact_sorted_bytes(self.identities[0][str(p)])).hexdigest() for p in paths})
                self.proofs[owner]=proof
            self.c.commit()
        self.preparation=dict(wall_seconds=time.perf_counter()-wall,cpu_seconds=time.process_time()-cpu,
            note='recorded input preparation; initial source tree included only for candidate',
            source_mode='recorded_observation_replay',changed_paths=sum(map(len,self.changes.values())))
        self.calls=0

    def attach(self,payload,value,previous=None):
        original=self.original
        frame,calls=original(payload,value,previous)
        sequence=self.calls;self.calls+=1
        if not self.enabled:return frame,calls
        if sequence:
            from stockagent.live.incremental_proof_map import ProofMap
            for owner,paths in self.changes.items():
                if owner not in self.proofs:self.proofs[owner]=ProofMap(self.c,'recorded-source:'+owner)
                current=set(map(str,self.paths[1].get(owner,[])))
                self.proofs[owner].update({p:hashlib.sha256(private_json.compact_sorted_bytes(self.identities[1][p])).hexdigest()
                    if p in current else None for p in paths})
            self.c.commit()
        parent=self
        class Frame:
            head={'epoch':parent.epoch,'sequence':sequence,'source_mode':'recorded_observation_replay'}
            selected=parent.paths[sequence]
            def owner(self,owner):return parent.proofs[owner]
            def identity(self,path):return parent.identities[sequence][str(path)]
            def delta(self,epoch,seq,*,owner=None):
                if epoch!=parent.epoch or not 0<=seq<=sequence:raise ValueError('recorded cursor mismatch')
                return ({owner:parent.changes.get(owner,set())} if owner else parent.changes) if seq<sequence else {}
        frame.source_frame=Frame()
        return frame,calls


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, required=True)
    parser.add_argument('--inputs', type=Path, required=True)
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--baseline-math', type=Path,
                        help='Compare retained math with the same factored publisher in both arms.')
    parser.add_argument('--source-events',action='store_true',help='Compare recorded source-event field math; full identity replay retained in both arms.')
    parser.add_argument('--trial', choices=('baseline', 'incremental'))
    parser.add_argument('--lineage-gap', action='store_true')
    parser.add_argument('--factored', action='store_true')
    parser.add_argument('--seed-math', type=Path)
    parser.add_argument('--order', choices=('abba','abba_baab'), default='abba_baab')
    args = parser.parse_args()
    if args.trial:
        if args.seed_math and (args.trial == 'incremental' or args.baseline_math):
            target=args.workspace/'.feature_inventory.json.projection-cache/math.sqlite3'
            target.parent.mkdir(mode=0o700)
            shutil.copy2(args.seed_math,target)
        publisher = shards.publish_feature_shards
        retained_math=None
        if args.trial == 'baseline' and args.baseline_math:
            spec=importlib.util.spec_from_file_location('retained_feature_math',args.baseline_math)
            retained_math=importlib.util.module_from_spec(spec)
            sys.modules[spec.name]=retained_math
            spec.loader.exec_module(retained_math)
        elif args.trial == 'baseline':
            spec = importlib.util.spec_from_file_location('retained_feature_shards', args.baseline)
            module = importlib.util.module_from_spec(spec)
            sys.modules[spec.name] = module
            spec.loader.exec_module(module)
            publisher = module.publish_feature_shards
        def selected_publisher(*a, **kw):
            if args.trial == 'baseline' and not args.baseline_math:
                kw.pop('factored',None)
            if args.lineage_gap and kw['snapshot'].previous_cache_signature is not None:
                kw['snapshot'].previous_cache_signature = [0]*5
            return publisher(*a, **kw)
        producer = replay.publish_feature_inventory_snapshot
        publications = []
        def measured_producer(*a, **kw):
            kw['factored'] = args.factored and (args.trial == 'incremental' or args.baseline_math is not None)
            wall,cpu,io = time.perf_counter(),time.process_time(),replay.io()
            result = producer(*a, **kw)
            now = replay.io()
            publications.append(dict(wall_seconds=time.perf_counter()-wall,cpu_seconds=time.process_time()-cpu,
                io_delta={k:now[k]-io[k] for k in io}))
            return result
        original_read = Path.read_bytes
        def explicit_full_readback(path):
            if args.factored and (args.trial == 'incremental' or args.baseline_math) and path == args.workspace/'feature_inventory.json':
                from stockagent.live.data_monitor_feature_projection import load_feature_projection
                return shards._encode(load_feature_projection(path).materialize())+b'\n'
            return original_read(path)
        recorded=None
        with ExitStack() as stack, patch.object(shards, 'publish_feature_shards', selected_publisher), \
             patch.object(replay,'publish_feature_inventory_snapshot',measured_producer), \
             patch.object(Path,'read_bytes',explicit_full_readback):
            if retained_math is not None:
                stack.enter_context(patch.object(shards,'FeatureMathStore',retained_math.FeatureMathStore))
            if args.source_events:
                recorded=RecordedSources(private_json.loads(args.inputs.read_bytes()),args.workspace,
                                         enabled=args.trial=='incremental')
                recorded.original=replay.frame_from_witness
                stack.enter_context(patch.object(replay,'frame_from_witness',recorded.attach))
            result = replay.trial(private_json.loads(args.inputs.read_bytes()), 'delta', args.workspace)
        if recorded is not None:
            result['recorded_source_preparation']=recorded.preparation
        result['variant'] = args.trial
        result['lineage_gap'] = args.lineage_gap
        result['publications'] = publications
        result['background_publication'] = publications[-1]
        result['factored'] = args.factored
        result['math_only_comparison'] = args.baseline_math is not None
        replay.save(args.workspace/'trial.json', result)
        return
    workspace_volume.admit(2*1024**3)
    args.workspace.mkdir(parents=True, exist_ok=False, mode=0o700)
    code_paths = [Path(shards.__file__), ROOT/'stockagent/live/data_monitor_feature_math.py',
                  ROOT/'stockagent/live/incremental_proof_map.py',
                  ROOT/'stockagent/live/data_monitor_feature_events.py',
                  ROOT/'stockagent/live/source_event_index.py',
                  Path(replay.inventory.__file__), Path(__file__), args.baseline,
                  ROOT/'stockagent/live/data_monitor_feature_projection.py',
                  ROOT/'scripts/snapshot_data_refresh_services.py', Path(replay.__file__),
                  Path(replay.closed.__file__),Path(private_json.__file__),
                  *(ROOT/'stockagent/live'/name for name in ('data_monitor_record_store.py',
                    'data_monitor_record_codec.py','data_monitor_feature_receipt.py',
                    'data_monitor_feature_pages.py','data_monitor_dashboard.py'))]
    if args.baseline_math:code_paths.append(args.baseline_math)
    code = {str(p): replay.digest(p) for p in code_paths}
    seed = {str(args.seed_math):replay.digest(args.seed_math)} if args.seed_math else {}
    trials = []
    order = ('baseline','incremental','incremental','baseline')
    if args.order == 'abba_baab':
        order += ('incremental','baseline','baseline','incremental')
    for index, arm in enumerate(order):
        directory = args.workspace/str(index)
        directory.mkdir(mode=0o700)
        command = [sys.executable, str(Path(__file__).resolve()), '--workspace', str(directory),
                   '--inputs', str(args.inputs), '--baseline', str(args.baseline), '--trial', arm]
        if args.lineage_gap:
            command.append('--lineage-gap')
        if args.factored:
            command.append('--factored')
        if args.seed_math:
            command += ['--seed-math',str(args.seed_math)]
        if args.baseline_math:
            command += ['--baseline-math',str(args.baseline_math)]
        if args.source_events:
            command.append('--source-events')
        child = subprocess.run(command, capture_output=True, text=True)
        (directory/'stdout.log').write_text(child.stdout)
        (directory/'stderr.log').write_text(child.stderr)
        if child.returncode:
            raise RuntimeError(f'trial {index} failed; retain its log')
        value = private_json.loads((directory/'trial.json').read_bytes())
        trials.append(value)
        print(json.dumps({k:value[k] for k in ('variant','wall_seconds','cpu_seconds','fields')}), flush=True)
    parity = len({(v['public_sha256'], v['public_bytes'], v['fields']) for v in trials}) == 1
    unchanged = code == {str(p):replay.digest(p) for p in code_paths}
    seed_unchanged = seed == {name:replay.digest(name) for name in seed}
    result = dict(contract='monitor_membership_math_complete_workflow_balanced_v2', order=args.order,
        baseline_math=str(args.baseline_math) if args.baseline_math else None,
        state='verified' if parity and unchanged and seed_unchanged else 'mismatch', trials=trials,
        complete_public_bytes_parity=parity, code=code, code_unchanged=unchanged,
        seed_pins=seed, seed_unchanged=seed_unchanged,
        source_writes=0, provider_calls=0, resource_limits_changed=False,
        medians={arm:{key:statistics.median(v[key] for v in trials if v['variant']==arm)
                       for key in ('wall_seconds','cpu_seconds')} for arm in ('baseline','incremental')},
        background_medians={arm:{key:statistics.median(v['background_publication'][key]
            for v in trials if v['variant']==arm) for key in ('wall_seconds','cpu_seconds')}
            for arm in ('baseline','incremental')})
    replay.save(args.workspace/'comparison.json', result)
    print(json.dumps({'state':result['state'],'medians':result['medians']}), flush=True)


if __name__ == '__main__':
    main()
