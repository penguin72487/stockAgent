#!/usr/bin/env python3
"""Matched complete record-read/feature-publication/readback on closed observations.

Only private metadata SQLite snapshots and private projections are written.
File identity checks replay the original record owner's captured observations;
they are not new live freshness evidence. Provider I/O, record refresh, discovery,
date audit, HTTP and browser rendering are outside this comparison.
"""
from __future__ import annotations

import argparse
import ast
from contextlib import ExitStack
from datetime import datetime, UTC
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
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import benchmark_data_monitor_feature_delta as closed
from scripts.snapshot_data_refresh_services import publish_feature_inventory_snapshot
from stockagent import private_json
from stockagent.data_sync import workspace_volume
from stockagent.live import data_monitor_inventory as inventory
from stockagent.live import data_monitor_feature_shards as shards
from stockagent.live.data_monitor_dashboard import feature_source_metadata_sha256
from stockagent.live.data_monitor_record_store import cache_file, read_record_cache


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def semantic_digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
        separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def save(path, value):
    with Path(path).open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, separators=(',', ':'))
        stream.write('\n')
    Path(path).chmod(0o600)


def capture(stage, *, after=None):
    cache = ROOT/'artifacts/live/data_monitor/record_inventory_cache.json'
    deadline = time.monotonic()+600
    attempts = 0
    while time.monotonic() < deadline:
        try:
            identity = inventory._cache_signature(cache)
            source = cache_file(cache)
            workspace_volume.admit(source.stat().st_size+128*1024**2)
            attempts += 1
            target = stage/f'capture-{attempts}'
            target.mkdir(mode=0o700, parents=True, exist_ok=False)
            database = target/source.name
            with sqlite3.connect(source.absolute().as_uri()+'?mode=ro', uri=True) as reader:
                with sqlite3.connect(database) as writer:
                    reader.backup(writer, pages=512)
            if inventory._cache_signature(cache) != identity:
                save(target/'failed.json', {'reason':'source_changed_during_backup'})
                raise ValueError('source changed during SQLite backup')
            descriptor = target/'record_inventory_cache.json'
            descriptor.write_bytes(cache.read_bytes())
            if cache_file(descriptor) != database:
                raise ValueError('snapshot descriptor target differs')
            if inventory._cache_signature(cache) != identity:
                raise ValueError('source changed while freezing descriptor')
            directory = ROOT/'artifacts/live/data_monitor'
            status_body, _ = closed._stable_bytes(directory/'public_status.json')
            receipt_body, _ = closed._stable_bytes(directory/'feature_inventory.json.reuse.json')
            # Decode the already frozen SQLite transaction after pinning the
            # producer's feature/receipt bytes, never inflate legacy JSON.
            payload, feature, revision = closed._read_generation(
                ROOT, compact_cache=True, cache_path=descriptor,
            )
            if revision == after:
                save(target/'failed.json', {'reason':'unchanged_generation'})
                time.sleep(2)
                continue
            status, receipt = private_json.loads(status_body), private_json.loads(receipt_body)
            if (receipt.get('feature_revision') != revision
                    or feature_source_metadata_sha256(status, payload['datasets']) != receipt.get('source_metadata_sha256')):
                raise ValueError('source labels do not match the frozen generation')
            selected = closed._generation_selection(payload, inventory._selected_files(ROOT))
            if selected is None:
                raise ValueError('closed selection cannot be proven')
            selected, basis = selected
            for path in (database, descriptor):
                path.chmod(0o400)
            save(target/'selected.json', {key:list(map(str, paths)) for key,paths in selected.items()})
            save(target/'status.json', status)
            value = {'descriptor':str(descriptor), 'selected':str(target/'selected.json'),
                'status':str(target/'status.json'), 'signature':identity, 'revision':revision,
                'source_root':payload['source_observation_root'], 'selection_basis':basis,
                'expected_public_semantic_sha256':semantic_digest(feature),
                'source_verified_at_utc':receipt.get('source_verified_at_utc'),
                'files':len(payload['files']), 'source_writes':False,
                'pins':{str(p):digest(p) for p in (database, descriptor, target/'selected.json', target/'status.json')}}
            save(stage/'generation.json', value)
            return value
        except (OSError, ValueError, sqlite3.Error) as error:
            print(json.dumps({'capture_wait':type(error).__name__, 'reason':str(error)[:160]}), flush=True)
            time.sleep(2)
    raise TimeoutError('no coherent closed producer generation; retain partial captures')


def selected(value):
    return {key:list(map(Path, paths)) for key,paths in private_json.loads(Path(value['selected']).read_bytes()).items()}


def frame_from_witness(payload, value, previous=None):
    """Replay actual stored identity observations, never invented source rows."""
    paths = selected(value)
    frame = inventory.InventorySnapshot(ROOT, payload=payload, selected=paths,
        cache_signature=value['signature'], previous_cache_signature=previous['signature'] if previous else None)
    original_stat, original_identity = Path.stat, inventory._source_file_identity
    identities = {name:row['file_identity'] for name,row in payload['files'].items()}
    calls = 0
    def historical_stat(path, *args, **kwargs):
        nonlocal calls
        identity = identities.get(str(path))
        if identity is None:
            return original_stat(path, *args, **kwargs)
        calls += 1
        return SimpleNamespace(st_dev=identity[0], st_ino=identity[1], st_size=identity[2],
            st_mtime_ns=identity[3], st_ctime_ns=identity[4])
    def historical_identity(path, metadata):
        return identities.get(str(path)) or original_identity(path, metadata)
    started = time.perf_counter()
    with patch.object(Path, 'stat', historical_stat), patch.object(inventory, '_source_file_identity', historical_identity):
        scan = inventory.FeatureInventoryScan(ROOT, snapshot=frame)
        datasets = tuple(scan)
        summary = scan.summary(datasets_with_schema=sum(bool(d.by_schema) for d in datasets))
    if (summary['source_observation_root'] != value['source_root']
            or summary['source_observation_matches_cache'] is not True):
        raise ValueError('stored observations do not reproduce the original owner source root')
    frame.verified_features = inventory._VerifiedFeatures(payload, paths, frame.cache_signature,
        value['revision'], value['source_root'], True, datasets,
        value.get('source_verified_at_utc'), (time.perf_counter()-started)*1000)
    return frame, calls


def reference_rows(path):
    tree = ast.parse(Path(path).read_text())
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name=='FeatureDataset')
    method = next(node for node in cls.body if isinstance(node, ast.FunctionDef) and node.name=='rows')
    namespace = dict(vars(inventory))
    exec(compile(ast.fix_missing_locations(ast.Module(body=[method],type_ignores=[])), str(path), 'exec'), namespace)
    function = namespace['rows']
    def full(self, *, timing_ms=None, _counts=None):
        if _counts is not None:
            raise ValueError('reference reducer must not consume candidate counts')
        return function(self, timing_ms=timing_ms)
    return full


def io():
    values = dict(line.split(':',1) for line in Path('/proc/self/io').read_text().splitlines())
    return {k:int(values[k]) for k in ('read_bytes','write_bytes','rchar','wchar')}


def trial(capsule, variant, directory):
    for generation in (capsule['first'], capsule['second']):
        if any(digest(path)!=sha for path,sha in generation['pins'].items()):
            raise ValueError('retained input changed')
    before = read_record_cache(Path(capsule['first']['descriptor']), share_stats=True, compact_schemas=True, immutable_stats=True)
    old, _ = frame_from_witness(before, capsule['first'])
    output = directory/'feature_inventory.json'
    full = reference_rows(capsule['reference_inventory'])
    with patch.object(shards, '_feature_count_delta', lambda *a: None), patch.object(inventory.FeatureDataset,'rows',full):
        publish_feature_inventory_snapshot(ROOT, output, snapshot=old,
            public_status=private_json.loads(Path(capsule['first']['status']).read_bytes()),
            feature_revision=capsule['first']['revision'], source_metadata_sha256='frozen-labels',
            expected_source_observation_root=capsule['first']['source_root'])
    status = private_json.loads(Path(capsule['second']['status']).read_bytes())
    started, cpu, old_io = time.perf_counter(), time.process_time(), io()
    after = read_record_cache(Path(capsule['second']['descriptor']), share_stats=True, compact_schemas=True, immutable_stats=True)
    frame, calls = frame_from_witness(after, capsule['second'], capsule['first'])
    details = {}
    delta = inventory.inventory_dataset_delta(before, after, frame.selected, details=details)
    if delta is None:
        raise ValueError('captured source delta cannot be proved')
    frame.changed_dataset_ids, frame.previous_payload = frozenset(delta), before
    frame.changed_paths = details['changed_paths']
    with ExitStack() as stack:
        if variant=='full':
            stack.enter_context(patch.object(shards,'_feature_count_delta',lambda *a:None))
            stack.enter_context(patch.object(inventory.FeatureDataset,'rows',full))
        result = publish_feature_inventory_snapshot(ROOT, output, snapshot=frame, public_status=status,
            feature_revision=capsule['second']['revision'], source_metadata_sha256='frozen-labels',
            expected_source_observation_root=capsule['second']['source_root'])
    body = output.read_bytes()
    public = private_json.loads(body)
    semantic = semantic_digest(public)
    if semantic != capsule['second']['expected_public_semantic_sha256']:
        raise ValueError('complete public values differ from the captured producer observation')
    current_io = io()
    return {'variant':variant,'wall_seconds':time.perf_counter()-started,
        'cpu_seconds':time.process_time()-cpu,'io_delta':{k:current_io[k]-old_io[k] for k in old_io},
        'process_lifetime_peak_rss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024,
        'source_identity_replays':calls,'changed_datasets':sorted(delta),'changed_paths':len(details['changed_paths']),
        'public_sha256':hashlib.sha256(body).hexdigest(),'public_bytes':len(body),
        'public_semantic_sha256':semantic,'fields':result['fields'],
        'projection_cache':result['projection_cache'],'stages_ms':result['stages_ms'],
        'inventory_timing_ms':result['inventory_timing_ms']}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace',type=Path,required=True)
    parser.add_argument('--reference-inventory',type=Path,required=True)
    parser.add_argument('--trial',type=Path)
    parser.add_argument('--variant',choices=['full','delta'])
    parser.add_argument('--replay',type=Path,help='reuse a complete retained two-generation input capsule')
    args=parser.parse_args()
    if args.trial:
        result=trial(private_json.loads(args.trial.read_bytes()),args.variant,args.workspace)
        save(args.workspace/'trial.json',result)
        print(json.dumps(result),flush=True)
        return
    workspace_volume.admit(4*1024**3)
    args.workspace.mkdir(mode=0o700,parents=True,exist_ok=False)
    code_paths=[Path(__file__),Path(inventory.__file__),Path(shards.__file__),args.reference_inventory,
        Path(closed.__file__),Path(private_json.__file__),
        Path(publish_feature_inventory_snapshot.__code__.co_filename),
        ROOT/'stockagent/live/data_monitor_record_store.py',ROOT/'stockagent/live/data_monitor_dashboard.py']
    code={str(p):digest(p) for p in code_paths}
    if args.replay:
        previous=private_json.loads(args.replay.read_bytes())
        first,second=previous['first'],previous['second']
    else:
        first=capture(args.workspace/'first')
        second=capture(args.workspace/'second',after=first['revision'])
    capsule={'first':first,'second':second,'reference_inventory':str(args.reference_inventory.absolute()),'code':code}
    save(args.workspace/'inputs.json',capsule)
    trials=[]
    for index,variant in enumerate(('full','delta','delta','full')):
        case=args.workspace/str(index);case.mkdir(mode=0o700)
        result=subprocess.run([sys.executable,str(Path(__file__).resolve()),'--workspace',str(case),
            '--reference-inventory',str(args.reference_inventory),'--trial',str(args.workspace/'inputs.json'),
            '--variant',variant],capture_output=True,text=True)
        (case/'stdout.log').write_text(result.stdout);(case/'stderr.log').write_text(result.stderr)
        if result.returncode:
            raise RuntimeError('trial failed; retain its stdout/stderr')
        value=private_json.loads((case/'trial.json').read_bytes());trials.append(value)
        print(json.dumps(value),flush=True)
    parity=len({(v['public_sha256'],v['public_bytes'],v['public_semantic_sha256'],v['fields']) for v in trials})==1
    result={'contract':'record_read_feature_count_delta_complete_publication_abba_v1',
        'state':'verified' if parity and code=={str(p):digest(p) for p in code_paths} else 'mismatch',
        'scope':__doc__,'trials':trials,'complete_public_bytes_parity':parity,
        'medians':{kind:{key:statistics.median(v[key] for v in trials if v['variant']==kind)
            for key in ('wall_seconds','cpu_seconds')} for kind in ('full','delta')},
        'source_writes':0,'provider_calls':0,'resource_limits_changed':False,'inputs':capsule}
    save(args.workspace/'comparison.json',result)
    print(json.dumps({'state':result['state'],'medians':result['medians'],'parity':parity}),flush=True)


if __name__=='__main__':
    main()
