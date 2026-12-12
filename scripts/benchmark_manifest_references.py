#!/usr/bin/env python3
"""Measure source-read elimination on a disposable E metadata-only graph.

This exercises the real manifest validator/census; synthetic object descriptors
are not a source dataset, recovery test, NAS ACK or hardware-limit benchmark.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from stockagent.data_sync import packed_snapshots as packed, repack_retirement, workspace_volume
from stockagent.data_sync.desync_snapshots import atomic_write_json


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--manifests', type=int, default=64)
    parser.add_argument('--objects-per-manifest', type=int, default=2048)
    args = parser.parse_args()
    if not 2 <= args.manifests <= 64 or not 1 <= args.objects_per_manifest <= 2048:
        parser.error('metadata fixture must fit its bounded benchmark scope')
    # This is bounded, disposable control metadata, like the cache itself;
    # it neither admits a data migration nor launches Windows/PE processes.
    config = workspace_volume.configuration()
    scratch = workspace_volume.path('verify', create=True)
    space = os.statvfs(scratch)
    if space.f_bavail*space.f_frsize < config['minimum_free_bytes'] + 128*1024**2:
        raise ValueError('E metadata benchmark headroom is reserved')
    with tempfile.TemporaryDirectory(prefix='manifest-reference-benchmark-', dir=scratch) as temporary:
        root = Path(temporary)
        source, cold, cache = root/'source', root/'cold', root/'cache'
        source.mkdir()
        (source/'metadata-fixture.txt').write_text('Synthetic metadata benchmark, not financial data.\n')
        seed = packed.publish_packed_snapshot(cold, 'metadata-fixture', source, node_id='benchmark')
        manifest = copy.deepcopy(seed.manifest)
        manifest['metadata'] = {'benchmark_metadata_only': True}
        manifest['archive']['objects'] = []
        for index in range(args.objects_per_manifest):
            digest = hashlib.sha256(f'benchmark-object-{index}'.encode()).hexdigest()
            manifest['archive']['objects'].append({'kind': 'blob', 'sha256': digest,
                'relpath': f'objects/blobs/{digest[:2]}/{digest}.blob', 'bytes': index+1})
        seed.manifest_path.unlink()  # Only this private temporary fixture is changed.
        for index in range(args.manifests):
            manifest['snapshot_id'] = f'metadata-fixture-{index}'
            packed._validate_manifest(manifest)
            path = cold/f'manifests/metadata-fixture/{manifest["snapshot_id"]}.json'
            path.write_text(json.dumps(manifest, separators=(',', ':')))
        targets = repack_retirement._refs(manifest)
        trials = []
        for name, selected_cache in [('uncached_parallel', None), ('cache_cold', cache), ('cache_warm', cache)]:
            references, stats = {ref: set() for ref in targets}, {}
            cpu, wall = time.process_time(), time.perf_counter()
            known = repack_retirement.fresh_manifest_references(
                cold, {}, targets, references, cache_root=selected_cache,
                reserve_bytes=config['minimum_free_bytes'], stats=stats)
            elapsed, used_cpu = time.perf_counter()-wall, time.process_time()-cpu
            graph = {'known': sorted(known), 'references': {key: sorted(value)
                     for key, value in sorted(references.items())}}
            graph_sha = hashlib.sha256(json.dumps(graph, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
            trials.append({'name': name, 'wall_seconds': elapsed, 'cpu_seconds': used_cpu,
                           'graph_sha256': graph_sha, **stats})
        assert len({row['graph_sha256'] for row in trials}) == 1
        assert trials[-1]['source_reads'] == 0 and trials[-1]['cache_hits'] == args.manifests
        value = {'contract': 'stockagent.manifest_reference_benchmark.v1',
                 'observed_at_epoch': time.time(), 'scope': 'bounded_synthetic_E_metadata_only',
                 'manifest_count': args.manifests, 'objects_per_manifest': args.objects_per_manifest,
                 'admission': 'fixed_E_identity_and_bounded_control_metadata_reserve',
                 'validator_sha256': repack_retirement.MANIFEST_REFERENCE_VALIDATOR_SHA256,
                 'all_graphs_equal': True, 'trials': trials,
                 'warm_wall_speedup_over_uncached_parallel': trials[0]['wall_seconds']/trials[-1]['wall_seconds'],
                 'production_payload_recovery_verified': False, 'hardware_limit_proven': False}
        atomic_write_json(args.output, value)
        print(json.dumps(value))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
