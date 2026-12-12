"""ABBA exact inventory load/validate/query benchmark; no payload acceptance.

Uses the canonical reader and validator on one private synthetic inventory.
Child processes separate allocator/RSS history. Only aggregate evidence stays.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import resource
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import packed_snapshots as packed


def trial(path: Path, adaptive: bool, *, compare_fused=False, fused=False) -> dict:
    manifest = json.loads(path.read_bytes())
    started, cpu = time.perf_counter(), time.process_time()
    with packed._open_inventory(path.parent, manifest, adaptive_memory=adaptive, validate=fused) as rows:
        proof = (None if fused else packed._validate_inventory(
            manifest, rows, retain_object_members=not compare_fused))
        index_ready_seconds = time.perf_counter() - started
        digest = hashlib.sha256()
        counts = dict.fromkeys(('files', 'directories', 'symlinks', 'logical_bytes'), 0)
        decoded_members = 0
        for row in rows:
            digest.update(json.dumps(row, sort_keys=True).encode() + b'\n')
            if compare_fused:
                counts[{'file': 'files', 'directory': 'directories', 'symlink': 'symlinks'}[row['kind']]] += 1
                if row['kind'] == 'file':
                    counts['logical_bytes'] += row['size']
                    decoded_members += row['storage']['kind'] == 'pack'
        members = (decoded_members if compare_fused else
                   sum(1 for names in proof['object_members'].values() for _ in names))
        if not compare_fused:
            counts = proof['counts']
        index_bytes = (Path(rows._scratch.name) / 'index.sqlite').stat().st_size if rows.spilled else 0
        result = {'adaptive': adaptive, 'fused': fused, 'rows': len(rows), 'members': members,
                  'spilled': rows.spilled, 'index_bytes': index_bytes,
                  'counts': counts, 'inventory_sha256': digest.hexdigest(),
                  'index_ready_seconds': index_ready_seconds}
    return {**result, 'wall_seconds': time.perf_counter() - started,
            'cpu_seconds': time.process_time() - cpu,
            'peak_rss_bytes': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024}


def fixture(root: Path, count: int) -> Path:
    inventory = root / 'inventory.jsonl.gz'
    pack_sha = hashlib.sha256(b'private synthetic pack identity, no payload').hexdigest()
    with gzip.open(inventory, 'wt', encoding='utf-8') as stream:
        for number in range(count):
            name = f'observations/{number:09}.json'
            row = {'path': name, 'kind': 'file', 'mode': 0o644, 'size': 256,
                   'sha256': hashlib.sha256(name.encode()).hexdigest(),
                   'storage': {'kind': 'pack', 'object_sha256': pack_sha, 'member': name}}
            stream.write(json.dumps(row, separators=(',', ':')) + '\n')
    manifest = {'schema_version': 2,
        'source': {'files': count, 'directories': 0, 'symlinks': 0, 'logical_bytes': count * 256},
        'archive': {'inventory': {'relpath': inventory.name, 'bytes': inventory.stat().st_size,
                                'sha256': hashlib.sha256(inventory.read_bytes()).hexdigest()},
                    'objects': [{'kind': 'pack', 'sha256': pack_sha, 'bytes': count * 64,
                                 'file_count': count, 'logical_bytes': count * 256}]}}
    path = root / 'manifest.json'
    path.write_text(json.dumps(manifest))
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--files', type=int, default=100000)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--trial-manifest', type=Path)
    parser.add_argument('--adaptive', action='store_true')
    parser.add_argument('--compare-fused', action='store_true',
                        help='compare spilled single-pass validation with the original separate passes')
    parser.add_argument('--fused', action='store_true', help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.fused and not (args.trial_manifest and args.compare_fused):
        parser.error('--fused requires an internal --trial-manifest --compare-fused trial')
    if args.compare_fused and args.adaptive:
        parser.error('the fused comparison keeps both candidates on the same spilled-index policy')
    if args.trial_manifest:
        print(json.dumps(trial(args.trial_manifest, args.adaptive,
                               compare_fused=args.compare_fused, fused=args.fused)))
        return
    if not args.output or not 1 <= args.files <= 1000000:
        parser.error('select --output and 1..1000000 fixture rows')
    code_paths = [Path(__file__), ROOT / 'stockagent/data_sync/packed_metadata.py',
                  ROOT / 'stockagent/data_sync/packed_snapshots.py']
    before = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in code_paths}
    from stockagent.data_sync.packed_metadata import _metadata_scratch_location
    scratch, _, _ = _metadata_scratch_location()
    with tempfile.TemporaryDirectory(prefix='stockagent-inventory-benchmark-', dir=scratch) as work:
        path = fixture(Path(work), args.files)
        trials = []
        for candidate in (False, True, True, False):
            command = [sys.executable, __file__, '--trial-manifest', str(path)]
            if args.compare_fused:
                command.append('--compare-fused')
                if candidate:
                    command.append('--fused')
            elif candidate:
                command.append('--adaptive')
            result = subprocess.run(command, check=True, capture_output=True, text=True)
            trials.append(json.loads(result.stdout))
            print(json.dumps(trials[-1]), flush=True)
    for row in trials:
        if (row['inventory_sha256'], row['counts'], row['members']) != (
                trials[0]['inventory_sha256'], trials[0]['counts'], trials[0]['members']):
            raise ValueError('complete inventory and object membership parity failed')
    if before != {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in code_paths}:
        raise ValueError('benchmark implementation changed')
    key = 'fused' if args.compare_fused else 'adaptive'
    labels = ('separate', 'fused') if args.compare_fused else ('spilled', 'adaptive')
    means = {label: statistics.mean(t['wall_seconds'] for t in trials if t[key] == flag)
             for label, flag in zip(labels, (False, True))}
    ready_means = {label: statistics.mean(t['index_ready_seconds'] for t in trials if t[key] == flag)
                   for label, flag in zip(labels, (False, True))}
    report = {'contract': ('packed_inventory_fused_abba_v1' if args.compare_fused else
                           'packed_inventory_exact_abba_v1'), 'state': 'verified',
              'observed_at_utc': datetime.now(timezone.utc).isoformat(),
              'scope': 'complete synthetic inventory loading, validation and queries; no payload restore',
              'trials': trials, 'mean_seconds': means,
              'index_ready_mean_seconds': ready_means,
              'index_ready_speedup': ready_means[labels[0]] / ready_means[labels[1]],
              'observed_speedup': means[labels[0]] / means[labels[1]], 'code_sha256': before,
              'provider_calls': 0, 'source_files_deleted': 0, 'production_payload_acceptance': False}
    atomic_write_json(args.output, report)
    print(json.dumps({'observed_speedup': report['observed_speedup'], 'mean_seconds': means}))


if __name__ == '__main__':
    main()
