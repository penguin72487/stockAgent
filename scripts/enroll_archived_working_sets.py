#!/usr/bin/env python3
"""Enroll only the reviewed local cache/research roots in the original owner."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_bytes
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync import working_set_policy as policy


def enroll(datasets, *, futures_children=()):
    policy.CONTROL.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = policy.CONTROL/'enrollment.lock'
    descriptor = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        rows = policy.enrollments()
        for name in futures_children:
            dataset = policy.futures_dataset(name)
            policy.SCOPES[dataset] = policy.FUTURES_ROOT/name
            datasets = [*datasets,dataset]
        for dataset in datasets:
            source = policy.scope(dataset)
            if (source.is_symlink() or source.resolve(strict=True) != source
                    or not source.is_dir() or source.stat().st_dev != ROOT.stat().st_dev):
                raise SnapshotError('working-set original root is not a real C directory')
            inode = source.stat().st_ino
            raw = policy.marker_bytes(dataset, inode)
            marker = source/policy.MARKER
            if marker.is_symlink() or marker.exists() and marker.read_bytes() != raw:
                raise SnapshotError('working-set original marker is occupied')
            record = {'source': str(source), 'root_inode': inode, 'marker_sha256': hashlib.sha256(raw).hexdigest()}
            if dataset in rows and rows[dataset] != record:
                raise SnapshotError('working-set original enrollment changed')
            if not marker.exists():
                atomic_write_bytes(marker, raw, durable=True, mode=0o600)
            rows[dataset] = record
        atomic_write_json(policy.CONFIG, {'contract': policy.CONTRACT, 'datasets': rows}, durable=True)
        policy.enrollments()
        return {'contract': policy.CONTRACT, 'enrolled': sorted(rows), 'source_files_retired': 0,
                'reader_paths_changed': False, 'provider_requests': 0}
    finally:
        os.close(descriptor)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('datasets', nargs='+', choices=tuple(policy.SCOPES))
    parser.add_argument('--futures-all-children', action='store_true',
                        help='Explicitly enroll each real child dataset; preserve the parent aliases')
    args = parser.parse_args()
    children = sorted(p.name for p in policy.FUTURES_ROOT.iterdir() if p.is_dir() and not p.is_symlink()) if args.futures_all_children else ()
    print(json.dumps(enroll(args.datasets,futures_children=children)))
