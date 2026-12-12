#!/usr/bin/env python3
"""Cheap timer hint: start the migration owner only if an enrolled item needs work."""
import json
import os
from pathlib import Path
import stat
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from stockagent.data_sync.offline_replay_policy import (CONTRACT, ENROLLED, SINGLE_SOURCES, SDK_DATASET,
    SHARED_LIVE_HINTS, SHARED_LIVE_WAIT, SOURCE_OVERRIDES, completed, sdk_acceptance_matches,
    shared_live_inode_remains)


def sdk_acceptance_pending(queue: Path, migration: dict) -> bool:
    if not completed(migration, SDK_DATASET):
        return False
    from stockagent.data_sync.packed_object_placement import regular_document
    from stockagent.data_sync.desync_snapshots import SnapshotError
    try:
        proof = regular_document(queue/SDK_DATASET/'local-acceptance.json')
    except (OSError, ValueError, SnapshotError):
        return True
    if not sdk_acceptance_matches(proof, migration):
        return True
    if (proof.get('state') == 'completed' and proof.get('D_verified') is True
            and proof.get('D_inventory_verified') is True and proof.get('E_verified') is True):
        return False
    until = proof.get('next_retry_at_epoch')
    now = time.time()
    return type(until) not in (int, float) or not now < until <= now+120


def expired_restore_hint(queue: Path) -> bool:
    """Cheap metadata hint; the original cache owner still decides eviction."""
    # Original-path working sets are excluded by the migration owner's
    # eviction loop. Their leases cannot dispatch this maintenance job.
    datasets = (ENROLLED.keys() & SINGLE_SOURCES.keys()) - SOURCE_OVERRIDES.keys()
    for dataset in datasets:
        cache = queue.parent.parent/'restore/offline-candidates/.cache-state/leases'/dataset
        try:
            for path in cache.glob('*.json'):
                if path.is_symlink() or path.stat().st_size > 128*1024:
                    return True
                lease = json.loads(path.read_bytes())
                if lease.get('state') != 'cold-only' and int(lease.get('expires_ns', 0)) <= time.time_ns():
                    return True
        except (OSError, ValueError, TypeError, AttributeError):
            return True
    return False


def needs_work(queue: Path) -> bool:
    for dataset in ENROLLED:
        path = queue/dataset/'status.json'
        try:
            if any(part.is_symlink() for part in (path, *path.parents)):
                return True
            descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
            with os.fdopen(descriptor, 'rb') as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_size > 128*1024:
                    return True
                value = json.load(stream)
            if not completed(value, dataset):
                if dataset in SHARED_LIVE_HINTS and isinstance(value, dict):
                    source = ROOT/'service_data/live'/ENROLLED[dataset]
                    if (value.get('contract') == CONTRACT and value.get('dataset') == dataset
                            and value.get('source') == str(source) and value.get('mirror') is None
                            and value.get('state') == 'waiting_retry' and value.get('error') == SHARED_LIVE_WAIT
                            and not value.get('D_archive_committed') and source.resolve(strict=True) == source
                            and source.stat().st_ino == SINGLE_SOURCES[dataset][0]
                            and shared_live_inode_remains(source, dataset)):
                        # A live negative proof leaves the owner idle. Any
                        # changed alias or other pending job starts it normally.
                        continue
                return True
            if dataset == SDK_DATASET and sdk_acceptance_pending(queue, value):
                return True
        except (OSError, ValueError, TypeError):
            return True
    return expired_restore_hint(queue)


if __name__ == '__main__':
    root = Path('/srv/stockagent-workspace/migration/offline-replay-pairs-v1')
    # systemd treats 1 as a skipped condition and retries the timer later.
    raise SystemExit(0 if needs_work(root) else 1)
