"""Bounded local transaction evidence for the original staged-object owner.

An exact closed plan can identify an opaque object and its dataset/version.
Neither a path prefix nor a SHA mentioned outside that plan is a source proof.
The existing preservation owner remains responsible for byte verification and GC.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import time

from stockagent.data_sync import repack_retirement as retirement, stream_repack as stream
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes

CONTRACT = 'stockagent.staged_local_transaction_evidence.v1'
PRODUCTION = Path('/srv/stockagent-workspace/migration/d-cold-object-staging-v1')
MAX_JOURNALS = 8192
HISTORY = {'stockagent.private_stream_repack_history.v1', 'stockagent.superseded_repack_history.v1',
           'stockagent.current_and_research_history.v1', 'stockagent.current_exact_value_history.v1'}
DIRECT = {'stockagent.private_handoff_D_retirement.v1', 'stockagent.source_local_repack_retirement.v1'}
REF = re.compile(rb'objects/(?:blobs|packs|inventories)/[a-f0-9]{2}/([a-f0-9]{64})')
CODE_SHA = hashlib.sha256(Path(__file__).read_bytes()+Path(retirement.__file__).read_bytes()
                          +Path(stream.__file__).read_bytes()).hexdigest()


def _paths(root, ordinary):
    base = root.parent/'stream-source-repack-v1'
    paths = set()
    # Bulk-carrier retirement has no original dataset-manifest membership.
    # Its filename alone does not enroll it in this proof contract.
    for pattern in ('*/*/retirement.json', '*/*/D-retirement.json', '*/*/private-D-retirement.json',
                    '*/*/*history-retirement-*.json',
                    '*/*/missing-anchor-repair/*/exact-history-retirement-*.json'):
        paths.update(path for path in base.glob(pattern) if not path.name.startswith('retirement-plan-'))
    paths.update(path for path in ordinary.glob('*/*/*/*retirement*.json')
                 if not path.name.startswith('retirement-plan-'))
    if len(paths) > MAX_JOURNALS:
        raise SnapshotError('local evidence journal namespace exceeds its bound')
    return sorted(paths)


def _possible(path, targets):
    """A negative bounded scan is only a search result, never absence authority."""
    before = stream._signature(path)
    if path.resolve(strict=True) != path:
        raise SnapshotError('local evidence plan is redirected')
    matched, size, tail = set(), 0, b''
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    with os.fdopen(descriptor, 'rb') as handle:
        try:
            os.posix_fadvise(handle.fileno(), 0, 0, os.POSIX_FADV_NOREUSE)
        except (OSError, AttributeError):
            pass
        while block := handle.read(8*1024**2):
            size += len(block)
            data = tail+block
            matched.update(value.decode() for value in REF.findall(data) if value.decode() in targets)
            tail = data[-128:]
    if stream._signature(path) != before or size != before[3]:
        raise SnapshotError('local evidence plan changed during search')
    return matched, size


def _records(path, value, objects):
    plan = value.get('plan')
    dataset = packed.validate_slug(value.get('dataset'), 'local evidence dataset')
    items = plan.get('items') if isinstance(plan, dict) else None
    removed = value.get('removed')
    if (value.get('contract') not in HISTORY | DIRECT or value.get('state') != 'completed'
            or not isinstance(items, list) or value.get('plan_sha256') != stream._identity(plan)
            or not isinstance(removed, list) or value.get('pending') is not None
            or any(not isinstance(row, dict) or not isinstance(row.get('relative'), str) for row in items)):
        raise SnapshotError('local evidence is not a committed bound transaction')
    names = [row['relative'] for row in items]
    if len(set(names)) != len(names) or len(set(removed)) != len(removed) or set(names) != set(removed):
        raise SnapshotError('local evidence removal cursor is incomplete')
    if value['contract'] in HISTORY:
        if not path.name.endswith('-'+value['plan_sha256']+'.json'):
            raise SnapshotError('local history filename differs from its plan')
        versions = plan.get('versions')
        if not isinstance(versions, list):
            raise SnapshotError('local history versions are unavailable')
    else:
        if path.name not in {'retirement.json', 'D-retirement.json', 'private-D-retirement.json'}:
            raise SnapshotError('local direct journal filename differs')
        versions = [{'snapshot_id': plan.get('old_snapshot_id'),
            'sha256': value.get('old_manifest_sha256'), 'refs': plan.get('old_refs'),
            'relative': f"manifests/{dataset}/{plan.get('old_snapshot_id')}.json"}]
        if versions[0]['relative'] not in names:
            raise SnapshotError('direct evidence omits its exact original manifest')
        if path.parent.name != value.get('old_manifest_sha256'):
            raise SnapshotError('direct evidence stage differs from its original manifest')
    by_relative = {row['relative']: sha for sha, row in objects.items()}
    journal_sha = hashlib.sha256(read_stable_bytes(path, maximum=32*1024**2)).hexdigest()
    result = []
    for version in versions:
        snapshot = packed.validate_slug(version.get('snapshot_id'), 'local evidence snapshot')
        digest = packed._validate_hash(version.get('sha256'), 'local evidence original SHA')
        if version.get('relative') != f'manifests/{dataset}/{snapshot}.json' or not isinstance(version.get('refs'), list):
            raise SnapshotError('local evidence version identity differs')
        manifest_items = [item for item in items if item.get('kind') == 'manifest'
                          and item['relative'] == version['relative']]
        if (len(manifest_items) != 1 or (value['contract'] in HISTORY
                and version.get('signature') != manifest_items[0].get('signature'))):
            raise SnapshotError('local evidence version is not in the committed manifest cursor')
        for ref in version['refs']:
            name = ref.get('relative') if isinstance(ref, dict) else ref
            if name not in by_relative:
                continue
            sha = by_relative[name]
            row = objects[sha]
            if isinstance(ref, dict) and (ref.get('sha256') != sha or ref.get('bytes') != row['bytes']):
                raise SnapshotError('local evidence object commitment differs')
            result.append({'sha256': sha, 'bytes': row['bytes'], 'relative': name, 'dataset': dataset,
                'source_snapshot_id': snapshot, 'source_manifest_sha256': digest,
                'original_manifest_available': False, 'journal_path': str(path),
                'journal_sha256': journal_sha, 'plan_sha256': value['plan_sha256'],
                'evidence_kind': 'closed_local_transaction'})
    return result


def scan(root: Path, objects: dict, *, ordinary_root=None, progress=lambda _event: None):
    root = Path(root)
    ordinary = Path(ordinary_root) if ordinary_root is not None else (
        Path('/var/lib/stockagent/ordinary-archive/datasets') if root == PRODUCTION else
        root.parent/'ordinary-archive/datasets')
    paths = _paths(root, ordinary)
    binding = stream._identity({'objects': sorted((sha, row['bytes'], row['relative'])
                                                for sha, row in objects.items())})
    cache_path = root/'closed-local-evidence-cache-v1.json'
    previous = json.loads(read_stable_bytes(cache_path, maximum=16*1024**2)) if cache_path.exists() else {}
    old = (previous.get('journals', {}) if previous.get('identity_sha256') == stream._identity(previous)
           and previous.get('implementation_sha256') == CODE_SHA and previous.get('targets') == binding else {})
    cached, matches, errors = {}, {}, []
    checked = read_bytes = hits = 0
    start = time.monotonic()
    for index, path in enumerate(paths):
        try:
            before = stream._signature(path)
            header = json.loads(read_stable_bytes(path, maximum=32*1024**2))
            base = root.parent/'stream-source-repack-v1'
            owner = path.relative_to(base).parts[0] if path.is_relative_to(base) else path.relative_to(ordinary).parts[1]
            if not isinstance(header, dict) or header.get('dataset') != owner:
                raise SnapshotError('local transaction owner differs from its namespace')
            side = header.get('plan_ref')
            if side is not None and (not isinstance(side, str)
                    or side != 'retirement-plan-'+str(header.get('plan_sha256'))+'.json'):
                raise SnapshotError('local evidence sidecar binding differs')
            payload = path.parent/side if side else path
            if payload.resolve(strict=True) != payload:
                raise SnapshotError('local evidence sidecar is redirected')
            stamp = [before, stream._signature(payload)]
            prior = old.get(str(path), {})
            if prior.get('signature') == stamp:
                records = prior['records']
                hits += 1
            else:
                candidates, consumed = _possible(payload, objects)
                read_bytes += consumed
                records = _records(path, retirement.load_journal(path), objects) if candidates else []
                if stamp != [stream._signature(path), stream._signature(payload)]:
                    raise SnapshotError('local evidence transaction changed during validation')
            cached[str(path)] = {'signature': stamp, 'records': records}
            for row in records:
                matches.setdefault(row['sha256'], []).append(row)
            checked += 1
        except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
            errors.append({'source': hashlib.sha256(str(path).encode()).hexdigest(), 'error_type': type(error).__name__})
        event = {'stage': 'local_retirement_evidence_scan', 'completed_items': index+1,
            'total_items': len(paths), 'bytes_read': read_bytes, 'metadata_cache_hits': hits,
            'elapsed_seconds': time.monotonic()-start}
        progress(event)
    cache = {'implementation_sha256': CODE_SHA, 'targets': binding, 'journals': cached}
    cache['identity_sha256'] = stream._identity(cache)
    atomic_write_json(cache_path, cache, durable=True)
    result = {'contract': CONTRACT, 'implementation_sha256': CODE_SHA, 'targets': binding,
        'matches': matches, 'journals_checked': checked, 'journals_total': len(paths), 'bytes_read': read_bytes,
        'metadata_cache_hits': hits, 'errors': errors, 'elapsed_seconds': time.monotonic()-start,
        'observed_at_epoch': time.time(), 'source_payloads_read': False, 'deletion_authorized': False}
    result['identity_sha256'] = stream._identity(result)
    atomic_write_json(root/'closed-local-evidence-status-v1.json', result, durable=True)
    return result
