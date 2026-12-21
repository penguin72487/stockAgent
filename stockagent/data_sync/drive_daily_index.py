"""Check remote, immutable Drive pack versions. Only the original spool can upload."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import time

from stockagent.data_sync import drive_direct_packs as direct, drive_migration_spool as spool
from stockagent.data_sync.desync_snapshots import SnapshotError, _canonical_json_bytes, atomic_write_bytes
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.packed_snapshots import _validate_hash, resolve_latest_packed

CONTRACT = 'stockagent.drive_daily_index.v1'
# Owner-only My Drive folder confirmed through the separate Drive connection.
ROOT_SHA256 = '93ae50ad3086b844337c71454fa16e0ff9be002c675ca7faf2404f76d5752fc1'
# Two historical US ETF subsets remain private, outside this retrieval index.
EXCLUDED = frozenset({
    'c450c8c814b8000077b89fcdafdc6136c7bf5ccaf3b9e52bc0d65911509e54ae',
    'e170786de930c75c85a8f509e9fefff78479e73c0f37999751f9ad28e92c9e91',
})


def write_private(path, value):
    atomic_write_bytes(path, _canonical_json_bytes(value), mode=0o600)


def require(ok):
    if not ok:
        raise SnapshotError('Daily Drive version lacks matching evidence')


def check_destination(drive, enrollment):
    folder = enrollment.get('folder_id')
    require(isinstance(folder, str) and hashlib.sha256(folder.encode()).hexdigest() == ROOT_SHA256
            and drive is not None and drive.pinned_root is True
            and drive.generation == enrollment['credential_identity'])


def enrolled(state, drive, mode, request):
    """Only a prior successful provider check can extend the existing direct owner."""
    from stockagent.data_sync.local_migration_window import _private_document

    if (mode.get('mode') != 'incremental_only' or mode.get('drive_return_only')
            or mode.get('request_sha256') != request):
        return False
    receipt, _ = _private_document(state/'daily-index/enrolled.json')
    active = spool.document(state/'oauth-dedicated/active.json', maximum=16384)
    check_destination(drive, active)
    return (receipt.get('contract') == CONTRACT + '.enrolled'
            and receipt.get('destination_sha256') == ROOT_SHA256
            and receipt.get('request_sha256') == request
            and bool(receipt.get('generation')))


def cloud_metadata(drive):
    """One recursive provider metadata request tree, no object download or upload."""
    items = json.loads(drive._run('lsjson', drive.remote, '--recursive', '--files-only',
                                  '--fast-list', '--hash', '--hash-type', 'SHA-256',
                                  '--drive-skip-shortcuts', timeout=180))
    require(isinstance(items, list))
    by_path = {}
    for item in items:
        relative = item['Path']
        if relative.startswith(('packed-blocks/', 'packed-objects/', 'packed-versions/')):
            name = drive.folder + '/' + relative
            by_path[name] = None if name in by_path else item
    return by_path


def check_remote(listing, proof):
    item = listing.get(proof['remote'])
    sealed = proof.get('carrier') or proof
    require(item is not None and sealed['sha256'] not in EXCLUDED
            and spool.RcloneDrive.verify_metadata(item, sealed) == proof['file_id'])


def authorized_plan(cold, public, plan):
    release = {key: plan[key] for key in ('dataset', 'snapshot_id', 'manifest_sha256')}
    require(direct.make_plan(cold, public, release, latest=True) == {**plan, 'latest': True})


def committed(cold, dataset):
    selected = resolve_latest_packed(cold, dataset, require_objects=False)
    require(direct._new_source_layout(selected))
    return selected.manifest_sha256


def version(base, drive, listing, digest, plan, members):
    """Bind the native member seal to the actual cloud copy and the restore index."""
    name = digest + '.json'
    receipt = spool.document(base/'completed'/name)
    target = f"{drive.folder}/packed-versions/{plan['dataset']}/{name}"
    require(receipt['contract'] == direct.CONTRACT + '.complete'
            and receipt['dataset'] == plan['dataset'] and receipt['manifest_sha256'] == digest
            and receipt['remote'] == target)
    check_remote(listing, receipt)
    local = base/'versions'/name
    require(local.resolve(strict=True) == local)
    raw = read_stable_bytes(local, maximum=spool.MAX_CONTROL_BYTES)
    require(len(raw) == receipt['bytes'] and hashlib.sha256(raw).hexdigest() == receipt['sha256'])
    index = json.loads(raw)
    require(index['contract'] == direct.CONTRACT + '.index'
            and index['all_encoded_members_sha256_verified'] is True
            and all(index[key] == plan[key] for key in ('dataset', 'snapshot_id', 'manifest_sha256'))
            and index['members'] and len(index['members']) == len(plan['members']))
    sizes, physical = {}, {}
    for member, location in zip(plan['members'], index['members'], strict=True):
        key = member['sha256']
        require(key not in EXCLUDED and members[key] == member['bytes'])
        proof = direct.saved_object(base, drive, member)
        require(proof is not None)
        expected = {k: proof[k] for k in ('remote', 'file_id', 'carrier') if k in proof}
        require({**member, **expected} == location)
        check_remote(listing, proof)
        sizes[key] = member['bytes']
        physical[proof['remote']] = (proof.get('carrier') or proof)['bytes']
    require(digest in sizes)
    return {'dataset': plan['dataset'], 'snapshot_id': plan['snapshot_id'],
            'index_sha256': receipt['sha256'], 'index_bytes': receipt['bytes'],
            'file_id_sha256': hashlib.sha256(receipt['file_id'].encode()).hexdigest()}, sizes, physical


def previous(path):
    if not path.exists():
        return {'contract': CONTRACT, 'destination_sha256': ROOT_SHA256,
                'heads': {}, 'versions': {}, 'objects': []}
    data = spool.document(path)
    digest = data.pop('sha256')
    require(data['contract'] == CONTRACT and data['destination_sha256'] == ROOT_SHA256
            and digest == spool.identity(data))
    for dataset, key in data['heads'].items():
        require(data['versions'][key]['dataset'] == dataset)
    return data


def read_queue(base):
    queue = spool.document(base/'queue.json')
    require(queue['contract'] == direct.CONTRACT + '.queue'
            and queue['generation'] == spool.identity(sorted(queue['members'].items())))
    return queue


def seal(queue):
    return spool.identity({k: v for k, v in queue.items() if k != 'observed_at_epoch'})


def reconcile(cold: Path, base: Path, catalog: Path, state: Path, drive, *, recheck, retired_reference_evidence=False):
    """Retain every prior verified version. Advance just the independently passing heads."""
    path = state/'current.json'
    old = previous(path)
    queue = read_queue(base)
    source = spool.document(catalog)
    public = {r['dataset'] for r in source['datasets'] if r.get('publish') is True}
    eligible = set()
    for row in queue['entries']:
        digest = _validate_hash(row['manifest_sha256'], 'Daily Drive manifest')
        require(digest not in eligible)
        eligible.add(digest)
    latest = sum(row['latest'] is True for row in queue['entries'])
    counts = queue['counts']
    missing = counts.get('latest_identity_pending', 0)
    # A failed plan can count both as an observed head and an identity gap.
    total = max(counts['latest_total'], latest + missing)
    historical = len(eligible) - latest + counts.get('history_identity_pending', 0)
    listing = cloud_metadata(drive)
    approved, heads, objects, physical = {}, {}, {}, {}
    failed = transfers = history = 0
    for row in queue['entries']:
        digest = row['manifest_sha256']
        name = digest + '.json'
        try:
            plan = spool.document(base/'plans'/name)
            dataset = spool.validate_slug(plan['dataset'], 'Drive approved dataset')
            require(plan['contract'] == direct.CONTRACT and plan['manifest_sha256'] == digest
                    and dataset in public)
            if not (base/'completed'/name).is_file():
                transfers += 1
                continue
            if row['latest']:
                authorized_plan(cold, public, plan)
                require(dataset not in heads)
            record, sizes, carriers = version(base, drive, listing, digest, plan, queue['members'])
            require(digest not in old['versions'] or old['versions'][digest] == record)
            approved[digest] = record
            if row['latest']:
                heads[dataset] = digest
            else:
                history += 1
            objects.update(sizes)
            physical.update(carriers)
        except (OSError, SnapshotError, KeyError, TypeError, AttributeError, ValueError):
            failed += 1

    archived_report = None
    if retired_reference_evidence:
        from stockagent.data_sync import reference_archive_evidence as retired
        try:
            extra, archived_objects, archived_report = retired.collect(cold, base, drive, listing, public, old)
            require(not (set(extra) & set(heads.values())))
            for digest, record in extra.items():
                require(digest not in approved or approved[digest] == record)
            approved.update(extra)
        except (OSError, SnapshotError, KeyError, TypeError, AttributeError, ValueError):
            # Keep the original queue independently useful if this historical check fails.
            extra, archived_objects, archived_report = {}, {}, None
    else:
        archived_objects = {}

    # The native queue can refresh during network I/O. Ignore a timestamp-only refresh.
    recheck()
    require(seal(read_queue(base)) == seal(queue) and spool.document(catalog) == source)
    for dataset, digest in list(heads.items()):
        try:
            require(committed(cold, dataset) == digest)
        except (OSError, SnapshotError, KeyError, TypeError, ValueError):
            del heads[dataset]
            failed += 1
    current = {d: key for d, key in old['heads'].items() if d in public}
    current.update(heads)
    prior = set(old['objects'])
    versions = {**old['versions'], **approved}
    fresh = {**old, 'heads': current, 'versions': versions,
             'objects': sorted(prior.union(objects).union(archived_objects))}
    if fresh != old:
        write_private(path, {**fresh, 'sha256': spool.identity(fresh)})
    if archived_report is not None:
        try:
            retired.receipt(state, archived_report, fresh)
        except (OSError, SnapshotError, KeyError, TypeError, ValueError):
            pass
    retained = len(versions.keys() - set(current.values()))
    pending, pending_history = total - len(heads), historical - history
    stage = ('waiting_evidence' if failed or missing or counts.get('history_identity_pending')
             else 'waiting_transfer' if transfers or pending or pending_history else 'caught_up')
    return dict(stage=stage, eligible=total, verified=len(heads), pending=pending,
                retained=retained, verified_history=history, pending_history=pending_history,
                verified_objects=len(objects), verified_bytes=sum(objects.values()),
                cloud_payloads=len(physical), cloud_payload_bytes=sum(physical.values()),
                cloud_indexes=len(approved), evidence_failures=failed,
                new_objects=len(objects.keys() - prior), reused_objects=len(objects.keys() & prior),
                excluded=len(source['datasets']) - len(public), excluded_subsets=len(EXCLUDED),
                promoted=sum(old['heads'].get(d) != key for d, key in heads.items()),
                generation=spool.identity(fresh), provider_checked_at_epoch=time.time())
