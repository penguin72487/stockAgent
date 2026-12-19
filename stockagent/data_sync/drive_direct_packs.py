"""Upload exact packed objects once and index immutable versions in Drive."""

from __future__ import annotations

import hashlib
import json
import os
from collections import Counter
from pathlib import Path
import random
import stat
import sys
import tarfile
import time

from stockagent.data_sync import drive_migration_spool as spool, packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

CONTRACT = 'stockagent.drive_direct_packs.v1'
SMALL_OBJECT_BYTES = 1024**3
SMALL_CARRIER_BYTES = 4 * 1024**3


def _new_source_layout(selected):
    return (selected.manifest.get('schema_version') in (2, packed.ALIAS_SNAPSHOT_SCHEMA_VERSION)
            and selected.manifest['archive'].get('new_pack_layout') == packed.SOURCE_DATASET_PACK_LAYOUT)


def _published_new_history(cold, eligible, skip):
    """Find sealed versions that moved off the current head between Drive passes."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes

    seen = set(skip)
    for dataset in sorted(eligible):
        root = cold/'head-history/heads'/dataset
        for path in sorted(root.glob('*/*.json')):
            try:
                if path.resolve(strict=True) != path:
                    raise SnapshotError('Drive archived head is redirected')
                raw = read_stable_bytes(path, maximum=64*1024)
                head = json.loads(raw)
                if not isinstance(head, dict) or path.stem != hashlib.sha256(raw).hexdigest():
                    raise SnapshotError('Drive archived head fingerprint differs')
                snapshot = spool.validate_slug(head.get('snapshot_id'), 'Drive archived snapshot')
                digest = packed._validate_hash(head.get('manifest_sha256'), 'Drive archived manifest')
                if (head.get('dataset') != dataset or head.get('node_id') != path.parent.name
                        or head.get('schema_version') != packed.PACKED_HEAD_SCHEMA_VERSION
                        or head.get('manifest_relpath') != f'manifests/{dataset}/{snapshot}.json'):
                    raise SnapshotError('Drive archived head identity differs')
                if digest in seen:
                    continue
                release = {'dataset':dataset, 'snapshot_id':snapshot, 'manifest_sha256':digest}
                selected = spool._public_recovery_release(cold, eligible, release)
                if _new_source_layout(selected):
                    seen.add(digest)
                    yield release
            except (OSError, SnapshotError, ValueError, TypeError, KeyError):
                # Expired and older pointers do not prove that a new pack still exists.
                continue


def make_plan(cold, eligible, release, *, latest=False):
    selected = spool._public_recovery_release(cold, eligible, release)
    members = list(spool.encoded_members(cold, selected))
    members.sort(key=lambda item: (item['bytes'], item['relative']))
    if len({item['relative'] for item in members}) != len(members):
        raise SnapshotError('direct Drive version has duplicate paths')
    return {'contract':CONTRACT, 'dataset':release['dataset'], 'snapshot_id':release['snapshot_id'],
            'manifest_sha256':selected.manifest_sha256, 'latest':latest, 'members':members}


def object_target(drive, digest):
    return f'{drive.folder}/packed-objects/{digest[:2]}/{digest}'


def _object_receipt(root, digest):
    return root/'objects'/digest[:2]/(digest+'.json')


def saved_object(root, drive, member):
    digest = packed._validate_hash(member['sha256'], 'direct Drive object')
    path = _object_receipt(root, digest)
    if not path.exists():
        return None
    receipt = spool.document(path)
    carrier = receipt.get('carrier')
    remote = object_target(drive, digest)
    if carrier is not None:
        carrier_sha = packed._validate_hash(carrier['sha256'], 'direct Drive carrier')
        if type(carrier.get('bytes')) is not int or carrier['bytes'] < member['bytes']:
            raise SnapshotError('direct Drive carrier receipt differs from its member length')
        remote = f'{drive.folder}/packed-blocks/{carrier_sha[:2]}/{carrier_sha}.tar'
    if (receipt.get('contract') != CONTRACT+'.object' or receipt.get('sha256') != digest
            or receipt.get('bytes') != member['bytes'] or receipt.get('remote') != remote
            or receipt.get('verification') != spool.PROVIDER_SHA256 or not receipt.get('file_id')):
        raise SnapshotError('direct Drive object receipt differs from its immutable content')
    return receipt


def upload_object(cold, root, drive, member, *, progress=None, pace_requests=False):
    """Use the provider's SHA of the encoded object, with no E payload copy."""
    prior = saved_object(root, drive, member)
    if prior is not None:
        return prior
    digest = member['sha256']
    source = packed._read_object_path(cold, member['relative'], 'direct Drive object')
    target = object_target(drive, digest)
    if os.path.lexists(source):
        before = source.lstat()
        if (source.resolve(strict=True) != source or not stat.S_ISREG(before.st_mode)
                or before.st_size != member['bytes']):
            raise SnapshotError('direct Drive source type or size differs')
        file_id = drive.upload_batch_member(source, target, member, progress=progress,
                                            pace_requests=pace_requests)
        if spool._signature(before) != spool._signature(source.lstat()):
            raise SnapshotError('direct Drive source generation changed during upload')
    else:
        # The same object might have just moved on D after a prior remote
        # response. A matching already-present Drive file is sufficient here.
        file_id = drive.verify(target, member, pace_requests=pace_requests)
    proof = {'contract':CONTRACT+'.object', 'sha256':digest, 'bytes':member['bytes'],
             'file_id':file_id, 'remote':target, 'verified_at_epoch':time.time(),
             'verification':spool.PROVIDER_SHA256}
    atomic_write_json(_object_receipt(root, digest), proof)
    return proof


def upload_small_group(cold, root, staging, drive, members, *, progress, pace_requests):
    """Amortize provider calls for small immutable members of the same dataset."""
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
    from stockagent.data_sync.dataset_migration import _source_workspace_write

    plan = {'contract':CONTRACT+'.carrier', 'members':members}
    identity = spool.identity(plan)
    stage = staging/identity
    staging.mkdir(mode=0o700, parents=True, exist_ok=True)
    if staging.resolve() != staging or staging.stat().st_mode & 0o077:
        raise SnapshotError('direct Drive carrier staging root changed')
    # Only the compact small-member carrier occupies E; large packs stream from D.
    try:
        receipt = stage/'sealed.json'
        if receipt.is_file():
            sealed = spool.document(receipt)
            spool.checked_local_carrier(stage, sealed, identity)
        else:
            with _source_workspace_write(staging, spool.carrier_bound(plan)):
                sealed = spool.seal_carrier(cold, plan, stage)
    except CapacityDeferred:
        done = 0
        for member in members:
            upload_object(cold, root, drive, member, progress=lambda count: progress(done+count),
                          pace_requests=pace_requests)
            done += member['bytes']
        return
    sha = sealed['sha256']
    remote = f'{drive.folder}/packed-blocks/{sha[:2]}/{sha}.tar'
    file_id = drive.upload_batch_member(Path(sealed['carrier']), remote, sealed, progress=progress,
                                       pace_requests=pace_requests)
    cloud = {**sealed, 'file_id':file_id, 'remote':remote, 'independent_download_readback':False,
             'verification':spool.PROVIDER_SHA256}
    transfer = {'plan':plan, 'sealed':sealed, 'cloud':cloud}
    atomic_write_json(stage/'transfer.json', transfer)
    _finish_small_group(root, stage, transfer)


def _finish_small_group(root, stage, transfer):
    from stockagent.data_sync.materialized_cache import process_references_many

    plan, sealed, cloud = (transfer[key] for key in ('plan', 'sealed', 'cloud'))
    identity = spool.identity(plan)
    if (identity != stage.name or plan.get('contract') != CONTRACT+'.carrier'
            or sealed.get('plan_sha256') != identity or cloud.get('plan_sha256') != identity
            or cloud.get('sha256') != sealed['sha256'] or cloud.get('bytes') != sealed['bytes']
            or not cloud.get('file_id') or not spool.cloud_proof(cloud, allow_provider_sha256=True)):
        raise SnapshotError('direct Drive group transfer differs from its immutable seal')
    for row in plan['members']:
        if _object_receipt(root, row['sha256']).is_file():
            continue
        atomic_write_json(_object_receipt(root, row['sha256']), {'contract':CONTRACT+'.object',
            'sha256':row['sha256'], 'bytes':row['bytes'], 'file_id':cloud['file_id'], 'remote':cloud['remote'],
            'carrier':{'relative':row['relative'], 'bytes':sealed['bytes'], 'sha256':sealed['sha256']},
            'verified_at_epoch':time.time(), 'verification':spool.PROVIDER_SHA256})
    try:
        spool.retire_local_carrier(stage, sealed, cloud, identity, references=process_references_many,
                                  allow_provider_sha256=True)
    except (OSError, SnapshotError) as error:
        print(f'Drive group {identity[:12]} waiting for E cleanup: {type(error).__name__}', file=sys.stderr)
    else:
        (stage/'transfer.json').unlink()


def complete_version(root: Path, drive, plan, *, pace_requests=False):
    """Persist a checked restore map for this exact manifest and all its aliases."""
    rows = []
    for member in plan['members']:
        receipt = saved_object(root, drive, member)
        if receipt is None:
            raise SnapshotError('direct Drive version still has unverified objects')
        location = {key:receipt[key] for key in ('file_id', 'remote', 'carrier') if key in receipt}
        rows.append({**member, **location})
    result = {'contract':CONTRACT+'.index', 'dataset':plan['dataset'], 'snapshot_id':plan['snapshot_id'],
              'manifest_sha256':plan['manifest_sha256'], 'members':rows,
              'all_encoded_members_sha256_verified':True}
    local = root/'versions'/(plan['manifest_sha256']+'.json')
    if local.exists():
        if spool.document(local) != result:
            raise SnapshotError('direct Drive version index was changed after sealing')
    else:
        atomic_write_json(local, result)
    sealed = {'sha256':spool.sha256_file(local), 'bytes':local.stat().st_size}
    target = drive.folder+'/packed-versions/'+plan['dataset']+'/'+plan['manifest_sha256']+'.json'
    file_id = drive.upload_batch_member(local, target, sealed, pace_requests=pace_requests)
    evidence = {'contract':CONTRACT+'.complete', 'dataset':plan['dataset'],
                'manifest_sha256':plan['manifest_sha256'], 'file_id':file_id, 'remote':target,
                **sealed, 'verified_at_epoch':time.time()}
    atomic_write_json(root/'completed'/(plan['manifest_sha256']+'.json'), evidence)
    # Wake the read-only indexer only after a verified restore map is durable.
    # A missed signal cannot turn a completed upload into a second transfer.
    try:
        atomic_write_json(root/'completed-version.signal',
                          {'contract': CONTRACT+'.signal', 'manifest_sha256': plan['manifest_sha256'],
                           'index_sha256': sealed['sha256'], 'verified_at_epoch': evidence['verified_at_epoch']})
    except OSError:
        pass  # The independent six-hour verification timer catches up.
    return evidence


def restore_version(root, workspace, drive, manifest_sha, *, admit):
    """Recover an exact encoded version to the normal E read cache on demand."""
    manifest_sha = packed._validate_hash(manifest_sha, 'direct Drive restore identity')
    receipt = spool.document(root/'completed'/(manifest_sha+'.json'))
    local = root/'versions'/(manifest_sha+'.json')
    dataset = spool.validate_slug(receipt['dataset'], 'direct Drive restore dataset')
    target = f'{drive.folder}/packed-versions/{dataset}/{manifest_sha}.json'
    if (receipt.get('contract') != CONTRACT+'.complete' or receipt.get('manifest_sha256') != manifest_sha
            or receipt.get('remote') != target or local.stat().st_size != receipt['bytes']
            or spool.sha256_file(local) != receipt['sha256'] or drive.verify(target, receipt) != receipt['file_id']):
        raise SnapshotError('direct Drive restore index identity differs')
    index = spool.document(local)
    snapshot = spool.validate_slug(index['snapshot_id'], 'direct Drive restore version')
    if (index.get('contract') != CONTRACT+'.index' or index.get('manifest_sha256') != manifest_sha
            or index.get('dataset') != dataset or index.get('all_encoded_members_sha256_verified') is not True):
        raise SnapshotError('direct Drive restore index scope differs')
    destination = workspace/manifest_sha
    destination.mkdir(mode=0o700, parents=True, exist_ok=True)
    if destination.resolve() != destination or destination.stat().st_mode & 0o077:
        raise SnapshotError('direct Drive restore cache is not private')
    missing, groups = {}, {}
    for row in index['members']:
        path = packed._path_under(destination, row['relative'], 'direct Drive restore member')
        if os.path.lexists(path):
            if path.is_symlink() or packed._installed_object_sha256(destination, path) != row['sha256']:
                raise SnapshotError('direct Drive restore destination has different bytes')
            continue
        missing[row['relative']] = row
        groups.setdefault(row['remote'], []).append(row)
    largest_carrier = max((row.get('carrier', {}).get('bytes',0) for row in missing.values()), default=0)

    def fetch(remote, row, partial):
        if not partial.exists():
            drive.download({'remote':remote,'file_id':row['file_id']}, row, partial)
        if (partial.is_symlink() or partial.stat().st_size != row['bytes']
                or spool.sha256_file(partial) != row['sha256']):
            if not partial.is_symlink():
                partial.unlink()
            raise SnapshotError('direct Drive restore bytes differ from the original SHA-256')

    if missing:
        with admit(destination, sum(row['bytes'] for row in missing.values())+largest_carrier):
            for remote, rows in groups.items():
                first = rows[0]
                carrier = first.get('carrier')
                if carrier is None:
                    if any((row['sha256'],row['bytes'],row['file_id']) !=
                           (first['sha256'],first['bytes'],first['file_id']) for row in rows):
                        raise SnapshotError('direct Drive object aliases disagree')
                    partial = destination/('.direct-'+first['sha256']+'.partial')
                    fetch(remote, first, partial)
                    for row in rows:
                        path = packed._path_under(destination, row['relative'], 'direct Drive restore member')
                        packed._ensure_shared_packed_directory(destination, path.parent)
                        os.link(partial, path, follow_symlinks=False)
                        packed._fsync_directory(path.parent)
                    partial.unlink()
                    continue
                partial = destination/('.block-'+carrier['sha256']+'.partial')
                fetch(remote, {**carrier,'file_id':first['file_id']}, partial)
                _extract_selected_group(destination, partial, rows)
                partial.unlink()
    resolved = packed.resolve_packed_snapshot_id(destination, dataset, snapshot)
    if resolved.manifest_sha256 != manifest_sha:
        raise SnapshotError('direct Drive restored snapshot differs from its fixed manifest')
    return destination


def _extract_selected_group(destination, partial, rows):
    remaining = {}
    carrier = rows[0]['carrier']
    for row in rows:
        location = row['carrier']
        if ((location['bytes'],location['sha256'],row['file_id']) !=
                (carrier['bytes'],carrier['sha256'],rows[0]['file_id'])):
            raise SnapshotError('direct Drive carrier aliases disagree')
        remaining.setdefault(location['relative'], []).append(row)
    with tarfile.open(partial, mode='r|', bufsize=spool.BLOCK_BYTES) as tape:
        for entry in tape:
            wanted = remaining.pop(entry.name, None)
            if wanted is None:
                continue
            if not entry.isfile() or any(row['bytes'] != entry.size for row in wanted):
                raise SnapshotError('direct Drive indexed carrier member changed')
            first = wanted[0]
            scratch = destination/('.member-'+first['sha256']+'.partial')
            scratch.unlink(missing_ok=True)  # Reproducible under the private restore owner.
            with tape.extractfile(entry) as source, scratch.open('xb') as output:
                reader = spool._HashReader(source)
                while block := reader.read(spool.BLOCK_BYTES):
                    output.write(block)
                output.flush()
                os.fsync(output.fileno())
            if any(row['sha256'] != reader.digest.hexdigest() for row in wanted):
                raise SnapshotError('direct Drive indexed carrier member failed SHA-256')
            for row in wanted:
                path = packed._path_under(destination, row['relative'], 'direct Drive restore member')
                packed._ensure_shared_packed_directory(destination, path.parent)
                os.link(scratch, path, follow_symlinks=False)
                packed._fsync_directory(path.parent)
            scratch.unlink()
    if remaining:
        raise SnapshotError('direct Drive carrier omitted indexed members')


def _upload_groups(cold, root, drive, members, staging):
    small, size, seen = [], 0, set()
    for row in members:
        digest = row['sha256']
        if digest in seen or saved_object(root, drive, row) is not None:
            continue
        seen.add(digest)
        if staging is None or row['bytes'] >= SMALL_OBJECT_BYTES or not (cold/row['relative']).is_file():
            if small:
                yield small
                small, size = [], 0
            yield [row]
            continue
        if size + row['bytes'] > SMALL_CARRIER_BYTES:
            yield small
            small, size = [], 0
        small.append(row)
        size += row['bytes']
    if small:
        yield small


def _completed_history_plan(root, release):
    """Keep the exact completed cloud index when the former local manifest retires."""
    digest = packed._validate_hash(release['manifest_sha256'], 'completed Drive history')
    name = digest+'.json'
    receipt_path = root/'completed'/name
    if not receipt_path.is_file():
        return None
    receipt = spool.document(receipt_path)
    plan = spool.document(root/'plans'/name)
    local = root/'versions'/name
    index = spool.document(local)
    identity = {key: release[key] for key in ('dataset','snapshot_id','manifest_sha256')}
    members = [{key: row[key] for key in ('relative','bytes','sha256')} for row in index['members']]
    if (receipt.get('contract') != CONTRACT+'.complete' or not receipt.get('file_id')
            or receipt.get('manifest_sha256') != digest or receipt.get('dataset') != release['dataset']
            or receipt.get('bytes') != local.stat().st_size or receipt.get('sha256') != spool.sha256_file(local)
            or plan.get('contract') != CONTRACT or index.get('contract') != CONTRACT+'.index'
            or index.get('all_encoded_members_sha256_verified') is not True
            or any(plan.get(key) != value or index.get(key) != value for key,value in identity.items())
            or plan['members'] != members):
        raise SnapshotError('completed Drive history has a different original index')
    return {**plan, 'latest':False}


def _waived_missing_history(cold, root, plan, waiver, unavailable):
    if waiver is None or plan['latest']:
        return False
    from stockagent.data_sync.repack_retirement import _require_not_current_head

    dataset, snapshot = plan['dataset'], plan['snapshot_id']
    if waiver['manifest_relative'] != f'manifests/{dataset}/{snapshot}.json':
        return False
    missing = [row for row in plan['members'] if not _object_receipt(root, row['sha256']).is_file()
               and not packed._read_object_path(cold, row['relative']).is_file()]
    allowed = {path for path in waiver['missing_objects'] if path in unavailable}
    if not missing or any(row['relative'] not in allowed or any(
        row[key] != unavailable[row['relative']][key] for key in ('sha256','bytes')) for row in missing):
        return False
    _require_not_current_head(cold, dataset, plan['manifest_sha256'], snapshot)
    return True


def _plans(cold, root, catalog, latest_proofs, historical, parked, retired, *, dispositions=None):
    """Census by exact manifest identity and keep shared encoded member identities."""
    eligible = {row['dataset'] for row in catalog['datasets'] if row.get('publish') is True}
    candidates = {}
    counts = Counter(latest_total=0)
    for dataset in sorted(eligible):
        heads = cold/'heads'/dataset
        if not heads.is_dir():
            continue
        try:
            selected = packed.resolve_latest_packed(cold, dataset, require_objects=False)
            if not _new_source_layout(selected):
                continue
            counts['latest_total'] += 1
            digest = selected.manifest_sha256
            release = {'dataset':dataset,'snapshot_id':selected.manifest['snapshot_id'],'manifest_sha256':digest}
            proof = latest_proofs.get(digest)
            if proof is not None:
                try:
                    spool._require_original_reconstruction(selected, proof)
                except SnapshotError:
                    pass
                else:
                    counts['latest_original_verified'] += 1
            candidates[digest] = (release, True)
        except (OSError, SnapshotError, ValueError, KeyError):
            counts['latest_identity_pending'] += 1
    known = {row['manifest_sha256'] for row in historical} | candidates.keys()
    new_history = list(_published_new_history(cold, eligible, known | set(parked) | set(retired)))
    published_new = {row['manifest_sha256'] for row in new_history}
    historical = [*historical, *new_history]
    counts['history_total'] = len(historical)
    for release in historical:
        digest = release['manifest_sha256']
        if digest in parked:
            counts['history_already_staged'] += 1
        elif digest in retired and not (cold/'manifests'/release['dataset']/(release['snapshot_id']+'.json')).is_file():
            counts['history_retired'] += 1
        else:
            candidates.setdefault(digest, (release, False))

    entries, members = [], {}
    referenced_bytes = history_referenced_bytes = 0
    history_members = {}
    history_digests = {row['manifest_sha256'] for row in historical}
    waivers, unavailable = dispositions or ({}, {})
    for digest, (release, latest) in candidates.items():
        lane = 'latest' if latest else 'history'
        try:
            dataset = spool.validate_slug(release['dataset'], 'Drive history dataset')
            snapshot = spool.validate_slug(release['snapshot_id'], 'Drive history snapshot')
            path = cold/'manifests'/dataset/(snapshot+'.json')
            if not latest and release['dataset'] in eligible and not os.path.lexists(path):
                plan = _completed_history_plan(root, release)
                if plan is None:
                    counts['history_identity_pending'] += 1
                    continue
            else:
                plan = make_plan(cold, eligible, release, latest=latest)
            binding = (release['dataset'], release['snapshot_id'], digest)
            if _waived_missing_history(cold, root, plan, waivers.get(binding), unavailable):
                counts['history_recovery_waived'] += 1
                continue
        except (OSError, SnapshotError, ValueError, KeyError):
            counts[lane+'_identity_pending'] += 1
            continue
        path = root/'plans'/(digest+'.json')
        if path.exists():
            prior = spool.document(path)
            if {**prior, 'latest':latest} != plan:
                raise SnapshotError('direct Drive plan closure changed for a fixed manifest')
        else:
            atomic_write_json(path, plan)
        remaining = 0
        completed = root/'completed'/(digest+'.json')
        for member in plan['members']:
            sha, size = member['sha256'], member['bytes']
            if members.setdefault(sha, size) != size:
                raise SnapshotError('direct Drive candidates disagree on a fixed object length')
            referenced_bytes += size
            if digest in history_digests:
                history_referenced_bytes += size
                history_members[sha] = size
            if not completed.exists() and not _object_receipt(root, sha).exists():
                remaining += size
        entries.append({'manifest_sha256':digest, 'latest':latest, 'bytes':remaining,
                        'history':digest in history_digests, 'published_new':latest or digest in published_new})
    return {'contract':CONTRACT+'.queue', 'observed_at_epoch':time.time(), 'entries':entries,
            'generation':spool.identity(sorted(members.items())),
            'counts':dict(counts), 'members':members, 'unique_bytes':sum(members.values()),
            'deduplicated_bytes':referenced_bytes-sum(members.values()),
            'history_deduplicated_bytes':history_referenced_bytes-sum(history_members.values())}


def advance(cold, root, drive, catalog, latest_proofs, historical, *, parked=(), retired=(),
            scope, history_disposition=None, staging=None, budget_seconds=45, force_scan=False):
    """Use one sequential D read stream and yield between closed Drive objects."""
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    queue_path = root/'queue.json'
    queue = spool.document(queue_path) if queue_path.is_file() else {}
    status_path = root/'status.json'
    status = spool.document(status_path) if status_path.is_file() else {}
    now = time.time()
    generation = getattr(drive,'generation','shared')
    same_transport = status.get('drive_generation','shared') == generation
    if same_transport and status.get('reason') == 'drive_provider_limit' and status.get('next_retry_at_epoch', 0) > now:
        return
    pace_requests = same_transport and (status.get('reason') == 'drive_provider_limit' or status.get('pace_requests') is True)
    limit_hits = status.get('consecutive_limit_hits',0) if same_transport else 0
    if staging is not None and staging.is_dir():
        for journal in sorted(staging.glob('*/transfer.json')):
            _finish_small_group(root, journal.parent, spool.document(journal))
    if (queue.get('scope') != scope or force_scan or not queue
            or queue['observed_at_epoch'] + 300 <= now):
        dispositions = None
        if history_disposition is not None:
            from stockagent.data_sync.backup_history import read_disposition

            value, unavailable = read_disposition(history_disposition)
            waivers = {(row['dataset'],row['snapshot_id'],row['manifest_sha256']):row for row in value['releases']}
            dispositions = waivers, unavailable
        queue = _plans(cold, root, catalog, latest_proofs(), historical, parked, retired,
                       dispositions=dispositions)
        queue['scope'] = scope
        atomic_write_json(queue_path, queue)
    entries = queue['entries']
    counts = queue['counts']
    eligible = {row['dataset'] for row in catalog['datasets'] if row.get('publish') is True}
    completed = {row['manifest_sha256'] for row in entries
                 if (root/'completed'/(row['manifest_sha256']+'.json')).is_file()}
    verified_objects = {sha for sha in queue['members'] if _object_receipt(root, sha).is_file()}
    uploaded = sum(queue['members'][sha] for sha in verified_objects)
    started, started_monotonic = now, time.monotonic()
    transferred = 0
    active_release = None

    def report(stage, **fields):
        atomic_write_json(status_path, {'contract':CONTRACT+'.status', 'scope':scope,
            'generation':queue['generation'],
            'stage':stage, 'observed_at_epoch':time.time(), 'started_at_epoch':started,
            **counts, 'latest_completed':sum(row['latest'] for row in entries if row['manifest_sha256'] in completed),
            'history_completed':sum(row['history'] for row in entries if row['manifest_sha256'] in completed),
            'deduplicated_bytes':queue['deduplicated_bytes'],
            'history_deduplicated_bytes':queue['history_deduplicated_bytes'],
            'total_bytes':queue['unique_bytes'], 'verified_bytes':uploaded,
            'drive_generation':generation,
            'pace_requests':pace_requests,
            'consecutive_limit_hits':limit_hits,
            'elapsed_transfer_seconds':time.monotonic()-started_monotonic,
            'transferred_bytes':transferred,
            **({'active_release':active_release} if active_release is not None else {}),
            **fields}, durable=False)

    # Sync the new layout first. Smaller versions within that lane can make
    # their shared objects available before a larger transfer starts.
    pending = sorted((row for row in entries if row['manifest_sha256'] not in completed),
                     key=lambda row: (not row.get('published_new', row['latest']), row['bytes'],
                                      row['manifest_sha256']))
    finished = ('waiting_evidence' if any(counts.get(key, 0) for key in (
        'latest_waiting_proof', 'latest_identity_pending', 'history_identity_pending'))
        else 'caught_up')
    if not pending:
        report(finished)
        return
    retry_deadlines = {}
    for entry in pending:
        if time.monotonic()-started_monotonic >= budget_seconds:
            break
        digest = entry['manifest_sha256']
        retry = root/'retry'/(digest+'.json')
        if retry.is_file():
            retry_at = spool.document(retry)['next_retry_at_epoch']
            if retry_at > time.time():
                retry_deadlines[digest] = retry_at
                continue
        plan = spool.document(root/'plans'/(digest+'.json'))
        if plan.get('dataset') not in eligible:
            raise SnapshotError('direct Drive export was removed from the public catalog')
        members = {row['sha256']:row['bytes'] for row in plan['members']}
        active_release = {
            'dataset':plan['dataset'], 'manifest_sha256':digest, 'latest':entry['latest'],
            'total_bytes':sum(members.values()),
            'verified_bytes':sum(size for sha,size in members.items() if sha in verified_objects),
        }
        try:
            for group in _upload_groups(cold, root, drive, plan['members'], staging):
                if time.monotonic()-started_monotonic >= budget_seconds:
                    report('waiting_turn')
                    return
                size = sum(member['bytes'] for member in group)
                report('uploading', active_bytes=0, active_total_bytes=size)
                def progress(done):
                    report('uploading', active_bytes=min(done,size), active_total_bytes=size)
                if len(group) == 1:
                    upload_object(cold, root, drive, group[0], progress=progress, pace_requests=pace_requests)
                else:
                    upload_small_group(cold, root, staging, drive, group, progress=progress,
                                       pace_requests=pace_requests)
                uploaded += size
                transferred += size
                verified_objects.update(member['sha256'] for member in group)
                active_release['verified_bytes'] += size
                limit_hits = 0
            report('verifying_index')
            complete_version(root, drive, plan, pace_requests=pace_requests)
            limit_hits = 0
            completed.add(digest)
            retry.unlink(missing_ok=True)
            active_release = None
        except spool.DriveDeferred as error:
            limit_hits += 1
            delay = (min(300, 45 * 2**min(3,limit_hits-1) + random.uniform(0, 8))
                     if 'request limit' in str(error) else 300)
            report('waiting', reason='drive_provider_limit', provider_detail=str(error),
                   next_retry_at_epoch=time.time()+delay)
            print(str(error), file=sys.stderr)
            return
        except (OSError, SnapshotError, ValueError, KeyError) as error:
            retry_at = time.time()+300
            atomic_write_json(retry, {'next_retry_at_epoch':retry_at, 'reason':type(error).__name__})
            retry_deadlines[digest] = retry_at
            print(f'Drive pack {digest[:12]} waiting: {type(error).__name__}', file=sys.stderr)
            active_release = None
    remaining = set(row['manifest_sha256'] for row in pending)-completed
    if not remaining:
        report(finished)
    elif remaining-retry_deadlines.keys():
        report('waiting_turn')
    else:
        report('waiting', reason='drive_retry', next_retry_at_epoch=min(retry_deadlines[digest] for digest in remaining))
