#!/usr/bin/env python3
"""Attribute staged opaque objects using their existing inventory metadata.

This reads compressed inventories, not the source payloads. Matching an
object to an inventory does not identify a complete release or authorize
deletion; unmatched objects and every staged payload remain in place.
"""
from __future__ import annotations

from collections import defaultdict
import fcntl
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import sys
import time
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import retire_staged_cold_objects as retired, stage_d_cold_relocation as staging
from stockagent.data_sync import packed_snapshots as packed, workspace_volume
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_backup import signature

CONTRACT = 'stockagent.staged_cold_orphan_attribution.v1'
MAX_LINE = 16 * 1024 * 1024
MAX_ARCHIVE_MEMBERS = 100_000
IMPLEMENTATION_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def lookup_settings(root: Path):
    """Keep the user's local-only continuation at this original owner."""
    if root != Path('/srv/stockagent-workspace/migration/d-cold-object-staging-v1'):
        return False, 600
    path = ROOT/'configs/data_sync/staged_object_attribution.json'
    value = staging._stable_json(path)
    if (set(value) != {'schema_version', 'lookup_scope', 'local_scan_interval_seconds'}
            or type(value.get('schema_version')) is not int or value['schema_version'] != 1
            or value['lookup_scope'] not in {'local_only', 'local_and_paired_receipts'}
            or type(value['local_scan_interval_seconds']) is not int
            or not 60 <= value['local_scan_interval_seconds'] <= 3600):
        raise SnapshotError('staged lookup settings are invalid')
    return value['lookup_scope'] == 'local_only', value['local_scan_interval_seconds']


def _refresh_recovery_candidates(root: Path, objects: dict, primary: dict, deferred: list):
    """Reuse this owner's lock; historical-index trouble cannot block local work."""
    try:
        from scripts.attribute_staged_recovery_index import refresh_with_status
        refresh_with_status(root, objects, primary, deferred)
    except (ImportError, OSError, ValueError, TypeError, KeyError, SnapshotError):
        pass
    if root != Path('/srv/stockagent-workspace/migration/d-cold-object-staging-v1'):
        return  # A portable fixture/caller never acquires production D or peer scope implicitly.
    from scripts import staged_source_lineage as lineage
    from scripts.run_bounded_storage_maintenance import TradingPriorityGuard
    from scripts.attribute_staged_manifest_sources import source_request, peer_sources
    known={row['sha256'] for row in primary['matches']}
    local_only, local_scan_interval = lookup_settings(root)
    request=source_request(root,objects,known,primary)  # Preserve the issued 276-object generation.
    last_progress = {'stage': None, 'at': 0.0}
    def lineage_progress(event):
        now = time.monotonic()
        complete = event.get('total_items') is not None and event.get('completed_items') == event.get('total_items')
        if (event.get('stage') == last_progress['stage'] and not complete
                and now-last_progress['at'] < 5):
            return
        last_progress.update(stage=event.get('stage'), at=now)
        atomic_write_json(root/'closed-owner-preservation-progress-v1.json',
            {'contract':lineage.CONTRACT+'.progress','state':'running',
             'progress':event,'observed_at_epoch':time.time()}, durable=complete)
    try:
        documents={}
        peer,_errors=({}, []) if local_only else peer_sources(request,manifest_documents=documents)
        evidence=lineage.lineage(root,{sha:row for sha,row in objects.items() if sha not in known},
                                 peer_matches=peer,source_manifests=documents,progress=lineage_progress)
        if _PROTECTED_BASENAME in os.environ and root == _STAGING_ROOT:
            # This path can analyze newly closed data, but this observation
            # has no permission to release any original file.
            raise SnapshotError('protected owner observation does not authorize preservation or unlink')
        lineage.preserve(root,objects,evidence,guard=TradingPriorityGuard().check,
                         progress=lineage_progress,apply=True)
        atomic_write_json(root/'closed-owner-preservation-progress-v1.json',
            {'contract':lineage.CONTRACT+'.progress','state':'completed',
             'observed_at_epoch':time.time()},durable=True)
    except (OSError,ValueError,TypeError,KeyError,SnapshotError) as error:
        atomic_write_json(root/'closed-owner-preservation-progress-v1.json',
            {'contract':lineage.CONTRACT+'.progress','state':'deferred',
             'error_type':type(error).__name__,'reason':str(error)[:300],
             'observed_at_epoch':time.time(),'next_check_epoch':time.time()+60},durable=True)
    try:
        from scripts.attribute_staged_manifest_sources import refresh
        refresh(root, objects, primary, local_scan_interval_seconds=local_scan_interval,
            local_only=local_only,progress=lambda event: atomic_write_json(
            root/'orphan-manifest-source-progress-v1.json',
            {'contract':'stockagent.staged_manifest_source_attribution.v1.progress',
             'state':'running','progress':event,'observed_at_epoch':time.time()}))
    except (ImportError, OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
        atomic_write_json(root/'orphan-manifest-source-status-v1.json',
            {'state':'source_lookup_deferred','error_type':type(error).__name__,
             'observed_at_epoch':time.time()}, durable=True)
    from stockagent.data_sync.storage_progress import staged_source_projection
    from stockagent.service_layout import service_path
    projection=service_path('data_monitor/staged_source_progress.json',root=ROOT)
    atomic_write_json(projection,staged_source_projection(root.parent.parent),durable=True)


def collect(root: Path, *, preservation_cold: Path | None = None):
    """Require the canonical exact-copy and D-name-retirement receipts."""
    objects = {}
    deferred = []
    verified_archives=set()
    for plan_path in sorted(root.glob('*.plan.json')):
        try:
            plan = staging._stable_json(plan_path)
            key = plan.get('identity_sha256')
            if not isinstance(key, str) or plan_path.name != key+'.plan.json':
                raise SnapshotError('staged object plan name differs from identity')
            result = staging._stable_json(root/(key+'.result.json'))
            handoff = staging._stable_json(root/(key+'.handoff.json'))
            destination = root/(key+'.payload')
            if (handoff.get('contract') != retired.CONTRACT
                    or handoff.get('state') != 'D_names_removed_E_copy_retained'
                    or handoff.get('plan_identity_sha256') != key
                    or handoff.get('destination') != str(destination)):
                raise SnapshotError('staged object retirement receipt differs')
            removed_rows = handoff.get('removed')
            if not isinstance(removed_rows, list) or any(not isinstance(item, dict) for item in removed_rows):
                raise SnapshotError('staged object retirement member list is invalid')
            removed = {row.get('relative'): row.get('bytes') for row in removed_rows}
            if len(removed) != len(removed_rows):
                raise SnapshotError('staged object retirement has duplicate names')
            if (root/'retired-originals-v1').exists():
                copied = retired.closed_E_handoff(plan, result, destination,
                    original_retirement_root=root,preservation_cold=preservation_cold,
                    verified_preservation_archives=verified_archives)
            else:
                copied = retired.closed_E_handoff(plan, result, destination)
            if set(removed) != {row['relative'] for row in copied}:
                raise SnapshotError('staged object retirement is incomplete')
            additions = {}
            for row in copied:
                if removed[row['relative']] != row['bytes'] or row['sha256'] in objects or row['sha256'] in additions:
                    raise SnapshotError('staged object identity or length is duplicated')
                additions[row['sha256']] = {**row, 'path': destination/'cold'/row['relative'], 'batch': key}
            objects.update(additions)
        except (OSError, ValueError, KeyError, SnapshotError) as error:
            # One new incomplete batch must not hide the completed nine.
            deferred.append({'plan': plan_path.name, 'error_type': type(error).__name__})
    return objects, deferred


def attribute(objects: dict, *, progress=lambda _event: None, preservation_root=None, preservation_cold=None):
    matches = defaultdict(lambda: {'references': 0, 'inventories': set(), 'examples': []})
    inventories = sorted((sha, row) for sha, row in objects.items()
                         if row['relative'].endswith('.jsonl.gz'))
    completed, errors = [], []
    for inventory_sha, item in inventories:
        local = defaultdict(lambda: {'references': 0, 'examples': []})
        try:
            path = item['path']
            preserved = item.get('E_retired') is True
            before = None if preserved else list(signature(path))
            if not preserved and before != item['E_signature']:
                raise SnapshotError('staged inventory generation changed before attribution')
            rows = 0
            if preserved:
                if preservation_root is None:
                    raise SnapshotError('preserved inventory requires its original preservation owner')
                from scripts.staged_source_lineage import preserved_original_bytes
                original = io.BytesIO(preserved_original_bytes(Path(preservation_root), item,
                    **({'cold': preservation_cold} if preservation_cold is not None else {})))
            else:
                original = path
            with gzip.open(original, 'rb') as stream:
                while line := stream.readline(MAX_LINE+1):
                    if len(line) > MAX_LINE:
                        raise SnapshotError('staged inventory record exceeds the metadata bound')
                    row = json.loads(line)
                    if not isinstance(row, dict) or not isinstance(row.get('path'), str):
                        raise SnapshotError('staged inventory member is invalid')
                    if packed._safe_relative_path(row['path'], 'staged inventory member').as_posix() != row['path']:
                        raise SnapshotError('staged inventory path is noncanonical')
                    kind, storage = row.get('kind'), row.get('storage')
                    if kind == 'file':
                        if not isinstance(storage, dict) or type(row.get('size')) is not int or row['size'] < 0:
                            raise SnapshotError('staged inventory storage is invalid')
                        # Use the same v1/v2/v3 object-reference contract as
                        # restore. Real v2 chunks use object_sha256, not a
                        # separate sha256 field on each extent.
                        references = {digest for digest, _ in packed._storage_extents(storage, row['size'])}
                    elif kind in {'directory', 'symlink'}:
                        references = set()
                    else:
                        raise SnapshotError('staged inventory kind is invalid')
                    for digest in references & objects.keys():
                        match = local[digest]
                        match['references'] += 1
                        if len(match['examples']) < 4:
                            match['examples'].append(row['path'])
                    rows += 1
            if not preserved and list(signature(path)) != before:
                raise SnapshotError('staged inventory changed while being attributed')
        except (OSError, ValueError, TypeError, EOFError, SnapshotError) as error:
            errors.append({'sha256': inventory_sha, 'error_type': type(error).__name__})
            continue
        for digest, value in local.items():
            match = matches[digest]
            match['references'] += value['references']
            match['inventories'].add(inventory_sha)
            match['examples'].extend(value['examples'][:4-len(match['examples'])])
        completed.append({'sha256': inventory_sha, 'rows': rows})
        progress({'inventories_completed': len(completed), 'inventories_total': len(inventories),
                  'attributed_objects': len(matches)})
    archives, archive_errors = [], []
    archive_items = sorted((sha, row) for sha, row in objects.items() if row['relative'].endswith('.zip'))
    for archive_sha, item in archive_items:
        try:
            if item.get('E_retired') is True:
                # collect() already validated the exact preservation pin and
                # tombstone. ZIP member names are only hints, so do not decode
                # a large preserved opaque object to regenerate those hints.
                archives.append({'sha256': archive_sha, 'bytes': item['bytes'], 'members': 0,
                    'single_path_prefix_candidate': None, 'group_counts': {},
                    'unclassified_members': 0, 'preserved_name_census_skipped': True})
                continue
            before = list(signature(item['path']))
            if before != item['E_signature']:
                raise SnapshotError('staged archive generation changed before name census')
            groups, unknown = defaultdict(int), 0
            with zipfile.ZipFile(item['path']) as archive:
                members = archive.infolist()
                if len(members) > MAX_ARCHIVE_MEMBERS:
                    raise SnapshotError('staged archive member count exceeds metadata bound')
                for member in members:
                    if member.is_dir():
                        continue
                    name = member.filename
                    if packed._safe_relative_path(name, 'staged archive member').as_posix() != name:
                        raise SnapshotError('staged archive member path is noncanonical')
                    parts = name.split('/')
                    if len(parts) < 2:
                        unknown += 1
                    else:
                        group = '/'.join(parts[:2]) if parts[0] in {'training_prepared', 'raw', 'data'} else parts[0]
                        groups[group] += 1
            if list(signature(item['path'])) != before:
                raise SnapshotError('staged archive changed during name census')
            single = next(iter(groups)) if len(groups) == 1 and not unknown else None
            archives.append({'sha256': archive_sha, 'bytes': item['bytes'], 'members': sum(groups.values())+unknown,
                             'single_path_prefix_candidate': single,
                             'group_counts': dict(sorted(groups.items(), key=lambda pair: (-pair[1], pair[0]))[:5]),
                             'unclassified_members': unknown})
        except (OSError, ValueError, TypeError, EOFError, SnapshotError, zipfile.BadZipFile) as error:
            archive_errors.append({'sha256': archive_sha, 'error_type': type(error).__name__})
        progress({'inventories_completed': len(completed), 'inventories_total': len(inventories),
                  'archives_completed': len(archives)+len(archive_errors), 'archives_total': len(archive_items),
                  'attributed_objects': len(matches)})
    records = [{'sha256': sha, 'bytes': objects[sha]['bytes'], 'references': value['references'],
                'inventory_sha256': sorted(value['inventories']), 'example_paths': value['examples']}
               for sha, value in sorted(matches.items())]
    return {'inventories': completed, 'inventory_errors': errors, 'matches': records,
            'archive_name_census': archives, 'archive_errors': archive_errors,
            'archive_prefix_candidates': sum(item['single_path_prefix_candidate'] is not None for item in archives),
            'archive_mixed_or_unknown': sum(item['single_path_prefix_candidate'] is None for item in archives),
            'object_count': len(objects), 'object_bytes': sum(row['bytes'] for row in objects.values()),
            'attributed_objects': len(records), 'attributed_bytes': sum(row['bytes'] for row in records),
            'unattributed_objects': len(objects)-len(records),
            'payloads_read': False, 'complete_dataset_reconstructed': False, 'deletion_authorized': False}


def run(root: Path):
    root = Path(root).absolute()
    if root.is_symlink() or not root.is_dir() or root.resolve(strict=True) != root:
        raise SnapshotError('staged object attribution root redirected')
    descriptor = os.open(root/'orphan-attribution-owner.lock',
                         os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise SnapshotError('staged object attribution already has an owner') from error
        return _run_owned(root)
    finally:
        os.close(descriptor)


def _collect_for_attribution(root: Path):
    """Share mount verification only within this owner's read-only pin census."""
    if (root == Path('/srv/stockagent-workspace/migration/d-cold-object-staging-v1')
            and (root/'retired-originals-v1').is_dir()):
        from stockagent.data_sync.cold_primary import pin_read_batch
        # Each pin still checks the enrolled mount generation. Close the
        # batch and recheck the mount before returning anything to a writer.
        with pin_read_batch(Path('/srv/stockagent-packed')):
            return collect(root)
    return collect(root)


_PROTECTED_BASENAME = 'STOCKAGENT_STAGED_DEPENDENCIES'
_STAGING_ROOT = Path('/srv/stockagent-workspace/migration/d-cold-object-staging-v1')


def _additional_journal_proof(scope, root, local, stream):
    """Only extend an observed owner scope with disjoint, closed control journals."""
    ordinary = Path('/var/lib/stockagent/ordinary-archive/datasets')
    current = set(local._paths(root, ordinary))
    known = set(map(Path, scope['journals']))
    if not known <= current or len(known) != len(scope['journals']):
        return None
    extra = current - known
    stamps = {}
    total = 0
    for path in sorted(extra):
        if path.resolve(strict=True) != path:
            return None
        before = stream._signature(path)
        if before[6] != 1 or before[3] > MAX_LINE:
            return None
        header = json.loads(local.read_stable_bytes(path, maximum=MAX_LINE))
        base = root.parent / 'stream-source-repack-v1'
        owner = (path.relative_to(base).parts[0] if path.is_relative_to(base)
                 else path.relative_to(ordinary).parts[1])
        digest = header.get('plan_sha256')
        side = header.get('plan_ref')
        if (header.get('dataset') != owner or header.get('state') != 'completed'
                or not isinstance(digest, str) or len(digest) != 64
                or side != 'retirement-plan-' + digest + '.json' or Path(side).name != side):
            return None
        plan = path.parent / side
        if plan.resolve(strict=True) != plan:
            return None
        sig = stream._signature(plan)
        total += sig[3] + before[3]
        if sig[6] != 1 or total > MAX_LINE:
            return None
        # An intersecting evidence chain needs the full original owner, even
        # when the object previously had a different positive reference.
        proof = local.retirement.load_journal(path)
        if local._records(path, proof, scope['roles']):
            return None
        stamps[path] = before
        stamps[plan] = sig
    return current, stamps, total


def _protected_summary(scope, root):
    """Keep verified positive references only. No production release capability."""
    from collections import Counter
    from stockagent.data_sync.packed_object_placement import resolve_read
    from stockagent.data_sync import cold_primary, stream_repack as stream
    from scripts import staged_local_evidence as local
    import stat

    report = scope['owner']
    if (scope.get('contract') != 'stockagent.staged.protected-scope.v1'
            or scope['root'] != str(root) or scope['version'] != 1
            or any(scope.get(k) is not False for k in ('release', 'apply', 'dispatch'))
            or report.get('contract') != 'stockagent.staged-preserve-observation.147'
            or report.get('mode') != '--timer'
            or any(report.get(k) is not False for k in ('release','production_apply','dispatch'))
            or report.get('originals_removed') != 0 or report.get('official_state_writes') != 0
            or report['result']['required'] != [0, 0] or report['matched_paths'] != len(scope['positive'])
            or report['cold_groups'] != len(scope['groups']) or len(report['proofs']) != 2
            or report['local_journals'] != len(scope['journals'])
            or scope['owner_receipt'] not in scope['controls'].values()
            or not scope['controls'].keys() <= scope['files'].keys()):
        raise SnapshotError('staged evidence does not describe a bounded owner observation')

    roles = scope['roles']
    ids = {r['batch'] for r in roles.values()}
    archived = {h for h, r in roles.items() if r['role']=='retained'}
    if (len(roles) != 525 or len(ids) != report['plan_count'] or len(ids) != 9
            or len(archived) != 256 or len(scope['positive']) != 394
            or not scope['positive'].keys() <= scope['paths'].keys()
            or set().union(*map(set,scope['groups'].values())) != archived):
        raise SnapshotError('staged protected scope differs')
    names = {'retained': 'retired', 'primary': 'primary', 'pending': 'unresolved'}
    amounts = Counter()
    counts = Counter()
    for sha, row in roles.items():
        name = names[row['role']]
        member = root/(row['batch']+'.payload')/'cold'/row['relative']
        if (row['sha256'] != sha or str(member)!=row['path'] or row['E_retired'] is not (sha in archived)
                or (sha not in archived and str(member) not in scope['files'])):
            raise SnapshotError('staged object binding changed')
        counts[name] += 1
        amounts[name] += row['bytes']
    if any([counts[k],amounts[k]] != report['stats'][k] for k in names.values()):
        raise SnapshotError('staged protection totals differ')
    if (counts['primary'] != 249 or counts['unresolved'] != 20 or
            [counts['primary']+counts['unresolved'],amounts['primary']+amounts['unresolved']] != report['stats']['live']):
        raise SnapshotError('staged live totals differ')

    def fixed_names():
        if ({p.name for p in root.glob('*.plan.json')} != {k+'.plan.json' for k in ids}
                or {p.name for p in (root/'retired-originals-v1').glob('*.json')} != {k+'.json' for k in archived}
                or {p.parent.name for p in (root/'source-preservation-v1').glob('*/plan.json')} != scope['groups'].keys()
                or any(os.path.lexists(roles[h]['path']) for h in archived)):
            return False
        for raw, expected in scope['dirs'].items():
            st = os.lstat(raw)
            if not stat.S_ISDIR(st.st_mode) or [st.st_dev, st.st_ino] != expected:
                return False
        return True

    # This view may never be used as readback proof, to authorize preservation,
    # or to permit unlink. Keep the original partial attribution on any delta.
    if not fixed_names():
        return None
    extra = _additional_journal_proof(scope, root, local, stream)
    if extra is None:
        return None
    journals, checked, additional_bytes = extra
    d = Path('/srv/stockagent-packed')
    with cold_primary.pin_read_batch(d):
        for raw, (authority, relative) in scope['paths'].items():
            if (raw not in scope['files'] or Path(authority) not in (d,d/'.local-state/private-history')
                    or str(resolve_read(Path(authority),relative)) != raw):
                return None
        for raw, expected in scope['files'].items():
            if stream._signature(Path(raw)) != expected:
                return None
        if (not fixed_names() or any(stream._signature(path) != stamp for path, stamp in checked.items())
                or (checked and set(local._paths(root, Path('/var/lib/stockagent/ordinary-archive/datasets'))) != journals)):
            return None
    return {'state':'protected_metadata_only','object_count':sum(counts.values()),
            'closed_journal_delta':len(journals)-len(scope['journals']),'delta_control_bytes':additional_bytes,
            'object_bytes':sum(amounts.values()),'attributed_objects':counts['primary'],
            'attributed_bytes':amounts['primary'],'unattributed_objects':counts['unresolved'],
            'unattributed_bytes':amounts['unresolved'],'preserved_objects':counts['retired'],
            'preserved_bytes':amounts['retired'],'owner_receipt':scope['owner_receipt'],
            'positive_dependencies':len(scope['positive']),'owner_observed_epoch':report['epoch'],
            'deletion_authorized':False,'payloads_read':False,'complete_dataset_reconstructed':False}


def _read_scope(root, setting):
    """A root-owned, exact-SHA opt-in. No implicit enrollment of callers."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    path, sep, expected = setting.rpartition('#')
    source = Path(path)
    if (not sep or not source.is_absolute() or source.resolve(strict=True) != source
            or len(expected) != 64 or source.lstat().st_uid != 0 or source.lstat().st_mode & 0o077):
        raise SnapshotError('invalid protected scope path or identity')
    blob = read_stable_bytes(source,maximum=8*1024**2)
    if hashlib.sha256(blob).hexdigest() != expected:
        raise SnapshotError('invalid protected scope identity')
    value = json.loads(blob)
    if (not isinstance(value, dict) or not isinstance(value.get('roles'),dict)
            or not all(isinstance(row,dict) and isinstance(row.get('batch'),str) for row in value['roles'].values())
            or not isinstance(value.get('owner'),dict) or type(value['owner'].get('epoch')) not in (float,int)):
        raise SnapshotError('invalid protected scope header')
    return value


def _publish_scope(summary):
    """Report only the unresolved local cohort. Never imply completed recovery."""
    from stockagent.data_sync import storage_progress as progress
    from stockagent.service_layout import service_path
    now = time.time()
    if summary['state']=='protected_scope_deferred':
        row = progress.task('staged_cold_attribution','staged-objects',state='blocked',
            phase='staged_cold_attributed',observed=summary['owner_observed_epoch'],
            reason='source_or_copy_recheck_required',proof=False)
        _write_protected_projection(row,now,progress,service_path)
        return
    known, used = summary['attributed_objects'], summary['attributed_bytes']
    waiting, left = summary['unattributed_objects'], summary['unattributed_bytes']
    row = progress.task('staged_cold_attribution','staged-objects',state='blocked',
        phase='staged_cold_attributed',observed=summary['owner_observed_epoch'],
        done_items=known,total_items=known+waiting,done_bytes=used,total_bytes=used+left,
        reason='staged_cold_unresolved',proof=False,metrics={
            'attributed_objects':known,'attributed_bytes':used,'unattributed_objects':waiting,
            'staged_source_unresolved_objects':waiting,'staged_source_unresolved_bytes':left,
            'staged_deferred_batches':0,'staged_known_subset_objects':summary['object_count']})
    _write_protected_projection(row,now,progress,service_path)


def _write_protected_projection(row,now,progress,service_path):
    row.update(checked_at_utc=progress.iso(now),owner_state='unknown',eta={
        'state':'blocked','reason':row['reason'],'scope':'current_phase_only','unit':'items'})
    result={'contract':'stockagent.staged_source_projection.v1','observed_at_utc':progress.iso(now),'tasks':[row]}
    result['identity_sha256']=hashlib.sha256(json.dumps(result,sort_keys=True,separators=(',',':'),
        ensure_ascii=False).encode()).hexdigest()
    atomic_write_json(service_path('data_monitor/staged_source_progress.json',root=ROOT),result,durable=True)


def _run_owned(root: Path):
    output = root/'orphan-attribution-v1.json'
    if output.is_symlink():
        raise SnapshotError('staged object attribution output redirected')
    setting = os.environ.get(_PROTECTED_BASENAME) if root == _STAGING_ROOT else None
    if setting is not None:
        scope = None
        try:
            scope = _read_scope(root, setting)
            summary = _protected_summary(scope,root) if lookup_settings(root)[0] else None
        except (ValueError, TypeError, OSError, KeyError, SnapshotError):
            summary = None
        if summary is not None:
            _publish_scope(summary)
            return summary
    objects, deferred = _collect_for_attribution(root)
    if setting is not None:
        # On drift, run the native collector. Newly closed, unrelated plans
        # still receive the ordinary metadata attribution path. The protected
        # cohort never enters the automatic recovery or unlink branch.
        if scope is None:
            # Keep unrelated new batches visible even when the opt-in file
            # is lost. A batch containing any retired original stays parked.
            parked = {row['batch'] for row in objects.values() if row.get('E_retired')}
            action = '核對 STOCKAGENT_STAGED_DEPENDENCIES 檔案權限和 SHA-256，還原原始收據，等下一次排程'
            epoch = None
        else:
            held = {r['batch'] for r in scope['roles'].values()}
            parked = {r['batch'] for r in objects.values() if r['batch'] in held or r['sha256'] in scope['roles']}
            action = '保留上次驗收，原持有人只核對變動項並更新索引雜湊'
            epoch = scope['owner']['epoch']
        objects = {h:r for h,r in objects.items() if r['batch'] not in parked}
        deferred = [*deferred,*({'plan':k+'.plan.json','error_type':'StagedRecoveryGenerationChanged'}
                                for k in sorted(parked))]
        print(json.dumps({'state':'protected_scope_refresh_required','owner_observed_epoch':epoch,
                          'checked_at_epoch':time.time(),'next_action':action,'deletion_authorized':False},
                         ensure_ascii=False),file=sys.stderr)
        if not objects:
            _publish_scope({'state':'protected_scope_deferred','owner_observed_epoch':epoch})
            return {'state':'protected_scope_deferred','object_count':0,'object_bytes':0,
                    'attributed_objects':0,'attributed_bytes':0,'unattributed_objects':None,
                    'owner_observed_epoch':epoch,'deferred_batches':len(deferred),'deletion_authorized':False}
    key = hashlib.sha256(json.dumps({'objects': sorted((sha, row['bytes'], row['E_signature'])
        for sha, row in objects.items()), 'deferred': deferred}, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    if output.is_file():
        try:
            previous = json.loads(output.read_text())
        except (OSError, ValueError):
            previous = {}
        if (isinstance(previous, dict) and previous.get('contract') == CONTRACT and previous.get('input_identity_sha256') == key
                and previous.get('implementation_sha256') == IMPLEMENTATION_SHA256
                and previous.get('state') == 'metadata_attributed'
                and (not previous.get('inventory_errors') and not previous.get('archive_errors')
                     or time.time()-previous.get('observed_at_epoch', 0) < 300)):
            previous['last_checked_at_epoch'] = time.time()
            atomic_write_json(output, previous, durable=True)
            _refresh_recovery_candidates(root, objects, previous, deferred)
            return previous
    last = 0.0
    def progress(event):
        nonlocal last
        if time.monotonic()-last >= 5:
            last = time.monotonic()
            atomic_write_json(root/'orphan-attribution-progress.json',
                {'contract': CONTRACT+'.progress', 'state': 'running', 'progress': event,
                 'observed_at_epoch': time.time()})
    result = attribute(objects, progress=progress, preservation_root=root)
    result.update(contract=CONTRACT, state='metadata_attributed', input_identity_sha256=key,
                  implementation_sha256=IMPLEMENTATION_SHA256, deferred_batches=deferred,
                  observed_at_epoch=time.time(), last_checked_at_epoch=time.time())
    atomic_write_json(output, result, durable=True)
    _refresh_recovery_candidates(root, objects, result, deferred)
    return result


def main():
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    root = workspace_volume.path('migration')/'d-cold-object-staging-v1'
    result = run(root)
    if result.get('state') in {'protected_metadata_only','protected_scope_deferred'}:
        print(json.dumps(result,sort_keys=True))
        return
    print(json.dumps({key: result[key] for key in ('state', 'object_count', 'object_bytes',
        'attributed_objects', 'attributed_bytes', 'unattributed_objects')}, ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, KeyError, SnapshotError) as error:
        print(f'{type(error).__name__}: {error}', file=sys.stderr)
        raise SystemExit(1)
