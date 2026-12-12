"""Reconcile E preparations whose exact original historical versions reside on D."""
from __future__ import annotations

from contextlib import ExitStack
from itertools import batched, zip_longest
import json
import os
from pathlib import Path
import stat
import time

from stockagent.data_sync import packed_snapshots as p, stream_repack as s, temporary_e_authority
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.index_archive_existing import _locks, _source_inventory
from stockagent.data_sync.index_generation_diff import _same
from stockagent.data_sync.materialized_cache import process_references_many
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.retained_source_layout import CONTROL_BYTES, _object_path, _refs, stage_path

CONTRACT = 'stockagent.sealed_history_retirement.v1'
SCOPES = {'coinmetrics-community': 'private_cold', 'training-dataset-recipes': 'cold'}
RECEIPT = 'historical-E-retirement.json'
DRIVE_HISTORY = Path('/var/lib/stockagent/drive-migration/direct-packs')


def enrolled(row):
    name = row.get('dataset')
    return (name in SCOPES and row.get('origin') == SCOPES[name]
            and row.get('reason') == 'source_head_advanced' and row.get('E_prepared') is True)


def _document(path, maximum=2*1024**2):
    return json.loads(read_stable_bytes(path, maximum=maximum))


def _load(stage, dataset, expected):
    path = stage/RECEIPT
    if not os.path.lexists(path):
        return None
    if stage.is_symlink() or stage.resolve(strict=True) != stage:
        raise SnapshotError('historical E retirement stage is redirected')
    value = _document(path)
    if (value.get('contract') != CONTRACT or value.get('dataset') != dataset
            or value.get('manifest_sha256') != expected or value.get('identity_sha256') != s._identity(value)
            or value.get('state') not in {'readback_verified', 'completed'}):
        raise SnapshotError('historical E retirement receipt differs')
    return value


def completion(workspace, dataset, expected):
    if dataset not in SCOPES:
        return None
    stage = stage_path(workspace, dataset, expected)
    done = _load(stage, dataset, expected)
    if done is None or done['state'] != 'completed':
        return None
    cleanup = _document(stage/'cleanup.json')
    if (cleanup.get('contract') != s.CONTRACT+'.cleanup' or cleanup.get('state') != 'completed'
            or cleanup.get('old_manifest_sha256') != expected or cleanup.get('new_manifest_sha256') != expected
            or cleanup.get('prepared_sha256') != done.get('prepared_sha256')):
        raise SnapshotError('historical E retirement cleanup differs')
    return done


def _transaction(cold, stage, dataset, expected):
    if (stage.is_symlink() or stage.resolve(strict=True) != stage or stat.S_IMODE(stage.stat().st_mode) != 0o700
            or any(os.path.lexists(stage/name) for name in ('current-head-capacity-relief.json',
                                                           'retained-D-layout.json'))):
        raise SnapshotError('historical E stage ownership needs reconciliation')
    intent = {'contract': s.CONTRACT+'.intent', 'dataset': dataset, 'old_manifest_sha256': expected}
    if _document(stage/'intent.json', 16*1024) != intent:
        raise SnapshotError('historical E preparation intent differs')
    prepared = s._prepared_metadata(stage, dataset, expected)
    if prepared.get('packed_format') is not None or prepared.get('source_mode') is not None:
        raise SnapshotError('historical E preparation has a different owner')
    fixed = p.resolve_packed_snapshot_id(cold, dataset, prepared['old_snapshot_id'], require_objects=False)
    current = p.resolve_latest_packed(cold, dataset, require_objects=False)
    if (fixed.manifest_sha256 != expected or current.manifest_sha256 == expected
            or fixed.manifest['publisher']['node_id'] != p._resolve_node_id(cold)
            or prepared['files'] != fixed.manifest['source']['files']
            or prepared['logical_bytes'] != fixed.manifest['source']['logical_bytes']):
        raise SnapshotError('historical E preparation does not match a pinned older D version')
    return fixed, prepared


def _partial_objects(cold, stage, prepared):
    path = stage/'install.json'
    if not os.path.lexists(path):
        return []
    journal = _document(path, 32*1024**2)
    state = journal.get('state')
    if (journal.get('contract') != s.CONTRACT+'.install' or state not in {'installing', 'head_pending'}
            or journal.get('dataset') != prepared['dataset']
            or journal.get('old_manifest_sha256') != prepared['old_manifest_sha256']
            or journal.get('old_snapshot_id') != prepared['old_snapshot_id']
            or journal.get('prepared_sha256') != prepared['identity_sha256']
            or journal.get('pending') is not None
            or (state == 'installing' and journal.get('new_manifest_sha256') is not None)
            or not isinstance(journal.get('installed'), list)):
        raise SnapshotError('historical E interrupted install has unresolved journal work')
    members = {row['sha256']: row for row in [*prepared['packages'], prepared['inventory']]}
    result, seen = [], set()
    for row in journal['installed']:
        digest = row['sha256']
        if digest in seen or digest not in members or not isinstance(row.get('D_signature'), list):
            raise SnapshotError('historical E interrupted install object identity differs')
        seen.add(digest)
        member = members[digest]
        inventory = member is prepared['inventory']
        relative = p._object_relpath('inventories' if inventory else 'packs', digest,
                                     '.jsonl.gz' if inventory else '.zip').as_posix()
        item = {'sha256': digest, 'bytes': member['bytes'], 'relpath': relative}
        if state == 'head_pending':
            item['install_signature'] = row['D_signature']
        result.append(item)
    if state == 'head_pending':
        # A newer head may win before the E cleanup. The exact installed
        # manifest can still prove that its encoded payload was committed.
        snapshot = p.validate_slug(journal.get('snapshot_id'), 'interrupted install snapshot')
        fixed = p.resolve_packed_snapshot_id(cold, prepared['dataset'], snapshot, require_objects=False)
        manifest = fixed.manifest
        def identities(rows):
            return {(row['sha256'], row['bytes'], row['relpath']) for row in rows}
        if (fixed.manifest_sha256 != journal.get('new_manifest_sha256')
                or manifest['metadata'].get('physical_repack_original_manifest_sha256')
                   != prepared['old_manifest_sha256']
                or manifest['publisher']['node_id'] != p._resolve_node_id(cold)
                or manifest['source']['files'] != prepared['files']
                or manifest['source']['logical_bytes'] != prepared['logical_bytes']
                or seen != members.keys() or identities(_refs(manifest)) != identities(result)):
            raise SnapshotError('historical E interrupted successor differs from its original install')
    return result


def _members(prepared):
    result = [*prepared['packages'], prepared['inventory']]
    if isinstance(prepared.get('resume_index'), dict):
        result.append(prepared['resume_index'])
    return result


def _drive_original_members(cold, fixed):
    from stockagent.data_sync import drive_direct_packs as drive, drive_migration_spool as spool
    from stockagent.data_sync.local_migration_window import restore_waiver

    release = {'dataset': fixed.manifest['dataset'], 'snapshot_id': fixed.manifest['snapshot_id'],
               'manifest_sha256': fixed.manifest_sha256}
    if SCOPES.get(release['dataset']) != 'cold' or not restore_waiver():
        raise SnapshotError('historical original payloads are absent from D')
    plan = drive._completed_history_plan(DRIVE_HISTORY, release)
    if plan is None or plan['members'] != sorted(spool.encoded_members(cold, fixed),
                                                key=lambda item: (item['bytes'], item['relative'])):
        raise SnapshotError('historical Drive index does not cover the exact original version')
    return {item['relative']:item for item in plan['members']}


def plan(cold, stage, dataset, expected):
    fixed, prepared = _transaction(cold, stage, dataset, expected)
    if os.path.lexists(stage/temporary_e_authority.MARKER):
        temporary_e_authority._marker(stage, dataset, expected)
    prior = _load(stage, dataset, expected)
    refs = {r['relpath']: r for r in [*_refs(fixed.manifest), *_partial_objects(cold, stage, prepared)]}
    if prior is not None:
        reclaimable = prior['E_reclaimable_allocated_bytes']
    else:
        s._read_prepared(stage, dataset, expected)
        sizes = [(stage/item['name']).lstat() for item in _members(prepared)]
        reclaimable = sum(info.st_blocks*512 for info in sizes if info.st_nlink == 1)
    return {'D_read_bound_bytes': sum(row['bytes'] for row in refs.values()),
            'E_reclaimable_bytes': reclaimable, 'E_peak_growth_bytes': CONTROL_BYTES,
            'D_peak_growth_bytes': 0}


def _recent_readbacks(stage, dataset):
    """Share an encoded read in this wave only while the physical inode is identical."""
    receipts = list(stage.parent.glob('*/'+RECEIPT))
    if len(receipts) > 128:
        raise SnapshotError('too many historical E readback receipts')
    known = {}
    now = time.time()
    for receipt in receipts:
        try:
            result = _load(receipt.parent, dataset, receipt.parent.name)
            for row in result['D_objects']:
                checked = row['sha_checked_at_epoch']
                key = (row['relpath'], row['sha256'])
                if checked is not None and 0 <= now-checked <= 1800 and checked > known.get(key, (None, 0))[1]:
                    known[key] = (row['signature'], checked)
        except (OSError, ValueError, KeyError, AttributeError, TypeError, SnapshotError):
            continue  # A sibling cache can only save a read; verify missing entries again.
    return known


def retire(cold, workspace, materialized, dataset, expected, *, guard, progress, hash_batch):
    if dataset not in SCOPES:
        raise SnapshotError('historical E retirement dataset is outside its reviewed scope')
    stage = stage_path(workspace, dataset, expected)
    with _locks(cold, dataset, None):
        guard()
        if (done := completion(workspace, dataset, expected)) is not None:
            return done
        fixed, prepared = _transaction(cold, stage, dataset, expected)
        pin = (materialized/'.stream-repack-pins'/dataset/s._repack_pin_name(expected, stage),
               {'contract': s.CONTRACT+'.source-pin', 'dataset': dataset,
                'manifest': {'snapshot_id': prepared['old_snapshot_id']},
                'manifest_sha256': expected, 'stage': str(stage)})
        installed = _partial_objects(cold, stage, prepared)
        if os.path.lexists(pin[0]) or not any('install_signature' in item for item in installed):
            s._check_repack_pin(pin)
        else:
            # The publisher clears its own pin after a successful commit.
            # The held retention lock protects both exact manifests until
            # this synchronous cleanup finishes.
            pin = None
        previous = _load(stage, dataset, expected)
        refs = {r['relpath']: r for r in [*_refs(fixed.manifest), *installed]}
        D_objects = []
        known = _recent_readbacks(stage, dataset)
        fresh = {}
        parked = []
        cloud_members = None
        reused_install_objects = 0
        archive_inventory = fixed.manifest['archive']['inventory']
        fixed_successor = any('install_signature' in item for item in installed)
        for relative, item in sorted(refs.items()):
            try:
                source = _object_path(cold, item)
            except FileNotFoundError:
                if (not fixed_successor or relative == archive_inventory['relpath']
                        or 'install_signature' in item):
                    raise
                if cloud_members is None:
                    cloud_members = _drive_original_members(cold, fixed)
                parked.append(cloud_members[relative])
                continue
            current = s._signature(source)
            if not stat.S_ISREG(current[2]) or current[3] != item['bytes']:
                raise SnapshotError('historical D object size or type differs')
            old, checked_at = known.get((relative, item['sha256']), (None, 0))
            reused = s._generation_matches(source, old, current)
            install_signature = item.get('install_signature')
            # Read the original logical inventory below even if its encoding
            # is also present in the completed install. Other exact unchanged
            # install objects need no second SHA pass.
            reuse_install = (relative != archive_inventory['relpath'] and not reused
                             and install_signature is not None and s._signature_matches(source, install_signature))
            reused_install_objects += reuse_install
            D_objects.append({'relpath': relative, 'sha256': item['sha256'], 'signature': current,
                              'sha_checked_at_epoch': checked_at if reused else None,
                              **({'verified_by_original_install': True} if reuse_install else {})})
            if (relative != archive_inventory['relpath'] or previous is not None) and not (reused or reuse_install):
                fresh[source] = item
        started = time.monotonic()
        if previous is None:
            s._read_prepared(stage, dataset, expected)
            sizes = [(stage/item['name']).lstat() for item in _members(prepared)]
            reclaimable = sum(info.st_blocks*512 for info in sizes if info.st_nlink == 1)
            e_inv = prepared['inventory']
            d_inventory = _source_inventory(_object_path(cold, archive_inventory), archive_inventory['sha256'],
                                            archive_inventory['bytes'], (), guard=guard)
            e_inventory = _source_inventory(stage/e_inv['name'], e_inv['sha256'], e_inv['bytes'], (), guard=guard)
            def compare():
                for left, right in zip_longest(d_inventory, e_inventory):
                    if left is None or right is None or left['path'] != right['path'] or not _same(left, right):
                        raise SnapshotError('historical D and sealed E logical inventories differ')
                    yield left
            p._validate_inventory(fixed.manifest, compare(), retain_object_members=False)
        elif previous['prepared_sha256'] != prepared['identity_sha256']:
            raise SnapshotError('historical E readback no longer matches its preparation')
        else:
            reclaimable = previous['E_reclaimable_allocated_bytes']
        checked, work = 0, sum(item['bytes'] for item in fresh.values())
        def report():
            progress({'stage': 'verifying_historical_D', 'encoded_bytes_validated': checked,
                      'encoded_bytes_total': work})
        report()
        for batch in batched(fresh, 8):
            guard()
            results = hash_batch(batch)
            for path in batch:
                if results.get(path) != fresh[path]['sha256']:
                    raise SnapshotError('historical D readback SHA differs')
                checked += fresh[path]['bytes']
            report()
        for row in D_objects:
            if s._signature(_object_path(cold, refs[row['relpath']])) != row['signature']:
                raise SnapshotError('historical D inode changed during readback')
            if row['sha_checked_at_epoch'] is None and not row.get('verified_by_original_install'):
                row['sha_checked_at_epoch'] = time.time()
        proof = {'contract': CONTRACT, 'dataset': dataset, 'manifest_sha256': expected,
                 'snapshot_id': prepared['old_snapshot_id'], 'prepared_sha256': prepared['identity_sha256'],
                 'origin': SCOPES[dataset], 'state': 'readback_verified', 'D_objects': D_objects,
                 'D_independent_SHA_bytes': checked, 'D_read_elapsed_seconds': time.monotonic()-started,
                 'D_reconciled_install_objects': len(installed), 'D_reused_install_objects': reused_install_objects,
                 'new_D_payload_bytes': 0,
                 'E_reclaimable_allocated_bytes': reclaimable, 'verified_at_epoch': time.time()}
        if parked:
            proof['original_encoded_members_in_Drive'] = parked
        proof['identity_sha256'] = s._identity(proof)
        atomic_write_json(stage/RECEIPT, proof, durable=True)
        guard()
        s._check_repack_pin(pin)
        with ExitStack() as reader_boundary:
            if os.path.lexists(stage/temporary_e_authority.MARKER):
                reader_boundary.enter_context(temporary_e_authority._reader_boundary(stage))
                marker = temporary_e_authority._marker(stage, dataset, expected)
                view = temporary_e_authority._withdraw_locked(stage, marker, expected)
            else:
                if process_references_many([stage]):
                    raise SnapshotError('historical E stage has a running process reference')
                view = temporary_e_authority.read_retirement(stage, {
                    'dataset': dataset, 'old_manifest_sha256': expected, 'new_manifest_sha256': expected})
            if view is not None:
                proof['temporary_E_authority_retirement'] = view
            progress({'stage': 'retiring_historical_E', 'files_total': len(_members(prepared))})
            cleanup = s._retire_prepared_members(stage, prepared, expected)
        proof.update(state='completed', completed_at_epoch=time.time(), E_cleanup=cleanup)
        proof['identity_sha256'] = s._identity(proof)
        atomic_write_json(stage/RECEIPT, proof, durable=True)
        return proof
