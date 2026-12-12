#!/usr/bin/env python3
"""Retire one superseded streamed D release under the original storage locks."""
from __future__ import annotations

import argparse
import hashlib
from itertools import chain
import json
import os
from pathlib import Path
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from stockagent.data_sync import packed_snapshots, private_handoff_retirement, private_repack_history, repack_retirement, stream_repack, workspace_volume
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.dataset_migration import private_history_root
from stockagent.data_sync.dataset_version_layout import version_policy
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.materialized_cache import process_references_many

COLD = Path('/srv/stockagent-packed')
ORDINARY_RETIREMENT_ROOT = Path('/var/lib/stockagent/ordinary-archive/datasets')


def _exact_repair_journals(stage, dataset, old_sha, prepared, cached):
    """Find repairs based on the exact installed successor of this repack."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes

    try:
        install = json.loads(read_stable_bytes(stage/'install.json', maximum=32*1024**2))
    except FileNotFoundError:
        return
    if (not isinstance(install, dict) or install.get('contract') != stream_repack.CONTRACT+'.install'
            or install.get('state') != 'head_pending' or install.get('dataset') != dataset
            or install.get('old_manifest_sha256') != old_sha
            or install.get('old_snapshot_id') != prepared['old_snapshot_id']
            or install.get('prepared_sha256') != prepared['identity_sha256']):
        raise SnapshotError('exact retirement proof install identity differs')
    anchor = packed_snapshots._validate_hash(install.get('new_manifest_sha256'), 'installed anchor SHA')
    if cached is not None:
        if cached['anchor_manifest_sha256'] != anchor:
            raise SnapshotError('cached exact retirement anchor differs')
        paths = [stage.parent/cached['repair_source_manifest_sha256']/'missing-anchor-repair'/anchor/cached['journal_name']]
    else:
        paths = sorted(stage.parent.glob('*/missing-anchor-repair/'+anchor+'/exact-history-retirement-*.json'))
    if len(paths) > 256 or any(re.fullmatch('[a-f0-9]{64}', path.parents[2].name) is None for path in paths):
        raise SnapshotError('exact retirement proof paths exceed their scope')
    for path in paths:
        yield path, path.parents[2].name


def completed_ordinary_retirement(cold: Path, stage: Path, dataset: str, old_sha: str, *,
                                  private=False, state_root=ORDINARY_RETIREMENT_ROOT,
                                  cached=None):
    """Recognize a committed retirement by the other original owner, read-only.

    This closes only obsolete metadata work. It never authorizes an unlink,
    reconstructs payloads, modifies either owner's receipt, or credits bytes.
    Absence without the exact completed plan remains unknown.
    """
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    from stockagent.data_sync.packed_object_placement import regular_document
    name = packed_snapshots.validate_slug(dataset, 'dataset')
    old = packed_snapshots._validate_hash(old_sha, 'old manifest SHA')
    if type(private) is not bool:
        raise SnapshotError('ordinary retirement authority differs')
    authority = 'private' if private else 'public'
    root = Path(state_root).absolute()/authority/name
    if root.is_symlink() or (root.exists() and root.resolve(strict=True) != root):
        raise SnapshotError('ordinary retirement proof root redirected')
    if (cold.is_symlink() or cold.resolve(strict=True) != cold
            or stage.is_symlink() or stage.resolve(strict=True) != stage):
        raise SnapshotError('ordinary retirement source authority redirected')
    prepared = stream_repack._prepared_metadata(stage, name, old)
    snapshot = packed_snapshots.validate_slug(prepared['old_snapshot_id'], 'old snapshot')
    relative = f'manifests/{name}/{snapshot}.json'
    target = cold/relative
    if os.path.lexists(target):
        return None
    if cached is not None:
        repair = cached.get('repair_source_manifest_sha256') if isinstance(cached, dict) else None
        prefix = 'exact-history-retirement-' if repair is not None else 'ordinary-history-retirement-'
        if (not isinstance(cached, dict) or cached.get('contract') != 'stockagent.prior_ordinary_retirement.v1'
                or cached.get('dataset') != name or cached.get('old_manifest_sha256') != old
                or cached.get('old_snapshot_id') != snapshot or cached.get('authority') != authority
                or re.fullmatch('[a-f0-9]{64}', str(cached.get('anchor_manifest_sha256', ''))) is None
                or (repair is not None and (not isinstance(repair, str) or re.fullmatch('[a-f0-9]{64}', repair) is None))
                or re.fullmatch(prefix+'[a-f0-9]{64}\\.json',
                                str(cached.get('journal_name', ''))) is None):
            raise SnapshotError('cached ordinary retirement proof identity differs')
        paths = ([(root/cached['anchor_manifest_sha256']/cached['journal_name'], None)] if repair is None
                 else _exact_repair_journals(stage, name, old, prepared, cached))
    else:
        paths = []
        anchors = sorted(root.iterdir()) if root.is_dir() else []
        if len(anchors) > 256:
            raise SnapshotError('ordinary retirement proof anchors exceed bounds')
        for anchor in anchors:
            if not re.fullmatch('[a-f0-9]{64}', anchor.name):
                continue
            if anchor.is_symlink() or not anchor.is_dir():
                raise SnapshotError('ordinary retirement proof anchor redirected')
            paths.extend((path, None) for path in anchor.glob('ordinary-history-retirement-*.json'))
        if len(paths) > 512:
            raise SnapshotError('ordinary retirement proofs exceed bounds')
        paths = chain(paths, _exact_repair_journals(stage, name, old, prepared, None))
    for path, repair in paths:
        if path.is_symlink() or path.resolve(strict=True) != path:
            raise SnapshotError('ordinary retirement proof redirected')
        before = stream_repack._signature(path)
        header = regular_document(path)
        if header.get('state') != 'completed':
            continue
        if 'plan' not in header:
            ref = header.get('plan_ref')
            if not isinstance(ref, str) or not re.fullmatch(r'retirement-plan-[a-f0-9]{64}\.json', ref):
                raise SnapshotError('ordinary retirement proof plan reference differs')
            sidecar = path.parent/ref
            if (sidecar.is_symlink() or sidecar.resolve(strict=True) != sidecar
                    or not sidecar.is_file() or sidecar.stat().st_size > 64*1024**2):
                raise SnapshotError('ordinary retirement proof plan exceeds bounds or is redirected')
        journal = repack_retirement.load_journal(path)
        plan = journal.get('plan')
        contract = private_repack_history.CURRENT_CONTRACT if repair is None else private_repack_history.EXACT_CONTRACT
        prefix = 'ordinary-history-retirement-' if repair is None else 'exact-history-retirement-'
        if (journal.get('contract') != contract
                or journal.get('dataset') != name
                or journal.get('new_manifest_sha256') != path.parent.name
                or journal.get('retention_fence') != 'fixed-validated-anchor-and-all-current-heads-v2'
                or (repair is not None and journal.get('coverage_contract') != private_repack_history.COVERAGE_CONTRACT+'.values')
                or not isinstance(plan, dict)
                or journal.get('plan_sha256') != stream_repack._identity(plan)
                or path.name != prefix+journal['plan_sha256']+'.json'):
            raise SnapshotError('ordinary retirement proof plan identity differs')
        items, versions, removed = plan.get('items'), plan.get('versions'), journal.get('removed')
        if (not isinstance(items, list) or not isinstance(versions, list) or not isinstance(removed, list)
                or not all(isinstance(row, dict) and isinstance(row.get('relative'), str) for row in items)
                or not all(isinstance(value, str) for value in removed)):
            raise SnapshotError('ordinary retirement proof members differ')
        names = [item['relative'] for item in items]
        if (len(set(names)) != len(names) or len(set(removed)) != len(removed)
                or set(removed) != set(names) or journal.get('pending') is not None):
            raise SnapshotError('ordinary retirement proof is not fully committed')
        matches = [row for row in versions if isinstance(row, dict) and row.get('sha256') == old
                   and row.get('snapshot_id') == snapshot and row.get('relative') == relative]
        if not matches:
            continue
        manifest_items = [row for row in items if row.get('kind') == 'manifest' and row['relative'] == relative]
        if (len(matches) != 1 or len(manifest_items) != 1
                or matches[0].get('signature') != manifest_items[0].get('signature')):
            raise SnapshotError('ordinary retirement proof exact manifest differs')
        raw = read_stable_bytes(path, maximum=65536)
        digest = hashlib.sha256(raw).hexdigest()
        if (stream_repack._signature(path) != before
                or cached is not None and (cached.get('journal_sha256') != digest
                    or cached.get('plan_sha256') != journal['plan_sha256'])):
            raise SnapshotError('ordinary retirement proof changed')
        repack_retirement._require_not_current_head(cold, name, old, snapshot)
        if os.path.lexists(target):
            return None
        return {'contract': 'stockagent.prior_ordinary_retirement.v1', 'dataset': name,
                'old_manifest_sha256': old, 'old_snapshot_id': snapshot, 'authority': authority,
                'anchor_manifest_sha256': path.parent.name, 'journal_name': path.name,
                'journal_sha256': digest, 'plan_sha256': journal['plan_sha256'],
                'completed_at_epoch': journal.get('completed_at_epoch'),
                **({'repair_source_manifest_sha256': repair} if repair is not None else {}),
                'completion_scope': 'exact_old_manifest_only', 'new_deletions': False}
    return None


def immutable_process_references(paths):
    """Batch metadata for the original generation-checked regular-file plan.

    Resolve each parent once, stat every leaf and retain FD/mmap/inode-alias
    checks. Publication owners and final generation checks remain unchanged.
    """
    return process_references_many(paths, immutable_regular_paths=True)


def allocation_totals(items):
    """Keep D cleanup and retirement of relocated E objects separate."""
    objects = [item for item in items if item['kind'] == 'object']
    return {'estimated_allocated_bytes_reclaimed': sum(item.get('allocated_bytes',0)
                for item in objects if 'placement' not in item),
            'estimated_E_allocated_bytes_reclaimed': sum(item.get('allocated_bytes',0)
                for item in objects if 'placement' in item)}


def packing_evidence(receipt: dict) -> dict:
    """Keep whole-source and unique-representative hash scopes distinct."""
    if repack_retirement.legacy_e_pair(receipt):
        return {'legacy_fixed_inventories_compared':True, 'replacement_encoded_sha_checked':True,
                'old_source_member_hashes_checked_while_packing':False, 'source_payload_reread':False}
    format_name = receipt.get('packed_format')
    if format_name == 'same-root-subset-v1':
        if (receipt.get('source_mode') != 'private_same_root_inventory_reuse'
                or receipt.get('private') is not True
                or receipt.get('source_inventory_sha_compared') is not True
                or receipt.get('source_member_sha_streamed') is not False):
            raise SnapshotError('same-root retirement receipt lacks its metadata-only scope')
        return {'old_source_member_hashes_checked_while_packing': False,
                'source_inventory_sha_compared': True, 'source_payload_reread': False}
    if format_name == 'content-alias-v3':
        if (receipt.get('unique_content_sha_streamed') is not True
                or receipt.get('all_original_occurrences_reread') is not False):
            raise SnapshotError('v3 retirement receipt lacks its unique-content hash scope')
        return {'old_source_member_hashes_checked_while_packing': False,
                'unique_content_sha_streamed': True, 'all_original_occurrences_reread': False}
    if format_name == 'historical-shared-v1':
        from stockagent.data_sync.historical_repack import RECEIPT_STATE
        shared=receipt.get('shared_content')
        if (receipt.get('state') != RECEIPT_STATE or receipt.get('moving_head_updated') is not False
                or receipt.get('private') is not False
                or receipt.get('source_mode') != 'D_streamed_to_E_dataset_pack'
                or not isinstance(shared,dict)
                or re.fullmatch('[a-f0-9]{64}',str(shared.get('identity_sha256',''))) is None
                or re.fullmatch('[a-f0-9]{64}',str(receipt.get('streaming_D_readback',''))) is None):
            raise SnapshotError('historical shared retirement lacks its streaming readback binding')
        # check_replacement additionally verifies the fixed readback's complete
        # original counts and every current installed object generation.
        return {'old_source_member_hashes_checked_while_packing':False,
                'shared_original_values_stream_readback':True,'all_original_occurrences_reread':False}
    if format_name is not None:
        raise SnapshotError('retirement receipt has an unknown packed format')
    return {'old_source_member_hashes_checked_while_packing': True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset', required=True)
    parser.add_argument('--old-manifest-sha256', required=True)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--private-source', action='store_true')
    parser.add_argument('--history', action='store_true')
    args = parser.parse_args()
    name = packed_snapshots.validate_slug(args.dataset, 'dataset')
    old = packed_snapshots._validate_hash(args.old_manifest_sha256, 'old manifest SHA')
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    workspace = Path(config['mount_point'])
    _check_d_primary_mount(COLD)
    if args.private_source and name not in stream_repack.PRIVATE_REPACK_DATASETS:
        raise SnapshotError('private retirement dataset is not enrolled')
    if args.history and not args.private_source:
        raise SnapshotError('this history mode is restricted to an enrolled private source')
    cold = private_history_root(COLD, version_policy(ROOT), initialize=False) if args.private_source else COLD
    stage = workspace/'migration/stream-source-repack-v1'/name/old
    pair = repack_retirement.LEGACY_E_PAIRS.get(name)
    legacy = not args.private_source and not args.history and pair is not None and pair[0] == old
    if legacy:
        if stage.resolve() != stage:
            raise SnapshotError('legacy E comparison stage redirected')
        stage.mkdir(parents=True, mode=0o700, exist_ok=True)
    if stage.is_symlink() or stage.resolve(strict=True) != stage:
        raise SnapshotError('retirement stage is redirected')
    if legacy:
        new = pair[1]
    else:
        journal_path = stage/'install.json'
        if journal_path.is_symlink() or not journal_path.is_file():
            raise SnapshotError('retirement install record is missing')
        install = json.loads(journal_path.read_text())
        new = packed_snapshots._validate_hash(install.get('new_manifest_sha256'), 'new manifest SHA')
    receipt_path = workspace/'migration/source-local-exact-repack'/name/(new+'.json')
    if receipt_path.is_symlink() or not receipt_path.is_file():
        raise SnapshotError('retirement published receipt is missing')
    receipt = json.loads(receipt_path.read_text())
    if ((legacy and not repack_retirement.legacy_e_pair(receipt)) or receipt.get('old_manifest_sha256') != old
            or (receipt.get('private') is True) != args.private_source):
        raise SnapshotError('retirement receipt old manifest differs')
    evidence = packing_evidence(receipt)
    def guard():
        workspace_volume.check(c=config)
        _check_d_primary_mount(COLD)
        if args.private_source and private_history_root(COLD, version_policy(ROOT), initialize=False) != cold:
            raise SnapshotError('private retirement D authority changed')
    common = {'materialized': Path('/srv/stockagent-packed-materialized'),
              'retention_state': Path('/var/lib/stockagent-packed-retention'),
              'extra_locks': (Path('/var/lib/stockagent/backup-stream/cycle.lock'),
                              Path('/var/lib/stockagent/lakehouse-control/source-replication-owner.lock')),
              'guard': guard, 'apply': args.apply}
    if args.private_source and args.history:
        anchor = cold/'manifests'/name/(receipt['new_snapshot_id']+'.json')
        history_owner = (private_repack_history.retire if os.path.lexists(anchor)
                         else private_repack_history.repair_missing_anchor)
        outcome = history_owner(cold, stage, receipt,
            public_index=workspace/'migration/d-cold-object-staging-v1/catalog-index-cache.json',
            process_check=immutable_process_references, **common)
    elif args.private_source:
        anchor = cold/'manifests'/name/(receipt['new_snapshot_id']+'.json')
        owner = (private_handoff_retirement.retire if os.path.lexists(anchor)
                 else private_repack_history.repair_missing_anchor)
        outcome = repack_retirement.retry_with_replacement_recheck(owner, cold, stage, receipt,
            public_index=workspace/'migration/d-cold-object-staging-v1/catalog-index-cache.json',
            process_check=immutable_process_references,
            **({} if owner is private_handoff_retirement.retire else {'pending_original': True}), **common)
    else:
        outcome = repack_retirement.retry_with_replacement_recheck(repack_retirement.retire, cold, stage, receipt,
            catalog=Path('/var/lib/stockagent/backup-stream/catalog.json'),
            observation=Path('/var/lib/stockagent/backup-stream/catalog-observation.json'),
            manifest_cache_root=workspace_volume.path('verify', create=True)/'retirement-manifest-references-v1',
            manifest_cache_reserve_bytes=workspace_volume.scratch_write_reserve(config, migration=True),
            cache=workspace/'migration/d-cold-object-staging-v1/catalog-index-cache.json', **common)
    items = outcome.get('plan', {}).get('items', [])
    result = {'dataset': name, 'state': outcome['state'], 'apply': args.apply,
              'manifest_reference_scan': outcome.get('manifest_reference_scan'),
              'old_manifest_sha256': old, 'new_manifest_sha256': new,
              'object_count': sum(x['kind'] == 'object' for x in items),
              'object_bytes': sum(x['bytes'] for x in items if x['kind'] == 'object'),
              'versions_removed': outcome.get('versions_removed', 0),
              'protected_versions': outcome.get('protected_versions', 0),
              'coverage_protected_versions': outcome.get('coverage_protected_versions', 0),
              **allocation_totals(items),
              **evidence,
              'independent_D_readback': False, 'NAS_accepted': False,
              'observed_at_epoch': time.time()}
    if outcome.get('missing_anchor_repair') is not None:
        result.update(missing_anchor_repair=outcome['missing_anchor_repair'],
            new_manifest_sha256=outcome['missing_anchor_repair']['fixed_anchor_manifest_sha256'],
            object_bytes_removed=result['object_bytes'])
        if not args.history:
            result['original_release_removed'] = outcome['missing_anchor_repair']['original_release_removed']
    if args.apply:
        if args.history:
            receipt['history_retirement'] = result
            receipt['history_sweep_next_epoch'] = time.time()+(
                3600 if outcome['state'] in {'no_unpinned_history', 'retained_unique_history'} else 60)
        else:
            receipt['old_release_removed'] = result.get('original_release_removed', True)
            receipt['retirement'] = result
        atomic_write_json(receipt_path, receipt, durable=True)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, ValueError, SnapshotError) as error:
        print(f'{type(error).__name__}: {error}', file=sys.stderr)
        raise SystemExit(1)
