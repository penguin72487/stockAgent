"""Follow source-hashed physical encodings through their original owner journals.

Old manifests may have been retired after a committed migration. The sealed E
preparation, D install journal and matching publication receipt still bind each
exact old/new identity. These proofs never claim historical byte recovery, NAS
acceptance, or permission to delete a source. The caller fences its chosen head
again before publishing or changing a durable reference.
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

from stockagent.data_sync import packed_snapshots as p, private_subset_reuse as subset, stream_repack as s
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_member_stream import read_stable_bytes


def source_layout_confirmed(cold: Path, dataset: str, manifest: dict, *, limit=32,
                            workspace=Path('/srv/stockagent-workspace'), resolve_snapshot=None) -> bool:
    """Prove reused objects originate in source-layout generations, metadata only.

    A current manifest's write policy describes newly created objects, not the
    old packs it still references. Missing history is unknown and remains a
    repack candidate; the fixed-source owner still checks every member.
    """
    from stockagent.data_sync import packed_sqlite_delta as delta
    if manifest.get('schema_version')==delta.SCHEMA:
        return manifest['archive'].get('format')==delta.FORMAT and delta.eligible(dataset,manifest.get('metadata'))
    resolve_snapshot = p.resolve_packed_snapshot_id if resolve_snapshot is None else resolve_snapshot
    active, seen = None, set()
    for _ in range(limit):
        try:
            archive = manifest['archive']
            objects = archive.get('objects')
            if active is not None:
                if not isinstance(objects, list):
                    return False
                references = {item['sha256'] for item in objects if isinstance(item, dict) and 'sha256' in item}
                if len(references) != len(objects):
                    return False
                active &= references
                if not active:
                    return True
            if archive.get('new_pack_layout') != 'source-dataset-v1':
                return False
            if archive.get('external_reused_files', 0):
                # The ordinary zero-reuse shortcut cannot establish the
                # physical origin of another dataset's objects. Follow the
                # durable, fixed, same-private-authority comparison instead.
                from stockagent.data_sync import private_subset_reuse as subset
                old = manifest.get('metadata', {}).get('physical_repack_original_manifest_sha256')
                if (cold != s.PRIVATE_REPACK_ROOT or dataset not in subset.REVIEWED_PAIRS
                        or not isinstance(old, str) or re.fullmatch(r'[a-f0-9]{64}', old) is None):
                    return False
                stage = Path(workspace)/'migration/stream-source-repack-v1'/dataset/old
                prepared = s._prepared_metadata(stage, dataset, old)
                return (prepared.get('packed_format') == subset.FORMAT
                        and prepared.get('donor_source_layout_confirmed') is True
                        and prepared.get('archive') == archive)
            reused = archive.get('reused_files')
            if type(reused) is not int or reused < 0:
                return False
            selection = manifest.get('source', {}).get('selection') or {}
            if not isinstance(selection, dict):
                return False
            has_virtual_sources = bool(selection.get('retained_source_contract') or selection.get('incremental_base'))
            if reused == 0 and not has_virtual_sources:
                return True
            if reused == 0 and has_virtual_sources:
                # Exact repacks keep the original source-selection provenance,
                # even though all physical objects were rebuilt. The sealed
                # original-owner transaction proves their layout independently
                # of an older manifest that retention may already have removed.
                from stockagent.data_sync.dataset_migration import _exact_repack_refresh_successor
                original = manifest.get('metadata', {}).get('physical_repack_original_manifest_sha256')
                if isinstance(original, str) and re.fullmatch('[a-f0-9]{64}', original):
                    stage = Path(workspace)/'migration/stream-source-repack-v1'/dataset/original
                    prepared = s._prepared_metadata(stage, dataset, original)
                    private = cold == s.PRIVATE_REPACK_ROOT
                    proof = _exact_repack_refresh_successor(cold, Path(workspace),
                        {'dataset': dataset, 'publish': not private},
                        {'domain': 'host_private' if private else 'shared',
                         'snapshot_id': prepared['old_snapshot_id'], 'manifest_sha256': original})
                    if proof is not None:
                        from stockagent.data_sync import packed_snapshots as packed
                        if proof['manifest_sha256'] == hashlib.sha256(packed._canonical_json_bytes(manifest)).hexdigest():
                            return True
            if not isinstance(objects, list):
                return False
            references = {item['sha256'] for item in objects if isinstance(item, dict) and 'sha256' in item}
            if len(references) != len(objects):
                return False
            active = references if active is None else active & references
            if not active:
                return True
            base = archive.get('base_snapshot_id')
            if not isinstance(base, str) or base in seen:
                return False
            seen.add(base)
            manifest = resolve_snapshot(cold, dataset, base, require_objects=False).manifest
        except (OSError, ValueError, RuntimeError, KeyError, TypeError):
            return False
    return False


def transition(cold: Path, workspace: Path, dataset: str, *, old_sha: str, old_id: str,
               new_sha: str, new_id: str, private: bool, files: int, logical_bytes: int,
               current_manifest: dict | None = None) -> dict:
    """Verify one exact source-hashed commit, optionally against its live manifest."""
    p.validate_slug(dataset, 'repack evidence dataset')
    p.validate_slug(old_id, 'original snapshot')
    p.validate_slug(new_id, 'new snapshot')
    p._validate_hash(old_sha, 'original manifest SHA')
    p._validate_hash(new_sha, 'new manifest SHA')
    if type(private) is not bool or any(type(x) is not int or x < 0 for x in (files, logical_bytes)):
        raise SnapshotError('repack evidence scope or counts differ')
    stage = Path(workspace)/'migration/stream-source-repack-v1'/dataset/old_sha
    if stage.is_symlink() or stage.resolve(strict=True) != stage:
        raise SnapshotError('refresh repack stage redirected')
    prepared = s._prepared_metadata(stage, dataset, old_sha)
    if (prepared.get('old_snapshot_id') != old_id or prepared.get('files') != files
            or prepared.get('logical_bytes') != logical_bytes):
        raise SnapshotError('refresh repack source identity differs')
    subset_mode = prepared.get('packed_format') == subset.FORMAT
    if current_manifest is not None:
        if (current_manifest.get('dataset') != dataset or current_manifest.get('snapshot_id') != new_id
                or hashlib.sha256(p._canonical_json_bytes(current_manifest)).hexdigest() != new_sha
                or current_manifest.get('metadata', {}).get('physical_repack_original_manifest_sha256') != old_sha
                or current_manifest['source'].get('files') != files
                or current_manifest['source'].get('logical_bytes') != logical_bytes):
            raise SnapshotError('refresh repack current manifest identity differs')
        shape = {**current_manifest, 'snapshot_id': old_id}
        if s._archive(prepared, shape) != current_manifest['archive']:
            raise SnapshotError('refresh repack archive differs from prepared source')
    journal = json.loads(read_stable_bytes(stage/'install.json', maximum=32*1024**2))
    receipt_path = Path(workspace)/'migration/source-local-exact-repack'/dataset/(new_sha+'.json')
    receipt = json.loads(read_stable_bytes(receipt_path, maximum=1024**2))
    if (not isinstance(journal, dict) or journal.get('contract') != s.CONTRACT+'.install'
            or journal.get('state') != 'head_pending' or journal.get('dataset') != dataset
            or journal.get('old_manifest_sha256') != old_sha or journal.get('old_snapshot_id') != old_id
            or journal.get('prepared_sha256') != prepared['identity_sha256']
            or journal.get('new_manifest_sha256') != new_sha or journal.get('snapshot_id') != new_id
            or not isinstance(journal.get('installed'), list)):
        raise SnapshotError('refresh repack install journal differs')
    installed = [item.get('sha256') for item in journal['installed'] if isinstance(item, dict)]
    objects = prepared['archive']['objects'] if subset_mode else prepared['packages']
    expected = [item['sha256'] for item in [*objects, prepared['inventory']]]
    if (len(installed) != len(journal['installed']) or len(installed) != len(expected)
            or len(set(installed)) != len(installed) or set(installed) != set(expected)):
        raise SnapshotError('refresh repack installed object set differs')
    if (not isinstance(receipt, dict) or receipt.get('contract') != 'stockagent.source_local_exact_repack.v1'
            or receipt.get('state') != 'new_D_head_committed_from_exact_E_source'
            or receipt.get('dataset') != dataset or receipt.get('old_manifest_sha256') != old_sha
            or receipt.get('new_snapshot_id') != new_id or receipt.get('new_manifest_sha256') != new_sha
            or receipt.get('source_mode') != (subset.SOURCE_MODE if subset_mode else 'D_streamed_to_E_dataset_pack')
            or (subset_mode and (not private or receipt.get('donor_manifest_sha256')
                                 != prepared.get('donor_manifest_sha256')))
            or type(receipt.get('private')) is not bool or receipt['private'] != private
            or receipt.get('files') != files or receipt.get('logical_bytes') != logical_bytes):
        raise SnapshotError('refresh repack publication receipt differs')
    return {'contract': 'stockagent.refresh_exact_repack_binding.v1',
            'snapshot_id': new_id, 'manifest_sha256': new_sha,
            'previous_snapshot_id': old_id, 'previous_manifest_sha256': old_sha,
            'prepared_sha256': prepared['identity_sha256'],
            'source_member_sha_streamed': prepared.get('source_member_sha_streamed'),
            **({'source_inventory_sha_compared': True, 'donor_manifest_sha256': prepared['donor_manifest_sha256']}
               if subset_mode else {}),
            'unique_content_sha_streamed': prepared.get('unique_content_sha_streamed'),
            'independent_D_readback': False, 'historical_recovery_claimed': False}


def chain(cold: Path, workspace: Path, dataset: str, previous: dict, *, private: bool,
          current=None, limit: int = 32) -> dict | None:
    """Bind a bounded exact encoding chain even after intermediate retirement."""
    if type(limit) is not int or not 1 <= limit <= 32:
        raise SnapshotError('invalid repack evidence chain bound')
    target_sha = p._validate_hash(previous.get('manifest_sha256'), 'original manifest SHA')
    target_id = p.validate_slug(previous.get('snapshot_id'), 'original snapshot')
    current = current or p.resolve_latest_packed(cold, dataset, require_objects=False)
    if current.manifest_sha256 == target_sha:
        if current.manifest['snapshot_id'] != target_id:
            raise SnapshotError('refresh original snapshot identity differs')
        return None
    new_sha, new_id = current.manifest_sha256, current.manifest['snapshot_id']
    counts = current.manifest['source']
    seen, steps = {new_sha}, []
    for index in range(limit):
        receipt_path = Path(workspace)/'migration/source-local-exact-repack'/dataset/(new_sha+'.json')
        receipt = json.loads(read_stable_bytes(receipt_path, maximum=1024**2))
        old_sha = p._validate_hash(receipt.get('old_manifest_sha256'), 'previous repack manifest SHA')
        stage = Path(workspace)/'migration/stream-source-repack-v1'/dataset/old_sha
        prepared = s._prepared_metadata(stage, dataset, old_sha)
        old_id = p.validate_slug(prepared.get('old_snapshot_id'), 'previous repack snapshot')
        if old_sha in seen or (index == 0 and current.manifest.get('metadata', {}).get(
                'physical_repack_original_manifest_sha256') != old_sha):
            raise SnapshotError('repack evidence chain identity differs or cycles')
        steps.append(transition(cold, workspace, dataset, old_sha=old_sha, old_id=old_id,
            new_sha=new_sha, new_id=new_id, private=private, files=counts['files'],
            logical_bytes=counts['logical_bytes'], current_manifest=current.manifest if index == 0 else None))
        if old_sha == target_sha:
            if old_id != target_id:
                raise SnapshotError('repack evidence chain original snapshot differs')
            if len(steps) == 1:
                return steps[0]
            return {'contract': 'stockagent.refresh_exact_repack_chain_binding.v1',
                'snapshot_id': current.manifest['snapshot_id'], 'manifest_sha256': current.manifest_sha256,
                'previous_snapshot_id': target_id, 'previous_manifest_sha256': target_sha,
                'transitions': list(reversed(steps)), 'independent_D_readback': False,
                'historical_recovery_claimed': False}
        seen.add(old_sha)
        new_sha, new_id = old_sha, old_id
    raise SnapshotError('refresh exact repack chain exceeds its bound')
