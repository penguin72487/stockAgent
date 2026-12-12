"""Accept an already co-located D layout without making another copy."""
from __future__ import annotations

from itertools import chain
import json
import os
from pathlib import Path
import re
import stat
import time
import zipfile

from stockagent.data_sync import packed_snapshots as p, stream_repack as s
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes

PUBLIC_SOURCES = {
    'binance-public-archive': ('data_binance_archive', 'training-and-point-in-time-audit'),
    'tw-index-options-daily': ('data_tw_index_options_daily', 'training-and-audit'),
    'training-dataset-recipes': ('training_dataset_recipes', 'source-pinned-rebuild-methods-no-training-data'),
    'tw-shioaji-history': ('data_tw_shioaji_history', 'training-and-audit'),
}
SCOPES = dict.fromkeys(('openbb-task-shards-local', 'finlab-research', 'local-bybit',
                       'local-tw-minute', 'news-fulltext-local', 'tej-research',
                       'keyed-public-catalogs', 'local-public-economic', 'local-taifex-public-history',
                       'local-tw-index-derivatives-ticks'), 'private_cold')
SCOPES.update(dict.fromkeys(PUBLIC_SOURCES, 'cold'))
DATASETS = SCOPES.keys()
CONTRACT = 'stockagent.retained_private_source_layout.v1'
STATE = 'existing_D_source_layout_retained'
PROOF = 'retained-D-layout.json'
COMPLETE = 'retained-D-complete.json'
CONTROL_BYTES = 64 * 1024**2


def _document(path: Path, maximum=2*1024**2):
    return json.loads(read_stable_bytes(path, maximum=maximum))


def stage_path(workspace: Path, dataset: str, expected: str) -> Path:
    dataset = p.validate_slug(dataset, 'retained layout dataset')
    expected = p._validate_hash(expected, 'retained layout manifest SHA')
    return workspace/'migration/stream-source-repack-v1'/dataset/expected


def eligible(stage: Path, dataset: str, manifest: dict) -> bool:
    scope = SCOPES.get(dataset)
    if scope is None or manifest.get('dataset') != dataset:
        return False
    archive = manifest['archive']
    policy = manifest['metadata']
    if scope == 'private_cold':
        if (not s.private_repack_source_allowed(dataset, manifest)
                or any(policy.get(key) != 'false' for key in ('shared_export', 'nas_export'))):
            return False
    elif ((manifest['source'].get('snapshot_root_name'), policy.get('role')) != PUBLIC_SOURCES[dataset]
          or any(policy.get(key) == 'false' for key in ('shared_export', 'nas_export'))):
        return False
    if (manifest['schema_version'] != p.CHUNKED_SNAPSHOT_SCHEMA_VERSION
            or archive.get('new_pack_layout') != p.SOURCE_DATASET_PACK_LAYOUT
            or archive.get('external_reused_files', 0)
            or any(row['kind'] == 'pack' and (row['bucket'] != 0 or p.sparse_pack_reference(row))
                   for row in archive['objects'])):
        return False
    if not os.path.lexists(stage):
        return True
    if stage.is_symlink() or stage.resolve(strict=True) != stage or stat.S_IMODE(stage.stat().st_mode) != 0o700:
        raise SnapshotError('existing D layout stage is redirected or not private')
    if any(os.path.lexists(stage/name) for name in ('install.json', 'current-head-capacity-relief.json',
                                                    'dedup-prepared.json', 'subset-prepared.json')):
        return False
    # A partially built, unsealed E transaction remains with its original owner.
    return ((stage/'prepared.json').is_file() or (stage/PROOF).is_file()
            or not any(stage.iterdir()))


def _prior_install_signatures(cold: Path, workspace: Path, resolved) -> dict:
    """Use only original source-hashed, committed packs of this same dataset."""
    from stockagent.data_sync import repack_generation_evidence

    dataset = resolved.manifest['dataset']
    root = workspace/'migration/source-local-exact-repack'/dataset
    refs = {row['sha256']: row['bytes'] for row in resolved.manifest['archive']['objects']
            if row['kind'] == 'pack'}
    paths = sorted(root.glob('*.json'))
    if len(paths) > 256:
        raise SnapshotError('too many retained layout anchors')
    signatures = {}
    for path in paths:
        if not re.fullmatch(r'[a-f0-9]{64}\.json', path.name):
            continue
        try:
            receipt = _document(path, 128*1024)
            if (receipt.get('state') != 'new_D_head_committed_from_exact_E_source'
                    or receipt.get('source_mode') != 'D_streamed_to_E_dataset_pack'
                    or receipt.get('pack_layout') != p.SOURCE_DATASET_PACK_LAYOUT):
                continue
            old = receipt['old_manifest_sha256']
            stage = stage_path(workspace, dataset, old)
            prepared = s._prepared_metadata(stage, dataset, old)
            if prepared.get('packed_format') is not None:
                continue
            shared = {row['sha256'] for row in prepared['packages'] if refs.get(row['sha256']) == row['bytes']}
            if not shared:
                continue
            repack_generation_evidence.transition(cold, workspace, dataset,
                old_sha=old, old_id=prepared['old_snapshot_id'], new_sha=path.stem,
                new_id=receipt['new_snapshot_id'], private=SCOPES[dataset] == 'private_cold',
                files=prepared['files'], logical_bytes=prepared['logical_bytes'])
            journal = _document(stage/'install.json', 32*1024**2)
            installed = {row['sha256']: row['D_signature'] for row in journal['installed']}
            if not shared.issubset(installed):
                raise SnapshotError('retained layout anchor lacks a shared install object')
            for digest in shared:
                signatures.setdefault(digest, []).append(installed[digest])
        except (OSError, ValueError, KeyError, TypeError, AttributeError, SnapshotError):
            continue
    return signatures


def _ordered_source_pack(path: Path, row: dict, buckets: int) -> bool:
    """Identify the stored order directly when an intermediate manifest is gone."""
    with zipfile.ZipFile(path) as archive:
        entries = archive.infolist()
        if (len(entries) != row.get('stored_file_count', row['file_count'])
                or sum(item.file_size for item in entries) != row.get('stored_logical_bytes', row['logical_bytes'])):
            return False
        previous_name, previous_offset, path_buckets = '', -1, set()
        for item in entries:
            name = p._safe_relative_path(item.filename, 'retained pack member').as_posix()
            if name <= previous_name or item.header_offset <= previous_offset or item.is_dir():
                return False
            previous_name, previous_offset = name, item.header_offset
            if len(path_buckets) < 2:
                path_buckets.add(p._bucket_for_path(name, buckets))
        return len(entries) == 1 or len(path_buckets) > 1


def _object_path(cold: Path, row: dict) -> Path:
    direct = p._path_under(cold, row['relpath'], 'existing D object')
    if p._read_object_path(cold, row['relpath']) != direct or direct.resolve(strict=True) != direct:
        raise SnapshotError('existing D object resolves outside its cold authority')
    return direct


def _refs(manifest):
    archive = manifest['archive']
    return sorted([*archive['objects'], archive['inventory']], key=lambda row: row['relpath'])


def _load(stage: Path, dataset: str, expected: str) -> dict:
    proof = _document(stage/PROOF)
    if (not isinstance(proof, dict) or proof.get('contract') != CONTRACT
            or proof.get('identity_sha256') != s._identity(proof)
            or proof.get('dataset') != dataset or proof.get('manifest_sha256') != expected):
        raise SnapshotError('retained D layout proof identity differs')
    return proof


def completion(workspace: Path, dataset: str, expected: str) -> dict | None:
    if dataset not in DATASETS:
        return None
    stage = stage_path(workspace, dataset, expected)
    if not os.path.lexists(stage/COMPLETE):
        return None
    if stage.is_symlink() or stage.resolve(strict=True) != stage:
        raise SnapshotError('retained D completion stage is redirected')
    proof, receipt = _load(stage, dataset, expected), _document(stage/COMPLETE, 128*1024)
    if (receipt.get('contract') != CONTRACT or receipt.get('state') != STATE
            or receipt.get('dataset') != dataset or receipt.get('old_manifest_sha256') != expected
            or receipt.get('new_manifest_sha256') != expected
            or receipt.get('new_snapshot_id') != proof['snapshot_id']
            or receipt.get('D_layout_sha256') != proof['identity_sha256']):
        raise SnapshotError('retained D layout completion identity differs')
    if proof['prepared_sha256'] is not None:
        cleanup = _document(stage/'cleanup.json')
        if (cleanup.get('contract') != s.CONTRACT+'.cleanup' or cleanup.get('state') != 'completed'
                or cleanup.get('old_manifest_sha256') != expected or cleanup.get('new_manifest_sha256') != expected
                or cleanup.get('prepared_sha256') != proof['prepared_sha256']
                or os.path.lexists(stage/'temporary-authority.json')):
            raise SnapshotError('retained D layout E cleanup has not completed')
    return receipt


def prepare(cold: Path, workspace: Path, dataset: str, expected: str, *, guard, progress,
            hash_batch) -> dict | None:
    """Prove physical grouping and bind the same D head under its original locks."""
    from stockagent.data_sync.index_archive_existing import _locked_head, _locks

    stage = stage_path(workspace, dataset, expected)
    with _locks(cold, dataset, None):
        guard()
        fixed = _locked_head(cold, dataset)
        if fixed.manifest_sha256 != expected:
            raise SnapshotError('existing D layout original head changed')
        manifest = fixed.manifest
        if not eligible(stage, dataset, manifest):
            return None
        prepared = None
        if os.path.lexists(stage/'prepared.json'):
            prepared = s._prepared_metadata(stage, dataset, expected)
            if (prepared.get('packed_format') is not None or prepared.get('source_mode') is not None
                    or prepared['old_snapshot_id'] != manifest['snapshot_id']
                    or prepared['files'] != manifest['source']['files']
                    or prepared['logical_bytes'] != manifest['source']['logical_bytes']):
                return None
            if not os.path.lexists(stage/'cleanup.json'):
                s._read_prepared(stage, dataset, expected)
        anchors = _prior_install_signatures(cold, workspace, fixed)
        if not anchors:
            return None
        buckets = manifest['archive']['pack_buckets']
        if buckets < 2:
            return None
    # These immutable objects can be inspected without a publication turn.
    # The fixed head, E intent and every physical generation are fenced again
    # before recording the proof. A concurrent change only causes a retry.
    refs = _refs(manifest)
    rows, fresh, physical, shape_count = [], {}, 0, 0
    checked_packs = 0
    pack_count = sum(ref.get('kind') == 'pack' for ref in refs)

    def report_packs():
        progress({'stage': 'verifying_retained_D_objects', 'objects_completed': checked_packs,
                  'objects_total': pack_count})
        return time.monotonic()

    last_report = report_packs()
    for position, ref in enumerate(refs, 1):
        path = _object_path(cold, ref)
        signature = s._signature(path)
        if not stat.S_ISREG(signature[2]) or signature[3] != ref['bytes']:
            raise SnapshotError('existing D layout object size or type differs')
        prior = anchors.get(ref['sha256'], ())
        prior_matches = any(s._generation_matches(path, old_signature, signature) for old_signature in prior)
        if ref.get('kind') == 'pack':
            if not prior:
                try:
                    if not _ordered_source_pack(path, ref, buckets):
                        return None
                except zipfile.BadZipFile as error:
                    raise SnapshotError('existing D layout ZIP is damaged') from error
                shape_count += 1
            checked_packs += 1
            if checked_packs == pack_count or time.monotonic() - last_report >= 5:
                last_report = report_packs()
        if prior_matches:
            physical += ref['bytes']
        elif prior or prepared is not None:
            # A remount or relocation can change inode metadata. The old
            # writer still proves the layout if the exact encoded SHA holds.
            fresh[path] = ref
        rows.append({'sha256': ref['sha256'], 'signature': signature})
        if position % 64 == 0:
            guard()
    checked = 0
    total_to_read = sum(row['bytes'] for row in fresh.values())
    if total_to_read:
        progress({'stage': 'verifying_retained_D_objects', 'encoded_bytes_validated': 0,
                  'encoded_bytes_total': total_to_read})
    members = ((path, row['bytes']) for path, row in fresh.items())
    oversized = ([path] for path, row in fresh.items() if row['bytes'] > p.MAX_NATIVE_HASH_MEMBER_BYTES)
    for batch in chain(p._native_blob_hash_batches(members), oversized):
        guard()
        if len(batch) == 1 and fresh[batch[0]]['bytes'] > p.MAX_NATIVE_HASH_MEMBER_BYTES:
            path = batch[0]
            hashes = {path: p._installed_object_sha256(cold, path)}
        else:
            hashes = hash_batch(batch)
        for path in batch:
            if hashes.get(path) != fresh[path]['sha256']:
                raise SnapshotError('existing D layout full object checksum differs')
            checked += fresh[path]['bytes']
        progress({'stage': 'verifying_retained_D_objects', 'encoded_bytes_validated': checked,
                  'encoded_bytes_total': total_to_read})
    with _locks(cold, dataset, None):
        guard()
        if _locked_head(cold, dataset).manifest_sha256 != expected:
            raise p.PackedPublicationBusy('existing D layout head changed during validation')
        if (not eligible(stage, dataset, manifest)
                or (stage/'prepared.json').is_file() != (prepared is not None)
                or prepared is not None and s._prepared_metadata(stage, dataset, expected) != prepared):
            raise p.PackedPublicationBusy('existing E preparation changed during layout validation')
        for ref, row in zip(refs, rows, strict=True):
            if s._signature(_object_path(cold, ref)) != row['signature']:
                raise SnapshotError('existing D layout object changed during validation')
        proof = {'contract': CONTRACT, 'dataset': dataset, 'manifest_sha256': expected,
                 'snapshot_id': manifest['snapshot_id'], 'objects': rows,
                 'original_install_pack_count': len(anchors), 'ordered_delta_pack_count': shape_count,
                 'previous_full_SHA_bytes': physical, 'fresh_D_SHA_bytes': checked,
                 'prepared_sha256': prepared['identity_sha256'] if prepared else None,
                 'observed_at_epoch': time.time()}
        proof['identity_sha256'] = s._identity(proof)
        stage.mkdir(mode=0o700, parents=True, exist_ok=True)
        if stage.resolve(strict=True) != stage or stat.S_IMODE(stage.stat().st_mode) != 0o700:
            raise SnapshotError('existing D layout stage is redirected or not private')
        atomic_write_json(stage/PROOF, proof, durable=True)
        return proof


def verify_retained(cold: Path, stage: Path, receipt: dict, resolved, prepared: dict) -> None:
    """Require the established immutable D generations under the cleanup owner."""
    name, expected = receipt['dataset'], receipt['old_manifest_sha256']
    if len(stage.parents) < 4 or stage != stage_path(stage.parents[3], name, expected):
        raise SnapshotError('retained D layout cleanup stage scope differs')
    proof = _load(stage, name, expected)
    refs = _refs(resolved.manifest)
    if (not eligible(stage, name, resolved.manifest) or resolved.manifest_sha256 != expected
            or receipt.get('state') != STATE or receipt.get('new_manifest_sha256') != expected
            or receipt.get('new_snapshot_id') != proof['snapshot_id']
            or receipt.get('D_layout_sha256') != proof['identity_sha256']
            or proof['prepared_sha256'] != prepared['identity_sha256']
            or proof['previous_full_SHA_bytes'] + proof['fresh_D_SHA_bytes'] != sum(item['bytes'] for item in refs)
            or len(proof['objects']) != len(refs)):
        raise SnapshotError('retained D layout does not prove the prepared E source')
    for ref, record in zip(refs, proof['objects'], strict=True):
        if ref['sha256'] != record['sha256'] or s._signature(_object_path(cold, ref)) != record['signature']:
            raise SnapshotError('retained D layout generation changed before E cleanup')
