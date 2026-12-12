#!/usr/bin/env python3
"""Promote a proven Binance archive superset through its existing D owners."""
from __future__ import annotations

import hashlib
import argparse
import gzip
import io
import json
import os
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import plan_handoff_index_integration as planner  # noqa: E402
from scripts import publish_data_releases as publisher  # noqa: E402
from stockagent.data_sync import (packed_member_stream as reader, semantic_link_promotion as promotion,
                                  stream_repack, workspace_volume)  # noqa: E402
from stockagent.data_sync.dataset_migration import private_history_root  # noqa: E402
from stockagent.data_sync.dataset_version_layout import version_policy  # noqa: E402
from stockagent.data_sync.desync_snapshots import SnapshotError  # noqa: E402
from stockagent.data_sync.desync_snapshots import atomic_write_json  # noqa: E402

DATASET = 'binance-public-archive'
UNION_CONTRACT = 'stockagent.latest_source_union.v1'


def union_policy(policy: dict) -> bool:
    if not isinstance(policy, dict):
        return False
    value = policy.get('latest_conflict_resolution', {})
    return (isinstance(value, dict)
            and value.get('contract') == 'stockagent.latest_source_union_policy.v1'
            and isinstance(value.get('datasets'), list) and value['datasets'] == [DATASET]
            and value.get('overlap_precedence') == 'current_public'
            and value.get('precedence_basis') == 'canonical_incremental_head_after_retained_handoff'
            and all(value.get(k) is True for k in ('retain_older_unique_keys',
                'retain_current_only_paths', 'reuse_bound_source_audits')))


def union_members(plan: dict, rows: dict, controls: dict, records: dict, catalog_sha: str) -> dict:
    """Reuse exact audits to avoid decoding millions of already-covered rows.

    Public is the enrolled incremental authority after the retained handoff.
    Its publication/repack timestamp is never used as a source release time.
    Both old and new receipts are retained; they are not recovery/deletion ACKs.
    """
    from stockagent.data_sync import binance_generation_comparison as comparison
    if (plan.get('contract') != 'stockagent.index_generation_diff.v1'
            or plan.get('identity_sha256') != stream_repack._identity(plan)
            or plan.get('dataset') != DATASET or plan.get('excluded_subtrees') != []
            or plan.get('counters', {}).get('private_only') != 0
            or any(plan.get('counters', {}).get(k) != 0 for k in
                   ('private_excluded', 'unexpected_public_excluded'))):
        raise SnapshotError('latest union requires a complete registered public path superset')
    for value, contract in ((rows, 'stockagent.binance_archive_generation_audit.v1'),
                            (controls, 'stockagent.binance_archive_control_audit.v1')):
        if (value.get('contract') != contract or value.get('state') != 'compared'
                or value.get('comparison_identity_sha256') != plan['identity_sha256']
                or value.get('public_manifest_sha256') != plan.get('public_manifest_sha256')
                or value.get('private_manifest_sha256') != plan.get('private_manifest_sha256')
                or value.get('catalog_sha256') != catalog_sha or value.get('source_mutated') is not False
                or value.get('files_completed') != value.get('files_total')
                or value.get('stream_scope', {}).get('original_member_sha256_verified') is not True
                or value.get('private_stream_scope', {}).get('original_member_sha256_verified') is not True):
            raise SnapshotError('latest union audit identity or source stream differs')
    parquet_count = plan.get('conflict_categories', {}).get('parquet')
    if type(parquet_count) is not int or rows.get('files_total') != parquet_count:
        raise SnapshotError('latest union audit does not cover all changed parquet files')
    categories = rows.get('categories', {})
    if not isinstance(categories, dict) or any(not isinstance(v, dict) for v in categories.values()):
        raise SnapshotError('latest union row audit category is malformed')
    expected = {name: value.get('new_only_rows') for name, value in categories.items()}
    if (set(expected) != {'candles', 'plan', 'lifecycle'}
            or any(type(n) is not int or n < 0 for n in expected.values())
            or controls.get('state_comparison', {}).get('new_only_rows') != 0):
        raise SnapshotError('latest union needs complete row and operational-state coverage')
    selected, totals = {}, dict.fromkeys(expected, 0)
    for item in rows.get('differences', []):
        count, name, category = item.get('new_only_rows'), item.get('path'), item.get('category')
        if type(count) is not int or count < 0 or category not in totals:
            raise SnapshotError('latest union audit member is invalid')
        if count:
            comparison.natural_key(name)
            record = records.get(name, {})
            if name in selected or record.get('decision') != 'conflict' or record.get('category') != 'parquet':
                raise SnapshotError('latest union member is not in its fixed worklist')
            selected[name] = record
            totals[category] += count
    if totals != expected:
        raise SnapshotError('latest union audit omits unique older observations; refresh the source audit')
    return selected


def cleanup_union_scratch(stage, binding, selected, result):
    """Retire only replayable E inputs after their canonical publication."""
    from stockagent.data_sync.fixed_snapshot_spool import FixedSnapshotSpool
    source = stage/result['source_root_name']
    for name, item in result['merged_members'].items():
        path = source/name
        if path.exists() or path.is_symlink():
            if path.is_symlink() or not stream_repack._signature_matches(path, item.get('E_signature')):
                raise SnapshotError('latest union temporary input changed before cleanup')
            path.unlink()
    if (stage/'members.sqlite').exists():
        spool = FixedSnapshotSpool(stage/'members.sqlite', binding, selected,
            maximum_file_bytes=64*1024**2, maximum_side_bytes=4*1024**3)
        spool.remove()


def run_latest_union(*, dry_run=False) -> dict:
    """Publish only changed merged members with the original incremental publisher."""
    from downloader.artifact_io import atomic_write_bytes
    from stockagent.data_sync import (packed_snapshots as packed, binance_generation_comparison as comparison,
                                      workspace_source_handoff as handoff)
    from stockagent.data_sync.fixed_snapshot_spool import FixedSnapshotSpool, populate_pair
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity
    from stockagent.data_sync.latest_promotion_evidence import POLICY

    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    cold = planner.COLD
    planner._check_d_primary_mount(cold)
    private = private_history_root(cold, version_policy(ROOT), initialize=False)
    root = workspace_volume.path('migration', create=True)/'handoff-index-archive-v1'/DATASET
    if root.is_symlink() or root.resolve(strict=True) != root:
        raise SnapshotError('latest union root is redirected')
    policy_raw = reader.read_stable_bytes(POLICY, maximum=65536)
    if not union_policy(json.loads(policy_raw)):
        raise SnapshotError('latest source union policy is not enrolled')
    plans = list(root.glob('*/integration-diff-v1/diff.json'))
    if len(plans) != 1:
        raise SnapshotError('latest union requires one fixed comparison')
    plan = json.loads(reader.read_stable_bytes(plans[0], maximum=1024**2))
    def require_source_binding():
        status = json.loads(reader.read_stable_bytes(root.parent/(DATASET+'.status.json'), maximum=1024**2))
        source = status.get('D_publication', {})
        if (status.get('contract') != 'stockagent.handoff_index_archive.v1'
                or status.get('dataset') != DATASET or status.get('D_archive_committed') is not True
                or status.get('D_E_stage_cleanup_complete') is not True
                or source.get('contract') != 'stockagent.source_local_exact_repack.v1'
                or source.get('state') != 'new_D_head_committed_from_exact_E_source'
                or source.get('source_mode') != 'retained_handoff_C_index'
                or source.get('old_manifest_sha256') != status.get('source_identity')
                or source.get('new_manifest_sha256') != plan.get('private_manifest_sha256')
                or source.get('new_snapshot_id') != plan.get('private_snapshot_id')):
            raise SnapshotError('latest union source handoff binding differs')
    require_source_binding()
    identity = packed._validate_hash(plan.get('identity_sha256'), 'union comparison')
    worklist = packed._safe_relative_path(plan['worklist']['name'], 'union worklist')
    if len(worklist.parts) != 1:
        raise SnapshotError('latest union worklist is not local')
    raw = reader.read_stable_bytes(plans[0].parent/worklist, maximum=8*1024**2)
    if hashlib.sha256(raw).hexdigest() != plan['worklist']['sha256']:
        raise SnapshotError('latest union worklist SHA differs')
    records = {}
    with gzip.open(io.BytesIO(raw), 'rt', encoding='utf-8') as handle:
        for line in handle:
            if len(line) > 256*1024 or len(records) >= 2_000_000:
                raise SnapshotError('latest union worklist exceeds its bound')
            row = json.loads(line)
            name = row['path']
            if packed._safe_relative_path(name, 'union member').as_posix() != name or name in records:
                raise SnapshotError('latest union worklist has duplicate or unsafe paths')
            records[name] = row
    row_raw = reader.read_stable_bytes(root/('row-audit-'+identity+'.json'), maximum=4*1024**2)
    control_raw = reader.read_stable_bytes(root/('control-audit-'+identity+'.json'), maximum=1024**2)
    excludes, catalog_sha = planner.policy(DATASET)
    selected = union_members(plan, json.loads(row_raw), json.loads(control_raw), records, catalog_sha)
    binding = {'contract': UNION_CONTRACT, 'dataset': DATASET, 'comparison_identity_sha256': identity,
        'public_original_manifest_sha256': plan['public_manifest_sha256'],
        'private_original_manifest_sha256': plan['private_manifest_sha256'],
        'policy_sha256': hashlib.sha256(policy_raw).hexdigest(),
        'row_audit_sha256': hashlib.sha256(row_raw).hexdigest(),
        'control_audit_sha256': hashlib.sha256(control_raw).hexdigest(), 'catalog_sha256': catalog_sha,
        'overlap_precedence': 'current_public', 'retain_older_unique_keys': True}
    operation = stream_repack._identity(binding)
    stage = root/('latest-union-'+operation)
    stage.mkdir(mode=0o700, exist_ok=True)
    if stage.resolve(strict=True) != stage:
        raise SnapshotError('latest union stage is redirected')
    receipt_path = root/('latest-union-'+operation+'.json')
    current = packed.resolve_latest_packed(cold, DATASET, require_objects=False)
    fixed = packed.resolve_packed_snapshot_id(private, DATASET, plan['private_snapshot_id'], require_objects=False)
    if fixed.manifest_sha256 != plan['private_manifest_sha256']:
        raise SnapshotError('latest union retained source generation differs')
    # Resume a power loss after the canonical head commit, never republish the
    # older input over an advanced head. The intent is durable before publish.
    intent_path = stage/'intent.json'
    intent = json.loads(reader.read_stable_bytes(intent_path, maximum=1024**2)) if intent_path.exists() else {}
    if current.manifest.get('metadata', {}).get('latest_source_union_identity') == operation:
        if intent.get('binding') != binding or intent.get('state') != 'prepared':
            raise SnapshotError('latest union committed head lacks its original intent')
        result = {**intent['result'], 'state': 'committed', 'new_public_manifest_sha256': current.manifest_sha256,
                  'new_snapshot_id': current.manifest['snapshot_id'], 'observed_at_epoch': time.time()}
        if not dry_run:
            cleanup_union_scratch(stage, binding, selected, result)
            result['temporary_source_cleanup_complete'] = True
            result['identity_sha256'] = stream_repack._identity(result)
            atomic_write_json(receipt_path, result, durable=True)
        return result
    if current.manifest_sha256 != plan['public_manifest_sha256']:
        raise SnapshotError('latest union public head changed; replan instead of overwriting it')
    required = sum(item[side]['size'] for item in selected.values() for side in ('private', 'public'))
    overview = {**binding, 'state': 'planned', 'members_to_merge': len(selected),
        'source_bytes_to_read': required, 'reused_parquet_files': plan['conflict_categories']['parquet']-len(selected),
        'retained_current_only_paths': plan['counters']['public_only'],
        'old_sources_deleted': False, 'independent_D_readback': False, 'NAS_accepted': False}
    if dry_run:
        return overview
    status_path = root/'latest-union-status.json'
    report = {**overview, 'state': 'running', 'files_total': len(selected), 'files_completed': 0,
              'retained_older_rows': 0, 'observed_at_epoch': time.time()}
    last = 0.0
    def save(force=False):
        nonlocal last
        if force or time.monotonic()-last >= 5:
            last = time.monotonic()
            report['observed_at_epoch'] = time.time()
            atomic_write_json(status_path, report, durable=force)
    def guard():
        if not handoff.binance_handoff_window_allowed(for_start=False):
            raise BlockingIOError('tw_day_trade_priority_window')
        workspace_volume.check(c=config)
        planner._check_d_primary_mount(cold)
        require_source_binding()
        if (reader.read_stable_bytes(POLICY, maximum=65536) != policy_raw
                or planner.policy(DATASET) != (excludes, catalog_sha)
                or private_history_root(cold, version_policy(ROOT), initialize=False) != private
                or packed.resolve_packed_snapshot_id(private, DATASET, plan['private_snapshot_id'],
                                                     require_objects=False).manifest_sha256 != fixed.manifest_sha256):
            raise SnapshotError('latest union authority, source or policy changed')
        save()
    controls = Path(config['mount_point'])/'migration/provider-state-temporary-20261103/capacity-leases'
    controls.mkdir(mode=0o700, parents=True, exist_ok=True)
    with packed._try_publication_lock(root/'latest-union-owner.lock'):
        # E holds only the bounded changed members. Unchanged archives remain
        # referenced in D/E by the existing complete-inventory publisher.
        with reserve_capacity(controls, key=operation, maximum_growth_bytes=max(256*1024**2, required*4),
                capacity_bytes=2**63-1, minimum_free_bytes=config['minimum_free_bytes']) as lease:
            workspace_volume.admit(max(256*1024**2, required*4)+lease['other_reserved_growth_bytes'], c=config)
            guard()
            root_name = current.manifest['source']['snapshot_root_name']
            if Path(root_name).name != root_name or root_name in ('.', '..'):
                raise SnapshotError('latest union original source root is unsafe')
            source = stage/root_name
            source.mkdir(mode=0o700, exist_ok=True)
            if source.resolve(strict=True) != source:
                raise SnapshotError('latest union materialization root redirected')
            merged = {}
            if selected:
                spool = FixedSnapshotSpool(stage/'members.sqlite', binding, selected,
                    maximum_file_bytes=64*1024**2, maximum_side_bytes=4*1024**3)
                try:
                    populate_pair(spool, selected, sides=(('private', private, fixed), ('public', cold, current)),
                        stream=reader.stream_members, guard=guard,
                        progress=lambda event: (report.update(event), save()),
                        maximum_file_bytes=64*1024**2, maximum_side_bytes=4*1024**3)
                    report.update(stage='merging_latest_members')
                    for name in sorted(selected):
                        guard()
                        payload, counts = comparison.merge_parquet_latest(name, spool.get('private', name),
                                                                           spool.get('public', name))
                        target = source/name
                        target.parent.mkdir(parents=True, exist_ok=True)
                        if target.parent.resolve(strict=True) != target.parent or target.is_symlink():
                            raise SnapshotError('latest union output member is redirected')
                        atomic_write_bytes(target, payload)
                        os.chmod(target, selected[name]['public']['mode'])
                        merged[name] = {**counts, 'sha256': hashlib.sha256(payload).hexdigest(), 'bytes': len(payload)}
                        merged[name]['E_signature'] = stream_repack._signature(target)
                        report['files_completed'] += 1
                        report['retained_older_rows'] += counts['retained_older_rows']
                        save()
                finally:
                    spool.close()
            actual_names = {p.relative_to(source).as_posix() for p in source.rglob('*') if not p.is_dir()}
            if actual_names != set(selected):
                raise SnapshotError('latest union stage contains unregistered files')
            result = {**overview, 'merged_members': merged, 'semantic_merge_complete': True,
                      'source_root_name': root_name,
                      'retained_older_rows': sum(row['retained_older_rows'] for row in merged.values()),
                      'observed_at_epoch': time.time()}
            atomic_write_json(intent_path, {'state': 'prepared', 'binding': binding, 'result': result}, durable=True)
            entries = [e for e in publisher._load_catalog(publisher.DEFAULT_CATALOG) if e.get('dataset') == DATASET]
            if len(entries) != 1 or entries[0].get('publish') is not True or excludes:
                raise SnapshotError('latest union catalog scope changed')
            metadata = {**{k: v for k, v in current.manifest.get('metadata', {}).items()
                          if not k.startswith('physical_repack_')},
                'catalog_entry_sha256': publisher.catalog_publication_identity(entries[0]),
                'latest_source_union_identity': operation, 'latest_source_union_contract': UNION_CONTRACT,
                'latest_source_union_private_manifest_sha256': fixed.manifest_sha256}
            report.update(stage='publishing_latest_union')
            save(True)
            published = packed.publish_packed_snapshot(cold, DATASET, source, metadata=metadata,
                source_guard=guard, defer_scan=True, publication_lock_nonblocking=True,
                file_chunk_bytes=8*1024**2, require_previous_files_present=True,
                merge_previous_missing_files=True,
                expected_incremental_base=(current.manifest['snapshot_id'], current.manifest_sha256),
                progress=lambda event: (report.update(publication_progress=event), save()))
            result.update(state='committed', new_public_manifest_sha256=published.manifest_sha256,
                          new_snapshot_id=published.manifest['snapshot_id'], observed_at_epoch=time.time())
            cleanup_union_scratch(stage, binding, selected, result)
            result['temporary_source_cleanup_complete'] = True
            result['identity_sha256'] = stream_repack._identity(result)
            atomic_write_json(receipt_path, result, durable=True)
            report.update(result, stage='completed')
            save(True)
            return result


def run() -> dict:
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    cold = planner.COLD
    planner._check_d_primary_mount(cold)
    private = private_history_root(cold, version_policy(ROOT), initialize=False)
    parent = workspace_volume.path('migration', create=True)/'handoff-index-archive-v1'
    root = parent/DATASET
    if root.is_symlink() or root.resolve(strict=True) != root:
        raise SnapshotError('Binance semantic integration root is redirected')
    status = json.loads(reader.read_stable_bytes(parent/(DATASET+'.status.json'), maximum=1024**2))
    if (status.get('contract') != 'stockagent.handoff_index_archive.v1' or status.get('dataset') != DATASET
            or status.get('D_archive_committed') is not True or status.get('D_E_stage_cleanup_complete') is not True):
        raise SnapshotError('Binance sealed private source is not committed')
    source_id = status.get('source_identity')
    if not isinstance(source_id, str) or len(source_id) != 64 or any(c not in '0123456789abcdef' for c in source_id):
        raise SnapshotError('Binance fixed source identity is invalid')
    stage = root/source_id
    if stage.is_symlink() or stage.resolve(strict=True) != stage:
        raise SnapshotError('Binance original source staging identity differs')
    plan_path = stage/'integration-diff-v1/diff.json'
    plan = json.loads(reader.read_stable_bytes(plan_path, maximum=1024**2))
    if plan.get('identity_sha256') != stream_repack._identity(plan):
        raise SnapshotError('Binance fixed comparison identity differs')
    worklist_name = plan['worklist']['name']
    if Path(worklist_name).name != worklist_name:
        raise SnapshotError('Binance comparison worklist is not local')
    worklist = reader.read_stable_bytes(plan_path.parent/worklist_name, maximum=8*1024**2)
    if hashlib.sha256(worklist).hexdigest() != plan['worklist']['sha256']:
        raise SnapshotError('Binance comparison worklist SHA differs')
    identity = plan['identity_sha256']
    row_path, control_path = root/('row-audit-'+identity+'.json'), root/('control-audit-'+identity+'.json')
    row = json.loads(reader.read_stable_bytes(row_path, maximum=4*1024**2))
    controls = json.loads(reader.read_stable_bytes(control_path, maximum=1024**2))
    excludes, catalog_sha = planner.policy(DATASET)
    if excludes:
        raise SnapshotError('Binance source has a restricted subtree requiring separate promotion')
    entries = [entry for entry in publisher._load_catalog(publisher.DEFAULT_CATALOG) if entry.get('dataset') == DATASET]
    if len(entries) != 1:
        raise SnapshotError('Binance public catalog entry is not unique')
    publication = status.get('D_publication', {})
    if (publication.get('contract') != 'stockagent.source_local_exact_repack.v1'
            or publication.get('state') != 'new_D_head_committed_from_exact_E_source'
            or publication.get('source_mode') != 'retained_handoff_C_index'
            or publication.get('old_manifest_sha256') != source_id
            or publication.get('new_manifest_sha256') != plan.get('private_manifest_sha256')
            or publication.get('new_snapshot_id') != plan.get('private_snapshot_id')):
        raise SnapshotError('Binance private D publication differs from the comparison')
    prepared = stream_repack._prepared_metadata(stage, DATASET, source_id)
    install = json.loads(reader.read_stable_bytes(stage/'install.json', maximum=1024**2))
    def guard():
        workspace_volume.check(c=config)
        planner._check_d_primary_mount(cold)
        if (private_history_root(cold, version_policy(ROOT), initialize=False) != private
                or planner.policy(DATASET) != (excludes, catalog_sha)):
            raise SnapshotError('Binance promotion authority or catalog policy changed')
    return promotion.promote(cold, private, dataset=DATASET, old_sha=plan['public_manifest_sha256'],
        private_id=plan['private_snapshot_id'], private_sha=plan['private_manifest_sha256'],
        prepared=prepared, install=install, plan=plan, rows=row, controls=controls, catalog_sha=catalog_sha,
        catalog_entry=entries[0], journal_path=root/('semantic-promotion-'+identity+'.json'), guard=guard)


if __name__ == '__main__':
    try:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument('--latest-union', action='store_true')
        parser.add_argument('--dry-run', action='store_true')
        args = parser.parse_args()
        if args.dry_run and not args.latest_union:
            parser.error('--dry-run requires --latest-union')
        value = run_latest_union(dry_run=args.dry_run) if args.latest_union else run()
        print(json.dumps({key: value.get(key) for key in ('contract', 'dataset', 'state',
            'old_manifest_sha256', 'private_manifest_sha256', 'new_manifest_sha256', 'linked_object_count',
            'payload_bytes_copied', 'old_sources_deleted', 'independent_D_readback', 'NAS_accepted',
            'new_public_manifest_sha256', 'members_to_merge', 'source_bytes_to_read',
            'reused_parquet_files', 'retained_older_rows')},
            ensure_ascii=False))
    except (OSError, ValueError, SnapshotError) as error:
        print(f'{type(error).__name__}: {error}', file=sys.stderr)
        raise SystemExit(1)
