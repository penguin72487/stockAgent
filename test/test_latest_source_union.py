"""Fixed-source latest unions retain historical keys through the real publisher."""
import hashlib
import io
import json
import time

import polars as pl
import pytest

from scripts import promote_binance_archive_semantic as cli
from stockagent.data_sync import (index_generation_diff as diff, packed_snapshots as packed,
                                  latest_promotion_evidence, workspace_source_handoff as handoff)
from stockagent.data_sync.desync_snapshots import SnapshotError
from test_binance_generation_comparison import candle, parquet


@pytest.mark.parametrize('value', [None, [], {'latest_conflict_resolution': None},
    {'latest_conflict_resolution': {'datasets': cli.DATASET}}])
def test_union_policy_requires_an_explicit_registered_mapping(value):
    assert not cli.union_policy(value)


def setup_union(tmp_path, monkeypatch):
    name = cli.DATASET
    workspace, cold, private = [tmp_path/x for x in ('workspace', 'cold', 'private')]
    workspace.mkdir()
    current_source, old_source = tmp_path/'current/data_binance_archive', tmp_path/'old/data_binance_archive'
    current_files = {'archive_plan.parquet': parquet([{'key': 'same', 'v': 12}, {'key': 'current', 'v': 3}]),
        'instrument_lifecycle.parquet': parquet([{'market': 'spot', 'symbol': 'A', 'v': 2}]),
        'partitions/spot/A/2026-11.parquet': parquet([candle(2, price=10), candle(3)]),
        'only-current.txt': b'never discard a current-only path'}
    older_files = {'archive_plan.parquet': parquet([{'key': 'same', 'v': 7}, {'key': 'older', 'v': -5}]),
        'instrument_lifecycle.parquet': parquet([{'market': 'spot', 'symbol': 'A', 'v': 1}]),
        'partitions/spot/A/2026-11.parquet': parquet([candle(1), candle(2, price=2)])}
    for source, files in ((current_source, current_files), (old_source, older_files)):
        for path, content in files.items():
            target = source/path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_k: None)
    current = packed.publish_packed_snapshot(cold, name, current_source, node_id='test')
    old = packed.publish_packed_snapshot(private, name, old_source, node_id='test')
    root = workspace/'migration/handoff-index-archive-v1'/name
    output = root/'fixed/integration-diff-v1'
    plan = diff.compare(cold, private, name, old.manifest['snapshot_id'], old.manifest_sha256, (), output)
    (root.parent/(name+'.status.json')).write_text(json.dumps({
        'contract': 'stockagent.handoff_index_archive.v1', 'dataset': name,
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True, 'source_identity': 'c'*64,
        'D_publication': {'contract': 'stockagent.source_local_exact_repack.v1',
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index',
            'old_manifest_sha256': 'c'*64, 'new_manifest_sha256': old.manifest_sha256,
            'new_snapshot_id': old.manifest['snapshot_id']}}))
    common = {'state': 'compared', 'comparison_identity_sha256': plan['identity_sha256'],
        'public_manifest_sha256': current.manifest_sha256, 'private_manifest_sha256': old.manifest_sha256,
        'catalog_sha256': 'e'*64, 'source_mutated': False,
        'stream_scope': {'original_member_sha256_verified': True},
        'private_stream_scope': {'original_member_sha256_verified': True}}
    row = {**common, 'contract': 'stockagent.binance_archive_generation_audit.v1', 'files_total': 3,
           'files_completed': 3, 'categories': {}, 'differences': []}
    from stockagent.data_sync.binance_generation_comparison import compare_parquet
    for path in older_files:
        counts = compare_parquet(path, current_files[path], older_files[path])
        row['categories'][counts['category']] = {'new_only_rows': counts['new_only_rows']}
        row['differences'].append({'path': path, **counts})
    control = {**common, 'contract': 'stockagent.binance_archive_control_audit.v1',
               'files_total': 0, 'files_completed': 0, 'state_comparison': {'new_only_rows': 0}}
    for prefix, value in (('row-audit-', row), ('control-audit-', control)):
        (root/(prefix+plan['identity_sha256']+'.json')).write_text(json.dumps(value))
    policy = tmp_path/'policy.json'
    policy.write_text(json.dumps({'latest_conflict_resolution': {
        'contract': 'stockagent.latest_source_union_policy.v1', 'datasets': [name],
        'overlap_precedence': 'current_public', 'precedence_basis': 'canonical_incremental_head_after_retained_handoff',
        'retain_older_unique_keys': True, 'retain_current_only_paths': True, 'reuse_bound_source_audits': True}}))
    monkeypatch.setattr(latest_promotion_evidence, 'POLICY', policy)
    monkeypatch.setattr(cli.workspace_volume, 'configuration', lambda: {'mount_point': str(workspace), 'minimum_free_bytes': 1})
    monkeypatch.setattr(cli.workspace_volume, 'check', lambda **_: None)
    monkeypatch.setattr(cli.workspace_volume, 'admit', lambda *_a, **_k: None)
    monkeypatch.setattr(cli.workspace_volume, 'path', lambda *_a, **_k: workspace/'migration')
    monkeypatch.setattr(cli.planner, 'COLD', cold)
    monkeypatch.setattr(cli.planner, '_check_d_primary_mount', lambda *_: None)
    monkeypatch.setattr(cli.planner, 'policy', lambda _: ((), 'e'*64))
    monkeypatch.setattr(cli, 'private_history_root', lambda *_a, **_k: private)
    monkeypatch.setattr(cli, 'version_policy', lambda _: {})
    monkeypatch.setattr(handoff, 'binance_handoff_window_allowed', lambda **_: True)
    monkeypatch.setattr(cli.publisher, '_load_catalog', lambda _: [{'dataset': name, 'source': 'data_binance_archive', 'publish': True}])
    return cold, private, root, current, old


def test_full_union_restores_latest_values_and_older_unique_history_without_full_restore(tmp_path, monkeypatch):
    cold, private, root, current, old = setup_union(tmp_path, monkeypatch)
    with monkeypatch.context() as scoped:
        scoped.setattr(packed, 'fetch_packed_snapshot', lambda *_a, **_k: pytest.fail('unexpected full extraction'))
        scoped.setattr(packed, 'verify_packed_snapshot', lambda *_a, **_k: pytest.fail('unexpected recovery prerequisite'))
        preview = cli.run_latest_union(dry_run=True)
        assert preview['members_to_merge'] == 2 and preview['reused_parquet_files'] == 1
        assert packed.resolve_latest_packed(cold, cli.DATASET).manifest_sha256 == current.manifest_sha256
        result = cli.run_latest_union()
    assert result['state'] == 'committed' and result['retained_older_rows'] == 2
    assert result['temporary_source_cleanup_complete'] and not result['NAS_accepted']
    assert not list(root.glob('latest-union-*/members.sqlite'))
    assert not list(root.glob('latest-union-*/data_binance_archive/**/*.parquet'))
    release = packed.resolve_latest_packed(cold, cli.DATASET)
    restored = packed.fetch_packed_snapshot(cold, tmp_path/'restored', release)
    plan = pl.read_parquet(restored/'archive_plan.parquet')
    assert dict(plan.iter_rows()) == {'current': 3, 'older': -5, 'same': 12}
    candles = pl.read_parquet(restored/'partitions/spot/A/2026-11.parquet')
    assert candles['open_time'].to_list() == [1, 2, 3] and candles['close'].to_list() == [1., 10., 1.]
    assert (restored/'only-current.txt').read_bytes() == b'never discard a current-only path'
    assert packed.resolve_latest_packed(private, cli.DATASET).manifest_sha256 == old.manifest_sha256
    assert release.manifest['source']['selection']['incremental_base']['manifest_sha256'] == current.manifest_sha256
    # Restarting after commit reuses that head rather than publishing again.
    assert cli.run_latest_union()['new_public_manifest_sha256'] == release.manifest_sha256


def test_head_commit_without_final_receipt_resumes_durably(tmp_path, monkeypatch):
    cold, _, root, original, _ = setup_union(tmp_path, monkeypatch)
    write = cli.atomic_write_json
    def interrupted(path, value, **kwargs):
        if path.parent == root and value.get('state') == 'committed':
            raise OSError('simulated receipt power loss')
        return write(path, value, **kwargs)
    monkeypatch.setattr(cli, 'atomic_write_json', interrupted)
    with pytest.raises(OSError, match='power loss'):
        cli.run_latest_union()
    committed = packed.resolve_latest_packed(cold, cli.DATASET).manifest_sha256
    assert committed != original.manifest_sha256
    monkeypatch.setattr(cli, 'atomic_write_json', write)
    receipt = cli.run_latest_union()
    assert receipt['state'] == 'committed' and receipt['new_public_manifest_sha256'] == committed


def test_stale_audit_cannot_publish_over_a_newer_head(tmp_path, monkeypatch):
    cold, _, root, current, _ = setup_union(tmp_path, monkeypatch)
    path = next(root.glob('row-audit-*.json'))
    value = json.loads(path.read_text())
    value['public_manifest_sha256'] = 'f'*64
    path.write_text(json.dumps(value))
    with pytest.raises(SnapshotError, match='audit identity'):
        cli.run_latest_union()
    assert packed.resolve_latest_packed(cold, cli.DATASET).manifest_sha256 == current.manifest_sha256


def test_incomplete_unique_key_audit_cannot_silently_drop_history(tmp_path, monkeypatch):
    cold, _, root, current, _ = setup_union(tmp_path, monkeypatch)
    path = next(root.glob('row-audit-*.json'))
    value = json.loads(path.read_text())
    value['categories']['candles']['new_only_rows'] += 1
    path.write_text(json.dumps(value))
    with pytest.raises(SnapshotError, match='omits unique'):
        cli.run_latest_union()
    assert packed.resolve_latest_packed(cold, cli.DATASET).manifest_sha256 == current.manifest_sha256


def test_unenrolled_fixed_handoff_cannot_promote_a_private_generation(tmp_path, monkeypatch):
    cold, _, root, current, _ = setup_union(tmp_path, monkeypatch)
    path = root.parent/(cli.DATASET+'.status.json')
    value = json.loads(path.read_text())
    value['D_publication']['new_manifest_sha256'] = 'd'*64
    path.write_text(json.dumps(value))
    with pytest.raises(SnapshotError, match='handoff binding'):
        cli.run_latest_union()
    assert packed.resolve_latest_packed(cold, cli.DATASET).manifest_sha256 == current.manifest_sha256


def test_monitor_separates_merge_from_publication_and_retains_fixed_completion(tmp_path, monkeypatch):
    from stockagent.data_sync import storage_progress as ops
    cold, _, root, current, old = setup_union(tmp_path, monkeypatch)
    result = cli.run_latest_union()
    control = root.parent
    workspace = control.parent.parent
    name, now = cli.DATASET, time.time()
    def save(path, value):
        path.write_text(json.dumps(value))
    save(control/(name+'.status.json'), {
        'contract': 'stockagent.handoff_index_archive.v1', 'dataset': name,
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True,
        'D_publication': {'dataset': name, 'old_manifest_sha256': 'c'*64,
            'new_manifest_sha256': old.manifest_sha256, 'new_snapshot_id': old.manifest['snapshot_id'],
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index'}})
    save(control/(name+'.diff-status.json'), {'contract': 'stockagent.handoff_index_integration_plan.v1',
        'dataset': name, 'state': 'metadata_compared', 'comparison_identity_sha256': result['comparison_identity_sha256'],
        'private_manifest_sha256': old.manifest_sha256, 'private_snapshot_id': old.manifest['snapshot_id'],
        'public_manifest_sha256': current.manifest_sha256, 'semantic_merge_complete': False, 'counters': {}})
    def queue(state, stamp=now):
        save(control/'integration-queue-status.json', {'contract': 'stockagent.handoff_index_integration_queue.v1',
            'observed_at_epoch': stamp, 'entries': [{'dataset': name, 'state': state, 'work': 'archive_latest_union'}]})
    queue('running')
    save(root/'latest-union-status.json', {**result, 'state': 'running', 'observed_at_epoch': now,
        'stage': 'publishing_latest_union', 'files_completed': 2, 'files_total': 2,
        'publication_progress': {'stage': 'committing_complete_inventory',
                                 'phase_completed_items': 75, 'phase_total_items': 123}})
    def observed(generation='current'):
        return next(r for r in ops.handoff_index_archive_tasks(workspace, workspace_checked=True,
            current_generation=lambda *_: generation) if r['kind'] == 'handoff_index_D')
    row = observed()
    assert row['state'] == 'running' and not row['complete_evidence']
    assert row['phase'] == 'committing_complete_inventory'
    assert (row['completed_items'], row['total_items']) == (75, 123)
    assert observed('changed')['completed_items'] is None
    # A completed immutable operation remains completed while its scheduler
    # yields during trading; only the live activity clock is allowed to expire.
    queue('completed', stamp=now-3600)
    row = observed('changed')
    assert row['state'] == 'completed' and row['phase'] == 'handoff_index_public_integrated'
    assert row['complete_evidence']
    assert row['completed_items'] == row['total_items'] == result['members_to_merge']
