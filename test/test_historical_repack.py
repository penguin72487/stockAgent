import json
from pathlib import Path

import pytest

from stockagent.data_sync import historical_repack as history, packed_snapshots as p, stream_repack
from stockagent.data_sync.desync_snapshots import SnapshotError


def versions(tmp_path, monkeypatch):
    monkeypatch.setattr(p, '_notify_packed_publication', lambda *_a, **_k: None)
    source, cold = tmp_path/'source', tmp_path/'cold'
    source.mkdir()
    (tmp_path/'materialized').mkdir()
    (source/'only-old').write_bytes(b'old research value')
    (source/'changed').write_bytes(b'negative: -123.4')
    (source/'unchanged').write_bytes(b'fixed value')
    old = p.publish_packed_snapshot(cold, 'fixture', source, node_id='penguin')
    (source/'only-old').unlink()
    (source/'changed').write_bytes(b'new research value')
    (source/'only-new').write_bytes(b'current')
    current = p.publish_packed_snapshot(cold, 'fixture', source, node_id='penguin')
    return cold, old, current


def test_historical_repack_preserves_values_current_head_and_research_pin(tmp_path, monkeypatch):
    cold, old, current = versions(tmp_path, monkeypatch)
    before = {v.name:v.read_bytes() for v in (cold/'heads/fixture').glob('*.json')}
    stage, state = tmp_path/'E-stage', tmp_path/'retention'
    kwargs = dict(historical_snapshot_id=old.manifest['snapshot_id'], historical_retention_state=state,
                  materialized_pin_root=tmp_path/'materialized')
    result = stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, **kwargs)
    assert result['moving_head_updated'] is False
    assert {v.name:v.read_bytes() for v in (cold/'heads/fixture').glob('*.json')} == before
    assert p.resolve_latest_packed(cold, 'fixture').manifest_sha256 == current.manifest_sha256
    fixed = p.resolve_packed_snapshot_id(cold, 'fixture', result['snapshot_id'])
    assert fixed.manifest['source'] == old.manifest['source']
    target = p.fetch_packed_snapshot(cold, tmp_path/'restored', fixed)
    assert (target/'only-old').read_bytes() == b'old research value'
    assert (target/'changed').read_bytes() == b'negative: -123.4'
    history.require_protection(cold, state, 'fixture', old.manifest_sha256, fixed.manifest_sha256, result['snapshot_id'])
    retried = stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, **kwargs)
    assert retried['new_manifest_sha256'] == result['new_manifest_sha256']
    assert retried['recovered_after_head_commit'] is True
    receipt = {'contract':'stockagent.source_local_exact_repack.v1', 'state':history.RECEIPT_STATE,
               'dataset':'fixture','old_manifest_sha256':old.manifest_sha256,
               'new_manifest_sha256':result['new_manifest_sha256'],'new_snapshot_id':result['snapshot_id']}
    with pytest.raises(SnapshotError, match='protected D version'):
        stream_repack.cleanup_stage(cold, stage, receipt)
    cleanup = stream_repack.cleanup_stage(cold, stage, receipt, historical_retention_state=state)
    assert cleanup['state'] == 'completed'
    # Post-cleanup replay uses the installed manifest, not a second source read.
    assert stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, **kwargs)['new_manifest_sha256'] == fixed.manifest_sha256
    old.manifest_path.unlink()  # The original history owner can retire it after the new pin exists.
    assert stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, **kwargs)['new_manifest_sha256'] == fixed.manifest_sha256


def test_comparison_separates_values_metadata_and_absent_paths(tmp_path, monkeypatch):
    cold, old, current = versions(tmp_path, monkeypatch)
    result = history.compare(cold, old, current, tmp_path/'compare')
    assert result['old_only_files'] == 1
    assert result['old_only_bytes'] == len(b'old research value')
    assert result['changed_payload'] == 1
    assert result['current_only'] == 1
    assert result['unchanged'] + result['metadata_only'] == 1
    assert result['source_members'] == 3
    assert result['current_members'] == 3
    assert history.compare(cold, old, current, tmp_path/'compare') == result
    assert not list((tmp_path/'compare').glob('**/only-old'))


def test_historical_install_cannot_be_reused_to_advance_latest(tmp_path, monkeypatch):
    cold, old, current = versions(tmp_path, monkeypatch)
    stage = tmp_path/'stage'
    stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256,
        historical_snapshot_id=old.manifest['snapshot_id'], historical_retention_state=tmp_path/'state',
        materialized_pin_root=tmp_path/'materialized')
    with pytest.raises(SnapshotError, match='historical installation'):
        stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256)
    assert p.resolve_latest_packed(cold, 'fixture').manifest_sha256 == current.manifest_sha256


def test_missing_history_pin_blocks_cleanup_and_retains_e_payload(tmp_path, monkeypatch):
    cold, old, current = versions(tmp_path, monkeypatch)
    stage, state = tmp_path/'stage', tmp_path/'state'
    result = stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256,
        historical_snapshot_id=old.manifest['snapshot_id'], historical_retention_state=state,
        materialized_pin_root=tmp_path/'materialized')
    history.pin_path(state, 'fixture', old.manifest_sha256).unlink()
    receipt = {'contract':'stockagent.source_local_exact_repack.v1','state':history.RECEIPT_STATE,
               'dataset':'fixture','old_manifest_sha256':old.manifest_sha256,
               'new_manifest_sha256':result['new_manifest_sha256'],'new_snapshot_id':result['snapshot_id']}
    with pytest.raises(SnapshotError):
        stream_repack.cleanup_stage(cold, stage, receipt, historical_retention_state=state)
    assert list(stage.glob('pack-*.zip'))
    assert p.resolve_latest_packed(cold, 'fixture').manifest_sha256 == current.manifest_sha256


def test_failed_history_pin_keeps_original_source_pin_until_resume(tmp_path, monkeypatch):
    from stockagent.data_sync.materialized_cache import _pinned_snapshot_ids
    cold, old, current = versions(tmp_path,monkeypatch)
    stage,state=tmp_path/'stage',tmp_path/'state'; protect=history.protect
    def interrupted(*_args):
        raise OSError('interrupted protection')
    monkeypatch.setattr(history,'protect',interrupted)
    kwargs=dict(historical_snapshot_id=old.manifest['snapshot_id'],historical_retention_state=state,
                materialized_pin_root=tmp_path/'materialized')
    with pytest.raises(OSError,match='interrupted protection'):
        stream_repack.repack(cold,stage,'fixture',old.manifest_sha256,**kwargs)
    assert old.manifest['snapshot_id'] in _pinned_snapshot_ids(tmp_path/'materialized')
    assert old.manifest_path.exists()
    monkeypatch.setattr(history,'protect',protect)
    assert stream_repack.repack(cold,stage,'fixture',old.manifest_sha256,**kwargs)['state']=='published'
    assert old.manifest['snapshot_id'] not in _pinned_snapshot_ids(tmp_path/'materialized')
    assert p.resolve_latest_packed(cold,'fixture').manifest_sha256==current.manifest_sha256


def test_monitor_requires_protected_exact_history_not_just_completed_queue(tmp_path,monkeypatch):
    from stockagent.data_sync import storage_progress as monitor
    cold,old,current=versions(tmp_path,monkeypatch)
    workspace,state=tmp_path/'workspace',tmp_path/'retention'
    stage=workspace/'migration/stream-source-repack-v1/fixture'/old.manifest_sha256
    result=stream_repack.repack(cold,stage,'fixture',old.manifest_sha256,
        historical_snapshot_id=old.manifest['snapshot_id'],historical_retention_state=state,
        materialized_pin_root=tmp_path/'materialized')
    receipt={'contract':'stockagent.source_local_exact_repack.v1','state':history.RECEIPT_STATE,
        'dataset':'fixture','old_manifest_sha256':old.manifest_sha256,'new_manifest_sha256':result['new_manifest_sha256'],
        'new_snapshot_id':result['snapshot_id'],'moving_head_updated':False,'files':result['files'],'logical_bytes':result['logical_bytes']}
    path=workspace/'migration/source-local-exact-repack/fixture'/(result['new_manifest_sha256']+'.json')
    path.parent.mkdir(parents=True);path.write_text(json.dumps(receipt))
    cfg={'entries':[{'dataset':'fixture','expected_manifest_sha256':old.manifest_sha256,
                     'historical_snapshot_id':old.manifest['snapshot_id']}]}
    read=monitor.metadata
    monkeypatch.setattr(monitor,'metadata',lambda path,**kwargs:cfg if Path(path).name=='source_local_repack_queue.json' else read(path,**kwargs))
    monkeypatch.setattr(monitor,'source_subject',lambda name:'fixture' if name=='fixture' else None)
    row,=monitor.historical_source_repack_tasks(workspace,workspace_checked=True,cold=cold,retention=state)
    assert row['state']=='completed' and row['complete_evidence']
    import time
    public=monitor.public_status({'contract':monitor.CONTRACT,'observed_at_utc':monitor.iso(time.time()),'tasks':[row]})
    assert public['tasks'][0]['kind']=='historical_source_repack'
    assert '現行主版本' in public['tasks'][0]['scope']
    assert row['id'][:8] in public['tasks'][0]['label']
    history.pin_path(state,'fixture',old.manifest_sha256).unlink()
    row,=monitor.historical_source_repack_tasks(workspace,workspace_checked=True,cold=cold,retention=state)
    assert row['state']=='blocked' and not row['complete_evidence']
    assert row['reason']=='historical_protection_pending'
