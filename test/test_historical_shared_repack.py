"""Value, version, deduplication and crash boundaries of historical sharing."""
import json

import pytest

from stockagent.data_sync import historical_repack as h, packed_snapshots as p, stream_repack as s
from stockagent.data_sync.desync_snapshots import SnapshotError


def setup_versions(tmp_path,monkeypatch):
    monkeypatch.setattr(p,'_notify_packed_publication',lambda *_a,**_k:None)
    source=tmp_path/'source';source.mkdir()
    materialized=tmp_path/'materialized';materialized.mkdir()
    cold=tmp_path/'cold';state=tmp_path/'retention'
    (source/'same').write_bytes(b'identical payload')
    (source/'alias').write_bytes(b'identical payload')
    (source/'old-only').write_bytes(b'unique old observation -11.25')
    (source/'head').write_bytes(b'old recipe head')
    (source/'empty').mkdir()
    (source/'link').symlink_to('same')
    old=p.publish_packed_snapshot(cold,'fixture',source,node_id='penguin')
    (source/'old-only').unlink()
    (source/'head').write_bytes(b'current recipe head')
    current=p.publish_packed_snapshot(cold,'fixture',source,node_id='penguin')
    first=s.repack(cold,tmp_path/'first','fixture',old.manifest_sha256,
        historical_snapshot_id=old.manifest['snapshot_id'],historical_retention_state=state,
        materialized_pin_root=materialized)
    preserved=p.resolve_packed_snapshot_id(cold,'fixture',first['snapshot_id'])
    kwargs=dict(historical_snapshot_id=preserved.manifest['snapshot_id'],
        historical_retention_state=state,materialized_pin_root=materialized,
        historical_shared_donors=[current.manifest['snapshot_id']])
    return cold,state,old,current,preserved,kwargs


def test_shared_history_exact_values_aliases_old_only_and_pin_handoff(tmp_path,monkeypatch):
    cold,state,old,current,preserved,kwargs=setup_versions(tmp_path,monkeypatch)
    stage=tmp_path/'shared'
    events=[]
    result=s.repack(cold,stage,'fixture',preserved.manifest_sha256,progress=events.append,**kwargs)
    shared=p.resolve_packed_snapshot_id(cold,'fixture',result['snapshot_id'])
    assert shared.manifest['source']==old.manifest['source']
    assert p.resolve_latest_packed(cold,'fixture').manifest_sha256==current.manifest_sha256
    fixed=p.resolve_packed_pin(cold,h.pin_path(state,'fixture',old.manifest_sha256))
    assert fixed.manifest_sha256==shared.manifest_sha256
    rows={row['path']:row for row in p._iter_inventory(cold,shared.manifest)}
    assert rows['same']['storage']==rows['alias']['storage']
    assert len({row['storage']['object_sha256'] for row in rows.values() if row['kind']=='file'}) <= 2
    root=p.fetch_packed_snapshot(cold,tmp_path/'restore',shared)
    assert (root/'old-only').read_bytes()==b'unique old observation -11.25'
    assert (root/'head').read_bytes()==b'old recipe head'
    assert (root/'same').read_bytes()==(root/'alias').read_bytes()==b'identical payload'
    assert (root/'link').is_symlink() and (root/'empty').is_dir()
    proof=json.loads((stage/'shared-readback.json').read_bytes())
    assert proof['result']['independently_reconstructed_files']==old.manifest['source']['files']
    assert proof['raw_extraction_tree_created'] is False
    updates=[row for row in events if row.get('stage')=='verifying_shared_original_values']
    assert updates and {row['logical_bytes_total'] for row in updates}=={old.manifest['source']['logical_bytes']}
    assert [row['logical_bytes_verified'] for row in updates]==sorted(row['logical_bytes_verified'] for row in updates)
    h.require_protection(cold,state,'fixture',preserved.manifest_sha256,shared.manifest_sha256,result['snapshot_id'])
    receipt=dict(contract='stockagent.source_local_exact_repack.v1',state=h.RECEIPT_STATE,
        dataset='fixture',old_manifest_sha256=preserved.manifest_sha256,
        new_manifest_sha256=shared.manifest_sha256,new_snapshot_id=result['snapshot_id'])
    assert s.cleanup_stage(cold,stage,receipt,historical_retention_state=state)['state']=='completed'
    assert not list(stage.glob('pack-*.zip'))
    assert s.repack(cold,stage,'fixture',preserved.manifest_sha256,**kwargs)['new_manifest_sha256']==shared.manifest_sha256


def test_failed_shared_readback_keeps_original_pin_and_resumes(tmp_path,monkeypatch):
    from stockagent.data_sync import historical_shared_repack as shared
    cold,state,old,current,preserved,kwargs=setup_versions(tmp_path,monkeypatch)
    stage=tmp_path/'shared';verify=shared.verify_installed
    monkeypatch.setattr(shared,'verify_installed',lambda *_a,**_k:(_ for _ in ()).throw(SnapshotError('readback failed')))
    with pytest.raises(SnapshotError,match='readback failed'):
        s.repack(cold,stage,'fixture',preserved.manifest_sha256,**kwargs)
    assert p.resolve_packed_pin(cold,h.pin_path(state,'fixture',old.manifest_sha256)).manifest_sha256==preserved.manifest_sha256
    assert preserved.manifest_path.exists()
    monkeypatch.setattr(shared,'verify_installed',verify)
    assert s.repack(cold,stage,'fixture',preserved.manifest_sha256,**kwargs)['state']=='published'
    assert p.resolve_latest_packed(cold,'fixture').manifest_sha256==current.manifest_sha256


def test_donor_selection_is_pinned_before_sealing_and_crash_tail_is_reclaimed(tmp_path,monkeypatch):
    from stockagent.data_sync import historical_shared_repack as shared
    from stockagent.data_sync.materialized_cache import _pinned_snapshot_ids
    cold,state,old,current,preserved,kwargs=setup_versions(tmp_path,monkeypatch)
    kwargs['historical_shared_donors']='auto'
    stage=tmp_path/'shared';write=shared.atomic_write_json
    def fail_selection(path,*args,**kw):
        if path.name=='shared-donors.json':
            raise OSError('selection seal interrupted')
        return write(path,*args,**kw)
    monkeypatch.setattr(shared,'atomic_write_json',fail_selection)
    with pytest.raises(OSError,match='selection seal interrupted'):
        s.repack(cold,stage,'fixture',preserved.manifest_sha256,**kwargs)
    assert current.manifest['snapshot_id'] in _pinned_snapshot_ids(tmp_path/'materialized')
    assert not (stage/'shared-donors.json').exists()
    (tmp_path/'source/head').write_bytes(b'new current')
    next_current=p.publish_packed_snapshot(cold,'fixture',tmp_path/'source',node_id='penguin')
    monkeypatch.setattr(shared,'atomic_write_json',write)
    s.repack(cold,stage,'fixture',preserved.manifest_sha256,**kwargs)
    assert current.manifest['snapshot_id'] not in _pinned_snapshot_ids(tmp_path/'materialized')
    assert p.resolve_latest_packed(cold,'fixture').manifest_sha256==next_current.manifest_sha256


def test_independent_research_pin_still_blocks_shared_encoding_retirement(tmp_path,monkeypatch):
    from stockagent.data_sync import repack_retirement
    cold,state,old,current,preserved,kwargs=setup_versions(tmp_path,monkeypatch)
    own=state/'research-pins/independent-study';own.mkdir()
    p.write_packed_pin(own/'source.pin.json',preserved)
    stage=tmp_path/'shared'
    result=s.repack(cold,stage,'fixture',preserved.manifest_sha256,**kwargs)
    receipt=dict(contract='stockagent.source_local_exact_repack.v1',state=h.RECEIPT_STATE,
        dataset='fixture',old_manifest_sha256=preserved.manifest_sha256,
        new_manifest_sha256=result['new_manifest_sha256'],new_snapshot_id=result['snapshot_id'],
        source_mode='D_streamed_to_E_dataset_pack')
    with pytest.raises(SnapshotError,match='old release is pinned'):
        repack_retirement.retire(cold,stage,receipt,catalog=tmp_path/'catalog',observation=tmp_path/'obs',
            cache=tmp_path/'cache',materialized=tmp_path/'materialized',retention_state=state)
    assert p.resolve_packed_pin(cold,own/'source.pin.json').manifest_sha256==preserved.manifest_sha256
    assert preserved.manifest_path.exists()


def test_shared_history_monitor_follows_exact_successor_without_rewriting_old_receipt(tmp_path,monkeypatch):
    from stockagent.data_sync import storage_progress as monitor
    cold,state,old,current,preserved,kwargs=setup_versions(tmp_path,monkeypatch)
    workspace=tmp_path/'workspace'
    old_stage=workspace/'migration/stream-source-repack-v1/fixture'/old.manifest_sha256
    old_stage.parent.mkdir(parents=True)
    (tmp_path/'first').rename(old_stage)
    stage=workspace/'migration/stream-source-repack-v1/fixture'/preserved.manifest_sha256
    result=s.repack(cold,stage,'fixture',preserved.manifest_sha256,**kwargs)
    directory=workspace/'migration/source-local-exact-repack/fixture';directory.mkdir(parents=True)
    earlier=dict(contract='stockagent.source_local_exact_repack.v1',state=h.RECEIPT_STATE,dataset='fixture',
        old_manifest_sha256=old.manifest_sha256,new_manifest_sha256=preserved.manifest_sha256,
        new_snapshot_id=preserved.manifest['snapshot_id'],moving_head_updated=False,
        files=old.manifest['source']['files'],logical_bytes=old.manifest['source']['logical_bytes'])
    shared=json.loads((stage/'shared-content.json').read_bytes())
    later={**earlier,'old_manifest_sha256':preserved.manifest_sha256,
        'new_manifest_sha256':result['new_manifest_sha256'],'new_snapshot_id':result['snapshot_id'],
        'packed_format':'historical-shared-v1','shared_content':shared}
    for value in (earlier,later):
        (directory/(value['new_manifest_sha256']+'.json')).write_text(json.dumps(value))
    cfg={'entries':[{'dataset':'fixture','expected_manifest_sha256':old.manifest_sha256,
                    'historical_snapshot_id':old.manifest['snapshot_id']}]}
    read=monitor.metadata
    monkeypatch.setattr(monitor,'metadata',lambda path,**kw:cfg if path.name=='source_local_repack_queue.json' else read(path,**kw))
    monkeypatch.setattr(monitor,'source_subject',lambda name:'fixture' if name=='fixture' else None)
    # The old physical manifest may retire; its original evidence remains.
    preserved.manifest_path.unlink()
    row,=monitor.historical_source_repack_tasks(workspace,workspace_checked=True,cold=cold,retention=state)
    assert row['state']=='completed' and row['phase']=='historical_shared_preserved'
    assert json.loads((directory/(earlier['new_manifest_sha256']+'.json')).read_bytes())==earlier
