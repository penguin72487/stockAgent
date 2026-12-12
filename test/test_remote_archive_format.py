"""Remote format selection cannot mutate Penguin history or old NAS evidence."""
import copy
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from stockagent.data_sync import packed_snapshots as packed, remote_archive_format as remote
from stockagent.data_sync.backup_stream import capture_catalog
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync import storage_progress


def policy():
    value=json.loads(remote.POLICY.read_text())
    value['enabled']=True
    return value


def sources(tmp_path,monkeypatch):
    cold=tmp_path/'cold'
    monkeypatch.setattr(packed,'_notify_packed_publication',lambda *_a,**_k:None)
    releases=[]
    for dataset,layout in [('legacy','path-hash-v1'),('fresh','source-dataset-v1')]:
        source=tmp_path/dataset
        source.mkdir()
        (source/'values.txt').write_text(dataset+' original raw value -1')
        release=packed.publish_packed_snapshot(cold,dataset,source,node_id='fixture',pack_layout=layout)
        releases.append(release)
    catalog=tmp_path/'catalog.json'
    catalog.write_text(json.dumps({'datasets':[{'dataset':r.manifest['dataset'],'publish':True} for r in releases]}))
    return cold,catalog,releases


def test_remote_catalog_selects_only_new_packages_and_preserves_old_source(tmp_path,monkeypatch):
    cold,catalog,(old,new)=sources(tmp_path,monkeypatch)
    old_bytes=old.manifest_path.read_bytes()
    unfiltered=capture_catalog(cold,catalog)
    selected=capture_catalog(cold,catalog,include_unreferenced_objects=True,remote_format_policy=policy())
    assert {r['dataset'] for r in selected['releases']}=={'fresh'}
    assert not selected['metadata_errors'] and not selected['unreferenced_cold_objects_included']
    assert all(not r['relative'].startswith(('manifests/legacy/','heads/legacy/','head-history/legacy/'))
               for r in selected['files'])
    assert selected['remote_archive_format']['legacy_releases_not_rescheduled']==1
    assert selected['remote_archive_format']['penguin_local_retirement_changed'] is False
    assert old.manifest_path.read_bytes()==old_bytes
    assert len(capture_catalog(cold,catalog)['releases'])==len(unfiltered['releases'])==2
    restored=packed.fetch_packed_snapshot(cold,tmp_path/'restore-old',old)
    assert (restored/'values.txt').read_text()=='legacy original raw value -1'


def test_no_eligible_package_is_a_wait_not_a_complete_empty_migration(tmp_path,monkeypatch):
    cold,catalog,releases=sources(tmp_path,monkeypatch)
    monkeypatch.setattr(remote,'eligible',lambda *_a,**_k:False)
    result=capture_catalog(cold,catalog,remote_format_policy=policy())
    assert result['releases']==[] and result['files']==[]
    assert result['remote_archive_format']['all_remote_migration_complete'] is False
    assert result['remote_archive_format']['legacy_releases_not_rescheduled']==2


def test_policy_cannot_disable_local_retirement_or_delete_old_remote_archives():
    remote.validate_policy(policy())
    for key,value in [('penguin_local_retirement','hold'),('delete_legacy_remote_archives',True),
                      ('existing_deliveries','delete_and_recreate')]:
        changed={**policy(),key:value}
        with pytest.raises(SnapshotError,match='scope'):
            remote.validate_policy(changed)


def test_registry_filters_only_current_live_membership_and_reuses_snapshot_cache(tmp_path,monkeypatch):
    cold,catalog,releases=sources(tmp_path,monkeypatch)
    full=capture_catalog(cold,catalog)
    rows=[(r['relative'],r['sha256'],r['bytes']) for r in full['files'] if r['role']=='packed_object']
    class Registry:
        reads=0
        def execute(self,query):
            self.query=query
            if query.startswith('SELECT DISTINCT m.'):
                self.reads+=1
                assert 'JOIN lake.dataset_releases' in query and 'WHERE r.available' in query
            return self
        def fetchone(self):return (123,)
        def fetchall(self):
            return [(r.manifest_path.relative_to(cold).as_posix(),r.manifest_sha256,r.manifest_path.read_text())
                    for r in releases]
    state=tmp_path/'state';state.mkdir();db=Registry()
    selected,report=remote.filter_registered_objects(db,rows,cold,state,policy=policy())
    wanted={(r['relpath'],r['sha256'],r['bytes']) for r in [releases[1].manifest['archive']['inventory'],
                                                       *releases[1].manifest['archive']['objects']]}
    assert set(selected)==wanted and report['eligible_new_format_releases']==1
    assert remote.filter_registered_objects(db,rows,cold,state,policy=policy())[0]==selected
    assert db.reads==1


def test_legacy_resume_parks_only_control_not_payload_or_receipts(tmp_path):
    control=tmp_path/'source-wave-current.json';raw=b'{"state":"copying","files":[]}'
    control.write_bytes(raw)
    payload=tmp_path/'old-payload.zip';payload.write_bytes(b'untouched old generation')
    receipt=tmp_path/'old-NAS-ack.json';receipt.write_bytes(b'original ACK')
    result=remote.hold_legacy_source_journal(control)
    assert not control.exists() and result['payloads_deleted'] is False
    assert next((tmp_path/'remote-format-held-source-waves').glob('*.json')).read_bytes()==raw
    assert payload.read_bytes()==b'untouched old generation' and receipt.read_bytes()==b'original ACK'


def adoption_fixture(tmp_path):
    config={'receipt_root':str(tmp_path/'receipts'),'producer_device_id':'source',
            'receiver_device_id':'receiver','repository_id':'repository'}
    root=Path(config['receipt_root']);root.mkdir()
    value={'contract':'stockagent.lab203_archive_format_adoption.v1', 'state':'adopted',
           'policy_identity_sha256':remote.policy_identity(policy()),
           'legacy_remote_deletion_enabled':False,'penguin_local_retirement_changed':False,
           'observed_at_utc':datetime.now(timezone.utc).isoformat(),
           **{k:v for k,v in config.items() if k!='receipt_root'}}
    path=root/('lab203-archive-format-adoption-'+remote.policy_identity(policy())+'.json')
    return config,value,path


def test_remote_adoption_requires_matching_pair_identity_and_safe_retention(tmp_path):
    config,value,path=adoption_fixture(tmp_path)
    assert remote.adoption(config,policy())['receiver_policy_adopted'] is False
    for change in ({'receiver_device_id':'other'}, {'legacy_remote_deletion_enabled':True},
                   {'policy_identity_sha256':'0'*64}, {'penguin_local_retirement_changed':True}):
        wrong={**value,**change};wrong['identity_sha256']=remote._identity(wrong)
        path.write_text(json.dumps(wrong))
        assert remote.adoption(config,policy())['receiver_policy_adopted'] is False
    value['identity_sha256']=remote._identity(value);path.write_text(json.dumps(value))
    assert remote.adoption(config,policy())['receiver_policy_adopted'] is True
    assert 'NAS_accepted' not in remote.adoption(config,policy())


def test_progress_distinguishes_remote_retention_local_gc_and_candidate_measurement(tmp_path):
    config,value,receipt_path=adoption_fixture(tmp_path)
    config_root=tmp_path/'configs/data_sync';config_root.mkdir(parents=True)
    (config_root/'lab203_archive_format.json').write_text(json.dumps(policy()))
    (config_root/'backup_stream.json').write_text(json.dumps(config))
    state=tmp_path/'state';state.mkdir()
    selection=remote.summary(policy(),eligible_releases=3,legacy_releases=9)
    (state/'status.json').write_text(json.dumps({'observed_at_utc':'2026-11-10T08:00:00+00:00',
                                              'remote_archive_format':selection}))
    # A different generation's private estimate must not leak into the new one.
    (state/'private-status.json').write_text(json.dumps({'remote_archive_format':{
        **selection,'policy_identity_sha256':'0'*64,'eligible_new_format_releases':999}}))
    rows=storage_progress.remote_archive_format_tasks(tmp_path,state,now=1794399000)
    row=rows[0]
    assert row['state']=='waiting' and row['complete_evidence'] is False
    assert row['metrics']['remote_format_public_new_versions']==3
    assert 'remote_format_private_new_versions' not in row['metrics']
    assert row['metrics']['remote_format_public_selection_epoch']<1794399000
    assert all(value is None or type(value) is int for value in row['metrics'].values())
    assert row['reason']=='remote_format_adoption_pending'
    value['identity_sha256']=remote._identity(value);receipt_path.write_text(json.dumps(value))
    adopted=storage_progress.remote_archive_format_tasks(tmp_path,state,now=1794399000)[0]
    assert adopted['reason']=='remote_format_migration_pending'
    assert adopted['state']=='waiting' and adopted['complete_evidence'] is False
