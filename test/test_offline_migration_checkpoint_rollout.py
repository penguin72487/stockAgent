import hashlib
import json
import os
from pathlib import Path

import pytest

from scripts import reload_offline_migration_at_checkpoint as rollout


def test_control_lock_owner_stays_available_without_the_dashboard_module(tmp_path,monkeypatch):
    import fcntl
    import sys
    from scripts import run_handoff_index_archive_queue as owner
    path=tmp_path/'owner.lock';path.touch()
    with path.open('r+b') as held:
        fcntl.flock(held.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        monkeypatch.setitem(sys.modules,'stockagent.data_sync.storage_progress',None)
        assert owner.lock_owner_pid(path)==os.getpid()


@pytest.mark.parametrize('damage',[None,'source_owned','old_clock','reader_busy','other_owner'])
def test_waiting_native_checkpoint_never_signals_the_native_writer_or_active_reader(tmp_path,monkeypatch,damage):
    from scripts import run_handoff_index_archive_queue as locks
    from stockagent.data_sync import workspace_source_handoff as handoff
    source=tmp_path/'C';source.mkdir();root=tmp_path/'offline-workset-shioaji-sdk';root.mkdir()
    monkeypatch.setattr(rollout,'SDK_SOURCE',source)
    monkeypatch.setattr(handoff,'_canonical_c_source',lambda *_a:True)
    monkeypatch.setattr(rollout.time,'time',lambda:1000.)
    monkeypatch.setattr(locks,'lock_owner_pid',lambda path:
        (123 if damage=='source_owned' else None) if path==source/'.download.lock'
        else 456 if damage=='other_owner' else 123)
    (root/'status.json').write_text(json.dumps({'contract':'stockagent.offline_replay_pair_migration.v1',
        'dataset':root.name,'state':'waiting_retry','source':str(source),'observed_at_epoch':909 if damage=='old_clock' else 999,
        'progress':{'stage':'waiting_SDK_native_history_batch'},'error_type':'BlockingIOError',
        'error':'native Shioaji history batch is active; migration waits without restarting it'}))
    if damage=='reader_busy':
        reader=tmp_path/'offline-workset-research';reader.mkdir()
        (reader/'status.json').write_text(json.dumps({'state':'running','progress':{'stage':'preparing_E_working_copy'}}))
    assert rollout.checkpoint(tmp_path,expected_owner=123) is None
    result=rollout.checkpoint(tmp_path,expected_owner=123,allow_native_wait=True)
    assert bool(result)==(damage is None)
    if result:
        assert result['checkpoint_kind']=='waiting_native_writer'
        assert result['native_writers_signalled'] is False and result['data_acceptance'] is False


@pytest.mark.parametrize('damage',[None,'native_owner','old_clock','copying','published','unowned_source'])
def test_readonly_SDK_census_requires_explicit_fresh_native_and_source_ownership(tmp_path,monkeypatch,damage):
    from scripts import run_handoff_index_archive_queue as locks
    from stockagent.data_sync import workspace_source_handoff as handoff,shioaji_sdk_migration as sdk
    source=tmp_path/'C';source.mkdir();root=tmp_path/'offline-workset-shioaji-sdk';root.mkdir()
    monkeypatch.setattr(rollout,'SDK_SOURCE',source)
    monkeypatch.setattr(handoff,'_canonical_c_source',lambda *_a:True)
    monkeypatch.setattr(rollout.time,'time',lambda:1000.)
    def owner(path):
        if damage=='native_owner' and path==sdk.LOGIN:return 456
        if damage=='unowned_source' and path==source/'.download.lock':return None
        return 123
    monkeypatch.setattr(locks,'lock_owner_pid',owner)
    value={'contract':'stockagent.offline_replay_pair_migration.v1','dataset':root.name,
        'state':'running','source':str(source),'observed_at_epoch':970 if damage=='old_clock' else 999,
        'D_archive_committed':damage=='published','progress':{'stage':'copying' if damage=='copying'
            else 'reconciling_SDK_changed_files','inventory_items_completed':5,'inventory_items_total':10}}
    (root/'status.json').write_text(json.dumps(value))
    assert rollout.checkpoint(tmp_path,expected_owner=123) is None
    result=rollout.checkpoint(tmp_path,expected_owner=123,allow_readonly_census=True)
    assert bool(result)==(damage is None)
    if result:
        assert result['checkpoint_kind']=='read_only_sdk_census'
        assert result['data_acceptance'] is False and result['source_files_deleted']==0
        assert result['full_census_required_after_restart']
    # A live research reader must finish its original handoff first.
    assert rollout.checkpoint(tmp_path,expected_owner=123,allow_readonly_census=True,
        completed_before_signal=['offline-workset-futures-1ef37c9d0135f5c8']) is None
    with pytest.raises(ValueError,match='outside the reviewed'):
        rollout.checkpoint(tmp_path,completed_before_signal=['../../other'])


@pytest.mark.parametrize('phase,age,owner,retired,accepted',[
    ('verifying_previously_copied_files',1,123,False,True),
    ('copying_and_independent_sha_readback',1,123,False,False),
    ('verifying_previously_copied_files',21,123,False,False),
    ('verifying_previously_copied_files',1,456,False,False),
    ('verifying_previously_copied_files',1,123,True,False)])
def test_readonly_recheck_is_an_explicit_fresh_owned_cancel_checkpoint_only(tmp_path,monkeypatch,phase,age,owner,retired,accepted):
    from scripts import run_handoff_index_archive_queue as locks
    from stockagent.data_sync import workspace_source_handoff as handoff
    source=tmp_path/'C';source.mkdir()
    monkeypatch.setattr(rollout,'SDK_SOURCE',source)
    monkeypatch.setattr(handoff,'_canonical_c_source',lambda path,device:path==source)
    monkeypatch.setattr(locks,'lock_owner_pid',lambda _path:123)
    monkeypatch.setattr(rollout.time,'time',lambda:1000)
    root=tmp_path/'offline-workset-shioaji-sdk';(root/'source-index').mkdir(parents=True)
    value={'contract':'stockagent.offline_replay_pair_migration.v1','dataset':root.name,
           'state':'indexing','source':str(source),'C_payload_retired':retired}
    (root/'status.json').write_text(json.dumps(value))
    (root/'source-index/progress.json').write_text(json.dumps({'state':phase,
        'observed_at_epoch':1000-age,'source_files_deleted':0,'files_completed':5,'files_total':10}))
    assert rollout.checkpoint(tmp_path) is None
    actual=rollout.checkpoint(tmp_path,allow_readonly_recheck=True,expected_owner=owner)
    assert bool(actual)==accepted
    if actual:
        assert actual['full_E_recheck_required_after_restart']
        assert actual['data_acceptance'] is False and actual['source_files_deleted']==0
        assert not (root/'source-index/copy-result.json').exists()


@pytest.mark.parametrize('sent_signal',[False,True])
def test_only_an_untouched_code_rejection_can_be_superseded(tmp_path,sent_signal):
    path=tmp_path/'status.json';previous='a'*64
    prior={'contract':rollout.CONTRACT,'plan_sha256':previous,'force_kill':False,
           'state':'blocked_code_changed','graceful_stop_requested':sent_signal}
    raw=json.dumps(prior).encode();path.write_bytes(raw)
    if sent_signal:
        with pytest.raises(ValueError,match='active'):
            rollout.prior_rollout(path,{'supersedes_plan_sha256':previous},'c'*64)
    else:
        assert rollout.prior_rollout(path,{'supersedes_plan_sha256':previous},'c'*64)=={}
        assert (tmp_path/('rejected-'+previous+'.json')).read_bytes()==raw
    assert path.read_bytes()==raw


@pytest.mark.parametrize('stage,bound',[('waiting_sdk_checkpoint',True),('new_owner_adopted',False),('new_owner_adopted',True)])
def test_next_rollout_retains_only_an_explicitly_bound_completed_predecessor(tmp_path,stage,bound):
    path=tmp_path/'status.json';previous='a'*64
    prior={'contract':rollout.CONTRACT,'plan_sha256':previous,'force_kill':False,
           'state':stage,'new_python_pid':123}
    raw=json.dumps(prior).encode();path.write_bytes(raw)
    plan={'supersedes_plan_sha256':previous if bound else 'b'*64}
    if stage=='new_owner_adopted' and bound:
        assert rollout.prior_rollout(path,plan,'c'*64)=={}
        assert (tmp_path/('completed-'+previous+'.json')).read_bytes()==raw
    else:
        with pytest.raises(ValueError,match='active|superseded'):
            rollout.prior_rollout(path,plan,'c'*64)
    assert path.read_bytes()==raw


@pytest.mark.parametrize('sealed',[False,True])
@pytest.mark.parametrize('tamper',[None,'digest','data_gate','namespace_gate'])
def test_copy_checkpoint_requires_the_paired_full_readback(tmp_path,monkeypatch,tamper,sealed):
    root=tmp_path/'offline-workset-shioaji-sdk';(root/'source-index').mkdir(parents=True)
    proof={'contract':'workspace_exact_relocation_v1','state':'exact_destination_readback_verified',
        'all_source_sha256_and_destination_readback_verified':True,'source_namespace_unchanged':True,
        'source_files_deleted':0,'files':17,'logical_bytes':123}
    if tamper=='data_gate':proof['all_source_sha256_and_destination_readback_verified']=False
    if tamper=='namespace_gate':proof['source_namespace_unchanged']=False
    raw=json.dumps(proof).encode();(root/'source-index/copy-result.json').write_bytes(raw)
    value={'contract':'stockagent.offline_replay_pair_migration.v1','dataset':'offline-workset-shioaji-sdk',
        'verified_E_seed':{'copy_result_sha256':hashlib.sha256(raw).hexdigest()}}
    if tamper=='digest':value['verified_E_seed']['copy_result_sha256']='0'*64
    (root/'status.json').write_text(json.dumps(value))
    if sealed:
        from stockagent.data_sync import stream_repack
        assert rollout.checkpoint(tmp_path,require_sealed_sdk_preparation=True) is None
        value.update(source_identity='a'*64,prepared_sha256='b'*64)
        (root/'status.json').write_text(json.dumps(value))
        monkeypatch.setattr(stream_repack,'_prepared_metadata',lambda *_a:{'identity_sha256':'c'*64})
        with pytest.raises(ValueError,match='differs from original preparation'):
            rollout.checkpoint(tmp_path,require_sealed_sdk_preparation=True)
        monkeypatch.setattr(stream_repack,'_prepared_metadata',lambda *_a:{'identity_sha256':'b'*64})
    actual=rollout.checkpoint(tmp_path,require_sealed_sdk_preparation=sealed)
    assert bool(actual)==(tamper is None)


def test_no_checkpoint_while_the_copy_is_still_in_progress(tmp_path):
    root=tmp_path/'offline-workset-shioaji-sdk';root.mkdir()
    (root/'status.json').write_text(json.dumps({'state':'indexing','progress':{'percent':100}}))
    assert rollout.checkpoint(tmp_path) is None


def test_pid_identity_failure_never_sends_a_signal(monkeypatch):
    from scripts import reload_finmind_at_idle as owner
    monkeypatch.setattr(owner,'_pidfd_signal',lambda *args: (_ for _ in ()).throw(AssertionError('unexpected signal')))
    with pytest.raises(ValueError,match='identity changed'):
        rollout.signal_python(os.getpid(),'not-the-recorded-start')
