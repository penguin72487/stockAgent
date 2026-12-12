import json
from pathlib import Path
import sqlite3

import pytest

from stockagent.data_sync import workspace_relocation as copy
from stockagent.data_sync import workspace_relocation_reconcile as reconcile


@pytest.mark.parametrize('change_old',[False,True])
def test_inflight_append_reuses_current_readback_but_rejects_changed_original(tmp_path,monkeypatch,change_old):
    source=tmp_path/'source';source.mkdir();(source/'raw').write_bytes(b'fixed history')
    dest,evidence=tmp_path/'dest',tmp_path/'proof'
    original_copy=copy._copy;copied=[];retained=[];extensions=[]
    original_verify=copy._verify_batch
    def record_copy(row,*args,**kwargs):
        result=original_copy(row,*args,**kwargs);copied.append(row[0])
        if row[0]=='raw':
            (source/'late').write_bytes(b'newly published history')
            if change_old:(source/'raw').write_bytes(b'different original value')
        return result
    def record_verify(batch,**kwargs):
        retained.extend(row[0] for row in batch)
        return original_verify(batch,**kwargs)
    def extend():
        record=reconcile.append_new_members(source,dest,evidence)
        extensions.append(record)
        return record['state']=='appended'
    monkeypatch.setattr(copy,'_copy',record_copy)
    monkeypatch.setattr(copy,'_verify_batch',record_verify)
    if change_old:
        with pytest.raises(copy.SourceNamespaceChanged):
            copy.copy(source,dest,evidence,workers=1,namespace_extension=extend)
        assert not (evidence/'copy-result.json').exists()
        assert (dest/'raw').read_bytes()==b'fixed history'
        assert (source/'raw').read_bytes()==b'different original value'
    else:
        result=copy.copy(source,dest,evidence,workers=1,namespace_extension=extend)
        assert result['source_namespace_unchanged'] and result['files']==2
        assert (dest/'late').read_bytes()==b'newly published history'
    assert copied==['raw','late']
    assert retained==[]  # Both E digests were already read in this invocation.
    assert all(row.get('existing_E_payloads_changed',0)==0 for row in extensions)


def test_namespace_extension_failure_preserves_copy_and_a_later_process_rechecks_it(tmp_path,monkeypatch):
    source=tmp_path/'source';source.mkdir();(source/'raw').write_bytes(b'fixed')
    dest,evidence=tmp_path/'dest',tmp_path/'proof'
    original_copy=copy._copy
    def append_after_copy(row,*args,**kwargs):
        result=original_copy(row,*args,**kwargs)
        (source/'late').write_bytes(b'later')
        return result
    monkeypatch.setattr(copy,'_copy',append_after_copy)
    def denied():
        reconcile.append_new_members(source,dest,evidence)
        raise BlockingIOError('extra growth not admitted')
    with pytest.raises(BlockingIOError,match='not admitted'):
        copy.copy(source,dest,evidence,workers=1,namespace_extension=denied)
    assert (source/'raw').read_bytes()==(dest/'raw').read_bytes()==b'fixed'
    # A new invocation cannot inherit the old in-memory readback trust.
    (dest/'raw').write_bytes(b'corrupt')
    monkeypatch.setattr(copy,'_copy',original_copy)
    with pytest.raises(ValueError,match='hash|SHA|digest|verified'):
        copy.copy(source,dest,evidence,workers=1)


def test_continuous_appends_have_a_bounded_retry_and_no_false_checkpoint(tmp_path,monkeypatch):
    source=tmp_path/'source';source.mkdir();(source/'raw').write_bytes(b'fixed')
    dest,evidence=tmp_path/'dest',tmp_path/'proof'
    original_copy=copy._copy;extensions=[]
    def append_after_copy(row,*args,**kwargs):
        result=original_copy(row,*args,**kwargs)
        (source/(row[0]+'-next')).write_bytes(b'next')
        return result
    def extend():
        result=reconcile.append_new_members(source,dest,evidence);extensions.append(result)
        return result['state']=='appended'
    monkeypatch.setattr(copy,'_copy',append_after_copy)
    with pytest.raises(copy.SourceNamespaceChanged):
        copy.copy(source,dest,evidence,workers=1,namespace_extension=extend)
    assert len(extensions)==3
    assert not (evidence/'copy-result.json').exists()
    assert (source/'raw').read_bytes()==(dest/'raw').read_bytes()==b'fixed'


@pytest.mark.parametrize('interrupted',[False,True])
def test_enrolled_C_device_only_remount_retains_hashes_and_recovers_intent(tmp_path,monkeypatch,interrupted):
    from stockagent.data_sync import workspace_source_handoff as handoff
    source=tmp_path/'source';source.mkdir();(source/'raw').write_bytes(b'original source values')
    dest,evidence=tmp_path/'E/dest',tmp_path/'E/evidence'
    copy.copy(source,dest,evidence,workers=1)
    (evidence/'copy-result.json').unlink()
    intent=evidence/'intent.json';original=json.loads(intent.read_text())
    current=original['source_root_signature'][0];old=current+100
    original['source_root_signature'][0]=old;intent.write_text(json.dumps(original))
    with sqlite3.connect(evidence/'files.sqlite') as db:
        db.execute("UPDATE files SET sig=json_set(sig,'$[0]',?)",(old,))
        preserved=db.execute('SELECT path,sha,bytes,state FROM files ORDER BY path').fetchall()
    monkeypatch.setattr(handoff,'_canonical_c_source',lambda path,device:path==source and device==current)
    real_receipt=reconcile._receipt;raised=[]
    def fail_after_commit(path,value):
        if interrupted and path==intent and not raised:
            raised.append(True);raise OSError('interrupted after device transaction')
        real_receipt(path,value)
    monkeypatch.setattr(reconcile,'_receipt',fail_after_commit)
    if interrupted:
        with pytest.raises(OSError,match='after device transaction'):
            reconcile.append_new_members(source,dest,evidence)
    reconcile.append_new_members(source,dest,evidence)
    with sqlite3.connect(evidence/'files.sqlite') as db:
        assert db.execute('SELECT path,sha,bytes,state FROM files ORDER BY path').fetchall()==preserved
        record=json.loads(db.execute('SELECT record FROM sdk_namespace_appends ORDER BY rowid DESC LIMIT 1').fetchone()[0])
    assert record['old_intent']==original
    assert record['old_device']==old and record['new_device']==current
    assert record['full_namespace_and_SHA_verification_still_required']
    assert copy.copy(source,dest,evidence,workers=1)['state']=='exact_destination_readback_verified'
    assert (source/'raw').read_bytes()==(dest/'raw').read_bytes()==b'original source values'


@pytest.mark.parametrize('enrolled,changed_inode',[(False,False),(True,True)])
def test_device_rebind_rejects_unenrolled_source_and_other_identity_changes(tmp_path,monkeypatch,enrolled,changed_inode):
    from stockagent.data_sync import workspace_source_handoff as handoff
    source=tmp_path/'source';source.mkdir();(source/'raw').write_bytes(b'raw')
    dest,evidence=tmp_path/'dest',tmp_path/'evidence';db=copy.index(source,dest,evidence);db.close()
    intent=evidence/'intent.json';value=json.loads(intent.read_text())
    value['source_root_signature'][0]+=100
    if changed_inode:value['source_root_signature'][1]+=1
    intent.write_text(json.dumps(value));before=intent.read_bytes()
    monkeypatch.setattr(handoff,'_canonical_c_source',lambda path,device:enrolled)
    with pytest.raises(ValueError,match='source root identity changed'):
        reconcile.append_new_members(source,dest,evidence)
    assert intent.read_bytes()==before and (source/'raw').read_bytes()==b'raw'


@pytest.mark.parametrize('crash',['none','exchange','index'])
def test_changed_file_delta_retains_old_values_and_resumes_exact_verification(tmp_path,monkeypatch,crash):
    source=tmp_path/'source';source.mkdir()
    (source/'conference.feather').write_bytes(b'previous financial values')
    (source/'unchanged').write_bytes(b'unchanged values')
    destination,evidence,journal=tmp_path/'E/current',tmp_path/'E/proof',tmp_path/'E/delta'
    copy.copy(source,destination,evidence,workers=2)
    (evidence/'copy-result.json').unlink()
    changed=source/'new';changed.write_bytes(b'new financial values');changed.replace(source/'conference.feather')
    changes={'conference.feather':copy.signature(source/'conference.feather')}
    original_exchange=reconcile.exchange_names;original_replace=reconcile.os.replace;raised=[]
    def exchange(first,second):
        original_exchange(first,second)
        if crash=='exchange' and not raised:
            raised.append(True);raise OSError('simulated exchange interruption')
    def replace(first,second):
        original_replace(first,second)
        if crash=='index' and Path(second)==evidence/'files.sqlite' and not raised:
            raised.append(True);raise OSError('simulated index interruption')
    monkeypatch.setattr(reconcile,'exchange_names',exchange)
    monkeypatch.setattr(reconcile.os,'replace',replace)
    if crash!='none':
        with pytest.raises(OSError,match='simulated'):
            reconcile.reconcile_files(source,destination,evidence,changes,journal)
    result=reconcile.reconcile_files(source,destination,evidence,changes,journal)
    assert result['state']=='complete' and result['source_files_deleted']==0
    assert (journal/'payload/conference.feather').read_bytes()==b'previous financial values'
    assert (destination/'conference.feather').read_bytes()==b'new financial values'
    assert (source/'conference.feather').read_bytes()==b'new financial values'
    assert copy.copy(source,destination,evidence,workers=2)['state']=='exact_destination_readback_verified'


def _fixture(tmp_path):
    source = tmp_path/'source'; api = source/'api_trial_v1'; api.mkdir(parents=True)
    (source/'unchanged').write_bytes(b'financial source kept exactly')
    with sqlite3.connect(api/'queue.sqlite3') as db:
        db.execute('CREATE TABLE tasks(id INTEGER PRIMARY KEY)')
        db.execute('INSERT INTO tasks VALUES (1)')
    (api/'worker_status.json').write_text('{"state":"old"}')
    destination, evidence, journal = tmp_path/'dest', tmp_path/'proof', tmp_path/'reconciliation'
    copy.copy(source, destination, evidence, workers=2)
    # Simulate a completed file pass before the full namespace proof commits.
    (evidence/'copy-result.json').unlink()
    with sqlite3.connect(api/'queue.sqlite3') as db:
        db.execute('INSERT INTO tasks VALUES (2)')
    replacement = api/'status-new'
    replacement.write_text('{"state":"new"}')
    replacement.replace(api/'worker_status.json')
    return source, destination, evidence, journal


def _tasks(path):
    with sqlite3.connect(path.as_uri()+'?mode=ro', uri=True) as db:
        return [row[0] for row in db.execute('SELECT id FROM tasks ORDER BY id')]


def test_reconcile_preserves_both_old_evidence_and_new_native_queue(tmp_path):
    source, dest, evidence, journal = _fixture(tmp_path)
    result = reconcile.reconcile_subtree(source, dest, evidence, 'api_trial_v1', journal, workers=2)
    assert result['state'] == 'complete' and result['source_files_deleted'] == 0
    assert result['full_relocation_still_requires_verification'] is True
    assert _tasks(source/'api_trial_v1/queue.sqlite3') == [1, 2]
    assert _tasks(dest/'api_trial_v1/queue.sqlite3') == [1, 2]
    assert _tasks(journal/'staged-payload/queue.sqlite3') == [1]
    assert (journal/'index-before.sqlite').is_file()
    assert json.loads((evidence/'intent.json').read_text())['source_reconciliations'][0]['subtree'] == 'api_trial_v1'
    receipt = copy.copy(source, dest, evidence, workers=2)
    assert receipt['source_namespace_unchanged'] and receipt['source_files_deleted'] == 0
    assert (dest/'unchanged').read_bytes() == b'financial source kept exactly'


def test_interrupted_atomic_exchange_can_resume_without_losing_either_generation(tmp_path, monkeypatch):
    source, dest, evidence, journal = _fixture(tmp_path)
    exchange = reconcile.exchange_names
    def interrupt_after_exchange(left, right):
        exchange(left, right)
        raise RuntimeError('simulated interruption after atomic exchange')
    monkeypatch.setattr(reconcile, 'exchange_names', interrupt_after_exchange)
    with pytest.raises(RuntimeError, match='simulated interruption'):
        reconcile.reconcile_subtree(source, dest, evidence, 'api_trial_v1', journal, workers=2)
    assert _tasks(source/'api_trial_v1/queue.sqlite3') == [1, 2]
    assert _tasks(dest/'api_trial_v1/queue.sqlite3') == [1, 2]
    assert _tasks(journal/'staged-payload/queue.sqlite3') == [1]
    monkeypatch.setattr(reconcile, 'exchange_names', exchange)
    assert reconcile.reconcile_subtree(source, dest, evidence, 'api_trial_v1', journal, workers=2)['state'] == 'complete'
    assert copy.copy(source, dest, evidence, workers=2)['state'] == 'exact_destination_readback_verified'


def test_reconcile_never_accepts_changes_elsewhere_in_source(tmp_path):
    source, dest, evidence, journal = _fixture(tmp_path)
    (source/'unchanged').write_bytes(b'unknown change outside the authorized scope')
    result = reconcile.reconcile_subtree(source, dest, evidence, 'api_trial_v1', journal, workers=2)
    assert result['full_relocation_still_requires_verification']
    with pytest.raises(ValueError, match='source namespace changed'):
        copy.copy(source, dest, evidence, workers=2)
    assert (source/'unchanged').read_bytes() == b'unknown change outside the authorized scope'


def test_completed_reconciliation_rejects_later_source_generation(tmp_path):
    source, dest, evidence, journal = _fixture(tmp_path)
    reconcile.reconcile_subtree(source, dest, evidence, 'api_trial_v1', journal, workers=2)
    (source/'api_trial_v1/new-source-file').write_bytes(b'later update')
    with pytest.raises(ValueError, match='no longer describes'):
        reconcile.reconcile_subtree(source, dest, evidence, 'api_trial_v1', journal, workers=2)
