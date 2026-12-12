import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from contextlib import contextmanager

import pytest

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import shioaji_sdk_migration as sdk, archived_working_sets as working
from stockagent.data_sync import workspace_relocation as copy, workspace_relocation_reconcile as reconcile
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.workspace_source_handoff import _lock_supplemental_file


@contextmanager
def native_owner(source):
    with _lock_supplemental_file(source/'.download.lock'),sdk.history_boundary():
        yield


@pytest.mark.parametrize('busy',['login','minute'])
def test_history_fence_waits_for_the_original_batch_and_never_replaces_its_lock(tmp_path,monkeypatch,busy):
    path=tmp_path/'login.lock';path.write_bytes(b'');before=path.stat().st_ino
    monkeypatch.setattr(sdk,'LOGIN',path)
    minute=tmp_path/'minute.lock';minute.write_bytes(b'');monkeypatch.setattr(sdk,'MINUTE',minute)
    with (path if busy=='login' else minute).open('r+b') as original:
        fcntl.flock(original,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError,match='batch is active'):
            with sdk.history_boundary():pytest.fail('a running batch was displaced')
    with sdk.history_boundary():
        sdk.require_boundary()
        with path.open('r+b') as contender:
            with pytest.raises(BlockingIOError):fcntl.flock(contender,fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert path.stat().st_ino==before
    with pytest.raises(SnapshotError,match='boundary'):sdk.require_boundary()


@pytest.mark.parametrize('name,valid',[
    ('ticks/TAIFEX/EXFR1/2022-01-03.parquet',True),
    ('kbars/TSE/2330/1m/2026-11-15.holiday',True),
    ('/ticks/TAIFEX/X/2022-01-03.parquet',False),
    ('ticks/../private/2022-01-03.parquet',False),
    ('private/TAIFEX/X/2022-01-03.parquet',False),
    ('ticks/TAIFEX/X/credentials.json',False)])
def test_changed_member_scope_is_native_data_only(name,valid):
    assert sdk.cache_member(name)==valid


def fixture(tmp_path,monkeypatch):
    source=tmp_path/'C';path=source/'ticks/TAIFEX/X/2022-01-03.parquet'
    path.parent.mkdir(parents=True);path.write_bytes(b'old source empty result')
    workspace=tmp_path/'E';queue=workspace/'migration/offline-replay-pairs-v1'/sdk.DATASET
    queue.mkdir(parents=True);target=queue/'empty-destination';evidence=queue/'source-index'
    copy.copy(source,target,evidence,workers=1);(evidence/'copy-result.json').unlink()
    # Exercise the actual append journal as well as file-generation repair.
    (source/'ticks/TAIFEX/X/new.parquet').write_bytes(b'newly appended data')
    reconcile.append_new_members(source,target,evidence)
    copy.copy(source,target,evidence,workers=1);(evidence/'copy-result.json').unlink()
    atomic_write_json(queue/'status.json',{'contract':'stockagent.offline_replay_pair_migration.v1',
        'dataset':sdk.DATASET,'source':str(source),'state':'indexing'},durable=True)
    login=tmp_path/'login.lock';login.write_bytes(b'');monkeypatch.setattr(sdk,'LOGIN',login)
    minute=tmp_path/'minute.lock';minute.write_bytes(b'');monkeypatch.setattr(sdk,'MINUTE',minute)
    monkeypatch.setattr(working,'ensure_source_view',lambda _name:source)
    monkeypatch.setattr(working.volume,'configuration',lambda:{'mount_point':str(workspace),'minimum_free_bytes':0})
    monkeypatch.setattr(working.volume,'admit',lambda *_a,**_kw:None)
    monkeypatch.setattr(working.volume,'check',lambda:None)
    return source,path,queue,target,evidence


@pytest.mark.parametrize('crash',[None,'exchange','index'])
def test_repaired_tick_cache_retains_old_bytes_and_composes_with_append_journal(tmp_path,monkeypatch,crash):
    source,path,queue,target,evidence=fixture(tmp_path,monkeypatch)
    replacement=source/'replacement';replacement.write_bytes(b'new positive source ticks')
    os.replace(replacement,path)
    events=[]
    exchange=reconcile.exchange_names;replace=reconcile.os.replace;raised=[]
    def exchange_once(first,second):
        exchange(first,second)
        if crash=='exchange' and not raised:
            raised.append(True);raise OSError('interrupted SDK exchange')
    def replace_once(first,second):
        replace(first,second)
        if crash=='index' and Path(second)==evidence/'files.sqlite' and not raised:
            raised.append(True);raise OSError('interrupted SDK index')
    monkeypatch.setattr(reconcile,'exchange_names',exchange_once)
    monkeypatch.setattr(reconcile.os,'replace',replace_once)
    if crash:
        with native_owner(source),pytest.raises(OSError,match='interrupted SDK'):
            sdk.repair(evidence,target,guard=lambda:None,progress=events.append)
    with native_owner(source):
        plans=sdk.repair(evidence,target,guard=lambda:None,progress=events.append)
    assert len(plans)==1 and plans[0]['state']=='complete'
    retained=Path(plans[0]['retained_previous_payload'])/'ticks/TAIFEX/X/2022-01-03.parquet'
    assert retained.read_bytes()==b'old source empty result'
    assert path.read_bytes()==(target/'ticks/TAIFEX/X/2022-01-03.parquet').read_bytes()==b'new positive source ticks'
    assert (Path(plans[0]['retained_previous_payload']).parent/'index-before.sqlite').is_file()
    assert reconcile.append_new_members(source,target,evidence)['state']=='unchanged'
    assert copy.copy(source,target,evidence,workers=1)['all_source_sha256_and_destination_readback_verified']
    assert events[-1]['inventory_items_completed']==events[-1]['inventory_items_total']


def test_nested_delta_rejects_a_corrupt_original_E_beforeimage(tmp_path,monkeypatch):
    source,path,queue,target,evidence=fixture(tmp_path,monkeypatch)
    (target/'ticks/TAIFEX/X/2022-01-03.parquet').write_bytes(b'unknown corrupted E')
    path.write_bytes(b'new actual source')
    with native_owner(source),pytest.raises(ValueError,match='original captured SHA'):
        sdk.repair(evidence,target,guard=lambda:None,progress=None)
    assert path.read_bytes()==b'new actual source'
    assert (target/'ticks/TAIFEX/X/2022-01-03.parquet').read_bytes()==b'unknown corrupted E'


@pytest.mark.parametrize('busy',[False,True])
def test_unsealed_WAL_checkpoint_preserves_committed_rows_and_waits_for_readers(tmp_path,monkeypatch,busy):
    source,path,queue,target,evidence=fixture(tmp_path,monkeypatch)
    index=evidence/'files.sqlite';writer=sqlite3.connect(index);reader=sqlite3.connect(index)
    try:
        writer.execute('PRAGMA journal_mode=WAL');writer.execute('PRAGMA wal_autocheckpoint=0')
        if busy:
            reader.execute('BEGIN');reader.execute('SELECT path FROM files LIMIT 1').fetchone()
        writer.execute('CREATE TABLE checkpoint_test(value TEXT)')
        writer.execute('INSERT INTO checkpoint_test VALUES(?)',('committed WAL value',));writer.commit()
        wal=evidence/'files.sqlite-wal';assert wal.stat().st_size>0
        before=path.read_bytes()
        with native_owner(source):
            if busy:
                with pytest.raises(BlockingIOError,match='SQLite reader'):sdk.checkpoint_index(evidence)
                assert wal.stat().st_size>0 and path.read_bytes()==before
                reader.rollback()
            result=sdk.checkpoint_index(evidence)
        assert result['state']=='committed_WAL_folded' and result['WAL_removed_by_application'] is False
        assert not wal.exists() or wal.stat().st_size==0
        assert writer.execute('SELECT value FROM checkpoint_test').fetchone()[0]=='committed WAL value'
        assert path.read_bytes()==before and (target/'ticks/TAIFEX/X/2022-01-03.parquet').is_file()
    finally:
        reader.close();writer.close()


def test_unsealed_checkpoint_rejects_missing_source_owner_and_completed_E_proof(tmp_path,monkeypatch):
    source,path,queue,target,evidence=fixture(tmp_path,monkeypatch)
    with sdk.history_boundary(),pytest.raises(SnapshotError,match='source mutex'):
        sdk.checkpoint_index(evidence)
    copy.copy(source,target,evidence,workers=1)
    with native_owner(source),pytest.raises(SnapshotError,match='sealed SDK evidence'):
        sdk.checkpoint_index(evidence)


@pytest.mark.parametrize('tamper',[None,'root','proof','D_gate'])
def test_writer_placement_preserves_C_and_new_mutable_E_until_cold_acceptance(tmp_path,monkeypatch,tamper):
    source,path,queue,target,evidence=fixture(tmp_path,monkeypatch)
    copy.copy(source,target,evidence,workers=1)
    status=json.loads((queue/'status.json').read_bytes())
    status['verified_E_seed']={'target':str(target),'root_inode':target.stat().st_ino,
        'copy_result_sha256':copy.digest(evidence/'copy-result.json',no_follow=True),
        'source_index_sha256':copy.digest(evidence/'files.sqlite',no_follow=True)}
    atomic_write_json(queue/'status.json',status,durable=True)
    state=queue/'reader-state';state.mkdir()
    monkeypatch.setattr(working,'_state_root',lambda _name:state)
    installed=[]
    monkeypatch.setattr(working,'_install_readers',lambda name,dest:installed.append((name,dest)) or {})
    monkeypatch.setattr(working,'_handoff_namespace_path',lambda *_a:[{'state':'handed_off'}])
    monkeypatch.setattr(working.provider_workspace,'exact_mount',lambda *_a:True)
    with sdk.history_boundary():result=sdk.place_writer(queue,status,guard=lambda:None)
    assert installed==[(sdk.DATASET,target)] and result['cold_acceptance'] is False
    assert result['C_source_files_deleted']==0 and path.read_bytes()==b'old source empty result'
    (target/'new-live-cache').write_bytes(b'uncommitted E writes')
    if tamper is None:
        from stockagent.data_sync import offline_replay_pairs
        (target/'ticks/TAIFEX/X/2022-01-03.parquet').write_bytes(b'new mutable SDK values')
        offline_replay_pairs.hash_index(source,target,evidence)
        assert copy.digest(evidence/'files.sqlite',no_follow=True)==status['verified_E_seed']['source_index_sha256']
        assert sdk.require_writer()['cold_acceptance'] is False
    assert working.prepare_reader(sdk.DATASET)['target']==str(target)
    if tamper=='root':
        target.rename(queue/'retained-target');target.mkdir()
    elif tamper=='proof':
        (evidence/'copy-result.json').write_bytes(b'not the accepted proof')
    elif tamper=='D_gate':
        from stockagent.data_sync import offline_candidate
        atomic_write_json(state/'reader.json',{'wrong':'binding'},durable=True)
        monkeypatch.setattr(offline_candidate,'require_reader',lambda *_a:(_ for _ in ()).throw(SnapshotError('D gate failed')))
    if tamper:
        with pytest.raises(SnapshotError):working.prepare_reader(sdk.DATASET)
    else:
        assert working.prepare_reader(sdk.DATASET)['cold_acceptance'] is False
    assert path.read_bytes()==b'old source empty result'
