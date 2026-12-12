import json
import os
import sqlite3

import pytest

from stockagent.live.source_event_index import SourceObserver,SourceFrame,SourceRule,SourceProofUnavailable


def enroll(tmp_path,*,count=40):
    source=tmp_path/'input';source.mkdir()
    for n in range(count):(source/f'{n:03}.parquet').write_bytes(b'original')
    database=tmp_path/'source.sqlite3'
    rule=SourceRule('fixture',str(source/'*.parquet'),'pattern')
    with SourceObserver(database,[rule]) as observer:
        before=observer.head.copy()
    return source,database,rule,before


def test_recovery_revalidates_members_without_rewriting_unchanged_source_rows(tmp_path):
    source,database,rule,before=enroll(tmp_path)
    with SourceObserver(database,[rule],reconcile=True) as recovered:
        assert recovered.enrollment_cost['source_index_reused'] is True
        assert recovered.enrollment_cost['source_rows_written']==0
        assert recovered.enrollment_cost['source_rows_deleted']==0
        assert recovered.enrollment_cost['source_rows_revalidated']==40
        assert recovered.head['epoch']!=before['epoch']
        assert recovered.head['owners']==before['owners']
        recovered.barrier()
        with SourceFrame(database,epoch=recovered.epoch) as frame:
            assert set(frame.selected['fixture'])==set(source.glob('*.parquet'))
            for path in frame.selected['fixture']:
                info=path.stat()
                assert frame.identity(path)==[info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns]


def test_recovery_finds_offline_changes_and_repairs_derived_inode_index(tmp_path):
    source,database,rule,before=enroll(tmp_path)
    path=source/'000.parquet';old=path.stat();path.write_bytes(b'changed!')
    os.utime(path,ns=(old.st_atime_ns,old.st_mtime_ns))
    (source/'001.parquet').unlink();(source/'new.parquet').write_bytes(b'new')
    with sqlite3.connect(database) as c:c.execute('UPDATE source_inodes SET ino=0')
    with SourceObserver(database,[rule],reconcile=True) as recovered:
        assert recovered.enrollment_cost['source_index_reused'] is True
        assert recovered.enrollment_cost['source_rows_written']==2
        assert recovered.enrollment_cost['source_rows_deleted']==1
        assert recovered.head['owners']!=before['owners']
        recovered.barrier()
        with SourceFrame(database,epoch=recovered.epoch) as frame:
            assert set(frame.selected['fixture'])==set(source.glob('*.parquet'))
        for path,dev,ino in recovered.connection.execute('SELECT path,dev,ino FROM source_inodes'):
            info=os.stat(path);assert (dev,ino)==(info.st_dev,info.st_ino)


def test_changed_rule_uses_explicit_fresh_enrollment(tmp_path):
    source,database,rule,before=enroll(tmp_path)
    selected=SourceRule('fixture',str(source/'000.parquet'),'exact')
    with SourceObserver(database,[selected],reconcile=True) as recovered:
        assert recovered.enrollment_cost['source_index_reused'] is False
        with SourceFrame(database,epoch=recovered.epoch) as frame:
            assert list(frame.selected['fixture'])==[source/'000.parquet']


def test_recovery_never_promotes_corrupt_prior_source_rows(tmp_path):
    source,database,rule,before=enroll(tmp_path)
    with sqlite3.connect(database) as c:
        c.execute('UPDATE source_files SET body=? WHERE path=?',(b'corrupt',str(source/'000.parquet')))
    with pytest.raises(SourceProofUnavailable,match='corrupt'):
        SourceObserver(database,[rule],reconcile=True)
    with sqlite3.connect(database) as c:
        assert json.loads(c.execute('SELECT body FROM source_head').fetchone()[0])['valid'] is False
    assert (source/'000.parquet').read_bytes()==b'original'


def test_recovery_detects_missing_cache_row_even_if_source_was_removed(tmp_path):
    source,database,rule,before=enroll(tmp_path)
    path=source/'000.parquet';path.unlink()
    with sqlite3.connect(database) as c:
        c.execute('DELETE FROM source_files WHERE path=?',(str(path),))
    with pytest.raises(SourceProofUnavailable,match='coverage corrupt'):
        SourceObserver(database,[rule],reconcile=True)


def test_changed_implementation_requires_new_complete_enrollment(tmp_path):
    from stockagent.live.source_event_index import _encode,_sha
    source,database,rule,before=enroll(tmp_path)
    with sqlite3.connect(database) as c:
        head=json.loads(c.execute('SELECT body FROM source_head').fetchone()[0])
        head['implementation']='0'*64;body=_encode(head)
        c.execute('UPDATE source_head SET body=?,sha256=?',(body,_sha(body)))
    with SourceObserver(database,[rule],reconcile=True) as recovered:
        assert recovered.enrollment_cost['source_index_reused'] is False
        assert recovered.enrollment_cost['source_rows_written']==40


def test_qualification_only_predecessor_keeps_current_reader_and_reuses_revalidated_rows(tmp_path):
    from stockagent.live.source_event_index import IMPLEMENTATION, QUALIFICATION_PREDECESSOR, _encode, _sha

    source=tmp_path/'input';source.mkdir()
    path=source/'source.parquet';path.write_bytes(b'original')
    database=tmp_path/'source.sqlite3'
    rule=SourceRule('fixture',str(path),'exact')
    with SourceObserver(database,[rule]) as old:
        old.barrier()
        for implementation in ('0'*64,QUALIFICATION_PREDECESSOR):
            body=_encode({**old.head,'implementation':implementation})
            with old.connection as db:
                db.execute('UPDATE source_head SET body=?,sha256=?',(body,_sha(body)))
            if implementation==QUALIFICATION_PREDECESSOR:
                with SourceFrame(database,epoch=old.epoch) as reader:
                    assert reader.selected['fixture']==[path]
            else:
                with pytest.raises(SourceProofUnavailable,match='source epoch is not valid'):
                    SourceFrame(database,epoch=old.epoch)
        old.head['implementation']=QUALIFICATION_PREDECESSOR
    path.write_bytes(b'changed during observer outage')
    with SourceObserver(database,[rule],reconcile=True) as new:
        assert new.head['implementation']==IMPLEMENTATION
        assert new.enrollment_cost['source_index_reused'] is True
        assert new.enrollment_cost['source_rows_written']==1
        new.barrier()
        with SourceFrame(database,epoch=new.epoch) as reader:
            assert reader.identity(path)[2]==path.stat().st_size


def test_recovery_preserves_previous_index_if_reconciliation_is_interrupted(tmp_path,monkeypatch):
    source,database,rule,before=enroll(tmp_path)
    original=SourceObserver._apply
    def interrupted(self,paths,**kwargs):
        original(self,paths,**kwargs)
        raise OSError('interrupted recovery')
    with monkeypatch.context() as patch:
        patch.setattr(SourceObserver,'_apply',interrupted)
        with pytest.raises(OSError,match='interrupted recovery'):
            SourceObserver(database,[rule],reconcile=True)
    with SourceObserver(database,[rule],reconcile=True) as recovered:
        assert recovered.head['owners']==before['owners']
        assert recovered.enrollment_cost['source_rows_written']==0
