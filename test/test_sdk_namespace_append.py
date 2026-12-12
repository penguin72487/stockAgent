"""An unfinished SDK capture may add real names, never replace old values."""
import json
import sqlite3

import pytest

from stockagent.data_sync import workspace_relocation as relocation
from stockagent.data_sync import workspace_relocation_reconcile as reconcile


def unfinished(tmp_path):
    source=tmp_path/'C';(source/'kbars/2330').mkdir(parents=True)
    (source/'kbars/2330/old').write_bytes(b'old original')
    (source/'kbars/2330/pending').write_bytes(b'pending original')
    destination=tmp_path/'E/payload';destination.parent.mkdir()
    evidence=tmp_path/'E/index'
    db=relocation.index(source,destination,evidence)
    name='kbars/2330/old'
    sig,size=db.execute('SELECT sig,bytes FROM files WHERE path=?',(name,)).fetchone()
    _,sha,_=relocation._copy((name,sig,size),source,destination,native_read=False)
    db.execute("UPDATE files SET sha=?,state='verified' WHERE path=?",(sha,name));db.commit();db.close()
    return source,destination,evidence


def test_new_nested_names_preserve_old_copy_proofs_and_complete_full_verification(tmp_path):
    source,destination,evidence=unfinished(tmp_path)
    original=(destination/'kbars/2330/old').read_bytes()
    with sqlite3.connect(evidence/'files.sqlite') as db:
        before=db.execute("SELECT * FROM files WHERE path='kbars/2330/old'").fetchone()
    (source/'kbars/2330/new').write_bytes(b'new source value')
    (source/'kbars/2330/new-directory').mkdir()
    (source/'kbars/2330/new-directory/value').write_bytes(b'new subtree value')
    result=reconcile.append_new_members(source,destination,evidence)
    assert result['added_files']==2 and result['added_entries']==3
    assert result['source_files_deleted']==result['existing_E_payloads_changed']==0
    with sqlite3.connect(evidence/'files.sqlite') as db:
        assert db.execute("SELECT * FROM files WHERE path='kbars/2330/old'").fetchone()==before
    assert reconcile.append_new_members(source,destination,evidence)['state']=='unchanged'
    relocation.copy(source,destination,evidence,workers=2)
    assert (destination/'kbars/2330/old').read_bytes()==original
    assert (destination/'kbars/2330/new-directory/value').read_bytes()==b'new subtree value'


def test_committed_append_recovers_interrupted_intent_without_duplicate_rows(tmp_path,monkeypatch):
    source,destination,evidence=unfinished(tmp_path)
    (source/'kbars/2330/new').write_bytes(b'new value')
    original=reconcile._receipt;fail=[True]
    def interrupted(path,value):
        if path==evidence/'intent.json' and fail[0]:
            fail[0]=False
            raise OSError('power loss after SQLite commit')
        return original(path,value)
    monkeypatch.setattr(reconcile,'_receipt',interrupted)
    with pytest.raises(OSError,match='power loss'):
        reconcile.append_new_members(source,destination,evidence)
    assert (destination/'kbars/2330/old').read_bytes()==b'old original'
    reconcile.append_new_members(source,destination,evidence)
    with sqlite3.connect(evidence/'files.sqlite') as db:
        assert db.execute("SELECT count(*) FROM files WHERE path='kbars/2330/new'").fetchone()[0]==1
        assert db.execute('SELECT count(*) FROM sdk_namespace_appends').fetchone()[0]==1
    relocation.copy(source,destination,evidence,workers=2)
    assert (destination/'kbars/2330/new').read_bytes()==b'new value'


def test_removed_originals_are_not_reinterpreted_as_an_append(tmp_path):
    source,destination,evidence=unfinished(tmp_path)
    (source/'kbars/2330/old').unlink()
    with pytest.raises(ValueError,match='removed original'):
        reconcile.append_new_members(source,destination,evidence)
    assert (destination/'kbars/2330/old').read_bytes()==b'old original'


def test_changed_old_payload_is_still_rejected_by_full_original_verification(tmp_path):
    source,destination,evidence=unfinished(tmp_path)
    (source/'kbars/2330/old').write_bytes(b'new different bytes')
    (source/'kbars/2330/new').write_bytes(b'added')
    reconcile.append_new_members(source,destination,evidence)
    with pytest.raises(ValueError):
        relocation.copy(source,destination,evidence,workers=2)
    assert (destination/'kbars/2330/old').read_bytes()==b'old original'


def test_completed_copy_cannot_be_rebased(tmp_path):
    source,destination,evidence=unfinished(tmp_path)
    relocation.copy(source,destination,evidence,workers=2)
    (source/'kbars/2330/new').write_bytes(b'later value')
    with pytest.raises(ValueError,match='unsealed'):
        reconcile.append_new_members(source,destination,evidence)
