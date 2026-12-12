import hashlib
import json
import os
import sqlite3

import pytest

from stockagent.data_sync import research_hardlink_generation as repair
from stockagent.data_sync import handoff_index_archive as archive, handoff_source_repack as handoff
from stockagent.data_sync import workspace_relocation as relocation
from stockagent.data_sync.desync_snapshots import SnapshotError
from test_handoff_source_repack import fixture


def linked_capture(tmp_path,monkeypatch):
    source,_cold,stage,index,_old,kwargs=fixture(tmp_path,monkeypatch)
    member=source/'nested/a.parquet';second=source/'nested/link.parquet';os.link(member,second)
    outside=tmp_path/'outside';os.link(member,outside)
    with sqlite3.connect(index) as db:
        for name in ('nested/a.parquet','nested/link.parquet'):
            data=(source/name).read_bytes()
            db.execute('INSERT OR REPLACE INTO files VALUES(?,?,?,?,?,?)',
                (name,'file',json.dumps(relocation.signature(source/name)),hashlib.sha256(data).hexdigest(),len(data),'verified'))
        db.execute('UPDATE files SET sig=? WHERE path=?',(json.dumps(relocation.signature(source/'nested')),'nested'))
    outside.unlink()
    dataset=sorted(repair.DATASETS)[0]
    monkeypatch.setattr(repair,'enrolled',lambda name,idx,root=None:name==dataset and idx==index and root in (None,source))
    return source,stage,index,kwargs,dataset


@pytest.mark.parametrize('interrupted',[False,True])
def test_alias_loss_preserves_fixed_index_packs_and_retires_with_current_link_journal(tmp_path,monkeypatch,interrupted):
    source,stage,index,kwargs,dataset=linked_capture(tmp_path,monkeypatch)
    fixed=relocation.digest(index);cache=tmp_path/'proof.json'
    overrides=repair.capture(source,index,dataset,cache_path=cache)
    assert len(overrides)==2 and relocation.digest(index)==fixed
    second=repair.capture(source,index,dataset,cache_path=cache)
    proof=json.loads(cache.read_text());assert second==overrides and proof['full_SHA_reads']==0
    prepared=archive.prepare(source,stage,dataset,'a'*64,index,**kwargs,
        preserved_paths=['.download.lock'],source_overrides=overrides)
    assert prepared['source_generation_override_policy']==repair.CONTRACT
    old_unlink=type(source).unlink
    def crash(path,*args,**kw):
        result=old_unlink(path,*args,**kw)
        if path==source/'nested/a.parquet':raise OSError('interrupted alias unlink')
        return result
    if interrupted:
        monkeypatch.setattr(type(source),'unlink',crash)
        with pytest.raises(OSError,match='interrupted alias unlink'):
            handoff.retire(source,stage,dataset,'a'*64,index,**kwargs,process_check=lambda _:[],batch_size=1)
        monkeypatch.setattr(type(source),'unlink',old_unlink)
    result=handoff.retire(source,stage,dataset,'a'*64,index,**kwargs,process_check=lambda _:[],batch_size=1)
    assert result['files_removed']==3 and not (source/'nested/link.parquet').exists()
    assert relocation.digest(index)==fixed


def test_declining_links_never_masks_changed_original_bytes(tmp_path,monkeypatch):
    source,stage,index,kwargs,dataset=linked_capture(tmp_path,monkeypatch)
    member=source/'nested/a.parquet';info=member.stat();data=member.read_bytes()
    member.write_bytes(bytes([data[0]^1])+data[1:]);os.utime(member,ns=(info.st_atime_ns,info.st_mtime_ns))
    with pytest.raises(SnapshotError,match='different source bytes'):
        repair.capture(source,index,dataset)
    assert member.exists()


def test_alias_policy_does_not_admit_changed_mode_or_added_link(tmp_path,monkeypatch):
    source,stage,index,kwargs,dataset=linked_capture(tmp_path,monkeypatch)
    member=source/'nested/a.parquet';member.chmod(0o600)
    with pytest.raises(SnapshotError,match='beyond retired hardlink metadata'):
        repair.capture(source,index,dataset)
    assert member.exists()


def test_alias_scope_refuses_an_unenrolled_dataset(tmp_path):
    assert not repair.enrolled('unreviewed',tmp_path/'files.sqlite')
