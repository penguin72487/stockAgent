import sqlite3,os,hashlib,json,time,contextlib
from pathlib import Path
import pytest
from downloader import news_fulltext_queue as q
from downloader.news_fulltext_metrics import NewsMetrics

def seed(root,monkeypatch,n=6):
    queue=object.__new__(q.NewsQueue)
    queue.root=root
    queue.lifecycle=None
    queue.metrics=NewsMetrics()
    queue.db=sqlite3.connect(root/'queue.sqlite3')
    queue.db.executescript('CREATE TABLE accepted_batches(path TEXT PRIMARY KEY,receipt_path TEXT NOT NULL);'
      'CREATE INDEX accepted_batches_receipt_path ON accepted_batches(receipt_path,path);')
    r=root/'receipts';r.mkdir()
    for i in range(n):
        relative='receipts/%06d.json'%i
        target='p%d'%i
        queue.db.execute('INSERT INTO accepted_batches VALUES (?,?)',(target,relative))
        (root/relative).write_text(json.dumps({'parquet_path':target}))
    queue.db.commit()
    cache=root/'index.bin'
    def make(obj,d,obs):
        c=q._ReceiptGenerations(d,obj.db,cache,obs);c.clock+=5_000_000_000
        return c
    monkeypatch.setattr(q,'_native_receipt_cache',make)
    queue.recover_acceptance()
    assert queue.acceptance_receipt_io['generation_sealed']==n
    assert queue.acceptance_receipt_io['receipts_decoded']==n
    return queue,cache,r/'000000.json'

def test_hit_no_open_and_explicit_still_checks(tmp_path,monkeypatch):
    a,m,p=seed(tmp_path,monkeypatch,513)
    def blocked(f):raise AssertionError('full read')
    with contextlib.closing(a.db),monkeypatch.context()as x:
        x.setattr(q,'read_acceptance_receipt_input',blocked)
        a.recover_acceptance()
        assert a.acceptance_receipt_io['generation_hits']==513
        assert a.acceptance_receipt_io['receipts_decoded']==0
        with pytest.raises(AssertionError):a.recover_acceptance(receipt_paths=[p])
        with pytest.raises(AssertionError):a.recover_acceptance(read_ahead_workers=0)

@pytest.mark.parametrize('kind',['corrupt','partial','missing','link','symlink','db','duplicate','wrong','new','unknown','native'])
def test_reopen_on_miss(tmp_path,monkeypatch,kind):
    a,m,p=seed(tmp_path,monkeypatch)
    with contextlib.closing(a.db):
        if kind=='corrupt':m.write_bytes(b'X'+m.read_bytes()[1:])
        if kind=='partial':m.write_bytes(m.read_bytes()[:-1])
        if kind=='missing':m.unlink()
        if kind=='link':os.link(p,tmp_path/'other')
        if kind=='symlink':
            p.rename(tmp_path/'other');p.symlink_to(tmp_path/'other')
        if kind=='db':
            a.db.execute('delete from accepted_batches where path="p0"')
            with pytest.raises((KeyError,ValueError)):a.recover_acceptance()
            return
        if kind=='duplicate':
            a.db.execute('insert into accepted_batches values("p7","receipts/000000.json")')
        if kind=='wrong':
            a.db.execute('update accepted_batches set receipt_path="wrong" where path="p0"')
        if kind=='new':(p.parent/'new.json').write_text(p.read_text())
        if kind=='unknown':
            (p.parent/'new.json').write_text('bad')
            with pytest.raises(ValueError):a.recover_acceptance()
            return
        if kind=='native':
            monkeypatch.setattr(q,'_native_receipt_cache',lambda obj,d,obs:q._ReceiptGenerations(d,obj.db,m,obs))
        a.recover_acceptance()
        assert a.acceptance_receipt_io['receipts_decoded']>=1

@pytest.mark.parametrize('kind',['replace','rewrite','mtime','permission'])
def test_changed_input(tmp_path,monkeypatch,kind):
    a,m,p=seed(tmp_path,monkeypatch)
    with contextlib.closing(a.db):
        before=m.read_bytes();s=p.stat();time.sleep(.01)
        if kind=='replace':p.unlink()
        p.write_bytes(b'!'*s.st_size)
        if kind=='mtime':os.utime(p,ns=(s.st_atime_ns,s.st_mtime_ns))
        if kind=='permission':p.chmod(0o666)
        with pytest.raises(ValueError):a.recover_acceptance()
        assert m.read_bytes()==before
