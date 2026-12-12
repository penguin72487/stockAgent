import sqlite3

import pytest

from scripts.compact_monitor_proof_index import compact
from stockagent.live.incremental_proof_map import ProofMap,install


def test_private_index_repack_vacuum_and_complete_readback(tmp_path):
    path=tmp_path/'cache.sqlite3';c=sqlite3.connect(path);install(c)
    c.execute('CREATE TABLE preserved(id INTEGER PRIMARY KEY,value BLOB)')
    c.execute('INSERT INTO preserved VALUES(7,?)',(b'original source bytes',))
    data={f'/long/provider/partition/receipt-{n}':'a'*64 for n in range(5000)}
    proof=ProofMap(c,'finmind.receipts:test');proof.update(data);root=proof.root;c.commit();c.close()
    result=compact(path,kind='bar',owner_lock=tmp_path/'owner.lock',backup=tmp_path/'original.sqlite3',vacuum=True)
    assert result['canonical_values_equal'] and result['source_task_rows_written']==0
    assert result['after']['file_bytes']<result['before']['file_bytes']
    with sqlite3.connect(path) as c:
        assert c.execute('SELECT * FROM preserved').fetchall()==[(7,b'original source bytes')]
        assert ProofMap(c,'finmind.receipts:test',root=root,size=5000).get_many(data)==data


def test_maintenance_never_vacuums_authoritative_manifest(tmp_path):
    with pytest.raises(ValueError,match='authoritative'):
        compact(tmp_path/'source.sqlite3',kind='openbb',backup=tmp_path/'backup',vacuum=True)


def test_maintenance_respects_existing_owner_lock(tmp_path):
    import fcntl
    path=tmp_path/'cache.sqlite3';sqlite3.connect(path).close();lock=tmp_path/'owner.lock'
    with lock.open('a+b') as held:
        fcntl.flock(held.fileno(),fcntl.LOCK_EX)
        with pytest.raises(BlockingIOError):
            compact(path,kind='bar',owner_lock=lock,backup=tmp_path/'backup')
    assert not (tmp_path/'backup').exists()


def test_manifest_repack_backs_up_only_changed_nodes_and_preserves_tasks(tmp_path):
    path=tmp_path/'manifest.sqlite3';c=sqlite3.connect(path);install(c)
    c.execute('CREATE TABLE tasks(id INTEGER PRIMARY KEY,body BLOB)')
    c.execute('INSERT INTO tasks VALUES(1,?)',(b'untouched task ledger',))
    proof=ProofMap(c,'openbb.segment.paths');data={str(n):'b'*64 for n in range(1000)}
    proof.update(data);root=proof.root;c.commit();c.close()
    result=compact(path,kind='openbb',owner_lock=tmp_path/'owner.lock',backup=tmp_path/'backup.sqlite3',vacuum=False)
    assert result['canonical_values_equal'] and result['source_task_rows_written']==0
    with sqlite3.connect(path) as c:
        assert c.execute('SELECT * FROM tasks').fetchall()==[(1,b'untouched task ledger')]
        assert ProofMap(c,'openbb.segment.paths',root=root,size=1000).get_many(data)==data
    with sqlite3.connect(tmp_path/'backup.sqlite3') as c:
        assert not c.execute("SELECT 1 FROM sqlite_schema WHERE name='tasks'").fetchall()
        assert ProofMap(c,'openbb.segment.paths',root=root,size=1000).get_many(data)==data
