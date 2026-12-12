import sqlite3

import pytest

from downloader.finmind_monitor_contributions import install_journal,QueueContributions,QueueProofUnavailable


def source(path):
    c=sqlite3.connect(path);c.execute('PRAGMA journal_mode=WAL')
    c.execute('CREATE TABLE tasks(dataset TEXT NOT NULL,data_id TEXT NOT NULL,partition TEXT NOT NULL,'
        'state TEXT NOT NULL,rows INTEGER NOT NULL,first_data_date TEXT,last_data_date TEXT,receipt_path TEXT,'
        'PRIMARY KEY(dataset,data_id,partition))')
    install_journal(c);c.commit();return c


def insert(c,identity='a',*,first='2026-01-01',last='2026-01-02',rows=2,receipt='receipts/a.json',dataset='D'):
    c.execute('INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?)',(dataset,identity,'p','complete',rows,first,last,receipt));c.commit()


def oracle(c):
    return {r[0]:dict(zip(('count','distinct_starts','earliest_date','latest_date','partitions','multi_day_partitions'),r[1:]))
        for r in c.execute("SELECT dataset,SUM(rows),COUNT(DISTINCT first_data_date),MIN(first_data_date),MAX(last_data_date),COUNT(*),"
            "SUM(CASE WHEN first_data_date IS NULL OR last_data_date IS NULL OR first_data_date!=last_data_date THEN 1 ELSE 0 END) "
            "FROM tasks WHERE dataset IN ('D','E') AND state='complete' AND rows>0 GROUP BY dataset")}


def test_bulk_row_count_change_does_not_traverse_unchanged_receipt_proofs(tmp_path,monkeypatch):
    from stockagent.live.incremental_proof_map import ProofMap
    queue=tmp_path/'queue.sqlite3';c=source(queue);private=sqlite3.connect(':memory:')
    c.executemany('INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?)',[
        ('D',str(n),'p','complete',2,'2026-01-01','2026-01-02',f'receipts/{n}.json') for n in range(1200)])
    c.commit();first=QueueContributions(private,'sponsor',queue,allowed={'D'},daily={'D'},root=tmp_path)
    first.update();private.commit()
    old_wanted,old_declared=first.head['wanted'],first.head['declared']
    original=ProofMap.get_many
    def observed(self,keys):
        if self.namespace.startswith(('finmind.receipts:','finmind.wanted:')) and keys:
            raise AssertionError('unchanged receipt references should not traverse proofs')
        return original(self,keys)
    monkeypatch.setattr(ProofMap,'get_many',observed)
    c.execute('UPDATE tasks SET rows=rows+7');c.commit()
    current=QueueContributions(private,'sponsor',queue,allowed={'D'},daily={'D'},root=tmp_path)
    assert current.update()==oracle(c)
    assert current.head['wanted']==old_wanted and current.head['declared']==old_declared
    assert current.changed_groups['D'][2]=={}


def test_bulk_bootstrap_matches_legacy_nodes_values_and_later_mutations(tmp_path,monkeypatch):
    from downloader import finmind_monitor_contributions as module
    queue=tmp_path/'queue.sqlite3';c=source(queue)
    c.executemany('INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?)',[
        ('D' if n%3 else 'E',str(n),'p','complete',n%17+1,None if n%11==0 else f'2026-01-{n%20+1:02}',
         f'2026-02-{n%20+1:02}',f'receipts/{n%1700}.json' if n%31 else '../invalid.json') for n in range(6000)])
    c.commit();legacy=sqlite3.connect(':memory:');current=sqlite3.connect(':memory:')
    def old_bootstrap(self,source,names):
        cursor=source.execute('SELECT '+','.join(module._FIELDS)+" FROM tasks WHERE state='complete' AND rows>0 AND dataset IN ("+','.join('?' for _ in names)+')',names)
        while batch:=cursor.fetchmany(2000):
            rows={};keys={}
            for row in batch:
                pk=list(row[:3]);key=module._sha(module._encode(pk));keys[key]=pk;rows[key]=row;self.metrics['source_rows_read']+=1
            self._apply(rows,keys,initial=True)
        self.tasks.seed_sorted(self.connection.execute('SELECT key,sha256 FROM fm_monitor_tasks WHERE provider=? ORDER BY key',(self.provider,)))
    bulk=QueueContributions._bootstrap
    monkeypatch.setattr(QueueContributions,'_bootstrap',old_bootstrap)
    before=legacy.total_changes
    old=QueueContributions(legacy,'sponsor',queue,allowed={'D','E'},daily={'D'},root=tmp_path);expected=old.update();legacy.commit()
    legacy_writes=legacy.total_changes-before
    monkeypatch.setattr(QueueContributions,'_bootstrap',bulk)
    before=current.total_changes
    new=QueueContributions(current,'sponsor',queue,allowed={'D','E'},daily={'D'},root=tmp_path);actual=new.update();current.commit()
    assert actual==expected==oracle(c) and new.head==old.head
    assert current.total_changes-before<legacy_writes
    tables=[r[0] for r in legacy.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
    for table in tables:
        assert sorted(legacy.execute('SELECT * FROM '+table).fetchall())==sorted(current.execute('SELECT * FROM '+table).fetchall()),table
    c.execute("UPDATE tasks SET rows=300,first_data_date=NULL,receipt_path='receipts/new.json' WHERE data_id='2'")
    c.execute("DELETE FROM tasks WHERE data_id='1'");c.commit()
    for private in (legacy,current):
        obj=QueueContributions(private,'sponsor',queue,allowed={'D','E'},daily={'D'},root=tmp_path)
        assert obj.update()==oracle(c);private.commit()


def test_source_wal_checkpoint_is_free_during_private_proof_build(tmp_path,monkeypatch):
    queue=tmp_path/'queue.sqlite3';writer=source(queue);insert(writer)
    private=sqlite3.connect(':memory:');obj=QueueContributions(private,'sponsor',queue,allowed={'D'},daily={'D'},root=tmp_path)
    original=obj.tasks.seed_sorted
    def seed(rows):
        # Source rows are already captured. A new source commit/checkpoint
        # must not wait for the independent local hash/index build.
        writer.execute("UPDATE tasks SET rows=9,last_data_date='2026-01-03'");writer.commit()
        assert writer.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]==0
        return original(rows)
    monkeypatch.setattr(obj.tasks,'seed_sorted',seed)
    first=obj.update();private.commit();assert first['D']['count']==2
    # The next delta consumes the concurrent source change exactly once.
    current=QueueContributions(private,'sponsor',queue,allowed={'D'},daily={'D'},root=tmp_path)
    assert current.update()['D']['count']==9 and current.metrics['source_rows_read']==1


def test_finmind_task_deltas_equal_full_sql_and_change_only_relevant_receipts(tmp_path):
    queue=tmp_path/'queue.sqlite3';c=source(queue);private=sqlite3.connect(':memory:')
    insert(c,'a');insert(c,'b',first='2026-01-02',last='2026-01-02',rows=3,receipt='receipts/b.json')
    for step in range(6):
        if step==1:insert(c,'c',rows=7,receipt='receipts/c.json')
        if step==2:c.execute("UPDATE tasks SET rows=8,receipt_path='receipts/new.json' WHERE data_id='a'");c.commit()
        if step==3:c.execute("DELETE FROM tasks WHERE data_id='b'");c.commit()
        if step==4:c.execute("UPDATE OR REPLACE tasks SET data_id='a',dataset='E',first_data_date=NULL WHERE data_id='c'");c.commit()
        if step==5:c.execute("UPDATE tasks SET state='pending' WHERE data_id='a'");c.commit()
        index=QueueContributions(private,'sponsor',queue,allowed={'D','E'},daily={'D','E'},root=tmp_path)
        value=index.update()
        assert value==oracle(c)
        if step:assert index.metrics['source_rows_read']<=2
        private.commit()


def test_finmind_noop_and_unrelated_index_change_do_not_reenroll(tmp_path):
    queue=tmp_path/'queue.sqlite3';c=source(queue);insert(c);private=sqlite3.connect(':memory:')
    index=QueueContributions(private,'sponsor',queue,allowed={'D'},daily={'D'},root=tmp_path);index.update();private.commit()
    c.execute('CREATE INDEX unrelated ON tasks(last_data_date)');c.commit()
    index=QueueContributions(private,'sponsor',queue,allowed={'D'},daily={'D'},root=tmp_path);assert index.update()==oracle(c)
    assert index.metrics['source_rows_read']==0


def test_finmind_journal_gap_and_hidden_hook_gap_reject_without_full_query(tmp_path):
    queue=tmp_path/'queue.sqlite3';c=source(queue);insert(c);private=sqlite3.connect(':memory:')
    index=QueueContributions(private,'sponsor',queue,allowed={'D'},daily={'D'},root=tmp_path);index.update();private.commit()
    insert(c,'b');c.execute('DELETE FROM finmind_monitor_events_v1');c.commit()
    index=QueueContributions(private,'sponsor',queue,allowed={'D'},daily={'D'},root=tmp_path)
    with pytest.raises(QueueProofUnavailable,match='journal'):index.update()
    assert index.metrics['source_rows_read']==0


def test_sqlite_sum_overflow_is_not_silently_widened(tmp_path):
    queue=tmp_path/'queue.sqlite3';c=source(queue);insert(c,'a',rows=2**62);insert(c,'b',rows=2**62)
    index=QueueContributions(sqlite3.connect(':memory:'),'sponsor',queue,allowed={'D'},daily={'D'},root=tmp_path)
    with pytest.raises(sqlite3.OperationalError,match='overflow'):index.update()


def test_repeated_queue_ack_keeps_peer_data_version_and_still_prunes_new_events(tmp_path):
    from downloader.finmind_monitor_contributions import acknowledge_queue,_source_state,CONSUMERS,EVENTS
    path=tmp_path/'queue.sqlite3';writer=source(path);insert(writer)
    expected=_source_state(writer)
    assert acknowledge_queue(path,expected)['pruned_events']==1
    peer=sqlite3.connect(path)
    version=peer.execute('PRAGMA data_version').fetchone()[0]
    for _ in range(3):
        assert acknowledge_queue(path,expected)==dict(state='acknowledged',cutoff=1,pruned_events=0)
        assert peer.execute('PRAGMA data_version').fetchone()[0]==version
    insert(writer,'b')
    next_state=_source_state(writer)
    assert acknowledge_queue(path,dict(next_state,token='invalid'))['state']=='retained'
    assert writer.execute(f'SELECT COUNT(*) FROM {EVENTS}').fetchone()[0]==1
    assert acknowledge_queue(path,next_state)['pruned_events']==1
    # A delayed earlier cursor must never overwrite the committed newer one.
    assert acknowledge_queue(path,expected)['state']=='retained'
    assert writer.execute(f'SELECT epoch,seq,token FROM {CONSUMERS}').fetchone()==(
        next_state['epoch'],next_state['cutoff'],next_state['token'])
    peer.close();writer.close()


def test_finmind_idle_wal_can_be_primed_without_pinning_a_snapshot(tmp_path):
    from downloader.finmind_monitor_contributions import FinMindQueueCoordination, _identity
    path = tmp_path / "data_finmind/complement/queue.sqlite3"
    path.parent.mkdir(parents=True)
    writer = source(path)
    insert(writer)
    writer.close()
    wal, shm = (path.with_name(path.name + suffix) for suffix in ("-wal", "-shm"))
    assert not wal.exists() and not shm.exists()
    actor = FinMindQueueCoordination(tmp_path)
    try:
        assert actor.prime("complement") == _identity(path)
        assert wal.exists() and shm.exists()
        with pytest.raises(QueueProofUnavailable, match="unknown FinMind"):
            actor.prime("../complement")
        writer = sqlite3.connect(path)
        try:
            insert(writer, "b")
            assert writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
        finally:
            writer.close()
        actor.expire(now=float("inf"))
        assert not actor.pins
    finally:
        actor.close()


def test_finmind_coordinates_only_cantopen_and_binds_source_identity(monkeypatch, tmp_path):
    from downloader import finmind_monitor_contributions as module
    path = tmp_path / "queue.sqlite3"
    writer = source(path)
    insert(writer)
    writer.close()
    generation = module._identity(path)
    actual = module.open_queue_snapshot
    opens, primes = [], []
    failure = sqlite3.OperationalError("unable to open database file")
    failure.sqlite_errorcode = sqlite3.SQLITE_CANTOPEN

    def simulated_readonly_mount(*args, **kwargs):
        opens.append(args[0])
        if len(opens) == 1:
            raise failure
        return actual(*args, **kwargs)

    monkeypatch.setattr(module, "open_queue_snapshot", simulated_readonly_mount)
    private = sqlite3.connect(":memory:")
    queue = QueueContributions(private, "sponsor", path, allowed={"D"}, daily={"D"}, root=tmp_path)
    assert queue.update(prime=lambda: primes.append(path) or generation)["D"]["count"] == 2
    private.commit()
    assert len(opens) == 2 and primes == [path]
    queue = QueueContributions(private, "sponsor", path, allowed={"D"}, daily={"D"}, root=tmp_path)
    assert queue.update(prime=lambda: pytest.fail("hot reader does not need coordination"))["D"]["count"] == 2
    assert queue.metrics["journal_rows"] == queue.metrics["source_rows_read"] == 0
    opens.clear()
    with pytest.raises(QueueProofUnavailable, match="differs"):
        queue.update(prime=lambda: [generation[0], generation[1] + 1])
    assert len(opens) == 1
    failure.sqlite_errorcode = sqlite3.SQLITE_BUSY
    opens.clear()
    with pytest.raises(sqlite3.OperationalError):
        queue.update(prime=lambda: pytest.fail("a busy database is not a missing WAL"))
