import sqlite3

from stockagent.live.source_event_index import SourceObserver,SourceRule


def test_actor_takes_writer_reservation_before_its_read_snapshot(tmp_path,monkeypatch):
    path=tmp_path/'a.parquet';path.write_bytes(b'data')
    database=tmp_path/'source.sqlite3';observed=[]
    with SourceObserver(database,[SourceRule('g',str(tmp_path/'*.parquet'),'pattern')]) as actor:
        original=actor._writable_sources
        def interleaved_ack():
            # executemany with an empty sequence opens Python's DEFERRED
            # transaction without taking a SQLite write reservation. A read
            # followed by another writer commit otherwise creates BUSY_SNAPSHOT.
            actor.connection.executemany('DELETE FROM source_cursors WHERE name=?',[])
            actor.connection.execute('SELECT body FROM source_head WHERE id=1').fetchone()
            other=sqlite3.connect(database,timeout=0.)
            try:
                other.execute('BEGIN IMMEDIATE')
                other.execute('INSERT OR REPLACE INTO source_cursors VALUES(?,?,?)',('test',actor.epoch,0))
                other.commit();observed.append('committed')
            except sqlite3.OperationalError:
                other.rollback();observed.append('retained')
            finally:other.close()
            return original()
        monkeypatch.setattr(actor,'_writable_sources',interleaved_ack)
        head=actor.barrier()
        assert head['valid'] and observed==['retained']
