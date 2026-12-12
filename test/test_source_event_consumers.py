import sqlite3

import pytest

from stockagent.live.source_event_index import SourceObserver,SourceFrame,SourceRule,SourceProofUnavailable
from stockagent.live.source_event_consumers import acknowledge


def test_journal_prunes_only_after_all_committed_consumers(tmp_path):
    root=tmp_path/'input';root.mkdir();path=root/'a.parquet';path.write_bytes(b'a')
    with SourceObserver(tmp_path/'index.sqlite3',[SourceRule('g',str(root/'*.parquet'))]) as observer:
        path.write_bytes(b'new');observer.barrier()
        with SourceFrame(observer.database) as frame:
            assert acknowledge(frame,['record'])['cutoff_seq']==0
            assert acknowledge(frame,['dates'])['cutoff_seq']==0
            assert frame.delta(observer.epoch,0)['g']=={str(path)}
            result=acknowledge(frame,['features'])
            assert result['cutoff_seq']==frame.head['sequence'] and result['pruned_events']>0
        with SourceFrame(observer.database) as frame:
            with pytest.raises(SourceProofUnavailable):frame.delta(observer.epoch,0)
        path.write_bytes(b'next');observer.barrier()
        with SourceFrame(observer.database) as frame:
            assert frame.delta(observer.epoch,result['cutoff_seq'])['g']=={str(path)}


def test_ack_busy_retains_events_and_does_not_stall_other_owner(tmp_path):
    root=tmp_path/'input';root.mkdir()
    with SourceObserver(tmp_path/'index.sqlite3',[SourceRule('g',str(root/'*.parquet'))]) as observer:
        observer.barrier()
        with SourceFrame(observer.database) as frame:
            observer.connection.execute('BEGIN IMMEDIATE')
            try:result=acknowledge(frame,['record','features','dates'])
            finally:observer.connection.rollback()
            assert result['state']=='retained' and 'locked' in result['reason']
            with pytest.raises(ValueError):acknowledge(frame,['unknown'])


def test_repeated_and_older_source_ack_do_not_invalidate_peer_database(tmp_path):
    root=tmp_path/'input';root.mkdir();path=root/'a.parquet';path.write_bytes(b'a')
    with SourceObserver(tmp_path/'index.sqlite3',[SourceRule('g',str(root/'*.parquet'))]) as observer:
        path.write_bytes(b'next');observer.barrier()
        with SourceFrame(observer.database) as frame:
            current=frame.head['sequence'];assert current>0
            assert acknowledge(frame,['record','features','dates'])['pruned_events']>0
            peer=sqlite3.connect(observer.database)
            version=peer.execute('PRAGMA data_version').fetchone()[0]
            for _ in range(3):
                assert acknowledge(frame,['record','features','dates'])['pruned_events']==0
                assert peer.execute('PRAGMA data_version').fetchone()[0]==version
            from stockagent.live.source_event_consumers import acknowledge_connection
            with sqlite3.connect(observer.database) as writer:
                writer.execute('BEGIN IMMEDIATE')
                result=acknowledge_connection(writer,observer.epoch,current-1,['record','features','dates'])
                assert result['cutoff_seq']==current
            assert peer.execute('PRAGMA data_version').fetchone()[0]==version
            peer.close()
