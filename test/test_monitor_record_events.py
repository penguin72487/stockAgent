from datetime import date
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

from stockagent.live import data_monitor_inventory as inv
from stockagent.live import data_monitor_record_store as store
from stockagent.live.source_event_index import SourceObserver,SourceFrame,inventory_rules
from stockagent.live.data_monitor_feature_math import FeatureMathStore


def write(root,name,values=(1,),column='x'):
    path=root/'data_finlab/datasets'/name;path.parent.mkdir(parents=True,exist_ok=True)
    pl.DataFrame({'date':[date(2026,1,i+1) for i in range(len(values))],column:list(values)}).write_parquet(path)
    return path


def capture(observer,root,**kwargs):
    observer.barrier()
    frame=SourceFrame(observer.database,epoch=observer.epoch)
    snapshot=inv.InventorySnapshot(root,source_frame=frame)
    result=inv.build_record_inventory(root,refresh=True,snapshot=snapshot,capture_features=True,
        incremental_store=True,incremental_metadata=True,incremental_stats=True,incremental_schemas=True,
        incremental_headers=True,**kwargs)
    return result,snapshot,frame


def test_record_event_deltas_skip_cold_headers_and_keep_full_dataset_and_feature_values(tmp_path,monkeypatch):
    monkeypatch.setattr(store,'MIN_INCREMENTAL_FILES',0)
    root=tmp_path/'actual';oracle=tmp_path/'oracle'
    for i in range(240):
        for r in (root,oracle):write(r,f'{i}.parquet',(i,),column=f'cold{i}')
    for r in (root,oracle):write(r,'hot.parquet',(1,))
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(root)) as observer:
        for step in range(4):
            if step==1:
                for r in (root,oracle):write(r,'hot.parquet',(1,None,3))
            if step==2:
                for r in (root,oracle):write(r,'new.parquet',(7,8),column='new')
            if step==3:
                for r in (root,oracle):(r/'data_finlab/datasets/0.parquet').unlink()
            actual,snapshot,frame=capture(observer,root)
            try:
                expected_snapshot=inv.InventorySnapshot(oracle)
                expected=inv.build_record_inventory(oracle,refresh=True,snapshot=expected_snapshot,capture_features=True)
                assert actual['datasets']==expected['datasets']
                if step:
                    audit=actual['event_record_audit']
                    assert audit['file_rows_read']<=3 and audit['schema_rows_read']<=2
                    assert audit['complete_file_key_reads']==audit['complete_schema_key_reads']==0
                    assert sum(p.loaded is not None for p in frame.selected.values())==0
                rows={r['field']:r for d in snapshot.verified_features.datasets for r in d.rows()}
                wanted={r['field']:r for d in expected_snapshot.verified_features.datasets for r in d.rows()}
                assert rows==wanted
            finally:frame.close();snapshot.record_frame.close()


def test_record_pending_header_refresh_is_resumed_without_another_source_event(tmp_path,monkeypatch):
    monkeypatch.setattr(store,'MIN_INCREMENTAL_FILES',0);path=write(tmp_path,'a.parquet',(1,))
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(tmp_path)) as observer:
        _,snapshot,frame=capture(observer,tmp_path);frame.close();snapshot.record_frame.close()
        write(tmp_path,'a.parquet',(2,3))
        result,snapshot,frame=capture(observer,tmp_path,max_refresh_files=0)
        assert not result['source_observation_matches_cache'] and snapshot.verified_features is None
        sequence=frame.head['sequence'];frame.close();snapshot.record_frame.close()
        result,snapshot,frame=capture(observer,tmp_path)
        assert frame.head['sequence']==sequence
        assert result['source_observation_matches_cache'] and result['refreshed_files']==1
        assert result['datasets']['physical:finlab:downloaded-datasets']['count']==2
        frame.close();snapshot.record_frame.close()


def test_monitor_footer_time_budget_keeps_remaining_work_pending_and_resumes(tmp_path, monkeypatch):
    from stockagent.live import data_monitor_record_events as events

    monkeypatch.setattr(store, 'MIN_INCREMENTAL_FILES', 0)
    for name in ('a.parquet', 'b.parquet', 'c.parquet'):
        write(tmp_path, name)
    elapsed = 0.0
    native_read = inv._read_footer_entry

    def measured_read(*args, **kwargs):
        nonlocal elapsed
        elapsed += 2.0
        return native_read(*args, **kwargs)

    monkeypatch.setattr(inv, '_read_footer_entry', measured_read)
    monkeypatch.setattr(events, 'time', SimpleNamespace(monotonic=lambda: elapsed, perf_counter=lambda: elapsed))
    owner = 'physical:finlab:downloaded-datasets'
    with SourceObserver(tmp_path/'events.sqlite3', inventory_rules(tmp_path)) as observer:
        sequence = None
        for completed in (1, 2, 3):
            result, snapshot, frame = capture(observer, tmp_path, max_footer_refresh_seconds=1.0)
            try:
                if sequence is None:
                    sequence = frame.head['sequence']
                assert frame.head['sequence'] == sequence
                assert result['refreshed_files'] == 1
                assert result['event_record_audit']['footer_refresh_seconds'] == 2
                assert result['event_record_audit']['footer_budget_exhausted'] == (completed < 3)
                assert result['datasets'][owner]['files_inspected'] == completed
                assert result['datasets'][owner]['count'] == (3 if completed == 3 else None)
            finally:
                frame.close()
                snapshot.record_frame.close()


def test_new_owner_enrollment_reduces_accepted_headers_once_without_owner_group_materialization(tmp_path,monkeypatch):
    from stockagent.live.data_monitor_record_events import _LazyGroups
    monkeypatch.setattr(store,'MIN_INCREMENTAL_FILES',0)
    for n in range(12):write(tmp_path,f'{n}.parquet',(n,None),column=f'v{n}')
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(tmp_path)) as observer:
        _,snapshot,frame=capture(observer,tmp_path)
        try:
            dataset=next(d for d in snapshot.verified_features.datasets if d.files_total)
            expected={row['field']:row for row in dataset.rows()}
            monkeypatch.setattr(_LazyGroups,'_get',lambda self: (_ for _ in ()).throw(AssertionError('redundant full by_schema read')))
            with FeatureMathStore(tmp_path/'math.sqlite3') as math:
                rows,audit=math.rows_event(dataset,snapshot)
                assert {row['field']:row for row in rows}==expected
                assert audit['source_files_read']==12
        finally:frame.close();snapshot.record_frame.close()


def test_record_epoch_change_reuses_equal_authenticated_owner_roots(tmp_path,monkeypatch):
    monkeypatch.setattr(store,'MIN_INCREMENTAL_FILES',0);write(tmp_path,'a.parquet',(1,2))
    database=tmp_path/'events.sqlite3'
    with SourceObserver(database,inventory_rules(tmp_path)) as observer:
        _,snapshot,frame=capture(observer,tmp_path);frame.close();snapshot.record_frame.close()
    with SourceObserver(database,inventory_rules(tmp_path),reconcile=True) as observer:
        result,snapshot,frame=capture(observer,tmp_path)
        assert result['event_record_audit']['file_rows_read']==0
        assert result['event_record_audit']['enrolled_owners']==0
        frame.close();snapshot.record_frame.close()


def test_record_journal_ack_does_not_change_main_cache_generation_and_corruption_rejects(tmp_path,monkeypatch):
    from stockagent.live.data_monitor_record_events import RecordProofUnavailable
    monkeypatch.setattr(store,'MIN_INCREMENTAL_FILES',0);write(tmp_path,'a.parquet',(1,2))
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(tmp_path)) as observer:
        _,snapshot,frame=capture(observer,tmp_path);cache=snapshot.record_frame;events=cache.events
        path=tmp_path/'artifacts/live/data_monitor/record_inventory_cache.json'
        before=inv._cache_signature(path)
        assert events.delta(events.head['epoch'],0)
        cache.connection.execute('UPDATE record_events.changes SET path=? WHERE seq=1',('corrupt',))
        with pytest.raises(RecordProofUnavailable,match='digest'):events.delta(events.head['epoch'],0)
        cache.connection.execute('UPDATE record_events.changes SET path=? WHERE seq=1',(str(tmp_path/'data_finlab/datasets/a.parquet'),))
        assert events.delta(events.head['epoch'],0)
        events.acknowledge(events.head['sequence'])
        assert inv._cache_signature(path)==before
        assert cache.connection.execute('SELECT COUNT(*) FROM record_events.changes').fetchone()[0]==0
        frame.close();cache.close()


def test_same_source_identity_schema_completion_is_a_record_contribution_delta(tmp_path,monkeypatch):
    from stockagent.live.data_monitor_feature_math import FeatureMathStore
    from stockagent.live.data_monitor_feature_events import context
    monkeypatch.setattr(store,'MIN_INCREMENTAL_FILES',0)
    path=write(tmp_path,'a.parquet',(1,2));info=inv.parquet_footer_stats(path);info.pop('fields')
    cache_path=tmp_path/'artifacts/live/data_monitor/record_inventory_cache.json';cache_path.parent.mkdir(parents=True)
    identity=inv._file_identity(path.stat())
    store._create(cache_path,dict(version=10,files={str(path):dict(size=path.stat().st_size,mtime_ns=path.stat().st_mtime_ns,file_identity=identity,stats=info)},schemas={},datasets={}),version=4)
    owner='physical:finlab:downloaded-datasets';public_root=None
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(tmp_path)) as observer,FeatureMathStore(tmp_path/'math.sqlite3') as math:
        result,snapshot,frame=capture(observer,tmp_path,max_refresh_files=0)
        data=next(d for d in snapshot.verified_features.datasets if d.dataset_id==owner)
        rows,audit=math.rows_event(data,snapshot,publication_root=public_root)
        assert rows==[];public_root=audit['facts_root'];math.acknowledge({owner:public_root})
        sequence=frame.head['sequence'];frame.close();snapshot.record_frame.close()
        result,snapshot,frame=capture(observer,tmp_path)
        assert frame.head['sequence']==sequence and result['refreshed_files']==1
        data=next(d for d in snapshot.verified_features.datasets if d.dataset_id==owner)
        rows,audit=math.rows_event(data,snapshot,changed_only=True,publication_root=public_root)
        assert {r['field'] for r in rows}=={'date','x'}
        assert rows==data.rows()
        assert context(math.connection,owner)['record_root']==data.record_facts_root
        frame.close();snapshot.record_frame.close()
