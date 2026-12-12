from datetime import date

import polars as pl

from stockagent.live import data_monitor_inventory as inv
from stockagent.live.bar_inventory import _DateCensus
from stockagent.live.incremental_kv_cache import IncrementalCache
from stockagent.live.source_event_index import SourceObserver,SourceFrame,inventory_rules


def parquet(path,days):
    path.parent.mkdir(parents=True,exist_ok=True)
    pl.DataFrame({'date':[date.fromisoformat(d) for d in days],'value':range(len(days))}).write_parquet(path)


def frame(observer):
    observer.barrier()
    return SourceFrame(observer.database,epoch=observer.epoch)


def test_inventory_no_change_uses_event_root_without_loading_member_rows(tmp_path):
    path=tmp_path/'data_finlab/datasets/a.parquet';parquet(path,['2026-01-01'])
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(tmp_path)) as observer:
        with frame(observer) as initial:
            assert initial.selected==inv._enumerate_selected_files(tmp_path)
            snapshot=inv.InventorySnapshot(tmp_path,source_frame=initial)
            first=inv.build_record_inventory(tmp_path,refresh=True,snapshot=snapshot)
        with frame(observer) as unchanged:
            snapshot=inv.InventorySnapshot(tmp_path,source_frame=unchanged)
            second=inv.build_record_inventory(tmp_path,refresh=True,snapshot=snapshot)
            assert second['fast_index_hit'] and second['datasets']==first['datasets']
            assert unchanged.memo=={}
            assert all(paths.loaded is None for paths in unchanged.selected.values())
        other=path.with_name('b.parquet');parquet(other,['2026-01-02','2026-01-03'])
        with frame(observer) as changed:
            snapshot=inv.InventorySnapshot(tmp_path,source_frame=changed)
            third=inv.build_record_inventory(tmp_path,refresh=True,snapshot=snapshot)
            assert third['datasets']['physical:finlab:downloaded-datasets']['count']==3
            assert third['refreshed_files']==1
            expected=inv.build_record_inventory(tmp_path,refresh=True)
            assert third['datasets']==expected['datasets']


def test_date_group_new_and_deleted_members_need_only_delta_date_work(tmp_path):
    a=tmp_path/'data_finlab/datasets/a.parquet';b=a.with_name('b.parquet')
    parquet(a,['2026-01-01','2026-01-02']);parquet(b,['2026-01-02'])
    group='physical:finlab:downloaded-datasets';names=('sources','dates','date_groups','date_chunks')
    cache_path=tmp_path/'cache.json'
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(tmp_path)) as observer:
        for step in range(4):
            if step==2:
                c=a.with_name('c.parquet');parquet(c,['2026-01-03'])
            if step==3:a.unlink()
            with frame(observer) as source, IncrementalCache(cache_path,names) as cache:
                previous=cache.read();census=_DateCensus(previous,10.,source_frame=source)
                paths=source.selected[group]
                actual=census.collect(paths,group=group)
                expected=_DateCensus({},10.).collect(inv._enumerate_selected_files(tmp_path)[group])
                assert actual==expected
                if step==1:
                    assert census.reads==0 and cache.metrics['values_read']==0
                    assert paths.loaded is None
                if step==2:assert census.reads==1 and census.index.metrics['members_read']==0
                if step==3:assert census.reads==0 and census.index.metrics['members_read']==1
                cache.publish({**previous,'dates':census.current,'date_groups':census.groups,'date_chunks':census.chunks})


def test_exhausted_date_budget_reuses_pending_proof_and_still_applies_membership_deltas(tmp_path, monkeypatch):
    from stockagent.live.incremental_date_groups import DateGroupIndex

    first = tmp_path / 'data_finlab/datasets/a.parquet'
    second = first.with_name('b.parquet')
    third = first.with_name('c.parquet')
    parquet(first, ['2026-01-01'])
    parquet(second, ['2026-01-02'])
    group = 'physical:finlab:downloaded-datasets'
    names = ('sources', 'dates', 'date_groups', 'date_chunks')
    cache_path = tmp_path / 'dates.json'
    pending_reads = []
    read_pending = DateGroupIndex.pending_paths

    def observe_pending(index, name):
        pending_reads.append(name)
        return read_pending(index, name)

    monkeypatch.setattr(DateGroupIndex, 'pending_paths', observe_pending)
    with SourceObserver(tmp_path / 'events.sqlite3', inventory_rules(tmp_path)) as observer:
        for step in range(4):
            if step == 2:
                first.unlink()
                parquet(third, ['2026-01-03'])
            with frame(observer) as source, IncrementalCache(cache_path, names) as cache:
                previous = cache.read()
                census = _DateCensus(previous, 0 if step < 3 else 10, source_frame=source)
                paths = source.selected[group]
                facts = census.collect(paths, group=group)
                if step < 3:
                    assert not pending_reads
                    assert facts['date_files_pending'] == 2 and facts['days'] is None
                    assert census.reads == 0
                else:
                    assert pending_reads == [group]
                    assert facts['date_files_pending'] == 0 and facts['days'] == 2
                    assert facts['known_earliest_date'] == '2026-01-02'
                    assert facts['known_latest_date'] == '2026-01-03'
                cache.publish({**previous, 'dates': census.current, 'date_chunks': census.chunks})


def test_owner_event_math_authenticates_only_changed_file_and_block_counts(tmp_path):
    from stockagent.live.data_monitor_feature_math import FeatureMathStore
    folder=tmp_path/'data_finlab/datasets';folder.mkdir(parents=True)
    cold=folder/'cold.parquet';hot=folder/'hot.parquet'
    pl.DataFrame({'date':[date(2026,1,1)],**{f'cold{i}':[i] for i in range(1000)}}).write_parquet(cold)
    pl.DataFrame({'date':[date(2026,1,1)],'hot':[1]}).write_parquet(hot)
    owner='physical:finlab:downloaded-datasets';public_root=None;published={}
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(tmp_path)) as observer, FeatureMathStore(tmp_path/'math.sqlite3') as math:
        for step in range(4):
            if step:
                pl.DataFrame({'date':[date(2026,1,1)]*(step+1),'hot':[step]*(step+1)}).write_parquet(hot)
            with frame(observer) as source:
                snapshot=inv.InventorySnapshot(tmp_path,source_frame=source)
                inv.build_record_inventory(tmp_path,refresh=True,snapshot=snapshot,capture_features=True)
                dataset=next(d for d in snapshot.verified_features.datasets if d.dataset_id==owner)
                rows,audit=math.rows_event(dataset,snapshot,changed_only=step>0,publication_root=public_root)
                for name in audit['deleted_fields']:published.pop(name,None)
                published.update({r['field']:r for r in rows})
                # The public projection joins these current owner scalars; the
                # sufficient-stat rows themselves need no full rewrite.
                expected={r['field']:r for r in dataset.rows()}
                assert published==expected
                if step:
                    assert audit['source_files_read']==1 and audit['owner_blocks_read']==1
                    assert audit['field_rows_read']==2 and audit['block_terms_decoded']==2
                if step!=1:  # Keep one undelivered private generation.
                    public_root=audit['facts_root'];math.acknowledge({owner:public_root})


def test_unchanged_owner_cursor_is_batched_into_existing_ack_transaction(tmp_path):
    from stockagent.live.data_monitor_feature_math import FeatureMathStore
    from stockagent.live.data_monitor_feature_events import context
    path=tmp_path/'data_finlab/datasets/a.parquet';parquet(path,['2026-01-01'])
    other=tmp_path/'data_yahoo/us_stocks/other_features.parquet';parquet(other,['2026-01-02'])
    owner='physical:finlab:downloaded-datasets'
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(tmp_path)) as observer,FeatureMathStore(tmp_path/'math.sqlite3') as math:
        with frame(observer) as source:
            snapshot=inv.InventorySnapshot(tmp_path,source_frame=source)
            inv.build_record_inventory(tmp_path,refresh=True,snapshot=snapshot,capture_features=True)
            dataset=next(d for d in snapshot.verified_features.datasets if d.dataset_id==owner)
            _,audit=math.rows_event(dataset,snapshot,publication_root=None)
            root=audit['facts_root'];math.acknowledge({owner:root});sequence=source.head['sequence']
        parquet(other,['2026-01-03'])
        with frame(observer) as source:
            snapshot=inv.InventorySnapshot(tmp_path,source_frame=source)
            inv.build_record_inventory(tmp_path,refresh=True,snapshot=snapshot,capture_features=True)
            dataset=next(d for d in snapshot.verified_features.datasets if d.dataset_id==owner)
            statements=[];math.connection.set_trace_callback(statements.append)
            rows,audit=math.rows_event(dataset,snapshot,changed_only=True,publication_root=root)
            assert rows==[] and audit['source_state']=='unchanged_source_events'
            assert context(math.connection,owner)['sequence']==sequence
            assert not any(s.startswith(('BEGIN','UPDATE','INSERT','DELETE')) for s in statements)
            math.acknowledge({owner:root})
            assert context(math.connection,owner)['sequence']==source.head['sequence']


def test_maintenance_warms_dates_without_advancing_publisher_group(tmp_path):
    from stockagent.live.incremental_date_groups import DateGroupIndex
    a=tmp_path/'data_finlab/datasets/a.parquet';parquet(a,['2026-01-01'])
    group='physical:finlab:downloaded-datasets';names=('sources','dates','date_groups','date_chunks')
    path=tmp_path/'cache.json'
    with SourceObserver(tmp_path/'events.sqlite3',inventory_rules(tmp_path)) as observer:
        with frame(observer) as first,IncrementalCache(path,names) as cache:
            previous=cache.read();census=_DateCensus(previous,10.,source_frame=first)
            initial=census.collect(first.selected[group],group=group)
            head=census.index.head(group)
            cache.publish({**previous,'dates':census.current,'date_chunks':census.chunks})
        parquet(a,['2026-01-02','2026-01-03'])
        with frame(observer) as second,IncrementalCache(path,names) as cache:
            previous=cache.read();census=_DateCensus(previous,10.,source_frame=second,advance_groups=False)
            assert census.collect(second.selected[group],group=group)['days']==2
            assert census.index.head(group)==head
            cache.publish({**previous,'dates':census.current,'date_chunks':census.chunks})
        with frame(observer) as third,IncrementalCache(path,names) as cache:
            previous=cache.read();census=_DateCensus(previous,10.,source_frame=third)
            assert census.collect(third.selected[group],group=group)['days']==2
            assert census.reads==0
            cache.publish({**previous,'dates':census.current,'date_chunks':census.chunks})
