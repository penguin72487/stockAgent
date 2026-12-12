import sqlite3

import pytest

from stockagent.live.bar_inventory import _encode,_date_bits
from stockagent.live.incremental_date_groups import DateGroupIndex,DateProofUnavailable
from datetime import date


def entry(days,rows=None,nulls=0):
    bits=_date_bits([date.fromisoformat(d) for d in days])
    return {'bitmap':_encode(bits),'count':len(days) if rows is None else rows,'null_dates':nulls}


@pytest.fixture
def index(tmp_path):
    c=sqlite3.connect(tmp_path/'dates.sqlite3')
    value=DateGroupIndex(c)
    yield value
    c.close()


def test_overlapping_dates_and_deletion_use_reference_counts(index):
    a=entry(['2026-01-01','2026-01-02']);b=entry(['2026-01-02','2026-01-03'])
    first=index.update('g',{'a':(1,a),'b':(1,b)},input_root='r1',policy='p',complete=True)
    assert first['days']==3 and first['known_count']==4
    second=index.update('g',{'a':None},input_root='r2',policy='p')
    assert second['days']==2 and second['known_earliest_date']=='2026-01-02'
    assert index.metrics['members_read']==1
    assert index.lookup('g','r2','p')==second
    assert index.lookup('g','r1','p') is None


def test_equal_date_bitmaps_cancel_without_decoding_or_per_date_work(index):
    a=entry(['2026-01-01'],rows=3)
    index.update('g',{'a':(1,a)},input_root='a',policy='p',complete=True)
    result=index.update('g',{'a':(1,entry(['2026-01-01'],rows=7))},input_root='b',policy='p')
    assert result['days']==1 and result['known_count']==7
    assert index.metrics['bitmaps_decoded']==0 and index.metrics['date_rows_updated']==0


def test_pending_invalid_unknown_null_and_duplicate_members_preserved(index):
    a=entry(['2026-01-01'],rows=2)
    result=index.update('g',{'a':(2,a),'pending':(1,None),'bad':(1,{'error':'ValueError'}),
        'null':(1,entry([],rows=2,nulls=2))},input_root='a',policy='p',complete=True)
    assert result['days'] is None and result['known_days']==1
    assert result['known_count']==6 and result['date_files_pending']==1 and result['invalid_date_files']==1
    assert result['null_date_rows']==2 and index.lookup('g','a','p') is None
    result=index.update('g',{'pending':None,'bad':None,'null':None},input_root='b',policy='p')
    assert result['days']==1 and result['known_count']==4
    result=index.update('g',{'a':None},input_root='c',policy='p')
    assert result['days'] is None and result['known_days'] is None


def test_policy_change_requires_complete_affected_group_only(index):
    a=entry(['2026-01-01'])
    index.update('a',{'x':(1,a)},input_root='r',policy='old',complete=True)
    index.update('b',{'x':(1,a)},input_root='r',policy='old',complete=True)
    before=index.connection.execute("SELECT body,sha256 FROM date_group_heads WHERE group_id='b'").fetchone()
    with pytest.raises(DateProofUnavailable):index.update('a',{},input_root='r',policy='new')
    index.update('a',{'x':(1,a)},input_root='r',policy='new',complete=True)
    assert index.connection.execute("SELECT body,sha256 FROM date_group_heads WHERE group_id='b'").fetchone()==before


def test_corrupt_member_or_reference_count_does_not_publish_wrong_dates(index):
    a=entry(['2026-01-01','2026-01-02'])
    index.update('g',{'x':(1,a)},input_root='r',policy='p',complete=True)
    index.connection.execute("UPDATE date_references SET value=? WHERE group_id='g'",('999',))
    with pytest.raises(DateProofUnavailable):index.update('g',{'x':None},input_root='r2',policy='p')


def test_canonical_date_census_sql_cache_matches_full_oracle(tmp_path):
    import polars as pl
    from stockagent.live import bar_inventory as bars
    from stockagent.live.incremental_kv_cache import IncrementalCache,read_cache_snapshot
    names=('sources','dates','date_groups','date_chunks')
    paths=[tmp_path/'a.parquet',tmp_path/'b.parquet']
    for path,days in zip(paths,[[date(2026,1,1),date(2026,1,2)],[date(2026,1,2)]],strict=True):
        pl.DataFrame({'date':days}).write_parquet(path)
    cache_path=tmp_path/'bar_inventory_cache.json'
    for current_paths in (paths,paths,[paths[1]],[]):
        expected=bars._DateCensus({},10).collect(current_paths)
        with IncrementalCache(cache_path,names) as cache:
            previous=cache.read()
            census=bars._DateCensus(previous,10)
            actual=census.collect(current_paths,group='g')
            assert actual==expected
            cache.publish({**previous,'dates':census.current,'date_groups':census.groups,
                           'date_chunks':census.chunks})
        assert read_cache_snapshot(cache_path).representation=='incremental-kv-cache-v1'


def test_bit_sliced_weighted_date_deltas_match_integer_reference():
    from stockagent.live.incremental_date_groups import _date_deltas
    import random
    from collections import Counter
    rng=random.Random(401)
    for step in range(40):
        changes=Counter();expected=Counter()
        for _ in range(40):
            bits=rng.getrandbits(180);weight=rng.randrange(-10000,10001)
            if step==0:weight*=2**80
            changes[_encode(bits)]+=weight
            for day in range(180):
                if bits>>day&1:expected[day]+=weight
        actual,_=_date_deltas(changes,lambda value:__import__('stockagent.live.bar_inventory',fromlist=['_decode'])._decode(value))
        assert actual=={day:n for day,n in expected.items() if n}
