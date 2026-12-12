from datetime import date
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from types import SimpleNamespace

import polars as pl
import pytest

from downloader.finmind_monitor_contributions import QueueContributions
from stockagent.live import bar_inventory as bars
from stockagent.live.finmind_date_events import FinMindDateEvents
from stockagent.live.incremental_kv_cache import IncrementalCache
from stockagent.live.source_event_consumers import acknowledge
from stockagent.live.source_event_index import SourceFrame, SourceProofUnavailable
from test_finmind_monitor_contributions import source,insert


@pytest.fixture
def daemon(tmp_path):
    script=Path(__file__).resolve().parents[1]/'scripts/observe_monitor_sources.py'
    endpoint=tmp_path/'source.sock'
    process=subprocess.Popen([sys.executable,str(script),'--root',str(tmp_path),'--database',str(tmp_path/'source.sqlite3'),
                              '--socket',str(endpoint)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        deadline=time.monotonic()+30
        while True:
            if process.poll() is not None:raise AssertionError(process.communicate())
            if time.monotonic()>deadline:raise AssertionError('source actor not ready')
            if endpoint.exists():
                try:
                    with SourceFrame.live(tmp_path,endpoint):pass
                    break
                except (OSError,ValueError):pass
            time.sleep(.02)
        yield endpoint
    finally:
        process.terminate()
        try:process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill();process.communicate(timeout=10)
            raise AssertionError('fixture observer did not stop after SIGTERM')


def payload(base,name,days):
    path=base/'payloads'/name;path.parent.mkdir(parents=True,exist_ok=True)
    pl.DataFrame({'date':[date.fromisoformat(v) for v in days],'x':list(range(len(days)))}).write_parquet(path)
    return path


def receipt(base,name,target):
    path=base/'receipts'/name;path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps({'parquet_path':str(target.relative_to(base))}));return path


def oracle(root,c,facts):
    rows=[]
    for dataset,info in facts.items():
        if not info['multi_day_partitions']:continue
        names=[r[0] for r in c.execute("SELECT receipt_path FROM tasks WHERE dataset=? AND state='complete' AND rows>0",(dataset,))]
        rows.append({'id':'finmind:sponsor:'+dataset,'count':info['count'],'known_days':info['distinct_starts'],
                     '_date_receipts':('sponsor',names),'basis':''})
    census=bars._DateCensus({},30)
    bars._finmind_dates(root,rows,bars._Sources({}),census)
    return {row['id'].split(':')[-1]:{k:v for k,v in row.items() if k not in ('id','count','basis')} for row in rows}


def update(root,endpoint,c,*,commit=True):
    with IncrementalCache(root/'cache.json',('sources','dates','date_groups','date_chunks')) as cache:
        previous=cache.read();census=bars._DateCensus(previous,30)
        sources=bars._Sources(previous)
        queue=QueueContributions(cache.connection,'sponsor',root/'queue.sqlite3',allowed={'D','E'},daily={'D','E'},root=root)
        facts=queue.update()
        with SourceFrame.live(root,endpoint) as frame:
            index=FinMindDateEvents(queue,census,sources,frame)
            actual=index.update()
        expected=oracle(root,c,facts)
        actual={name:{**value,'known_days':max(facts[name]['distinct_starts'],value['known_days'] or 0)} for name,value in actual.items()}
        for name,value in actual.items():
            projected=value.pop('known_count')
            if value['days'] is not None and projected!=facts[name]['count']:
                value.update(days=None,day_statistics_state='partial',row_count_mismatch=True)
        assert actual==expected
        if commit:cache.publish({**previous,'sources':sources.current,'dates':census.current,'date_groups':census.groups,'date_chunks':census.chunks})
        return actual,dict(index.metrics),dict(queue.metrics)


def test_finmind_date_membership_and_payload_content_use_deltas_and_preserve_duplicate_semantics(tmp_path,daemon):
    base=tmp_path/'data_finmind/sponsor';c=source(tmp_path/'queue.sqlite3')
    a=payload(base,'a.parquet',['2026-01-01','2026-01-02']);b=payload(base,'b.parquet',['2026-01-02','2026-01-03'])
    for n in range(60):
        target=a if n%2 else b;receipt(base,f'{n}.json',target)
        insert(c,str(n),receipt=f'receipts/{n}.json')
    update(tmp_path,daemon,c)
    _,cost,qcost=update(tmp_path,daemon,c)
    assert cost['receipt_reads']==0 and cost['receipt_rows_read']==0 and cost['payload_paths_checked']==0
    assert qcost['source_rows_read']==0
    payload(base,'a.parquet',['2026-01-04','2026-01-05'])
    _,cost,_=update(tmp_path,daemon,c);assert cost['payload_paths_checked']==1 and cost['receipt_reads']==0
    receipt(base,'1.json',b)
    _,cost,_=update(tmp_path,daemon,c);assert cost['receipt_reads']==1 and cost['receipt_rows_read']<4
    c.execute("UPDATE tasks SET state='pending' WHERE data_id='0'");c.commit()
    _,cost,qcost=update(tmp_path,daemon,c);assert cost['receipt_rows_read']<4 and qcost['source_rows_read']==1
    # A new dataset may reuse an existing receipt without any global source
    # membership event. It still needs its own date-member contribution.
    insert(c,'E',dataset='E',receipt='receipts/1.json')
    update(tmp_path,daemon,c)


def test_pending_receipt_birth_and_delivery_rollback_resume_without_full_tasks(tmp_path,daemon):
    base=tmp_path/'data_finmind/sponsor';c=source(tmp_path/'queue.sqlite3')
    a=payload(base,'a.parquet',['2026-01-01','2026-01-02'])
    insert(c,'a',receipt='receipts/missing.json')
    actual,_,_=update(tmp_path,daemon,c);assert actual['D']['date_files_pending']==1
    receipt(base,'missing.json',a)
    actual,_,qcost=update(tmp_path,daemon,c);assert actual['D']['days']==2 and qcost['source_rows_read']==0
    receipt(base,'new.json',a);insert(c,'b',receipt='receipts/new.json')
    update(tmp_path,daemon,c,commit=False)
    # The source actor committed declarations, but the private cache did not.
    _,cost,qcost=update(tmp_path,daemon,c)
    assert qcost['source_rows_read']==1 and cost['receipt_reads']<=1
    _,cost,_=update(tmp_path,daemon,c);assert cost['payload_paths_checked']==0


def test_date_index_recovers_normally_pruned_prefix_without_recomputing_unchanged_payloads(tmp_path, daemon):
    base = tmp_path / 'data_finmind/sponsor'
    c = source(tmp_path / 'queue.sqlite3')
    for i in range(8):
        target = payload(base, f'{i}.parquet', ['2026-01-01', '2026-01-02'])
        receipt(base, f'{i}.json', target)
        insert(c, str(i), receipt=f'receipts/{i}.json')
    update(tmp_path, daemon, c)
    payload(base, '0.parquet', ['2026-01-04', '2026-01-05'])
    with SourceFrame.live(tmp_path, daemon) as frame:
        # Reproduce the old publisher incorrectly ACKing an uncommitted
        # auxiliary date projection, so that its actual delta no longer exists.
        assert acknowledge(frame, ['record', 'features', 'dates'])['pruned_events'] > 0
    facts, cost, tasks = update(tmp_path, daemon, c)
    assert facts['D']['days'] == 4
    assert cost['acknowledged_prefix_requalified_paths'] == 8
    assert cost['payload_paths_checked'] == 1
    assert tasks['source_rows_read'] == 0
    _, steady, _ = update(tmp_path, daemon, c)
    assert steady['payload_paths_checked'] == 0 and steady['scope_reconciliations'] == 0


def test_gap_in_retained_event_suffix_does_not_authorize_scope_requalification():
    with sqlite3.connect(':memory:') as c:
        c.execute('CREATE TABLE source_cursors(name TEXT PRIMARY KEY,epoch TEXT,seq INTEGER)')
        c.executemany('INSERT INTO source_cursors VALUES(?,?,?)',
                      [(name, 'e', 7) for name in ('record', 'features', 'dates')])
        def delta(epoch, sequence, *, owner):
            assert (epoch, sequence, owner) == ('e', 7, 'aux:test')
            raise SourceProofUnavailable('source event journal gap')
        frame = SimpleNamespace(connection=c, head={'epoch': 'e', 'sequence': 10}, delta=delta)
        with pytest.raises(SourceProofUnavailable, match='journal gap'):
            FinMindDateEvents._source_delta(None, frame, ['new', 1, 'e', 10],
                                           ['old', 1, 'e', 2], owner='aux:test')


def test_date_owner_reuses_the_current_queue_receipt_proof(tmp_path,daemon):
    base=tmp_path/'data_finmind/sponsor';c=source(tmp_path/'queue.sqlite3')
    target=payload(base,'shared.parquet',['2026-01-01','2026-01-02'])
    for n in range(30):receipt(base,f'{n}.json',target);insert(c,str(n),receipt=f'receipts/{n}.json')
    with IncrementalCache(tmp_path/'cache.json',('sources','dates','date_groups','date_chunks')) as cache:
        previous=cache.read();census=bars._DateCensus(previous,30);sources=bars._Sources(previous)
        queue=QueueContributions(cache.connection,'sponsor',tmp_path/'queue.sqlite3',allowed={'D','E'},daily={'D','E'},root=tmp_path)
        queue.update();original=queue._map;calls=[]
        def tracked(name,pair):calls.append(name);return original(name,pair)
        queue._map=tracked
        with SourceFrame.live(tmp_path,daemon) as frame:
            index=FinMindDateEvents(queue,census,sources,frame);facts=index.update()
        assert facts['D']['days']==2 and facts['D']['known_count']==2
        assert calls.count('finmind.receipts:sponsor:D')==1
