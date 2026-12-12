from datetime import UTC,datetime
import fcntl
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from downloader import download_finmind_complement as owner
from downloader.artifact_io import sha256_file
from downloader.finmind_working_storage import migrate_local
from stockagent.data.partitioned_parquet import read_table


def legacy_task(root,data_id,values):
    task=owner.Task('TaiwanExchangeRate',data_id,'history','id_history',1,'complete')
    path=root/f'{data_id}.parquet';table=pa.table({'value':values})
    pq.write_table(table,path)
    receipt_path=owner._task_receipt_path(root,task,writing=True)
    receipt_path.parent.mkdir(parents=True,exist_ok=True)
    receipt={'dataset':task.dataset,'data_id':task.data_id,'partition':task.partition,'kind':task.kind,
        'status':'complete','rows':len(values),'parquet_path':path.name,
        'parquet_size_bytes':path.stat().st_size,'sha256':sha256_file(path),
        'fetched_at_utc':'2026-10-01T00:00:00+00:00'}
    receipt_path.write_text(json.dumps(receipt))
    with owner._db(root/'queue.sqlite3') as connection:
        connection.execute('INSERT INTO tasks(dataset,data_id,partition,kind,priority,state,rows,receipt_path) '
            'VALUES (?,?,?,?,?,?,?,?)',(task.dataset,task.data_id,task.partition,task.kind,task.priority,
            task.state,len(values),str(receipt_path.relative_to(root))))
    return path,receipt_path


def test_short_history_turn_yields_before_reading_any_source_when_priority_arrives(tmp_path,monkeypatch):
    path,receipt=legacy_task(tmp_path,'USD',[-1,None])
    before=receipt.read_bytes()
    with (tmp_path/'worker.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        result=migrate_local(tmp_path,lock.fileno(),can_continue=lambda _con:False)
    assert result['yielded_to_priority'] and result['examined']==0
    assert result['migrated']==result['issues']==[]
    assert receipt.read_bytes()==before and path.is_file()


def test_small_turn_defers_large_table_without_error_and_idle_turn_recovers_exact_key(tmp_path,monkeypatch):
    monkeypatch.setattr('stockagent.data.working_parquet.admit_source_growth',lambda *a:{'state':'admitted'})
    large,large_receipt=legacy_task(tmp_path,'LARGE',[-1,None,2])
    _,small_receipt=legacy_task(tmp_path,'SMALL',[-1])
    before=large_receipt.read_bytes()
    with (tmp_path/'worker.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        saved=migrate_local(tmp_path,lock.fileno(),maximum_rows=1,seconds=30)
        assert len(saved['migrated'])==1 and saved['migrated'][0]['data_id']=='SMALL'
        assert saved['waiting_for_longer_idle']==1 and saved['retryable_migration_issues']==0
        assert saved['issues']==[] and large_receipt.read_bytes()==before
        with owner._db(tmp_path/'queue.sqlite3') as connection:
            connection.execute('UPDATE working_storage_failures SET retry_after=0')
        saved=migrate_local(tmp_path,lock.fileno(),seconds=30)
        assert len(saved['migrated'])==1 and saved['migrated'][0]['data_id']=='LARGE'
        assert saved['waiting_for_longer_idle']==0
    assert read_table(tmp_path/json.loads(large_receipt.read_bytes())['parquet_path'])['value'].to_pylist()==[-1,None,2]
    assert pq.read_table(large)['value'].to_pylist()==[-1,None,2]


@pytest.mark.parametrize('gate',['ready','priority','capacity'])
def test_capacity_wait_uses_new_admission_and_retries_a_daily_history_without_interrupting_priority(tmp_path,monkeypatch,gate):
    from downloader import finmind_working_storage as storage
    path,receipt=legacy_task(tmp_path,'LONG_DAILY',[-1,None]*5000)
    before=receipt.read_bytes()
    monkeypatch.setattr(storage,'background_turn_ready',lambda *_a:gate!='priority')
    monkeypatch.setattr('stockagent.data.working_parquet.admit_source_growth',
                        lambda *_a:{'state':'admitted' if gate!='capacity' else 'deferred'})
    monkeypatch.setattr(owner,'_request',lambda *_a,**_k:pytest.fail('capacity wait requested provider data'))
    with (tmp_path/'worker.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        small=migrate_local(tmp_path,lock.fileno(),maximum_rows=8192)
        assert small['waiting_for_longer_idle']==1 and small['migrated']==[]
        with owner._db(tmp_path/'queue.sqlite3') as con:
            con.execute('UPDATE working_storage_failures SET retry_after=0')
        result=storage.capacity_wait_turn(tmp_path,lock.fileno(),seconds=10)
    if gate=='ready':
        assert len(result['migrated'])==1 and result['waiting_for_longer_idle']==0
        updated=json.loads(receipt.read_bytes())
        assert updated['fetched_at_utc']==json.loads(before)['fetched_at_utc']
        assert read_table(tmp_path/updated['parquet_path'])['value'].to_pylist()==[-1,None]*5000
    else:
        assert result['migrated']==[] and receipt.read_bytes()==before
        assert result.get('yielded_to_priority') if gate=='priority' else result.get('deferred')=='physical_capacity'
    assert result['provider_calls']==0 and path.is_file()


def test_multibatch_history_yields_without_switching_receipt_and_reuses_parts(tmp_path, monkeypatch):
    from downloader import finmind_working_storage as storage
    from stockagent.data.partitioned_parquet import ParquetSource
    values = [None, -2, 1, 7] * (storage.INPUT_BATCH_ROWS // 4 + 4)
    path, receipt = legacy_task(tmp_path, 'OPTION_HISTORY', values)
    before = receipt.read_bytes()
    original = sha256_file(path)
    monkeypatch.setattr('stockagent.data.working_parquet.admit_source_growth', lambda *_a: {'state': 'admitted'})
    monkeypatch.setattr(owner, '_request', lambda *_a, **_k: pytest.fail('local turn called provider'))
    ready = iter([True, True, False])
    monkeypatch.setattr(storage, 'background_turn_ready', lambda *_a: next(ready))
    with (tmp_path / 'worker.lock').open('a+b') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        paused = storage.background_turn(tmp_path, lock.fileno(), seconds=30)
        assert paused['yielded_during_table'] and paused['migrated'] == paused['issues'] == []
        assert receipt.read_bytes() == before
        parts = set((tmp_path / 'parquet').rglob('p_*.parquet'))
        assert parts and not list((tmp_path / 'parquet').rglob('generation_*.json'))
        monkeypatch.setattr(storage, 'background_turn_ready', lambda *_a: True)
        finished = storage.background_turn(tmp_path, lock.fileno(), seconds=30)
    assert len(finished['migrated']) == 1 and finished['waiting_for_longer_idle'] == 0
    updated = json.loads(receipt.read_bytes())
    with ParquetSource(tmp_path / updated['parquet_path']) as source:
        assert source.manifest['partition_rows'] == 8192
        assert parts <= set(source.members)
        assert source.read()['value'].to_pylist() == values
    assert updated['fetched_at_utc'] == json.loads(before)['fetched_at_utc']
    assert updated['original_source_parquet']['sha256'] == sha256_file(path) == original


@pytest.mark.parametrize('priority',['none','opening','incremental','finite','us_finite'])
def test_between_batch_turn_checks_existing_due_and_finite_query_lanes(tmp_path,monkeypatch,priority):
    from datetime import timedelta
    from downloader.finmind_working_storage import background_turn_ready
    from downloader import provider_priority
    from downloader import finmind_scheduling as scheduling
    now=datetime(2026,11,16,6,50,tzinfo=UTC)
    monkeypatch.setattr(scheduling,'protected_stock_opening',lambda _now:priority=='opening')
    monkeypatch.setattr(owner,'_sponsor_delegated',lambda *_a:frozenset())
    monkeypatch.setattr(owner,'_next_task',lambda *_a,**_kw:object() if priority=='incremental' else None)
    with owner._db(tmp_path/'queue.sqlite3') as connection:
        if priority in {'finite','us_finite'}:
            provider_priority.ensure_schema(connection)
            dataset,identifier,partition,kind=(('USStockPriceMinute','AAPL','2026-11-13','id_day')
                if priority=='us_finite' else ('TaiwanExchangeRate','USD','history','id_history'))
            connection.execute('INSERT INTO tasks(dataset,data_id,partition,kind,priority,state) VALUES (?,?,?,?,?,?)',
                (dataset,identifier,partition,kind,8,'pending'))
            key=provider_priority.task_key({'dataset':dataset,'data_id':identifier,'partition':partition})
            connection.execute('INSERT INTO provider_query_intents VALUES (?,?,?,?)',
                ('test',key,(now-timedelta(minutes=1)).isoformat(),(now+timedelta(minutes=1)).isoformat()))
        assert background_turn_ready(connection,tmp_path,now)==(priority=='none')


def test_migration_preserves_source_clocks_receipts_and_never_calls_provider(tmp_path,monkeypatch):
    monkeypatch.setattr('stockagent.data.working_parquet.admit_source_growth',lambda *a:{'state':'admitted'})
    monkeypatch.setattr(owner,'_request',lambda *a,**k:pytest.fail('local migration called provider'))
    task = owner.Task('TaiwanExchangeRate','USD','history','id_history',1,'complete')
    path = tmp_path/'legacy.parquet'
    table = pa.table({'date':['2014-01-01','2014-01-02','2014-01-03'],'value':[-2.0,None,0.0]})
    pq.write_table(table,path)
    receipt_path = owner._task_receipt_path(tmp_path,task,writing=True)
    receipt_path.parent.mkdir(parents=True)
    receipt = {'dataset':task.dataset,'data_id':task.data_id,'partition':task.partition,
        'kind':task.kind,'status':'complete','rows':3,'parquet_path':path.name,
        'parquet_size_bytes':path.stat().st_size,'sha256':sha256_file(path),
        'fetched_at_utc':'2026-10-01T00:00:00+00:00','historical_point_in_time':False}
    receipt_path.write_text(json.dumps(receipt));before=path.read_bytes()
    with owner._db(tmp_path/'queue.sqlite3') as connection:
        connection.execute('INSERT INTO tasks(dataset,data_id,partition,kind,priority,state,rows,receipt_path) VALUES (?,?,?,?,?,?,?,?)',
            (task.dataset,task.data_id,task.partition,task.kind,task.priority,task.state,3,
             str(receipt_path.relative_to(tmp_path))))
    with (tmp_path/'worker.lock').open('a+b') as handle:
        fcntl.flock(handle,fcntl.LOCK_EX)
        saved = migrate_local(tmp_path,handle.fileno())
        assert len(saved['migrated']) == 1 and not saved['issues']
        assert saved['provider_calls'] == saved['data_files_removed'] == 0
        updated = json.loads(receipt_path.read_bytes())
        assert updated['fetched_at_utc'] == receipt['fetched_at_utc']
        assert read_table(tmp_path/updated['parquet_path']).equals(table)
        assert path.read_bytes() == before
        assert migrate_local(tmp_path,handle.fileno())['migrated'] == []
    with owner._db(tmp_path/'queue.sqlite3') as connection:
        plan = ' '.join(row[3] for row in connection.execute(
            "EXPLAIN QUERY PLAN SELECT rowid,receipt_path FROM tasks WHERE rowid>0 "
            "AND kind='id_history' AND receipt_path IS NOT NULL "
            "AND state IN ('complete','partial') ORDER BY rowid LIMIT 16"))
        assert 'idx_working_storage_id_history_cursor' in plan and 'SEARCH' in plan
    assert list((tmp_path/'receipt_history').rglob('*.json'))


@pytest.mark.parametrize('reuse',[True,False])
def test_storage_turn_reuses_prepared_queue_or_minimal_existing_connection_without_reinitializing(
        tmp_path,monkeypatch,reuse):
    monkeypatch.setattr('stockagent.data.working_parquet.admit_source_growth',lambda *a:{'state':'admitted'})
    legacy_task(tmp_path,'USD',[-1,None])
    prepared=owner._db(tmp_path/'queue.sqlite3') if reuse else None
    monkeypatch.setattr(owner,'_db',lambda *_a,**_kw:pytest.fail('repeated full queue initialization'))
    try:
        with (tmp_path/'worker.lock').open('a+b') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            result=migrate_local(tmp_path,lock.fileno(),seconds=30,connection=prepared)
        assert len(result['migrated'])==1 and not result['issues']
        assert result['prepared_connection_reused']==reuse
        if reuse:assert prepared.execute('SELECT 1').fetchone()==(1,)
    finally:
        if prepared is not None:prepared.close()
