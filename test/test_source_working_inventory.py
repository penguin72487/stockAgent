import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from stockagent.data.source_working_inventory import SOURCES,validate_registry,inspect_root
from stockagent.data.working_parquet import migrate_existing_tables,reference_path
from stockagent.data.partitioned_parquet import read_table


def test_every_registered_source_has_an_existing_canonical_owner():
    validate_registry()
    assert len(SOURCES) == 33
    assert all(spec.immutable_grain for spec in SOURCES.values())


def test_inventory_includes_current_rule_exports_and_mutable_partial_work(tmp_path):
    for name,relative in [('data_tw_public','state/partials/history.parquet'),
                          ('data_taifex_public_history','rules/normalized/documents.parquet')]:
        root=tmp_path/name;path=root/relative;path.parent.mkdir(parents=True)
        pq.write_table(pa.table({'raw':[None,-1]}),path)
        result=inspect_root(root)
        assert result['legacy_mutable_heads']==[relative]
        assert result['legacy_mutable_bytes']==path.stat().st_size


def test_inventory_counts_current_sources_and_local_migration_is_idempotent(tmp_path):
    root = tmp_path/'data_coinmetrics_community';root.mkdir()
    path = root/'observations.parquet'
    table = pa.table({'value':[-2.0,None,0.0]})
    pq.write_table(table,path);before=path.read_bytes()
    census = inspect_root(root)
    assert census['legacy_mutable_heads'] == [path.name]
    result = migrate_existing_tables([path],source_identity={'provider':'test','contract':'local_working_migration_v1'})
    assert len(result['migrated']) == 1 and not result['issues']
    assert result['provider_calls'] == result['data_files_removed'] == 0
    assert path.read_bytes() == before and read_table(path).equals(table)
    reference = reference_path(path).read_bytes()
    assert migrate_existing_tables([path],source_identity={'provider':'test'})['migrated'] == []
    assert reference_path(path).read_bytes() == reference
    census = inspect_root(root,verify=True)
    assert census['incremental_heads'] == census['member_graphs_verified'] == 1
    assert not census['legacy_mutable_heads']


def test_bounded_conversion_continues_past_previously_migrated_heads(tmp_path,monkeypatch):
    import stockagent.data.source_working_inventory as inventory
    import fcntl
    monkeypatch.setattr(inventory,'REPO',tmp_path)
    root = tmp_path/'data_coinmetrics_community'; root.mkdir()
    for name in ('a','b','c'):
        pq.write_table(pa.table({'value':[-1,None,2]}),root/f'{name}.parquet')
    with (root/'.download.lock').open('a+') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        for _ in range(3):
            result = inventory.migrate_after_collector(root,'coinmetrics',limit=1,seconds=30)
            assert len(result['migrated']) == 1 and not result['issues']
    assert inspect_root(root)['incremental_heads'] == 3


def test_local_maintenance_yields_to_the_existing_provider_lock(tmp_path,monkeypatch):
    import fcntl
    import stockagent.data.source_working_inventory as inventory
    from scripts.migrate_source_working_storage import convert
    monkeypatch.setattr(inventory,'REPO',tmp_path)
    root = tmp_path/'data_coinmetrics_community'; root.mkdir()
    path = root/'observations.parquet'; table = pa.table({'value':[-1,None,2]})
    pq.write_table(table,path); before = path.read_bytes()
    with (root/'.download.lock').open('a+') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        assert convert(root)['state'] == 'original_owner_busy'
        assert not reference_path(path).exists() and path.read_bytes() == before
    result = convert(root)
    assert result['migrated'] == 1 and result['provider_calls'] == result['source_files_removed'] == 0
    assert read_table(path).equals(table) and path.read_bytes() == before


def test_local_maintenance_never_creates_an_unmounted_placeholder(tmp_path):
    from scripts.migrate_source_working_storage import convert
    root = tmp_path/'data_coinmetrics_community'
    assert convert(root)['state'] == 'deferred'
    assert not root.exists()


def test_finmind_census_reads_current_receipts_without_changing_the_queue(tmp_path):
    import sqlite3
    from stockagent.data.source_working_inventory import inspect_finmind_receipts
    from stockagent.data.working_parquet import store_table
    root = tmp_path/'data_finmind/complement'; root.mkdir(parents=True)
    db = root/'queue.sqlite3'
    with sqlite3.connect(db) as connection:
        connection.execute('CREATE TABLE tasks(kind,state,receipt_path)')
        for name,native in (('old',False),('new',True)):
            path = root/f'{name}.parquet'; table = pa.table({'value':[-1,None]})
            if native:
                path = Path(store_table(path,table,source_identity={'provider':'finmind'})['source_path'])
            else:
                pq.write_table(table,path)
            receipt = root/f'{name}.json'
            receipt.write_text(json.dumps({'parquet_path':path.relative_to(root).as_posix()}))
            connection.execute('INSERT INTO tasks VALUES (?,?,?)',('id_history','complete',receipt.name))
        connection.execute('INSERT INTO tasks VALUES (?,?,?)',('day','complete','not-a-current-table.json'))
    before = db.read_bytes()
    result = inspect_finmind_receipts(root.parent)
    assert result['mutable_heads'] == result['receipt_candidates'] == 2
    assert result['incremental_heads'] == result['legacy_mutable_head_count'] == 1
    assert result['provider_calls'] == result['queue_task_mutations'] == 0
    assert not result['issues'] and db.read_bytes() == before
