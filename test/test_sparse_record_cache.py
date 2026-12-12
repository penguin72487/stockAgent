import copy
import sqlite3

import pytest

from stockagent.live import data_monitor_record_store as store


def payload():
    return dict(version=10,feature_revision='a'*32,schemas={'s':[['date','date32'],['x','int64']]},
        dataset_memberships={},datasets={},files={str(i):dict(size=i,mtime_ns=i,file_identity=[1,i,i,i,i],
        stats=dict(count=i+1,first='2026-01-01',last='2026-01-02',time_column='date',schema_id='s',non_null=[i+1,i]))
        for i in range(1200)})


def test_sparse_cache_reads_only_requested_headers_stats_and_schema_fields(tmp_path):
    path=tmp_path/'record_inventory_cache.json';value=payload()
    store._create(path,value,version=4)
    with store.SparseRecordCache(path) as sparse:
        statements=[];sparse.connection.set_trace_callback(statements.append)
        sparse.prefetch(['0','17','missing'])
        assert sparse.files['0']==value['files']['0'] and sparse.files['17']==value['files']['17']
        assert sparse.files.get('missing') is None
        assert list(sparse.schemas['s'])==value['schemas']['s']
        assert sparse.metrics['file_rows_read']==2 and sparse.metrics['stats_rows_read']==2
        assert sparse.metrics['schema_rows_read']==1 and sparse.metrics['schema_fields_read']==2
        assert not any('SELECT id,name,dtype FROM schema_fields' in q and 'WHERE' not in q for q in statements)
        assert not any('FROM files ORDER BY' in q or 'FROM footer_stats ORDER BY' in q for q in statements)


def test_sparse_cache_transaction_keeps_full_readback_and_rollback(tmp_path):
    path=tmp_path/'record_inventory_cache.json';value=payload();store._create(path,value,version=4)
    updated=copy.deepcopy(value);updated['files']['17']['stats']['count']=2**90
    updated['schemas']['new']=[['新欄位','float64']]
    updated['files']['new']={'size':2,'stats':dict(count=3,schema_id='new',non_null=[None])}
    del updated['files']['0'];updated['datasets']={'g':{'count':2**90}}
    with store.SparseRecordCache(path) as sparse:
        sparse.connection.execute('BEGIN IMMEDIATE')
        sparse.write_files({'0':None,'17':updated['files']['17'],'new':updated['files']['new']})
        sparse.write_schemas({'new':updated['schemas']['new']})
        sparse.write_metadata(updated)
        sparse.connection.commit();sparse.seal()
        assert sparse.files['17']==updated['files']['17']
        assert store.read_record_cache(path)==updated
        sparse.connection.execute('BEGIN IMMEDIATE');sparse.write_files({'17':None});sparse.connection.rollback()
    assert store.read_record_cache(path)==updated


def test_sparse_footer_corruption_is_not_an_empty_row(tmp_path):
    path=tmp_path/'record_inventory_cache.json';store._create(path,payload(),version=4)
    with sqlite3.connect(store.cache_file(path)) as c:
        c.execute('UPDATE footer_stats SET body=? WHERE key=(SELECT stats_key FROM files WHERE path=?)',(b'{}','1'))
    with store.SparseRecordCache(path) as sparse:
        with pytest.raises(ValueError,match='stats'):
            sparse.files['1']
