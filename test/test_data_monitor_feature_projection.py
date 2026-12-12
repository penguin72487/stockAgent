import json
import hashlib
import sqlite3
from pathlib import Path

import pytest

from stockagent.live.data_monitor_feature_projection import FeatureProjectionStore, load_feature_projection
from stockagent.live.data_monitor_feature_pages import FeaturePageIndex
from stockagent.live.data_monitor_dashboard import build_data_monitor_feature_inventory
from stockagent.live.data_monitor_inventory import FeatureDataset


def raw(owner, names=('A', 'B'), total=1):
    d = FeatureDataset(owner, total, total, 'a'*32, {}, {}, {'first':'2026-01-01','last':'2026-11-14','bounds_state':'verified'})
    return d._render_rows({name:dict(types={'double'}, files_with_field=1, rows_with_field=2,
                                    non_null_known_files=1, verified_non_null=1) for name in names})


def context(owner, total=1, fields=2):
    return dict(dataset_id=owner, files_total=total, valid_files=total, fields=fields,
                source_observation_root='a'*32, first='2026-01-01',last='2026-11-14',bounds_state='verified',
                metadata=['測試','FinLab','tw_stock','跨市場／其他'])


def full(rows, total=1):
    return build_data_monitor_feature_inventory(Path('.'),
        monitor_status={'generated_at_utc':'now','sources':[dict(id='owner',title='測試',provider='FinLab',market_category='tw_stock')]},
        inventory=dict(rows=rows, datasets_with_schema=1,datasets_total=1,files_with_schema=total,files_total=total,state='verified',basis='source'))


def test_factored_context_changes_do_not_rewrite_field_facts(tmp_path):
    output=tmp_path/'features.json'
    expected=full(raw('owner'))
    header={k:v for k,v in expected.items() if k!='rows'}
    with FeatureProjectionStore(output) as store:
        first=store.publish(header, {'owner':context('owner')}, {'owner':(raw('owner'),[])}, abi='test')
        index=load_feature_projection(output)
        assert index.materialize()==expected
        # Only the shared context changed: every public files_total is fresh,
        # and no per-field encoded fact is read or written by the publisher.
        expected=full(raw('owner',total=2), total=2)
        header={k:v for k,v in expected.items() if k!='rows'}
        second=store.publish(header, {'owner':context('owner',total=2)}, {}, abi='test')
        assert second['field_rows_written']==0
        assert load_feature_projection(output).materialize()==expected
        assert index.materialize()==full(raw('owner'))
        assert first['generation'] < second['generation']


def test_streamed_full_readback_preserves_all_public_values_bytes_and_unicode_order(tmp_path):
    names=tuple(sorted([f'F{i:05}' for i in range(1800)]+['中文','\\quote"','\n','😀','é']))
    output=tmp_path/'features.json';expected=full(raw('owner',names=names))
    with FeatureProjectionStore(output) as store:
        store.publish({k:v for k,v in expected.items() if k!='rows'},
                      {'owner':context('owner',fields=len(names))},{'owner':(raw('owner',names=names),[])},abi='test')
    actual=load_feature_projection(output).materialize()
    assert json.dumps(actual,ensure_ascii=False,separators=(',',':'))==json.dumps(expected,ensure_ascii=False,separators=(',',':'))


@pytest.mark.parametrize('rows_in_header',[False,True])
def test_streamed_json_keeps_exact_bytes_without_a_complete_decoded_graph(tmp_path,monkeypatch,rows_in_header):
    from stockagent.live import data_monitor_feature_projection as module
    names=tuple(sorted([f'F{i:05}' for i in range(1800)]+['中文','\\quote"','\n','😀','é']))
    output=tmp_path/'features.json';expected=full(raw('owner',names=names))
    header={k:v for k,v in expected.items() if k!='rows'}
    if rows_in_header:header={'rows':['discarded legacy header value'],**header}
    with FeatureProjectionStore(output) as store:
        store.publish(header,{'owner':context('owner',fields=len(names))},
                      {'owner':(raw('owner',names=names),[])},abi='test')
    index=load_feature_projection(output)
    reference=module._encode(index.materialize())
    def forbidden(self):raise AssertionError('complete decoded graph allocated')
    monkeypatch.setattr(module.FactoredFeatureIndex,'materialize',forbidden)
    assert index.materialize_body()==reference
    assert module.read_feature_snapshot(output).body==reference+b'\n'


def test_streamed_json_rejects_a_late_corrupt_field(tmp_path):
    names=tuple(f'F{i:05}' for i in range(1200));output=tmp_path/'features.json'
    expected=full(raw('owner',names=names))
    with FeatureProjectionStore(output) as store:
        store.publish({k:v for k,v in expected.items() if k!='rows'},
            {'owner':context('owner',fields=len(names))},{'owner':(raw('owner',names=names),[])},abi='test')
        store.connection.execute("UPDATE facts SET body=? WHERE field='F01199'",(b'{}',));store.connection.commit()
        with pytest.raises(ValueError):load_feature_projection(output).materialize_body()


@pytest.mark.parametrize('query', ['', 'a', '測試', 'FINLAB', 'never'])
@pytest.mark.parametrize('offset', [0, 1, 9])
def test_sql_pages_preserve_complete_legacy_page_contract(tmp_path, query, offset):
    output=tmp_path/'features.json';expected=full(raw('owner'))
    header={k:v for k,v in expected.items() if k!='rows'}
    with FeatureProjectionStore(output) as store:
        store.publish(header, {'owner':context('owner')}, {'owner':(raw('owner'),[])}, abi='test')
    index=load_feature_projection(output)
    oracle=FeaturePageIndex.from_payload(expected,source_signature=index.source_signature)
    got=index.page(offset=offset,limit=1,search=query)
    assert got==oracle.page(offset=offset,limit=1,search=query)


def test_delta_delete_new_field_and_failed_publication_preserve_old_generation(tmp_path, monkeypatch):
    import stockagent.live.data_monitor_feature_projection as module
    output=tmp_path/'features.json';expected=full(raw('owner'))
    with FeatureProjectionStore(output) as store:
        store.publish({k:v for k,v in expected.items() if k!='rows'}, {'owner':context('owner')}, {'owner':(raw('owner'),[])}, abi='test')
        old=load_feature_projection(output);body=output.read_bytes()
        expected=full(raw('owner',names=('B','C')))
        header={k:v for k,v in expected.items() if k!='rows'}
        publish=module.atomic_write_bytes
        monkeypatch.setattr(module,'atomic_write_bytes',lambda *a,**k: (_ for _ in ()).throw(OSError('interrupt')))
        with pytest.raises(OSError):
            store.publish(header, {'owner':context('owner')}, {'owner':(raw('owner',names=('C',)),['A'])}, abi='test')
        assert output.read_bytes()==body and old.materialize()==full(raw('owner'))
        monkeypatch.setattr(module,'atomic_write_bytes',publish)
        store.publish(header, {'owner':context('owner')}, {}, abi='test')
        assert load_feature_projection(output).materialize()==expected
        assert old.materialize()==full(raw('owner'))


def test_descriptor_and_row_corruption_never_trigger_full_rebuild(tmp_path):
    output=tmp_path/'features.json';expected=full(raw('owner'))
    with FeatureProjectionStore(output) as store:
        store.publish({k:v for k,v in expected.items() if k!='rows'}, {'owner':context('owner')}, {'owner':(raw('owner'),[])}, abi='test')
        store.connection.execute("UPDATE facts SET body=? WHERE field='A'",(b'{}',));store.connection.commit()
        with pytest.raises(ValueError): load_feature_projection(output).materialize()
    descriptor=json.loads(output.read_bytes());descriptor['generation_sha256']='0'*64
    output.write_text(json.dumps(descriptor))
    with pytest.raises(ValueError): load_feature_projection(output).materialize()


def test_legacy_layout_reader_is_retained_without_rewriting_its_database(tmp_path):
    from stockagent.live.data_monitor_feature_projection import APPLICATION_ID, FORMAT
    output=tmp_path/'features.json';expected=full(raw('owner'))
    parent=tmp_path/'.features.json.projection-cache';parent.mkdir(mode=0o700)
    path=parent/'public.sqlite3'
    with sqlite3.connect(path) as c:
        c.executescript(f'PRAGMA application_id={APPLICATION_ID};PRAGMA user_version=1;'
            'CREATE TABLE generations(id INTEGER PRIMARY KEY,body BLOB,sha256 TEXT);'
            'CREATE TABLE facts(owner TEXT,field TEXT,start INTEGER,end INTEGER,body BLOB,sha256 TEXT,PRIMARY KEY(owner,field,start));')
        info=path.stat()
        doc=dict(format=FORMAT,header={k:v for k,v in expected.items() if k!='rows'},owners={'owner':context('owner')},
            database_identity=[info.st_dev,info.st_ino],schema_version=c.execute('PRAGMA schema_version').fetchone()[0])
        body=json.dumps(doc,separators=(',',':')).encode();digest=hashlib.sha256(body).hexdigest()
        c.execute('INSERT INTO generations VALUES(1,?,?)',(body,digest))
        from stockagent.live.data_monitor_feature_projection import FACT_KEYS
        for row in raw('owner'):
            body=json.dumps({k:row[k] for k in FACT_KEYS},separators=(',',':')).encode()
            c.execute('INSERT INTO facts VALUES(?,?,1,NULL,?,?)',('owner',row['field'],body,hashlib.sha256(body).hexdigest()))
    output.write_text(json.dumps(dict(format=FORMAT,schema_version=2,read_only=True,production_control_possible=False,
        generation=1,generation_sha256=digest,fields=2)))
    before=path.read_bytes()
    assert load_feature_projection(output).materialize()==expected
    assert path.read_bytes()==before


def test_reader_snapshot_does_not_block_publisher_and_history_is_incrementally_retired(tmp_path):
    output=tmp_path/'features.json';expected=full(raw('owner'));header={k:v for k,v in expected.items() if k!='rows'}
    with FeatureProjectionStore(output) as store:
        store.publish(header,{'owner':context('owner')},{'owner':(raw('owner'),[])},abi='test')
        old=load_feature_projection(output)
        with old._view() as (reader,_doc):
            store.connection.execute('PRAGMA busy_timeout=0')
            store.publish(header,{'owner':context('owner')},{},abi='test')
            assert reader.execute('SELECT COUNT(*) FROM facts WHERE start<=1 AND (end IS NULL OR end>1)').fetchone()[0]==2
        for count in range(12):
            rows=raw('owner');rows[0]['verified_partial_non_null']=count
            store.publish(header,{'owner':context('owner')},{'owner':(rows[:1],[])},abi='test')
        assert store.connection.execute('SELECT COUNT(*) FROM facts').fetchone()[0] <= 7
        assert load_feature_projection(output).materialize()['rows'][0]['verified_partial_non_null']==11


def test_offline_consumers_keep_actual_source_hash_and_full_logical_values(tmp_path):
    from stockagent.live.data_monitor_feature_projection import read_feature_snapshot
    from scripts.build_tej_smart_wizard_inventory import local_features
    from scripts.prepare_tw_day_trade_feature_catalog import monitor_rows
    output=tmp_path/'artifacts/live/data_monitor/feature_inventory.json';expected=full(raw('owner'))
    with FeatureProjectionStore(output) as store:
        store.publish({k:v for k,v in expected.items() if k!='rows'}, {'owner':context('owner')}, {'owner':(raw('owner'),[])},abi='test')
    snapshot=read_feature_snapshot(output)
    assert json.loads(snapshot.body)==expected
    assert snapshot.source_sha256==hashlib.sha256(output.read_bytes()).hexdigest()
    assert snapshot.source_sha256!=hashlib.sha256(snapshot.body).hexdigest()
    assert len(monitor_rows(json.loads(snapshot.body)))==2
    rows,evidence=local_features(tmp_path)
    assert rows==[]  # FinLab wide security axes retain their original exclusion.
    assert evidence[-1]['sha256']==snapshot.source_sha256
    assert evidence[-1]['excluded_finlab_instrument_axis_rows']==2


def test_legacy_explicit_read_preserves_exact_bytes_and_changed_export_is_rejected(tmp_path,monkeypatch):
    import stockagent.live.data_monitor_feature_projection as module
    output=tmp_path/'features.json'
    original=b'{"schema_version":1,"rows": []}\n'
    output.write_bytes(original)
    read=module.read_feature_snapshot(output)
    assert read.body==original and read.representation=='legacy_json'
    expected=full(raw('owner'))
    with FeatureProjectionStore(output) as store:
        store.publish({k:v for k,v in expected.items() if k!='rows'}, {'owner':context('owner')}, {'owner':(raw('owner'),[])},abi='test')
    materialize=module.FactoredFeatureIndex.materialize_body
    def moving(index):
        result=materialize(index)
        output.write_bytes(b'changed')
        return result
    monkeypatch.setattr(module.FactoredFeatureIndex,'materialize_body',moving)
    with pytest.raises(ValueError,match='changed during export'):module.read_feature_snapshot(output)
