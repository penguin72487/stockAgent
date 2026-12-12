from datetime import datetime,timezone
import json
import os
from types import SimpleNamespace

from stockagent.live import bar_inventory as bars,data_monitor_dashboard as dashboard
from stockagent.live.finlab_receipt_projection import ReceiptProjection
from stockagent.live.tick_inventory import _Sources


def write(path,value):
    path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(value))


def receipt(root,name='a',rows=2):
    path=root/'data_finlab/receipts'/f'{name}.json'
    value=dict(dataset='price:'+name,status='downloaded_unverified_for_pit',rows=rows,
        rows_with_values=rows,non_null_values=rows,parquet_path='datasets/'+name+'.parquet',
        source_index_dtype='object',source_rows=rows,field_columns=3,
        fetched_at_utc='2026-11-15T00:00:00+00:00',storage_layout='sparse_long_raw_columns',
        first_event_at='2026-01-01',last_event_at='2026-01-02',source_check_mode='sdk_cache_allowed',
        wide_unused_schema=['unused']*500)
    write(path,value);data=root/'data_finlab/datasets'/f'{name}.parquet';data.parent.mkdir(exist_ok=True);data.write_bytes(b'fixture')
    return path,value


def observed(root,previous=None):
    projection=ReceiptProjection();sources=_Sources(previous or {})
    # Non-date fixture: no payload reads are required for these source receipts.
    census=SimpleNamespace(collect=lambda *args,**kwargs:{})
    rows=bars._finlab(root,sources,census,receipt_projection=projection)
    return projection,sources,rows


def test_warm_projection_reuses_only_unchanged_narrow_receipts(tmp_path,monkeypatch):
    path,value=receipt(tmp_path)
    now=datetime(2026,11,15,tzinfo=timezone.utc)
    expected=dashboard._finlab_candidate_sources(tmp_path,now=now)
    first,sources,rows=observed(tmp_path)
    def forbidden(path):raise AssertionError('unchanged receipt was reread: '+str(path))
    monkeypatch.setattr(bars,'_json',forbidden)
    warm,again,new_rows=observed(tmp_path,{'version':1,'sources':sources.current})
    monkeypatch.setattr(dashboard,'_read_json_once',forbidden)
    assert dashboard._finlab_candidate_sources(tmp_path,now=now,receipt_projection=warm)==expected
    assert rows==new_rows and warm.hits==1
    assert 'wide_unused_schema' not in warm.read(path)


def test_public_reader_rechecks_replaced_inplace_new_and_removed_receipts(tmp_path):
    path,value=receipt(tmp_path);projection,_,_=observed(tmp_path)
    now=datetime(2026,11,15,tzinfo=timezone.utc)
    for operation in ('replace','inplace','add','delete'):
        if operation=='replace':
            temporary=path.with_suffix('.new');write(temporary,{**value,'rows_with_values':7});os.replace(temporary,path)
        elif operation=='inplace':
            before=path.stat();write(path,{**value,'rows_with_values':8});os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
        elif operation=='add':receipt(tmp_path,'b',3)
        else:path.unlink()
        assert dashboard._finlab_candidate_sources(tmp_path,now=now,receipt_projection=projection)==dashboard._finlab_candidate_sources(tmp_path,now=now)


def test_source_changing_during_loader_cannot_enter_shared_projection(tmp_path,monkeypatch):
    path,value=receipt(tmp_path);original=bars._json
    def racing(target):
        result=original(target)
        if target==path:write(path,{**value,'rows':9})
        return result
    monkeypatch.setattr(bars,'_json',racing)
    projection,sources,_=observed(tmp_path)
    assert projection.read(path) is None


def test_projection_returns_independent_copies_and_retires_legacy_cache_key(tmp_path):
    path,value=receipt(tmp_path)
    old='finlab-receipt-v2:'+str(path)
    previous={'version':1,'sources':{old:{'signature':[[str(path),bars._signature(path)]],'value':value}}}
    projection,sources,_=observed(tmp_path,previous)
    assert old not in sources.current
    projected=projection.read(path);projected['dataset']='corrupted caller'
    assert projection.read(path)['dataset']==value['dataset']
