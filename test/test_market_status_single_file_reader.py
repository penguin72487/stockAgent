"""Single-file optimization cannot skip official-row or receipt validation."""

from datetime import date, datetime
import hashlib
import json
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest

from stockagent.live import market_status as status


def test_single_file_reader_preserves_every_selected_column_and_row(tmp_path, monkeypatch):
    path = tmp_path / 'sessions.parquet'
    pl.DataFrame({'date': [date(2018, 12, 22), date(2018, 12, 24)],
        'opening_index': [100.0, 101.0], 'highest_index': [102.0, 103.0],
        'lowest_index': [99.0, 100.0], 'closing_index': [101.0, 102.0]}).write_parquet(path)
    columns = ['date', 'opening_index', 'highest_index', 'lowest_index', 'closing_index']
    expected = pq.read_table(path, columns=columns)
    monkeypatch.setattr(pq, 'read_table', lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError('dataset reader called for a pinned file')))
    observed = status._read_verified_single_parquet_file(path, columns=columns)
    assert observed.equals(expected)


def test_receipt_sha_and_duplicate_day_still_fail_closed(tmp_path):
    path = tmp_path / status.TW_ACTUAL_SESSION_NAME
    rows = {'date': [date(2018, 12, 22), date(2018, 12, 22)],
        'opening_index': [100.0, 101.0], 'highest_index': [102.0, 103.0],
        'lowest_index': [99.0, 100.0], 'closing_index': [101.0, 102.0]}
    pl.DataFrame(rows).write_parquet(path)
    summary = {'dataset': 'twse_taiex_ohlc', 'source': 'TWSE',
        'source_product': 'indicesReport/MI_5MINS_HIST',
        'coverage_complete': True, 'replacement_promoted': True,
        'failed_count': 0, 'unresolved_month_count': 0,
        'effective_start_date': '2018-12-22', 'effective_end_date': '2018-12-24',
        'output_rows': 2, 'output_receipt': {'size': path.stat().st_size,
            'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}}
    metadata = path.with_suffix('.summary.json')
    metadata.write_text(json.dumps(summary))
    observed = datetime.fromisoformat('2018-12-25T09:00:00+08:00')
    assert status.tw_stock_day_decision(date(2018, 12, 22), parquet_root=tmp_path,
        observed=observed).status == 'unknown'
    summary['output_receipt']['sha256'] = 'unverified'
    metadata.write_text(json.dumps(summary))
    assert status.tw_stock_day_decision(date(2018, 12, 22), parquet_root=tmp_path,
        observed=observed).status == 'unknown'


@pytest.mark.parametrize('legacy',[False,True])
@pytest.mark.parametrize('damage',[None,'member','missing_lineage','receipt','ambiguous'])
def test_current_partitioned_calendar_preserves_legacy_and_rechecks_cached_members(tmp_path,monkeypatch,legacy,damage):
    from stockagent.data.working_parquet import store_table,byte_object_receipt
    monkeypatch.setattr('stockagent.data_sync.cache_capacity.acquisition_dispatch_status',
                        lambda *_a,**_k:{'state':'admitted'})
    path=tmp_path/status.TW_ACTUAL_SESSION_NAME
    table=pl.DataFrame({'date':[date(2018,12,22),date(2018,12,24)],
        'opening_index':[100.,101.],'highest_index':[102.,103.],
        'lowest_index':[99.,100.],'closing_index':[101.,102.]}).to_arrow()
    if legacy:pq.write_table(table.slice(1),path)
    old=path.read_bytes() if legacy else None
    store_table(path,table,source_identity={'provider':'test'},partition_rows=1)
    receipt=byte_object_receipt(path)
    receipt['path']=str(Path(receipt['path']).relative_to(tmp_path))
    summary={'dataset':'twse_taiex_ohlc','source':'TWSE','source_product':'indicesReport/MI_5MINS_HIST',
        'coverage_complete':True,'replacement_promoted':True,'failed_count':0,'unresolved_month_count':0,
        'effective_start_date':'2018-12-22','effective_end_date':'2018-12-24','output_rows':2,'output_receipt':receipt}
    metadata=path.with_suffix('.summary.json');metadata.write_text(json.dumps(summary))
    observed=datetime.fromisoformat('2018-12-25T09:00:00+08:00')
    def decision():return status.tw_stock_day_decision(date(2018,12,22),parquet_root=tmp_path,observed=observed)
    assert decision().status=='actual_open'
    if damage=='member':
        member=tmp_path/receipt['source_byte_lineage']['files'][1]['path'];member.write_bytes(b'corrupt member')
    elif damage=='missing_lineage':
        receipt.pop('source_byte_lineage');metadata.write_text(json.dumps(summary))
    elif damage=='receipt':
        receipt['sha256']='mismatched';metadata.write_text(json.dumps(summary))
    elif damage=='ambiguous':
        path.with_name(path.name+'.manifest.json').write_text('{}')
    assert decision().status==('actual_open' if damage is None else 'unknown')
    assert path.read_bytes()==old if legacy else not path.exists()
