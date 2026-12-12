from datetime import date, datetime
import json
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from downloader.artifact_io import sha256_file
from scripts.audit_finlab_futures_minutes import audit_partition, clock_candidates, compare_session, official_sessions
from scripts.build_finlab_futures_clock_candidates import gap_keys, verified_windows
from scripts.download_finlab_intraday import _partition_paths
from stockagent.data.finlab_futures_sdk import normalize_finlab_futures_minutes


DAY = date(2026, 9, 10)
KEY = 'tw_futures_minute:BTF_202706'


def frame():
    return pl.DataFrame({'stock_id': ['BTF_202706'] * 2, 'trade_date': [str(DAY)] * 2,
        'timestamp': [datetime(2026, 9, 10, 8, 45, tzinfo=ZoneInfo('Asia/Taipei')),
                      datetime(2026, 9, 10, 9, 0, tzinfo=ZoneInfo('Asia/Taipei'))],
        'session': ['regular'] * 2, 'open': [100., 110.], 'high': [105., 110.],
        'low': [100., 110.], 'close': [105., 110.], 'volume': [2, 1]})


def test_left_labelled_minute_cannot_leak_into_its_own_decision_clock():
    result = clock_candidates(frame(), DAY)
    assert result['0845']['closed_positive_minutes'] == 0
    assert result['0845']['session_first_open_from_closed_bar'] is None
    assert result['0900']['closed_positive_minutes'] == 1
    assert result['0900']['session_first_open_from_closed_bar'] == 100.
    assert clock_candidates(frame().filter(pl.col('volume') < 0), DAY)['0900']['session_first_open_from_closed_bar'] is None


def test_volume_differences_stay_visible_without_assuming_spread_conversion():
    official = {'volume': 4, 'spread_order_volume': 1, 'open': 100., 'high': 110.,
                'low': 100., 'close': 110., 'source_file': 'original', 'source_sha256': 'a' * 64}
    result = compare_session(frame(), [official])
    assert result['state'] == 'daily_volume_differs'
    assert result['minute_volume_contracts'] == 3
    assert result['official_volume_contracts'] == 4
    assert compare_session(frame(), [])['state'] == 'official_session_not_observed'
    with pytest.raises(ValueError, match='ambiguous official'):
        compare_session(frame(), [official, official])


def test_official_session_projection_reads_sealed_parts_and_preserves_ambiguity(tmp_path):
    from stockagent.data.ordered_parquet_stream import write_ordered_stream
    from stockagent.data_sync.cache_capacity import GenerationWriteBudget

    row = {'date': DAY, 'product': 'BTF', 'contract': '202706', 'session': '一般',
           'volume': 3, 'spread_order_volume': 1, 'open': 100., 'high': 110.,
           'low': 100., 'close': 110., 'source_file': 'official.csv', 'source_sha256': 'a' * 64}
    daily = pl.DataFrame([row, row, {**row, 'session': '盤後'}, {**row, 'contract': '202709'}])
    flat = tmp_path / 'flat.parquet'
    daily.write_parquet(flat)
    table = daily.to_arrow()
    with GenerationWriteBudget(32 * 1024**2) as budget:
        manifest = write_ordered_stream(table.to_batches(max_chunksize=2), table.schema,
            tmp_path / 'daily.parquet.manifest.json', partition_rows=2,
            source_identity={'dataset': 'test_futures_daily'}, write_budget=budget)

    selected = [(KEY, DAY)]
    expected = {(DAY, 'BTF', '202706', '一般'): [row, row],
                (DAY, 'BTF', '202706', '盤後'): [{**row, 'session': '盤後'}]}
    for source in (flat, manifest['immutable_manifest']):
        assert official_sessions(source, selected) == expected


def test_gap_rebind_preserves_generation_and_rejects_two_generations_for_the_same_source():
    first = 'BTF:202706@2027-06-16#generation=3'
    scope = {'contract': 'derivatives_v22_clock_gap_crosscheck_v1',
        'identity': 'trade_date_and_corporate_generation_physical_instance', 'gap_count': 1,
        'intersecting_count': 0, 'intersections': [],
        'uncovered_contract_day_keys': [[str(DAY), first, 'index_future', 'BTF', '202706']]}
    assert gap_keys(scope) == {(DAY, 'BTF', '202706'): (first, 'index_future')}
    scope.update(gap_count=2, intersecting_count=1,
                 intersections=[[str(DAY), 'BTF:202706@unsettled#generation=0', 'index_future']])
    with pytest.raises(ValueError, match='ambiguous dated futures identity'):
        gap_keys(scope)


def test_verified_windows_skip_the_first_closed_minute_after_each_decision():
    instance = 'BTF:202706@unsettled#generation=0'
    minutes = pl.DataFrame({'date': [DAY] * 4, 'physical_contract': [instance] * 4,
        'minute': [526, 527, 541, 542], 'vwap': [98., 101., 110., 120.],
        'volume': [5., 1., 2., 3.], 'source_file_sha256': ['a' * 64] * 4})
    actual = verified_windows(minutes)
    one = actual.filter(pl.col('window_minutes') == 1).select('decision_time', 'entry_quote', 'entry_volume')
    assert one.rows() == [('08:45', 101., 1.), ('09:00', 120., 3.)]
    assert actual['physical_contract'].unique().to_list() == [instance]
    empty = verified_windows(minutes.head(0))
    assert empty.is_empty() and empty.schema == actual.schema


@pytest.mark.parametrize('fault', [None, 'payload', 'wrong_month', 'fractional_contracts'])
def test_native_receipt_readback_and_key_checks(tmp_path, fault):
    root = tmp_path.resolve()
    f = frame()
    if fault == 'wrong_month':
        f = f.with_columns(pl.lit('BTF_202709').alias('stock_id'))
    elif fault == 'fractional_contracts':
        f = f.with_columns(pl.lit(1.5).alias('volume'))
    payload = root / 'intraday/objects/object.parquet'
    payload.parent.mkdir(parents=True)
    f.write_parquet(payload)
    receipt = _partition_paths(root, KEY, DAY)[0]
    receipt.parent.mkdir(parents=True)
    receipt.write_text(json.dumps({'dataset': KEY, 'trade_date': str(DAY),
        'status': 'downloaded_unverified_for_pit', 'rows': f.height,
        'source_contract': 'finlab_futures_contract_month_minute_v1',
        'source_grain': 'futures_contract_month_trade_day_left_labelled_minute',
        'raw_volume_unit': 'contracts', 'volume_scope': 'outright_only',
        'source_checked_at_utc': '2026-11-15T14:00:00+00:00',
        'parquet_path': str(payload.relative_to(root)), 'parquet_size_bytes': payload.stat().st_size,
        'sha256': sha256_file(payload)}))
    if fault == 'payload':
        payload.write_bytes(b'corrupt')
    if fault:
        with pytest.raises(ValueError):
            audit_partition(root, KEY, DAY, {})
    else:
        result = audit_partition(root, KEY, DAY, {})
        assert result['status'] == 'native_source_verified'
        assert result['sessions']['regular']['state'] == 'official_session_not_observed'


def test_recovery_preserves_native_vwap_and_observes_the_right_boundary():
    source = frame().with_columns(pl.Series('vwap', [102.123456789, 110.]))
    result, stats = normalize_finlab_futures_minutes(source, key=KEY, day=DAY,
        physical_contract='BTF:202706', source_sha256='a'*64, asset_class='index_future')
    assert result['minute'].to_list() == [526, 541]
    assert result['vwap'].to_list() == [102.123456789, 110.]
    assert result.filter(pl.col('minute') <= 540)['volume'].sum() == 2
    assert stats['clock_contract'] == 'finlab_exact_month_closed_minute_recovery_v1'
    # Changing an uncompleted 09:00 bar cannot change the 09:00 input.
    changed = source.with_columns(pl.when(pl.col('timestamp').dt.minute() == 0)
        .then(109.).otherwise(pl.col('vwap')).alias('vwap'))
    changed = changed.with_columns(pl.min_horizontal('vwap','low').alias('low'))
    later, _ = normalize_finlab_futures_minutes(changed, key=KEY, day=DAY,
        physical_contract='BTF:202706', source_sha256='b'*64, asset_class='index_future')
    assert result.filter(pl.col('minute') <= 540)['vwap'].equals(later.filter(pl.col('minute') <= 540)['vwap'])


def test_close_boundary_and_night_never_become_regular_session_fills():
    source = frame().head(1).with_columns(pl.lit(datetime(2026,9,10,13,45,
        tzinfo=ZoneInfo('Asia/Taipei'))).alias('timestamp'), pl.lit(102.).alias('vwap'))
    night = frame().head(1).with_columns(pl.lit(datetime(2026,9,9,23,0,
        tzinfo=ZoneInfo('Asia/Taipei'))).alias('timestamp'), pl.lit('after_hours').alias('session'),
        pl.lit(102.).alias('vwap'))
    result, stats = normalize_finlab_futures_minutes(pl.concat([source,night]), key=KEY, day=DAY,
        physical_contract='BTF:202706', source_sha256='a'*64, asset_class='index_future')
    assert result.is_empty() and stats['excluded_close_boundary_volume'] == 2
    with pytest.raises(ValueError, match='exact physical month'):
        normalize_finlab_futures_minutes(source, key=KEY, day=DAY,
            physical_contract='BTF:202709', source_sha256='a'*64, asset_class='index_future')


def test_native_vwap_roundoff_is_preserved_without_clipping_or_masking_real_errors():
    import math
    raw_vwap = math.nextafter(100., float('inf'))
    source = frame().head(1).with_columns(pl.lit(100.).alias('high'), pl.lit(100.).alias('close'),
                                        pl.lit(raw_vwap).alias('vwap'))
    result, _ = normalize_finlab_futures_minutes(source, key=KEY, day=DAY,
        physical_contract='BTF:202706', source_sha256='a'*64, asset_class='index_future')
    assert result['vwap'].item() == raw_vwap
    with pytest.raises(ValueError, match='VWAP'):
        normalize_finlab_futures_minutes(source.with_columns(pl.lit(100.00001).alias('vwap')),
            key=KEY, day=DAY, physical_contract='BTF:202706', source_sha256='a'*64,
            asset_class='index_future')


@pytest.mark.parametrize('fault', ['missing_vwap','invalid_vwap','fractional_volume','outside_session','off_grid'])
def test_recovery_refuses_unproved_prices_or_quantities(fault):
    source = frame().with_columns(pl.lit(102.).alias('vwap'))
    if fault == 'missing_vwap': source = source.drop('vwap')
    elif fault == 'invalid_vwap': source = source.with_columns(pl.lit(float('nan')).alias('vwap'))
    elif fault == 'fractional_volume': source = source.with_columns(pl.lit(1.5).alias('volume'))
    elif fault == 'outside_session': source = source.with_columns(pl.lit(datetime(2026,9,10,8,0,
        tzinfo=ZoneInfo('Asia/Taipei'))).alias('timestamp')).head(1)
    elif fault == 'off_grid': source = source.with_columns(pl.lit(110.123).alias('high'))
    with pytest.raises(ValueError):
        normalize_finlab_futures_minutes(source, key=KEY, day=DAY,
            physical_contract='BTF:202706', source_sha256='a'*64, asset_class='index_future')


@pytest.mark.parametrize('fault', [None, 'wrong_official_volume','bad_payload','missing_receipt'])
def test_native_finlab_repair_is_explicit_and_preserves_source_pins(tmp_path, fault):
    from stockagent.data.tw_stock_futures_repair import ExactMinuteRecovery
    from stockagent.data.tw_stock_futures_history import MINUTE_SCHEMA, _reuse_verified_contract
    f = frame().with_columns(pl.Series('vwap', [102.123456789,110.]))
    payload = tmp_path/'intraday/objects/native.parquet';payload.parent.mkdir(parents=True)
    f.write_parquet(payload)
    receipt = _partition_paths(tmp_path, KEY, DAY)[0];receipt.parent.mkdir(parents=True)
    receipt.write_text(json.dumps({'dataset':KEY,'trade_date':str(DAY),
        'status':'downloaded_unverified_for_pit','rows':f.height,
        'source_contract':'finlab_futures_contract_month_minute_v1',
        'source_grain':'futures_contract_month_trade_day_left_labelled_minute',
        'raw_volume_unit':'contracts','volume_scope':'outright_only',
        'parquet_path':str(payload.relative_to(tmp_path)),'parquet_size_bytes':payload.stat().st_size,
        'sha256':sha256_file(payload)}))
    fact = {'date':DAY,'physical_contract':'BTF:202706','official_reason':'outright_volume',
        'official_volume':3,'outright_volume':4 if fault == 'wrong_official_volume' else 3,
        'official_day_sources':'["pinned-original"]','official_high':'110','official_low':'100'}
    row = {'date':DAY,'physical_contract':'BTF:202706','asset_class':'index_future'}
    if fault == 'bad_payload': payload.write_bytes(b'corrupt')
    elif fault == 'missing_receipt': receipt.unlink()
    bars = pl.DataFrame(schema=MINUTE_SCHEMA)
    # Existing configurations do not acquire an implicit second source.
    no_opt_in = ExactMinuteRecovery(None,pl.DataFrame([fact]))
    old_bars,old = no_opt_in.recover(row,bars,{'status':'missing_receipt'})
    assert old_bars.is_empty() and old['status']=='missing_receipt'
    repair = ExactMinuteRecovery(None,pl.DataFrame([fact]),finlab_root=tmp_path)
    recovered,evidence = repair.recover(row,bars,{'status':'missing_receipt'})
    if fault:
        assert recovered.is_empty() and evidence['status'] in {'missing_receipt','invalid_repair_source'}
    else:
        assert recovered['minute'].to_list()==[526,541] and recovered['vwap'].to_list()==f['vwap'].to_list()
        assert evidence['repair_kind']=='finlab_closed_minutes' and _reuse_verified_contract(tmp_path,evidence)
        receipt.write_text(receipt.read_text()+'\n')
        assert not _reuse_verified_contract(tmp_path,evidence)


@pytest.mark.parametrize('block_volume',[0,2])
def test_canonical_builder_and_validator_bind_the_finlab_clock_policy(tmp_path,block_volume):
    from types import SimpleNamespace
    from downloader.artifact_io import atomic_write_json, atomic_write_parquet
    from stockagent.data.tw_stock_futures_history import build_continuous_history
    from stockagent.data.tw_stock_futures_minute import validate_futures_minute_data
    from test_all_futures_minute_preparation import source_rows
    raw=frame().with_columns(pl.Series('vwap',[102.,110.]))
    payload=tmp_path/'finlab/intraday/objects/native.parquet'
    atomic_write_parquet(payload,raw)
    receipt=_partition_paths(tmp_path/'finlab',KEY,DAY)[0]
    atomic_write_json(receipt,{'dataset':KEY,'trade_date':str(DAY),
        'status':'downloaded_unverified_for_pit','rows':raw.height,
        'source_contract':'finlab_futures_contract_month_minute_v1',
        'source_grain':'futures_contract_month_trade_day_left_labelled_minute',
        'raw_volume_unit':'contracts','volume_scope':'outright_only',
        'parquet_path':str(payload.relative_to(tmp_path/'finlab')),
        'parquet_size_bytes':payload.stat().st_size,'sha256':sha256_file(payload)})
    daily=source_rows().head(1).with_columns(pl.lit(DAY).alias('date'),
        pl.lit('BTF').alias('product'),pl.lit('202706').alias('contract'),
        pl.lit('BTF:202706').alias('physical_contract'),pl.lit('index_future').alias('asset_class'),
        pl.lit(3+block_volume).alias('volume'),pl.lit('BTF').alias('shioaji_roots'))
    path=tmp_path/'daily.parquet';atomic_write_parquet(path,daily);daily_sha=sha256_file(path)
    official=pl.DataFrame([dict(date=DAY,physical_contract='BTF:202706',
        official_reason='outright_positive',outright_volume=3+block_volume,official_volume=3+block_volume,
        official_day_sources='["independent-original"]',official_high='110',official_low='100')])
    evidence=tmp_path/'official';atomic_write_parquet(evidence/'official_evidence.parquet',official)
    atomic_write_json(evidence/'official_evidence_manifest.json',dict(
        source='taifex_complete_daily_and_spread_legs_v1',sources=[],
        sha256=sha256_file(evidence/'official_evidence.parquet')))
    args=SimpleNamespace(daily_proxy_before=str(DAY),daily_data_path=path,
        shioaji_ticks_root=tmp_path/'raw',finlab_minutes_root=tmp_path/'finlab',
        official_evidence_dir=evidence,work_dir=tmp_path/'cache',output_dir=tmp_path/'output',
        workers=1,assemble_cached=False,capacity_participation=.5,capacity_rounding='floor',
        scope='all_futures_intraday',check_only=False)
    if block_volume:
        source=tmp_path/'block.csv'
        source.write_bytes(('交易日期,契約,到期月份(週別),成交數量,交易時段\n'
            f'{DAY:%Y/%m/%d},BTF,202706,2,一般\n').encode('cp950'))
        block_manifest=tmp_path/'original_block_manifest.json'
        atomic_write_json(block_manifest,{'source':'taifex_official_block_volume_inventory_v1',
            'sources':[{'path':str(source),'sha256':sha256_file(source),
                'url':'https://www.taifex.com.tw/cht/3/dlProductOrderDown',
                'source_first_date':str(DAY),'source_last_date':str(DAY),
                'method':'POST','http_status':200,
                'form':{'queryStartDate':f'{DAY:%Y/%m/%d}','queryEndDate':f'{DAY:%Y/%m/%d}'}}]})
        args.block_evidence_manifest=block_manifest
    assert build_continuous_history(args,daily,[DAY],daily_sha)==0
    manifest_path=args.output_dir/'manifest.json'
    manifest=json.loads(manifest_path.read_text())
    assert manifest['repair_contract_version']==2
    if block_volume:
        assert manifest['official_evidence']['block_evidence_manifest_sha256']==sha256_file(block_manifest)
    validate_futures_minute_data(args.output_dir/'minutes.parquet',daily_sha256=daily_sha,
        participation=.5,daily_proxy_before=str(DAY))
    manifest['official_evidence']['finlab_minute_recovery']['contract']='left_label_observed_too_early'
    atomic_write_json(manifest_path,manifest)
    with pytest.raises(ValueError,match='closed-minute recovery contract'):
        validate_futures_minute_data(args.output_dir/'minutes.parquet',daily_sha256=daily_sha,
            participation=.5,daily_proxy_before=str(DAY))
