from datetime import date
import gzip
import hashlib
import csv
import io
import json
from pathlib import Path

import polars as pl
import pytest

from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from stockagent.data.tw_futures_listing_evidence import (
    ADJUSTMENT_REVIEW_CONTRACT, CONTRACT, OFFICIAL_DAY_REVIEW_CONTRACT,
    bind_listing_evidence, load_listing_evidence,
)


def source(tmp_path, *, state='listed_on_first_observation', listed=date(2011,2,17), instance='CCF:201104'):
    data = tmp_path/'data_tw_index_futures/listing.parquet'
    rows = pl.DataFrame([dict(product='CCF',contract='201104',physical_contract=instance,
        first_observed_date=date(2011,2,17),vendor_listed_date=listed,
        listing_evidence_state=state,vendor_source_task_ids='["native-task"]')])
    atomic_write_parquet(data,rows)
    native = tmp_path/'data_tej/native-receipt.json'
    atomic_write_json(native,{'retained_original':True})
    producer = tmp_path/'scripts/audit_tw_futures_tej_listing_snapshots.py'
    producer.parent.mkdir();producer.write_bytes(b'retained producer source')
    report = tmp_path/'artifacts/markets/listing.json'
    atomic_write_json(report,dict(contract='tw_futures_tej_first_observation_snapshot_audit_v1',
        listing_evidence=dict(contract=CONTRACT,path=str(data.relative_to(tmp_path)),
            sha256=sha256_file(data),rows=1,membership_widened=False,usable_as_historical_feature=False),
        historical_point_in_time_verified=False,financial_or_training_auto_adopted=False,
        vendor_tasks_rejected=[],input_sha256={str(p.relative_to(tmp_path)):sha256_file(p)
            for p in [native,producer]}))
    return report,native


def test_listing_binding_preserves_observed_lifetimes_and_does_not_fill_other_generations(tmp_path):
    report,_=source(tmp_path, state='listed_before_first_observation', listed=date(2011,2,16))
    proof=load_listing_evidence(report,workspace=tmp_path)
    lives=pl.DataFrame({'physical_contract':['CCF:201104']*2,
        'first_observed_date':[date(2011,2,17),date(2011,2,18)],
        'calendar_end':[date(2011,4,20)]*2})
    result=bind_listing_evidence(lives,proof)
    assert result.select(lives.columns).equals(lives)
    assert result['listing_evidence_state'].to_list()==[
        'listed_before_first_observation','not_covered_by_selected_source']
    assert result['vendor_listed_date'].to_list()==[date(2011,2,16),None]


def test_changed_original_or_mutated_listing_rows_fail_before_binding(tmp_path):
    report,native=source(tmp_path)
    proof=load_listing_evidence(report,workspace=tmp_path)
    native.write_text('{}')
    with pytest.raises(ValueError,match='changed'):
        proof.verify()
    with pytest.raises(ValueError,match='hash differs'):
        load_listing_evidence(report,workspace=tmp_path)


@pytest.mark.parametrize('identity',['CCF:201104@2011-04-20#generation=0',
                                     'CCF:201104@unsettled#generation=0'])
def test_listing_instance_never_leaks_between_corporate_generations(tmp_path,identity):
    report,_=source(tmp_path,instance=identity)
    proof=load_listing_evidence(report,workspace=tmp_path)
    lives=pl.DataFrame({'physical_contract':['CCF:201104']*2,
        'physical_instance':[identity,identity.replace('generation=0','generation=1')],
        'first_observed_date':[date(2011,2,17)]*2})
    result=bind_listing_evidence(lives,proof)
    assert result.select(lives.columns).equals(lives)
    assert result['vendor_listed_date'].to_list()==[date(2011,2,17),None]


@pytest.mark.parametrize('state',['vendor_snapshot_conflict','vendor_date_or_month_unknown',
                                  'listed_after_first_observation_conflict'])
def test_unresolved_selected_listing_remains_a_blocker(tmp_path,state):
    report,_=source(tmp_path,state=state)
    proof=load_listing_evidence(report,workspace=tmp_path)
    lives=pl.DataFrame({'physical_contract':['CCF:201104'],'first_observed_date':[date(2011,2,17)]})
    with pytest.raises(ValueError,match='conflicting or unknown'):
        bind_listing_evidence(lives,proof)


def test_asserted_earlier_listing_cannot_hide_a_later_source_date(tmp_path):
    report,_=source(tmp_path,listed=date(2011,2,18))
    with pytest.raises(ValueError,match='conflicts'):
        load_listing_evidence(report,workspace=tmp_path)


def test_bound_listing_flows_through_the_canonical_physical_calendar(tmp_path):
    from stockagent.data.tw_futures_margin_preparation import physical_lifetime_calendar
    report,_=source(tmp_path,instance='CCF:201104@2011-04-20')
    proof=load_listing_evidence(report,workspace=tmp_path)
    observed=pl.DataFrame({'product':['CCF']*2,'contract':['201104']*2,
        'date':[date(2011,2,17),date(2011,2,18)]})
    final=pl.DataFrame({'product':['CCF'],'contract':['201104'],
        'settlement_date':[date(2011,4,20)],'final_settlement_price':[100.],
        'final_settlement_value':[None]},schema_overrides={'final_settlement_value':pl.Float64})
    original,original_lives=physical_lifetime_calendar(observed,final,observed.select('date'))
    calendar,lives=physical_lifetime_calendar(observed,final,observed.select('date'),listing_evidence=proof)
    assert calendar.select(original.columns).equals(original)
    assert lives.select(original_lives.columns).equals(original_lives)
    assert calendar['vendor_listed_date'].to_list()==[date(2011,2,17)]*2


def adjustment_review(tmp_path):
    instance='CCF:201104@2011-04-20#generation=1'
    report,_=source(tmp_path, state='listed_after_first_observation_conflict',
                    listed=date(2011,2,18), instance=instance)
    raw=tmp_path/'data_tw_index_futures/preparation_sources/original.body.gz'
    content=b'%PDF-1.4 retained test original'
    raw.parent.mkdir(parents=True)
    raw.write_bytes(gzip.compress(content))
    content_sha=hashlib.sha256(content).hexdigest()
    review=raw.with_name('review.json')
    document=dict(contract=ADJUSTMENT_REVIEW_CONTRACT, membership_widened=False,
        usable_as_historical_feature=False, execution_permission_granted=False,
        sources=[dict(path=str(raw.relative_to(tmp_path)),sha256=sha256_file(raw),
            content_sha256=content_sha,url='https://www.taifex.com.tw/file/taifex/original.pdf')],
        facts=[dict(product='CCF',contract='201104',physical_contract=instance,
            first_observed_date='2011-02-17',expected_vendor_listed_date='2011-02-18',
            effective_date='2011-02-17',from_product='CCA',to_product='CCF',
            reviewed_contract_months=['201104'],reviewed_pdf_page=1,
            source_content_sha256=content_sha)])
    atomic_write_json(review,document)
    return report,review,document,raw


def test_official_adjustment_resolves_exact_instance_without_rewriting_vendor_or_lifetime(tmp_path):
    report,review,_,raw=adjustment_review(tmp_path)
    proof=load_listing_evidence(report,workspace=tmp_path,adjustment_review=review)
    lives=proof.rows.select(*['physical_contract','first_observed_date'])
    result=bind_listing_evidence(lives,proof)
    assert result.select(lives.columns).equals(lives)
    assert result['vendor_listed_date'][0]==date(2011,2,18)
    assert result['listing_evidence_state'][0]=='listed_after_first_observation_conflict'
    assert result['listing_admission_state'][0]=='official_adjustment_on_first_observation'
    assert result['official_adjustment_date'][0]==date(2011,2,17)
    raw.write_bytes(gzip.compress(b'%PDF-1.4 replaced'))
    with pytest.raises(ValueError,match='changed'):
        proof.verify()


@pytest.mark.parametrize('change',[
    dict(physical_contract='CCF:201104@2011-04-20#generation=2'),
    dict(contract='201105'),dict(effective_date='2011-02-16'),
    dict(expected_vendor_listed_date='2011-02-19'),dict(reviewed_contract_months=['201105']),
    dict(source_content_sha256='f'*64)])
def test_adjustment_cannot_inherit_other_generation_month_date_or_source(tmp_path,change):
    report,review,document,_=adjustment_review(tmp_path)
    document['facts'][0].update(change)
    atomic_write_json(review,document)
    with pytest.raises(ValueError,match='adjustment'):
        load_listing_evidence(report,workspace=tmp_path,adjustment_review=review)


def test_adjustment_review_duplicate_or_escaped_original_is_rejected(tmp_path):
    report,review,document,_=adjustment_review(tmp_path)
    document['facts']*=2
    atomic_write_json(review,document)
    with pytest.raises(ValueError,match='duplicate'):
        load_listing_evidence(report,workspace=tmp_path,adjustment_review=review)
    document['facts']=document['facts'][:1]
    escaped=tmp_path/'elsewhere.body.gz'
    escaped.write_bytes(gzip.compress(b'%PDF-1.4 retained test original'))
    document['sources'][0].update(path=str(escaped.relative_to(tmp_path)),sha256=sha256_file(escaped))
    atomic_write_json(review,document)
    with pytest.raises(ValueError,match='path or hash'):
        load_listing_evidence(report,workspace=tmp_path,adjustment_review=review)


def test_official_adjustment_corroborates_missing_vendor_without_inventing_vendor_fact(tmp_path):
    report,review,document,_=adjustment_review(tmp_path)
    proof=json.loads(report.read_text());rows_path=tmp_path/proof['listing_evidence']['path']
    rows=pl.read_parquet(rows_path).with_columns(
        pl.lit(None,dtype=pl.Date).alias('vendor_listed_date'),
        pl.lit('vendor_symbol_not_observed').alias('listing_evidence_state'))
    atomic_write_parquet(rows_path,rows)
    proof['listing_evidence']['sha256']=sha256_file(rows_path)
    atomic_write_json(report,proof)
    document['facts'][0]['expected_vendor_listed_date']=None
    atomic_write_json(review,document)
    source=load_listing_evidence(report,workspace=tmp_path,adjustment_review=review)
    result=bind_listing_evidence(source.rows.select('physical_contract','first_observed_date'),source)
    assert result['vendor_listed_date'][0] is None
    assert result['listing_evidence_state'][0]=='vendor_symbol_not_observed'
    assert result['listing_admission_state'][0]=='official_adjustment_on_first_observation'


def official_day_review(tmp_path, *, actual_month='201104'):
    from stockagent.data.tw_stock_futures_repair import official_day_evidence
    instance='CCF:201104@2011-04-20#generation=1'
    audit,_=source(tmp_path,state='vendor_symbol_not_observed',listed=None,instance=instance)
    folder=tmp_path/'data_tw_index_futures/preparation_sources/official_day';folder.mkdir(parents=True)
    raw=folder/'source.csv';buf=io.StringIO()
    writer=csv.writer(buf)
    writer.writerow(['交易日期','契約','到期月份(週別)','成交量','開盤價','最高價','最低價','收盤價','結算價'])
    writer.writerow(['2011/02/17','CCF',actual_month,'0','-','-','-','-','10'])
    raw.write_bytes(buf.getvalue().encode('cp950'))
    parent=folder/'original.json';item=dict(path=str(raw),sha256=sha256_file(raw))
    atomic_write_json(parent,dict(receipts=[item]))
    scoped=folder/'scope.json'
    atomic_write_json(scoped,dict(receipts=[item],parent_manifest=str(parent),
        parent_manifest_sha256=sha256_file(parent),declared_subset_for_listing_corroboration_only=True))
    official_day_evidence(scoped,pl.DataFrame(dict(date=[date(2011,2,17)],
        physical_contract=['CCF:201104'])),folder/'evidence',allow_unreported_volume=True)
    evidence=folder/'evidence/official_evidence.parquet'
    review=folder/'review.json'
    document=dict(contract=OFFICIAL_DAY_REVIEW_CONTRACT,membership_widened=False,
        usable_as_historical_feature=False,execution_permission_granted=False,
        historical_first_listing_date_claimed=False,
        source_manifest=dict(path=str(scoped.relative_to(tmp_path)),sha256=sha256_file(scoped)),
        evidence=dict(path=str(evidence.relative_to(tmp_path)),sha256=sha256_file(evidence)),
        facts=[dict(product='CCF',contract='201104',physical_contract=instance,
            first_observed_date='2011-02-17')])
    atomic_write_json(review,document)
    return audit,review,document,evidence


def test_official_zero_volume_record_corroborates_existence_without_listing_clock_or_trade(tmp_path):
    audit,review,_,evidence=official_day_review(tmp_path)
    proof=load_listing_evidence(audit,workspace=tmp_path,official_day_review=review)
    lives=proof.rows.select('physical_contract','first_observed_date')
    bound=bind_listing_evidence(lives,proof)
    assert bound.select(lives.columns).equals(lives)
    assert bound['vendor_listed_date'][0] is None
    assert bound['listing_evidence_state'][0]=='vendor_symbol_not_observed'
    assert bound['listing_admission_state'][0]=='official_contract_present_on_first_observation'
    assert pl.read_parquet(evidence)['official_volume'][0]==0
    assert OFFICIAL_DAY_REVIEW_CONTRACT in proof.contracts


def test_another_months_official_row_cannot_fill_missing_first_observation(tmp_path):
    audit,review,_,_=official_day_review(tmp_path,actual_month='201105')
    with pytest.raises(ValueError,match='no exact official'):
        load_listing_evidence(audit,workspace=tmp_path,official_day_review=review)


def test_official_presence_rebuilds_original_instead_of_trusting_rehashed_cache(tmp_path):
    audit,review,document,evidence=official_day_review(tmp_path)
    rows=pl.read_parquet(evidence).with_columns(pl.lit('99').alias('official_settlement'))
    atomic_write_parquet(evidence,rows)
    document['evidence']['sha256']=sha256_file(evidence);atomic_write_json(review,document)
    with pytest.raises(ValueError,match='cache differs'):
        load_listing_evidence(audit,workspace=tmp_path,official_day_review=review)


def test_official_presence_cannot_inherit_another_physical_generation(tmp_path):
    audit,review,document,_=official_day_review(tmp_path)
    document['facts'][0]['physical_contract']=document['facts'][0]['physical_contract'].replace('generation=1','generation=2')
    atomic_write_json(review,document)
    with pytest.raises(ValueError,match='instance or vendor'):
        load_listing_evidence(audit,workspace=tmp_path,official_day_review=review)


def test_dated_admission_preserves_out_of_scope_conflict_and_still_rejects_it_in_scope(tmp_path):
    report,_=source(tmp_path,state='listed_after_first_observation_conflict',listed=date(2011,2,18))
    proof=load_listing_evidence(report,workspace=tmp_path)
    lives=pl.DataFrame(dict(physical_contract=['CCF:201104'],first_observed_date=[date(2011,2,17)],
        calendar_end=[date(2011,4,20)]))
    result=bind_listing_evidence(lives,proof,required_start=date(2012,1,1),required_end=date(2012,12,31))
    assert result.select(lives.columns).equals(lives)
    assert result['listing_required_in_selected_scope'].to_list()==[False]
    assert result['listing_evidence_state'][0]=='listed_after_first_observation_conflict'
    with pytest.raises(ValueError,match='conflicting or unknown'):
        bind_listing_evidence(lives,proof,required_start=date(2011,1,1),required_end=date(2011,12,31))
    with pytest.raises(ValueError,match='conflicting or unknown'):
        bind_listing_evidence(lives,proof)


def test_explicit_listing_scope_cannot_admit_uncovered_keys(tmp_path):
    report,_=source(tmp_path)
    proof=load_listing_evidence(report,workspace=tmp_path)
    lives=pl.DataFrame(dict(physical_contract=['CCF:201104'],first_observed_date=[date(2011,2,18)],
        calendar_end=[date(2011,4,20)]))
    with pytest.raises(ValueError,match='conflicting or unknown'):
        bind_listing_evidence(lives,proof,required_start=date(2011,1,1),required_end=date(2011,12,31))
