from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live import tw_research_etf_holdings as h


DAY="2026-11-25"
NOW=datetime.fromisoformat("2026-11-26T09:30:00+08:00")
A,B,C="00980A","00981A","0050"


def store(path, rows):
    path.parent.mkdir(parents=True,exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows),path,row_group_size=7)
    return path


def listed(root,*symbols,international=False):
    rows=[]
    for code in symbols:
        rows.append({"基金代號":code,"基金簡稱":"簡"+code,"基金中文名稱":"基金"+code,"上市日期":"1090101",
            "基金類型":"國內成分證券指數股票型基金" if code==C else "主動式股票型基金","是否包含國外成分股":"是" if international else "否",
            "出表日期":"1151123","date":"2026-11-23","_as_of_date":"2026-11-23","_dataset":"twse_etf_fund_basic",
            "_source":"data.gov.tw / TWSE","_url":"https://mopsfin.twse.com.tw/opendata/t187ap47_L.csv",
            "_data_gov_id":"157399","_resource":"resource_0","_downloaded_at_utc":"2026-11-23T07:00:00+00:00"})
    return store(root/"data_tw_public/twse_etf_fund_basic.parquet",rows)


def hm(sym,code,w,**extra):
    return {"date":DAY,"stock_id":sym,"component_stock_id":code,"component_stock_name":"股票"+code,
            "asset_type":"stock","shares":123,"weight":w,"market_value":7500,"currency":"TWD",**extra}


def fm(root,day,rows,**kw):
    n=h._FM;base=root/"data_finmind/sponsor";path=store(base/"parquet"/n/"all"/day/"native.parquet",rows)
    head=base/"receipts"/n/"all"/(day+".json");head.parent.mkdir(parents=True,exist_ok=True)
    receipt={"dataset":n,"data_id":"","partition":day,"kind":"day","status":"complete",
             "source_first_date":day,"source_last_date":day,"historical_point_in_time":False,
             "rows":len(rows),"parquet_path":str(path.relative_to(base)),"parquet_size_bytes":path.stat().st_size,
             "sha256":sha256(path.read_bytes()).hexdigest(),"fetched_at_utc":day+"T14:00:00+00:00",**kw}
    head.write_text(json.dumps(receipt))
    with sqlite3.connect(base/"queue.sqlite3") as c:
        c.execute("create table if not exists tasks(dataset text,data_id text,partition text,state text,receipt_path text,rows integer,primary key(dataset,data_id,partition))")
        c.execute("insert or replace into tasks values (?,?,?,?,?,?)",(n,"",day,"complete",str(head.relative_to(base)),len(rows)))
    return head


def fin(root,key,rows):
    base=root/"data_finlab";stem=h.history.safe_stem(key)
    p=store(base/"datasets"/(stem+".parquet"),rows);head=base/"receipts"/(stem+".json");head.parent.mkdir(parents=True,exist_ok=True)
    head.write_text(json.dumps({"dataset":key,"sha256":sha256(p.read_bytes()).hexdigest(),"parquet_path":str(p.relative_to(base)),
        "redistribution":"local_only_not_published","status":"downloaded_unverified_for_pit","publication_time_status":"not_verified",
        "acquisition_completed_at_utc":"2026-11-25T15:00:00Z"}))


def call(root,**kw):
    args=dict(symbol=A,asof=DAY,now=NOW,owner=True,limit=120);args.update(kw);return h.build_etf_composition(root,**args)


@pytest.mark.parametrize("owner",[False,1,"true"])
def test_owner_gate_before_any_source_access(tmp_path,monkeypatch,owner):
    monkeypatch.setattr(h,"_listing",lambda *args:pytest.fail("private values opened"))
    r=call(tmp_path,owner=owner)
    assert r["status"]=="owner_only" and not r["rows"] and not r["available_compare"]


def test_exact_same_day_disclosures_use_sum_of_min_not_share_count_or_union(tmp_path):
    listed(tmp_path,A,B)
    fm(tmp_path,DAY,[hm(A,"2330",60),hm(A,"2303",40),hm(B,"2330",10),hm(B,"2317",90)])
    r=call(tmp_path,compare=B)
    assert r["summary"]["weighted_overlap_pct"]==10.0 and r["summary"]["shared_count"]==1 and r["summary"]["full_weight_evidence"]
    assert r["summary"]["source_observed_at"]=="2026-11-25T14:00:00+00:00"
    assert r["rows"][0]["shared_min_weight_pct"]==10 and r["rows"][0]["shares"]==123
    assert {p["key"] for p in r["available_compare"]}=={B}


@pytest.mark.parametrize(("rows","reason"),[
    ([hm(A,"2330",60),hm(A,"2303",35)],"reported_weights_do_not_reconcile_to_100"),
    ([hm(A,"2330",80),hm(A,"2303",None)],"missing_nav_weight"),
    ([hm(A,"2330",110),hm(A,"2303",-10)],"negative_or_derivative_weight"),
    ([hm(A,"2330",60),hm(A,"2330",40)],"duplicate_asset_identity"),
    ([hm(A,"TX",100,asset_type="futures")],"unresolved_asset_identity"),
])
def test_insufficient_coverage_never_normalized(tmp_path,rows,reason):
    listed(tmp_path,A,B); fm(tmp_path,DAY,[*rows,hm(B,"2330",100)])
    r=call(tmp_path,compare=B)
    assert r["summary"]["weighted_overlap_pct"] is None and reason in r["summary"]["comparison_blockers"]
    assert r["summary"]["holding_count"]==len(rows)
    if reason=="reported_weights_do_not_reconcile_to_100":assert r["summary"]["shared_reported_weight_pct"]==60
    if reason=="duplicate_asset_identity":assert r["summary"]["shared_reported_weight_pct"] is None


def test_qualified_identity_no_country_guess_and_cash_needs_stable_currency(tmp_path):
    listed(tmp_path,A,B,international=True)
    rows=[hm(A,"2330",20),hm(A,"AAPL US",60),hm(A,"現金",20,asset_type="cash",currency="USD"),
          hm(B,"2330",10),hm(B,"AAPL US",70),hm(B,"現金",20,asset_type="cash",currency="TWD")]
    fm(tmp_path,DAY,rows)
    result=call(tmp_path,compare=B)["summary"]
    assert result["weighted_overlap_pct"] is None and result["shared_count"]==1 and result["shared_reported_weight_pct"]==60


def test_shared_identity_is_an_observation_even_without_matching_weights(tmp_path):
    listed(tmp_path,A,B);fm(tmp_path,DAY,[hm(A,"2330",None),hm(A,"2303",10),hm(B,"2330",40)])
    s=call(tmp_path,compare=B)["summary"]
    assert s["shared_count"]==1 and s["shared_weighted_count"]==0
    assert s["shared_reported_weight_pct"] is None and s["weighted_overlap_pct"] is None


def test_never_match_yesterday_peer_or_choose_private_value_after_cutoff(tmp_path):
    listed(tmp_path,A,B); fm(tmp_path,DAY,[hm(A,"2330",100)])
    older="2026-11-24"; fm(tmp_path,older,[hm(B,"2330",100,date=older)])
    r=call(tmp_path,compare=B)
    assert r["summary"]["comparison_status"]=="no_same_date_disclosure" and not r["available_compare"]
    assert not call(tmp_path,now=datetime.fromisoformat(DAY+"T12:00:00+08:00"))["rows"]


def test_later_domestic_classification_never_proves_a_bare_historical_ticker(tmp_path):
    listed(tmp_path,A,B); old="2026-08-13"
    fm(tmp_path,old,[hm(A,"2330",100,date=old),hm(B,"2330",100,date=old)])
    r=call(tmp_path,asof=old,compare=B);ss=r["summary"]
    assert len(r["rows"])==1 and ss["weighted_overlap_pct"] is None and ss["shared_count"] is None
    assert "unresolved_asset_identity" in ss["comparison_blockers"]


def test_nonzero_reported_weight_with_zero_market_value_keeps_native_zero_but_does_not_verify_it(tmp_path):
    listed(tmp_path,A);fm(tmp_path,DAY,[hm(A,"2330",100,market_value=0,currency="TWD")])
    r=call(tmp_path)["rows"][0]
    assert r["market_value"] is None and r["market_value_raw"]==0 and r["value_status"]=="zero_with_nonzero_weight_unverified"


def test_corrupt_received_object_and_changed_cross_source_generation_never_500(tmp_path,monkeypatch):
    listed(tmp_path,A);head=fm(tmp_path,DAY,[hm(A,"2330",100)])
    j=json.loads(head.read_text());j["sha256"]="0"*64;head.write_text(json.dumps(j))
    assert not call(tmp_path)["rows"]
    def changed(*a,**kw):raise ValueError("source changed during immutable read")
    monkeypatch.setattr(h,"_listing",changed)
    r=call(tmp_path);assert r["status"]=="source_changed" and not r["rows"] and r["summary"]["weighted_overlap_pct"] is None


def test_names_not_used_to_invent_global_security_identity_and_genuine_isin_validation():
    assert h._isin("US0378331005") and not h._isin("US0378331006")
    assert h._security_key({"component_id":"US0378331005","asset_type":"stock"},{})==("isin","US0378331005")
    assert h._security_key({"component_id":"台積電","component_name":"台積電","asset_type":"stock"},{}) is None


def test_exact_mops_fund_and_report_date_ownership_ratio_is_not_nav_weight(tmp_path):
    listed(tmp_path,C,A)
    row={"fund_id":"A00005:D78","fund_name":"基金0050","snapshot_date":datetime(2026,6,30),"stock_id":"2330","symbol":"2330",
         "stock_name":"公司甲","shares":None,"nav_weight_pct":None,"reported_ownership_pct":2.03,
         "ownership_basis":"占已發行股份總額","market_value_twd":150.0,"source_available_at":"2026-08-03T19:24:57+08:00",
         "source_file":"2026_02_A00005_D78.pdf","source_page":4.0,"source_url":"https://doc.twse.com.tw/server-java/t57sb01?co_id=A00005"}
    fin(tmp_path,h._SEMI,[row,{**row,"fund_name":"基金0050相似"}])
    r=call(tmp_path,symbol=C)
    assert r["summary"]["holdings_date"]=="2026-06-30" and r["summary"]["source_available_at"]=="2026-08-03T11:24:57+00:00"
    assert len(r["rows"])==1 and r["rows"][0]["weight_pct"] is None and r["rows"][0]["reported_ownership_pct"]==2.03
    assert not r["summary"]["full_weight_evidence"] and not call(tmp_path,symbol=C,start="2026-11-01")["rows"]


def test_finlab_observed_quantity_and_weight_raw_are_never_manufactured_nav_weights(tmp_path):
    listed(tmp_path,A,B)
    row={"stock_id":A,"symbol":A,"date":datetime(2026,11,25),"nav_date":DAY,"constituent_id":"2330",
         "constituent_name":"股票甲","shares":100000,"weight":55.0,"captured_at":"2026-11-25T12:00:00+08:00",
         "source_url":"https://issuer.invalid/holdings"}
    fin(tmp_path,h._ARCHIVE,[row,{**row,"constituent_id":"2317","source_url":"https://issuer.invalid/PCF"},
                            {**row,"stock_id":B,"symbol":B,"source_url":"https://issuer.invalid/BuySale/entry"}])
    r=call(tmp_path);one=r["rows"][0]
    assert len(r["rows"])==1 and one["weight_pct"] is None and one["provider_weight_raw"]==55 and one["quantity_raw"]==100000
    assert r["summary"]["observed_weight_pct"] is None and not r["summary"]["full_weight_evidence"]
    assert not r["available_compare"] and not call(tmp_path,symbol=B)["rows"]


def test_cursor_binds_full_query_source_and_paginates_all_days(tmp_path):
    listed(tmp_path,A,B)
    for d in (DAY,"2026-11-24","2026-11-23"):
        fm(tmp_path,d,[hm(A,"2330",70,date=d),hm(A,"2303",30,date=d)])
    key=None;observed=[]
    for _ in range(8):
        r=call(tmp_path,limit=1,cursor=key);observed.extend((x["date"],x["component_id"]) for x in r["rows"]);key=r["next_cursor"]
        if not key:break
    assert len(observed)==len(set(observed))==6 and not key and observed[-1][0]=="2026-11-23"
    first=call(tmp_path,limit=1)["next_cursor"]
    fm(tmp_path,"2026-11-23",[hm(A,"2330",100,date="2026-11-23")])
    assert call(tmp_path,limit=1,cursor=first)["status"]=="source_changed"


@pytest.mark.parametrize("kw",[{"asof":"2026-12-15"},{"asof":"20261125"},{"compare":"../0050"},{"compare":A},{"limit":0},
                                {"start":"2026-11-25","end":"2026-11-23"},{"cursor":"garbage"}])
def test_untrusted_queries_rejected(tmp_path,kw):
    with pytest.raises(ValueError):call(tmp_path,**kw)
