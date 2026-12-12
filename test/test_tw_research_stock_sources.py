from datetime import date, datetime
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live import tw_research_stock_sources as hs
from stockagent.data.tw_stock_futures_catalog import SOURCE_URL, parse_stock_futures_catalog, rows_digest


NOW=datetime.fromisoformat("2026-11-26T10:00:00+08:00")
LO="2026-11-01"; END="2026-11-25"


@pytest.fixture
def snapshot_writer(monkeypatch):
    from scripts import download_taifex_openapi_catalog as source
    # These original receipts bind an on-disk legacy .parquet digest. Build
    # that representation in tmp, not the live storage-owner migration route.
    def legacy(frame,path):
        path.parent.mkdir(parents=True,exist_ok=True)
        pq.write_table(pa.Table.from_pandas(frame,preserve_index=False),path)
        return path
    monkeypatch.setattr(source,"_atomic_write_parquet",legacy)
    return source._persist


def read(root,category="holders",symbol="2330",**kw):
    req=dict(start=LO,end=END,category=category,symbol=symbol,owner=True,now=NOW); req.update(kw)
    return hs.build_stock_source_history(root,**req)


def parquet(path,rows):
    path.parent.mkdir(parents=True,exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows),path,row_group_size=2)
    return path


def holding(root, name, records, *, col=None):
    origin,url=hs._TDCC[name]
    clock=col or ("資料日期" if origin=="data.gov.tw" else "\ufeff資料日期")
    def row(d,l,p,custom):
        value={"證券代號":"2330  ",clock:d.replace("-",""),"持股分級":str(l),"人數":"2","股數":"201","占集保庫存數比例%":str(p),
               "_dataset":name,"_source":origin,"_url":url,"date":END,"_as_of_date":END,"_downloaded_at_utc":"2026-11-25T06:00:00Z",
               "_data_gov_id":"11452","_resource":"resource_0","_payload_sha256":None}
        return {**value,**custom}
    return parquet(root/"data_tw_public"/(name+".parquet"),[row(*r) for r in records])


def fin(root,key,rows,**attrs):
    base=root/"data_finlab"; stem=hs.safe_stem(key)
    # Fixture uses a real immutable byte digest and the canonical receipt resolver.
    p=parquet(base/"datasets"/(stem+".parquet"),rows)
    r={"dataset":key,"parquet_path":str(p.relative_to(base)),"sha256":sha256(p.read_bytes()).hexdigest(),
       "status":"downloaded_unverified_for_pit","publication_time_status":"not_verified","redistribution":"local_only_not_published",
       "acquisition_completed_at_utc":"2026-11-25T10:00:00Z",**attrs}
    head=base/"receipts"/(stem+".json");head.parent.mkdir(parents=True,exist_ok=True);head.write_text(json.dumps(r))
    return p,head


@pytest.mark.parametrize("category",["branches","etf_nav","governance","futures_oi"])
def test_private_sources_never_opened_without_exact_owner(tmp_path,monkeypatch,category):
    def never(*args,**kwargs): raise AssertionError("private read")
    for name in ("_fin","_futures","_wide","_branches"): monkeypatch.setattr(hs,name,never)
    for level in (False,1,"true",None):
        r=read(tmp_path,category,owner=level)
        assert r["status"]=="owner_only" and not r["rows"] and not r["next_cursor"]


def test_holders_uses_native_week_trim_symbol_no_total_or_adjustment_and_paging(tmp_path):
    rows=[(d,l,1 if l<16 else 99,{}) for d in ("2026-11-13","2026-11-20") for l in (12,13,14,15,16,17)]
    for name in hs._TDCC: holding(tmp_path,name,rows)
    one=read(tmp_path,owner=False,limit=1)
    assert one["rows"][0]["date"]=="2026-11-20" and one["rows"][0]["large_pct"]==4
    assert one["rows"][0]["large_shares"]==804 and one["rows"][0]["total_holders"]==2
    assert len(one["rows"][0]["tiers"])==6 and one["coverage"]["complete"] is False
    two=read(tmp_path,owner=False,limit=1,cursor=one["next_cursor"])
    assert [x["date"] for x in two["rows"]]==["2026-11-13"] and not two["next_cursor"]


def test_holders_missing_tier_bad_clock_and_conflicts_do_not_become_zero(tmp_path):
    a,b=hs._TDCC
    rows=[("2026-11-20",l,1,{}) for l in (12,13,14)]
    holding(tmp_path,a,rows+[("2026-11-20",15,9,{"_url":"https://unrelated.invalid/"})])
    holding(tmp_path,b,rows+[("2026-11-20",13,6,{})])
    r=read(tmp_path)
    assert r["status"]=="partial" and r["rows"][0]["large_pct"] is None
    assert "conflicting_holder_tier" in r["coverage"]["issues"] and "unverified_holder_receipt" in r["coverage"]["issues"]


def test_wide_independent_obs_period_no_backdate_or_fill(tmp_path):
    a,b=[key for key,_ in hs._FIN["etf_nav"]]
    fin(tmp_path,a,[{"source_index":"2026-11-23 00:00:00","0050":0.0},
                    {"source_index":"2026-11-24 00:00:00","0050":-0.25}])
    fin(tmp_path,b,[{"source_index":"2026-11-24 00:00:00","0050":50.0},
                    {"source_index":"2026-11-25 00:00:00","0050":51.0}])
    r=read(tmp_path,"etf_nav","0050")
    assert [row["premium_pct"] for row in r["rows"]]==[None,-0.25,0]
    assert r["rows"][0]["missing_fields"]==["premium_pct"] and not r["point_in_time"]
    assert r["rows"][0]["observed_at_by_field"]["nav"]=="2026-11-25T10:00:00+00:00"
    assert all("0050" not in k for k in r["rows"][0])
    assert not read(tmp_path,"etf_nav","2330")["rows"]
    assert not read(tmp_path,"etf_nav","0050",now=datetime.fromisoformat("2026-11-25T09:00:00+08:00"))["rows"]


def test_sparse_governance_duplicate_conflict_wrong_source_private_field_not_exposed(tmp_path):
    a,b=[key for key,_ in hs._FIN["governance"][:2]]
    _,receipt=fin(tmp_path,a,[{"source_index":"2026-11-20","2330":"未兼任","name":"DO-NOT-READ"}])
    fin(tmp_path,b,[{"source_index":"2026-11-20","2330":0.0},{"source_index":"2026-11-20","2330":1.0}])
    r=read(tmp_path,"governance")
    assert r["rows"][0]["chair_ceo"]=="未兼任" and r["rows"][0]["elected_count"] is None
    assert "DO-NOT-READ" not in json.dumps(r) and "conflicting_observations:elected_count" in r["coverage"]["issues"]
    data=json.loads(receipt.read_text());data["sha256"]="0"*64;receipt.write_text(json.dumps(data))
    assert read(tmp_path,"governance")["rows"][0]["chair_ceo"] is None


def branch_rows():
    dates=("2026-11-05","2026-11-12","2026-11-22","2026-11-22","2026-11-24")
    return [{"date":datetime.fromisoformat(d),"key_date":datetime.fromisoformat(d),"stock_id":"2330","symbol":"2330",
             "broker_id":"0010","broker":"測試分點","buy":i,"sell":4,"source_index":str(i)} for i,d in enumerate(dates)]


def test_branch_full_history_cursor_reaches_older_weeks_tied_days_exactly_once(tmp_path):
    k="broker_transactions"
    fin(tmp_path,k,branch_rows(),event_time_column="date",storage_layout="provider_long_arrow",
        first_event_at="2026-11-05T00:00:00",last_event_at="2026-11-24T00:00:00")
    cursor=None; items=[]
    for _ in range(15):
        r=read(tmp_path,"branches",limit=1,cursor=cursor,start=None)
        assert r["coverage"]["complete"] is False
        items.extend(r["rows"]);cursor=r["next_cursor"]
        if not cursor: break
    assert not cursor and [r["source_row"] for r in items]==[4,3,2,1,0]
    assert items[-1]["buy"]==0 and items[-1]["net"]==-4 and items[-1]["broker_id"]=="0010"
    other=read(tmp_path,"branches",limit=1)
    assert read(tmp_path,"branches",symbol="0050",cursor=other["next_cursor"])["status"]=="source_changed"
    fin(tmp_path,k,branch_rows(),event_time_column="date",storage_layout="provider_long_arrow",
        first_event_at="2026-11-05T00:00:00",last_event_at="2026-11-24T00:00:00",acquisition_completed_at_utc="2026-11-25T11:00:00Z")
    assert read(tmp_path,"branches",cursor=other["next_cursor"])["status"]=="source_changed"


def catalog(root,day):
    html=("<table><tr><th>股票期貨、選擇權商品代碼</th><th>證券代號</th><th>標的證券簡稱</th>"
          "<th>是否為股票期貨標的</th></tr><tr><td>CD</td><td>2330</td><td>臺積</td>"
          "<td>◎</td></tr><tr><td>標的合計數：</td><td></td><td></td><td>1</td></tr></table>").encode()
    rows=parse_stock_futures_catalog(html.decode()); h=sha256(html).hexdigest(); path=root/"data_tw_futures"
    raw=path/"stock_futures_catalog_sources"; raw.mkdir(parents=True)
    (raw/(h+".html")).write_bytes(html)
    (path/"taifex_stock_futures_catalog.json").write_text(json.dumps({"schema_version":1,"complete":True,"source_url":SOURCE_URL,
       "source_sha256":h,"retrieved_at_utc":day+"T09:00:00+00:00","rows":rows,"rows_sha256":rows_digest(rows),"row_count":len(rows)}))


def test_only_same_day_catalog_cash_underlying_and_outright_day_session(tmp_path):
    catalog(tmp_path,"2026-11-24")
    def f(d,m,o,s="一般",p="CDF"):
        return {"Date":d.replace("-",""),"Contract":p,"ContractMonth(Week)":m,"OpenInterest":o,
                "TradingSession":s,"date":END,"_as_of_date":END,"_url":hs._FUT_URL,"_source":"TAIFEX OpenAPI",
                "_dataset":hs._FUT,"_downloaded_at_utc":"2026-11-25T05:00:00Z"}
    parquet(tmp_path/"data_tw_public"/(hs._FUT+".parquet"),[f("2026-11-23","202612","777"),f("2026-11-24","202612","0"),
        f("2026-11-24","202612","88","盤後"),f("2026-11-24","202612/202701","33"),f("2026-11-24","202612","22",p="TXF")])
    r=read(tmp_path,"futures_oi")
    assert [(row["date"],row["product"],row["open_interest"]) for row in r["rows"]]==[("2026-11-24","CDF",0)]
    assert not r["coverage"]["historical_mapping_complete"]
    assert read(tmp_path,"futures_oi",end="2026-11-23")["reason"]=="no_verified_symbol_day_mapping"


@pytest.mark.parametrize("fmt",["csv","json"])
@pytest.mark.parametrize("language",["zh","en"])
def test_receipted_openapi_mapping_uses_reported_date_not_following_day_capture(tmp_path,fmt,language,snapshot_writer):
    slug="single_stock_futures_margining";endpoint=hs._MARGIN[slug];archive=tmp_path/"data_taifex_public_history"
    cols=["Date","Contract","UnderlyingSecurityCode"] if language=="en" else ["日期","股票期貨英文代碼","股票期貨標的證券代號"]
    native=[dict(zip(cols,["20261123","CDF","2330"],strict=True))]
    body=json.dumps(native).encode() if fmt=="json" else (",".join(cols)+"\n20261123,CDF,2330\n").encode()
    r=snapshot_writer(archive,capture_date=date(2026,11,24),endpoint=endpoint,content=body,payload=native,
        captured_at="2026-11-24T06:00:00+00:00",headers={"content-type":"application/json" if fmt=="json" else "text/csv"},
        payload_format=fmt)
    actual=hs._catalog_maps(tmp_path,"2330",date(2026,11,23),date(2026,11,23),NOW)
    assert actual[0]=={"2026-11-23":["CDF"]}
    assert not hs._catalog_maps(tmp_path,"2330",date(2026,11,24),date(2026,11,24),NOW)[0]
    assert not hs._catalog_maps(tmp_path,"2330",date(2026,11,23),date(2026,11,23),
                                 datetime.fromisoformat("2026-11-24T00:01:00+00:00"))[0]
    # This row was never listed in the general stockLists fixture. A mutated
    # archived raw object can no longer prove its mapping, even on a cache hit.
    raw=archive/r["raw_path"];raw.write_bytes(b"changed")
    out,_,issues=hs._catalog_maps(tmp_path,"2330",date(2026,11,23),date(2026,11,23),NOW)
    assert not out and "official_dated_mapping_unverified" in issues


def test_two_official_stock_sources_disagree_on_product_omit_both(tmp_path,snapshot_writer):
    catalog(tmp_path,"2026-11-24")
    native=[{"Date":"20261124","Contract":"CDF","UnderlyingSecurityCode":"9999"}]
    snapshot_writer(tmp_path/"data_taifex_public_history",capture_date=date(2026,11,24),endpoint="/SingleStockFuturesMargining",
        content=json.dumps(native).encode(),payload=native,captured_at="2026-11-24T10:00:00+00:00",
        headers={"content-type":"application/json"},payload_format="json")
    for code in ("2330","9999"):
        out,_,issues=hs._catalog_maps(tmp_path,code,date(2026,11,1),date(2026,11,25),NOW)
        assert "CDF" not in out.get("2026-11-24",[]) and "conflicting_stock_product_mapping" in issues


def test_cached_licensed_generation_rechecks_native_bytes(tmp_path):
    key,_=hs._FIN["etf_nav"][0];p,_=fin(tmp_path,key,[{"source_index":"2026-11-24","0050":4.2}])
    assert read(tmp_path,"etf_nav","0050")["rows"][0]["premium_pct"]==4.2
    p.write_bytes(b"broken native object")
    assert not read(tmp_path,"etf_nav","0050")["rows"]


def mind(root,day,values,*, complete=True, symbol="2330"):
    base=root/"data_finmind/sponsor"; ds="TaiwanStockHoldingSharesPer";base.mkdir(parents=True,exist_ok=True)
    receipt=base/"receipts"/ds/"all"/(day+".json");receipt.parent.mkdir(parents=True,exist_ok=True)
    rows=[{"date":day,"stock_id":symbol,"HoldingSharesLevel":level,"people":pe,"percent":pc,"unit":qty} for level,pe,pc,qty in values]
    if complete:
        p=parquet(base/"parquet"/ds/"all"/day/"native.parquet",rows);digest=sha256(p.read_bytes()).hexdigest()
        receipt.write_text(json.dumps({"schema_version":1,"dataset":ds,"partition":day,"kind":"day","data_id":"",
            "status":"complete","rows":len(rows),"source_first_date":day,"source_last_date":day,
            "historical_point_in_time":False,"fetched_at_utc":"2026-11-25T14:00:00Z","parquet_path":str(p.relative_to(base)),
            "sha256":digest,"parquet_size_bytes":p.stat().st_size,
            "volume_units":{"stock_share_unit_status":"not_mapped_do_not_assume_shares"}}))
    with sqlite3.connect(base/"queue.sqlite3") as db:
        db.execute("create table if not exists tasks(dataset text,data_id text,partition text,state text,receipt_path text,rows integer,"
                   "primary key(dataset,data_id,partition))")
        db.execute("insert or replace into tasks values (?,?,?,?,?,?)",(ds,"",day,"complete" if complete else "observed_empty",
            str(receipt.relative_to(base)),len(rows) if complete else 0))
    return receipt


@pytest.mark.parametrize("series",["finlab_history","finmind_history"])
def test_private_holders_never_touch_dataset_without_owner(tmp_path,monkeypatch,series):
    def forbidden(*a,**kw):raise AssertionError("unauthorized dataset read")
    for op in ("_wide","_holders","_finmind_holders"):monkeypatch.setattr(hs,op,forbidden)
    r=read(tmp_path,series=series,owner=False)
    assert r["status"]=="owner_only" and [s["key"] for s in r["available_series"]]==["tdcc_official"]


def test_finlab_holder_fields_have_native_dates_no_join_to_official_by_default(tmp_path):
    keys={field:key for key,field in hs._FIN["finlab_history"]}
    for col,value in (("large_pct",33.24),("large_shares",123456),("large_holders",123),("total_holders",10005)):
        fin(tmp_path,keys[col],[{"source_index":"2016-11-04 00:00:00","2330":value}])
    one=read(tmp_path,series="finlab_history",start=None,end="2016-11-07")
    assert {f["key"] for f in one["available_series"]}==set(hs._HOLDER_SERIES)
    assert one["rows"][0]["large_shares"]==123456 and not one["rows"][0]["missing_fields"] and not one["point_in_time"]
    assert not read(tmp_path,owner=True,start=None,end="2016-11-07")["rows"]


def test_fm_holder_missing_adjustment_clipping_and_permit_exact_date(tmp_path):
    values=[(k,5,3,11) for k in hs._LARGE_FM]
    mind(tmp_path,"2010-01-29",values[:-1]+[(hs._LARGE_FM[-1],8,60,2**31-1),("total",9,100,2**31-1),
        ("差異數調整（說明4）",0,-1,-101)])
    mind(tmp_path,"2010-01-30",[],complete=False)
    r=read(tmp_path,start=None,end="2010-01-31",series="finmind_history")
    only=r["rows"][0]
    assert len(r["rows"])==1 and only["date"]=="2010-01-29" and only["large_pct"]==69 and only["large_holders"]==23
    assert only["total_holders"]==9 and only["large_units_raw"] is None and "large_shares" not in only
    assert only["possible_int32_quantity_clipping"] and any(t["unit_raw"]==2147483647 for t in only["tiers"])
    assert only["native_unit_status"]=="not_mapped_do_not_assume_shares"
    assert not read(tmp_path,start=None,end="2010-01-31",symbol="0050",series="finmind_history")["rows"]


def test_fm_cursor_spans_more_than_one_native_page_and_rejects_intervening_revision(tmp_path):
    values=[(k,1,2,3) for k in hs._LARGE_FM]+[("total",4,100,12)]
    for d in range(1,26):mind(tmp_path,f"2018-01-{d:02d}",values)
    args=dict(series="finmind_history",start="2018-01-01",end="2018-01-31",limit=9)
    cur=None;days=[]
    for _ in range(8):
        r=read(tmp_path,cursor=cur,**args);days.extend(v["date"] for v in r["rows"]);cur=r["next_cursor"]
        if not cur:break
    assert len(days)==len(set(days))==25 and days[-1]=="2018-01-01" and cur is None
    first=read(tmp_path,**args)
    prefix,stamp=first["next_cursor"].rsplit(".",1)
    assert read(tmp_path,cursor=prefix+"."+str(int(stamp)-1),**args)["status"]=="source_changed"
    assert read(tmp_path,cursor=first["next_cursor"],**{**args,"series":"tdcc_official"})["status"]=="source_changed"
    # A correction to a *different period* must invalidate this whole query.
    mind(tmp_path,"2018-01-02",values[:-1]+[("total",41,100,12)])
    assert read(tmp_path,cursor=first["next_cursor"],**args)["status"]=="source_changed"


def test_fm_malformed_authority_and_source_dates_fail_closed(tmp_path):
    st=mind(tmp_path,"2026-11-20",[(k,1,2,3) for k in hs._LARGE_FM])
    r=json.loads(st.read_text());r["source_first_date"]="2024-05-01";st.write_text(json.dumps(r))
    assert not read(tmp_path,series="finmind_history")["rows"]


def test_governance_uses_reported_meeting_date_not_as_feature_publication_clock(tmp_path):
    keys={field:key for key,field in hs._FIN["governance"]}
    for field,value in (("candidate_count",0),("meeting_date","2026-06-04"),("election_method","累積投票制"),
                        ("elects_directors","否"),("nomination_system",""),("meeting_type","常會")):
        fin(tmp_path,keys[field],[{"source_index":"2026-11-23 00:00:00","2330":value}])
    row=read(tmp_path,"governance")["rows"][0]
    assert row["date"]=="2026-11-23" and row["meeting_date"]=="2026-06-04" and row["candidate_count"]==0
    assert row["nomination_system"] is None and row["meeting_type"]=="常會"


@pytest.mark.parametrize("args",[{"symbol":"../2330"},{"start":"2026-11-30"},{"end":"2026-11-28"},{"limit":0},
                                {"cursor":"9999999"},{"category":"unknown"},{"series":"other"},
                                {"category":"governance","series":"finlab_history"}])
def test_invalid_history_queries_rejected(tmp_path,args):
    with pytest.raises(ValueError):
        read(tmp_path,**args)
