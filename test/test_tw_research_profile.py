from __future__ import annotations

from datetime import datetime
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live import tw_research_profile as profile


DAY = "2026-11-25"
NOW = datetime.fromisoformat("2026-11-25T15:00:00+08:00")
LISTED, OTC, ETF = profile._IDENTITY.values()


def native(spec, symbol="2330", **kw):
    row = {"date": DAY, spec.code: symbol, "_dataset": spec.dataset, "_source": spec.owner,
           "_url": spec.endpoint, "_downloaded_at_utc": "2026-11-25T06:15:00Z",
           "發言人電子郵件信箱": "never-publish@example.invalid", "基金經理人": "private-example"}
    if spec.issue == "date":
        row["_url"] += "?date=" + ("20261125" if spec.owner == "TWSE" else "2026/11/25")
    else:
        row.update({spec.issue: "1151125", "_as_of_date": DAY, "_payload_sha256": "a"*64})
    if spec is ETF:
        row.update(_data_gov_id="157399", _resource="resource_0")
    return {**row, **kw}


def save(root, spec, *rows):
    pq.write_table(pa.Table.from_pylist(rows), root / f"{spec.dataset}.parquet")


def read(root, symbol="2330", *, day=DAY, now=NOW):
    return profile.build_security_profile(root, symbol=symbol, day=day, now=now)


def fields(result):
    return {f["key"]: f for f in result["fields"]}


@pytest.mark.parametrize(("spec", "kind", "name", "symbol"), [
    (LISTED, "listed_company", "上市甲", "2330"), (OTC, "otc_company", "上櫃乙", "6488"),
])
def test_native_company_and_period_facts(tmp_path, spec, kind, name, symbol):
    mapping = ("公司簡稱", "公司名稱", "產業別", "成立日期", "上市日期", "實收資本額", "已發行普通股數或TDR原股發行股數") if kind == "listed_company" else (
        "CompanyAbbreviation","CompanyName","SecuritiesIndustryCode","DateOfIncorporation","DateOfListing",
        "Paidin.Capital.NTDollars","IssueShares")
    save(tmp_path, spec, native(spec, symbol, **dict(zip(mapping, [name,name + "股份有限公司","24",
        "19870221","19940905","1,000,000","100000"], strict=True))))
    valuation, sales, fin = (mapping[kind] for mapping in (profile._VALUATION, profile._REVENUE, profile._FINANCIAL))
    save(tmp_path, valuation, native(valuation,symbol,本益比="20.40",股價淨值比="2",**{"殖利率(%)":"0"}))
    save(tmp_path, sales, native(sales, symbol, 資料年月="11510", 產業別="半導體業",**{"營業收入-上月比較增減(%)":"-0.4",
        "營業收入-去年同月增減(%)":"9.5","累計營業收入-前期比較增減(%)":"0.21"}))
    save(tmp_path, fin, native(fin,symbol,**{fin.period[0]:"115",fin.period[1]:"3","基本每股盈餘（元）":"-1.27"}))
    result = read(tmp_path,symbol)
    f = fields(result)
    assert (result["status"], result["instrument_type"], result["display_name"]) == ("available",kind,name)
    assert (f["incorporated_on"]["value"],f["paid_in_capital"]["value"],f["yield_pct"]["value"]) == (
        "1987-02-21", 1_000_000, 0)
    assert f["basic_eps"]["value"] == -1.27 and f["basic_eps"]["period"] == "2026-Q3"
    assert f["pe"]["source_catalog_url"] == ("https://data.gov.tw/dataset/11764" if kind == "listed_company"
                                            else "https://data.gov.tw/dataset/11373")
    assert f["revenue_mom_pct"]["period"] == "2026-10" and f["revenue_mom_pct"]["value"] == -0.4
    assert f["revenue_mom_pct"]["source_date"] == DAY and f["revenue_mom_pct"]["observed_at"] == "2026-11-25T06:15:00+00:00"
    serialized=json.dumps(result,ensure_ascii=False)
    assert "never-publish" not in serialized and "private-example" not in serialized and "_payload_sha256" not in serialized


def test_etf_does_not_synthesize_company_metrics(tmp_path, monkeypatch):
    save(tmp_path, ETF, native(ETF,"0050",基金簡稱="臺灣50",基金中文名稱="基金甲",基金類型="股票型",
        成立日期="0920625",上市日期="0920630",**{"標的指數/追蹤指數名稱":"指數甲","發行單位數/轉換數":"12000"}))
    touched=[]
    projected=profile.read_verified_date_projection
    def observe(source, **kw):
        touched.append(kw)
        return projected(source, **kw)
    monkeypatch.setattr(profile, "read_verified_date_projection",observe)
    result=read(tmp_path,"0050")
    assert result["instrument_type"] == "listed_etf" and result["status"] == "available"
    assert fields(result)["listed_on"]["value"] == "2003-06-30" and fields(result)["fund_units"]["value"] == 12000
    assert {"key":"company_financials","label":"公司估值、營收及財報","reason":"not_applicable"} in result["missing"]
    assert "pe" not in fields(result) and len(touched) == 1 and touched[0]["symbols"] == {"0050"}
    assert not {"基金經理人","發言人電子郵件信箱"}.intersection(touched[0]["columns"])


@pytest.mark.parametrize(("spec","cols"),[
    (LISTED,("英文簡稱","營利事業統一編號","外國企業註冊地國","普通股每股面額","私募股數","特別股","編制財務報表類型")),
    (OTC,("Symbol","UnifiedBusinessNo.","Registration","ParValueOfCommonStock","PrivateStock.shares",
          "PreferredStock.shares","PreparationOfFinancialReportType")),
])
@pytest.mark.parametrize(("currency","expected"),[
    ("新台幣 10.0000元","新台幣 10元"),("美元 0.00010元","美元 0.0001元"),("無票面金額","無票面金額"),
])
def test_additional_business_facts_preserve_original_units_and_no_country_guess(tmp_path,spec,cols,currency,expected):
    native_values=("CAP","01234567","－",currency,"0","12","1")
    save(tmp_path,spec,native(spec,**dict(zip(cols,native_values,strict=True))))
    result=read(tmp_path)
    f=fields(result)
    assert (f["english_name"]["value"],f["business_id"]["value"]) == ("CAP","01234567")
    assert f["par_value"]["value"] == expected and f["par_value"]["unit"] == ""
    assert f["private_shares"]["value"] == 0 and f["preferred_shares"]["unit"] == "股"
    assert f["report_format"]["value"] == "1" and "foreign_registration" not in f
    assert any(m["key"] == "foreign_registration" and m["reason"] == "not_reported" for m in result["missing"])


def test_etf_does_not_confuse_benchmark_with_tracking_index(tmp_path):
    save(tmp_path,ETF,native(ETF,"0050",基金簡稱="基金",基金英文名稱="Test ETF",基金統一編號="01234567",
        保管機構="保管銀行",是否包含國外成分股="否",是否設有績效指標="不適用",績效指標中文名稱="不適用",
        **{"標的指數/追蹤指數名稱":"指數甲","標的指數是否為客製化或需揭露相關資訊之指數":"否"}))
    result=read(tmp_path,"0050")
    f=fields(result)
    assert f["tracking_index"]["value"] == "指數甲" and f["foreign_constituents"]["value"] == "否"
    assert f["custom_index"]["value"] == "否" and f["custodian"]["value"] == "保管銀行"
    assert f["fund_business_id"]["value"] == "01234567" and f["fund_english_name"]["value"] == "Test ETF"
    assert not {"currency","has_benchmark","benchmark_name"}.intersection(f)
    assert any(m["key"] == "benchmark_name" and m["reason"] == "not_applicable" for m in result["missing"])


def test_download_clock_not_fiscal_period_or_report_date_and_zero_is_not_missing(tmp_path):
    fixed = {"_as_of_date":"2026-11-24","date":"2026-11-24",LISTED.issue:"1151124","公司簡稱":"甲"}
    save(tmp_path, LISTED,
        native(LISTED, **fixed,實收資本額="0",_downloaded_at_utc="2026-11-24T05:00:00Z"),
        native(LISTED, **fixed,實收資本額="100000",_downloaded_at_utc="2026-11-25T02:00:00Z"))
    prior=read(tmp_path,day="2026-11-24")
    before=read(tmp_path,now=datetime.fromisoformat("2026-11-25T09:00:00+08:00"))
    after=read(tmp_path)
    assert [fields(r)["paid_in_capital"]["value"] for r in (prior,before,after)] == [0,0,100000]
    assert after["status"] == "partial" and any(m["reason"] == "field_missing" for m in after["missing"])
    assert any(m["reason"] == "source_missing" for m in after["missing"])


@pytest.mark.parametrize("bad", [
    {"_source":"other"}, {"_dataset":"other"},
    {"_url":"https://openapi.twse.com.tw/v1/opendata/t187ap04_L"},
    {"_url":"https://openapi.twse.com.tw.evil.invalid/v1/opendata/t187ap03_L"},
    {"_payload_sha256":"missing"}, {"_as_of_date":"2026-11-24"}, {"_downloaded_at_utc":"2026-11-25T06:15:00"},
    {"date":"2026-11-25","出表日期":"1151124","_downloaded_at_utc":"2026-11-24T14:00:00Z"},
])
def test_spoofed_or_impossible_receipt_not_a_profile(tmp_path,bad):
    save(tmp_path,LISTED,native(LISTED,公司簡稱="不顯示",**bad))
    result=read(tmp_path)
    assert not result["fields"] and result["sources"][0]["status"] == "invalid_receipt"


def test_historical_valuation_requires_correct_query_and_after_close_receipt(tmp_path):
    save(tmp_path,LISTED,native(LISTED,公司簡稱="甲"))
    v=profile._VALUATION["listed_company"]
    save(tmp_path,v,native(v,本益比="19",_url=v.endpoint+"?date=20261124"),
         native(v,本益比="19",_downloaded_at_utc="2026-11-25T00:01:00Z"))
    result=read(tmp_path)
    assert "pe" not in fields(result)
    assert any(m["key"] == "pe" and m["reason"] == "invalid_receipt" for m in result["missing"])


def test_conflicting_values_and_identities_fail_closed(tmp_path):
    save(tmp_path,LISTED,native(LISTED,公司簡稱="甲"),native(LISTED,公司簡稱="另一筆"))
    assert read(tmp_path)["sources"][0]["status"] == "conflicting_observations"
    save(tmp_path,LISTED,native(LISTED,公司簡稱="甲"),native(LISTED,公司簡稱="甲"))
    assert read(tmp_path)["display_name"] == "甲"
    save(tmp_path,OTC,native(OTC,CompanyAbbreviation="乙"))
    result=read(tmp_path)
    assert not result["fields"] and result["missing"][0]["reason"] == "conflicting_identity"


def test_period_data_never_backfilled_to_month_or_quarter_end(tmp_path):
    save(tmp_path,LISTED,native(LISTED,公司簡稱="甲"))
    fin=profile._FINANCIAL["listed_company"]
    save(tmp_path,fin,native(fin,年度="115",季別="4",**{"基本每股盈餘（元）":"112.6"}))
    assert any(m["key"] == "basic_eps" and m["reason"] == "invalid_period" for m in read(tmp_path)["missing"])


@pytest.mark.parametrize(("venue","suffix","code","issued","period","catalog"),[
    ("listed_company","basi","公司代號","出表日期",("年度","季別"),"91995"),
    ("listed_company","bd","公司代號","出表日期",("年度","季別"),"91996"),
    ("listed_company","fh","公司代號","出表日期",("年度","季別"),"91999"),
    ("listed_company","ins","公司代號","出表日期",("年度","季別"),"92000"),
    ("listed_company","mim","公司代號","出表日期",("年度","季別"),"92001"),
    ("otc_company","basi","SecuritiesCompanyCode","Date",("Year","Season"),"94862"),
    ("otc_company","bd","公司代號","Date",("年度","季別"),"94863"),
    ("otc_company","fh","公司代號","出表日期",("年度","季別"),"94866"),
    ("otc_company","ins","SecuritiesCompanyCode","Date",("Year","Season"),"94867"),
    ("otc_company","mim","SecuritiesCompanyCode","Date",("Year","Season"),"94868"),
])
def test_native_sector_templates_select_eps_for_exact_issuer(tmp_path,venue,suffix,code,issued,period,catalog):
    base=profile._IDENTITY[venue]
    save(tmp_path,base,native(base,"6026",**{base.fields[0].column:"公司甲"}))
    spec=next(s for s in profile._FISCAL_TEMPLATES[venue] if s.dataset.endswith("_"+suffix))
    assert (spec.code,spec.issue,spec.period,spec.catalog) == (code,issued,period,catalog)
    args={period[0]:"115",period[1]:"3","基本每股盈餘（元）":"2.94"}
    save(tmp_path,spec,native(spec,"6026",**args),native(spec,"",**{**args,"基本每股盈餘（元）":"90"}))
    eps=fields(read(tmp_path,"6026"))["basic_eps"]
    assert (eps["value"],eps["period"],eps["source_id"],eps["source_catalog_url"]) == (
        2.94,"2026-Q3",spec.dataset,"https://data.gov.tw/dataset/"+catalog)


def test_fiscal_template_transition_and_conflict(tmp_path):
    save(tmp_path,LISTED,native(LISTED,公司簡稱="甲"))
    ci,bank=profile._FISCAL_TEMPLATES["listed_company"][:2]
    save(tmp_path,ci,native(ci,年度="115",季別="2",**{"基本每股盈餘（元）":"2"}))
    save(tmp_path,bank,native(bank,年度="115",季別="3",**{"基本每股盈餘（元）":"3"}))
    assert fields(read(tmp_path))["basic_eps"]["value"] == 3
    save(tmp_path,ci,native(ci,年度="115",季別="3",**{"基本每股盈餘（元）":"2"}))
    result=read(tmp_path)
    assert "basic_eps" not in fields(result)
    assert any(x["reason"] == "conflicting_fiscal_templates" for x in result["missing"])


def test_read_uses_working_reference_fence_not_preserved_legacy(tmp_path,monkeypatch):
    from stockagent.data import working_parquet as working
    monkeypatch.setattr(working,"admit_source_growth",lambda *a, **kw: {"state":"admitted"})
    path=tmp_path/f"{ETF.dataset}.parquet"
    original=pa.Table.from_pylist([native(ETF,"0050",基金簡稱="舊版本")])
    current=pa.Table.from_pylist([native(ETF,"0050",基金簡稱="正式新版")])
    pq.write_table(original,path)
    assert read(tmp_path,"0050")["display_name"] == "舊版本"
    working.store_table(path,original,source_identity={"provider":"test-canonical"})
    working.store_table(path,current,source_identity={"provider":"test-canonical"})
    assert pq.read_table(path).equals(original)
    assert read(tmp_path,"0050")["display_name"] == "正式新版"
    working.reference_path(path).write_text("{}",encoding="utf-8")
    result=read(tmp_path,"0050")
    assert result["status"] == "unavailable" and result["sources"][-1]["status"] == "source_unverified"
    assert "舊版本" not in json.dumps(result,ensure_ascii=False)


def test_cache_uses_canonical_source_generation_and_returns_fresh_projection(tmp_path,monkeypatch):
    save(tmp_path,ETF,native(ETF,"0050",基金簡稱="原基金"))
    calls=[]
    project=profile.read_verified_date_projection
    def observed(snapshot,**kw):
        calls.append(snapshot.path)
        return project(snapshot,**kw)
    monkeypatch.setattr(profile,"read_verified_date_projection",observed)
    result=read(tmp_path,"0050")
    result["fields"][0]["value"]="caller mutation"
    assert read(tmp_path,"0050")["display_name"] == "原基金" and len(calls) == 1
    save(tmp_path,ETF,native(ETF,"0050",基金簡稱="更名基金"))
    assert read(tmp_path,"0050")["display_name"] == "更名基金" and len(calls) == 2


@pytest.mark.parametrize(("symbol","day"),[("../2330",DAY),("2330","2026-11-26"),("2330","20261125")])
def test_reject_unbounded_query(tmp_path,symbol,day):
    with pytest.raises(ValueError):
        read(tmp_path,symbol,day=day)
