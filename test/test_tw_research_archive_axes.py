from datetime import date, datetime, timezone

import pytest

from stockagent.live.tw_research_archive_axes import native_observation, symbol_column, time_columns
from stockagent.live.tw_research_history_profile import native_time


TW = "tw-public:"
MONTH = TW + "twse_api_opendata_t187ap05_l"
Q = TW + "twse_api_opendata_t187ap06_l_ci"


def bounds(value):
    if value is None: return None
    return date.fromordinal(value[0]).isoformat(), date.fromordinal(value[1]).isoformat(), value[3]


@pytest.mark.parametrize("dataset",[
    "twse_api_opendata_t187ap05_l","twse_api_opendata_t187ap05_p","tpex_api_mopsfin_t187ap05_o",
    "tpex_api_mopsfin_t187ap05_oa","tpex_api_mopsfin_t187ap05_ob","tpex_api_t187ap05_r",
])
def test_monthly_native_roc_not_capture_or_publication_date(dataset):
    day={"date":"2026-07-18","出表日期":"1150717","資料年月":"11506","公司代號":"2330"}
    original=day.copy(); dataset=TW+dataset
    cols=time_columns(dataset,day,"date")
    assert cols==("資料年月",) and symbol_column(dataset,day)=="公司代號"
    assert bounds(native_observation(day,cols,dataset=dataset))==("2026-06-01","2026-06-30","month")
    assert day==original


@pytest.mark.parametrize(("label","start","end"),[
    ("10902","2020-02-01","2020-02-29"),("2024/02","2024-02-01","2024-02-29"),
    (11511,"2026-11-01","2026-11-30"),("202601","2026-01-01","2026-01-31"),
])
def test_month_bounds_are_real_calendar_periods(label,start,end):
    assert bounds(native_observation({"資料年月":label},("資料年月",),dataset=MONTH))==(start,end,"month")


@pytest.mark.parametrize("val",[None,True,"005001","11513","foobar",11511.0,"11502/03","2026-02-01"])
def test_missing_or_bad_period_never_borrows_capture_date(val):
    row={"date":"2026-07-18","資料年月":val}
    assert native_observation(row,("資料年月",),dataset=MONTH) is None
    assert native_observation(row,("date",),dataset=MONTH) is None
    assert time_columns(MONTH,["date"],"date")==()


@pytest.mark.parametrize(("dataset","year","quarter","instrument"),[
    ("twse_api_opendata_t187ap06_l_ci","年度","季別","公司代號"),
    ("twse_api_opendata_t187ap07_l_fh","年度","季別","公司代號"),
    ("tpex_api_mopsfin_t187ap06_o_ci","Year","Season","SecuritiesCompanyCode"),
    ("tpex_api_mopsfin_t187ap06_o_bd","年度","季別","公司代號"),
    ("tpex_api_mopsfin_t187ap06_u_bd","年度","季別","SecuritiesCompanyCode"),
    ("tpex_api_mopsfin_t187ap07_o_ci","年度","季別","SecuritiesCompanyCode"),
    ("tpex_api_mopsfin_t187ap07_o_fh","Year","Season","SecuritiesCompanyCode"),
])
def test_reports_retain_native_fiscal_quarter_not_quarterly_flow(dataset,year,quarter,instrument):
    row={year:"115",quarter:"3","date":"2026-11-25",instrument:"2330"}
    dataset=TW+dataset;cols=time_columns(dataset,row,"date")
    assert cols==(year,quarter) and symbol_column(dataset,row)==instrument
    assert bounds(native_observation(row,cols,dataset=dataset))==("2026-07-01","2026-09-30","quarter")


def test_unknown_or_ambiguous_fiscal_schema_fails_closed():
    row={"date":"2026-11-25","年度":115,"季別":"5"}
    assert native_observation(row,time_columns(Q,row,"date"),dataset=Q) is None
    assert time_columns(Q,["date","Year","季別"],"date")==()
    assert time_columns(Q,["date","年度","季別","Year","Season"],"date")==()
    assert symbol_column(Q,["公司代號","SecuritiesCompanyCode"]) is None
    assert bounds(native_observation({"年度":"2025","季別":"04"},("年度","季別"),dataset=Q))==("2025-10-01","2025-12-31","quarter")


@pytest.mark.parametrize(("dataset","key","value","result"),[
    ("twse_etf_fund_basic","出表日期","1151124","2026-11-24"),
    ("tpex_basic_company","Date",1151124,"2026-11-24"),
    ("twse_listed_company_basic","出表日期","115/11/24","2026-11-24"),
    ("tdcc_shareholding_distribution","\ufeff資料日期","20260709","2026-07-09"),
    ("data_gov_tdcc_shareholding_distribution","資料日期","2026-09-11","2026-09-11"),
])
def test_native_report_or_holdings_observation_not_capture(dataset,key,value,result):
    row={"date":"2026-11-25",key:value}; ds=TW+dataset;cols=time_columns(ds,row,"date")
    assert cols==(key,) and bounds(native_observation(row,cols,dataset=ds))==(result,result,"day")


def test_native_language_aliases_cannot_disagree_or_mask_a_corrupt_value():
    ds=TW+"taifex_daily_futures"
    row={"date":"2026-11-26","Date":"20261124","日期":None}
    cols=time_columns(ds,row,"date")
    assert cols==("Date","日期")
    assert bounds(native_observation(row,cols,dataset=ds))==("2026-11-24","2026-11-24","day")
    assert native_observation({**row,"日期":"2026-11-24"},cols,dataset=ds)==native_observation(row,cols,dataset=ds)
    assert native_observation({**row,"日期":"2026-11-23"},cols,dataset=ds) is None
    assert native_observation({**row,"日期":"bad"},cols,dataset=ds) is None
    assert native_observation({"date":row["date"]},(),dataset=ds) is None
    assert symbol_column(ds,["Contract","契約代號"]) is None


@pytest.mark.parametrize(("dataset","key","native","expected","grain"),[
    ("physical:etf:sec-companyfacts","period_end","2020-05-01","2020-05-01","day"),
    ("physical:free-public:observations","event_ts_utc","2022-09-30T00:00:00+00:00","2022-09-30","timestamp"),
    ("tej:desktop:5450abaff4b4308529ffe772","YYMMDD","2026/11/10","2026-11-10","day"),
    ("tw-public:taifex_large_trader_futures_oi","日期","20261029","2026-10-29","day"),
])
def test_recovered_sources_use_observation_not_fiscal_label_or_ingestion(dataset,key,native,expected,grain):
    row={"date":"2026-11-24","period":"A 1 - 10 天","fiscal_period":"Q1","available_at_utc":"2026-11-24T22:30:26+00:00",key:native}
    cols=time_columns(dataset,row,"date")
    assert cols==(key,)
    assert bounds(native_observation(row,cols,dataset=dataset))==(expected,expected,grain)
    assert native_observation(row,("date",),dataset=dataset) is None


def test_archive_census_requires_nonblank_observation_and_rechecks_undated():
    from scripts.audit_tw_research_archive import has_value, unresolved

    assert has_value({"state":"observed","value":0})
    assert not has_value({"state":"observed","value":"  "})
    assert unresolved({"status":"value_undated"})
    assert unresolved({"status":"value_date_unresolved"})
    assert not unresolved({"status":"value_and_date_verified"})


def test_fund_symbol_is_not_the_holding_and_period_parsing_is_source_bound():
    assert symbol_column(TW+"twse_etf_fund_basic",["基金代號","基金統一編號"])=="基金代號"
    assert symbol_column("finmind:sponsor:TaiwanStockActiveETFHolding",["stock_id","component_stock_id"])=="stock_id"
    assert symbol_column("finmind:sponsor:TaiwanStockActiveETFHolding",["component_stock_id"]) is None
    ds="private:other";row={"source_index":"11506","資料年月":"11506","基金代號":"0050"}
    assert time_columns(ds,row,"source_index")==("source_index",)
    assert native_observation(row,("source_index",),dataset=ds) is None and symbol_column(ds,row) is None
    val=datetime(2026,11,25,9,30,tzinfo=timezone.utc)
    assert native_observation({"stamp":val},("stamp",),dataset=ds)==native_time(val)
    assert time_columns(ds,["date"],None)==()
