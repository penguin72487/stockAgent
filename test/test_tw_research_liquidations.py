import json
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode, urlsplit

import pytest

from stockagent.live.tw_research_library import build_research_library, research_library_query


NOW = datetime.fromisoformat("2026-11-29T19:00:00+08:00")
BASE = {"kind": "topic", "scope": "market", "topic": "liquidations", "asof": "2026-11-29"}


# Historical golden rows, independent of current source downloads, credentials and clock.
@pytest.fixture(autouse=True)
def verified_reader_snapshot(tmp_path, monkeypatch):
    from stockagent.live import tw_research_liquidations as reader
    root = tmp_path/"index"
    root.mkdir()
    rows = json.loads(r'''[{"case_key":"pcdv-107-493","date":"2018-02-06","product":"TXO 臺指選擇權","position":"賣方賣權（買回）","quantity":150,"time_note":"09:01:53 開始執行","execution_start":"09:01:53","fill_price":null,"decision_date":"2023-02-17","label":"新北地院 107 年度重訴字第 493 號","url":"https://judgment.judicial.gov.tw/FJUD/printData.aspx?id=PCDV,107,%25u91cd%25u8a34,493,20230217,2","evidence":"裁判採認期交所查核與成交清單；150 口為該案合計，未逐一列出契約。","observed_at":"2026-11-26T13:18:00+08:00","parts":[{"position":"賣方賣權（買回）","quantity":150,"contract":null,"strike":null}]},{"case_key":"tphv-108-1268","date":"2018-02-06","product":"TXO 臺指選擇權","position":"週選買權、賣權；含多單與空單","quantity":640,"time_note":"約 09:59 執行（非逐口成交時刻）","execution_start":null,"fill_price":null,"decision_date":"2021-10-05","label":"臺灣高院 108 年度上字第 1268 號","url":"https://judgment.judicial.gov.tw/FJUD/printData.aspx?id=TPHV,108,%25u4e0a,1268,20211005,1","evidence":"不爭執事項三㈡列出各部位並確認翌日按市價平倉；只計 B～I 的臺指週選，排除 A 項 8 口個股期貨。","observed_at":"2026-11-29T18:34:00+08:00","parts":[{"position":"買權多單（賣出）","quantity":8,"contract":"2018-02 週契約（未列週別）","strike":10900},{"position":"買權多單（賣出）","quantity":152,"contract":"2018-02 週契約（未列週別）","strike":10950},{"position":"買權空單（買回）","quantity":136,"contract":"2018-02 週契約（未列週別）","strike":11100},{"position":"買權空單（買回）","quantity":24,"contract":"2018-02 週契約（未列週別）","strike":11150},{"position":"賣權多單（賣出）","quantity":136,"contract":"2018-02 週契約（未列週別）","strike":11100},{"position":"賣權多單（賣出）","quantity":24,"contract":"2018-02 週契約（未列週別）","strike":11150},{"position":"賣權空單（買回）","quantity":8,"contract":"2018-02 週契約（未列週別）","strike":10900},{"position":"賣權空單（買回）","quantity":152,"contract":"2018-02 週契約（未列週別）","strike":10950}]},{"case_key":"foi-104-1846","date":"2015-08-24","product":"迷你台指期貨（原載 FIMTX）","position":"多單 5 口、空單 1 口","quantity":6,"time_note":"10:52～10:53 間平倉（分鐘區間）","execution_start":null,"fill_price":null,"decision_date":"2016-03-25","label":"金融消費評議中心 104 年評字第 001846 號","url":"https://ods.foi.org.tw/download.aspx?article=1040014731","evidence":"評議書第 3 頁列雙方不爭執的部位與平倉區間，第 5～6 頁核對成交回報及日對帳單。月份照原文，不推算到期年份。","observed_at":"2026-11-29T18:34:00+08:00","parts":[{"position":"期貨多單（賣出）","quantity":5,"contract":"3 月（未載年份）","strike":null},{"position":"期貨空單（買回）","quantity":1,"contract":"6 月（未載年份）","strike":null}]}]''')
    (root/"published.json").write_text(json.dumps({"schema":"tw_liquidation_events_v1","rows":rows}))
    monkeypatch.setattr(reader, "INDEX", root)
    return root


def request(*, now=NOW, owner=True, **fields):
    result = build_research_library(
        repo=Path("/nonexistent"), query=research_library_query(urlencode(BASE | fields)),
        now=now, owner=owner,
    )
    assert result["read_only"] and result["view"] == "liquidations"
    return result["sections"][0]


def test_direct_evidence_for_court_quantity_is_not_a_market_fill_series():
    result = request(start="2018-02-06", end="2018-02-06")
    assert result["status"] == "partial"
    assert result["market_wide"]["status"] == "unavailable"
    assert "缺資料不代表 0 口" in result["market_wide"]["note"]
    assert {f["key"] for f in result["columns"]} == {
        "date", "product", "position", "quantity", "time_note", "fill_price", "price_detail", "label", "decision_date",
    }
    assert "series" not in result
    row, = [r for r in result["rows"] if r["case_key"] == "pcdv-107-493"]
    assert row["date"] == "2018-02-06" and row["decision_date"] == "2023-02-17"
    assert row["product"].startswith("TXO") and row["label"].endswith("493 號")
    assert row["quantity"] == 150 and row["fill_price"] is None
    assert row["execution_start"] == "09:01:53" and "fill_time" not in row
    assert row["url"].startswith("https://judgment.judicial.gov.tw/")
    assert not ({"account", "open_interest", "max_pain", "settlement"} & row.keys())


def test_market_has_only_free_sources_and_no_fictional_fill_price_or_market_total():
    result = request()
    assert "market_total" not in result and "series" not in result
    assert all(r["fill_price"] is None for r in result["rows"])
    keys = [r["case_key"] for r in result["rows"]]
    assert len(keys) == len(set(keys)) == 3
    assert all(r["quantity"] == sum(p["quantity"] for p in r["parts"]) for r in result["rows"])
    assert all(urlsplit(r["url"]).hostname in {"judgment.judicial.gov.tw", "ods.foi.org.tw"} for r in result["rows"])
    payload = json.dumps(result, ensure_ascii=False)
    for deny in ("edatashop.", "/hisAppForm", "申購", "付費成交", "137 口", "1,180 點", "1210點"):
        assert deny not in payload


def test_2018_cases_do_not_multiply_events_by_legs_or_include_stock_futures():
    source = request(start="2018-02-06", end="2018-02-06")
    by_key = {r["case_key"]: r for r in source["rows"]}
    assert set(by_key) == {"pcdv-107-493","tphv-108-1268"}
    option = by_key["tphv-108-1268"]
    assert option["product"].startswith("TXO") and option["quantity"] == 640
    assert option["execution_start"] is None and "09:59" in option["time_note"]
    assert [(p["position"], p["strike"], p["quantity"]) for p in option["parts"]] == [
        ("買權多單（賣出）", 10900, 8), ("買權多單（賣出）", 10950, 152),
        ("買權空單（買回）", 11100, 136), ("買權空單（買回）", 11150, 24),
        ("賣權多單（賣出）", 11100, 136), ("賣權多單（賣出）", 11150, 24),
        ("賣權空單（買回）", 10900, 8), ("賣權空單（買回）", 10950, 152),
    ]
    assert all("未列週別" in p["contract"] for p in option["parts"])
    assert option["fill_price"] is None and "個股期貨" in option["evidence"]
    assert by_key["pcdv-107-493"]["parts"][0]["strike"] is None


def test_futures_award_returns_its_actual_interval_and_both_months_without_inferred_years():
    r, = request(start="2015-08-24", end="2015-08-24")["rows"]
    assert r["case_key"] == "foi-104-1846" and r["quantity"] == 6
    assert r["execution_start"] is None and "10:52～10:53" in r["time_note"]
    assert r["decision_date"] == "2016-03-25"
    assert [(p["contract"], p["position"], p["quantity"], p["strike"]) for p in r["parts"]] == [
        ("3 月（未載年份）", "期貨多單（賣出）", 5, None),
        ("6 月（未載年份）", "期貨空單（買回）", 1, None),
    ]


@pytest.mark.parametrize("start,end", (
    ("2018-02-07", "2018-02-07"), ("2018-02-05", "2018-02-05"),
    ("2023-02-17", "2023-02-17"), ("2026-11-26", "2026-11-26"),
))
def test_no_case_in_selected_interval_is_not_a_zero_trade_count(start, end):
    result = request(start=start, end=end)
    assert result["status"] == "not_observed" and result["rows"] == []
    assert result["market_wide"]["status"] == "unavailable"
    assert result["coverage"]["source_start"] == "2015-08-24"
    assert "page_start" not in result["coverage"]
    assert len(result["channels"]) >= 3


def test_verification_clock_is_distinct_from_trade_date_and_court_date():
    for result in (
        request(asof="2018-02-06", end="2018-02-06"),
        request(asof="2023-02-17", end="2018-02-06"),
        request(asof="2026-11-26", now=datetime.fromisoformat("2026-11-26T13:17:59+08:00"), end="2018-02-06"),
    ):
        assert result["status"] == "not_observed" and result["rows"] == []
        assert "source_start" not in result["coverage"]
    assert request(end="2018-02-06")["rows"] == request()["rows"]
    assert [r["case_key"] for r in request(asof="2026-11-26")["rows"]] == ["pcdv-107-493"]
    assert request(asof="2026-11-26", end="2015-08-24")["rows"] == []


def test_registry_and_authorization_keep_the_case_route_owner_only():
    with pytest.raises(PermissionError):
        request(owner=False)
    for fields in (
        {"scope": "stock", "symbol": "2330"},
        {"series": "open_interest"}, {"cursor": "1"},
        {"start": "2018-02-07", "end": "2018-02-06"},
    ):
        with pytest.raises(ValueError):
            research_library_query(urlencode(BASE | fields))
    with pytest.raises(ValueError, match="out-of-scope"):
        request(end="2026-11-30")


def test_missing_snapshot_is_not_an_empty_verified_range(verified_reader_snapshot):
    (verified_reader_snapshot/"published.json").unlink()
    assert request()["status"]=="unavailable"
    assert request()["rows"]==[]
