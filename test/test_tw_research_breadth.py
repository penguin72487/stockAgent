"""Stock population, source, causal-clock and archived-vintage contracts."""

from datetime import datetime
import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live import tw_research_breadth as breadth


DAY = "2026-11-25"
OLD = "2026-11-24"
NOW = datetime.fromisoformat("2026-11-26T08:00:00+08:00")
EARLY = "2026-11-25T06:00:00Z"
LATE = "2026-11-25T17:12:00Z"
OTC = breadth._OTC


def _view(repo, **kw):
    args = dict(asof="2026-11-26", now=NOW, limit=120, owner=True)
    return breadth.build_market_breadth(repo, **(args | kw))


def _dump(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()


def _raw_write(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)


def _table(root, name, rows):
    root.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), root / (name + ".parquet"))


def _tw_doc(day=DAY):
    # Native "stocks" are a column, not a hard-coded ordinal or code regex.
    return {
        "stat": "OK",
        "date": day.replace("-", ""),
        "type": "ALLBUT0999",
        "params": {"date": day.replace("-", ""), "type": "ALLBUT0999"},
        "tables": [
            {
                "title": "漲跌證券數合計",
                "fields": ["股票", "整體市場", "類型"],
                "data": [
                    ["39(4)", "1,291(28)", "上漲(漲停)"],
                    ["1,033(46)", "8,900(60)", "下跌(跌停)"],
                    ["14", "200", "持平"],
                    ["2", "999", "未成交"],
                    ["0", "300", "無比價"],
                ],
            },
            {
                "title": f"{int(day[:4]) - 1911}年{day[5:7]}月{day[8:]}日 價格指數(臺灣證券交易所)",
                "fields": ["指數", "收盤指數", "漲跌百分比(%)"],
                "data": [
                    ["半導體類指數", "1234.5", "-2.46"],
                    ["食品類指數", "981.1", "0.00"],
                    ["非指數", "5", "88"],
                    ["其他類指數", "7", "--"],
                    ["矛盾類指數", "44", "2.3"],
                    ["矛盾類指數", "45", "2.5"],
                    ["異常類指數", "3", "-100.01"],
                ],
            },
            {
                "title": "報酬指數(臺灣證券交易所)",
                "fields": ["指數", "漲跌百分比(%)"],
                "data": [["半導體類指數", "57.80"]],
            },
        ],
    }


def _tw_write(root, day=DAY, *, at=EARLY, doc=None, extra=None):
    content = _dump(doc or _tw_doc(day))
    sha = hashlib.sha256(content).hexdigest()
    rel = "raw/twse_daily_ohlcv/" + day + ".json"
    _raw_write(root / rel, content)
    path = root / "state/journals/twse_daily_ohlcv.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {
        "dataset": "twse_daily_ohlcv",
        "status": "data",
        "source": "network",
        "date": day,
        "raw_sha256": sha,
        "raw_size": len(content),
        "raw_path": rel,
        "recorded_at_utc": at,
        "url": "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?type=ALLBUT0999&response=json&date="
        + day.replace("-", ""),
    }
    with path.open("ab") as f:
        f.write(_dump(data | (extra or {})) + b"\n")
    return root / rel, sha, content


def _otc(root, *, native="1151125", at=LATE, extra=None):
    item = {
        "Date": native,
        "ListedCompanyNumbers": "898",
        "PriceRiseCompanyNumbers": "66",
        "PriceDeclineCompanyNumbers": "774",
        "PriceFlatCompanyNumbers": "26",
        "UnmatchedCompanyNumbersSuspensionStocksIncluded": "32",
        "LimitUpCompanyNumbers": "3",
        "LimitDownCompanyNumbers": "54",
    } | (extra or {})
    blob = _dump([item])
    sha = hashlib.sha256(blob).hexdigest()
    _raw_write(root / "raw" / OTC / (sha[:16] + ".json"), blob)
    return {
        **item,
        "_dataset": OTC,
        "_url": breadth._OTC_URL,
        "_source": "TPEX OpenAPI",
        "_downloaded_at_utc": at,
        "_payload_sha256": sha,
    }


def _profile(day, sid, ind, venue="TPEx", at=None, sha="a" * 64):
    name, date_col, symbol_col, industry, source, url = breadth._DIMS[venue]
    return {
        date_col: breadth._native_roc(day),
        symbol_col: sid,
        industry: ind,
        "_dataset": name,
        "_source": source,
        "_url": url,
        "_downloaded_at_utc": at or day + "T06:02:00Z",
        "_payload_sha256": sha,
    }


def _quote(day, sid, delta, vol="1000", close="40.0", venue="TPEx", at=None, sign="+"):
    common = {
        "date": day,
        "成交股數": vol,
        "_source": venue,
        "_downloaded_at_utc": at or day + "T06:30:00Z",
    }
    if venue == "TPEx":
        return common | {
            "_dataset": "tpex_daily_ohlcv",
            "代號": sid,
            "成交股數": vol,
            "收盤": close,
            "漲跌": delta,
            "_url": "https://www.tpex.org.tw/www/zh-tw/afterTrading/otc?type=EW&date="
            + day.replace("-", "/"),
        }
    return common | {
        "_dataset": "twse_daily_ohlcv",
        "證券代號": sid,
        "漲跌(+/-)": sign,
        "收盤價": close,
        "漲跌價差": delta,
        "_url": "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?type=ALLBUT0999&date="
        + day.replace("-", ""),
    }


def _by_market(result):
    return {row["market"]: row for row in result["rows"]}


def test_native_stock_fields_true_aggregate_not_entire_market_and_rotation(tmp_path):
    root = tmp_path / "data_tw_public"
    _, sha, _ = _tw_write(root)
    otc = _otc(root)
    _table(root, OTC, [otc, otc])
    report = _view(tmp_path)
    assert report["status"] == "verified"
    tw, ot = _by_market(report)["TWSE"], _by_market(report)["TPEx"]
    assert (
        tw["advances"],
        tw["declines"],
        tw["unchanged"],
        tw["nontraded"],
        tw["no_comparison"],
        tw["total"],
        tw["eligible"],
    ) == (39, 1033, 14, 2, 0, 1088, 1086)
    assert (tw["limit_up"], tw["limit_down"], tw["source_sha256"]) == (4, 46, sha)
    assert tw["advance_pct"] == pytest.approx(39 / 1086 * 100)
    assert (
        ot["advances"],
        ot["declines"],
        ot["unchanged"],
        ot["nontraded"],
        ot["no_comparison"],
        ot["total"],
        ot["eligible"],
    ) == (66, 774, 26, 32, None, 898, 866)
    assert ot["source_sha256"] == otc["_payload_sha256"]
    assert ot["date"] == DAY and ot["observed_at"].startswith("2026-11-26T01:12")
    assert len(report["cross_market"]) == 1
    assert report["cross_market"][0]["net_pct_spread"] == pytest.approx(
        tw["net_pct"] - ot["net_pct"]
    )
    matrix = report["heatmaps"][0]
    assert (
        matrix["key"] == "twse_sector_price_change"
        and matrix["dates"] == [DAY]
        and matrix["unit"] == "%"
    )
    assert dict(zip([v["key"] for v in matrix["categories"]], matrix["values"][0])) == {
        "半導體類指數": -2.46,
        "食品類指數": 0.0,
    }
    assert len(report["series"]) == 6
    old = _view(tmp_path, asof=DAY)
    assert set(_by_market(old)) == {"TWSE"} and not old["cross_market"]
    not_yet = _view(
        tmp_path, asof=DAY, now=datetime.fromisoformat("2026-11-25T13:45:00+08:00")
    )
    assert not_yet["rows"] == [] and not not_yet["heatmaps"]


def test_old_all_securities_is_not_a_stock_denominator_and_raw_zero_has_no_percent(
    tmp_path,
):
    root = tmp_path / "data_tw_public"
    old = _tw_doc(OLD)
    old["tables"][0]["fields"][0] = "其他證券"
    _tw_write(root, OLD, at=OLD + "T07:00:00Z", doc=old)
    new = _tw_doc()
    for row in new["tables"][0]["data"]:
        row[0] = "0(0)" if "停)" in row[2] else "7" if row[2] == "未成交" else "0"
    _tw_write(root, doc=new)
    out = _view(tmp_path)
    assert out["gaps"] == [
        {"date": OLD, "market": "TWSE", "reason": "stock_only_column_not_published"}
    ]
    assert (
        len(out["rows"]) == 1
        and out["rows"][0]["advance_pct"] is out["rows"][0]["net_pct"] is None
    )
    assert out["rows"][0]["unknown"] == 0 and out["rows"][0]["total"] == 7
    assert out["heatmaps"][0]["dates"] == [OLD, DAY]


@pytest.mark.parametrize(
    "bad", ["40(41)", "9,32(2)", "-5(0)", "1e12(6)", "9,007,199,254,740,992(0)"]
)
def test_inconsistent_and_unsafe_counts_do_not_erase_independent_sector_observations(
    tmp_path, bad
):
    root = tmp_path / "data_tw_public"
    doc = _tw_doc()
    doc["tables"][0]["data"][0][0] = bad
    _tw_write(root, doc=doc)
    r = _view(tmp_path)
    assert (
        r["rows"] == []
        and r["heatmaps"]
        and r["gaps"][0]["reason"] == "inconsistent_official_counts"
    )


def test_original_otc_document_is_verified_not_its_plausible_normalized_string(
    tmp_path,
):
    root = tmp_path / "data_tw_public"
    source = _otc(root, at=EARLY)
    invalid = source | {
        "PriceRiseCompanyNumbers": "67",
        "PriceFlatCompanyNumbers": "25",
    }
    _table(root, OTC, [invalid])
    assert not _view(tmp_path)["rows"]
    _table(root, OTC, [source])
    assert _view(tmp_path)["rows"][0]["advances"] == 66
    raw = root / "raw" / OTC / (source["_payload_sha256"][:16] + ".json")
    raw.write_bytes(b"[]")
    assert not _view(tmp_path)["rows"]


def test_unknown_residual_vs_bad_and_same_clock_conflicting_otc_official_reports(
    tmp_path,
):
    root = tmp_path / "data_tw_public"
    valid = _otc(root, at=EARLY, extra={"ListedCompanyNumbers": "900"})
    _table(root, OTC, [valid])
    row = _view(tmp_path)["rows"][0]
    assert (row["unknown"], row["nontraded"], row["eligible"]) == (2, 32, 866)
    revised = _otc(root, at=LATE, extra={"ListedCompanyNumbers": "10"})
    _table(root, OTC, [valid, revised])
    assert not _view(tmp_path)["rows"] and len(_view(tmp_path, asof=DAY)["rows"]) == 1
    conflict = _otc(root, at=EARLY)
    _table(root, OTC, [valid, conflict])
    assert not _view(tmp_path)["rows"]


def test_raw_revisions_require_own_digest_and_recorded_at_never_current_backfill(
    tmp_path,
):
    root = tmp_path / "data_tw_public"
    path, oldsha, body = _tw_write(root)
    doc = _tw_doc()
    doc["tables"][0]["data"][0][0] = "40(4)"
    _, sha, _ = _tw_write(root, at=LATE, doc=doc)
    assert _view(tmp_path)["rows"][0]["source_sha256"] == sha
    assert not _view(tmp_path, asof=DAY)["rows"]
    _raw_write(
        root / "raw/.close_evidence" / oldsha / breadth._TSE / (DAY + ".json"), body
    )
    assert _view(tmp_path, asof=DAY)["rows"][0]["advances"] == 39
    path.write_bytes(path.read_bytes().replace(b"40(4)", b"41(4)"))
    assert not _view(tmp_path)["rows"]  # no fallback to older vintage


def test_same_clock_conflict_and_wrong_source_url_cannot_invent_a_count(tmp_path):
    root = tmp_path / "data_tw_public"
    _tw_write(root)
    doc = _tw_doc()
    doc["tables"][0]["data"][0][0] = "40(4)"
    _tw_write(root, doc=doc)
    _tw_write(root, OLD, extra={"url": "https://example.test/MI_INDEX"})
    result = _view(tmp_path)
    assert not result["rows"] and result["coverage"]["source_start"] == DAY
    assert [g["reason"] for g in result["gaps"]] == ["conflicting_receipts"]


def test_dated_issuer_universe_not_shapes_point_in_time_join_fallback_and_missing_quantities(
    tmp_path,
):
    root = tmp_path / "data_tw_public"
    ids = ["1001", "1100", "1200", "1300", "1400", "1500", "1600", "1700", "1800"]
    _table(
        root,
        "tpex_basic_company",
        [
            *[_profile(DAY, s, "24" if j < 4 else "22") for j, s in enumerate(ids)],
            *[_profile(OLD, s, "24") for s in ("1001", "1900")],
            _profile(DAY, "EXCLUDE", "20", at="2026-11-26T12:00:00Z"),
        ],
    )
    _table(
        root,
        "tpex_daily_ohlcv",
        [
            _quote(OLD, "1001", "-2.00"),
            _quote(OLD, "1900", "1.60"),
            _quote(DAY, "1001", "+2.30"),
            _quote(DAY, "1100", "-0.5"),
            _quote(DAY, "1200", "0.00"),
            _quote(DAY, "1300", "--", "0", "---"),
            _quote(DAY, "1400", "除息"),
            _quote(DAY, "1500", "-"),
            _quote(DAY, "1600", "-0.2"),
            _quote(DAY, "1600", "+0.1"),
            _quote(DAY, "1800", "2", "1,0"),
            _quote(DAY, "0050", "29"),
            _quote(DAY, "8888", "29"),
        ],
    )
    got = _view(tmp_path, start=DAY, end=DAY)
    row = _by_market(got)["TPEx"]
    assert row["basis"] == "matched_dated_issuer_sample"
    assert (
        row["advances"],
        row["declines"],
        row["unchanged"],
        row["nontraded"],
        row["no_comparison"],
        row["unknown"],
        row["eligible"],
        row["total"],
    ) == (1, 1, 1, 1, 1, 4, 3, 9)
    assert (
        row["unmatched_issuers"],
        row["unclassified_quote"],
        row["quote_rows_outside_roster"],
    ) == (1, 3, 2)
    assert row["roster_source_sha256"] == "a" * 64
    assert (
        row["previous_roster_date"],
        row["added_since_previous_roster"],
        row["removed_since_previous_roster"],
    ) == (OLD, 8, 1)
    matrix = got["heatmaps"][0]
    assert matrix["key"] == "tpex_industry_net_breadth"
    assert [
        (k["key"], n, t, v)
        for k, n, t, v in zip(
            matrix["categories"],
            matrix["denominators"][0],
            matrix["totals"][0],
            matrix["values"][0],
        )
    ] == [("22", 0, 5, None), ("24", 3, 4, 0.0)]
    assert not got["cross_market"]


def test_twse_quote_sign_not_absolute_delta_and_earlier_issuer_generation_not_used(
    tmp_path,
):
    root = tmp_path / "data_tw_public"
    _table(
        root,
        "twse_listed_company_basic",
        [
            *[_profile(OLD, f"100{i}", "24", venue="TWSE") for i in range(5)],
            _profile(OLD, "9999", "24", venue="TWSE", at=OLD + "T05:00:00Z"),
        ],
    )
    _table(
        root,
        "twse_daily_ohlcv",
        [
            *[
                _quote(OLD, f"100{i}", amt, venue="TWSE", sign=s)
                for i, (s, amt) in enumerate(
                    [("+", "2"), ("-", "5"), ("", "0"), ("X", "0"), ("-", "0")]
                )
            ],
            _quote(OLD, "9999", "4", venue="TWSE", sign="+"),
            _quote(DAY, "1001", "4", venue="TWSE", sign="+"),
        ],
    )
    old = _view(tmp_path, start=OLD, end=OLD)["rows"][0]
    assert (
        old["advances"],
        old["declines"],
        old["unchanged"],
        old["no_comparison"],
        old["unknown"],
        old["total"],
    ) == (1, 1, 1, 1, 1, 5)
    assert _view(tmp_path, start=DAY, end=DAY)["rows"] == []


def test_paging_pins_vintage_and_query_and_preserves_all_history(tmp_path):
    root = tmp_path / "data_tw_public"
    earliest = "2004-02-11"
    for d in (earliest, OLD, DAY):
        _tw_write(root, d, at=d + "T06:10:00Z")
    first = _view(tmp_path, limit=1)
    assert first["coverage"]["source_start"] == earliest
    mid = _view(tmp_path, limit=1, cursor=first["next_cursor"])
    final = _view(tmp_path, limit=1, cursor=mid["next_cursor"])
    assert [[row["date"] for row in r["rows"]] for r in (first, mid, final)] == [
        [DAY],
        [OLD],
        [earliest],
    ]
    assert not final["next_cursor"]
    assert (
        _view(tmp_path, limit=1, start=OLD, cursor=first["next_cursor"])["status"]
        == "source_changed"
    )
    _tw_write(root, DAY, at=LATE)
    assert (
        _view(tmp_path, limit=1, cursor=first["next_cursor"])["status"]
        == "source_changed"
    )


def test_owner_and_registered_storage_root_and_redirected_children(tmp_path):
    assert _view(tmp_path / "absent", owner=False)["status"] == "restricted"
    assert _view(tmp_path / "absent", owner=1)["status"] == "restricted"
    for bad in (
        {"end": "2026-11-28"},
        {"asof": "20261125"},
        {"now": NOW.replace(tzinfo=None)},
        {"limit": 0},
        {"limit": True},
        {"cursor": "../../"},
    ):
        with pytest.raises(ValueError):
            _view(tmp_path, **bad)
    root = tmp_path / "data_tw_public"
    approved = tmp_path / "service_data/stockagent-live/data_tw_public"
    _tw_write(approved)
    root.symlink_to(approved, target_is_directory=True)
    assert _view(tmp_path)["rows"]
    root.unlink()
    other = tmp_path / "arbitrary"
    _tw_write(other)
    root.symlink_to(other, target_is_directory=True)
    assert _view(tmp_path)["status"] == "unavailable"
    root.unlink()
    root.mkdir()
    (root / "state").symlink_to(other / "state", target_is_directory=True)
    assert not _view(tmp_path)["rows"]
    (root / (OTC + ".parquet")).symlink_to(other / "no-such.parquet")
    assert _view(tmp_path)["status"] == "unavailable"


def test_industry_labels_bind_venue_and_classification_date_without_fabricating_names():
    assert breadth._industry_label("TPEx", "24", DAY, DAY) == "半導體業（24）"
    assert breadth._industry_label("TWSE", "17", DAY, DAY) == "金融保險（17）"
    assert breadth._industry_label("TPEx", "17", DAY, DAY) == "金融業（17）"
    assert (
        breadth._industry_label("TWSE", "35", "2019-01-01", "2019-01-01") == "產業 35"
    )
    assert breadth._industry_label("TWSE", "35", DAY, DAY) == "綠能環保（35）"
    assert (
        breadth._industry_label("TWSE", "16", "2006-01-01", DAY)
        == "觀光事業／餐旅（16）"
    )
    assert breadth._industry_label("TWSE", "99", DAY, DAY) == "產業 99"
