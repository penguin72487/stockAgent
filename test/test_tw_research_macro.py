"""Public series must be source licensed and native-period / vintage correct."""
import json
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live import tw_research_macro as macro


INDEX = {s.key: s for s in macro._INDICATORS}
NOW = datetime.fromisoformat("2026-11-25T13:00:00+08:00")


def _row(key, at, native, value, **updates):
    spec = INDEX[key]
    partition = datetime.fromisoformat(at).astimezone(macro._TW).date().isoformat()
    return {"_source": "data.gov.tw", "_dataset": spec.dataset, "_data_gov_id": str(spec.gov_id),
            "_resource": spec.resource, "_url": spec.download, "_downloaded_at_utc": at, "date": partition,
            **dict(spec.select), **dict(zip(spec.native, native, strict=True)), spec.amount: value, **updates}


def _store(root, key, rows):
    spec = INDEX[key]
    metadata = root / "metadata" / f"{spec.dataset}.json"
    metadata.parent.mkdir(exist_ok=True, parents=True)
    metadata.write_text(json.dumps({"license": "1", "datasetId": spec.gov_id, "publisherContactEmail": "private",
                                    "distribution": [{"resourceDownloadUrl": spec.download}]}))
    pq.write_table(pa.Table.from_pylist(rows), root / f"{spec.dataset}.parquet")
    return metadata


def _read(root, key, *, day="2026-11-25", now=NOW):
    return next(row for row in macro.build_macro_observations(root, day=day, now=now) if row["key"] == key)


def test_capture_time_is_not_period_or_release_time_and_full_vintages_never_splice(tmp_path):
    key = "unemployment"
    old, new = "2026-11-20T01:00:00+00:00", "2026-11-25T02:15:00+00:00"
    _store(tmp_path, key, [
        _row(key, old, ["2026M08"], "3.1"), _row(key, old, ["2026M09"], "3.2"),
        _row(key, new, ["2026M09"], "3.25"), _row(key, new, ["2026M10"], "3.35"),
        _row(key, new, ["2026"], "4"), _row(key, new, ["2026M11"], "42"),  # annual or period not yet over
    ])
    a = _read(tmp_path, key, day="2026-11-24")
    b = _read(tmp_path, key, now=datetime.fromisoformat("2026-11-25T10:14:59+08:00"))
    c = _read(tmp_path, key)
    assert a["status"] == "verified" and a["series"] == b["series"]
    assert [(r["period"], r["value"]) for r in a["series"]] == [("2026-08", 3.1), ("2026-09", 3.2)]
    assert [(r["date"], r["value"]) for r in c["series"]] == [("2026-09-30", 3.25), ("2026-10-31", 3.35)]
    assert c["series"][-1]["observed_at"] == "2026-11-25T10:15:00+08:00"
    assert (c["age_days"], c["capture_age_days"]) == (25, 0)
    assert _read(tmp_path, key, day="2026-11-19")["status"] == "not_observed"
    assert "private" not in json.dumps(c)


def test_explicit_full_history_uses_latest_eligible_vintage_for_each_native_period(tmp_path):
    key="unemployment"
    _store(tmp_path,key,[_row(key,"2026-11-20T01:00:00+00:00",["2002M01"],"4.1"),
        _row(key,"2026-11-20T01:00:00+00:00",["2026M09"],"3.1"),
        _row(key,"2026-11-25T02:15:00+00:00",["2026M09"],"3.2")])
    def points(asof):
        r=next(r for r in macro.build_macro_observations(tmp_path,day=asof,now=NOW,full_history=True) if r["key"]==key)
        return [(p["period"],p["value"]) for p in r["series"]]
    assert points("2026-11-24")==[("2002-01",4.1),("2026-09",3.1)]
    assert points("2026-11-25")==[("2002-01",4.1),("2026-09",3.2)]


def test_only_exact_rights_series_receipts_and_known_trading_units_are_public(tmp_path):
    k = "cpi"
    at = "2026-11-23T01:00:00+00:00"
    meta = _store(tmp_path, k, [
        _row(k, at, ["2026M10"], "108.23"),
        _row(k, at, ["2026M09"], "90", TYPE="年增率(%)"),
        _row(k, at, ["2026M09"], "91", FREQ="A"), _row(k, at, ["2026M09"], "92", Item="一.食物類"),
        _row(k, at, ["2026M09"], "93", _data_gov_id="123"), _row(k, at, ["2026M09"], "94", _url="https://other.invalid"),
        _row(k, at, ["2026M09"], "95", _source="private"), _row(k, at, ["2026M09"], "96", _resource="other"),
        _row(k, at, ["2026M09"], "97", date="2026-11-22"), _row(k, at, ["2026M09"], "98", _dataset="other"),
        _row(k, at, ["2026M09"], "99", _downloaded_at_utc="2026-11-23T09:00:00"),
    ])
    a = _read(tmp_path, k)
    assert a["unit"] == "點（2021=100）" and [r["value"] for r in a["series"]] == [108.23]
    for changes in ({"license": "closed"}, {"datasetId": 12}, {"distribution": [{"resourceDownloadUrl": "wrong"}]}):
        grant = {"license": "1", "datasetId": INDEX[k].gov_id, "distribution": [{"resourceDownloadUrl": INDEX[k].download}]}
        meta.write_text(json.dumps({**grant, **changes}))
        assert (_read(tmp_path, k)["status"], _read(tmp_path, k)["series"]) == ("unavailable", [])


def test_quarter_indicator_is_real_seasonally_adjusted_yoy_not_qoq_or_nominal(tmp_path):
    k, at = "real_gdp_yoy_sa", "2026-11-23T00:00:00+00:00"
    _store(tmp_path, k, [_row(k, at, ["2026Q3"], "-1.27"),
                         _row(k, at, ["2026Q3"], "9", TYPE="原始值"),
                         _row(k, at, ["2026Q3"], "8", Item="金額(新臺幣百萬元)、當期價格_1.國內生產毛額:2--3合計"),
                         _row(k, at, ["2026Q4"], "7"), _row(k, at, ["2026Q8"], "6")])
    q = _read(tmp_path, k)
    assert q["frequency"] == "季" and q["series"] == [
        {"date": "2026-09-30", "period": "2026-Q3", "value": -1.27, "observed_at": "2026-11-23T08:00:00+08:00"}]


def test_customs_roc_negative_and_zero_conflicts_not_fabricated_then_generation_changes(tmp_path):
    key, at = "trade_balance", "2026-11-17T04:33:44+00:00"
    rows = [_row(key, at, ["115", "8"], "0"), _row(key, at, ["115", "9"], "-8,135"),
            _row(key, at, ["115", "10"], "45"), _row(key, at, ["115", "10"], "46"),
            _row(key, at, ["2026", "7"], "100"), _row(key, at, ["115", "6"], "NaN")]
    _store(tmp_path, key, rows)
    first = _read(tmp_path, key)
    assert [(r["period"], r["value"]) for r in first["series"]] == [("2026-08", 0), ("2026-09", -8135)]
    first["series"][-1]["value"] = 123  # response mutation cannot poison cache
    assert _read(tmp_path, key)["series"][-1]["value"] == -8135
    _store(tmp_path, key, [_row(key, at, ["115", "10"], "7")])
    assert _read(tmp_path, key)["series"][-1]["value"] == 7


def test_response_is_bounded_source_independent_and_cutoff_requires_an_aware_clock(tmp_path):
    key, at = "fx_reserves", "2026-11-05T02:00:00+00:00"
    _store(tmp_path, key, [_row(key, at, [f"{2020+i//12}.{i%12+1:02d}"], str(10+i)) for i in range(70)])
    q = _read(tmp_path, key)
    assert q["status"] == "verified" and len(q["series"]) == 24
    assert q["series"][-1]["period"] == "2025-10" and q["unit"] == "十億美元"
    assert _read(tmp_path, "overnight_rate")["status"] == "unavailable"
    with pytest.raises(ValueError):
        _read(tmp_path, key, now=NOW.replace(tzinfo=None))
    with pytest.raises(ValueError):
        _read(tmp_path, key, day="2026-11-26")


def test_mixed_generation_never_seeds_the_cache(tmp_path, monkeypatch):
    key, at = "overnight_rate", "2026-11-24T09:05:00+00:00"
    _store(tmp_path, key, [_row(key, at, ["2026/11/23"], "0.825")])
    original = macro._points

    def changed(source, *args):
        original(source, *args)
        def fail():
            raise ValueError("source change after decode")
        source.verify = fail
        return (("2026-11-23", "2026-11-23", 555),)

    with monkeypatch.context() as ctx:
        ctx.setattr(macro, "_points", changed)
        assert _read(tmp_path, key)["status"] == "unavailable"
    out = _read(tmp_path, key)
    assert out["series"][-1]["date"] == "2026-11-23" and out["series"][-1]["value"] == .825


def test_money_monthly_average_not_month_end_annual_or_nominal_amount(tmp_path):
    k, at = "m1b_yoy", "2026-10-29T09:00:00+00:00"
    m2 = INDEX["m2_yoy"].amount
    good = _row(k, at, ["2026M09"], "7.20201", **{m2: "7.24050", "貨幣總計數 -Ｍ２-原始值": "4000"})
    wrong = {**good, "_url": macro._CBC + "經研處/EF17M01.csv",
             "_resource": "1987年5月起貨幣總計數月底數(月資料)", m2: "1000"}
    _store(tmp_path, k, [good, wrong, {**good, "期間": "2026", m2: "2000"}])
    assert [p["value"] for p in _read(tmp_path, k)["series"]] == [7.20201]
    assert [p["value"] for p in _read(tmp_path, "m2_yoy")["series"]] == [7.24050]
    # The catalogue omits a space from the same field's spelling. Both spellings in one
    # authorized resource are admissible only when their observed values are consistent.
    _store(tmp_path, k, [{**good, INDEX[k].aliases[0]: "99", m2: None, INDEX["m2_yoy"].aliases[0]: "7.24050"}])
    assert _read(tmp_path, k)["status"] == "not_observed"
    assert [p["value"] for p in _read(tmp_path, "m2_yoy")["series"]] == [7.24050]


def test_trade_amounts_share_one_source_capture_but_partial_columns_fail_independently(tmp_path, monkeypatch):
    key, at = "trade_balance", "2026-11-17T04:33:44+00:00"
    r = _row(key, at, ["115", "9"], "-100", **{INDEX["exports"].amount: "1,100", INDEX["imports"].amount: "1,200"})
    _store(tmp_path, key, [r])
    calls = []
    original = macro._points
    def observed(src, items, *args):
        calls.append((src.path, [s.key for s in items]))
        return original(src, items, *args)
    monkeypatch.setattr(macro, "_points", observed)
    all_rows = {s["key"]: s for s in macro.build_macro_observations(tmp_path, day="2026-11-25", now=NOW)}
    assert len(calls) == 1 and calls[0][1] == ["trade_balance", "exports", "imports"]
    assert [all_rows[k]["series"][-1]["value"] for k in ("trade_balance", "exports", "imports")] == [-100, 1100, 1200]
    del r[INDEX["imports"].amount]
    _store(tmp_path, key, [r])
    assert _read(tmp_path, "imports")["status"] == "unavailable"
    assert _read(tmp_path, "exports")["status"] == "verified"


def test_working_generation_advances_even_when_preserved_legacy_file_is_unchanged(tmp_path, monkeypatch):
    from stockagent.data.working_parquet import store_table

    monkeypatch.setattr("stockagent.data_sync.cache_capacity.acquisition_dispatch_status",
                        lambda *args, **kwargs: {"state": "admitted"})
    k, at = "unemployment", "2026-11-23T09:00:00+00:00"
    old = _row(k, at, ["2026M10"], "3.30")
    _store(tmp_path, k, [old])
    legacy = tmp_path / f"{INDEX[k].dataset}.parquet"
    preserved = legacy.read_bytes()
    store_table(legacy, pa.Table.from_pylist([old]), source_identity={"provider": "fixture"})
    assert _read(tmp_path, k)["series"][-1]["value"] == 3.30
    store_table(legacy, pa.Table.from_pylist([{**old, INDEX[k].amount: "3.35"}]), source_identity={"provider": "fixture"})
    assert legacy.read_bytes() == preserved and _read(tmp_path, k)["series"][-1]["value"] == 3.35
