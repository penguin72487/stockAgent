from __future__ import annotations

from datetime import date
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import polars as pl
import pytest

from downloader import download_tw_public_data as downloader
from stockagent.data.tw_public_features import _build_day_trade_rule_features


def _payload_bytes(payload: dict) -> bytes:
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


def test_day_trade_history_specs_use_official_daily_endpoints() -> None:
    twse = downloader.DEFAULT_DATASETS["twse_day_trade_eligibility"]
    tpex = downloader.DEFAULT_DATASETS["tpex_day_trade_eligibility"]

    assert twse.start_date == "2014-01-06"
    assert tpex.start_date == "2014-01-06"
    assert "tpex_day_trade_eligibility" in downloader.TPEX_SESSION_DEPENDENT_DATASETS
    assert downloader._historical_request_info(twse, date(2024, 7, 15))[0] == (
        "https://wwwc.twse.com.tw/rwd/zh/dayTrading/TWTB4U"
        "?date=20240715&selectType=All&response=json"
    )
    assert downloader._historical_request_info(tpex, date(2024, 7, 15))[0] == (
        "https://www.tpex.org.tw/www/zh-tw/intraday/list"
        "?date=2024/07/15&code="
    )


def test_twse_same_session_uses_openapi_before_dated_history() -> None:
    spec = downloader.DEFAULT_DATASETS["twse_day_trade_eligibility"]
    sources = downloader._historical_request_sources(
        spec,
        date(2026, 8, 17),
        SimpleNamespace(same_session_rule_date="2026-08-17"),
    )

    assert sources[0] == (
        downloader.TWSE_DAY_TRADE_OPENAPI_URL,
        "twse_day_trade_openapi_json",
    )
    assert sources[1] == (
        "https://wwwc.twse.com.tw/rwd/zh/dayTrading/TWTB4U"
        "?date=20260817&selectType=All&response=json",
        "json",
    )


def test_same_session_calendar_end_skips_only_weekends() -> None:
    assert downloader._calendar_end_before_same_session(
        date(2026, 8, 17)
    ) == date(2026, 8, 14)
    assert downloader._calendar_end_before_same_session(
        date(2026, 8, 18)
    ) == date(2026, 8, 17)


@pytest.mark.parametrize("dataset", ["twse_day_trade_eligibility", "tpex_day_trade_eligibility"])
def test_exact_rule_scope_does_not_wait_for_previous_session_calendar(monkeypatch, tmp_path, dataset):
    day = date(2026, 12, 3)
    (tmp_path / f"{dataset}.parquet").touch()
    monkeypatch.setattr(downloader, "_existing_date_counts", lambda _: ({date(2026, 12, 2): 1}, []))
    monkeypatch.setattr(downloader, "_load_coverage_state", lambda *_: {
        "baseline_established": True, "checked_through": "2026-12-02", "failed_dates": {},
    })
    monkeypatch.setattr(downloader, "_suspicious_ohlcv_dates", lambda *_: (set(), []))

    def unexpected(*_args, **_kwargs):
        pytest.fail("single exact official eligibility day has no prior-range obligation")

    for name in ("_calendar_end_before_same_session", "_validated_taiex_session_dates",
                 "_validated_tpex_session_dates"):
        monkeypatch.setattr(downloader, name, unexpected)
    plan = downloader._plan_historical_download(downloader.DEFAULT_DATASETS[dataset], argparse.Namespace(
        mode="daily", start_date=str(day), end_date=str(day), same_session_rule_date=str(day),
        require_taiex_session_calendar=True, refresh=False, daily_overlap_days=1,
    ), tmp_path)
    assert plan.dates == [day] and plan.all_weekdays == {day}
    assert plan.state["same_session_official_closed_bridge"] == []
    assert plan.state["same_session_rule_date"] == str(day)


@pytest.mark.parametrize(
    ("dataset", "strict"), [
        ("twse_day_trade_eligibility", False),
        ("tpex_day_trade_eligibility", False),
        ("twse_day_trade_eligibility", True),
        ("tpex_day_trade_eligibility", True),
    ]
)
@pytest.mark.parametrize("closed_announcement", [False, True])
def test_same_session_plan_uses_verified_holiday_bridge(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, dataset: str, strict: bool,
    closed_announcement: bool,
) -> None:
    pl.DataFrame({
        "Name": ["中秋節", "孔子誕辰紀念日/ 教師節"],
        "Date": ["1150925", "1150928"],
        "_dataset": ["twse_api_holidayschedule_holidayschedule"] * 2,
        "_source": ["TWSE OpenAPI"] * 2,
        "_as_of_date": ["2026-09-16"] * 2,
    }).write_parquet(
        tmp_path / "twse_api_holidayschedule_holidayschedule.parquet"
    )
    spec = downloader.DEFAULT_DATASETS[dataset]
    (tmp_path / f"{dataset}.parquet").touch()
    counts = {date(2026, 9, 24): 1}
    if closed_announcement:
        counts[date(2026, 9, 25)] = 1
    monkeypatch.setattr(
        downloader, "_existing_date_counts",
        lambda _path: (counts, []),
    )
    monkeypatch.setattr(
        downloader, "_load_coverage_state",
        lambda _path, _spec: {
            "baseline_established": True,
            "checked_through": "2026-09-24",
            "failed_dates": {
                "2026-09-25": "old weekday-only failure",
                "2026-09-28": "old weekday-only failure",
            },
        },
    )
    monkeypatch.setattr(
        downloader, "_suspicious_ohlcv_dates", lambda *_args: (set(), [])
    )
    monkeypatch.setattr(
        downloader, "_validated_tpex_session_dates",
        lambda *_args, **_kwargs: {date(2026, 9, 24)},
    )
    monkeypatch.setattr(
        downloader, "_validated_taiex_session_dates",
        lambda *_args, **_kwargs: ({date(2026, 9, 24)}, "fixture-receipt"),
    )
    args = argparse.Namespace(
        mode="daily", start_date="2026-09-24", end_date="2026-09-29",
        same_session_rule_date="2026-09-29", require_taiex_session_calendar=strict,
        include_weekends=False, refresh=False, daily_overlap_days=1,
    )

    plan = downloader._plan_historical_download(spec, args, tmp_path)

    assert downloader._calendar_end_before_same_session(
        date(2026, 9, 29), schedule_root=tmp_path
    ) == date(2026, 9, 24)
    assert plan.all_weekdays == {date(2026, 9, 24), date(2026, 9, 29)}
    assert plan.dates == [date(2026, 9, 29)]
    assert plan.state["same_session_official_closed_bridge"] == [
        "2026-09-25", "2026-09-28"
    ]
    assert plan.state["same_session_rule_date"] == "2026-09-29"
    if strict:
        assert plan.state["retained_non_session_rule_dates"] == (
            ["2026-09-25"] if closed_announcement else []
        )
        assert plan.state["retained_non_session_rule_contract"] == (
            "official_rule_announcement_on_verified_closed_session_v1"
        )
    if closed_announcement:
        assert date(2026, 9, 25) in counts  # Raw evidence is not deleted.
        assert date(2026, 9, 25) not in plan.all_weekdays

    direct_code = (
        "import sys; from datetime import date; from pathlib import Path; "
        f"sys.path.insert(0, {str(Path(downloader.__file__).resolve().parent)!r}); "
        "import download_tw_public_data as d; "
        "print(d._calendar_end_before_same_session("
        f"date(2026, 9, 29), schedule_root=Path({str(tmp_path)!r})))"
    )
    direct = subprocess.run(
        [sys.executable, "-c", direct_code],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": ""},
        capture_output=True,
        text=True,
        check=True,
    )
    assert direct.stdout.strip() == "2026-09-24"


@pytest.mark.parametrize("dataset", ["twse_day_trade_eligibility", "tpex_day_trade_eligibility"])
@pytest.mark.parametrize("status", ["closed", "unknown", "actual_open", "scheduled_open"])
def test_only_canonical_closed_decisions_classify_retained_rule_announcements(
    monkeypatch, tmp_path, dataset, status,
):
    from stockagent.live import market_status

    day = date(2026, 10, 23)
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda observed, *, parquet_root:
        market_status.TwStockDayDecision(status, "fixture canonical decision"))
    retained = downloader._closed_session_rule_announcements(
        downloader.DEFAULT_DATASETS[dataset], {day}, tmp_path,
    )
    assert retained == ({day} if status == "closed" else set())


@pytest.mark.parametrize("dataset", ["twse_daily_ohlcv", "tpex_daily_ohlcv"])
def test_retained_announcement_exception_never_applies_to_prices(monkeypatch, tmp_path, dataset):
    from stockagent.live import market_status

    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda *_a, **_kw:
        pytest.fail("price calendar mismatch must not use a rule-announcement exception"))
    assert downloader._closed_session_rule_announcements(
        downloader.DEFAULT_DATASETS[dataset], {date(2026, 10, 23)}, tmp_path,
    ) == set()


def test_rule_announcement_classifier_supports_direct_downloader_import_outside_repo(tmp_path):
    code = (
        "import sys; from pathlib import Path; from datetime import date; "
        f"sys.path.insert(0, {str(Path(downloader.__file__).resolve().parent)!r}); "
        "import download_tw_public_data as d; "
        "print(len(d._closed_session_rule_announcements("
        "d.DEFAULT_DATASETS['twse_day_trade_eligibility'], {date(2026,10,23)}, "
        f"Path({str(tmp_path)!r}))))"
    )
    result = subprocess.run([sys.executable, "-c", code], cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": ""}, capture_output=True, text=True, check=True)
    assert result.stdout.strip() == "0"  # No official proof, so it stays unknown.


def test_same_session_bridge_fails_closed_without_official_schedule(
    tmp_path: Path,
) -> None:
    with pytest.raises(RuntimeError, match="cannot prove"):
        downloader._calendar_end_before_same_session(
            date(2026, 9, 29), schedule_root=tmp_path
        )


def test_same_session_bridge_rejects_conflicting_official_calendar(
    tmp_path: Path,
) -> None:
    pl.DataFrame({
        "Name": ["教師節", "開始交易"],
        "Date": ["1150928", "1150928"],
        "_dataset": ["twse_api_holidayschedule_holidayschedule"] * 2,
        "_source": ["TWSE OpenAPI"] * 2,
        "_as_of_date": ["2026-09-16"] * 2,
    }).write_parquet(
        tmp_path / "twse_api_holidayschedule_holidayschedule.parquet"
    )
    with pytest.raises(RuntimeError, match="cannot prove"):
        downloader._calendar_end_before_same_session(
            date(2026, 9, 29), schedule_root=tmp_path
        )


def test_same_session_bridge_accepts_verified_historical_emergency_closure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from stockagent.live import market_status

    (tmp_path / market_status.TW_HOLIDAY_SCHEDULE_NAME).touch()
    decisions = {
        date(2026, 10, 26): market_status.TwStockDayDecision(
            "closed", "official TWSE schedule as-of 2026-09-16: holiday"),
        date(2026, 10, 23): market_status.TwStockDayDecision(
            "closed", "receipt-verified TWSE TAIEX historical non-session"),
        date(2026, 10, 22): market_status.TwStockDayDecision(
            "actual_open", "receipt-verified TWSE TAIEX actual session"),
    }
    visited = []

    def decide(day, **kwargs):
        assert kwargs == {"parquet_root": tmp_path}
        visited.append(day)
        return decisions[day]

    monkeypatch.setattr(market_status, "tw_stock_day_decision", decide)
    assert downloader._calendar_end_before_same_session(
        date(2026, 10, 27), schedule_root=tmp_path
    ) == date(2026, 10, 22)
    assert visited == [date(2026, 10, 26), date(2026, 10, 23), date(2026, 10, 22)]


def test_same_session_bridge_rejects_unknown_even_with_schedule_reason_prefix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from stockagent.live import market_status

    (tmp_path / market_status.TW_HOLIDAY_SCHEDULE_NAME).touch()
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda *_a, **_k:
        market_status.TwStockDayDecision(
            "unknown", "official TWSE schedule as-of 2026-09-16: unresolved evidence"))
    with pytest.raises(RuntimeError, match="cannot prove.*unresolved evidence"):
        downloader._calendar_end_before_same_session(date(2026, 10, 27), schedule_root=tmp_path)


def test_twse_day_trade_openapi_binds_roc_date_and_schema() -> None:
    spec = downloader.DEFAULT_DATASETS["twse_day_trade_eligibility"]
    payload = [
        {
            "Date": "1150817",
            "Code": "2330",
            "Name": "台積電",
            "Suspension": "",
        },
        {
            "Date": "1150817",
            "Code": "2317",
            "Name": "鴻海",
            "Suspension": "Y",
        },
    ]

    frame, suffix = downloader._parse_historical_response_content(
        spec,
        date(2026, 8, 17),
        json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        "twse_day_trade_openapi_json",
    )

    assert suffix == ".json"
    assert frame.select(
        "date",
        "證券代號",
        "暫停現股賣出後現款買進當沖註記",
    ).to_dicts() == [
        {
            "date": "2026-08-17",
            "證券代號": "2330",
            "暫停現股賣出後現款買進當沖註記": "",
        },
        {
            "date": "2026-08-17",
            "證券代號": "2317",
            "暫停現股賣出後現款買進當沖註記": "Y",
        },
    ]

    stale = [{**payload[0], "Date": "1150814"}]
    with pytest.raises(downloader.HistoricalResponseError, match="date mismatch"):
        downloader._parse_historical_response_content(
            spec,
            date(2026, 8, 17),
            json.dumps(stale, ensure_ascii=False).encode("utf-8"),
            "twse_day_trade_openapi_json",
        )


def test_twse_day_trade_history_selects_rule_table_and_binds_both_dates() -> None:
    spec = downloader.DEFAULT_DATASETS["twse_day_trade_eligibility"]
    payload = {
        "stat": "OK",
        "date": "20240715",
        "tables": [
            {
                "title": "113年07月15日 當日沖銷交易統計資訊",
                "fields": ["成交股數"],
                "data": [["123"]],
            },
            {
                "title": "113年07月15日 當日沖銷交易標的及成交量值",
                "fields": [
                    "證券代號",
                    "證券名稱",
                    "暫停現股賣出後\n現款買進當沖註記",
                ],
                "data": [["2330", "台積電", "Y"], ["2317", "鴻海", ""]],
            },
        ],
    }

    frame, suffix = downloader._parse_historical_response_content(
        spec,
        date(2024, 7, 15),
        _payload_bytes(payload),
        "json",
    )

    assert suffix == ".json"
    assert frame["證券代號"].to_list() == ["2330", "2317"]
    assert "成交股數" not in frame.columns

    stale = dict(payload)
    stale["date"] = "20240712"
    with pytest.raises(downloader.HistoricalResponseError, match="date mismatch"):
        downloader._parse_historical_response_content(
            spec,
            date(2024, 7, 15),
            _payload_bytes(stale),
            "json",
        )


def test_twse_day_trade_history_accepts_official_preopen_rule_table() -> None:
    spec = downloader.DEFAULT_DATASETS["twse_day_trade_eligibility"]
    payload = {
        "stat": "OK",
        "date": "20260813",
        "tables": [
            {},
            {
                "title": "115年08月13日 當日沖銷交易標的",
                "fields": [
                    "證券代號",
                    "證券名稱",
                    "暫停現股賣出後現款買進當沖註記",
                ],
                "data": [["2330", "台積電", ""]],
            },
        ],
    }

    frame, _suffix = downloader._parse_historical_response_content(
        spec,
        date(2026, 8, 13),
        _payload_bytes(payload),
        "json",
    )

    assert frame.select("date", "證券代號").to_dicts() == [
        {"date": "2026-08-13", "證券代號": "2330"}
    ]


def test_tpex_day_trade_history_requires_post_launch_direction_marker() -> None:
    spec = downloader.DEFAULT_DATASETS["tpex_day_trade_eligibility"]
    payload = {
        "date": "20140630",
        "tables": [
            {
                "title": "現股當沖交易標的",
                "date": "103/06/30",
                "totalCount": 1,
                "fields": ["證券代號", "證券名稱"],
                "data": [["6488", "環球晶"]],
            }
        ],
    }
    with pytest.raises(
        downloader.HistoricalResponseError,
        match="missing .*暫停現股賣出後現款買進當沖註記",
    ):
        downloader._parse_historical_response_content(
            spec,
            date(2014, 6, 30),
            _payload_bytes(payload),
            "json",
        )

    payload["tables"][0]["fields"].append("暫停現股賣出後現款買進當沖註記")
    payload["tables"][0]["data"] = [["6488", "環球晶", "unknown"]]
    with pytest.raises(
        downloader.HistoricalResponseError,
        match="unknown day-trade sell-first suspension markers",
    ):
        downloader._parse_historical_response_content(
            spec,
            date(2014, 6, 30),
            _payload_bytes(payload),
            "json",
        )


def test_tpex_day_trade_history_binds_table_date_independently() -> None:
    spec = downloader.DEFAULT_DATASETS["tpex_day_trade_eligibility"]
    payload = {
        "date": "20240715",
        "tables": [
            {
                "title": "現股當沖交易標的",
                "date": "113/07/12",
                "fields": [
                    "證券代號",
                    "證券名稱",
                    "暫停現股賣出後現款買進當沖註記",
                ],
                "data": [["6488", "環球晶", ""]],
            }
        ],
    }
    with pytest.raises(downloader.HistoricalResponseError, match="date mismatch"):
        downloader._parse_historical_response_content(
            spec,
            date(2024, 7, 15),
            _payload_bytes(payload),
            "json",
        )


@pytest.mark.parametrize(
    ("dataset", "title", "table_date", "total_key"),
    [
        (
            "twse_day_trade_eligibility",
            "113年07月15日 當日沖銷交易標的及成交量值",
            None,
            "total",
        ),
        (
            "tpex_day_trade_eligibility",
            "現股當沖交易標的",
            "113/07/15",
            "totalCount",
        ),
    ],
)
def test_day_trade_history_rejects_truncated_marker_rows(
    dataset: str,
    title: str,
    table_date: str | None,
    total_key: str,
) -> None:
    spec = downloader.DEFAULT_DATASETS[dataset]
    table = {
        "title": title,
        total_key: 1,
        "fields": [
            "證券代號",
            "證券名稱",
            "暫停現股賣出後現款買進當沖註記",
        ],
        # A missing third cell is not equivalent to an official blank marker.
        "data": [["2330", "台積電"]],
    }
    if table_date is not None:
        table["date"] = table_date
    payload = {"stat": "OK", "date": "20240715", "tables": [table]}

    with pytest.raises(downloader.HistoricalResponseError, match="row width mismatch"):
        downloader._parse_historical_response_content(
            spec,
            date(2024, 7, 15),
            _payload_bytes(payload),
            "json",
        )


@pytest.mark.parametrize(
    ("dataset", "title", "table_date", "total_key"),
    [
        (
            "twse_day_trade_eligibility",
            "113年07月15日 當日沖銷交易標的及成交量值",
            None,
            "total",
        ),
        (
            "tpex_day_trade_eligibility",
            "現股當沖交易標的",
            "113/07/15",
            "totalCount",
        ),
    ],
)
def test_day_trade_history_rejects_partial_declared_table_total(
    dataset: str,
    title: str,
    table_date: str | None,
    total_key: str,
) -> None:
    spec = downloader.DEFAULT_DATASETS[dataset]
    table = {
        "title": title,
        total_key: "2",
        "fields": [
            "證券代號",
            "證券名稱",
            "暫停現股賣出後現款買進當沖註記",
        ],
        "data": [["2330", "台積電", ""]],
    }
    if table_date is not None:
        table["date"] = table_date
    payload = {"stat": "OK", "date": "20240715", "tables": [table]}

    with pytest.raises(
        downloader.HistoricalResponseError,
        match=f"{total_key} does not match data rows",
    ):
        downloader._parse_historical_response_content(
            spec,
            date(2024, 7, 15),
            _payload_bytes(payload),
            "json",
        )


def test_day_trade_history_rejects_dict_row_missing_direction_marker() -> None:
    spec = downloader.DEFAULT_DATASETS["twse_day_trade_eligibility"]
    payload = {
        "stat": "OK",
        "date": "20240715",
        "tables": [
            {
                "title": "113年07月15日 當日沖銷交易標的及成交量值",
                "total": 1,
                "fields": [
                    "證券代號",
                    "證券名稱",
                    "暫停現股賣出後現款買進當沖註記",
                ],
                "data": [{"證券代號": "2330", "證券名稱": "台積電"}],
            }
        ],
    }

    with pytest.raises(
        downloader.HistoricalResponseError,
        match="dict row missing required fields",
    ):
        downloader._parse_historical_response_content(
            spec,
            date(2024, 7, 15),
            _payload_bytes(payload),
            "json",
        )


@pytest.mark.parametrize(
    ("dataset", "title", "table_date", "total_key"),
    [
        (
            "twse_day_trade_eligibility",
            "113年07月15日 當日沖銷交易標的及成交量值",
            None,
            "total",
        ),
        (
            "tpex_day_trade_eligibility",
            "現股當沖交易標的",
            "113/07/15",
            "totalCount",
        ),
    ],
)
def test_day_trade_history_rejects_null_direction_marker(
    dataset: str,
    title: str,
    table_date: str | None,
    total_key: str,
) -> None:
    spec = downloader.DEFAULT_DATASETS[dataset]
    table = {
        "title": title,
        total_key: 1,
        "fields": [
            "證券代號",
            "證券名稱",
            "暫停現股賣出後現款買進當沖註記",
        ],
        "data": [["2330", "台積電", None]],
    }
    if table_date is not None:
        table["date"] = table_date
    payload = {"stat": "OK", "date": "20240715", "tables": [table]}

    with pytest.raises(
        downloader.HistoricalResponseError,
        match="null day-trade sell-first suspension marker",
    ):
        downloader._parse_historical_response_content(
            spec,
            date(2024, 7, 15),
            _payload_bytes(payload),
            "json",
        )


def _write_day_trade_inputs(input_dir) -> None:
    dates = [date(2014, 1, 6), date(2014, 6, 30)]
    pl.DataFrame(
        {
            "date": [dates[0], dates[0], dates[1], dates[1]],
            "證券代號": ["2330", "2317", "2330", "2317"],
        }
    ).write_parquet(input_dir / "twse_daily_ohlcv.parquet")
    pl.DataFrame(
        {
            "date": [dates[0], dates[0], dates[1], dates[1]],
            "代號": ["6488", "8069", "6488", "8069"],
        }
    ).write_parquet(input_dir / "tpex_daily_ohlcv.parquet")
    pl.DataFrame(
        {
            "date": dates,
            "證券代號": ["2330", "2330"],
            "證券名稱": ["台積電", "台積電"],
            "暫停現股賣出後現款買進當沖註記": [None, "Y"],
        }
    ).write_parquet(input_dir / "twse_day_trade_eligibility.parquet")
    pl.DataFrame(
        {
            "date": dates,
            "證券代號": ["6488", "6488"],
            "證券名稱": ["環球晶", "環球晶"],
            "暫停現股賣出後現款買進當沖註記": [None, ""],
        }
    ).write_parquet(input_dir / "tpex_day_trade_eligibility.parquet")


def test_day_trade_feature_builder_emits_explicit_point_in_time_negatives(tmp_path) -> None:
    _write_day_trade_inputs(tmp_path)

    rules = _build_day_trade_rule_features(tmp_path)

    assert rules.height == 8
    by_key = {
        (row["date"], row["symbol"]): (
            row["_twpub_day_trade_eligible"],
            row["_twpub_day_trade_short_open"],
        )
        for row in rules.to_dicts()
    }
    assert by_key[(date(2014, 1, 6), "2330")] == (1.0, 0.0)
    assert by_key[(date(2014, 1, 6), "2317")] == (0.0, 0.0)
    assert by_key[(date(2014, 6, 30), "2330")] == (1.0, 0.0)
    assert by_key[(date(2014, 6, 30), "6488")] == (1.0, 1.0)
    assert by_key[(date(2014, 6, 30), "8069")] == (0.0, 0.0)

    filtered = _build_day_trade_rule_features(
        tmp_path,
        symbols={"2330", "6488"},
    )
    assert filtered.height == 4
    assert set(filtered["symbol"].to_list()) == {"2330", "6488"}


def test_day_trade_feature_builder_rejects_incomplete_session_coverage(tmp_path) -> None:
    _write_day_trade_inputs(tmp_path)
    tpex = pl.read_parquet(tmp_path / "tpex_day_trade_eligibility.parquet")
    tpex.filter(pl.col("date") == date(2014, 1, 6)).write_parquet(
        tmp_path / "tpex_day_trade_eligibility.parquet"
    )

    with pytest.raises(ValueError, match="coverage does not match"):
        _build_day_trade_rule_features(tmp_path)


def test_day_trade_feature_builder_preserves_but_excludes_next_session_master(
    tmp_path,
) -> None:
    _write_day_trade_inputs(tmp_path)
    next_session = date(2014, 7, 1)
    for dataset in (
        "twse_day_trade_eligibility",
        "tpex_day_trade_eligibility",
    ):
        path = tmp_path / f"{dataset}.parquet"
        existing = pl.read_parquet(path)
        future = existing.tail(1).with_columns(pl.lit(next_session).alias("date"))
        pl.concat([existing, future]).write_parquet(path)

    with pytest.raises(ValueError, match="extra=.*2014, 7, 1"):
        _build_day_trade_rule_features(tmp_path)

    rules = _build_day_trade_rule_features(
        tmp_path,
        end_date=date(2014, 6, 30),
    )
    assert rules["date"].max() == date(2014, 6, 30)
    assert next_session not in rules["date"].to_list()
    for dataset in (
        "twse_day_trade_eligibility",
        "tpex_day_trade_eligibility",
    ):
        persisted = pl.read_parquet(tmp_path / f"{dataset}.parquet")
        assert next_session in persisted["date"].to_list()


def test_day_trade_feature_builder_can_fail_closed_on_missing_latest_receipt(
    tmp_path,
) -> None:
    _write_day_trade_inputs(tmp_path)
    twse = pl.read_parquet(tmp_path / "twse_day_trade_eligibility.parquet")
    twse.filter(pl.col("date") == date(2014, 1, 6)).write_parquet(
        tmp_path / "twse_day_trade_eligibility.parquet"
    )

    rules = _build_day_trade_rule_features(
        tmp_path,
        allow_missing_latest_session=True,
    )

    assert rules.filter(
        (pl.col("date") == date(2014, 6, 30))
        & pl.col("symbol").is_in(["2330", "2317"])
    ).is_empty()
    assert rules.filter(
        (pl.col("date") == date(2014, 6, 30))
        & pl.col("symbol").is_in(["6488", "8069"])
    ).height == 2


def test_day_trade_feature_builder_requires_both_exchange_histories(tmp_path) -> None:
    _write_day_trade_inputs(tmp_path)
    (tmp_path / "tpex_day_trade_eligibility.parquet").unlink()

    with pytest.raises(ValueError, match="requires both TWSE and TPEx"):
        _build_day_trade_rule_features(tmp_path)
