from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource
from stockagent.live import public_daily_quotes as quote_module
from stockagent.live import public_dashboards as public
from stockagent.live.public_quote_display import PublicQuoteDisplayPolicy, public_quote_display_policy


DAY = "2026-09-21"
NOW = datetime.fromisoformat("2026-10-13T20:00:00+08:00")


def official_row(**overrides):
    return {"date": DAY, "證券代號": "2330", "開盤價": "2,445.00",
            "最高價": "2,485.00", "最低價": "2,445.00", "收盤價": "2,480.00",
            "_dataset": "twse_daily_ohlcv", "_source": "TWSE",
            "_downloaded_at_utc": "2026-09-22T09:13:47+00:00",
            "_url": "https://wwwc.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?date=20260921",
            **overrides}


def source_at(tmp_path, rows=None, **kwargs):
    pq.write_table(pa.Table.from_pylist(rows or [official_row()]), tmp_path / "twse_daily_ohlcv.parquet")
    return OfficialDailyQuoteSource(tmp_path, **kwargs)


def test_current_session_skips_impossible_daily_scan_before_close_and_retries_after(tmp_path, monkeypatch):
    class Clock(datetime):
        current = datetime.fromisoformat("2026-09-21T13:29:59+08:00")

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz) if tz else cls.current.replace(tzinfo=None)

    source = source_at(tmp_path, [official_row(_downloaded_at_utc="2026-09-21T05:30:00+00:00")])
    original = quote_module._projected_daily_quote_rows
    scans = []

    def record_scan(*args, **kwargs):
        scans.append(kwargs["sessions"])
        return original(*args, **kwargs)

    monkeypatch.setattr(quote_module, "datetime", Clock)
    monkeypatch.setattr(quote_module, "_projected_daily_quote_rows", record_scan)
    assert source.session(DAY) == {}
    with source.read_view([{"symbol": "2330", "session_date": DAY}]) as view:
        assert view.enrich({"symbol": "2330", "session_date": DAY}).get("official_daily_quote") is None
    assert scans == []
    assert DAY not in source._sessions
    Clock.current = datetime.fromisoformat("2026-09-21T13:30:01+08:00")
    assert source.session(DAY)["2330"]["close"] == 2480.0
    assert scans == [{DAY}]


def test_daily_receipt_skip_is_timezone_aware_and_does_not_skip_completed_sessions():
    before_close = datetime.fromisoformat("2026-09-21T05:29:59+00:00")
    assert not quote_module._daily_receipt_may_exist("2026-09-21", observed=before_close)
    assert not quote_module._daily_receipt_may_exist("2026-09-22", observed=before_close)
    assert quote_module._daily_receipt_may_exist("2026-09-20", observed=before_close)
    assert quote_module._daily_receipt_may_exist("2026-09-21", observed=datetime.fromisoformat("2026-09-21T05:30:00+00:00"))
    with pytest.raises(ValueError, match="timezone-aware"):
        quote_module._daily_receipt_may_exist("2026-09-21", observed=datetime(2026, 9, 21))


def tpex_row(**overrides):
    return {"date": DAY, "代號": "6168", "開盤": "28.00", "最高": "29.20",
            "最低": "27.80", "收盤": "28.20", "均價": "28.1234",
            "最後買價": "28.15", "最後賣價": "28.20", "次日參考價": "28.20",
            "次日漲停價": "31.00", "次日跌停價": "25.40",
            "成交股數": "18,000", "成交金額(元)": "506,221", "成交筆數": "18",
            "_dataset": "tpex_daily_ohlcv", "_source": "TPEx",
            "_downloaded_at_utc": "2026-09-21T06:10:00+00:00",
            "_url": "https://www.tpex.org.tw/www/zh-tw/afterTrading/otc?date=2026/09/21",
            **overrides}


@pytest.mark.parametrize("sanitize", [public.sanitize_tw_signals, public.sanitize_tw_positions,
                                      public.sanitize_tw_events, public.sanitize_tw_status])
def test_official_tpex_reference_fields_share_all_endpoints_with_exact_units(tmp_path, sanitize):
    pq.write_table(pa.Table.from_pylist([tpex_row()]), tmp_path / "tpex_daily_ohlcv.parquet")
    source = OfficialDailyQuoteSource(tmp_path)
    original = {"symbol": "6168", "session_date": DAY, "bid": 28.15, "ask": 28.2,
                "upper_limit": 31., "lower_limit": 25.4, "next_upper_limit": 31.,
                "reconciled_total_net_pnl_twd": 120.15, "filled_shares": 0}
    before = deepcopy(original)
    result = sanitize(payload(original), quote_source=source)
    out = result["positions" if sanitize is public.sanitize_tw_status else "rows"][0]
    quote = out["official_daily_quote"]
    assert quote["projection_contract"] == "official_daily_quote_v2"
    assert quote["quote_context"] == "official_after_close_not_realtime"
    assert quote["limit_scope"] == "next_exchange_session_published_bounds"
    assert {key: quote[key] for key in ("last_bid", "last_ask", "average_price", "next_reference_price",
                                     "next_upper_limit", "next_lower_limit")} == {
        "last_bid": 28.15, "last_ask": 28.2, "average_price": 28.1234,
        "next_reference_price": 28.2, "next_upper_limit": 31., "next_lower_limit": 25.4,
    }
    assert (quote["volume_shares"], quote["turnover"], quote["trade_count"]) == (18000, 506221, 18)
    for field in ("last_bid", "last_ask", "next_upper_limit", "next_lower_limit"):
        proof = quote["public_price_display"]["visible_fields"][field]
        assert proof["grain"] == "daily"
        assert proof["session_date"] == DAY
        assert proof["license_reference"] == "https://data.gov.tw/dataset/11370"
    # Identical numbers do not turn AFTER-CLOSE or NEXT-session facts into a
    # current session's executable bid/ask or limit.
    for field in ("bid", "ask", "upper_limit", "lower_limit", "next_upper_limit"):
        assert out.get(field) is None  # Endpoint allowlists may omit the field entirely.
        assert public_quote_display_policy().observation(original, field, original[field], now=NOW) is None
    assert original == before
    if sanitize in (public.sanitize_tw_positions, public.sanitize_tw_status):
        assert out["reconciled_total_net_pnl_twd"] == 120.15


def test_official_next_bounds_preserve_no_limit_sentinels_and_actual_zero_volume(tmp_path):
    pq.write_table(pa.Table.from_pylist([tpex_row(次日漲停價="9,999.95", 次日跌停價="0.01",
        成交股數="0", 成交筆數="0", **{"成交金額(元)": "0"})]), tmp_path / "tpex_daily_ohlcv.parquet")
    quote = OfficialDailyQuoteSource(tmp_path).session(DAY)["6168"]
    assert (quote["next_upper_limit"], quote["next_lower_limit"]) == (9999.95, 0.01)
    assert (quote["volume_shares"], quote["turnover"], quote["trade_count"]) == (0, 0, 0)


def test_zeros_are_receipts_for_valuation_not_daily_quote_prices(tmp_path):
    zero = official_row(證券代號="00734B", 開盤價="--", 最高價="--", 最低價="--", 收盤價="--",
                        成交股數="0", 成交筆數="0")
    has_prints = {**zero, "證券代號": "1423", "成交股數": "274", "成交筆數": "12"}
    unknown = {**zero, "證券代號": "8929", "成交筆數": "--"}
    source = source_at(tmp_path, [zero, has_prints, unknown])
    evidence = source.verified_nontrade(DAY, {"00734B", "1423", "8929", "unlisted"})
    assert set(evidence) == {"00734B"}
    assert evidence["00734B"]["volume_shares"] == evidence["00734B"]["trade_count"] == 0
    assert source.session(DAY) == {}


def test_optional_columns_do_not_authorize_unlicensed_twse_final_quotes(tmp_path):
    quote = source_at(tmp_path, [official_row(最後揭示買價="2475", 最後揭示賣價="2480",
        成交股數="1,000", 成交金額="2,480,000", 成交筆數="1")]).session(DAY)["2330"]
    assert "last_bid" not in quote and "last_ask" not in quote
    assert (quote["volume_shares"], quote["turnover"], quote["trade_count"]) == (1000, 2480000, 1)


@pytest.mark.parametrize("change", [
    {"_downloaded_at_utc": DAY + "T04:59:00Z"},
    {"_downloaded_at_utc": "2099-01-01T00:00:00Z"},
    {"_url": "https://tpex.org.tw.attacker.example/afterTrading/otc"},
])
def test_unverified_tpex_receipts_cannot_leak_extra_prices_or_measures(tmp_path, change):
    pq.write_table(pa.Table.from_pylist([tpex_row(**change)]), tmp_path / "tpex_daily_ohlcv.parquet")
    assert OfficialDailyQuoteSource(tmp_path).session(DAY) == {}


def test_missing_and_nonfinite_optional_values_are_not_fabricated(tmp_path):
    pq.write_table(pa.Table.from_pylist([tpex_row(均價="NaN", 最後買價="--", 最後賣價="0",
        次日參考價=None, 次日漲停價="inf", 次日跌停價="-1", 成交股數=None,
        成交筆數="-1", **{"成交金額(元)": "NaN"})]), tmp_path / "tpex_daily_ohlcv.parquet")
    quote = OfficialDailyQuoteSource(tmp_path).session(DAY)["6168"]
    for field in ("average_price", "last_bid", "last_ask", "next_reference_price", "next_upper_limit",
                  "next_lower_limit", "volume_shares", "turnover", "trade_count"):
        assert quote[field] is None
    assert quote["close"] == 28.2


def payload(row):
    return {"simulation_only": True, "production_order_possible": False,
            "session_date": DAY, "rows": [row], "positions": [row]}


@pytest.mark.parametrize("sanitize", [public.sanitize_tw_signals, public.sanitize_tw_positions,
                                      public.sanitize_tw_events, public.sanitize_tw_status])
@pytest.mark.parametrize("owner_reports", [False, True])
def test_all_tw_endpoints_share_daily_source_without_changing_paper_fills(tmp_path, sanitize, monkeypatch, owner_reports):
    policy = public_quote_display_policy()
    monkeypatch.setattr(public, "public_quote_display_policy", lambda: PublicQuoteDisplayPolicy(
        policy.grants, paper_transaction_reports=owner_reports,
    ))
    source = source_at(tmp_path)
    row = {"symbol": "2330", "session_date": DAY, "sizing_open_price": 2445.,
           "entry_price": 2446., "execution_price": 2446., "price": 2446.,
           "last_mark_price": 2479., "entry_at": DAY + "T09:01:00+08:00",
           "filled_shares": 1000, "reconciled_total_net_pnl_twd": 32000.,
           "entry_price_source": "local_minute_parquet_0901_minute_vwap"}
    before = deepcopy(row)
    result = sanitize(payload(row), quote_source=source)
    out = result["positions" if sanitize is public.sanitize_tw_status else "rows"][0]
    assert out["official_daily_quote"]["open"] == 2445.
    assert out["official_daily_quote"]["close"] == 2480.
    assert out["official_daily_quote"]["received_at"].startswith("2026-09-22")
    assert out["official_daily_quote"]["session_date"] == DAY
    for field in ("entry_price", "execution_price", "last_mark_price", "price"):
        if field in out:
            if field == "entry_price" and owner_reports and sanitize in (public.sanitize_tw_positions, public.sanitize_tw_status):
                assert out[field] == row[field]
                assert out["public_price_display"]["visible_fields"][field]["publication_basis"] == "owner_paper_transaction_report_v1"
            else:
                assert out[field] is None
    assert row == before
    assert "public_price_observations" not in json.dumps(result)
    assert "_url" not in json.dumps(result)


def test_sizing_open_has_role_specific_public_proof_not_a_fake_tick_clock(tmp_path):
    source = source_at(tmp_path)
    out = public.sanitize_tw_signals(payload({"symbol": "2330", "session_date": DAY,
        "sizing_open_price": 2445., "exchange_quote_at": DAY + "T09:00:01+08:00"}), quote_source=source)["rows"][0]
    assert out["sizing_open_price"] == 2445.
    proof = out["public_price_display"]["visible_fields"]["sizing_open_price"]
    assert proof["grain"] == "daily"
    assert proof["session_date"] == DAY
    assert proof["observed_at"].startswith("2026-09-22")
    assert "data.gov.tw/dataset/11549" in proof["license_reference"]


def test_daily_close_cannot_replace_intraday_or_other_session_fill(tmp_path):
    source = source_at(tmp_path)
    row = {"symbol": "2330", "session_date": DAY, "entry_price": 2480.,
           "entry_at": "2026-09-18T13:30:00+08:00", "entry_price_source": "official_close"}
    out = public.sanitize_tw_positions(payload(row), quote_source=source)["rows"][0]
    assert out["entry_price"] is None
    row.update(entry_at=DAY + "T13:30:00+08:00", entry_price_source="historical_official_close_counterfactual")
    assert public.sanitize_tw_positions(payload(row), quote_source=source)["rows"][0]["entry_price"] == 2480.


@pytest.mark.parametrize("change", [
    {"_source": "Shioaji"}, {"_dataset": "other"},
    {"_url": "https://twse.com.tw.attacker.example/quotes"},
    {"_url": "https://evil.example/quotes"}, {"_downloaded_at_utc": "2026-09-22T09:00:00"},
    {"開盤價": "--", "收盤價": "----", "最高價": "NaN", "最低價": "0"},
])
def test_unproven_and_no_trade_rows_are_not_usable_prices(tmp_path, change):
    assert source_at(tmp_path, [official_row(**change)]).session(DAY) == {}


def test_conflicting_duplicates_are_not_silently_chosen(tmp_path):
    assert source_at(tmp_path, [official_row(), official_row(收盤價="2481")]).session(DAY) == {}


def test_future_receipt_and_wrong_grain_cannot_use_daily_grant(tmp_path):
    source = source_at(tmp_path)
    record = source.enrich({"symbol": "2330", "session_date": DAY})["official_daily_quote"]
    policy = public_quote_display_policy()
    candidate = record["public_price_observations"]["open"]
    candidate["observed_at"] = "2026-10-14T00:00:00+08:00"
    assert policy.observation(record, "open", 2445., now=NOW) is None
    candidate.update(observed_at=DAY + "T09:00:01+08:00", grain="daily")
    assert policy.observation(record, "open", 2445., now=NOW) is None
    candidate.update(observed_at=DAY + "T09:00:01+08:00", grain="tick")
    assert policy.observation(record, "open", 2445., now=NOW) is None


def test_daily_grant_cannot_authorize_bid_or_arbitrary_derived_fill(tmp_path):
    source = source_at(tmp_path)
    record = source.enrich({"symbol": "2330", "session_date": DAY})["official_daily_quote"]
    candidate = dict(record["public_price_observations"]["open"])
    candidate.update(price_role="bid")
    record["public_price_observations"]["bid"] = candidate
    assert public_quote_display_policy().observation(record, "bid", 2445., now=NOW) is None


def test_empty_source_recovers_after_canonical_atomic_replacement(tmp_path):
    source = OfficialDailyQuoteSource(tmp_path)
    assert source.session(DAY) == {}
    before = source.revision()
    source_at(tmp_path)
    assert source.revision() != before
    assert source.session(DAY)["2330"]["close"] == 2480.
    replacement = tmp_path / "replacement.parquet"
    pq.write_table(pa.Table.from_pylist([official_row(收盤價="2481")]), replacement)
    replacement.replace(tmp_path / "twse_daily_ohlcv.parquet")
    assert source.session(DAY)["2330"]["close"] == 2481.


def test_concurrent_modes_share_one_session_load_and_bound_cache(tmp_path, monkeypatch):
    source = source_at(tmp_path, maximum_sessions=2)
    load = source._load
    calls = []
    def counted(day):
        calls.append(day)
        return load(day)
    monkeypatch.setattr(source, "_load", counted)
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert all(pool.map(lambda _: source.session(DAY).get("2330") is not None, range(12)))
    assert calls == [DAY]
    source.session("2026-09-18")
    source.session("2026-09-17")
    assert len(source._sessions) == 2


def test_parquet_footer_prunes_absent_days_and_confirms_prior_official_receipt(tmp_path, monkeypatch):
    source = source_at(tmp_path)
    pq.write_table(pa.Table.from_pylist([tpex_row()]), tmp_path / "tpex_daily_ohlcv.parquet")
    projected = quote_module._projected_daily_quote_rows
    scans = []

    def count_projected(*args, **kwargs):
        scans.append(kwargs["sessions"])
        return projected(*args, **kwargs)

    def no_historical_scan(*args, **kwargs):
        pytest.fail("a complete earlier date envelope should not scan historical rows for dates")

    monkeypatch.setattr(quote_module, "_projected_daily_quote_rows", count_projected)
    monkeypatch.setattr(pq, "read_table", no_historical_scan)
    assert source.session("2026-09-25") == {}
    assert not scans
    assert source.prior_completed_session("2026-09-25") == DAY
    assert scans == [{DAY}, {DAY}]


@pytest.mark.parametrize("why_fallback", ["unverified_last", "straddling", "missing_statistics"])
def test_parquet_footer_never_hides_an_eligible_prior_session(tmp_path, monkeypatch, why_fallback):
    day = "2026-09-25"
    last = "2026-09-24" if why_fallback == "unverified_last" else "2026-09-28"
    rows = [official_row(), official_row(date=last, _source="Shioaji")]
    pq.write_table(pa.Table.from_pylist(rows), tmp_path / "twse_daily_ohlcv.parquet",
                   write_statistics=why_fallback != "missing_statistics")
    pq.write_table(pa.Table.from_pylist([tpex_row(_source="Shioaji")]), tmp_path / "tpex_daily_ohlcv.parquet")
    original, scans = pq.read_table, []

    def counted(*args, **kwargs):
        scans.append(kwargs.get("columns"))
        return original(*args, **kwargs)

    monkeypatch.setattr(pq, "read_table", counted)
    assert OfficialDailyQuoteSource(tmp_path).prior_completed_session(day) == DAY
    assert scans == [["date"], ["date"]]


def test_benchmark_uses_selected_session_without_overwriting_old_private_mark(tmp_path):
    source = source_at(tmp_path)
    row = {"symbol": "2330", "last_quote_at": "2026-09-18T09:01:00+08:00", "last_mark_price": 2400.}
    out = public.sanitize_tw_status({"simulation_only": True, "production_order_possible": False,
        "session_date": DAY, "benchmarks": [row]}, quote_source=source)["benchmarks"][0]
    assert out["last_mark_price"] is None
    assert out["last_quote_at"] == row["last_quote_at"]
    assert out["official_daily_quote"]["close"] == 2480.


def test_buy_hold_origin_uses_its_own_official_close_date_even_without_today_report(tmp_path):
    source = source_at(tmp_path)
    row = {"symbol": "2330", "instrument_type": "stock_buy_and_hold",
           "capital_basis": "one_board_lot_previous_close_notional",
           "replay_basis": "cross_session_buy_and_hold_from_previous_close",
           "entry_at": DAY + "T13:30:00+08:00", "entry_price": 2480.,
           "last_mark_price": 2600., "last_quote_at": "2026-10-13T09:05:00+08:00"}
    before = deepcopy(row)
    out = public.sanitize_tw_status({"simulation_only": True, "production_order_possible": False,
        "session_date": "2026-10-13", "benchmarks": [row]}, quote_source=source)["benchmarks"][0]
    assert out["entry_price"] == 2480.
    assert out["public_price_display"]["visible_fields"]["entry_price"]["session_date"] == DAY
    assert out["last_mark_price"] is None
    assert "official_daily_quote" not in out
    assert row == before
    for change in ({"replay_basis": "broker_fill"}, {"entry_price": 2479.},
                   {"instrument_type": "continuous_long_future"},
                   {"entry_at": DAY + "T09:01:00+08:00"}):
        record = source.enrich({**row, **change}, session_date="2026-10-13")
        assert public_quote_display_policy().observation(record, "entry_price", record["entry_price"], now=NOW) is None


def test_overnight_open_exit_verifies_next_session_open_not_entry_session_close(tmp_path):
    source = source_at(tmp_path)
    row = {"symbol": "2330", "session_date": "2026-09-18", "exit_session_date": DAY,
           "exit_reason": "next_session_open_auction_fill", "opening_exit_order_status": "filled",
           "exit_at": DAY + "T09:00:04+08:00", "exit_exchange_at": DAY + "T09:00:00+08:00",
           "exit_price": 2445., "last_exit_price": 2445., "filled_shares": 1000}
    out = public.sanitize_tw_positions(payload(row), quote_source=source)["rows"][0]
    assert out["exit_price"] == out["last_exit_price"] == 2445.
    proof = out["public_price_display"]["visible_fields"]["exit_price"]
    assert proof["session_date"] == DAY and proof["source_field"] == "open"
    for change in ({"exit_reason": "13_20_limit_filled"}, {"opening_exit_order_status": "working"},
                   {"exit_price": 2446.}, {"exit_session_date": "2026-09-18"}):
        record = source.enrich({**row, **change})
        assert public_quote_display_policy().observation(record, "exit_price", record["exit_price"], now=NOW) is None


def test_shioaji_minute_price_gap_is_unverified_permission_not_failed_acquisition(tmp_path):
    source = source_at(tmp_path)
    row = {"symbol": "2330", "session_date": DAY, "entry_at": DAY + "T09:01:00+08:00",
           "entry_price": 2445., "entry_price_source": "shioaji:historical_kbar_0901_minute_close"}
    out = public.sanitize_tw_positions(payload(row), quote_source=source)["rows"][0]
    # Numerical equality with an official open cannot change its minute role.
    assert out["entry_price"] is None
    assert out["official_daily_quote"]["open"] == 2445.
    assert out["public_price_display"]["withheld_reasons"]["entry_price"] == "public_display_permission_unverified"
    assert row["entry_price"] == 2445.


def test_terminal_paper_close_is_verified_but_a_same_price_intraday_exit_is_not(tmp_path):
    source = source_at(tmp_path)
    row = {"symbol": "2330", "session_date": DAY, "exit_price": 2480.,
           "last_exit_price": 2480., "last_mark_price": 2480.,
           "exit_reason": "13_30_unlimited_close_paper_settlement",
           "exit_at": DAY + "T13:30:00+08:00", "last_quote_at": DAY + "T13:30:00+08:00"}
    out = public.sanitize_tw_positions(payload(row), quote_source=source)["rows"][0]
    assert out["exit_price"] == out["last_mark_price"] == 2480.
    for change in ({"exit_at": DAY + "T13:20:00+08:00"}, {"exit_reason": "take_profit"}):
        out = public.sanitize_tw_positions(payload({**row, **change}), quote_source=source)["rows"][0]
        assert out["exit_price"] is None
    out = public.sanitize_tw_positions(payload({**row, "last_quote_at": DAY + "T09:01:00+08:00"}), quote_source=source)["rows"][0]
    assert out["exit_price"] == 2480.
    assert out["last_mark_price"] is None


def test_missing_one_venue_does_not_stop_other_venue(tmp_path):
    source = source_at(tmp_path)
    (tmp_path / "tpex_daily_ohlcv.parquet").write_bytes(b"broken fixture")
    assert source.session(DAY)["2330"]["close"] == 2480.


def test_invalid_policy_still_withholds_even_real_official_fact(tmp_path, monkeypatch):
    monkeypatch.setattr(public, "public_quote_display_policy", lambda: PublicQuoteDisplayPolicy())
    source = source_at(tmp_path)
    out = public.sanitize_tw_positions(payload({"symbol": "2330", "session_date": DAY}), quote_source=source)["rows"][0]
    assert out["official_daily_quote"]["open"] is None
    assert out["official_daily_quote"]["close"] is None


def test_empty_strategy_still_has_reference_prices_without_any_fake_signal(tmp_path):
    source = source_at(tmp_path)
    out = public.sanitize_tw_status({"simulation_only": True, "production_order_possible": False,
        "session_date": DAY, "positions": [], "signals": []}, quote_source=source)
    assert out["positions"] == out["signals"] == []
    reference = out["official_price_reference"]
    assert reference["role"] == "reference_only"
    row = next(item for item in reference["quotes"] if item["symbol"] == "2330")
    assert row["official_daily_quote"]["close"] == 2480.


def test_live_view_retains_prior_official_reference_without_replacing_today_prices(tmp_path, monkeypatch):
    from stockagent.live import public_daily_quotes as module

    today = "2026-09-22"
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(today + "T20:00:00+08:00").astimezone(tz)
    monkeypatch.setattr(module, "datetime", Clock)
    source = source_at(tmp_path)
    row = {"symbol": "2330", "session_date": today, "sizing_open_price": 2445.,
           "last_mark_price": 2480., "bid": 2480.}
    out = public.sanitize_tw_signals({**payload(row), "session_date": today}, quote_source=source)["rows"][0]
    daily = out["official_daily_quote"]
    assert daily["session_date"] == DAY
    assert daily["requested_session_date"] == today
    assert daily["prior_session_reference_only"] is True
    assert daily["close"] == 2480.
    assert out["sizing_open_price"] is None
    assert out.get("last_mark_price") is None  # Signal DTO intentionally omits valuation fields.
    assert out["bid"] is None
    # Historical absence cannot quietly inherit an unrelated prior day.
    assert "official_daily_quote" not in source.enrich({"symbol": "2330", "session_date": "2026-09-23"})


def test_status_reference_date_is_actual_source_date_not_requested_live_session(tmp_path):
    source = source_at(tmp_path)
    today = "2026-09-22"
    out = public.sanitize_tw_status({"simulation_only": True, "production_order_possible": False,
        "session_date": today, "positions": [], "signals": []}, quote_source=source)
    assert out["session_date"] == today
    ref = out["official_price_reference"]
    assert ref["session_date"] == DAY and ref["requested_session_date"] == today
    assert ref["quotes"][1]["official_daily_quote"]["session_date"] == DAY
    assert out["positions"] == out["signals"] == []


def test_prior_date_cache_is_bounded_and_invalidated_with_canonical_source(tmp_path):
    source = source_at(tmp_path, maximum_sessions=2)
    assert source.prior_completed_session("2026-09-22") == DAY
    assert source.prior_completed_session("2026-09-23") == DAY
    assert source.prior_completed_session("2026-09-24") == DAY
    assert len(source._prior_sessions) == 2
    replacement = tmp_path / "replacement.parquet"
    pq.write_table(pa.Table.from_pylist([official_row(date="2026-09-18")]), replacement)
    replacement.replace(tmp_path / "twse_daily_ohlcv.parquet")
    assert source.prior_completed_session("2026-09-22") == "2026-09-18"


def test_price_publication_changes_ui_revision_but_not_large_history_revision(tmp_path, monkeypatch):
    from scripts import serve_public_dashboards as gateway
    server = gateway.PublicDashboardServer(("127.0.0.1", 0), repo_root=tmp_path,
        public_static_root=tmp_path, taifex_static_root=tmp_path, tw_static_root=tmp_path,
        shioaji_static_root=tmp_path, openbb_static_root=tmp_path,
        data_monitor_static_root=tmp_path, traffic_static_root=tmp_path,
        taifex_upstream="http://127.0.0.1:1", tw_upstream="http://127.0.0.1:1")
    monkeypatch.setattr(gateway, "build_dashboard_revision", lambda **_: {"revision_token": "unchanged-ledger"})
    try:
        before = [json.loads(method().body) for method in (server.tw_revision, server.overnight_revision)]
        root = tmp_path / "data_tw_public"
        root.mkdir()
        source_at(root)
        after = [json.loads(method().body) for method in (server.tw_revision, server.overnight_revision)]
        for old, new in zip(before, after):
            assert old["revision_token"] != new["revision_token"]
            assert old["history_revision"] == new["history_revision"]
            assert old["public_quote_revision"] != new["public_quote_revision"]
        for path in server.public_quote_source.paths:
            assert path in server.update_hub.metadata_only_paths
            assert all(path in server.update_hub.paths[topic] for topic in ("tw", "overnight"))
    finally:
        server.server_close()


def test_owner_disclosure_scope_invalidates_both_detail_revisions_not_financial_history(tmp_path, monkeypatch):
    from scripts import serve_public_dashboards as gateway
    from stockagent.live.public_quote_display import PublicQuoteDisplayPolicy
    server = gateway.PublicDashboardServer(("127.0.0.1", 0), repo_root=tmp_path,
        public_static_root=tmp_path, taifex_static_root=tmp_path, tw_static_root=tmp_path,
        shioaji_static_root=tmp_path, openbb_static_root=tmp_path,
        data_monitor_static_root=tmp_path, traffic_static_root=tmp_path,
        taifex_upstream="http://127.0.0.1:1", tw_upstream="http://127.0.0.1:1")
    monkeypatch.setattr(gateway, "build_dashboard_revision", lambda **_: {"revision_token": "unchanged-ledger"})
    try:
        monkeypatch.setattr(gateway, "public_quote_display_policy", lambda: PublicQuoteDisplayPolicy())
        old = [json.loads(method().body) for method in (server.tw_revision, server.overnight_revision)]
        monkeypatch.setattr(gateway, "public_quote_display_policy",
                            lambda: PublicQuoteDisplayPolicy(paper_strategy_reports=True))
        new = [json.loads(method().body) for method in (server.tw_revision, server.overnight_revision)]
        for before, after in zip(old, new):
            assert before["revision_token"] != after["revision_token"]
            assert before["public_quote_revision"] != after["public_quote_revision"]
            assert before["history_revision"] == after["history_revision"]
    finally:
        server.server_close()


@pytest.mark.parametrize("sanitize", [public.sanitize_tw_signals, public.sanitize_tw_positions,
                                      public.sanitize_tw_events, public.sanitize_tw_status])
def test_multi_session_response_batches_dates_symbols_and_nested_roles(tmp_path, monkeypatch, sanitize):
    dates = ["2026-09-18", DAY, "2026-09-22", "2026-09-23"]
    rows = [official_row(date=day, 證券代號=symbol,
                        收盤價=str(2480 + index),
                        _downloaded_at_utc="2026-09-24T09:00:00Z")
            for index, day in enumerate(dates) for symbol in ("2330", "0050")]
    source = source_at(tmp_path, rows, maximum_sessions=1)
    pq.write_table(pa.Table.from_pylist([tpex_row()]), tmp_path / "tpex_daily_ohlcv.parquet")
    records = [{"symbol": "2330", "session_date": day,
                "entry_price": 2480., "entry_at": dates[0] + "T13:30:00+08:00",
                "entry_price_source": "official_close"} for day in dates]
    value = {**payload(records[0]), "rows": records, "positions": records}
    # Independent previous single-record reader: same facts/policy/roles, no
    # batched read, including another session's official auction verification.
    reference_source = OfficialDailyQuoteSource(tmp_path, maximum_sessions=1)
    monkeypatch.setattr(reference_source, "read_view", lambda *a, **kw: nullcontext(reference_source))
    expected = sanitize(value, quote_source=reference_source)
    calls, read_rows = [], quote_module._projected_daily_quote_rows

    def counted(path, **kwargs):
        calls.append((str(path), kwargs))
        return read_rows(path, **kwargs)

    monkeypatch.setattr(quote_module, "_projected_daily_quote_rows", counted)
    output = sanitize(value, quote_source=source)
    output_rows = output["positions" if sanitize is public.sanitize_tw_status else "rows"]
    assert {item["session_date"]: item["official_daily_quote"]["close"] for item in output_rows} == {
        day: 2480. + index for index, day in enumerate(dates)}
    batch_calls = [(path, query) for path, query in calls if query["symbols"] is not None]
    session_batches = {os.path.basename(path): query["sessions"] for path, query in batch_calls}
    assert len(session_batches) == len(batch_calls)  # At most one partial batch per venue.
    assert session_batches["twse_daily_ohlcv.parquet"] == set(dates)
    assert session_batches["tpex_daily_ohlcv.parquet"] == {DAY}
    if sanitize is public.sanitize_tw_status:
        assert not any(query["symbols"] is None for _,query in calls)  # positive named observation proves the date exists
    expected_symbols = ["0050", "2330"] if sanitize is public.sanitize_tw_status else ["2330"]
    assert all(query["symbols"] == set(expected_symbols) for _, query in batch_calls)
    assert len(source._sessions) <= 1  # Partial symbol batches never fill the LRU.
    assert output == expected  # Entire public DTO, including disclosure/role proof.


@pytest.mark.parametrize('selected_symbol,expected_reference,full_probe',[
    ('2330','2026-09-22',False), ('7777','2026-09-22',True), (None,DAY,True)])
def test_status_selected_reference_only_falls_back_after_confirmed_market_absence(
    tmp_path,monkeypatch,selected_symbol,expected_reference,full_probe
):
    selected='2026-09-22'
    rows=[official_row()]
    if selected_symbol:
        rows.append(official_row(date=selected,**{'證券代號':selected_symbol},_downloaded_at_utc='2026-09-23T05:30:00+00:00'))
    src=source_at(tmp_path,rows)
    full=[]; original=src._load
    def tracked(day):
        full.append(day);return original(day)
    monkeypatch.setattr(src,'_load',tracked)
    data=public.sanitize_tw_status({'simulation_only':True,'production_order_possible':False,
        'session_date':selected,'positions':[]},quote_source=src)
    assert data['official_price_reference']['session_date']==expected_reference
    assert (selected in full) is full_probe
    assert data['official_price_reference']['requested_session_date']==selected


def test_batch_conflicts_are_per_day_and_keep_other_day_and_venue(tmp_path):
    second = "2026-09-22"
    source = source_at(tmp_path, [official_row(), official_row(收盤價="2481"),
        official_row(date=second, 收盤價="2500", _downloaded_at_utc="2026-09-23T09:00:00Z")])
    pq.write_table(pa.Table.from_pylist([tpex_row()]), tmp_path / "tpex_daily_ohlcv.parquet")
    value = [{"symbol": "2330", "session_date": day} for day in (DAY, second)]
    value.append({"symbol": "6168", "session_date": DAY})
    with source.read_view(value) as view:
        assert "official_daily_quote" not in view.enrich(value[0])
        assert view.enrich(value[1])["official_daily_quote"]["close"] == 2500.
        assert view.enrich(value[2])["official_daily_quote"]["close"] == 28.2


@pytest.mark.parametrize("phase", ["load", "enrich"])
@pytest.mark.parametrize("live_inventory", [False, True])
def test_source_replacement_during_batch_projection_fails_closed(tmp_path, monkeypatch, phase, live_inventory):
    source = source_at(tmp_path)
    original = source._load_sessions
    def replace():
        replacement = tmp_path / "new.parquet"
        pq.write_table(pa.Table.from_pylist([official_row(收盤價="2481")]), replacement)
        replacement.replace(tmp_path / "twse_daily_ohlcv.parquet")
    if phase == "load":
        def changed(*args, **kwargs):
            result = original(*args, **kwargs)
            replace()
            return result
        monkeypatch.setattr(source, "_load_sessions", changed)
    with pytest.raises(OSError, match="official daily source changed"):
        with source.read_view([{"symbol": "2330", "session_date": DAY}], live_inventory=live_inventory) as view:
            assert view.enrich({"symbol": "2330", "session_date": DAY})
            if phase == "enrich":
                replace()


def test_daily_quote_cache_and_revision_detect_preserved_mtime_rewrite(tmp_path):
    source = source_at(tmp_path)
    assert source.session(DAY)["2330"]["close"] == 2480.
    path = tmp_path / "twse_daily_ohlcv.parquet"
    before, revision = path.stat(), source.revision()
    pq.write_table(pa.Table.from_pylist([official_row(收盤價="2,481.00")]), path)
    assert path.stat().st_size == before.st_size
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert source.revision() != revision
    assert source.session(DAY)["2330"]["close"] == 2481.


def test_partial_symbol_view_never_poisons_complete_session_cache(tmp_path):
    source = source_at(tmp_path, [official_row(), official_row(證券代號="0050")])
    with source.read_view([{"symbol": "2330", "session_date": DAY}]) as view:
        assert set(view.session(DAY)) == {"2330"}
    assert source._sessions == {}
    assert set(source.session(DAY)) == {"2330", "0050"}


def test_concurrent_batch_views_keep_independent_symbol_projections(tmp_path):
    source = source_at(tmp_path, [official_row(), official_row(證券代號="0050", 收盤價="2500")])
    def read(symbol):
        with source.read_view([{"symbol": symbol, "session_date": DAY}]) as view:
            assert set(view.session(DAY)) == {symbol}
            return view.enrich({"symbol": symbol, "session_date": DAY})["official_daily_quote"]["close"]
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert list(pool.map(read, ["2330", "0050"] * 3)) == [2480., 2500.] * 3
    assert source._sessions == {}


def test_inventory_close_is_exact_granted_and_never_looks_up_yesterday(tmp_path, monkeypatch):
    source = source_at(tmp_path, [official_row(), official_row(證券代號="0050")])
    pq.write_table(pa.Table.from_pylist([tpex_row()]), tmp_path / "tpex_daily_ohlcv.parquet")
    monkeypatch.setattr(source, "prior_completed_session", lambda *_: pytest.fail("not a same-day price"))
    rows = [{"symbol": "2330", "session_date": DAY}, {"symbol": "8888", "session_date": DAY}]
    original = source._load_sessions
    calls = []
    def counted(*args, **kwargs):
        calls.append(args)
        return original(*args, **kwargs)
    monkeypatch.setattr(source, "_load_sessions", counted)
    for _ in range(2):
        with source.read_view(rows, live_inventory=True, live_close_day=DAY) as view:
            assert view.published_closes(DAY, ["2330", "8888"], public_quote_display_policy()) == {"2330": 2480.}
            assert view.published_closes(DAY, ["2330"], PublicQuoteDisplayPolicy()) == {}
            assert "0050" not in view.session(DAY)
    assert len(calls) == 1 and not source._sessions
    assert "0050" in source.session(DAY)


def test_inventory_cold_read_does_not_queue_behind_unrelated_history(tmp_path):
    from threading import Event
    source = source_at(tmp_path)
    busy, release = Event(), Event()
    def unrelated_history():
        with source._lock:
            busy.set()
            assert release.wait(6)
    def inventory():
        with source.read_view([{"symbol": "2330", "session_date": DAY}], live_inventory=True) as view:
            return view.session(DAY)["2330"]["close"]
    with ThreadPoolExecutor(2) as pool:
        holder = pool.submit(unrelated_history)
        try:
            assert busy.wait(2)
            assert pool.submit(inventory).result(timeout=3) == 2480.
        finally:
            release.set()
        holder.result()


def test_inventory_retries_failed_venue_and_does_not_cache_premature_absence(tmp_path, monkeypatch):
    source = source_at(tmp_path)
    row = {"symbol": "6168", "session_date": DAY}
    pq.write_table(pa.Table.from_pylist([tpex_row()]), tmp_path / "tpex_daily_ohlcv.parquet")
    original = source._load_sessions
    calls = []
    def transient(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            source._failed_source_reads += 1
            return {DAY: {}}
        return original(*args, **kwargs)
    monkeypatch.setattr(source, "_load_sessions", transient)
    for expected in ({}, {"6168": 28.2}):
        with source.read_view([row], live_inventory=True) as view:
            assert view.published_closes(DAY, ["6168"], public_quote_display_policy()) == expected
    assert calls == [1, 1]
    future = "2100-12-31"
    with source.read_view([dict(row, session_date=future)], live_inventory=True) as view:
        assert not view.session(future)
    assert future not in source._live_projection[0][1]


@pytest.mark.parametrize("clock", [pa.date32(), pa.date64(), pa.string(), pa.large_string()])
@pytest.mark.parametrize("stats", [True, False])
def test_verified_quote_batch_filters_exact_sessions_without_reordering_receipts(tmp_path, monkeypatch, clock, stats):
    import polars as pl
    from stockagent.data.partitioned_parquet import ParquetSource

    dates = [DAY, DAY, DAY, "2026-09-22", "2026-09-23", "2026-09-23", None, "2026-09-24"]
    if pa.types.is_date(clock):
        dates = [datetime.fromisoformat(day).date() if day else None for day in dates]
    table = pa.table({
        "date": pa.array(dates, type=clock),
        "symbol": pa.array(["2330", "2330", None, "2330", "0050", "X", "0050", "0050"],
                           type=pa.large_string()),
        "price": ["-0", "0", "2", "3", None, "5", "6", "7"],
        "unrequested": ["unused"] * 8,
    }).replace_schema_metadata({b"source": b"fixture"})
    path = tmp_path / "batch.parquet"
    pq.write_table(table, path, row_group_size=2, write_statistics=stats)
    calls, scan = [], pl.scan_parquet

    def record(*args, **kw):
        calls.append(kw.get("parallel"))
        return scan(*args, **kw)

    monkeypatch.setattr(pl, "scan_parquet", record)
    with ParquetSource(path) as source:
        query = dict(start=DAY, end="2026-09-23", columns=["price", "date", "symbol"],
                     symbol_column="symbol", symbols={"2330", "0050"},
                     exact_sessions={DAY, "2026-09-23", "2026-09-24"})
        original = quote_module.read_verified_date_projection(source, **query)
        projected = quote_module.read_verified_date_projection(source, **query, prefiltered_quote_batch=True)
        assert projected.equals(original, check_metadata=True)
        assert projected["price"].to_pylist() == ["-0", "0", None]
    assert calls == ([] if pa.types.is_date(clock) else ["prefiltered"])


def test_verified_quote_batch_does_not_change_other_consumers_or_numeric_columns(tmp_path, monkeypatch):
    import polars as pl
    from stockagent.data.partitioned_parquet import ParquetSource

    path = tmp_path / "nonstandard.parquet"
    pq.write_table(pa.table({"date": [DAY], "symbol": ["2330"], "price": [0.0]}), path)
    monkeypatch.setattr(pl, "scan_parquet", lambda *a, **kw: pytest.fail("unrelated projection"))
    with ParquetSource(path) as source:
        query = dict(start=DAY, end=DAY, symbol_column="symbol", symbols={"2330", "0050"})
        base = quote_module.read_verified_date_projection(source, columns=["date"], **query)
        assert base["date"].to_pylist() == [DAY]
        data = quote_module.read_verified_date_projection(
            source, columns=["price"], prefiltered_quote_batch=True, **query)
        assert data["price"].to_pylist() == [0.0]


def test_quote_batch_conflicting_rows_across_working_members_and_flat_predecessor(tmp_path, monkeypatch):
    import polars as pl
    from stockagent.data import working_parquet

    monkeypatch.setattr(working_parquet, "admit_source_growth", lambda *a, **kw: {"state": "admitted"})
    src = source_at(tmp_path, [official_row(收盤價="900")])
    path = tmp_path / "twse_daily_ohlcv.parquet"
    current = [official_row(), official_row(證券代號="0050"), official_row(收盤價="2490"),
               official_row(date="2026-09-22", 證券代號="0050", _downloaded_at_utc="2026-09-23T09:00:00Z")]
    working_parquet.store_table(path, pa.Table.from_pylist(current), source_identity={"origin": "unit"},
                                partition_rows=2)
    calls, scan = [], pl.scan_parquet

    def record(members, **kw):
        calls.append(len(members))
        return scan(members, **kw)

    monkeypatch.setattr(pl, "scan_parquet", record)
    rows = [{"symbol": "2330", "session_date": DAY}, {"symbol": "0050", "session_date": "2026-09-22"}]
    with src.read_view(rows) as view:
        assert "2330" not in view.session(DAY)
        assert view.session(DAY)["0050"]["close"] == 2480.0
        assert view.session("2026-09-22")["0050"]["close"] == 2480.0
    assert calls == [2] and not src._sessions
    with src.read_view(rows, live_inventory=True) as view:
        assert "2330" not in view.session(DAY)
        assert view.session("2026-09-22")["0050"]["close"] == 2480.0
    # The separate live inventory cache still uses its original batch reader.
    assert calls == [2]
