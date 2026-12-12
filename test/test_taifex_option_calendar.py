from datetime import date

import pytest

from stockagent.data.taifex_option_calendar import TaifexOptionCalendar, load_option_calendar


def test_early_monthly_calendar_separates_last_trade_from_next_day_expiry():
    calendar = load_option_calendar()
    dates = calendar.dates("200401")
    assert dates.nominal == date(2004, 1, 21)
    assert dates.last_trading == date(2004, 1, 27)
    assert dates.expiry == date(2004, 1, 28)
    assert calendar.dates("200702").last_trading == date(2007, 2, 26)
    assert calendar.dates("200702").expiry == date(2007, 2, 27)


def test_new_settlement_rule_starts_with_december_2008_contract():
    calendar = load_option_calendar()
    assert calendar.dates("200811").last_trading == date(2008, 11, 19)
    assert calendar.dates("200811").expiry == date(2008, 11, 20)
    assert calendar.dates("200812").expiry == date(2008, 12, 17)
    assert calendar.dates("201502").last_trading == date(2015, 2, 24)


def test_source_expiry_disagreement_is_not_silently_repaired():
    calendar = load_option_calendar()
    with pytest.raises(ValueError, match="contradicts independent calendar"):
        calendar.dates("200401", date(2004, 1, 21))
    assert calendar.dates("200401", date(2004, 1, 28)).expiry == date(2004, 1, 28)


def test_missing_calendar_is_explicit_and_price_free():
    calendar = TaifexOptionCalendar((date(2004, 1, 27), date(2004, 1, 28)), frozenset({2004}))
    assert calendar.dates("200401").last_trading == date(2004, 1, 27)
    assert calendar.dates("202501").evidence == "nominal_only"
    with pytest.raises(ValueError, match="ends before"):
        calendar.dates("200402")


def test_later_calendar_renewal_does_not_rebuild_earlier_shards():
    original = load_option_calendar()
    later = TaifexOptionCalendar((*original.sessions, date(2028, 1, 3)),
                                original.covered_years | {2028})
    assert original.fingerprint(["2004-01-27"]) == later.fingerprint(["2004-01-27"])


def test_full_chain_keeps_postponed_contract_and_drops_it_after_last_trade(tmp_path):
    import pyarrow.parquet as pq
    from test_tw_index_options_daily import _write, _OPTION_HEADER, _option_row, _FUTURES_HEADER, _future_row
    from stockagent.data.tw_index_futures import build_taifex_index_futures_day_session
    from stockagent.data.tw_index_options_daily import (
        build_taifex_option_full_chain, build_taifex_opening_atm_straddles,
    )
    raw_futures = tmp_path / "futures.csv"
    _write(raw_futures, _FUTURES_HEADER, [
        _future_row("2004/01/27", "200401", 6000),
        _future_row("2004/01/28", "200402", 6000),
    ])
    futures = build_taifex_index_futures_day_session(
        [raw_futures], tmp_path / "futures.parquet", products=("TX",))
    source = tmp_path / "options.csv"
    _write(source, _OPTION_HEADER, [
        _option_row(day, series, 6000, right, 100, 110, volume=volume)
        for day, series, volume in (("2004/01/27", "200401", 10),
                                    ("2004/01/27", "200402", 10),
                                    ("2004/01/28", "200401", 0),
                                    ("2004/01/28", "200402", 10))
        for right in ("買權", "賣權")
    ])
    calendar = load_option_calendar()
    output = build_taifex_option_full_chain([source], futures, tmp_path / "chain.parquet",
                                          series_scope="monthly", expiry_calendar=calendar)
    rows = pq.read_table(output).to_pylist()
    january = [row for row in rows if row["option_series"] == "200401"]
    assert len(january) == 2
    assert all(row["date"] == date(2004, 1, 27) for row in january)
    assert all(row["last_trading_date"] == date(2004, 1, 27) for row in january)
    assert all(row["expiry"] == date(2004, 1, 28) for row in january)
    atm = build_taifex_opening_atm_straddles([source], futures, tmp_path / "atm.parquet",
                                          series_scope="monthly", expiry_calendar=calendar)
    assert pq.read_table(atm)["option_series"].to_pylist() == ["200401", "200402"]
