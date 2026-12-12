from datetime import date

import polars as pl
import pytest

from scripts import build_tx_account_mark_reference as reference_builder
from scripts.build_tx_account_mark_reference import build, build_same_day_roll_marks


def data():
    dates = [date(2011, 3, 15), date(2011, 3, 16)]
    reference = pl.DataFrame({"date": dates, "contract": ["201103"] * 2,
                              "observed_front_close": [8305., 8306.],
                              "cash_settlement_event": [False, True],
                              "final_settlement_price": [8305., 8305.]})
    daily = pl.DataFrame({"date": dates, "contract": ["201103"] * 2, "product": ["TX"] * 2,
                          "accounting_only_date": [False] * 2, "official_settlement": ["8304", ""],
                          "settlement": [8304., 8305.], "daily_mark": [8304., 8305.],
                          "observed_close": [8305., 8306.], "official_row_observed": [True] * 2,
                          "source_row_observed": [True] * 2, "cash_settlement": [False, True],
                          "final_settlement_price": [8305., 8305.]})
    return reference, daily


def test_nonexpiry_uses_daily_settlement_expiry_uses_final_fixing():
    reference, daily = data()
    reference = reference.with_columns(pl.lit(False).alias("front_month_roll"))
    result = build(reference, daily)
    assert result["account_settlement_mark"].to_list() == [8304., 8305.]
    assert result["observed_front_close"].to_list() == [8305., 8306.]


def test_account_mark_reference_cannot_synthesize_missing_day():
    reference, daily = data()
    reference = reference.with_columns(pl.lit(False).alias("front_month_roll"))
    with pytest.raises(ValueError, match="every candidate day"):
        build(reference, daily.head(1))


def test_roll_needs_both_contract_marks_on_expiry_day():
    days = [date(2011, 3, day) for day in (15, 16, 17)]
    marks = pl.DataFrame({'date': days, 'contract': ['201103', '201103', '201104'],
                          'cash_settlement_event': [False, True, False],
                          'front_month_roll': [False, False, True],
                          'final_settlement_price': [8300., 8300., 8400.]})
    official = pl.DataFrame({'date': [days[1], days[1], days[2]], 'contract': ['201104'] * 3,
        'product': ['TX'] * 3, 'session': ['一般', '盤後', '一般'], 'series_type': ['monthly'] * 3,
        'settlement': [8310., 8309., 8311.], 'source_file': ['source'] * 3, 'source_sha256': ['a' * 64] * 3})
    roll = build_same_day_roll_marks(marks, official.lazy()).row(0, named=True)
    assert roll['date'] == days[1] and roll['following_market_date'] == days[2]
    assert roll['outgoing_final_fixing'] == 8300. and roll['incoming_daily_settlement'] == 8310.
    with pytest.raises(ValueError, match='incoming TX settlement'):
        build_same_day_roll_marks(marks, official.tail(2).lazy())
    with pytest.raises(ValueError, match='sourced next-month switch'):
        build_same_day_roll_marks(marks.head(2), official.lazy())


def test_opening_windows_use_the_first_market_day_and_strict_postdecision_minutes(monkeypatch):
    first, subsequent = date(2011, 1, 3), date(2011, 1, 4)
    marks = pl.DataFrame({'date': [first, subsequent], 'contract': ['201101', '201101']})
    official = marks.with_columns(
        pl.lit('TX').alias('product'), pl.lit(True).alias('official_row_observed'),
        pl.lit(True).alias('source_row_observed'), pl.lit('a' * 64).alias('official_source_sha256'),
        *(pl.lit('8300').alias(f'official_{field}') for field in ('open', 'high', 'low', 'close')))

    def pin(root, dates):
        assert dates == [first]
        return [{'date': first.isoformat(), 'receipt_sha256': 'b' * 64}]

    def read(item, fact, *, asset_scope):
        assert fact['physical_contract'].to_list() == ['TX:201101']
        assert asset_scope == 'all_twd'
        return bars, pl.DataFrame({'verified': [True]}), None

    monkeypatch.setattr(reference_builder, 'pin_bulk_tick_inventory', pin)
    monkeypatch.setattr(reference_builder, 'read_bulk_stock_tick_day', read)
    monkeypatch.setattr(reference_builder, 'apply_block_evidence', lambda selected, _: (selected, {}))
    monkeypatch.setattr(reference_builder, 'bind_entry_specifications', lambda selected, _: selected)
    bars = pl.DataFrame({'date': [first] * 5, 'physical_contract': ['TX:201101'] * 5,
        'minute': [526, 527, 541, 542, 543], 'vwap': [1., 8301., 1., 8302., 1.],
        'volume': [1.] * 5, 'source_file_sha256': ['c' * 64] * 5})

    result = reference_builder.build_opening_windows(
        marks, official, None, block_manifest=None, provider_root=None)
    assert result['decision_time'].to_list() == ['08:45', '09:00']
    assert result['entry_quote'].to_list() == [8301., 8302.]
    bars = bars.filter(pl.col('minute') != 542)
    with pytest.raises(ValueError, match='no positive volume.*09:00'):
        reference_builder.build_opening_windows(marks, official, None, block_manifest=None, provider_root=None)
