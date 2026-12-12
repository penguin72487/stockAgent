from copy import deepcopy
from datetime import date

import pytest

from scripts import rebuild_tw_day_trade_minute_curves as curves

DAY = "2026-11-06"
MARKET = "retained"


def fixture(entry="09:01:15.000000", recorded="09:01:59"):
    position = {"position_id": "p", "symbol": "2330", "side": "long",
        "filled_shares": 1000, "signed_shares": 0, "entry_price": 100.,
        "entry_fee_twd": 0., "remaining_entry_fee_twd": 0., "buy_fee_rate": .001425,
        "sell_fee_rate": .002425, "commission_rebate_rate": .00114}
    common = {"market": MARKET, "session_date": DAY, "position_id": "p", "symbol": "2330",
              "quantity": 1000, "recorded_at": f"{DAY}T13:40:00+08:00"}
    fills = [{**common, "purpose": "entry", "price": 100., "fee_and_tax_twd": 0.,
              "fill_at": f"{DAY}T{entry}+08:00"},
             {**common, "purpose": "exit", "price": 101., "entry_fee_allocated_twd": 0.,
              "net_pnl_twd": 1000., "fill_at": f"{DAY}T13:20:00+08:00"}]
    opening = {"market": MARKET, "session_date": DAY, "minute": f"{DAY}T09:01+08:00",
        "recorded_at": f"{DAY}T{recorded}+08:00", "open_position_count": 1,
        "initial_capital_twd": 2_000_000., "total_equity_twd": 2_000_000.,
        "cumulative_realized_net_pnl_twd": 0.}
    closing = {**opening, "minute": f"{DAY}T13:30+08:00", "recorded_at": f"{DAY}T13:30:00+08:00",
        "open_position_count": 0, "cumulative_realized_net_pnl_twd": 1000., "total_equity_twd": 2_001_000.}
    state = {"modes": {MARKET: {"initial_capital_twd": 2_000_000., "margin_carry_contract": None}}}
    class Store:
        def prices(self, symbol, day):
            return {f"{DAY}T09:01+08:00": 100.5, f"{DAY}T13:30+08:00": 101.}
    return [opening, closing], {DAY: {MARKET: [position]}}, fills, state, Store()


@pytest.mark.parametrize("entry", ["09:01:15.000000", "09:01:59.500000"])
def test_revaluation_preserves_recorded_clock_and_independent_accounting(entry):
    original, positions, fills, state, store = fixture(entry=entry)
    untouched = deepcopy(fills)
    rows, _ = curves.rebuild_carried_strategy_marks(original, positions, store, state=state,
        fill_rows=fills, start=date.fromisoformat(DAY), end=date.fromisoformat(DAY), revalue_opening_marks=True)
    assert rows[0]["recorded_at"] == original[0]["recorded_at"]
    assert rows[0]["historical_minute_replay"] is True
    assert rows[0]["retained_endpoint_clock"]["native_second_precision"] is True
    assert fills == untouched
    assert {key: value for key, value in rows[-1].items()
            if key != "accepted_endpoint_accounting_verified"} == original[-1]
    references = {(row["market"], row["minute"]): row for row in original}
    checked = curves.validate_carried_endpoint_accounting(rows, positions, state=state, fill_rows=fills,
        start=date.fromisoformat(DAY), end=date.fromisoformat(DAY), collect_failures=True,
        recorded_endpoint_sources=references)
    assert not checked["failures"]
    # A subsequent rebuild must retain the same precision lineage too.
    again, _ = curves.rebuild_carried_strategy_marks(rows, positions, store, state=state, fill_rows=fills,
        start=date.fromisoformat(DAY), end=date.fromisoformat(DAY), revalue_opening_marks=True)
    assert again[0] == rows[0]


@pytest.mark.parametrize("tamper", ["timestamp", "native_flag", "equity_fields"])
def test_clock_lineage_cannot_hide_changed_source_or_accounting(tamper):
    original, positions, fills, state, store = fixture(entry="09:01:59.500000")
    rows, _ = curves.rebuild_carried_strategy_marks(original, positions, store, state=state, fill_rows=fills,
        start=date.fromisoformat(DAY), end=date.fromisoformat(DAY), revalue_opening_marks=True)
    if tamper == "timestamp":
        rows[0]["recorded_at"] = f"{DAY}T09:01:00+08:00"
    elif tamper == "native_flag":
        rows[0]["retained_endpoint_clock"]["native_second_precision"] = False
    else:
        rows[0]["open_position_count"] = 0
    references = {(row["market"], row["minute"]): row for row in original}
    if tamper == "equity_fields":
        checked = curves.validate_carried_endpoint_accounting(rows, positions, state=state, fill_rows=fills,
            start=date.fromisoformat(DAY), end=date.fromisoformat(DAY), collect_failures=True,
            recorded_endpoint_sources=references)
        assert checked["failures"]
    else:
        with pytest.raises(ValueError, match="clock"):
            curves.validate_carried_endpoint_accounting(rows, positions, state=state, fill_rows=fills,
                start=date.fromisoformat(DAY), end=date.fromisoformat(DAY), collect_failures=True,
                recorded_endpoint_sources=references)


def test_fractional_source_clock_is_never_widened():
    original, positions, fills, state, _store = fixture(entry="09:01:59.500000", recorded="09:01:59.000000")
    checked = curves.validate_carried_endpoint_accounting(original, positions, state=state, fill_rows=fills,
        start=date.fromisoformat(DAY), end=date.fromisoformat(DAY), collect_failures=True)
    assert checked["failures"]


def test_historical_source_cannot_be_relabelled_as_native_interval():
    original, positions, fills, state, store = fixture()
    original[0]["historical_minute_replay"] = True
    rows, _ = curves.rebuild_carried_strategy_marks(original, positions, store, state=state, fill_rows=fills,
        start=date.fromisoformat(DAY), end=date.fromisoformat(DAY), revalue_opening_marks=True)
    rows[0]["retained_endpoint_clock"]["native_second_precision"] = True
    with pytest.raises(ValueError, match="clock"):
        curves.validate_carried_endpoint_accounting(rows, positions, state=state, fill_rows=fills,
            start=date.fromisoformat(DAY), end=date.fromisoformat(DAY), collect_failures=True,
            recorded_endpoint_sources={(row["market"], row["minute"]): row for row in original})
