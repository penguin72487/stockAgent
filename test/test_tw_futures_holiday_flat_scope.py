from datetime import date
from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest

from stockagent.data import tw_futures_margin
from stockagent.data.tw_futures_holiday_flat_scope import (
    FlatHolidayScope,
    apply_flat_holiday_entry_scope,
    flat_holiday_entry_scope,
)


def test_only_verified_nontransferring_cash_ends_may_carry_before_excluded_holiday(tmp_path):
    before, last, return_day = [date(2012, 1, d) for d in (17, 18, 30)]
    gap = date(2012, 1, 19)
    decision_days = [before, last, return_day]
    scope = FlatHolidayScope(pl.DataFrame({"date": decision_days, "segment": [1, 1, 2]}),
                             (gap,), "a" * 64)
    rows = []
    rules = []
    for slot, (identity, expiry) in enumerate(
        [("unchanged", last), ("transferred", last), ("uncertain", gap), ("crosses", return_day)], 1,
    ):
        symbol = f"TAIFEX_SLOT_{slot:04d}"
        dates = [d for d in decision_days if d <= expiry]
        if expiry == gap:
            dates.append(gap)
        for d in dates:
            cash = d == expiry
            rows.append({"date": d, "physical_contract": identity, "symbol": symbol,
                         "first_observed_date": date(2012, 1, 2), "calendar_end": expiry,
                         "official_expiry": expiry, "cash_settlement": cash,
                         "final_settlement_price": 80. if cash else None,
                         "accounting_only_date": d == gap, "valuation_research_terminal_assumption": False})
            rules.append({"date": d, "physical_contract": identity,
                          "terminal_contract_value_twd": 8000. if cash else None,
                          "carry_from_physical_contract": "transferred" if identity == "crosses"
                          and d == return_day else identity})
    daily_path, rules_path = tmp_path / "daily.parquet", tmp_path / "rules.parquet"
    pl.DataFrame(rows).write_parquet(daily_path)
    pl.DataFrame(rules).write_parquet(rules_path)
    rejected, final_cash = flat_holiday_entry_scope(scope, daily_path=daily_path, rules_path=rules_path)
    assert final_cash["physical_contract"].to_list() == ["unchanged"]
    assert set(rejected["physical_contract"]) == {"transferred", "uncertain", "crosses"}
    assert set(rejected["date"]) == {before, last}

    tape = np.ones((3, 4, max(tw_futures_margin.MARGIN_EXECUTION_WIDTHS)), dtype=np.float32)
    must_liquidate = np.zeros((3, 4), dtype=bool)
    must_liquidate[1, 0] = True
    daily = SimpleNamespace(integer_execution=tape, symbols=tuple(range(4)), must_liquidate_mask=must_liquidate)
    calendar = SimpleNamespace(dates=np.array(decision_days, dtype="datetime64[D]"))
    apply_flat_holiday_entry_scope(daily, calendar, rejected, final_cash)
    np.testing.assert_array_equal(tape[:, :, 1], [[1, 0, 0, 0], [1, 0, 0, 0], [1, 1, 1, 1]])
    np.testing.assert_array_equal(tape[:, :, 8], tape[:, :, 1])
    assert tape[1, 0, tw_futures_margin.CASH_SETTLEMENT] == 1
    tape[1, 0, tw_futures_margin.CASH_SETTLEMENT] = 0
    with pytest.raises(ValueError, match="whole-contract executor"):
        apply_flat_holiday_entry_scope(daily, calendar, rejected, final_cash)
