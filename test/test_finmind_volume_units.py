from datetime import UTC, datetime

import pyarrow.parquet as pq
import pytest

from downloader.download_finmind_complement import Task, _store
from downloader.finmind_volume_units import annotate_stock_share_units


def test_finmind_daily_price_volume_is_already_shares() -> None:
    source = [{"date": "2026-09-24", "stock_id": "2330", "Trading_Volume": 14557662}]
    output, unit = annotate_stock_share_units("TaiwanStockPrice", source)
    assert output is source
    assert unit["source_volume_units"] == {"Trading_Volume": "shares"}
    assert output[0]["Trading_Volume"] == 14557662


def test_new_afterhours_exception_and_documented_share_histories_preserve_raw_values():
    rows = [{'volume': 7, 'unfilled_buy_volume': 2, 'unfilled_sell_volume': 0}]
    stored, units = annotate_stock_share_units('TaiwanStockAfterHoursFixedPriceTrading', rows)
    assert stored is rows and stored[0]['volume'] == 7
    assert units['canonical_share_fields'] == {}
    assert units['requires_same_symbol_dated_trading_unit_evidence']
    for dataset, values in (
        ('TaiwanStockBrokerDailyConcentration', {'top_buy_volume': 7001, 'top_sell_volume': 2002}),
        ('TaiwanStockDayTradingBorrowingFeeRate', {'InvestorBorrowedShares': 7001,
                                                'InvestorBorrowingFeeRate': .0125}),
    ):
        source = [values]
        stored, units = annotate_stock_share_units(dataset, source)
        assert stored is source and stored[0] == values
        assert all(unit == 'shares' for unit in units['canonical_share_fields'].values())


@pytest.mark.parametrize("dataset", ["TaiwanStockKBar", "TaiwanStockPriceTick"])
def test_intraday_provider_receipt_records_mixed_documented_units_without_backcast(dataset):
    rows = [{"stock_id": "2330", "date": "2019-01-02", "volume": 3}]
    output, units = annotate_stock_share_units(dataset, rows)
    assert output is rows and output[0]["volume"] == 3
    assert units["documented_share_multipliers_by_market"] == {"twse": 1000, "tpex": 1000, "emerging": 1}
    assert units["requires_same_symbol_dated_market_evidence"]
    assert "volume_shares" not in output[0]


def test_finmind_collateral_thousand_shares_gets_explicit_share_fields(tmp_path) -> None:
    source = [{"date": "2026-04-01", "stock_id": "2330", "market": "集中市場",
               "MarginBuy": 1268, "MarginCurrentDayBalance": 26353,
               "SettlementMarginBuy": 0}]
    task = Task("TaiwanStockLoanCollateralBalance", "", "2026-04-01", "day", 1, "pending")
    receipt = _store(tmp_path, task, source, datetime(2026, 9, 26, tzinfo=UTC))
    stored = pq.read_table(tmp_path / receipt["parquet_path"]).to_pylist()[0]
    assert stored["MarginBuy"] == 1268  # original thousand-share source
    assert stored["MarginBuy_shares"] == 1_268_000
    assert stored["MarginCurrentDayBalance_shares"] == 26_353_000
    assert stored["SettlementMarginBuy_shares"] == 0
    assert receipt["volume_units"]["source_volume_units"]["MarginBuy"] == "thousand_shares"
    assert receipt["volume_units"]["canonical_share_fields"]["MarginBuy_shares"] == "shares"


def test_finmind_unmapped_or_invalid_volume_never_becomes_shares() -> None:
    rows = [{"date": "2026-09-24", "volume": 5}]
    output, unit = annotate_stock_share_units("TaiwanFuturesDaily", rows)
    assert output is rows and unit["stock_share_unit_status"] == "not_mapped_do_not_assume_shares"
    with pytest.raises(ValueError, match="whole shares"):
        annotate_stock_share_units("TaiwanStockLoanCollateralBalance", [{"MarginBuy": 0.0001}])


@pytest.mark.parametrize("value", [-1, 1e40])
def test_finmind_collateral_rejects_negative_or_int64_overflow(value) -> None:
    with pytest.raises(ValueError, match="nonnegative Int64"):
        annotate_stock_share_units("TaiwanStockLoanCollateralBalance", [{"MarginBuy": value}])
