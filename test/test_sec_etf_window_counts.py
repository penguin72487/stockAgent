"""SEC filing counts must preserve the UTC cutoff, inclusive windows and multiplicity."""

from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from stockagent.data.crypto_public_web import (
    _FilingDates,
    _window_count,
    sec_etf_filing_rows,
)


@pytest.mark.parametrize("offsets", [[], [0], [1, 0, -1, -6, -7, -29, -30, -31, 0]])
def test_window_counts_match_inclusive_scan(offsets):
    anchor = date(2024, 2, 29)
    rows = [
        {
            "decision_date": anchor + timedelta(days=delta),
            "registration": delta % 2 == 0,
            "periodic": delta % 3 == 0,
        }
        for delta in offsets
    ]
    index = _FilingDates(rows)
    for field in ("filings", "registration", "periodic"):
        for shift in (-30, -1, 0, 1, 28, 31):
            cutoff = anchor + timedelta(days=shift)
            for days in (0, 1, 7, 30):
                expected = sum(
                    0 <= (cutoff - row["decision_date"]).days < days
                    and (field == "filings" or row[field])
                    for row in rows
                )
                assert _window_count(getattr(index, field), cutoff, days) == expected


def test_utc_midnight_and_same_date_filings_keep_symbol_order(tmp_path):
    directory = tmp_path / "issuer"
    directory.mkdir()
    pl.DataFrame(
        {
            "accession_number": ["a", "b", "b", "c", "d", "e"],
            "available_at_utc": [
                "2024-02-29T00:00:00Z",
                "2024-02-29T08:00:00+08:00",
                "2024-02-29T08:00:00+08:00",
                "2024-02-29T00:00:00.000001Z",
                "2024-02-29T12:00:00Z",
                None,
            ],
            "form": ["S-1", "8-K", "8-K", "10-Q", "S-3", "8-K"],
            "registered_assets": ["BTC", "BTC", "BTC", "BTC", "ETH", "ETH"],
        }
    ).write_parquet(directory / "filings.parquet")
    days = ["2024-02-28", "2024-02-29", "2024-03-01", "2024-02-29"]
    mapping = {"btc": "BTC", "eth": "ETH", "alias": "1000BTC", "absent": "X"}
    frame, meta = sec_etf_filing_rows(tmp_path, days, mapping)
    assert meta["filings"] == 4
    assert meta["first_decision_date"] == "2024-02-29"
    assert frame.select("date", "symbol").rows() == [
        (day, symbol)
        for day in days
        for symbol in ("__MARKET__", "btc", "alias", "eth")
    ]
    market = frame.filter(pl.col("symbol") == "__MARKET__")
    assert market["crypto_public_sec_etf_filings_1d_log1p"].to_list() == [
        0.0, np.log1p(2), np.log1p(2), np.log1p(2)
    ]
    assert market["crypto_public_sec_etf_registration_30d_log1p"].to_list() == [
        0.0, np.log1p(1), np.log1p(2), np.log1p(1)
    ]
    btc = frame.filter(pl.col("symbol") == "btc")
    assert btc["crypto_public_sec_asset_periodic_30d_log1p"].to_list() == [
        0.0, np.log1p(1), np.log1p(2), np.log1p(1)
    ]
    eth = frame.filter(pl.col("symbol") == "eth")
    assert eth["crypto_public_sec_asset_available"].to_list() == [0.0, 0.0, 1.0, 0.0]


def test_empty_filings_and_missing_source_are_distinct(tmp_path):
    days = ["2024-02-29"]
    missing, meta = sec_etf_filing_rows(tmp_path, days, {})
    assert meta["status"] == "missing"
    column = "crypto_public_sec_etf_filings_30d_log1p"
    assert missing[column].to_list() == [None]
    directory = tmp_path / "issuer"
    directory.mkdir()
    fields = ("accession_number", "available_at_utc", "registered_assets", "form")
    pl.DataFrame(schema={name: pl.String for name in fields}).write_parquet(
        directory / "filings.parquet"
    )
    empty, meta = sec_etf_filing_rows(tmp_path, days, {"btc": "BTC"})
    assert meta["filings"] == 0 and meta["first_decision_date"] is None
    assert empty[column].to_list() == [0.0]
    assert empty["symbol"].to_list() == ["__MARKET__"]
    assert empty["crypto_public_sec_etf_available"].to_list() == [0.0]
