"""Causal alignment for mixed release times, revisions and sparse UTC clocks."""

from datetime import datetime, timedelta, timezone
import math
from random import Random

import polars as pl
import pytest

from stockagent.data import crypto_public_web as web
from stockagent.data.decision_index import DecisionIndex


@pytest.mark.parametrize("seed", range(8))
def test_sparse_clock_matches_exhaustive_selection(seed):
    base = datetime(2024, 2, 21, tzinfo=timezone.utc)
    rng = Random(seed)
    clocks = [base + timedelta(days=rng.randrange(15)) for _ in range(17)]
    index = DecisionIndex(clocks)
    source = []
    for pos in range(120):
        instant = base + timedelta(hours=12 * rng.randrange(-6, 34))
        event = (base + timedelta(days=rng.randrange(-6, 17))).date()
        source.append((rng.choice("abc"), instant, event, pos))
    source.extend([source[1][:-1] + (121,), source[3][:-1] + (122,)])
    for key, when, event, value in source:
        index.offer(key, when, (event, when), value, event_day=event)
    results = index.snapshots()
    for cutoff in clocks:
        expected = {}
        for key in "abc":
            eligible = [
                row
                for row in source
                if row[0] == key and row[1] <= cutoff and row[2] < cutoff.date()
            ]
            if eligible:
                expected[key] = max(eligible, key=lambda row: (row[2], row[1]))[3]
        assert results[cutoff] == expected
        with pytest.raises(TypeError):
            results[cutoff]["a"] = 0


def test_snapshots_share_unchanged_winners_and_never_mutate_a_previous_view():
    first = datetime(2024, 2, 29, tzinfo=timezone.utc)
    last = first + timedelta(days=1)
    index = DecisionIndex([last, first, last])
    index.offer("x", first, first, 1)
    index.offer("x", first, first, 2)
    index.offer("x", last + timedelta(microseconds=1), last, 3)
    views = index.snapshots()
    assert views[first] is views[last] and views[first] == {"x": 1}
    index.offer("x", last, last, 4)
    assert views[last] == {"x": 1}
    assert index.snapshots()[last] == {"x": 4}


def test_vintages_reorder_revisions_and_keep_event_day_strict(tmp_path):
    pl.DataFrame(
        {
            "date": [
                "2024-02-27",
                "2024-02-28",
                "2024-02-28",
                "2024-02-28",
                "2024-02-29",
                "2024-02-29",
            ],
            "metric": ["AdrActCnt"] * 6,
            "value": [109.0, 11.0, 72.0, 806.0, 500.0, 901.0],
            "available_at_utc": [
                "2024-02-29T00:00:00Z",
                "2024-02-28T00:00:00Z",
                "2024-02-29T08:00:00+08:00",
                "2024-02-29T00:00:00Z",
                "2024-02-29T00:00:00Z",
                "2024-03-01T00:00:00.000001Z",
            ],
        }
    ).write_parquet(tmp_path / "btc_vintages.parquet")
    out, receipt = web.coinmetrics_vintage_rows(
        tmp_path,
        ["2024-03-01", "2024-02-28", "2024-02-29", "2024-02-29"],
        {"A": "BTC", "B": "1000BTC"},
    )
    assert out["symbol"].to_list() == ["A", "B"] * 3
    assert out[
        "crypto_public_onchain_active_addresses_log1p"
    ].to_list() == pytest.approx([math.log1p(500)] * 2 + [math.log1p(72)] * 4)
    assert receipt["input_rows_before_cutoff"] == 5
    assert receipt["earliest_available_at_utc"] == "2024-02-28T00:00:00+00:00"


def test_first_match_per_snapshot_split_dates_and_aliases(tmp_path, monkeypatch):
    folder = tmp_path / "snapshots/coingecko_market_snapshot/2024/02"
    folder.mkdir(parents=True)
    for name, stamp, cap in [
        ("c", "2024-03-01T00:00:00.000001Z", 5.0),
        ("b", "2024-02-28T16:00:00-08:00", 1.0),
        ("a", "2024-02-29T00:00:00Z", 90.0),
    ]:
        pl.DataFrame(
            {
                "available_at_utc": [stamp] + ["2025-01-01"] * 6,
                "symbol": ["BTc", "btc", "btc", "btc", "btc", "ETH", "eth"],
                "market_cap": [cap, 10.0, float("inf"), float("nan"), 0.0, 80.0, 20.0],
            }
        ).write_parquet(folder / f"{name}.parquet")
    original = web._coingecko_assets
    observed = []

    def counting(frame, bases):
        observed.append(len(frame))
        return original(frame, bases)

    monkeypatch.setattr(web, "_coingecko_assets", counting)
    frame, receipt = web.coingecko_snapshot_rows(
        tmp_path,
        ["2024-03-01", "2024-02-28", "2024-02-29", "2024-03-01"],
        {"A": "BTC", "C": "ETH", "B": "1000BTC"},
    )
    assert observed == [7]
    assert frame["symbol"].to_list() == [
        "__MARKET__",
        "A",
        "B",
        "__MARKET__",
        "__MARKET__",
        "A",
        "B",
        "__MARKET__",
        "A",
        "B",
    ]
    assert receipt["minimum_accepted_symbol_match_share"] == 0.9
    assert receipt["earliest_available_at_utc"] == "2024-02-29T00:00:00+00:00"
    assert receipt["market_snapshots"] == 3


def test_globals_choose_first_in_discovery_order_and_preserve_unavailable(tmp_path):
    folder = tmp_path / "snapshots/coingecko_global_snapshot/d"
    folder.mkdir(parents=True)
    pl.DataFrame(
        {
            "available_at_utc": [
                None,
                "2024-03-01T00:00:00Z",
                "2024-02-29T00:00:00Z",
                "2024-02-29T00:00:00Z",
            ],
            "btc_dominance_pct": [0.0, 33.0, 22.0, 11.0],
            "eth_dominance_pct": [11.0] * 4,
            "market_cap_change_percentage_24h_usd": [0.0] * 4,
        }
    ).write_parquet(folder / "g.parquet")
    frame, receipt = web.coingecko_snapshot_rows(
        tmp_path, ["2024-02-28", "2024-03-01", "2024-02-29"], {}
    )
    assert frame["crypto_public_coingecko_btc_dominance"].to_list() == [
        None,
        0.33,
        0.22,
    ]
    assert receipt["global_snapshots"] == 1
    assert receipt["earliest_available_at_utc"] == "2024-02-29T00:00:00+00:00"


def test_issuer_replacement_ties_revisions_and_visibility(tmp_path):
    source = tmp_path / "normalized"
    source.mkdir()
    first = "2024-02-29T00:00:00Z"
    second = "2024-02-29T16:00:00-08:00"
    future = "2024-03-01T00:00:00.000001Z"
    pl.DataFrame(
        {
            "asset": ["btc", "BTC", "BTC", "BTC", "BTC", "BTC"],
            "source_id": ["y", "x", "y", "x", "x", "y"],
            "holding_ticker": ["BTC", "BTC", "btc", "ETH", "BTC", "BTC"],
            "available_at_utc": [first, first, first, second, future, future],
            "quantity": [10.0, 100.0, 20.0, 999.0, 500.0, 800.0],
            "market_value_usd": [100.0, 1000.0, 200.0, 9999.0, 5000.0, 8000.0],
        }
    ).write_parquet(source / "issuer_holdings_snapshots.parquet")
    pl.DataFrame(
        {
            "asset": ["BTC"] * 3,
            "available_at_utc": [second, second, future],
            "nav_asset_units": [100.0] * 3,
            "reserve_asset_units": [25.0, 50.0, 100.0],
        }
    ).write_parquet(source / "issuer_reserve_snapshots.parquet")
    frame, receipt = web.etf_issuer_snapshot_rows(
        tmp_path,
        ["2024-03-01", "2024-02-28", "2024-02-29", "2024-03-01"],
        {"A": "BTC", "B": "1000BTC", "C": "ETH"},
    )
    assert frame["symbol"].to_list() == ["A", "B"] * 3
    for field, factor in (("units", 1), ("value_usd", 10)):
        assert frame[
            f"crypto_public_etf_holdings_{field}_log1p"
        ].to_list() == pytest.approx(
            [math.log1p(v * factor) for v in (30, 30, 130, 130, 30, 30)]
        )
    ratios = frame["crypto_public_etf_reserve_coverage_log"].to_list()
    assert ratios[2:4] == [None, None]
    assert ratios[:2] + ratios[4:] == pytest.approx([math.log(0.25)] * 4)
    assert receipt["earliest_available_at_utc"] == "2024-02-29T00:00:00+00:00"


def test_issuer_invalid_date_does_not_mask_bad_release(tmp_path):
    source = tmp_path / "normalized"
    source.mkdir()
    pl.DataFrame(
        {
            "asset": ["BTC"],
            "holding_ticker": ["BTC"],
            "available_at_utc": ["2024-02-29T00:00:00Z"],
        }
    ).write_parquet(source / "issuer_holdings_snapshots.parquet")
    with pytest.raises(KeyError, match="source_id"):
        web.etf_issuer_snapshot_rows(tmp_path, ["2024-02-29", "invalid"], {"A": "BTC"})
    with pytest.raises(ValueError, match="invalid"):
        web.etf_issuer_snapshot_rows(tmp_path, ["2024-02-28", "invalid"], {"A": "BTC"})


def test_market_numeric_symbol_fails_like_original_filter(tmp_path):
    source = tmp_path / "snapshots/coingecko_market_snapshot/d"
    source.mkdir(parents=True)
    frame = pl.DataFrame(
        {
            "available_at_utc": ["2024-02-29T00:00:00Z"],
            "symbol": [99],
            "market_cap": [34.0],
        }
    )
    frame.write_parquet(source / "invalid.parquet")
    with pytest.raises(pl.exceptions.PolarsError) as old:
        frame.filter(pl.col("symbol").str.to_lowercase() == "btc")
    with pytest.raises(type(old.value)):
        web.coingecko_snapshot_rows(tmp_path, ["2024-02-29"], {"A": "BTC", "B": "ETH"})
