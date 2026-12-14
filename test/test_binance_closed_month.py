"""In-memory spot fixture, including leap day and a full-day correction."""

from datetime import datetime, timezone
from inspect import Parameter, signature

import polars as pl
from polars.testing import assert_frame_equal
import pytest

from stockagent.data_sync.binance_closed_month import compare_month

SCOPE = {"month": "2024-02", "symbol": "ETHUSDT"}
DAY = 1_440
START = int(datetime(2024, 2, 1, tzinfo=timezone.utc).timestamp()) * 1_000
EARLIER = "2024-03-01T12:00:00.000Z"
LATER = "2024-03-03T00:00:00.000Z"


@pytest.fixture(scope="module")
def month():
    def part(d):
        first = START + (d - 1) * DAY * 60_000
        key = f"data/spot/daily/klines/ETHUSDT/1m/ETHUSDT-1m-2024-02-{d:02}.zip"
        return pl.DataFrame(
            {
                "open_time": pl.int_range(
                    first, first + DAY * 60_000, step=60_000, dtype=pl.Int64, eager=True
                )
            }
        ).with_columns(
            open=pl.lit(3.0),
            high=pl.lit(7.0),
            low=pl.lit(2.0),
            close=pl.lit(5.0),
            volume=pl.lit(20.0),
            close_time=pl.col("open_time") + 59_999,
            quote_volume=pl.lit(90.0),
            trade_count=pl.lit(6, pl.Int64),
            taker_buy_base_volume=pl.lit(0.0),
            taker_buy_quote_volume=pl.lit(0.0),
            ignore=pl.lit("0"),
            market=pl.lit("spot"),
            symbol=pl.lit("ETHUSDT"),
            interval=pl.lit("1m"),
            archive_granularity=pl.lit("daily"),
            archive_key=pl.lit(key),
            archive_etag=pl.lit(f"{d:032x}"),
            available_at_utc=pl.lit("2024-03-02T00:00:00.000Z"),
            source_priority=pl.lit(2, pl.Int8),
            source_exact_duplicate_rows_removed=pl.lit(0, pl.Int32),
            source_timestamp_unit=pl.lit("milliseconds"),
        )

    return pl.concat([part(d) for d in range(1, 30)])


@pytest.fixture(scope="module")
def splice():
    from stockagent.data_sync.binance_closed_month import splice_day

    return splice_day


def newer(first):
    return first.with_columns(
        archive_etag=pl.lit("a" * 32),
        available_at_utc=pl.lit(LATER),
        volume=pl.col("volume") + 1.0,
    )


def test_compare_full_and_correction(month):
    day = newer(month.head(DAY))
    expected = pl.concat([day, month.slice(DAY)])
    assert compare_month(month, month, **SCOPE)["rows"] == 29 * DAY
    result = compare_month(month, expected, daily=day, **SCOPE)
    assert result["changed_candles"] == result["changed_controls"] == DAY


def test_compare_order_sign_and_marks(month):
    for candidate in (
        month.reverse(),
        month.select(month.columns[::-1]),
        month.slice(1),
        month.with_columns(taker_buy_base_volume=pl.lit(-0.0)),
        month.with_columns(ignore=pl.lit("1")),
        month.with_columns(source_exact_duplicate_rows_removed=pl.lit(1, pl.Int32)),
        month.with_columns(source_timestamp_unit=pl.lit("microseconds")),
    ):
        with pytest.raises(ValueError):
            compare_month(month, candidate, **SCOPE)


def test_compare_tie_rejected_even_when_candidate_keeps_original(month):
    changed = month.head(DAY).with_columns(volume=pl.col("volume") + 1.0)
    for day in (changed, changed.with_columns(archive_etag=pl.lit("b" * 32))):
        with pytest.raises(ValueError):
            compare_month(month, month, daily=day, **SCOPE)


def test_scope_is_required(splice):
    for api in (compare_month, splice):
        for name in SCOPE:
            assert signature(api).parameters[name].default is Parameter.empty


@pytest.mark.parametrize("offset", [0, 14 * DAY, 28 * DAY])
def test_splice_only_the_exact_gap(month, splice, offset):
    shorter = pl.concat([month.head(offset), month.slice(offset + DAY)])
    day = month.slice(offset, DAY)
    before = shorter.clone(), day.clone()
    assert_frame_equal(splice(shorter, day, **SCOPE), month, check_exact=True)
    assert_frame_equal(shorter, before[0], check_exact=True)
    assert_frame_equal(day, before[1], check_exact=True)


def test_splice_replacement_and_repeat(month, splice):
    day = newer(month.head(DAY))
    before = month.clone(), day.clone()
    actual = splice(month, day, **SCOPE)
    assert_frame_equal(actual, pl.concat([day, month.slice(DAY)]), check_exact=True)
    assert_frame_equal(splice(actual, day, **SCOPE), actual, check_exact=True)
    assert_frame_equal(month, before[0], check_exact=True)
    assert_frame_equal(day, before[1], check_exact=True)


def test_splice_rejects_stale_ambiguous_and_reused_version(month, splice):
    first = month.head(DAY)
    changed = first.with_columns(volume=pl.col("volume") + 1.0)
    for day in (
        changed,
        changed.with_columns(archive_etag=pl.lit("b" * 32)),
        changed.with_columns(available_at_utc=pl.lit(LATER)),
        newer(first).with_columns(available_at_utc=pl.lit(EARLIER)),
        first.with_columns(taker_buy_base_volume=pl.lit(-0.0)),
    ):
        with pytest.raises(ValueError):
            splice(month, day, **SCOPE)


def test_splice_requires_one_complete_ordered_source(month, splice):
    day = newer(month.head(DAY))
    for bad in (
        day.head(DAY - 1),
        day.reverse(),
        month.slice(1, DAY),
        day.with_columns(
            open_time=pl.col("open_time") - DAY * 60_000,
            close_time=pl.col("close_time") - DAY * 60_000,
        ),
        day.with_columns(close_time=pl.col("close_time") + 1),
        day.with_columns(volume=pl.lit(float("inf"))),
        day.with_columns(source_priority=pl.lit(1, pl.Int8)),
        day.with_columns(symbol=pl.lit("ADAUSDT")),
        day.with_columns(archive_key=pl.lit("wrong")),
        pl.concat(
            [day.head(1), day.slice(1).with_columns(archive_etag=pl.lit("c" * 32))]
        ),
    ):
        with pytest.raises(ValueError):
            splice(month, bad, **SCOPE)


def test_splice_checks_old_month_including_outside_day(month, splice):
    day = newer(month.head(DAY))
    for bad in (
        month.slice(DAY - 1),
        month.slice(DAY + 1),
        month.head(28 * DAY),
        month.reverse(),
        month.with_columns(
            volume=pl.when(pl.col("open_time") == START + DAY * 60_000)
            .then(float("nan"))
            .otherwise(pl.col("volume"))
        ),
        month.with_columns(source_priority=pl.col("source_priority").cast(pl.Int16)),
    ):
        with pytest.raises(ValueError):
            splice(bad, day, **SCOPE)
