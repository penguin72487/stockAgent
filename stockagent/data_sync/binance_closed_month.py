"""Opt-in, in-memory replay for a fully closed Binance spot month.

The caller must authenticate the month and the complete replacement day
before use. This module cannot authorize download, publication or deletion.
It has no discovery, file I/O, caching or fallback to a different generation.
"""

from calendar import monthrange
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
from struct import Struct

import polars as pl

_DAY = 1440
_MINUTE_MS = 60_000
# Field order is part of the contract, including the vendor's ignore column.
_SCHEMA = {
    "open_time": pl.Int64,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "close_time": pl.Int64,
    "quote_volume": pl.Float64,
    "trade_count": pl.Int64,
    "taker_buy_base_volume": pl.Float64,
    "taker_buy_quote_volume": pl.Float64,
    "ignore": pl.String,
    "market": pl.String,
    "symbol": pl.String,
    "interval": pl.String,
    "archive_granularity": pl.String,
    "archive_key": pl.String,
    "archive_etag": pl.String,
    "available_at_utc": pl.String,
    "source_priority": pl.Int8,
    "source_exact_duplicate_rows_removed": pl.Int32,
    "source_timestamp_unit": pl.String,
}
_FLOATS = [key for key, dtype in _SCHEMA.items() if dtype == pl.Float64]
_CONTROLS = list(_SCHEMA)[12:]
_NUMBERS = Struct(">q5dqdq2d")


def _require(valid, reason):
    if not valid:
        raise ValueError(reason)


def _period(month: str, symbol: str) -> tuple[datetime, int]:
    _require(
        isinstance(month, str) and re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", month),
        "month",
    )
    _require(
        isinstance(symbol, str) and re.fullmatch(r"[A-Z0-9]{1,32}", symbol), "symbol"
    )
    first = datetime.fromisoformat(month + "-01").replace(tzinfo=timezone.utc)
    _require(first.year < 9999, "month_range")
    return first, monthrange(first.year, first.month)[1] * _DAY


def _layout(frame: pl.DataFrame, counts: tuple[int, ...]) -> None:
    _require(
        isinstance(frame, pl.DataFrame)
        and list(frame.schema.items()) == list(_SCHEMA.items()),
        "schema",
    )
    _require(frame.height in counts, "row_count")
    _require(not any(frame.null_count().row(0)), "null_or_missing")


def _clock(source: dict, first: datetime, day: int, symbol: str) -> datetime:
    _require(
        (source["market"], source["symbol"], source["interval"])
        == ("spot", symbol, "1m"),
        "scope",
    )
    date = (first + timedelta(days=day - 1)).date().isoformat()
    key = f"data/spot/daily/klines/{symbol}/1m/{symbol}-1m-{date}.zip"
    _require(
        source["archive_granularity"] == "daily"
        and source["archive_key"] == key
        and source["source_priority"] == 2,
        "winner_key_or_priority",
    )
    tag = source["archive_etag"]
    _require(0 < len(tag) <= 256 and tag == tag.strip() and tag.isprintable(), "etag")
    _require(
        source["source_exact_duplicate_rows_removed"] >= 0
        and source["source_timestamp_unit"]
        in ("microseconds", "milliseconds", "mixed"),
        "duplicate_or_unit",
    )
    text = source["available_at_utc"]
    _require(
        re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)",
            text,
        ),
        "source_clock",
    )
    clock = datetime.fromisoformat(text.replace("Z", "+00:00"))
    _require(
        clock >= first + timedelta(days=day, milliseconds=-1),
        "availability_before_close",
    )
    return clock


def _grid(
    frame: pl.DataFrame, first: datetime, symbol: str, *, offset: int = 0
) -> list[datetime]:
    start = int(first.timestamp()) * 1000 + offset * _MINUTE_MS
    expected = pl.int_range(
        start, start + frame.height * _MINUTE_MS, _MINUTE_MS, eager=True
    )
    _require(
        frame["open_time"].equals(expected)
        and frame["close_time"].equals(expected + 59999),
        "minute_order_or_close",
    )
    valid = frame.select(
        pl.all_horizontal(
            pl.col(_FLOATS).is_finite(),
            pl.col("high") >= pl.max_horizontal("open", "close", "low"),
            pl.col("low") <= pl.min_horizontal("open", "close", "high"),
            pl.min_horizontal("volume", "quote_volume", "trade_count") >= 0,
        ).all()
    ).item()
    _require(valid, "nonfinite_or_invalid_ohlcv")
    # Control fields must be constant within each day. Do not use a hash
    # collision or a single representative row to decide which source won.
    groups = frame.select(pl.struct(_CONTROLS).rle().alias("runs")).unnest("runs")
    _require(groups.height == frame.height // _DAY, "mixed_source_metadata")
    clocks = []
    for day, (count, info) in enumerate(groups.iter_rows(), offset // _DAY + 1):
        _require(count == _DAY, "mixed_source_metadata")
        clocks.append(_clock(info, first, day, symbol))
    return clocks


def _same_row(a, b):
    return _NUMBERS.pack(*a[:11]) == _NUMBERS.pack(*b[:11]) and a[11:] == b[11:]


def splice_day(
    base: pl.DataFrame, daily: pl.DataFrame, *, month: str, symbol: str
) -> pl.DataFrame:
    """Replace one complete UTC day or fill exactly one missing day.

    Reject partially overlapping grids, monthly fallback, conflicting ties,
    backdated changes and clocks with inconsistent lexical and UTC order.
    No sorting or inferred choice between conflicting versions is permitted.
    """
    first, n = _period(month, symbol)
    _layout(base, (n, n - _DAY))
    _layout(daily, (_DAY,))
    offset, rem = divmod(
        daily.item(0, "open_time") - int(first.timestamp()) * 1000, _MINUTE_MS
    )
    _require(not rem and 0 <= offset <= n - _DAY and offset % _DAY == 0, "daily_start")
    missing = base.height != n
    end = offset if missing else offset + _DAY
    if not missing:
        previous = _grid(base, first, symbol)[offset // _DAY]
        newest = _grid(daily, first, symbol, offset=offset)[0]
        current = base.slice(offset, _DAY)
        same_tag = current.item(0, "archive_etag") == daily.item(0, "archive_etag")
        if previous == newest or same_tag:
            _require(
                all(
                    _same_row(a, b)
                    for a, b in zip(current.iter_rows(), daily.iter_rows(), strict=True)
                ),
                "unchanged_etag_different_row" if same_tag else "ambiguous_same_rank",
            )
            return base.clone()
        _require(previous < newest, "stale_day")
        _require(
            current.item(0, "available_at_utc") < daily.item(0, "available_at_utc"),
            "lexical_time_inversion",
        )
    result = pl.concat([base.slice(0, offset), daily, base.slice(end)], rechunk=False)
    if missing:
        # One full-grid validation checks both sides of the hole and the day.
        _grid(result, first, symbol)
    return result


def _json(obj):
    return json.dumps(
        obj, separators=(",", ":"), sort_keys=True, allow_nan=False
    ).encode()


def compare_month(
    reference: pl.DataFrame,
    candidate: pl.DataFrame,
    *,
    month: str,
    symbol: str,
    daily: pl.DataFrame | None = None,
) -> dict:
    """Audit a full month independently of row/column hashing by a file writer.

    Each physical IEEE float, row position and control field is significant.
    With a daily argument the reference must also be complete, so that the
    changed-row counts have an unambiguous baseline. For a late arrival,
    compare the final view against a separately verified full month instead.
    """
    first, n = _period(month, symbol)
    _layout(reference, (n,))
    _layout(candidate, (n,))
    if daily is None:
        expected = reference
        _grid(expected, first, symbol)
    else:
        expected = splice_day(reference, daily, month=month, symbol=symbol)
    schema = hashlib.sha256(
        _json([(k, str(t)) for k, t in reference.schema.items()])
    ).digest()
    digest = hashlib.sha256(b"spot_daily_rows_v1\0" + schema)
    last = None
    changed = controls = 0
    for original, want, actual in zip(
        reference.iter_rows(), expected.iter_rows(), candidate.iter_rows(), strict=True
    ):
        bits = _NUMBERS.pack(*want[:11])
        _require(bits == _NUMBERS.pack(*actual[:11]), "candle_bits")
        _require(want[11:] == actual[11:], "text_or_metadata")
        changed += int(
            _NUMBERS.pack(*original[:11]) != bits or original[11] != want[11]
        )
        controls += int(original[12:] != want[12:])
        suffix = want[11:]
        if suffix != last:
            value = _json(suffix)
            token = len(value).to_bytes(4, "big") + value
            last = suffix
        digest.update(bits)
        digest.update(token)
    return dict(
        rows=n,
        columns=len(_SCHEMA),
        schema_sha256=schema.hex(),
        ordered_values_sha256=digest.hexdigest(),
        incoming_rows=_DAY if daily is not None else 0,
        changed_candles=changed,
        changed_controls=controls,
        source_bytes_verified_here=False,
        publication_authorized=False,
    )
