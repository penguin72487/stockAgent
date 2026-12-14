"""Read selected UTC days of the admitted 2026 BTCUSDT spot 1m history.

The owner must pre-verify full source, schema, daily values, controls and
reader build. Issue selection_sha256 independently from that evidence. Recheck
custody for each call. No paths, publication, fallback, normalization or cache.
"""

from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from io import BytesIO
import re

import polars as pl

from stockagent.data.polars_io import read_parquet
from stockagent.data_sync import binance_closed_month as month

_COUNT = "source_exact_duplicate_rows_removed"
_DAY = 1440
_DIGESTS = (
    "manifest_sha256",
    "inventory_sha256",
    "object_sha256",
    "directory_sha256",
    "member_sha256",
)
_KEYS = set(_DIGESTS) | {
    "member_bytes",
    "member_path",
    "selection",
    "indexed_entries",
    "directory_entries",
}
_need = month._require


@dataclass(frozen=True, slots=True)
class Day:
    """A detached day. Materialize frame once per use to preserve its native layout."""

    period: str
    duplicate_state: str
    removed: int | None
    plan_state: str
    prefix_only: bool
    _bars: pl.DataFrame
    _meta: tuple

    @property
    def frame(self) -> pl.DataFrame:
        return self._bars.with_columns(
            [
                pl.lit(value, dtype=dtype).alias(name)
                for name, dtype, value in self._meta
            ]
        )


def _digest(value):
    _need(type(value) is str and re.fullmatch("[a-f0-9]{64}", value), "digest")


def _request(days, members, evidence):
    _digest(evidence)
    _need(type(days) is tuple and 1 <= len(days) <= 31, "day count")
    groups = {}
    prev = ""
    for day in days:
        _need(
            type(day) is str
            and "2026-01-01" <= day <= "2026-11-14"
            and prev < day
            and date.fromisoformat(day).isoformat() == day,
            "scope or order",
        )
        groups.setdefault(day[:7], []).append(day)
        prev = day
    _need(type(members) is tuple and len(members) == len(groups), "coverage")
    packs = {}
    for key, m in zip(groups, members, strict=True):
        _need(type(m) is dict and m.keys() == _KEYS, "member")
        for k in _DIGESTS:
            _digest(m[k])
        _need(
            type(m["member_bytes"]) is int
            and 0 < m["member_bytes"] <= 4 << 20
            and m["member_path"] == f"partitions/spot/BTCUSDT/{key}.parquet",
            "member scope",
        )
        a, b = m["indexed_entries"], m["directory_entries"]
        full = key < "2026-10"
        _need(
            type(a) is type(b) is int
            and 0 < a <= b <= 100000
            and (a == b) == full
            and m["selection"] == ("full" if full else "subset"),
            "selection",
        )
        pack = (m["object_sha256"], m["directory_sha256"], a, b)
        _need(
            packs.setdefault("shared" if full else key, pack) == pack, "pack identity"
        )
    _need(
        len({v[0] for v in packs.values()}) == len(packs)
        and len({(v["manifest_sha256"], v["inventory_sha256"]) for v in members}) == 1,
        "generation",
    )
    ticket = month._json(
        ["binance-history-btcusdt-1m-2026-v1", pl.__version__, evidence, days, members]
    )
    return groups, sha256(ticket).hexdigest()


def selection_sha256(
    days: tuple[str, ...], members: tuple[dict, ...], *, evidence_sha256: str
) -> str:
    """For the owner only. Bind ordered approved identities and the verified receipt."""
    return _request(days, members, evidence_sha256)[1]


def _read(key, data):
    first, n = month._period(key, "BTCUSDT")
    if key == "2026-11":
        n = 14 * _DAY
    try:
        frame = read_parquet(
            BytesIO(data),
            n_rows=n + 1,
            parallel="none",
            low_memory=True,
            rechunk=False,
            use_pyarrow=False,
        )
    except (pl.exceptions.PolarsError, OSError, OverflowError, TypeError) as exc:
        raise ValueError("parquet") from exc
    _need(frame.height == n and frame.estimated_size() <= 64 << 20, "size")
    if key >= "2026-09":
        month._layout(frame, (n,))
        month._grid(frame, first, "BTCUSDT")
        return frame

    # The legacy winner may be monthly and the count column can be absent.
    schema = month._SCHEMA.copy()
    count = schema.pop(_COUNT)
    if key == "2026-08":
        schema[_COUNT] = count
    _need(list(frame.schema.items()) == list(schema.items()), "historical layout")
    nulls = frame.null_count().row(0, named=True)
    if key == "2026-08":
        counts = frame[_COUNT]
        _need(
            nulls.pop(_COUNT) == counts.head(16 * _DAY).null_count() == 16 * _DAY
            and counts.min() >= 0,
            "count state",
        )
    _need(not any(nulls.values()), "nulls")
    _need(
        frame.select(
            pl.all_horizontal(
                pl.col(month._FLOATS).is_finite(),
                pl.col("high") >= pl.max_horizontal("open", "close", "low"),
                pl.col("low") <= pl.min_horizontal("open", "close", "high"),
                pl.min_horizontal("volume", "quote_volume", "trade_count") >= 0,
            ).all()
        ).item(),
        "OHLCV",
    )
    start = int(first.timestamp()) * 1000
    times = pl.int_range(start, start + n * 60000, 60000, eager=True)
    _need(
        frame["open_time"].equals(times) and frame["close_time"].equals(times + 59999),
        "clock",
    )
    width = n if key < "2026-06" else _DAY
    grain = "monthly" if key < "2026-06" else "daily"
    controls = frame.select(pl.struct(frame.columns[12:]).rle().alias("runs")).unnest(
        "runs"
    )
    _need(controls.height * width == n, "source runs")
    for i, (size, meta) in enumerate(controls.iter_rows(), 1):
        period = key if grain == "monthly" else f"{key}-{i:02d}"
        expected = f"data/spot/{grain}/klines/BTCUSDT/1m/BTCUSDT-1m-{period}.zip"
        _need(
            size == width
            and meta["archive_key"] == expected
            and meta["archive_granularity"] == grain
            and (meta["market"], meta["symbol"], meta["interval"])
            == ("spot", "BTCUSDT", "1m")
            and meta["source_priority"] == (1 if grain == "monthly" else 2),
            "winner",
        )
    return frame


def read_days(
    days: tuple[str, ...],
    members: tuple[dict, ...],
    bodies: tuple[bytes, ...],
    *,
    evidence_sha256: str,
    selection_sha256: str,
    tick,
) -> tuple[Day, ...]:
    """Only pre-admitted bounded members, in month order. All checks precede delivery."""

    def guard():
        state = tick()
        _need(state is None or state is True, "cancelled")

    _need(callable(tick), "guard")
    guard()
    _digest(selection_sha256)
    _need(
        type(members) is tuple
        and len(members) <= 11
        and all(type(m) is dict for m in members),
        "members",
    )
    snapshot = tuple(m.copy() for m in members)
    groups, pin = _request(days, snapshot, evidence_sha256)
    _need(
        pin == selection_sha256
        and type(bodies) is tuple
        and len(bodies) == len(groups),
        "ticket",
    )
    for m, data in zip(snapshot, bodies, strict=True):
        _need(
            type(data) is bytes
            and len(data) == m["member_bytes"]
            and sha256(data).hexdigest() == m["member_sha256"],
            "body",
        )
    result = []
    budget = 16 << 20
    for (key, dates), data in zip(groups.items(), bodies, strict=True):
        guard()
        frame = _read(key, data)
        for day in dates:
            guard()
            src = frame.slice((int(day[-2:]) - 1) * _DAY, _DAY)
            budget -= src.estimated_size()
            _need(budget >= 0, "output size")
            # Detach only minute values. Source controls are constant within a day.
            data_columns = src.select(src.columns[:12])
            bars = pl.DataFrame(
                data_columns.to_dict(as_series=False),
                schema=data_columns.schema,
                strict=True,
            )
            meta = tuple((k, src.schema[k], src[k][0]) for k in src.columns[12:])
            value = src[_COUNT][0] if _COUNT in src.columns else None
            kind = (
                "absent"
                if _COUNT not in src.columns
                else "null"
                if value is None
                else "known"
            )
            plan = (
                "missing_daily_plan"
                if "2026-06" <= key < "2026-09"
                else "pending"
                if day == "2026-11-14"
                else "complete"
            )
            item = Day(day, kind, value, plan, key == "2026-11", bars, meta)
            out = item.frame
            _need(
                list(src.schema.items()) == list(out.schema.items())
                and src.equals(out, null_equal=True)
                and all(
                    src[k].to_numpy().tobytes() == out[k].to_numpy().tobytes()
                    for k in month._FLOATS
                ),
                "day copy",
            )
            result.append(item)
            del src, data_columns, out
        del frame
    guard()
    _need(_request(days, members, evidence_sha256)[1] == pin, "late change")
    return tuple(result)
