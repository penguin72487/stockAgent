"""In-memory opt-in history API. No catalog, services or production data."""

from datetime import date
from hashlib import sha256
from io import BytesIO
import polars as pl
from polars.testing import assert_frame_equal
import pytest

from stockagent.data_sync import binance_history_days as history
import test_binance_closed_month as samples

month = samples.month
COUNT = "source_exact_duplicate_rows_removed"
DAY = 1440
APPROVAL = "f" * 64
DATES = (
    "2026-02-28",
    "2026-08-01",
    "2026-08-16",
    "2026-08-17",
    "2026-08-31",
    "2026-09-01",
    "2026-10-31",
    "2026-11-01",
    "2026-11-14",
)
MONTHS = ("2026-02", "2026-08", "2026-09", "2026-10", "2026-11")


def encode(frame):
    buf = BytesIO()
    frame.write_parquet(buf)
    return buf.getvalue()


def source(key, body):
    full = key < "2026-10"
    pack = b"jan-sep" if full else key.encode()
    return dict(
        manifest_sha256="a" * 64,
        inventory_sha256="b" * 64,
        object_sha256=sha256(pack).hexdigest(),
        directory_sha256=sha256(b"dir" + pack).hexdigest(),
        member_sha256=sha256(body).hexdigest(),
        member_path=f"partitions/spot/BTCUSDT/{key}.parquet",
        member_bytes=len(body),
        selection="full" if full else "subset",
        indexed_entries=11,
        directory_entries=11 if full else 12,
    )


@pytest.fixture(scope="module")
def archive(month):
    def make(key, n):
        start = (date.fromisoformat(key + "-01") - date(1970, 1, 1)).days * 86400000
        parts = []
        for i in range(n):
            grain = "monthly" if key < "2026-06" else "daily"
            k = key if grain == "monthly" else f"{key}-{i + 1:02}"
            path = f"data/spot/{grain}/klines/BTCUSDT/1m/BTCUSDT-1m-{k}.zip"
            count = None if key == "2026-08" and i < 16 else int(i == 30)
            stamp = pl.int_range(0, DAY) * 60000 + (start + i * 86400000)
            frame = month.head(DAY).with_columns(
                open_time=stamp,
                close_time=stamp + 59999,
                symbol=pl.lit("BTCUSDT"),
                archive_granularity=pl.lit(grain),
                archive_key=pl.lit(path),
                source_priority=pl.lit(1 if grain == "monthly" else 2, pl.Int8),
                available_at_utc=pl.lit("2026-12-01T00:00:00Z"),
                taker_buy_base_volume=pl.lit(-0.0),
                source_exact_duplicate_rows_removed=pl.lit(count, pl.Int32),
            )
            if key < "2026-08":
                frame = frame.drop(COUNT)
            elif key == "2026-08":
                frame = frame.select(pl.exclude(COUNT), COUNT)
            parts.append(frame)
        return encode(pl.concat(parts, rechunk=True))

    bodies = tuple(
        make(k, n) for k, n in zip(MONTHS, (28, 31, 30, 31, 14), strict=True)
    )
    members = tuple(source(k, b) for k, b in zip(MONTHS, bodies, strict=True))
    return members, bodies


def owner(days, members):
    return history.selection_sha256(days, members, evidence_sha256=APPROVAL)


def take(days, members, bodies, *, pin=None, tick=lambda: None, evidence=APPROVAL):
    return history.read_days(
        days,
        members,
        bodies,
        evidence_sha256=evidence,
        selection_sha256=owner(days, members) if pin is None else pin,
        tick=tick,
    )


def test_read_native_states(archive):
    members, bodies = archive
    out = take(DATES, members, bodies, tick=lambda: True)
    assert tuple(q.period for q in out) == DATES
    assert [(q.duplicate_state, q.removed) for q in out[:5]] == [
        ("absent", None),
        ("null", None),
        ("null", None),
        ("known", 0),
        ("known", 1),
    ]
    assert COUNT not in out[0].frame.columns and out[1].frame[COUNT].null_count() == DAY
    assert out[1].frame.columns[-1] == COUNT and out[5].frame.columns[-2] == COUNT
    assert all(q.plan_state == "missing_daily_plan" for q in out[1:5])
    assert [q.prefix_only for q in out] == [False] * 7 + [True, True]
    assert [q.plan_state for q in out[-2:]] == ["complete", "pending"]
    for q in out:
        index = MONTHS.index(q.period[:7])
        ref = pl.read_parquet(BytesIO(bodies[index])).slice(
            (int(q.period[-2:]) - 1) * DAY, DAY
        )
        assert_frame_equal(q.frame, ref, check_exact=True)
        assert (
            q.frame["taker_buy_base_volume"].to_numpy().tobytes()
            == ref["taker_buy_base_volume"].to_numpy().tobytes()
        )


@pytest.mark.parametrize(
    "dates",
    [
        (),
        DATES[::-1],
        DATES + DATES[-1:],
        ("2026-02-29",),
        ("2026-11-15",),
        ("2026-12-01",),
        ("2026-2-01",),
        ("2025-12-31",),
        ("2026-02-01",) * 32,
    ],
)
def test_scope(archive, dates):
    with pytest.raises(ValueError):
        owner(dates, archive[0])


@pytest.mark.parametrize(
    "field",
    [
        "manifest_sha256",
        "inventory_sha256",
        "object_sha256",
        "directory_sha256",
        "member_sha256",
        "member_path",
        "member_bytes",
        "selection",
        "indexed_entries",
        "directory_entries",
        "extra",
    ],
)
def test_member_rebound(archive, field):
    members, bodies = archive
    pin = owner(DATES, members)
    change = {
        "member_path": "../2026-11.parquet",
        "member_bytes": True,
        "indexed_entries": 10,
        "directory_entries": 13,
        "selection": "full",
    }.get(field, "d" * 64)
    with pytest.raises(ValueError):
        take(DATES, members[:-1] + (members[-1] | {field: change},), bodies, pin=pin)


def test_preflight(archive, monkeypatch):
    members, bodies = archive
    pin = owner(DATES, members)
    monkeypatch.setattr(
        history, "read_parquet", lambda *a, **k: pytest.fail("decoded before checks")
    )
    changed = bodies[:-1] + (bodies[-1][:-1] + b"x",)
    for bad in (
        changed,
        bodies[:-1],
        bodies[::-1],
        bodies + (bodies[-1],),
        bodies[:-1] + (bytearray(bodies[-1]),),
    ):
        with pytest.raises(ValueError):
            take(DATES, members, bad, pin=pin)
    with pytest.raises(ValueError):
        take(DATES, members, bodies, evidence="e" * 64, pin=pin)
    with pytest.raises(ValueError):
        take(DATES[:-1], members, bodies, pin=pin)
    with pytest.raises(ValueError):
        take(DATES, members, bodies, pin="0" * 64)
    with pytest.raises(ValueError):
        take(DATES, members, bodies, tick=lambda: 1)


@pytest.mark.parametrize(
    "bad",
    [
        "duplicate",
        "short",
        "filled",
        "order",
        "shift",
        "negative",
        "boolean",
        "float",
        "winner",
        "symbol",
        "utc",
        "null",
        "missing",
        "prefix",
        "nonfinite",
    ],
)
def test_layout_and_values_even_with_new_pin(archive, bad):
    index = 4 if bad == "prefix" else 1
    key = MONTHS[index]
    f = pl.read_parquet(BytesIO(archive[1][index]))
    if bad == "duplicate":
        f = pl.concat([f.head(1), f.head(f.height - 1)])
    if bad == "short":
        f = f.slice(1)
    if bad == "filled":
        f = f.with_columns(pl.col(COUNT).fill_null(0))
    if bad == "order":
        f = f.select(
            pl.exclude(COUNT, "source_timestamp_unit"), COUNT, "source_timestamp_unit"
        )
    if bad == "shift":
        f = f.with_columns(pl.col("open_time") + 60000)
    if bad == "negative":
        f = f.with_columns(pl.col(COUNT) - 1)
    if bad == "boolean":
        f = f.with_columns(pl.col(COUNT).cast(pl.Boolean))
    if bad == "float":
        f = f.with_columns(pl.col("volume").cast(pl.Float32))
    if bad == "winner":
        f = f.with_columns(archive_key=pl.lit("wrong"))
    if bad == "symbol":
        f = f.with_columns(symbol=pl.lit("OTHER"))
    if bad == "utc":
        f = f.with_columns(pl.col("close_time") + 1)
    if bad == "null":
        f = f.with_columns(source_priority=pl.lit(None, pl.Int8))
    if bad == "missing":
        f = f.drop(COUNT)
    if bad == "prefix":
        f = pl.concat([f, f.tail(DAY)])
    if bad == "nonfinite":
        f = f.with_columns(volume=pl.lit(float("inf")))
    body = encode(f)
    with pytest.raises(ValueError):
        take((key + "-01",), (source(key, body),), (body,))


def test_cancellation_and_change(archive):
    members, bodies = archive
    days = DATES[:1]
    flags = iter([True, True, True, False])
    with pytest.raises(ValueError):
        take(days, members[:1], bodies[:1], tick=lambda: next(flags))
    local = (members[0].copy(),)

    countdown = iter((False, False, False, True))

    def move():
        if next(countdown):
            local[0]["member_path"] = "changed"

    pin = owner(days, local)
    with pytest.raises(ValueError):
        take(days, local, bodies[:1], pin=pin, tick=move)


def test_fresh_on_read(archive):
    members, bodies = archive
    (item,) = take(DATES[:1], members[:1], bodies[:1])
    daily = item.frame
    daily.replace_column(0, pl.Series("open_time", [-1] * DAY))
    assert item.frame["open_time"][0] > 0


def test_members_must_agree_even_for_a_new_request(archive):
    members, _ = archive
    for changes in (
        {"object_sha256": "d" * 64},
        {"inventory_sha256": "e" * 64},
        {"directory_sha256": "d" * 64},
        {"indexed_entries": 0},
        {"indexed_entries": True},
        {"member_bytes": 1 << 23},
    ):
        with pytest.raises(ValueError):
            owner(DATES, (members[0] | changes,) + members[1:])
    with pytest.raises(ValueError):
        owner(
            DATES,
            members[:-1]
            + (members[-1] | {"object_sha256": members[-2]["object_sha256"]},),
        )
