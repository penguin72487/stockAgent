"""Offline spot ZIP fixtures and tests for independently admitted input days."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
from math import copysign
from zipfile import BadZipFile, ZIP_DEFLATED, ZIP_STORED, ZipFile, ZipInfo

import polars as pl
import pytest

from downloader.download_binance_public_archive import ArchiveObject, _parse_kline_zip
from stockagent.data_sync.binance_source_days import Day, SourceReader
from stockagent.data_sync.binance_working_month import day_batch_sha256

SCOPE = dict(month="2024-02", symbol="BTCUSDT")
LIMIT = 2 << 20


def _zip(name, csv, *, extra=None, compression=ZIP_DEFLATED):
    output = BytesIO()
    with ZipFile(output, "w") as archive:
        files = [(name, csv)]
        if extra is not None:
            files.append((extra, b"unexpected"))
        for filename, content in files:
            info = ZipInfo(filename, date_time=(2024, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            archive.writestr(info, content, compress_type=compression)
    return output.getvalue()


def make_day(
    day: int, revision: int = 0, *, symbol="BTCUSDT", month="2024-02"
) -> tuple[Day, bytes]:
    """Return one reproducible archive and its independent source descriptor."""
    period = f"{month}-{day:02d}"
    start = datetime.fromisoformat(period).replace(tzinfo=timezone.utc)
    next_month = (start.replace(day=1) + timedelta(days=32)).replace(day=1)
    available = next_month + timedelta(minutes=revision)
    first = int(start.timestamp()) * 1000
    stem = f"{symbol}-1m-{period}"
    rows = []
    for minute in range(1440):
        tick = first + 60_000 * minute
        price = 40_000 + 17 * day + minute % 113
        volume = 100 + 3 * revision + minute % 31
        buys = minute % 17
        base = str(buys) if minute else "-0.0"
        rows.append(
            f"{tick},{price},{price + 2},{price - 1},{price + 1},{volume},"
            f"{tick + 59_999},{price * volume},{10 + minute % 79},"
            f"{base},{price * buys},0\n"
        )
    payload = _zip(stem + ".csv", "".join(rows).encode("ascii"))
    digest = sha256(payload).hexdigest()
    item = ArchiveObject(
        market="spot",
        symbol=symbol,
        archive_granularity="daily",
        period=period,
        partition=month,
        key=f"data/spot/daily/klines/{symbol}/1m/{stem}.zip",
        etag=digest[:32],
        compressed_bytes=len(payload),
        archive_last_modified_utc=available.isoformat().replace("+00:00", "Z"),
    )
    return Day(item, digest), payload


def _repack(day, data):
    return Day(replace(day.item, compressed_bytes=len(data)), sha256(data).hexdigest())


def _counts(reader):
    report = reader.counts()
    return tuple(report[name] for name in ("checked", "decoded", "reused"))


@pytest.mark.parametrize("share", [False, True])
def test_native_days_in_input_order_and_cache_isolation(share):
    samples = [make_day(29), make_day(1)]
    days = tuple(d for d, _ in samples)
    raw = {d.sha256: data for d, data in samples}
    reads = []

    def read(digest):
        reads.append(digest)
        return raw[digest]

    native = tuple(_parse_kline_zip(data, d.item) for d, data in samples)
    expected = day_batch_sha256(native, **SCOPE)
    reader = SourceReader(read, share=share)
    result = reader.frames(days, **SCOPE)
    assert isinstance(result, tuple) and len(result) == 2
    assert all(a.equals(b) for a, b in zip(result, native, strict=True))
    assert day_batch_sha256(result, **SCOPE) == expected
    assert copysign(1, result[0].item(0, "taker_buy_base_volume")) == -1
    assert _counts(reader) == (2, 2, 0)
    result[0].replace_column(5, pl.Series("volume", [0.0] * 1440))
    again = reader.frames(days, **SCOPE)
    assert again[0].equals(native[0])
    assert day_batch_sha256(again, **SCOPE) == expected
    assert sorted(reads) == sorted(list(raw) * 2)
    assert _counts(reader) == ((4, 2, 2) if share else (4, 4, 0))


def test_revisions_and_year_boundary():
    scope = dict(month="2024-12", symbol="ETHUSDT")
    first = make_day(31, **scope)
    assert first == make_day(31, **scope)
    samples = [first, make_day(31, 59, **scope), make_day(31, 60, **scope)]
    reader = SourceReader({d.sha256: data for d, data in samples}.__getitem__)
    frames = [reader.frames((d,), **scope)[0] for d, _ in samples]
    for field in ("volume", "available_at_utc"):
        values = [f.item(0, field) for f in frames]
        assert values[0] < values[1] < values[2]
    assert frames[0].item(0, "available_at_utc").startswith("2025-01-01T")
    assert len({f.item(0, "archive_etag") for f in frames}) == 3
    assert _counts(reader) == (3, 3, 0)


@pytest.mark.parametrize(
    "change",
    [{"etag": "e" * 32}, {"archive_last_modified_utc": "2024-03-02T00:00:00Z"}],
)
def test_same_bytes_different_provenance(change):
    day, data = make_day(1)
    other = Day(replace(day.item, **change), day.sha256)
    reader = SourceReader(lambda _: data)
    original = reader.frames((day,), **SCOPE)
    revised = reader.frames((other,), **SCOPE)
    assert revised[0].equals(_parse_kline_zip(data, other.item))
    assert day_batch_sha256(original, **SCOPE) != day_batch_sha256(revised, **SCOPE)
    assert _counts(reader) == (2, 2, 0)


def test_cached_zip_is_rechecked_for_bytes_and_actual_period():
    day, data = make_day(1)
    store = {day.sha256: data}
    reader = SourceReader(store.__getitem__)
    reader.frames((day,), **SCOPE)
    store[day.sha256] = data[:-1] + bytes([data[-1] ^ 1])
    with pytest.raises((ValueError, BadZipFile)):
        reader.frames((day,), **SCOPE)
    store[day.sha256] = data
    second, _ = make_day(2)
    wrong_day = Day(replace(second.item, compressed_bytes=len(data)), day.sha256)
    with pytest.raises(ValueError):
        reader.frames((wrong_day,), **SCOPE)
    del store[day.sha256]
    with pytest.raises(KeyError):
        reader.frames((day,), **SCOPE)


@pytest.mark.parametrize(
    "change",
    [
        {"market": "um"},
        {"archive_granularity": "monthly"},
        {"period": "2024-02-30"},
        {"partition": "2024-03"},
        {"key": "data/spot/daily/klines/BTCUSDT/5m/BTCUSDT-5m-2024-02-01.zip"},
        {"etag": ""},
        {"archive_last_modified_utc": "2024-03-01T00:00:00"},
        {"archive_last_modified_utc": "2024-02-01T00:00:00Z"},
        {"compressed_bytes": True},
    ],
)
def test_reject_bad_descriptor(change):
    day, data = make_day(1)
    with pytest.raises(ValueError):
        bad = Day(replace(day.item, **change), day.sha256)
        SourceReader(lambda _: data).frames((bad,), **SCOPE)


@pytest.mark.parametrize("digest", ["invalid", "0" * 64])
def test_reject_unbound_digest(digest):
    day, data = make_day(1)
    with pytest.raises(ValueError):
        SourceReader(lambda _: data).frames((Day(day.item, digest),), **SCOPE)


def test_batch_scope_and_length():
    day, data = make_day(1)
    revised, other = make_day(1, 1)
    reader = SourceReader({day.sha256: data, revised.sha256: other}.__getitem__)
    for invalid in ((), [day], (day, revised), (day,) * 32):
        with pytest.raises(ValueError):
            reader.frames(invalid, **SCOPE)
    for scope in (dict(SCOPE, month="2024-03"), dict(SCOPE, symbol="ETHUSDT")):
        with pytest.raises(ValueError):
            reader.frames((day,), **scope)
    assert _counts(reader) == (0, 0, 0)
    with pytest.raises(ValueError):
        wrong = Day(replace(day.item, compressed_bytes=len(data) + 1), day.sha256)
        reader.frames((wrong,), **SCOPE)


@pytest.mark.parametrize(
    "case",
    [
        "stored",
        "missing-minute",
        "wrong-grid",
        "extra-csv",
        "extra-text",
        "broken",
        "raw",
        "inflated",
    ],
)
def test_zip_envelope_and_minute_grid(case):
    day, data = make_day(1)
    with ZipFile(BytesIO(data)) as archive:
        (name,) = archive.namelist()
        csv = archive.read(name)
    if case == "stored":
        stored = _zip(name, csv, compression=ZIP_STORED)
        (frame,) = SourceReader(lambda _: stored).frames(
            (_repack(day, stored),), **SCOPE
        )
        assert frame.equals(_parse_kline_zip(data, day.item))
        return
    if case == "missing-minute":
        altered = _zip(name, csv.split(b"\n", 1)[1])
    elif case == "wrong-grid":
        # Match the ZIP name to the listing but retain yesterday's minute rows.
        day, _ = make_day(2)
        altered = _zip(name.replace("-01.csv", "-02.csv"), csv)
    elif case == "extra-csv":
        altered = _zip(name, csv, extra="another.csv")
    elif case == "extra-text":
        altered = _zip(name, csv, extra="README.txt")
    elif case == "broken":
        altered = data[:-22]
    elif case == "raw":
        altered = bytes(LIMIT) + data
        assert len(altered) > LIMIT
    else:
        oversized = csv.replace(b",0\n", b"," + b"x" * 1500 + b"\n")
        altered = _zip(name, oversized)
        assert len(oversized) > LIMIT > len(altered)
    with pytest.raises((ValueError, BadZipFile)):
        bad = _repack(day, altered)
        SourceReader(lambda _: altered).frames((bad,), **SCOPE)
