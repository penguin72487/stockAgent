"""Read approved, caller-retained Binance spot ZIPs for a single operation.

An archive digest binds exact bytes, not vendor authenticity. Reuse is local
to the reader and covers only a decoded day with identical source metadata.
Every occurrence must still be supplied and its complete ZIP hashed again.
"""

from collections import OrderedDict
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from io import BytesIO
from pathlib import PurePosixPath
from typing import TYPE_CHECKING
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile

from stockagent.data_sync import binance_closed_month as closed
from stockagent.data_sync import binance_working_month as managed
from stockagent.data_sync.binance_restored_months import exact, require

if TYPE_CHECKING:
    from downloader.download_binance_public_archive import ArchiveObject

_DAY_LIMIT = 2 << 20


@dataclass(frozen=True, slots=True)
class Day:
    """An independently approved listing and SHA-256 of its original ZIP."""

    item: "ArchiveObject"
    sha256: str

    def __post_init__(self):
        from downloader.download_binance_public_archive import ArchiveObject

        exact(self.sha256)
        a = self.item
        require(type(a) is ArchiveObject, "archive object")
        require(
            all(
                type(v) is str
                for v in (
                    a.market,
                    a.symbol,
                    a.archive_granularity,
                    a.period,
                    a.partition,
                    a.key,
                    a.etag,
                    a.archive_last_modified_utc,
                )
            ),
            "archive strings",
        )
        require(
            type(a.compressed_bytes) is int and 0 < a.compressed_bytes <= _DAY_LIMIT,
            "archive length",
        )
        first, _ = closed._period(a.partition, a.symbol)
        at = date.fromisoformat(a.period)
        require(
            at.isoformat() == a.period and a.period[:7] == a.partition, "archive date"
        )
        # Same complete day, key, ETag and clock rules as the native month reader.
        closed._clock(
            dict(
                market=a.market,
                symbol=a.symbol,
                interval="1m",
                archive_granularity=a.archive_granularity,
                archive_key=a.key,
                archive_etag=a.etag,
                available_at_utc=a.archive_last_modified_utc,
                source_priority=a.source_priority,
                source_exact_duplicate_rows_removed=0,
                source_timestamp_unit="milliseconds",
            ),
            first,
            at.day,
            a.symbol,
        )


def check_batch(days, *, month, symbol):
    """Refuse a bad scope or a duplicate UTC day before asking for any bytes."""
    first, rows = closed._period(month, symbol)
    require(
        type(days) is tuple and 1 <= len(days) <= rows // closed._DAY, "archive count"
    )
    require(
        all(
            type(d) is Day and (d.item.symbol, d.item.partition) == (symbol, month)
            for d in days
        ),
        "archive scope",
    )
    require(len({d.item.period for d in days}) == len(days), "duplicate archive day")
    require(
        sum(d.item.compressed_bytes for d in days) <= managed._MAX_BYTES,
        "archive budget",
    )
    return first, rows


def _decode(day, raw, first, rows):
    from downloader.download_binance_public_archive import _parse_kline_zip

    with ZipFile(BytesIO(raw)) as archive:
        members = archive.infolist()
        require(len(members) == 1, "expected one daily file")
        entry = members[0]
        require(
            entry.orig_filename == PurePosixPath(day.item.key).with_suffix(".csv").name
            and entry.compress_type in (ZIP_DEFLATED, ZIP_STORED)
            and not entry.flag_bits & 1
            and 0 < entry.file_size <= _DAY_LIMIT,
            "daily file metadata",
        )
    frame = _parse_kline_zip(raw, day.item)
    index, _ = managed._validated(frame, first, rows, day.item.symbol)
    require(index == int(day.item.period[-2:]), "archive grid")
    return frame


class SourceReader:
    """Hold at most 31 validated days within a 64 MiB logical frame budget.

    The owner supplies read_zip(sha256) -> bytes under its existing locks.
    The input batch, buffers used by the native parser and runtime memory
    are additional. No global cache or persistent copy is created.
    """

    def __init__(self, read_zip, *, share=True):
        require(callable(read_zip) and type(share) is bool, "source reader")
        self._read = read_zip
        self._share = share
        self._held = OrderedDict()
        self._size = 0
        self._peak = 0
        self._checked = self._decoded = self._bytes = self._reused = 0

    def counts(self):
        return dict(
            checked=self._checked,
            decoded=self._decoded,
            reused=self._reused,
            zip_bytes=self._bytes,
            retained_bytes=self._size,
            peak_retained_bytes=self._peak,
            retained_days=len(self._held),
        )

    def _one(self, day, first, rows):
        raw = self._read(day.sha256)
        require(
            type(raw) is bytes
            and len(raw) == day.item.compressed_bytes
            and sha256(raw).hexdigest() == day.sha256,
            "ZIP digest or length",
        )
        self._checked += 1
        self._bytes += len(raw)
        if day in self._held:
            self._held.move_to_end(day)
            self._reused += 1
            return self._held[day][0].clone()
        frame = _decode(day, raw, first, rows)
        self._decoded += 1
        if self._share:
            size = frame.estimated_size()
            require(size <= managed._MAX_BYTES, "decoded day budget")
            while len(self._held) >= 31 or self._size + size > managed._MAX_BYTES:
                _, (_, old) = self._held.popitem(last=False)
                self._size -= old
            self._held[day] = frame.clone(), size
            self._size += size
            self._peak = max(self._peak, self._size)
        return frame

    def frames(self, days, *, month, symbol):
        first, rows = check_batch(days, month=month, symbol=symbol)
        charge = 0
        batch = []
        for day in days:
            frame = self._one(day, first, rows)
            charge += frame.estimated_size()
            require(charge <= managed._MAX_BYTES, "decoded batch budget")
            batch.append(frame)
        return tuple(batch)
