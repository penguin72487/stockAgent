from __future__ import annotations

"""Logical Parquet reads for an immutable OHLCV base plus a small hot tail.

Parquet files are immutable.  Rewriting a multi-year, one-minute file to append
one closed candle makes incremental work proportional to all historical rows.
The collectors therefore keep the historical file unchanged during tail-only
refreshes and publish recent rows below ``_hot_tail``.  Readers use this module
to expose the two physical files as one timestamp-deduplicated logical table.
Periodic non-tail reconciliation compacts the tail back into the base.
"""

from datetime import datetime, timezone
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from threading import Lock
from typing import Callable, Iterable, Sequence

import polars as pl
try:
    from downloader.source_parquet_io import scan_parquet as scan_source_parquet
except ModuleNotFoundError:  # direct downloader CLI
    from source_parquet_io import scan_parquet as scan_source_parquet
from stockagent.data.working_parquet import path_exists, source_is_file
import pyarrow as pa
from stockagent.data import parquet_io as pq
from stockagent.data.partitioned_parquet import resolve_source, ParquetSource, payload_info
from stockagent.data.working_parquet import (
    MINUTE_TAIL_LAYOUT, MINUTE_TAIL_PARTITION_ROWS, logical_path, reference_path, store_table,
)


HOT_TAIL_DIRNAME = "_hot_tail"


class CandleBaseProofs:
    """Same-mount witnesses for already hashed, sealed historical CEX bases.

    The existing collector owns this auxiliary file under its dataset lock.
    It qualifies routine tail planning. Recovery and normal Parquet readers
    have no access to this witness and continue to hash their source members.
    """

    POLICY = 'minute-candle-base-member-sha-v1'
    MAX_BYTES = 4 * 1024**2

    def __init__(self, root: Path):
        self.root = root.resolve(strict=True)
        self.path = self.root / '.minute-base-proofs-v1.json'
        self.binding = self._binding()
        self.previous = self._load() if self.binding is not None else {}
        self.records = {}
        self._pinned_references = {}
        self.hits = 0
        self.misses = 0
        self.lock = Lock()

    @staticmethod
    def _digest(value):
        body = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
        return hashlib.sha256(body).hexdigest()

    def _binding(self):
        try:
            root = self.root.stat()
            boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
            scope = str(self.root)
            mounts = []
            for line in Path('/proc/self/mountinfo').read_text().splitlines():
                left, right = line.split(' - ', 1)
                mount = re.sub(r'\\([0-7]{3})', lambda m: chr(int(m[1], 8)), left.split()[4])
                if scope == mount or scope.startswith(mount.rstrip('/') + '/'):
                    mounts.append((len(mount), left.split()[:5], right.split()[0]))
            if not mounts:
                return None
            _, mount, filesystem = max(mounts)
            if filesystem not in {'ext4', 'xfs', 'btrfs', 'tmpfs'}:
                return None
            return [self.POLICY, boot, scope, root.st_dev, root.st_ino, mount, filesystem]
        except (OSError, ValueError, IndexError):
            return None

    def _load(self):
        try:
            descriptor = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
            with os.fdopen(descriptor, 'rb') as stream:
                info = os.fstat(stream.fileno())
                if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                        or info.st_mode & 0o077 or info.st_size > self.MAX_BYTES):
                    return {}
                document = json.loads(stream.read(self.MAX_BYTES + 1))
            body = document['body']
            records = body['records']
            if (document['sha256'] == self._digest(body) and body['binding'] == self.binding
                    and isinstance(records, dict)
                    and all(isinstance(v, str) and re.fullmatch(r'[a-f0-9]{64}', v) for v in records.values())):
                return records
        except (OSError, ValueError, KeyError, TypeError):
            pass
        return {}

    def pin_reference(self, path: Path, generation: Path) -> None:
        """Capture the collector's reference identity under its original lock."""
        ref = reference_path(path)
        self._pinned_references[generation] = (ref, payload_info(ref), path.name)

    def _signature(self, source):
        pinned = self._pinned_references.get(source.path)
        ref_path, reference = pinned[:2] if pinned else source._working_reference
        if (self.binding is None or reference is None or not source.path.is_relative_to(self.root)
                or source.path.name != 'generation_' + source.manifest['manifest_sha256'] + '.json'
                or source.before['device'] != self.binding[3]
                or any(info['device'] != self.binding[3] for info in source.signatures)):
            return None
        return self._digest([str(source.path), source.byte_sha256, source.before,
                             str(ref_path), reference, source.signatures])

    def matches(self, source):
        signature = self._signature(source)
        pinned = self._pinned_references.get(source.path)
        name = pinned[2] if pinned else source.requested_path.name
        with self.lock:
            valid = signature is not None and self.records.get(name, self.previous.get(name)) == signature
            self.hits += int(valid)
            self.misses += int(not valid)
        return valid

    def record(self, source):
        if source.path in self._pinned_references:
            return  # Projections borrow but never modify the collector's proof.
        signature = self._signature(source)
        if signature is not None:
            with self.lock:
                self.records[source.requested_path.name] = signature

    def save(self):
        if not self.records or self._binding() != self.binding:
            return
        from downloader.artifact_io import atomic_write_bytes

        body = {'binding': self.binding, 'records': {**self.previous, **self.records}}
        document = {'body': body, 'sha256': self._digest(body)}
        encoded = json.dumps(document, sort_keys=True, separators=(',', ':')).encode() + b'\n'
        if len(encoded) <= self.MAX_BYTES:
            try:
                atomic_write_bytes(self.path, encoded, mode=0o600, durable=True)
            except OSError as error:
                print(f'[minute-base-proof] receipt write failed: {type(error).__name__}', flush=True)

    def finish(self):
        self.save()
        print(f'[minute-base-proof] inherited={self.hits} revalidated={self.misses}', flush=True)


class CandleBaseCoverage:
    """Keep the verified historical base for one symbol's tail update."""

    def __init__(self, path: Path, loader, *, proofs, **options):
        self.load = partial(loader, path, **options)
        self.proofs = proofs
        self.snapshot = None
        self.summary = None

    def read(self):
        if self.snapshot is not None:
            try:
                self.snapshot.verify()
            except (OSError, ValueError):
                self.snapshot = None
                self.summary = None
            else:
                return self.summary

        def open_file(path, **kwargs):
            # Keep the logical name, including its working reference, in
            # the snapshot so a generation change invalidates this result.
            self.snapshot = ParquetSource(path, _member_witness=self.proofs)
            return self.snapshot

        summary = self.load(open_file=open_file)
        if summary.error is not None or self.snapshot is None or self.snapshot.manifest is None:
            self.snapshot = None
            return summary
        try:
            self.snapshot.verify()
        except (OSError, ValueError):
            self.snapshot = None
            return self.load()
        self.summary = summary
        return summary


def hot_tail_write_options(path):
    """Preserve sealed generations while limiting the mutable one-minute suffix."""
    directory = logical_path(path).parent
    if directory.name != HOT_TAIL_DIRNAME:
        return {}
    if directory.parent.name == '1m':
        return {'partition_rows':MINUTE_TAIL_PARTITION_ROWS, 'layout_tag':MINUTE_TAIL_LAYOUT}
    return {'partition_rows':8192, 'layout_tag':'minute_hot_tail_v1'}


def canonical_date_frame(
    frame: pl.DataFrame, *, expected_timestamps: pl.Expr | None = None,
) -> pl.DataFrame | None:
    """Reuse already-normalized writer dates, or decline to the caller's rules.

    Validate every value, not just the first/last date or a sortedness marker.
    The exact ASCII grammar excludes leap seconds and variable-width fields
    whose parse/format round trip can change text. Explicit parsing still
    rejects impossible calendar dates. Other dtypes, nulls, timezones and
    subsecond values retain the collector's established normalization path.
    Strict ascending order is checked from the values, not metadata. Duplicate
    or unordered dates retain the original sort's row-priority semantics.
    An optional independently derived timestamp must agree wherever non-null;
    this retains Binance's redundant close-time repair priority. Evaluate the
    complete proof in one query instead of scheduling each reduction separately.
    This neither deduplicates rows nor changes any value column.
    """
    if frame.is_empty() or frame.schema.get("date") != pl.String:
        return None
    dates = pl.col("date")
    parsed = dates.str.to_datetime(
        format="%Y-%m-%d %H:%M:%S", time_unit="us", strict=False, exact=True,
    )
    valid = (
        dates.is_not_null().all()
        & dates.str.contains(
            r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-5][0-9]:[0-5][0-9]$"
        ).all()
        & parsed.is_not_null().all()
    )
    if frame.height > 1:
        # Compare actual adjacent values, regardless of a sortedness flag.
        valid &= (dates.slice(1) > dates.slice(0, frame.height - 1)).all()
    if expected_timestamps is not None:
        valid &= (expected_timestamps.is_null() | (parsed == expected_timestamps)).all()
    if not bool(frame.select(valid.fill_null(False)).item()):
        return None
    return frame


def tail_newer_summary(
    frame: pl.DataFrame,
    *,
    base_latest_ms: int,
    normalize: Callable[[pl.DataFrame], pl.DataFrame],
) -> tuple[int, datetime | None]:
    """Count/min actual tail dates without a canonical string round trip.

    Only non-null, exact second-resolution writer strings take the native
    path. Everything else retains the caller's complete legacy normalization
    (including its invalid-date handling and exceptions). This computes the
    same overlap facts, not a footer-only or inferred-contiguity certificate.
    No input frame, source file, timestamp or provider policy is modified.
    """
    dates = None
    if not frame.is_empty() and frame.schema.get("date") == pl.String:
        values = frame.get_column("date")
        if values.null_count() == 0 and bool((values.str.len_bytes() == 19).all()):
            try:
                parsed = values.str.to_datetime(
                    format="%Y-%m-%d %H:%M:%S", time_unit="us",
                    strict=False, exact=True,
                )
            except pl.exceptions.PolarsError:
                parsed = None
            if parsed is not None and parsed.null_count() == 0:
                dates = parsed
    if dates is None:
        # Keep the same post-normalization parse as all three CEX callers.
        dates = normalize(frame).select(
            pl.col("date").str.to_datetime(strict=False).alias("__ts")
        ).get_column("__ts")
    cutoff = datetime.fromtimestamp(base_latest_ms / 1000, tz=timezone.utc).replace(tzinfo=None)
    newer = dates.filter(dates > cutoff)
    return len(newer), newer.min() if len(newer) else None


def hot_tail_path(base_path: Path) -> Path:
    base_path = logical_path(base_path)
    return base_path.parent / HOT_TAIL_DIRNAME / base_path.name


def logical_parts(base_path: Path) -> tuple[Path, ...]:
    base_path = logical_path(base_path)
    tail_path = hot_tail_path(base_path)
    return tuple(resolve_source(path) for path in (base_path, tail_path) if source_is_file(path))


def logical_mtime_ns(base_path: Path) -> int:
    parts = logical_parts(base_path)
    return max((path.stat().st_mtime_ns for path in parts), default=0)


def remove_hot_tail(base_path: Path) -> None:
    tail_path = hot_tail_path(base_path)
    if source_is_file(tail_path):
        with ParquetSource(resolve_source(tail_path)) as snapshot:
            empty = pa.Table.from_batches([],schema=snapshot.schema)
        store_table(tail_path,empty,source_identity={
            'contract':'ohlcv_tail_compacted_into_base_v1','logical_name':tail_path.name})


def _native_tail_schema_supported(schema: pa.Schema) -> bool:
    """Keep Arrow's established decoding for nested, dictionary/extension types."""
    return all(
        pa.types.is_integer(field.type)
        or pa.types.is_float32(field.type)
        or pa.types.is_float64(field.type)
        or pa.types.is_boolean(field.type)
        or pa.types.is_string(field.type)
        or pa.types.is_large_string(field.type)
        or pa.types.is_timestamp(field.type)
        or pa.types.is_date32(field.type)
        or pa.types.is_date64(field.type)
        or pa.types.is_null(field.type)
        for field in schema
    )


def _read_tail_row_groups(
    path: Path, rows: int, *, columns: Sequence[str] | None = None,
):
    before = path.stat()
    parquet = pq.ParquetFile(path, memory_map=True)
    metadata = parquet.metadata
    if metadata is None or int(metadata.num_row_groups) <= 0:
        return pq.read_table(path, columns=columns, memory_map=True)

    wanted = max(1, int(rows))
    row_groups: list[int] = []
    row_count = 0
    for group_idx in range(int(metadata.num_row_groups) - 1, -1, -1):
        row_groups.append(group_idx)
        row_count += int(metadata.row_group(group_idx).num_rows)
        if row_count >= wanted:
            break
    # Decode only requested rows/pages instead of a potentially million-row
    # final group. Small reads retain Arrow to avoid another engine's startup.
    schema = parquet.schema_arrow
    selected_schema = (schema if columns is None else
                       pa.schema([schema.field(name) for name in columns]))
    if row_count > max(8192, wanted) and _native_tail_schema_supported(selected_schema):
        query = scan_source_parquet(path, glob=False)
        if columns is not None:
            query = query.select(list(columns))
        frame = query.tail(wanted).collect()
        after = path.stat()
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns
        ):
            raise OSError(f"Parquet generation changed during bounded read: {path}")
        expected_schema = pl.from_arrow(pa.Table.from_batches([], schema=selected_schema)).schema
        if frame.schema != expected_schema:
            # An unfamiliar scalar mapping is not permission to change dtype.
            table = parquet.read_row_groups(sorted(row_groups), columns=columns)
        else:
            return frame.to_arrow()
    else:
        table = parquet.read_row_groups(sorted(row_groups), columns=columns)
    if int(table.num_rows) <= wanted:
        return table
    return table.slice(int(table.num_rows) - wanted, wanted)


def _read_part(
    path: Path,
    *,
    columns: Sequence[str] | None,
    filters: Iterable[tuple[str, str, object]] | None,
    base_tail_rows: int | None,
    snapshot: ParquetSource | None = None,
) -> pl.DataFrame:
    schema_names = set((snapshot.schema if snapshot is not None else pq.read_schema(path)).names)
    selected = None
    if columns is not None:
        selected = [name for name in columns if name in schema_names]
        if not selected:
            return pl.DataFrame({name: [] for name in columns})

    if snapshot is not None:
        if filters is not None and len(filters) == 1:
            column, operator, value = filters[0]
            if operator != ">=":
                raise ValueError("pinned OHLCV date filter must be a lower bound")
            query = snapshot.scan().filter(pl.col(column) >= value)
            frame = (query.select(selected) if selected is not None else query).collect()
            snapshot.verify()
            table = frame.to_arrow()
        else:
            table = snapshot.table(columns=selected, filters=filters, tail_rows=base_tail_rows)
    elif base_tail_rows is not None:
        table = _read_tail_row_groups(path, base_tail_rows, columns=selected)
    else:
        table = pq.read_table(
            path,
            columns=selected,
            filters=list(filters) if filters is not None else None,
            memory_map=True,
        )
    frame = pl.from_arrow(table)
    if columns is not None:
        missing = [name for name in columns if name not in frame.columns]
        if missing:
            frame = frame.with_columns(
                [pl.lit(None).alias(name) for name in missing]
            )
        frame = frame.select(list(columns))
    return frame


def _timestamp_expr(frame: pl.DataFrame) -> pl.Expr:
    dtype = frame.schema.get("date")
    if dtype == pl.String:
        return pl.col("date").str.to_datetime(strict=False, time_zone="UTC")
    return pl.col("date").cast(pl.Datetime("us", "UTC"), strict=False)


def read_logical_parquet(
    base_path: Path,
    *,
    columns: Sequence[str] | None = None,
    filters: Iterable[tuple[str, str, object]] | None = None,
    tail_rows: int | None = None,
    pinned_parts: tuple[ParquetSource, ...] | None = None,
) -> pl.DataFrame:
    """Read base and hot-tail Parquet as one last-non-null-wins table.

    ``tail_rows`` bounds the base read to its final row groups and then bounds
    the merged result.  It is intended for live-panel reads; full research
    reads leave it unset.
    """

    from stockagent.data.partitioned_parquet import is_partition_manifest, read_table, resolve_source
    if pinned_parts is None:
        resolved = resolve_source(base_path)
        if is_partition_manifest(resolved) and not reference_path(logical_path(base_path)).is_file():
            logical_base = logical_path(resolved)
            if path_exists(hot_tail_path(logical_base)):
                raise ValueError("partitioned BASE cannot also carry an OHLCV hot tail")
            return pl.from_arrow(read_table(resolved, columns=columns, filters=filters, tail_rows=tail_rows))
        parts = logical_parts(base_path)
    else:
        parts = tuple(snapshot.path for snapshot in pinned_parts)
    if not parts:
        raise FileNotFoundError(base_path)

    if len(parts) == 1:
        frame = _read_part(
            parts[0],
            columns=columns,
            filters=filters,
            base_tail_rows=tail_rows,
            snapshot=pinned_parts[0] if pinned_parts else None,
        )
        if tail_rows is not None and frame.height > int(tail_rows):
            frame = frame.tail(int(tail_rows))
        return frame

    frames: list[pl.DataFrame] = []
    for priority, path in enumerate(parts):
        frame = _read_part(
            path,
            columns=columns,
            filters=filters,
            base_tail_rows=(tail_rows if priority == 0 else None),
            snapshot=pinned_parts[priority] if pinned_parts else None,
        )
        if frame.is_empty():
            continue
        frames.append(frame.with_columns(pl.lit(priority).alias("__part_priority")))
    if not frames:
        return pl.DataFrame({name: [] for name in (columns or ())})

    combined = pl.concat(frames, how="diagonal_relaxed")
    if "date" not in combined.columns:
        return combined.drop("__part_priority")
    combined = combined.with_columns(_timestamp_expr(combined).alias("__merge_ts"))
    if combined.select(pl.col("__merge_ts").is_null().any()).item():
        raise ValueError(f"logical parquet contains invalid timestamps: {base_path}")

    value_columns = [
        name
        for name in combined.columns
        if name not in {"date", "__merge_ts", "__part_priority"}
    ]
    merged = (
        combined.sort(["__merge_ts", "__part_priority"])
        .group_by("__merge_ts", maintain_order=True)
        .agg(
            pl.col("date").last().alias("date"),
            *[
                pl.col(name).drop_nulls().last().alias(name)
                for name in value_columns
            ],
        )
        .sort("__merge_ts")
        .drop("__merge_ts")
    )
    if columns is not None:
        merged = merged.select(list(columns))
    if tail_rows is not None and merged.height > int(tail_rows):
        merged = merged.tail(int(tail_rows))
    return merged

def validated_candle_timestamps(
    frame: pl.DataFrame, *, earliest_ms: int | None, latest_ms: int | None,
    interval_ms: int,
) -> pl.Series | None:
    """Verify actual grid-aligned dates against the planning bounds."""
    if interval_ms <= 0 or frame.is_empty() or "date" not in frame.columns:
        return None
    try:
        values = frame.get_column("date")
        dates = (
            values.str.to_datetime(strict=False, time_zone="UTC", time_unit="ns")
            if values.dtype == pl.String
            else values.cast(pl.Datetime("ns", "UTC"), strict=False)
        )
    except (pl.exceptions.PolarsError, TypeError, ValueError):
        return None
    if dates.null_count() or len(dates) != frame.height:
        return None
    timestamps = dates.dt.epoch("ns").sort()
    interval_ns = interval_ms * 1_000_000
    if (
        timestamps[0] // 1_000_000 != earliest_ms
        or timestamps[-1] // 1_000_000 != latest_ms
        or not bool((timestamps % interval_ns == 0).all())
    ):
        return None
    return timestamps


def has_contiguous_timestamps(
    frame: pl.DataFrame, *, earliest_ms: int | None, latest_ms: int | None,
    interval_ms: int,
) -> bool:
    """Retain the strict contiguous-middle contract used by Bybit."""
    timestamps = validated_candle_timestamps(
        frame, earliest_ms=earliest_ms, latest_ms=latest_ms, interval_ms=interval_ms,
    )
    return timestamps is not None and bool(
        (timestamps.diff().drop_nulls() == interval_ms * 1_000_000).all()
    )


def plan_candle_reconcile_windows(
    frame: pl.DataFrame, *, earliest_ms: int | None, latest_ms: int | None,
    start_ms: int, end_ms: int, interval_ms: int,
) -> list[tuple[int, int]] | None:
    """Inclusive head, internal-gap and revision-tail windows; None means rebuild.

    An absent minute is a request, never an invented observation. Adjacent valid
    rows bound each internal request so existing values and provider revisions
    can be merged using the caller's canonical non-null precedence.
    """
    timestamps = validated_candle_timestamps(
        frame, earliest_ms=earliest_ms, latest_ms=latest_ms, interval_ms=interval_ms,
    )
    if timestamps is None:
        return None
    lower = ((start_ms + interval_ms - 1) // interval_ms) * interval_ms
    upper = (end_ms // interval_ms) * interval_ms
    if lower > upper:
        return []
    deltas = timestamps.diff().drop_nulls()
    if not bool((deltas > 0).all()):
        return None
    first = int(timestamps[0] // 1_000_000)
    last = int(timestamps[-1] // 1_000_000)
    windows: list[tuple[int, int]] = []
    if lower < first:
        windows.append((lower, min(first, upper)))
    if len(timestamps) > 1:
        gap_mask = deltas > interval_ms * 1_000_000
        preceding = timestamps.head(-1).filter(gap_mask).to_list()
        following = timestamps.slice(1).filter(gap_mask).to_list()
        for left, right in zip(preceding, following, strict=True):
            lo = max(lower, left // 1_000_000)
            hi = min(upper, right // 1_000_000)
            if lo <= hi:
                windows.append((lo, hi))
    # Valid dates do not imply valid prices. Re-fetch only the exact offending
    # observations; signed financial features outside OHLCV are not examined.
    if all(name in frame.columns for name in ("open", "max", "min", "close", "Trading_Volume")):
        bad_dates = frame.filter(invalid_candle_values()).select(
            _timestamp_expr(frame).dt.epoch("ms").alias("ms"))
        windows.extend((value, value) for value in bad_dates["ms"].to_list()
                       if value is not None and lower <= value <= upper)
    tail_start = max(lower, last - interval_ms)
    if tail_start <= upper:
        windows.append((tail_start, upper))
    merged: list[tuple[int, int]] = []
    for lo, hi in sorted(windows):
        if merged and lo <= merged[-1][1] + interval_ms:
            merged[-1] = (merged[-1][0], max(hi, merged[-1][1]))
        else:
            merged.append((lo, hi))
    return merged


def invalid_candle_values() -> pl.Expr:
    """Exchange OHLCV only: finite positive prices, coherent bounds/quantity.

    This must not be applied to financial statements, interest rates, spreads,
    or normal broker no-trade placeholder rows.
    """
    prices = ("open", "max", "min", "close")
    invalid = pl.any_horizontal(*(
        (~pl.col(name).cast(pl.Float64, strict=False).is_finite()
         | (pl.col(name).cast(pl.Float64, strict=False) <= 0)).fill_null(True)
        for name in prices))
    invalid |= (pl.col("max") < pl.max_horizontal("open", "min", "close")) | (
        pl.col("min") > pl.min_horizontal("open", "max", "close"))
    # All canonical exchange candle writers supply Trading_Volume.
    quantity = pl.col("Trading_Volume").cast(pl.Float64, strict=False)
    return invalid | (~quantity.is_finite() | (quantity < 0)).fill_null(True)
