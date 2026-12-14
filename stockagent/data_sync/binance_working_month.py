"""Opt-in bridge from authenticated spot days to the native working writer.

The caller holds the existing provider's exclusive lease through publication
and any separate ledger update. Inputs are bounded, approved daily frames.
Neither a row digest nor this module authenticates upstream ZIPs or authorizes
a production switch. Only the working reference selects a committed version.
"""

from collections.abc import Callable, Sequence
from hashlib import sha256
import json
from pathlib import Path
import re

import polars as pl
import pyarrow.parquet as pq

from stockagent.data import working_parquet as working
from stockagent.data.partitioned_parquet import ParquetSource, manifest_path
from stockagent.data.tw_public_incremental import table_content_sha256
from stockagent.data_sync import binance_closed_month as closed
from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash


_DAY = closed._DAY
_LAYOUT = "binance_spot_daily_v1"
_MAX_BYTES = 64 << 20


def _check(ok, message):
    if not ok:
        raise ValueError(message)


def _validated(frame, first, n, symbol):
    closed._layout(frame, (_DAY,))
    offset, rem = divmod(
        frame.item(0, "open_time") - int(first.timestamp()) * 1000, closed._MINUTE_MS
    )
    _check(not rem and 0 <= offset < n and not offset % _DAY, "not a UTC day")
    clock = closed._grid(frame, first, symbol, offset=offset)[0]
    return offset // _DAY + 1, clock


def _prepare(days, month, symbol):
    first, n = closed._period(month, symbol)
    _check(isinstance(days, (list, tuple)) and 0 < len(days) <= n // _DAY, "day count")
    updates = {}
    charge = 0
    for frame in days:
        closed._layout(frame, (_DAY,))
        charge += frame.estimated_size()
        _check(charge <= _MAX_BYTES, "batch limit")
        frame = frame.clone()
        day, clock = _validated(frame, first, n, symbol)
        _check(day not in updates, "duplicate incoming day")
        updates[day] = frame, clock
    values = [
        (day, table_content_sha256(frame.to_arrow()))
        for day, (frame, _) in sorted(updates.items())
    ]
    pin = sha256(closed._json([_LAYOUT, month, symbol, values])).hexdigest()
    return updates, pin


def day_batch_sha256(days: Sequence[pl.DataFrame], *, month: str, symbol: str) -> str:
    """Typed order-sensitive rows per day, independent of input day order."""
    return _prepare(days, month, symbol)[1]


def _wins(old, current_clock, new, new_clock):
    same_tag = old.item(0, "archive_etag") == new.item(0, "archive_etag")
    if same_tag or current_clock == new_clock:
        _check(
            all(
                closed._same_row(a, b)
                for a, b in zip(old.iter_rows(), new.iter_rows(), strict=True)
            ),
            "same time or ETag with different values",
        )
        return False
    _check(
        current_clock < new_clock
        and old.item(0, "available_at_utc") < new.item(0, "available_at_utc"),
        "older or lexically ambiguous correction",
    )
    return True


def _merge(changes, replaced):
    # The provider's native comparison only sees the affected keys. A tie
    # with unequal rows was already rejected; a stable winner must be exact.
    from downloader.download_binance_public_archive import _canonical_merge

    incoming = [changes[d] for d in sorted(changes)]
    merged = _canonical_merge(pl.concat(replaced) if replaced else None, incoming)
    for i, frame in enumerate(incoming):
        block = merged.slice(i * _DAY, _DAY)
        _check(
            table_content_sha256(block.to_arrow())
            == table_content_sha256(frame.to_arrow()),
            "canonical winner changed",
        )
    _check(merged.height == len(changes) * _DAY, "unexpected merge row count")
    return dict(zip(sorted(changes), merged.iter_slices(_DAY), strict=True))


def publish_spot_days(
    path: Path,
    days: Sequence[pl.DataFrame],
    *,
    month: str,
    symbol: str,
    expected_base_sha256: str | None,
    expected_days_sha256: str,
    before_commit: Callable[[], None],
) -> dict:
    """Update one month while the provider holds its outer writer lease.

    Pin the bytes of the *working immutable manifest*, or the original
    single Parquet file on first adoption. None means absent only. A stale
    expectation always fails. Reconcile ambiguous outcomes by authenticating
    the selected reference and retrying against that exact generation.
    The supplied guard rechecks ownership and source approval, without writes.
    It must return None on success and raise on failure.
    """
    updates, pin = _prepare(days, month, symbol)
    _check(
        type(expected_days_sha256) is str
        and pin == expected_days_sha256
        and callable(before_commit),
        "unbound update",
    )
    _check(
        expected_base_sha256 is None
        or isinstance(expected_base_sha256, str)
        and re.fullmatch("[a-f0-9]{64}", expected_base_sha256),
        "base SHA",
    )
    first, n = closed._period(month, symbol)
    _check(
        isinstance(path, Path)
        and path.is_absolute()
        and path.parts[-3:] == ("spot", symbol, month + ".parquet")
        and path.parent.resolve(strict=True) == path.parent,
        "working month path",
    )
    ref = working.reference_path(path)
    _check(
        not path.is_symlink()
        and not ref.is_symlink()
        and not manifest_path(path).exists()
        and not manifest_path(path).is_symlink(),
        "ambiguous source",
    )
    _check(before_commit() is None, "owner guard must authorize by normal return")
    meta = None
    if ref.exists():
        _check(ref.is_file() and ref.stat().st_size <= 16_384, "reference size")
        _check(
            json.loads(ref.read_bytes())["source_sha256"] == expected_base_sha256,
            "base SHA",
        )
    elif path.exists():
        meta = payload_info(path)
        _check(
            meta["size"] <= _MAX_BYTES
            and stable_payload_hash(path, meta) == expected_base_sha256,
            "legacy SHA",
        )
    previous = ParquetSource(path) if path.exists() or ref.exists() else None
    legacy = {}
    metadata = {"contract": _LAYOUT, "month": month, "symbol": symbol}
    managed = previous is not None and previous.manifest is not None
    existing = []
    if previous is None:
        _check(expected_base_sha256 is None, "missing base")
    elif managed:
        manifest = previous.manifest
        identity = manifest["source_identity"]
        existing = identity["days"]
        _check(
            previous.byte_sha256 == expected_base_sha256
            and all(identity.get(k) == v for k, v in metadata.items())
            and identity["working_layout"] == _LAYOUT
            and identity["partition_rows"] == manifest["partition_rows"] == _DAY
            and type(existing) is list
            and 0 < len(existing) == len(previous.members)
            and all(type(day) is int and 1 <= day <= n // _DAY for day in existing)
            and existing == sorted(set(existing))
            and all(item["rows"] == _DAY for item in manifest["members"]),
            "unbound working generation",
        )
        ref_data = json.loads(ref.read_bytes())
        _check(
            ref_data["rows"] == previous.rows
            and ref_data["source_identity"] == identity,
            "reference differs from selected generation",
        )
    else:
        _check(
            0 < previous.rows <= n
            and not previous.rows % _DAY
            and meta == previous.before,
            "unbound legacy month",
        )
        frame = pl.from_arrow(previous.read(use_threads=False), rechunk=False)
        for part in frame.iter_slices(_DAY):
            day, _ = _validated(part, first, n, symbol)
            _check(not existing or existing[-1] < day, "legacy day order")
            existing.append(day)
            legacy[day] = part

    def guard():
        _check(before_commit() is None, "owner guard must authorize by normal return")
        if previous is not None:
            previous.verify()
        else:
            _check(
                not any(
                    x.exists() or x.is_symlink()
                    for x in (path, ref, manifest_path(path))
                ),
                "source appeared",
            )

    def read_day(day):
        if not managed:
            return legacy[day]
        member = previous.members[existing.index(day)]
        with pq.ParquetFile(member) as source:
            return pl.from_arrow(source.read(use_threads=False), rechunk=False)

    changes = {}
    replaced = []
    for day, (frame, clock) in sorted(updates.items()):
        if day in existing:
            old = read_day(day)
            old_day, old_clock = _validated(old, first, n, symbol)
            _check(old_day == day, "member day")
            if not _wins(old, old_clock, frame, clock):
                continue
            replaced.append(old)
        changes[day] = frame

    final = sorted(set(existing) | changes.keys())
    result = {
        "days": len(final),
        "missing_days": n // _DAY - len(final),
        "changed_days": len(changes),
        "days_sha256": pin,
        "base_sha256": expected_base_sha256,
    }
    if not changes and managed:
        guard()
        return dict(
            result,
            source_sha256=previous.byte_sha256,
            source_path=str(previous.path),
            written_partitions=0,
            reused_partitions=len(final),
            written_payload_bytes=0,
            manifest_changed=False,
            prefix_days=0,
        )
    if changes:
        changes = _merge(changes, replaced)

    # A retry may find the inner head already advanced, while the previous
    # public reference remains authoritative. In that case supply the full
    # stream from the pinned generation, never borrow the other prefix.
    prefix = 0
    if managed:
        head = previous.path.parent.with_suffix("")
        if (
            head.is_file()
            and not head.is_symlink()
            and head.stat().st_size == previous.before["size"]
            and sha256(head.read_bytes()).hexdigest() == expected_base_sha256
        ):
            prefix = final.index(min(changes))

    def batches():
        for day in final[prefix:]:
            frame = changes[day] if day in changes else read_day(day)
            yield frame.to_arrow()

    guard()
    to_write = {**legacy, **changes}
    growth = (
        3 * sum(frame.estimated_size() for frame in to_write.values()) + 64 * 1024**2
    )
    saved = working.store_stream(
        path,
        batches(),
        next(iter(updates.values()))[0].to_arrow().schema,
        rows=len(final) * _DAY,
        partition_rows=_DAY,
        layout_tag=_LAYOUT,
        maximum_growth_bytes=growth,
        source_identity=dict(
            metadata, days=final, base_sha256=expected_base_sha256, days_sha256=pin
        ),
        before_commit=guard,
        unchanged_prefix_members=prefix,
        prefix_manifest_sha256=previous.manifest["manifest_sha256"] if prefix else None,
    )
    return dict(
        result,
        prefix_days=prefix,
        **{
            k: saved[k]
            for k in (
                "source_sha256",
                "source_path",
                "written_partitions",
                "reused_partitions",
                "written_payload_bytes",
                "manifest_changed",
            )
        },
    )
