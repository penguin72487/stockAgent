from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
import json
from dataclasses import asdict
from datetime import date, datetime, timedelta, timezone
import math
import multiprocessing as mp
import os
from pathlib import Path
from queue import Empty
import re
import sys
import threading
import time
from typing import Any, Callable

import polars as pl
try:
    from downloader.source_parquet_io import read_parquet as read_source_parquet
except ModuleNotFoundError:  # direct downloader CLI
    from source_parquet_io import read_parquet as read_source_parquet
from stockagent.data.working_parquet import path_exists, source_is_file

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

try:
    from downloader.common import SharedRateLimiter
except ModuleNotFoundError:  # direct script execution
    from common import SharedRateLimiter
from stockagent.live.shioaji_traffic_ledger import shioaji_query
from stockagent.live.shioaji_schedule import (
    HISTORICAL_MAX_TRAFFIC_FRACTION,
    TAIPEI,
    admit_historical_traffic,
    validate_historical_traffic_fraction,
)

from downloader.download_shioaji_tw_kbars import (  # noqa: E402
    MAX_KBAR_QUERY_DAYS,
    SHIOAJI_STOCK_HISTORY_START,
    SOURCE_NAME,
    SymbolResult,
    TrafficBudgetReached,
    TrafficUsageUnavailable,
    UniverseRow,
    _admit_traffic_budget,
    VOLUME_NOTIONAL_TOLERANCE,
    _atomic_write_json,
    _check_traffic_budget,
    _load_universe,
    _payload_dict,
    _positive_volume_dates,
    _read_json,
    _sha256,
    _taiwan_market_hours_now,
    iter_date_chunks,
    normalize_kbars,
)
from downloader.stock_volume_units import with_stock_share_volume
from downloader.parquet_integrity import signature


STORAGE_FREQUENCY = "minute"
RECEIPT_SCHEMA_VERSION = 1
MANIFEST_SCHEMA_VERSION = 1
DEFAULT_CHUNK_DAYS = 29
MINUTE_SESSION_START = 9 * 60 + 1
MINUTE_SESSION_END = 13 * 60 + 30
SHIOAJI_QUOTE_LIMIT_REQUESTS = 50
SHIOAJI_QUOTE_LIMIT_WINDOW_SECONDS = 10.0
SHIOAJI_MAX_CONNECTIONS = 5
DEFAULT_WORKERS = SHIOAJI_MAX_CONNECTIONS
DEFAULT_REQUESTS_PER_SECOND = (
    SHIOAJI_QUOTE_LIMIT_REQUESTS / SHIOAJI_QUOTE_LIMIT_WINDOW_SECONDS
)


class MarketHoursReached(RuntimeError):
    """Pause a long historical run before it competes with live quote capture."""


class DownloadStopRequested(RuntimeError):
    """Another parallel worker reached a global stop condition."""


class SharedRequestRateLimiter:
    """Process-shared paced limiter with a strict sliding-window ceiling.

    The documented Shioaji quote-query guard is account-wide, so every worker,
    retry, and single-day fallback must acquire from this one limiter. Pacing
    avoids a 50-request burst while the ring buffer also guarantees that no
    sliding ten-second window contains more than 50 request starts.
    """

    def __init__(
        self,
        context: Any,
        *,
        requests_per_second: float,
        max_requests: int = SHIOAJI_QUOTE_LIMIT_REQUESTS,
        window_seconds: float = SHIOAJI_QUOTE_LIMIT_WINDOW_SECONDS,
    ) -> None:
        rate = float(requests_per_second)
        maximum = int(max_requests)
        window = float(window_seconds)
        if rate <= 0.0:
            raise ValueError("requests_per_second must be positive")
        if maximum <= 0 or window <= 0.0:
            raise ValueError("rate-limit window must be positive")
        if rate > maximum / window + 1e-12:
            raise ValueError(
                "requests_per_second exceeds the sliding-window ceiling: "
                f"rate={rate} ceiling={maximum / window}"
            )
        self.requests_per_second = rate
        self.max_requests = maximum
        self.window_seconds = window
        self._interval_seconds = 1.0 / rate
        self._lock = context.Lock()
        self._timestamps = context.Array("d", maximum, lock=False)
        self._head = context.Value("i", 0, lock=False)
        self._count = context.Value("i", 0, lock=False)
        self._next_start = context.Value("d", 0.0, lock=False)
        self._total = context.Value("q", 0, lock=False)
        self._first_start = context.Value("d", 0.0, lock=False)
        self._last_start = context.Value("d", 0.0, lock=False)

    def _prune_locked(self, now: float) -> None:
        while self._count.value > 0:
            oldest = self._timestamps[self._head.value]
            if now - oldest < self.window_seconds:
                break
            self._head.value = (self._head.value + 1) % self.max_requests
            self._count.value -= 1

    def acquire(self, stop_event: Any | None = None) -> float:
        with self._lock:
            if stop_event is not None and stop_event.is_set():
                raise DownloadStopRequested("parallel stop requested")
            now = time.monotonic()
            self._prune_locked(now)
            target = max(now, self._next_start.value)
            if self._count.value >= self.max_requests:
                oldest = self._timestamps[self._head.value]
                target = max(target, oldest + self.window_seconds)
            delay = max(0.0, target - now)
            if delay > 0.0:
                if stop_event is not None:
                    if stop_event.wait(delay):
                        raise DownloadStopRequested("parallel stop requested")
                else:
                    time.sleep(delay)
            started = time.monotonic()
            self._prune_locked(started)
            if self._count.value >= self.max_requests:
                # Monotonic-clock rounding can leave the oldest timestamp a few
                # nanoseconds inside the window. Wait it out rather than exceed
                # the documented account-wide boundary.
                oldest = self._timestamps[self._head.value]
                residual = max(0.0, oldest + self.window_seconds - started)
                if residual > 0.0:
                    if stop_event is not None:
                        if stop_event.wait(residual):
                            raise DownloadStopRequested("parallel stop requested")
                    else:
                        time.sleep(residual)
                    started = time.monotonic()
                    self._prune_locked(started)
            slot = (self._head.value + self._count.value) % self.max_requests
            self._timestamps[slot] = started
            self._count.value += 1
            self._next_start.value = started + self._interval_seconds
            self._total.value += 1
            if self._first_start.value <= 0.0:
                self._first_start.value = started
            self._last_start.value = started
            return started

    def snapshot(self) -> dict[str, float | int]:
        with self._lock:
            now = time.monotonic()
            self._prune_locked(now)
            total = int(self._total.value)
            first = float(self._first_start.value)
            last = float(self._last_start.value)
            elapsed = max(0.0, last - first)
            return {
                "total_requests": total,
                "requests_in_window": int(self._count.value),
                "window_seconds": self.window_seconds,
                "window_rps": float(self._count.value) / self.window_seconds,
                "overall_rps": (
                    float(total - 1) / elapsed if total > 1 and elapsed > 0.0 else 0.0
                ),
            }


class SharedDownloadCounters:
    def __init__(self, context: Any) -> None:
        self._lock = context.Lock()
        self.processed_chunks = context.Value("q", 0, lock=False)
        self.queried_chunks = context.Value("q", 0, lock=False)
        self.skipped_empty_chunks = context.Value("q", 0, lock=False)

    def record_chunk(self, *, query_performed: bool) -> dict[str, int]:
        with self._lock:
            self.processed_chunks.value += 1
            if query_performed:
                self.queried_chunks.value += 1
            else:
                self.skipped_empty_chunks.value += 1
            return self.snapshot_locked()

    def snapshot_locked(self) -> dict[str, int]:
        return {
            "processed_chunks": int(self.processed_chunks.value),
            "queried_chunks": int(self.queried_chunks.value),
            "skipped_empty_chunks": int(self.skipped_empty_chunks.value),
        }

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return self.snapshot_locked()


class SharedTrafficBudgetGuard:
    """Serialize and cache the account-wide traffic check across workers."""

    def __init__(
        self,
        context: Any,
        *,
        max_fraction: float,
        check_interval_seconds: float,
    ) -> None:
        self.max_fraction = validate_historical_traffic_fraction(max_fraction)
        self.check_interval_seconds = float(check_interval_seconds)
        self._lock = context.Lock()
        self._last_check = context.Value("d", 0.0, lock=False)
        self._used = context.Value("q", -1, lock=False)
        self._limit = context.Value("q", -1, lock=False)

    def check(self, api: Any) -> tuple[int, int] | None:
        with self._lock:
            now = time.monotonic()
            if (
                self._last_check.value > 0.0
                and now - self._last_check.value < self.check_interval_seconds
            ):
                return _admit_traffic_budget(self.last_usage_locked(), max_fraction=self.max_fraction)
            try:
                used, limit = _check_traffic_budget(api, max_fraction=self.max_fraction)
            except TrafficBudgetReached as exc:
                self._used.value, self._limit.value = exc.usage
                self._last_check.value = now
                raise
            except TrafficUsageUnavailable:
                self._used.value = self._limit.value = -1
                self._last_check.value = now
                raise
            self._used.value = used
            self._limit.value = limit
            self._last_check.value = now
            return used, limit

    def last_usage_locked(self) -> tuple[int, int] | None:
        if self._used.value < 0 or self._limit.value <= 0:
            return None
        return int(self._used.value), int(self._limit.value)

    def last_usage(self) -> tuple[int, int] | None:
        with self._lock:
            return self.last_usage_locked()


def _emit_worker_log(message: str) -> None:
    """Write one worker line atomically when stdout is a systemd/tee pipe."""

    payload = (str(message).rstrip("\n") + "\n").encode("utf-8", errors="replace")
    try:
        os.write(sys.stdout.fileno(), payload)
    except (AttributeError, OSError, ValueError):
        print(message, flush=True)


def query_minute_chunk(
    api: Any,
    contract: Any,
    row: UniverseRow,
    *,
    contract_unit: float,
    start: date,
    end: date,
    timeout_ms: int,
    retries: int,
    retry_backoff: float,
    expected_dates: set[date],
    provisional_dates: set[date] | None = None,
    request_started: Callable[[], None] | None = None,
    tick_fallback_root: Path | None = None,
    max_traffic_fraction: float = HISTORICAL_MAX_TRAFFIC_FRACTION,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Query one chunk and retain only causal regular-session minute bars.

    Shioaji can include rows outside the public point-in-time lifecycle,
    after-hours 15:00 batches, and negative volume/amount correction rows in a
    historical KBar response. None is executable regular-session liquidity.
    They are removed with explicit receipt counters; every other malformed row
    still fails closed in ``normalize_kbars``.
    """

    max_traffic_fraction = validate_historical_traffic_fraction(max_traffic_fraction)

    def admit_usage(sample):
        admit_historical_traffic(sample, max_fraction=max_traffic_fraction)
        if request_started is not None:
            request_started()

    def clean_payload(payload: Any) -> tuple[pl.DataFrame, dict[str, int]]:
        values = _payload_dict(payload)
        required = ("ts", "Open", "High", "Low", "Close", "Volume", "Amount")
        missing = [name for name in required if name not in values]
        if missing:
            raise ValueError(f"Shioaji Kbars payload is missing fields: {missing}")
        lengths = {name: len(values[name]) for name in required}
        if len(set(lengths.values())) != 1:
            raise ValueError(f"Shioaji Kbars fields have different lengths: {lengths}")
        if not lengths["ts"]:
            return normalize_kbars(
                values,
                symbol=row.symbol,
                market=row.market,
                contract_unit=contract_unit,
            ), {
                "zero_placeholder_rows_dropped": 0,
                "negative_correction_rows_dropped": 0,
                "out_of_session_rows_dropped": 0,
                "outside_reference_date_rows_dropped": 0,
            }

        raw = pl.DataFrame({name: values[name] for name in required}).with_columns(
            pl.col("ts").cast(pl.Datetime("ns"), strict=False),
            *[
                pl.col(name).cast(pl.Float64, strict=False).fill_nan(None).alias(name)
                for name in ("Open", "High", "Low", "Close", "Volume", "Amount")
            ],
        )
        # The daily public panel can publish after Shioaji's minute history.
        # A caller may therefore authorize only the unconfirmed tail dates
        # after the newest reference session.  Never let a lagging reference
        # calendar delete a valid newly published minute session.
        accepted_dates = sorted(expected_dates | set(provisional_dates or ()))
        outside_reference_date = (
            pl.col("ts").is_not_null()
            & ~pl.col("ts").cast(pl.Date).is_in(accepted_dates)
        ).fill_null(True)
        all_zero_placeholder = pl.all_horizontal(
            *[(pl.col(name) == 0.0) for name in required[1:]]
        ).fill_null(False)
        # A negative trade quantity or amount cannot be executable liquidity.
        # Historical correction rows are not uniform: some have zero/partial
        # prices, and some negate only one of Volume/Amount. Requiring a valid
        # price plus two negative fields leaves those corrections in the alpha
        # dataset and causes an otherwise repairable symbol to fail closed.
        negative_correction = (
            (pl.col("Volume") < 0.0) | (pl.col("Amount") < 0.0)
        ).fill_null(False)
        minute_of_day = pl.col("ts").dt.hour().cast(pl.Int16) * 60 + pl.col(
            "ts"
        ).dt.minute().cast(pl.Int16)
        out_of_session = (
            pl.col("ts").is_not_null()
            & (
                (minute_of_day < MINUTE_SESSION_START)
                | (minute_of_day > MINUTE_SESSION_END)
            )
        ).fill_null(False)
        stats = {
            "outside_reference_date_rows_dropped": raw.filter(
                outside_reference_date
            ).height,
            "zero_placeholder_rows_dropped": raw.filter(
                ~outside_reference_date & all_zero_placeholder
            ).height,
            "negative_correction_rows_dropped": raw.filter(
                ~outside_reference_date & ~all_zero_placeholder & negative_correction
            ).height,
            "out_of_session_rows_dropped": raw.filter(
                ~outside_reference_date
                & ~all_zero_placeholder
                & ~negative_correction
                & out_of_session
            ).height,
        }
        cleaned = raw.filter(
            ~outside_reference_date
            & ~all_zero_placeholder
            & ~negative_correction
            & ~out_of_session
        )
        frame = normalize_kbars(
            cleaned.to_dict(as_series=False),
            symbol=row.symbol,
            market=row.market,
            contract_unit=contract_unit,
        )
        return frame, stats

    last_error: Exception | None = None
    for attempt in range(max(0, retries) + 1):
        usage_samples: dict[str, Any] = {}
        try:
            with shioaji_query(
                api,
                consumer="stock_minute_backfill",
                method="kbars",
                asset_class="stock",
                details={
                    "contract": row.symbol,
                    "start": start.isoformat(),
                    "end": end.isoformat(),
                },
                admit_usage=admit_usage,
                usage_samples=usage_samples,
            ) as set_ledger_result:
                payload = api.kbars(
                    contract=contract,
                    start=start.isoformat(),
                    end=end.isoformat(),
                    timeout=int(timeout_ms),
                )
                set_ledger_result(payload)
            frame, stats = clean_payload(payload)
            if not frame.height:
                admit_historical_traffic(usage_samples.get("after"), max_fraction=max_traffic_fraction)
            returned_dates = set(frame["date"].to_list()) if frame.height else set()
            missing_dates = sorted(expected_dates - returned_dates)
            if missing_dates:
                fallback_frames: list[pl.DataFrame] = []
                for missing_date in missing_dates:
                    # A one-day retry has already made this exact request.
                    # Repeating the same empty query burns quota without
                    # adding any evidence about the missing session.
                    if start == end == missing_date:
                        continue
                    fallback_usage: dict[str, Any] = {}
                    with shioaji_query(
                        api,
                        consumer="stock_minute_gap_recovery",
                        method="kbars",
                        asset_class="stock",
                        details={
                            "contract": row.symbol,
                            "start": missing_date.isoformat(),
                            "end": missing_date.isoformat(),
                        },
                        admit_usage=admit_usage,
                        usage_samples=fallback_usage,
                    ) as set_fallback_ledger_result:
                        fallback_payload = api.kbars(
                            contract=contract,
                            start=missing_date.isoformat(),
                            end=missing_date.isoformat(),
                            timeout=int(timeout_ms),
                        )
                        set_fallback_ledger_result(fallback_payload)
                    fallback, fallback_stats = clean_payload(fallback_payload)
                    if not fallback.height:
                        admit_historical_traffic(fallback_usage.get("after"), max_fraction=max_traffic_fraction)
                    for key, value in fallback_stats.items():
                        stats[key] += value
                    if fallback.height:
                        fallback_frames.append(fallback)
                stats["single_day_fallback_queries"] = (
                    0 if start == end else len(missing_dates)
                )
                if fallback_frames:
                    frame = pl.concat(
                        [frame, *fallback_frames], how="vertical_relaxed"
                    ).sort("ts")
                    returned_dates = set(frame["date"].to_list())
            unresolved_dates = sorted(expected_dates - returned_dates)
            if unresolved_dates and tick_fallback_root is not None:
                recovered, tick_audit = query_tick_minute_fallback(
                    api, contract, row, contract_unit=contract_unit,
                    days=unresolved_dates, timeout_ms=timeout_ms,
                    request_started=request_started,
                    output_root=tick_fallback_root,
                    max_traffic_fraction=max_traffic_fraction,
                )
                for key in (
                    "zero_placeholder_rows_dropped",
                    "negative_correction_rows_dropped",
                    "out_of_session_rows_dropped",
                    "outside_reference_date_rows_dropped",
                ):
                    stats[key] += int(tick_audit.get(key, 0))
                stats["tick_fallback_queries"] = int(tick_audit["tick_fallback_queries"])
                stats["raw_tick_sources"] = tick_audit["raw_tick_sources"]
                if recovered.height:
                    provider_rows = frame.height
                    frame = (
                        pl.concat([frame, recovered.select(frame.columns)], how="vertical_relaxed")
                        if provider_rows else recovered
                    ).sort("ts")
                    returned_dates = set(frame["date"].to_list())
                    stats["underlying_data_method"] = (
                        "mixed_provider_kbars_and_observed_ticks"
                        if provider_rows
                        else "observed_ticks_aggregated_to_right_labelled_1m"
                    )
                unresolved_dates = sorted(expected_dates - returned_dates)
            stats["source_gap_dates"] = [
                value.isoformat() for value in unresolved_dates
            ]
            return frame, stats
        except (DownloadStopRequested, TrafficBudgetReached, TrafficUsageUnavailable, MarketHoursReached):
            raise
        except Exception as exc:
            last_error = exc
            if tick_fallback_root is not None and "Data not found" in str(exc):
                admit_historical_traffic(usage_samples.get("after"), max_fraction=max_traffic_fraction)
                return query_tick_minute_fallback(
                    api, contract, row, contract_unit=contract_unit,
                    days=sorted(expected_dates | set(provisional_dates or ())),
                    timeout_ms=timeout_ms, request_started=request_started,
                    output_root=tick_fallback_root, max_traffic_fraction=max_traffic_fraction,
                )
            if attempt >= max(0, retries):
                break
            time.sleep(float(retry_backoff) * (2**attempt))
    assert last_error is not None
    raise last_error


def query_source_gap_dates(
    api: Any,
    contract: Any,
    row: UniverseRow,
    *,
    contract_unit: float,
    missing_dates: set[date],
    timeout_ms: int,
    retries: int,
    retry_backoff: float,
    request_started: Callable[[], None] | None,
    tick_fallback_root: Path | None,
    max_traffic_fraction: float,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Retry only absent symbol-days; archived bars stay untouched by queries."""

    frames: list[pl.DataFrame] = []
    audit: dict[str, Any] = {
        "zero_placeholder_rows_dropped": 0,
        "negative_correction_rows_dropped": 0,
        "out_of_session_rows_dropped": 0,
        "outside_reference_date_rows_dropped": 0,
        "single_day_fallback_queries": 0,
        "tick_fallback_queries": 0,
        "raw_tick_sources": [],
    }
    tick_recovered = False
    provider_recovered = False
    for day in sorted(missing_dates):
        frame, day_audit = query_minute_chunk(
            api, contract, row, contract_unit=contract_unit,
            start=day, end=day, timeout_ms=timeout_ms, retries=retries,
            retry_backoff=retry_backoff, expected_dates={day},
            request_started=request_started,
            tick_fallback_root=tick_fallback_root,
            max_traffic_fraction=max_traffic_fraction,
        )
        for key in (
            "zero_placeholder_rows_dropped",
            "negative_correction_rows_dropped",
            "out_of_session_rows_dropped",
            "outside_reference_date_rows_dropped",
            "single_day_fallback_queries",
            "tick_fallback_queries",
        ):
            audit[key] += int(day_audit.get(key, 0))
        audit["raw_tick_sources"].extend(day_audit.get("raw_tick_sources", []))
        if frame.height:
            frames.append(frame)
            method = day_audit.get("underlying_data_method", "provider_kbars")
            if method == "mixed_provider_kbars_and_observed_ticks":
                tick_recovered = True
                provider_recovered = True
            elif method == "observed_ticks_aggregated_to_right_labelled_1m":
                tick_recovered = True
            else:
                provider_recovered = True
    result = pl.concat(frames, how="vertical_relaxed").sort("ts") if frames else pl.DataFrame()
    returned = set(result["date"].to_list()) if result.height else set()
    audit["source_gap_dates"] = [
        day.isoformat() for day in sorted(missing_dates - returned)
    ]
    audit["underlying_data_method"] = (
        "mixed_provider_kbars_and_observed_ticks" if tick_recovered and provider_recovered
        else "observed_ticks_aggregated_to_right_labelled_1m" if tick_recovered
        else "provider_kbars"
    )
    return result, audit


def ticks_to_minute_kbars(ticks: Any, *, symbol: str, market: str,
                         session_date: str, contract_unit: float,
                         audit: dict[str, int] | None = None) -> pl.DataFrame:
    """Regular-session observed trades only; 13:30 auction belongs to 13:30."""
    frame = pl.DataFrame({"ts": ticks.ts, "price": ticks.close, "volume": ticks.volume}).with_columns(
        pl.col("ts").cast(pl.Datetime("ns")), pl.col("price").cast(pl.Float64),
        pl.col("volume").cast(pl.Float64))
    start = datetime.fromisoformat(f"{session_date}T09:00:00")
    end = datetime.fromisoformat(f"{session_date}T13:30:00")
    if frame["ts"].null_count():
        raise ValueError("historical tick has no timestamp")
    frame = frame.filter(pl.col("ts").is_between(start, end)).sort("ts", maintain_order=True)
    # Shioaji can return a fully zero Tick as a no-trade placeholder when the
    # K-bar is absent. Keep its immutable raw response, but do not turn it into
    # a trade or let it fail the whole symbol's other valid history.
    zero_placeholder = (pl.col("price") == 0) & (pl.col("volume") == 0)
    dropped = frame.select(zero_placeholder.sum()).item() or 0
    frame = frame.filter(~zero_placeholder.fill_null(False))
    if audit is not None:
        audit["zero_placeholder_rows_dropped"] = int(dropped)
    if frame.filter(pl.any_horizontal(pl.all().is_null())
                    | ~pl.col("price").is_finite() | ~pl.col("volume").is_finite()
                    | (pl.col("price") <= 0) | (pl.col("volume") <= 0)).height:
        raise ValueError("invalid historical trade tick; refusing fabricated minute")
    bars = (frame.with_columns(
        pl.when(pl.col("ts") == end).then(pl.col("ts") - pl.duration(microseconds=1))
        .otherwise(pl.col("ts")).alias("bucket_input"))
        .with_columns((pl.col("bucket_input").dt.truncate("1m") + pl.duration(minutes=1)).alias("ts"))
        .group_by("ts", maintain_order=True).agg(
            pl.col("price").first().alias("Open"), pl.col("price").max().alias("High"),
            pl.col("price").min().alias("Low"), pl.col("price").last().alias("Close"),
            pl.col("volume").sum().alias("Volume"),
            (pl.col("price") * pl.col("volume") * contract_unit).sum().alias("Amount"))
        .sort("ts"))
    # Polars duration arithmetic may downcast ns to us. Normalize before the
    # integer ABI; otherwise normalize_kbars would interpret us as ns (1970).
    payload = bars.with_columns(pl.col("ts").cast(pl.Datetime("ns")).cast(pl.Int64)).to_dict(as_series=False)
    return normalize_kbars(payload, symbol=symbol, market=market, contract_unit=contract_unit)


def _write_immutable_raw_ticks(
    frame: pl.DataFrame, root: Path, *, symbol: str, day: date,
) -> dict[str, Any]:
    """Retain every observed tick version without overwriting an older receipt."""

    directory = root / symbol
    staging = directory / f".{day}.{os.getpid()}.{time.time_ns()}.parquet"
    written = _write_minute_parquet(frame, staging)
    destination = directory / f"{day}.{written['sha256']}.parquet"
    if path_exists(destination):
        if _sha256(destination) != written["sha256"]:
            raise RuntimeError(f"raw tick evidence digest collision: {destination}")
        staging.unlink()
    else:
        os.replace(staging, destination)
    return {"path": str(destination), "size": written["size"], "sha256": written["sha256"]}


def query_tick_minute_fallback(api: Any, contract: Any, row: UniverseRow, *,
                              contract_unit: float, days: list[date], timeout_ms: int,
                              request_started: Callable[[], None] | None,
                              output_root: Path,
                              max_traffic_fraction: float) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Fallback only after an explicit missing-KBar response, retaining raw trades."""
    max_traffic_fraction = validate_historical_traffic_fraction(max_traffic_fraction)

    def admit_usage(sample):
        admit_historical_traffic(sample, max_fraction=max_traffic_fraction)
        if request_started is not None:
            request_started()

    frames, sources = [], []
    zero_placeholders_dropped = 0
    for day in days:
        if _taiwan_market_hours_now():
            raise MarketHoursReached("tick recovery reached protected live window")
        usage_samples: dict[str, Any] = {}
        try:
            with shioaji_query(api, consumer="stock_minute_tick_recovery", method="ticks",
                              asset_class="stock", details={"contract": row.symbol, "date": str(day)},
                              admit_usage=admit_usage, usage_samples=usage_samples) as record:
                ticks = api.ticks(contract=contract, date=str(day), timeout=timeout_ms)
                record(ticks)
        except Exception as exc:
            if "Data not found" in str(exc):
                admit_historical_traffic(usage_samples.get("after"), max_fraction=max_traffic_fraction)
                continue
            raise
        raw = pl.DataFrame(_payload_dict(ticks))
        source = _write_immutable_raw_ticks(
            raw, output_root, symbol=row.symbol, day=day,
        )
        sources.append({**source, "session_date": str(day), "symbol": row.symbol})
        tick_audit: dict[str, int] = {}
        bars = ticks_to_minute_kbars(ticks, symbol=row.symbol, market=row.market,
                                    session_date=str(day), contract_unit=contract_unit,
                                    audit=tick_audit)
        if not bars.height:
            admit_historical_traffic(usage_samples.get("after"), max_fraction=max_traffic_fraction)
        zero_placeholders_dropped += tick_audit.get("zero_placeholder_rows_dropped", 0)
        if bars.height:
            # The official day total includes additional trading mechanisms;
            # regular-session tick volume cannot exceed that independent bound.
            official = read_source_parquet(row.base_path).filter(pl.col("date").cast(pl.Date) == day)
            if (official.height != 1 or bars["Volume"].sum() * contract_unit
                    > float(official["Trading_Volume"][0]) + 1e-6):
                raise ValueError(f"tick volume exceeds official day volume: {row.symbol}/{day}")
            frames.append(bars)
    frame = pl.concat(frames, how="vertical_relaxed") if frames else ticks_to_minute_kbars(
        type("EmptyTicks", (), {"ts": [], "close": [], "volume": []})(),
        symbol=row.symbol, market=row.market, session_date=str(days[0]), contract_unit=contract_unit)
    returned = set(frame["date"].to_list()) if frame.height else set()
    return frame, {"zero_placeholder_rows_dropped": zero_placeholders_dropped,
                   "negative_correction_rows_dropped": 0,
                   "out_of_session_rows_dropped": 0, "outside_reference_date_rows_dropped": 0,
                   "single_day_fallback_queries": 0, "tick_fallback_queries": len(days),
                   "underlying_data_method": "observed_ticks_aggregated_to_right_labelled_1m",
                   "raw_tick_sources": sources,
                   "source_gap_dates": [str(day) for day in days if day not in returned]}


def provisional_publication_tail_dates(
    base_path: Path,
    *,
    start: date,
    end: date,
    expected_dates: set[date],
    official_dates: set[date] | frozenset[date] | None = None,
) -> set[date]:
    """Return weekday tail dates newer than the latest daily reference row.

    This is deliberately not a general trading-calendar substitute.  It only
    opens the publication-lag tail after a recently observed positive-volume
    session; Shioaji must still return valid regular-session KBars before any
    date becomes stored evidence.
    """

    recent_dates = set(expected_dates)
    if not recent_dates:
        recent_dates = _positive_volume_dates(
            base_path,
            max(SHIOAJI_STOCK_HISTORY_START, start - timedelta(days=14)),
            end,
        )
        if official_dates is not None:
            recent_dates &= set(official_dates)
    if not recent_dates:
        return set()
    latest_reference = max(recent_dates)
    cursor = max(start, latest_reference + timedelta(days=1))
    provisional: set[date] = set()
    last_official = max(official_dates) if official_dates else None
    while cursor <= end:
        if official_dates is None and cursor.weekday() < 5:
            provisional.add(cursor)
        elif (
            official_dates is not None
            and cursor in official_dates
        ) or (
            cursor.weekday() < 5
            and last_official is not None
            and cursor > last_official
        ):
            provisional.add(cursor)
        cursor += timedelta(days=1)
    return provisional


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Download and retain Shioaji Taiwan stock one-minute Kbars in "
            "receipt-backed, resumable <=29-day chunks. This module is separate "
            "from both daily history and Tick/BidAsk HFT captures."
        )
    )
    parser.add_argument(
        "--base-stock-root", type=Path, default=Path("data_tw_public/stocks")
    )
    parser.add_argument(
        "--calendar-root",
        type=Path,
        default=None,
        help=(
            "Receipt-backed TWSE calendar root. Defaults to the parent of "
            "--base-stock-root."
        ),
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data_tw_minute/shioaji_1m"),
    )
    parser.add_argument("--start-date", default=SHIOAJI_STOCK_HISTORY_START.isoformat())
    parser.add_argument(
        "--end-date", default=(date.today() - timedelta(days=1)).isoformat()
    )
    parser.add_argument(
        "--stop-at",
        default=None,
        help="Aware ISO-8601 deadline; finish in-flight work, then persist resumable progress.",
    )
    parser.add_argument("--chunk-days", type=int, default=DEFAULT_CHUNK_DAYS)
    parser.add_argument(
        "--symbols",
        default="",
        help="Comma-separated symbols. Required unless --universe-csv or --all-symbols.",
    )
    parser.add_argument(
        "--universe-csv",
        type=Path,
        help="Optional CSV containing a symbol or code column.",
    )
    parser.add_argument(
        "--all-symbols",
        action="store_true",
        help="Explicitly request the entire public stock/ETF universe.",
    )
    parser.add_argument("--max-symbols", type=int, default=0)
    parser.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help="Independent logged-in worker processes (maximum 5 per person ID).",
    )
    parser.add_argument(
        "--requests-per-second",
        type=float,
        default=DEFAULT_REQUESTS_PER_SECOND,
        help="Account-wide KBar request starts per second (maximum 5).",
    )
    parser.add_argument(
        "--request-interval",
        type=float,
        default=0.0,
        help=(
            "Legacy extra per-worker delay after a primary chunk. Keep 0 when "
            "using the account-wide limiter."
        ),
    )
    parser.add_argument(
        "--traffic-check-interval",
        type=float,
        default=5.0,
        help="Seconds to cache the account-wide traffic-usage check.",
    )
    parser.add_argument("--timeout-ms", type=int, default=30_000)
    parser.add_argument(
        "--login-receive-window-ms", type=int, default=30_000,
        help="Signed login validity window, not the KBar request timeout. No additional login retry loop.",
    )
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--retry-backoff", type=float, default=3.0)
    parser.add_argument(
        "--max-traffic-fraction",
        type=float,
        default=HISTORICAL_MAX_TRAFFIC_FRACTION,
    )
    parser.add_argument("--simulation", action="store_true")
    parser.add_argument("--fallback-missing-kbars-to-ticks", action="store_true",
                        help="Recover explicit Data-not-found KBars from observed ticks; retain raw source hashes.")
    parser.add_argument(
        "--retry-source-gaps", action="store_true",
        help=("Requery receipt-backed positive-volume source-gap dates after market close. "
              "Requires --all-symbols so the terminal full-market catalog remains intact."),
    )
    parser.add_argument(
        "--historical-stock-unit", action="append", default=[], metavar="SYMBOL=SHARES",
        help=("Read-only historical identity fallback for an explicitly selected stock/ETF "
              "missing from today's contract directory. Supply its independently verified "
              "historical board unit; never changes live contracts or trading eligibility."),
    )
    parser.add_argument("--allow-market-hours", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def minute_chunk_paths(
    root: Path,
    symbol: str,
    start: date,
    end: date,
) -> tuple[Path, Path]:
    stem = f"{start.isoformat()}_{end.isoformat()}"
    symbol_root = root / "minute_chunks" / symbol
    data_path = symbol_root / f"{stem}.parquet"
    return data_path, data_path.with_suffix(".receipt.json")


def _write_minute_parquet(frame: pl.DataFrame, path: Path) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    frame.write_parquet(
        temporary,
        compression="zstd",
        compression_level=7,
        statistics=True,
        row_group_size=128_000,
    )
    os.replace(temporary, path)
    return {
        "path": str(path),
        "size": int(path.stat().st_size),
        "sha256": _sha256(path),
    }


def validate_minute_kbars(
    frame: pl.DataFrame,
    *,
    symbol: str,
    start: date,
    end: date,
) -> dict[str, Any]:
    if frame.is_empty():
        return {
            "rows": 0,
            "sessions": 0,
            "first_ts": None,
            "last_ts": None,
            "duplicate_timestamps": 0,
            "out_of_session_rows": 0,
            "non_minute_rows": 0,
        }
    minute_of_day = pl.col("ts").dt.hour().cast(pl.Int16) * 60 + pl.col(
        "ts"
    ).dt.minute().cast(pl.Int16)
    duplicate_timestamps = frame.group_by("ts").len().filter(pl.col("len") > 1).height
    out_of_session_rows = frame.filter(
        (minute_of_day < 9 * 60 + 1)
        | (minute_of_day > 13 * 60 + 30)
        | (pl.col("ts").dt.second() != 0)
    ).height
    # Do not infer the integer timestamp unit: Polars may hold an otherwise
    # valid input as us or ns depending on how the frame was constructed.
    non_minute_rows = frame.filter(
        (pl.col("ts").dt.second() != 0) | (pl.col("ts").dt.nanosecond() != 0)
    ).height
    wrong_symbol_rows = frame.filter(pl.col("symbol") != symbol).height
    wrong_date_rows = frame.filter(
        (pl.col("date") < pl.lit(start)) | (pl.col("date") > pl.lit(end))
    ).height
    inconsistent_date_rows = frame.filter(
        pl.col("ts").dt.date() != pl.col("date")
    ).height
    price_columns = ("Open", "High", "Low", "Close")
    invalid_value_rows = frame.filter(
        pl.any_horizontal(*[
            pl.col(name).is_null() | ~pl.col(name).is_finite()
            | (pl.col(name) <= 0.0)
            for name in (*price_columns, "contract_unit")
        ])
        | pl.any_horizontal(*[
            pl.col(name).is_null() | ~pl.col(name).is_finite()
            | (pl.col(name) < 0.0)
            for name in ("Volume", "Amount")
        ])
        | (pl.col("High") < pl.max_horizontal(*price_columns))
        | (pl.col("Low") > pl.min_horizontal(*price_columns))
        | ((pl.col("Volume") == 0.0) & (pl.col("Amount") != 0.0))
        | ((pl.col("Volume") > 0.0) & (pl.col("Amount") <= 0.0))
    ).height
    too_many_bars = frame.group_by("date").len().filter(pl.col("len") > 270).height
    failures = {
        "duplicate_timestamps": duplicate_timestamps,
        "out_of_session_rows": out_of_session_rows,
        "non_minute_rows": non_minute_rows,
        "wrong_symbol_rows": wrong_symbol_rows,
        "wrong_date_rows": wrong_date_rows,
        "inconsistent_date_rows": inconsistent_date_rows,
        "invalid_value_rows": invalid_value_rows,
        "sessions_over_270_bars": too_many_bars,
    }
    if any(failures.values()):
        raise RuntimeError(f"invalid minute Kbars for {symbol}: {failures}")
    return {
        "rows": frame.height,
        "sessions": frame["date"].n_unique(),
        "first_ts": str(frame["ts"].min()),
        "last_ts": str(frame["ts"].max()),
        **failures,
    }


def merge_retried_source_gap_chunk(
    retained: pl.DataFrame, refreshed: pl.DataFrame,
) -> pl.DataFrame:
    """Add newly verified bars without losing or silently revising archived bars."""

    # Unit columns are derived from the provider values. Old sealed chunks
    # predate these columns; refresh both interpretations only in memory so
    # they can share a schema without changing archived source bytes.
    if not retained.is_empty():
        retained = with_stock_share_volume(retained, tolerance=VOLUME_NOTIONAL_TOLERANCE)
    if not refreshed.is_empty():
        refreshed = with_stock_share_volume(refreshed, tolerance=VOLUME_NOTIONAL_TOLERANCE)
    if retained.is_empty():
        return refreshed
    if refreshed.is_empty():
        return retained
    if set(retained.columns) != set(refreshed.columns):
        raise RuntimeError("source-gap retry schema changed")
    keys = ["symbol", "ts"]
    overlap = retained.join(refreshed, on=keys, how="inner", suffix="_new")
    changed = overlap.filter(pl.any_horizontal(*[
        ~pl.col(name).eq_missing(pl.col(f"{name}_new"))
        for name in retained.columns if name not in keys
    ])).height
    if changed:
        raise RuntimeError(
            f"source-gap retry conflicts with {changed} retained minute bars"
        )
    return (
        pl.concat([retained, refreshed.select(retained.columns)])
        .unique(subset=keys, keep="first")
        .sort(["date", "ts"])
    )


def unresolved_source_gap_dates_after_retry(
    *,
    current_expected_dates: set[date],
    retained_gap_dates: set[date],
    returned_dates: set[date],
) -> list[str]:
    """Retain old unresolved queries even if the public daily reference changed.

    A broker bar is positive evidence of a session; a missing current public
    daily row is not evidence that an older broker source-gap receipt was wrong.
    """

    return [
        day.isoformat()
        for day in sorted((current_expected_dates | retained_gap_dates) - returned_dates)
    ]


def minute_receipt_valid(
    path: Path,
    *,
    symbol: str,
    start: date,
    end: date,
    simulation: bool | None = None,
    required_dates: set[date] | None = None,
) -> bool:
    return _verified_minute_receipt(path, symbol=symbol, start=start, end=end,
                                    simulation=simulation, required_dates=required_dates) is not None


def _verified_minute_receipt(
    path: Path,
    *,
    symbol: str,
    start: date,
    end: date,
    simulation: bool | None = None,
    required_dates: set[date] | None = None,
) -> dict[str, Any] | None:
    payload = _read_json(path)
    if payload is None or not (
        payload.get("schema_version") == RECEIPT_SCHEMA_VERSION
        and payload.get("source") == SOURCE_NAME
        and payload.get("storage_frequency") == STORAGE_FREQUENCY
        and payload.get("symbol") == symbol
        and payload.get("start_date") == start.isoformat()
        and payload.get("end_date") == end.isoformat()
        and payload.get("status") in {"ok", "empty", "source_gap"}
        and (simulation is None or payload.get("simulation") is bool(simulation))
    ):
        return None
    if required_dates:
        try:
            terminal_dates = {
                date.fromisoformat(str(value))
                for field in ("returned_dates", "source_gap_dates")
                for value in payload.get(field, [])
            }
        except (TypeError, ValueError):
            return None
        if not required_dates.issubset(terminal_dates):
            return None
    try:
        rows = int(payload.get("rows", -1))
    except (TypeError, ValueError):
        return None
    if rows < 0:
        return None
    if payload["status"] == "empty":
        return payload if rows == 0 else None
    if payload["status"] == "source_gap" and not payload.get("source_gap_dates"):
        return None
    sources = payload.get("raw_tick_sources", [])
    if payload.get("underlying_data_method") in {
        "observed_ticks_aggregated_to_right_labelled_1m",
        "mixed_provider_kbars_and_observed_ticks",
    } and not sources:
        return None
    if sources:
        if not isinstance(sources, list):
            return None
        for source in sources:
            if not isinstance(source, dict):
                return None
            raw = Path(str(source.get("path", "")))
            if (source.get("symbol") != symbol or not source_is_file(raw)
                    or raw.stat().st_size != source.get("size") or _sha256(raw) != source.get("sha256")):
                return None
    if rows == 0:
        return payload if payload["status"] == "source_gap" else None
    output = payload.get("output_receipt")
    if not isinstance(output, dict):
        return None
    output_path = Path(str(output.get("path", "")))
    try:
        valid = (
            source_is_file(output_path)
            and int(output.get("size", -1)) == output_path.stat().st_size
            and str(output.get("sha256", "")) == _sha256(output_path)
        )
    except (OSError, TypeError, ValueError):
        return None
    return payload if valid else None


def _symbols_from_csv(path: Path) -> set[str]:
    if not source_is_file(path):
        raise FileNotFoundError(f"minute universe CSV does not exist: {path}")
    frame = pl.read_csv(path, infer_schema_length=0)
    column = "symbol" if "symbol" in frame.columns else "code"
    if column not in frame.columns:
        raise ValueError(f"{path} requires a symbol or code column")
    return {
        str(value or "").strip().upper()
        for value in frame[column].to_list()
        if str(value or "").strip()
    }


def select_universe(
    universe: list[UniverseRow],
    *,
    symbols: str,
    universe_csv: Path | None,
    all_symbols: bool,
    max_symbols: int,
) -> list[UniverseRow]:
    modes = sum(
        (
            bool(str(symbols).strip()),
            universe_csv is not None,
            bool(all_symbols),
        )
    )
    if modes != 1:
        raise ValueError(
            "select exactly one of --symbols, --universe-csv, or --all-symbols"
        )
    requested = (
        {item.strip().upper() for item in str(symbols).split(",") if item.strip()}
        if str(symbols).strip()
        else (_symbols_from_csv(universe_csv) if universe_csv is not None else None)
    )
    known = {row.symbol for row in universe}
    if requested is not None:
        unknown = sorted(requested - known)
        if unknown:
            raise ValueError(
                f"requested symbols are absent from the public universe: {unknown}"
            )
        selected = [row for row in universe if row.symbol in requested]
    else:
        selected = list(universe)
    if max_symbols > 0:
        selected = selected[:max_symbols]
    return selected


def stock_contract_map(api: Any) -> dict[str, Any]:
    """Load only Taiwan stock/ETF Base contracts, never derivative families."""

    bases = api.contracts.list("STK", region="TW")
    result = {
        str(getattr(base, "code", "") or "").strip().upper(): base for base in bases
    }
    result.pop("", None)
    if not result:
        raise RuntimeError("Shioaji returned no Taiwan STK Base contracts")
    return result


def paper_exposure_queue(selected, projection: Path, *, observed: datetime):
    """Reorder only; preserve the complete accepted universe and original result indices.

    The resumable daily job has a finite window. Alphabetically late held
    securities should not wait behind thousands of unrelated repairs. This
    optional hint is never a source of prices, order authority or eligibility.
    """
    items=list(enumerate(selected,start=1))
    try:
        with projection.open("rb") as stream:
            raw=stream.read(16*1024**2+1)
        if len(raw)>16*1024**2: raise ValueError("oversize")
        data=json.loads(raw)
        if not isinstance(data,dict): raise ValueError("invalid projection")
        at=datetime.fromisoformat(data["generated_at"])
        if (at.utcoffset() is None or not 0<=(observed-at).total_seconds()<=900
                or data.get("simulation_only") is not True or data.get("production_order_possible") is not False
                or not data.get("engine_run_id") or not isinstance(data.get("modes"),dict)):
            raise ValueError("unverified or stale projection")
        symbols=set()
        for market,mode in data["modes"].items():
            rows=mode["positions"]
            if (mode["market"]!=market or not isinstance(rows,list)
                    or type(mode["open_position_count"]) is not int or mode["open_position_count"]!=len(rows)):
                raise ValueError("incomplete book")
            for row in rows:
                if not isinstance(row.get("symbol"),str) or type(row.get("signed_shares")) is not int or not row["signed_shares"]:
                    raise ValueError("invalid position")
                symbols.add(row["symbol"])
    except (TypeError,AttributeError,KeyError,ValueError,OSError,OverflowError,RecursionError):
        return items,{"source":"ordinary_order_hint_unavailable","prioritized":0,"selected":len(items)}
    priority=[entry for entry in items if entry[1].symbol in symbols]
    return priority+[entry for entry in items if entry[1].symbol not in symbols],{
        "source":"fresh_paper_positions_order_only","prioritized":len(priority),"selected":len(items)}


def prioritize_opening_repair(queue, receipt: Path, *, target_session: date, observed: datetime):
    """Order an exact-day operator scope within the original collector, never add work."""
    try:
        if receipt.is_symlink() or not receipt.is_file():
            return queue, 0
        with receipt.open("rb") as stream:
            raw = stream.read((128 << 10) + 1)
        if len(raw) > 128 << 10:
            return queue, 0
        scope = json.loads(raw)
        if (not isinstance(scope, dict) or scope.get("contract") != "tw_paper_opening_repair_priority_v1"
                or scope.get("session_date") != str(target_session)
                or scope.get("simulation_only") is not True or scope.get("production_order_possible") is not False):
            return queue, 0
        created, expires = (datetime.fromisoformat(scope[key]) for key in ("created_at", "expires_at"))
        if (any(stamp.utcoffset() is None for stamp in (observed, created, expires))
                or not created <= observed < expires or expires - created > timedelta(days=2)
                or created.astimezone(TAIPEI).date() != target_session):
            return queue, 0
        symbols = scope["symbols"]
        if (not isinstance(symbols, list) or not symbols
                or not all(isinstance(s, str) and re.fullmatch(r"[0-9A-Z]{4,6}", s) for s in symbols)
                or len(symbols) != len(set(symbols))):
            return queue, 0
    except (OSError, ValueError, TypeError, KeyError, OverflowError):
        return queue, 0
    required = set(symbols)
    first, other = [], []
    for entry in queue:
        (first if entry[1].symbol in required else other).append(entry)
    return first + other, len(first)


def contract_for_stock_symbol(
    api: Any,
    row: UniverseRow,
    contracts_by_code: dict[str, Any],
) -> tuple[Any | None, float, str]:
    contract = contracts_by_code.get(row.symbol)
    if contract is None:
        return None, 0.0, "stock_contract_not_found"
    security_type = str(
        getattr(getattr(contract, "security_type", ""), "value", "")
        or getattr(contract, "security_type", "")
    ).upper()
    if security_type not in {"STK", "STOCK"}:
        return None, 0.0, f"unexpected_security_type={security_type}"
    exchange = str(
        getattr(getattr(contract, "exchange", ""), "value", "")
        or getattr(contract, "exchange", "")
    ).upper()
    if exchange not in {"TSE", "OTC"}:
        return None, 0.0, f"unexpected_exchange={exchange}"
    info = api.contracts.info(contract)
    unit = float(getattr(info, "unit", 0.0) or 0.0)
    if not math.isfinite(unit) or unit <= 0.0:
        return None, 0.0, f"invalid_contract_unit={unit}"
    market = "twse" if exchange == "TSE" else "tpex"
    if row.market and row.market not in {market, exchange.lower()}:
        return None, 0.0, f"market_mismatch=public:{row.market},shioaji:{market}"
    return contract, unit, ""


def historical_stock_units(values: list[str], selected: list[UniverseRow]) -> dict[str, float]:
    """Explicit units, not an assumed 1000 for foreign or dual-currency products."""
    known = {row.symbol for row in selected}
    result: dict[str, float] = {}
    for value in values:
        symbol, separator, raw_unit = value.partition("=")
        symbol = symbol.strip().upper()
        unit = float(raw_unit) if separator else math.nan
        if (symbol not in known or symbol in result or not math.isfinite(unit)
                or unit <= 0 or unit != int(unit)):
            raise ValueError(f"invalid or unselected historical stock unit: {value}")
        result[symbol] = unit
    return result


def historical_stock_identity(row: UniverseRow, unit: float) -> tuple[Any, float, str]:
    """Exact public historical identity for data queries only; no master mutation."""
    import shioaji as sj
    exchange = {"twse": "TSE", "tpex": "OTC"}.get(row.market)
    if (exchange is None or row.security_type not in {"stock", "etf"}
            or not source_is_file(row.base_path) or not math.isfinite(unit)
            or unit <= 0 or unit != int(unit)):
        raise ValueError(f"unverified historical stock identity: {row.symbol}")
    return (sj.BaseContract(security_type="STK", region="TW", exchange=exchange, code=row.symbol),
            unit, "explicit_public_historical_identity_read_only_v1")


def validate_historical_unit_amount(frame: pl.DataFrame, unit: float) -> None:
    """Reject a wrong volume unit before it becomes a capacity/price receipt."""
    if not frame.height:
        return
    trades = frame.filter(pl.col("Volume") > 0)
    if not trades.height:
        return
    vwap = pl.col("Amount") / (pl.col("Volume") * unit)
    invalid = trades.filter(
        pl.col("Amount").is_null() | ~pl.col("Amount").is_finite()
        | (pl.col("Amount") <= 0) | ~vwap.is_finite()
        | (vwap < pl.col("Low") - 1e-5) | (vwap > pl.col("High") + 1e-5)
    )
    if invalid.height:
        raise ValueError(f"historical contract unit/amount inconsistent: {invalid.height} bars")


def _write_symbol_manifest(
    output_dir: Path,
    row: UniverseRow,
    chunks: list[tuple[date, date]],
    *,
    requested_start: date,
    requested_end: date,
    simulation: bool,
) -> SymbolResult:
    entries: list[dict[str, Any]] = []
    total_rows = 0
    dates: set[date] = set()
    source_gap_dates: set[date] = set()
    for chunk_start, chunk_end in chunks:
        data_path, receipt_path = minute_chunk_paths(
            output_dir, row.symbol, chunk_start, chunk_end
        )
        receipt = _verified_minute_receipt(
            receipt_path,
            symbol=row.symbol,
            start=chunk_start,
            end=chunk_end,
            simulation=simulation,
        )
        if receipt is None:
            raise RuntimeError(f"incomplete minute chunk receipt: {receipt_path}")
        total_rows += int(receipt.get("rows", 0))
        entries.append(
            {
                "start_date": chunk_start.isoformat(),
                "end_date": chunk_end.isoformat(),
                "status": receipt["status"],
                "rows": int(receipt.get("rows", 0)),
                "sessions": int(receipt.get("sessions", 0)),
                "data_path": (
                    str(data_path)
                    if receipt["status"] in {"ok", "source_gap"}
                    and int(receipt.get("rows", 0)) > 0
                    else None
                ),
                "data_sha256": (
                    receipt["output_receipt"]["sha256"]
                    if receipt["status"] in {"ok", "source_gap"}
                    and int(receipt.get("rows", 0)) > 0
                    else None
                ),
                "receipt_path": str(receipt_path),
                "underlying_data_method": receipt.get("underlying_data_method", "provider_kbars"),
                "source_gap_dates": list(receipt.get("source_gap_dates", [])),
            }
        )
        for raw in receipt.get("returned_dates", []):
            dates.add(date.fromisoformat(str(raw)))
        for raw in receipt.get("source_gap_dates", []):
            source_gap_dates.add(date.fromisoformat(str(raw)))
    manifest_path = output_dir / "symbols" / f"{row.symbol}.manifest.json"
    _atomic_write_json(
        manifest_path,
        {
            "schema_version": MANIFEST_SCHEMA_VERSION,
            "source": SOURCE_NAME,
            "storage_frequency": STORAGE_FREQUENCY,
            "simulation": simulation,
            "symbol": row.symbol,
            "name": row.name,
            "market": row.market,
            "security_type": row.security_type,
            "requested_start": requested_start.isoformat(),
            "requested_end": requested_end.isoformat(),
            "chunks": entries,
            "minute_rows": total_rows,
            "sessions": len(dates),
            "source_gap_sessions": len(source_gap_dates),
            "source_gap_dates": [
                value.isoformat() for value in sorted(source_gap_dates)
            ],
            "terminal_coverage_dates": [
                value.isoformat() for value in sorted(dates | source_gap_dates)
            ],
            "first_date": min(dates).isoformat() if dates else None,
            "last_date": max(dates).isoformat() if dates else None,
            "written_at_utc": datetime.now(timezone.utc)
            .replace(microsecond=0)
            .isoformat(),
        },
    )
    return SymbolResult(
        symbol=row.symbol,
        status=("complete_with_source_gaps" if source_gap_dates else "complete"),
        chunks_total=len(chunks),
        chunks_complete=len(chunks),
        source_minute_rows=total_rows,
        daily_rows=len(dates),
        first_date=min(dates).isoformat() if dates else None,
        last_date=max(dates).isoformat() if dates else None,
        output_path=str(manifest_path),
        message=(
            f"source_gap_sessions={len(source_gap_dates)}" if source_gap_dates else ""
        ),
    )


def completed_symbol_manifest_result(
    output_dir: Path,
    row: UniverseRow,
    chunks: list[tuple[date, date]],
    *,
    requested_start: date,
    requested_end: date,
    simulation: bool,
    expected_dates: set[date] | None = None,
) -> SymbolResult | None:
    """Fast restart path for an already sealed symbol.

    Chunk hashes are verified when the manifest is first written and again by
    the research dataset builder. Rehashing every completed symbol on every
    quota-window restart would turn a multi-day full-market backfill into an
    increasingly expensive O(completed data) scan.
    """

    manifest_path = output_dir / "symbols" / f"{row.symbol}.manifest.json"
    payload = _read_json(manifest_path)
    if payload is None or not (
        payload.get("schema_version") == MANIFEST_SCHEMA_VERSION
        and payload.get("source") == SOURCE_NAME
        and payload.get("storage_frequency") == STORAGE_FREQUENCY
        and payload.get("simulation") is simulation
        and payload.get("symbol") == row.symbol
        and payload.get("requested_start") == requested_start.isoformat()
        and payload.get("requested_end") == requested_end.isoformat()
    ):
        return None
    entries = payload.get("chunks")
    if not isinstance(entries, list) or len(entries) != len(chunks):
        return None
    if expected_dates:
        raw_coverage = payload.get("terminal_coverage_dates")
        if isinstance(raw_coverage, list):
            try:
                terminal_coverage = {
                    date.fromisoformat(str(value)) for value in raw_coverage
                }
            except ValueError:
                return None
            if not expected_dates.issubset(terminal_coverage):
                return None
        else:
            # Legacy manifests predate exact coverage dates. Preserve their
            # O(1) restart path only while the current official positive-volume
            # calendar has not advanced beyond their sealed evidence.
            legacy_dates = [
                date.fromisoformat(str(value))
                for value in payload.get("source_gap_dates", [])
            ]
            if payload.get("last_date"):
                try:
                    legacy_dates.append(date.fromisoformat(str(payload["last_date"])))
                except ValueError:
                    return None
            covered_count = int(payload.get("sessions", 0)) + int(
                payload.get("source_gap_sessions", 0)
            )
            if (
                not legacy_dates
                or max(expected_dates) > max(legacy_dates)
                or len(expected_dates) > covered_count
            ):
                return None
    for entry, (chunk_start, chunk_end) in zip(entries, chunks, strict=True):
        if not isinstance(entry, dict) or not (
            entry.get("start_date") == chunk_start.isoformat()
            and entry.get("end_date") == chunk_end.isoformat()
            and entry.get("status") in {"ok", "empty", "source_gap"}
        ):
            return None
        receipt_path = Path(str(entry.get("receipt_path", "")))
        if not source_is_file(receipt_path):
            return None
        if entry["status"] in {"ok", "source_gap"} and int(entry.get("rows", 0)) > 0:
            data_path = Path(str(entry.get("data_path", "")))
            if not (
                source_is_file(data_path)
                and int(entry.get("rows", 0)) > 0
                and str(entry.get("data_sha256", ""))
            ):
                return None
    return SymbolResult(
        symbol=row.symbol,
        status=(
            "complete_with_source_gaps"
            if int(payload.get("source_gap_sessions", 0)) > 0
            else "complete"
        ),
        chunks_total=len(chunks),
        chunks_complete=len(chunks),
        source_minute_rows=int(payload.get("minute_rows", 0)),
        daily_rows=int(payload.get("sessions", 0)),
        first_date=payload.get("first_date"),
        last_date=payload.get("last_date"),
        output_path=str(manifest_path),
        message=(
            "resumed_from_sealed_manifest"
            + (
                f";source_gap_sessions={int(payload.get('source_gap_sessions', 0))}"
                if int(payload.get("source_gap_sessions", 0)) > 0
                else ""
            )
        ),
    )


def _verified_incremental_minute_prefix(
    output_dir: Path,
    row: UniverseRow,
    *,
    requested_start: date,
    chunk_start: date,
    chunk_end: date,
    simulation: bool,
    unit: float,
    candidate_dates: set[date],
) -> tuple[date, pl.DataFrame, dict[str, Any]] | None:
    """Reuse the last sealed broker chunk only when its entire prefix is verified."""
    try:
        manifest_path = output_dir / "symbols" / f"{row.symbol}.manifest.json"
        manifest = _read_json(manifest_path)
        if not manifest or not (
            manifest.get("schema_version") == MANIFEST_SCHEMA_VERSION
            and manifest.get("source") == SOURCE_NAME
            and manifest.get("storage_frequency") == STORAGE_FREQUENCY
            and manifest.get("simulation") is simulation
            and manifest.get("symbol") == row.symbol
            and manifest.get("requested_start") == requested_start.isoformat()
        ):
            return None
        tail = manifest["chunks"][-1]
        old_end = date.fromisoformat(tail["end_date"])
        if not (
            tail["start_date"] == chunk_start.isoformat()
            and manifest["requested_end"] == tail["end_date"]
            and chunk_start <= old_end < chunk_end
            and tail["status"] == "ok"
            and not tail.get("source_gap_dates")
            and any(day > old_end for day in candidate_dates)
        ):
            return None
        data_path, receipt_path = minute_chunk_paths(output_dir, row.symbol, chunk_start, old_end)
        if (Path(tail["data_path"]).resolve() != data_path.resolve()
                or Path(tail["receipt_path"]).resolve() != receipt_path.resolve()):
            return None
        data_before, receipt_before = signature(data_path), signature(receipt_path)
        proof = _verified_minute_receipt(receipt_path, symbol=row.symbol, start=chunk_start, end=old_end,
            simulation=simulation, required_dates={day for day in candidate_dates if day <= old_end})
        if (not proof or proof["status"] != "ok" or proof.get("source_gap_dates")
                or proof.get("underlying_data_method", "provider_kbars") != "provider_kbars"
                or proof.get("raw_tick_sources") or proof.get("contract_unit") != unit):
            return None
        output = proof["output_receipt"]
        if (Path(output["path"]).resolve() != data_path.resolve()
                or output["sha256"] != tail["data_sha256"] or proof["rows"] != tail["rows"]):
            return None
        frame = read_source_parquet(data_path)
        receipt_sha = _sha256(receipt_path)
        if (signature(data_path) != data_before or signature(receipt_path) != receipt_before
                or frame.height != proof["rows"] or not frame.height):
            return None
        empty = normalize_kbars({key: [] for key in ("ts", "Open", "High", "Low", "Close", "Volume", "Amount")},
                                symbol=row.symbol, market=row.market, contract_unit=unit)
        if dict(frame.schema) != dict(empty.schema):
            return None
        observed = set(frame["date"].to_list())
        if (observed != {date.fromisoformat(value) for value in proof["returned_dates"]}
                or min(observed) < chunk_start or max(observed) > old_end
                or frame["symbol"].unique().to_list() != [row.symbol]
                or frame["market"].unique().to_list() != [row.market]
                or frame["contract_unit"].unique().to_list() != [unit]):
            return None
        return old_end, frame, {"start_date": str(chunk_start), "end_date": str(old_end),
            "rows": frame.height, "data_path": str(data_path), "data_sha256": output["sha256"],
            "receipt_path": str(receipt_path), "receipt_sha256": receipt_sha}
    except (OSError, TypeError, ValueError, KeyError, IndexError, pl.exceptions.PolarsError):
        return None  # Missing or changed inputs take the original full query path.


def restore_extended_tail_from_archived_manifest(
    output_dir: Path,
    row: UniverseRow,
    chunks: list[tuple[date, date]],
    *,
    requested_start: date,
    requested_end: date,
    simulation: bool,
    expected_dates: set[date],
    official_dates: set[date] | frozenset[date] | None = None,
) -> bool:
    """Repack a covered archived tail when a delisted contract disappears.

    Contract V2 is a current contract directory, so a delisted symbol can
    disappear even though its already archived history remains valid. When an
    end-date extension changes one or more trailing chunk boundaries and all expected
    public trading dates are covered by the previous sealed tail (or its
    explicit source-gap dates), repack that immutable tail into the new chunk
    instead of relabeling the entire historical symbol as unavailable.
    """

    manifest_path = output_dir / "symbols" / f"{row.symbol}.manifest.json"
    archived = _read_json(manifest_path)
    if archived is None or not (
        archived.get("schema_version") == MANIFEST_SCHEMA_VERSION
        and archived.get("source") == SOURCE_NAME
        and archived.get("storage_frequency") == STORAGE_FREQUENCY
        and archived.get("simulation") is simulation
        and archived.get("symbol") == row.symbol
        and archived.get("requested_start") == requested_start.isoformat()
    ):
        return False
    old_chunks = archived.get("chunks", [])
    if not old_chunks or not chunks:
        return False
    current_reference_dates = (
        _positive_volume_dates(row.base_path, requested_start, requested_end)
        if source_is_file(row.base_path)
        else set()
    )
    if official_dates is not None:
        current_reference_dates &= set(official_dates)
    if not source_is_file(row.base_path) or expected_dates != current_reference_dates:
        return False
    reference_receipt = {"path": str(row.base_path), "size": row.base_path.stat().st_size,
                         "sha256": _sha256(row.base_path)}
    missing = [
        (start, end)
        for start, end in chunks
        if not minute_receipt_valid(
            minute_chunk_paths(output_dir, row.symbol, start, end)[1],
            symbol=row.symbol,
            start=start,
            end=end,
            simulation=simulation,
            required_dates={d for d in expected_dates if start <= d <= end},
        )
    ]
    if not missing or missing != chunks[-len(missing):]:
        return False
    new_start, new_end = missing[0]
    old_tail = old_chunks[-1]
    old_start = date.fromisoformat(str(old_tail.get("start_date")))
    old_end = date.fromisoformat(str(old_tail.get("end_date")))
    if not (
        old_start <= new_start
        and old_end < new_end
        and old_tail.get("status") in {"ok", "source_gap"}
        and old_tail.get("data_path")
    ):
        return False
    old_path = Path(str(old_tail["data_path"]))
    if not source_is_file(old_path) or _sha256(old_path) != str(
        old_tail.get("data_sha256", "")
    ):
        return False
    old_receipt = old_path.with_suffix(".receipt.json")
    old_proof = _read_json(old_receipt) or {}
    if (not minute_receipt_valid(old_receipt, symbol=row.symbol, start=old_start,
                                end=old_end, simulation=simulation)
            or Path(str((old_proof.get("output_receipt") or {}).get("path", ""))).resolve() != old_path.resolve()):
        return False
    frame = read_source_parquet(old_path).filter(
        (pl.col("date") >= pl.lit(old_start)) & (pl.col("date") <= pl.lit(old_end))
    )
    returned = set(frame["date"].to_list()) if frame.height else set()
    source_gaps = {
        date.fromisoformat(str(value)) for value in old_tail.get("source_gap_dates", [])
    }
    expected_tail = {value for value in expected_dates if new_start <= value <= requested_end}
    if not expected_tail.issubset(returned | source_gaps):
        return False
    units = frame["contract_unit"].unique().to_list() if frame.height else []
    if len(units) != 1 or not math.isfinite(float(units[0])) or float(units[0]) <= 0:
        return False
    unit = float(units[0])
    if (_sha256(old_path) != old_tail['data_sha256']
            or _sha256(row.base_path) != reference_receipt['sha256']):
        return False
    # Reuse the same single-tail implementation for each trailing bucket.
    # Later buckets may be empty only because the independently observed public
    # reference contains no required positive-volume session there. This does
    # not assert an official halt, a provider no-data response or a fake bar.
    for new_start, new_end in missing:
        selected = frame.filter((pl.col('date') >= new_start) & (pl.col('date') <= new_end))
        expected_part = {d for d in expected_dates if new_start <= d <= new_end}
        _write_restored_tail(output_dir, row, selected, start=new_start, end=new_end,
            unit=unit, expected_dates=expected_part, source_gaps=source_gaps,
            old_path=old_path, old_proof=old_proof, simulation=simulation,
            reference_receipt=reference_receipt)
    return True


def _write_restored_tail(output_dir, row, frame, *, start, end, unit, expected_dates,
                         source_gaps, old_path, old_proof, simulation, reference_receipt):
    new_start, new_end = start, end
    returned = set(frame['date'].to_list())
    expected_tail = expected_dates
    audit = validate_minute_kbars(
        frame,
        symbol=row.symbol,
        start=new_start,
        end=new_end,
    )
    data_path, receipt_path = minute_chunk_paths(
        output_dir, row.symbol, new_start, new_end
    )
    output_receipt = _write_minute_parquet(frame, data_path) if frame.height else None
    gap_dates = [value.isoformat() for value in sorted(source_gaps & expected_tail)]
    receipt_status = "source_gap" if gap_dates else ("ok" if frame.height else "empty")
    _atomic_write_json(
        receipt_path,
        {
            "schema_version": RECEIPT_SCHEMA_VERSION,
            "source": SOURCE_NAME,
            "storage_frequency": STORAGE_FREQUENCY,
            "simulation": simulation,
            "symbol": row.symbol,
            "name": row.name,
            "market": row.market,
            "security_type": row.security_type,
            "contract_unit": unit,
            "start_date": new_start.isoformat(),
            "end_date": new_end.isoformat(),
            "status": receipt_status,
            "rows": frame.height,
            "sessions": audit["sessions"],
            "first_ts": audit["first_ts"],
            "last_ts": audit["last_ts"],
            "expected_positive_volume_sessions": len(expected_tail),
            "returned_dates": [value.isoformat() for value in sorted(returned)],
            "query_performed": False,
            "query_skipped_reason": "archived_delisted_contract_tail_repacked",
            "restored_from": str(old_path),
            "restored_source_receipt": old_proof["output_receipt"],
            "expected_reference_receipt": reference_receipt,
            "underlying_data_method": old_proof.get("underlying_data_method", "provider_kbars"),
            "raw_tick_sources": old_proof.get("raw_tick_sources", []),
            "contract_resolution": old_proof.get("contract_resolution", "archived_contract"),
            "historical_unit_reference": old_proof.get("historical_unit_reference"),
            "zero_placeholder_rows_dropped": 0,
            "negative_correction_rows_dropped": 0,
            "out_of_session_rows_dropped": 0,
            "outside_reference_date_rows_dropped": 0,
            "single_day_fallback_queries": 0,
            "source_gap_dates": gap_dates,
            "audit": audit,
            "output_receipt": output_receipt,
            "downloaded_at_utc": datetime.now(timezone.utc)
            .replace(microsecond=0)
            .isoformat(),
        },
    )


def _write_run_summary(
    output_dir: Path,
    *,
    args: argparse.Namespace,
    selected: list[UniverseRow],
    results: list[SymbolResult],
    traffic: tuple[int, int] | None,
    stopped_for_traffic: bool,
    stopped_for_market_hours: bool,
    counters: dict[str, int],
    rate: dict[str, float | int],
    fatal_error: str,
    stopped_for_schedule: bool = False,
    traffic_sample_unavailable: bool = False,
) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    strict_complete = len(results) == len(selected) and all(
        item.status == "complete" for item in results
    )
    collection_complete = len(results) == len(selected) and all(
        item.status in {"complete", "complete_with_source_gaps", "contract_unavailable"}
        for item in results
    )
    # An interrupted extension is run progress, not a new canonical catalog.
    # Keep the last terminal summary/report published until the full selected
    # universe reaches a terminal state for the new requested end date.
    report_path = output_dir / (
        "download_report.csv" if collection_complete else "latest_run_report.csv"
    )
    if results:
        pl.DataFrame([asdict(item) for item in results]).sort("symbol").write_csv(
            report_path
        )
    else:
        pl.DataFrame(
            schema={name: pl.String for name in SymbolResult.__dataclass_fields__}
        ).write_csv(report_path)
    summary_path = output_dir / (
        "download_summary.json" if collection_complete else "latest_run_summary.json"
    )
    _atomic_write_json(
        summary_path,
        {
            "schema_version": 1,
            "source": SOURCE_NAME,
            "storage_frequency": STORAGE_FREQUENCY,
            "start_date": str(args.start_date),
            "end_date": str(args.end_date),
            "official_calendar_root": str(
                getattr(args, "resolved_calendar_root", "")
            ),
            "official_calendar_sha256": str(
                getattr(args, "official_calendar_sha256", "")
            ),
            "chunk_days": int(args.chunk_days),
            "simulation": bool(args.simulation),
            "workers": int(args.workers),
            "requests_per_second_limit": float(args.requests_per_second),
            "quote_limit_requests": SHIOAJI_QUOTE_LIMIT_REQUESTS,
            "quote_limit_window_seconds": SHIOAJI_QUOTE_LIMIT_WINDOW_SECONDS,
            "api_requests_started_this_run": int(rate["total_requests"]),
            "observed_request_start_rps": float(rate["overall_rps"]),
            "processed_chunks_this_run": int(counters["processed_chunks"]),
            "queried_chunks_this_run": int(counters["queried_chunks"]),
            "skipped_empty_chunks_this_run": int(counters["skipped_empty_chunks"]),
            "selected_symbols": len(selected),
            "reported_symbols": len(results),
            "complete_symbols": sum(x.status == "complete" for x in results),
            "complete_with_source_gap_symbols": sum(
                x.status == "complete_with_source_gaps" for x in results
            ),
            "contract_unavailable_symbols": sum(
                x.status == "contract_unavailable" for x in results
            ),
            "failed_symbols": sum(x.status == "failed" for x in results),
            "partial_symbols": sum(x.status == "partial" for x in results),
            "selected_coverage_complete": strict_complete,
            "resumable_collection_complete": collection_complete,
            "published_terminal_catalog": collection_complete,
            "stopped_for_traffic": stopped_for_traffic,
            "traffic_sample_unavailable": traffic_sample_unavailable,
            "stopped_for_market_hours": stopped_for_market_hours,
            "stopped_for_schedule": bool(stopped_for_schedule and not collection_complete),
            "scheduled_stop_at": getattr(args, "stop_at", None),
            "fatal_error": fatal_error or None,
            "traffic_used_bytes": traffic[0] if traffic else None,
            "traffic_limit_bytes": traffic[1] if traffic else None,
            "report_path": str(report_path),
            "written_at_utc": datetime.now(timezone.utc)
            .replace(microsecond=0)
            .isoformat(),
        },
    )
    return summary_path


def _write_preflight_stop(
    output_dir: Path,
    *,
    args: argparse.Namespace,
    selected: list[UniverseRow],
    message: str,
    state: str,
) -> Path:
    """Persist a truthful zero-request receipt for a preflight schedule stop."""

    if state not in {"stopped_for_market_hours", "stopped_for_schedule"}:
        raise ValueError(f"unsupported preflight stop state: {state}")

    counters = {
        "processed_chunks": 0,
        "queried_chunks": 0,
        "skipped_empty_chunks": 0,
    }
    rate = {"total_requests": 0, "overall_rps": 0.0}
    summary_path = _write_run_summary(
        output_dir,
        args=args,
        selected=selected,
        results=[],
        traffic=None,
        stopped_for_traffic=False,
        stopped_for_market_hours=state == "stopped_for_market_hours",
        stopped_for_schedule=state == "stopped_for_schedule",
        counters=counters,
        rate=rate,
        fatal_error="",
    )
    _atomic_write_json(
        output_dir / "progress.json",
        {
            "schema_version": 2,
            "state": state,
            "parallel_workers": int(args.workers),
            "requests_per_second_limit": float(args.requests_per_second),
            "selected_symbols": len(selected),
            "reported_symbols": 0,
            "processed_chunks_this_run": 0,
            "queried_chunks_this_run": 0,
            "skipped_empty_chunks_this_run": 0,
            "api_requests_started_this_run": 0,
            "observed_request_start_rps": 0.0,
            "request_window_rps": 0.0,
            "elapsed_seconds": 0.0,
            "traffic_used_bytes": None,
            "traffic_limit_bytes": None,
            "fatal_error": None,
            "stop_reason": message,
            "updated_at_utc": datetime.now(timezone.utc)
            .replace(microsecond=0)
            .isoformat(),
        },
    )
    return summary_path


def _write_market_hours_stop(
    output_dir: Path,
    *,
    args: argparse.Namespace,
    selected: list[UniverseRow],
    message: str,
) -> Path:
    return _write_preflight_stop(
        output_dir,
        args=args,
        selected=selected,
        message=message,
        state="stopped_for_market_hours",
    )


def _partial_symbol_result(
    row: UniverseRow,
    chunks: list[tuple[date, date]],
    *,
    completed: int,
    message: str,
) -> SymbolResult:
    return SymbolResult(
        symbol=row.symbol,
        status="partial",
        chunks_total=len(chunks),
        chunks_complete=completed,
        source_minute_rows=0,
        daily_rows=0,
        first_date=None,
        last_date=None,
        output_path="",
        message=message,
    )


def _download_symbol(
    api: Any,
    contracts_by_code: dict[str, Any],
    row: UniverseRow,
    *,
    symbol_index: int,
    selected_count: int,
    worker_index: int,
    args: argparse.Namespace,
    start: date,
    end: date,
    chunks: list[tuple[date, date]],
    limiter: SharedRequestRateLimiter,
    host_rate_limiter: SharedRateLimiter,
    counters: SharedDownloadCounters,
    traffic_guard: SharedTrafficBudgetGuard,
    stop_event: Any,
    stopped_for_traffic: Any,
    stopped_for_market_hours: Any,
) -> SymbolResult:
    completed = 0
    try:
        official_raw = getattr(args, "official_session_dates", None)
        official_dates = set(official_raw) if official_raw is not None else None
        expected_all = _positive_volume_dates(row.base_path, start, end)
        if official_dates is not None:
            expected_all &= official_dates
        provisional_all = provisional_publication_tail_dates(
            row.base_path,
            start=start,
            end=end,
            expected_dates=expected_all,
            official_dates=official_dates,
        )
        sealed_result = completed_symbol_manifest_result(
            args.output_dir,
            row,
            chunks,
            requested_start=start,
            requested_end=end,
            simulation=bool(args.simulation),
            expected_dates=expected_all,
        )
        retry_source_gaps = bool(getattr(args, "retry_source_gaps", False))
        if (sealed_result is not None and not (
            retry_source_gaps and sealed_result.status == "complete_with_source_gaps"
        )):
            return sealed_result
        expected_sorted = sorted(expected_all)
        pending_chunks = []
        for index, (chunk_start, chunk_end) in enumerate(chunks, start=1):
            data_path, receipt_path = minute_chunk_paths(args.output_dir, row.symbol, chunk_start, chunk_end)
            expected_dates = set(expected_sorted[bisect_left(expected_sorted, chunk_start):
                                                 bisect_right(expected_sorted, chunk_end)])
            previous = _verified_minute_receipt(
                receipt_path,
                symbol=row.symbol,
                start=chunk_start,
                end=chunk_end,
                simulation=bool(args.simulation),
                required_dates=expected_dates,
            )
            if previous is not None and not (retry_source_gaps and previous.get("source_gap_dates")):
                completed += 1
            else:
                pending_chunks.append((index, chunk_start, chunk_end, data_path, receipt_path, expected_dates, previous))
        if not pending_chunks:
            return _write_symbol_manifest(
                args.output_dir,
                row,
                chunks,
                requested_start=start,
                requested_end=end,
                simulation=bool(args.simulation),
            )
        query_candidate_dates = expected_all | provisional_all
        contract: Any | None = None
        unit = 0.0
        contract_message = ""
        if query_candidate_dates:
            contract, unit, contract_message = contract_for_stock_symbol(
                api, row, contracts_by_code
            )
            historical_unit = getattr(args, "historical_stock_units", {}).get(row.symbol)
            if contract_message == "stock_contract_not_found" and historical_unit is not None:
                contract, unit, contract_message = historical_stock_identity(row, historical_unit)
        if query_candidate_dates and contract is None:
            if retry_source_gaps and sealed_result is not None:
                _emit_worker_log(
                    f"[shioaji-minute] worker={worker_index} symbol={row.symbol} "
                    "status=source_gap_retry_skipped_contract_unavailable"
                )
                return sealed_result
            restored = restore_extended_tail_from_archived_manifest(
                args.output_dir,
                row,
                chunks,
                requested_start=start,
                requested_end=end,
                simulation=bool(args.simulation),
                expected_dates=expected_all,
                official_dates=official_dates,
            )
            if restored:
                _emit_worker_log(
                    f"[shioaji-minute] worker={worker_index} symbol={row.symbol} "
                    f"symbol_index={symbol_index}/{selected_count} "
                    "status=archived_delisted_tail_repacked"
                )
                return _write_symbol_manifest(
                    args.output_dir,
                    row,
                    chunks,
                    requested_start=start,
                    requested_end=end,
                    simulation=bool(args.simulation),
                )
            _emit_worker_log(
                f"[shioaji-minute] worker={worker_index} symbol={row.symbol} "
                f"symbol_index={symbol_index}/{selected_count} "
                f"status=contract_unavailable reason={contract_message}"
            )
            return SymbolResult(
                symbol=row.symbol,
                status="contract_unavailable",
                chunks_total=len(chunks),
                chunks_complete=completed,
                source_minute_rows=0,
                daily_rows=0,
                first_date=None,
                last_date=None,
                output_path="",
                message=contract_message,
            )

        def acquire_request_slot() -> None:
            limiter.acquire(stop_event)
            host_rate_limiter.wait()
            if stop_event.is_set():
                raise DownloadStopRequested("scheduled or global stop requested")

        for chunk_index, chunk_start, chunk_end, data_path, receipt_path, expected_dates, old_receipt in pending_chunks:
            provisional_dates = {
                value for value in provisional_all if chunk_start <= value <= chunk_end
            }
            retry_gap_chunk = bool(
                retry_source_gaps and old_receipt
                and old_receipt.get("source_gap_dates")
            )
            retained_gap_dates = (
                {date.fromisoformat(str(value)) for value in old_receipt["source_gap_dates"]}
                if retry_gap_chunk and old_receipt else set()
            )
            retry_days = retained_gap_dates
            if stop_event.is_set():
                raise DownloadStopRequested("another worker requested a global stop")
            if _taiwan_market_hours_now() and not args.allow_market_hours:
                raise MarketHoursReached(
                    "Taiwan market-hours safety window reached; "
                    "resume after 14:30 Asia/Taipei"
                )
            query_performed = bool(retry_days if retry_gap_chunk else expected_dates or provisional_dates)
            incremental_prefix = None
            requested_from = chunk_start
            if query_performed:
                traffic_guard.check(api)
                assert contract is not None
                query_options = {
                    "contract_unit": unit,
                    "timeout_ms": int(args.timeout_ms),
                    "retries": int(args.retries),
                    "retry_backoff": float(args.retry_backoff),
                    "request_started": acquire_request_slot,
                    "tick_fallback_root": (
                        args.output_dir / "raw_tick_recovery"
                        if getattr(args, "fallback_missing_kbars_to_ticks", False) else None
                    ),
                    "max_traffic_fraction": float(args.max_traffic_fraction),
                }
                if retry_gap_chunk:
                    frame, query_audit = query_source_gap_dates(
                        api, contract, row, missing_dates=retry_days,
                        **query_options,
                    )
                else:
                    prefix = None
                    if not retry_source_gaps and chunk_end == end:
                        prefix = _verified_incremental_minute_prefix(args.output_dir, row,
                            requested_start=start, chunk_start=chunk_start, chunk_end=chunk_end,
                            simulation=bool(args.simulation), unit=unit,
                            candidate_dates=expected_dates | provisional_dates)
                    if prefix is not None:
                        prefix_end, prefix_frame, incremental_prefix = prefix
                        requested_from = prefix_end + timedelta(days=1)
                    frame, query_audit = query_minute_chunk(
                        api, contract, row, start=requested_from, end=chunk_end,
                        expected_dates={day for day in expected_dates if day >= requested_from},
                        provisional_dates={day for day in provisional_dates if day >= requested_from},
                        **query_options,
                    )
                    if prefix is not None:
                        # The old prefix and the newly queried dates are disjoint.
                        frame = pl.concat([prefix_frame, frame.select(prefix_frame.columns)]) if frame.height else prefix_frame
                        if query_audit.get("underlying_data_method") == "observed_ticks_aggregated_to_right_labelled_1m":
                            query_audit["underlying_data_method"] = "mixed_provider_kbars_and_observed_ticks"
                if contract_message == "explicit_public_historical_identity_read_only_v1":
                    validate_historical_unit_amount(frame, unit)
                if retry_gap_chunk and old_receipt is not None:
                    old_frame = (
                        read_source_parquet(data_path) if int(old_receipt.get("rows", 0)) else frame.head(0)
                    )
                    new_frame = frame
                    frame = merge_retried_source_gap_chunk(old_frame, frame)
                    old_method = old_receipt.get("underlying_data_method", "provider_kbars")
                    new_method = query_audit.get("underlying_data_method", "provider_kbars")
                    tick_methods = {
                        "observed_ticks_aggregated_to_right_labelled_1m",
                        "mixed_provider_kbars_and_observed_ticks",
                    }
                    provider_methods = {
                        "provider_kbars", "mixed_provider_kbars_and_observed_ticks",
                    }
                    has_tick = (
                        (old_frame.height > 0 and old_method in tick_methods)
                        or (new_frame.height > 0 and new_method in tick_methods)
                    )
                    has_provider = (
                        (old_frame.height > 0 and old_method in provider_methods)
                        or (new_frame.height > 0 and new_method in provider_methods)
                    )
                    query_audit["underlying_data_method"] = (
                        "mixed_provider_kbars_and_observed_ticks" if has_tick and has_provider
                        else "observed_ticks_aggregated_to_right_labelled_1m" if has_tick
                        else "provider_kbars"
                    )
                    sources = list(old_receipt.get("raw_tick_sources", []))
                    sources.extend(query_audit.get("raw_tick_sources", []))
                    query_audit["raw_tick_sources"] = list({
                        str(source["path"]): source for source in sources
                    }.values())
                    returned_after_merge = set(frame["date"].to_list()) if frame.height else set()
                    query_audit["source_gap_dates"] = unresolved_source_gap_dates_after_retry(
                        current_expected_dates=expected_dates,
                        retained_gap_dates=retained_gap_dates,
                        returned_dates=returned_after_merge,
                    )
            else:
                # The current public daily panel is a query-planning reference,
                # not proof that the broker has no bar. Older broker gaps are
                # retried above even if the reference later loses those days.
                frame = pl.DataFrame()
                query_audit = {
                    "zero_placeholder_rows_dropped": 0,
                    "negative_correction_rows_dropped": 0,
                    "out_of_session_rows_dropped": 0,
                    "outside_reference_date_rows_dropped": 0,
                    "single_day_fallback_queries": 0,
                    "source_gap_dates": [],
                }
            audit = validate_minute_kbars(
                frame,
                symbol=row.symbol,
                start=chunk_start,
                end=chunk_end,
            )
            returned_dates = sorted(
                value.isoformat()
                for value in (set(frame["date"].to_list()) if frame.height else set())
            )
            output_receipt = (
                _write_minute_parquet(frame, data_path) if frame.height else None
            )
            source_gap_dates = list(query_audit["source_gap_dates"])
            receipt_status = (
                "source_gap"
                if source_gap_dates
                else ("ok" if frame.height else "empty")
            )
            _atomic_write_json(
                receipt_path,
                {
                    "schema_version": RECEIPT_SCHEMA_VERSION,
                    "source": SOURCE_NAME,
                    "storage_frequency": STORAGE_FREQUENCY,
                    "simulation": bool(args.simulation),
                    "symbol": row.symbol,
                    "name": row.name,
                    "market": row.market,
                    "security_type": row.security_type,
                    "contract_unit": unit,
                    "contract_resolution": contract_message or "current_contract_directory",
                    "historical_unit_reference": (
                        {"unit_source": "explicit_independently_verified_board_unit",
                         "public_history_path": str(row.base_path.resolve()),
                         "public_history_sha256": _sha256(row.base_path)}
                        if contract_message == "explicit_public_historical_identity_read_only_v1"
                        else None
                    ),
                    "start_date": chunk_start.isoformat(),
                    "end_date": chunk_end.isoformat(),
                    "status": receipt_status,
                    "rows": frame.height,
                    "sessions": audit["sessions"],
                    "first_ts": audit["first_ts"],
                    "last_ts": audit["last_ts"],
                    "expected_positive_volume_sessions": len(expected_dates),
                    "public_positive_volume_reference": (
                        {
                            "path": str(row.base_path),
                            "sha256": _sha256(row.base_path),
                            "expected_dates": [
                                day.isoformat() for day in sorted(expected_dates)
                            ],
                            "retained_broker_gap_dates": [
                                day.isoformat() for day in sorted(retained_gap_dates)
                            ],
                        }
                        if source_gap_dates else None
                    ),
                    "provisional_publication_tail_dates": [
                        value.isoformat() for value in sorted(provisional_dates)
                    ],
                    "discovered_provisional_dates": sorted(
                        set(returned_dates)
                        & {value.isoformat() for value in provisional_dates}
                    ),
                    "returned_dates": returned_dates,
                    "query_performed": query_performed,
                    **({"incremental_source_prefix": incremental_prefix,
                        "source_query_start_date": requested_from.isoformat()}
                       if incremental_prefix is not None else {}),
                    "query_skipped_reason": (
                        None if query_performed else "no_public_positive_volume_session"
                    ),
                    "zero_placeholder_rows_dropped": int(
                        query_audit["zero_placeholder_rows_dropped"]
                    ),
                    "negative_correction_rows_dropped": int(
                        query_audit["negative_correction_rows_dropped"]
                    ),
                    "out_of_session_rows_dropped": int(
                        query_audit["out_of_session_rows_dropped"]
                    ),
                    "outside_reference_date_rows_dropped": int(
                        query_audit["outside_reference_date_rows_dropped"]
                    ),
                    "single_day_fallback_queries": int(
                        query_audit.get("single_day_fallback_queries", 0)
                    ),
                    "tick_fallback_queries": int(query_audit.get("tick_fallback_queries", 0)),
                    "underlying_data_method": query_audit.get("underlying_data_method", "provider_kbars"),
                    "raw_tick_sources": query_audit.get("raw_tick_sources", []),
                    "source_gap_dates": source_gap_dates,
                    "audit": audit,
                    "output_receipt": output_receipt,
                    "downloaded_at_utc": datetime.now(timezone.utc)
                    .replace(microsecond=0)
                    .isoformat(),
                },
            )
            completed += 1
            chunk_counts = counters.record_chunk(query_performed=query_performed)
            rate = limiter.snapshot()
            _emit_worker_log(
                f"[shioaji-minute] worker={worker_index} symbol={row.symbol} "
                f"symbol_index={symbol_index}/{selected_count} "
                f"chunk={chunk_index}/{len(chunks)} rows={frame.height} "
                f"api_queried={str(query_performed).lower()} "
                f"source_gaps={len(source_gap_dates)} "
                f"queried={chunk_counts['queried_chunks']} "
                f"skipped_empty={chunk_counts['skipped_empty_chunks']} "
                f"api_requests={rate['total_requests']} "
                f"request_rps={float(rate['overall_rps']):.3f} "
                f"window_rps={float(rate['window_rps']):.3f}"
            )
            if query_performed and float(args.request_interval) > 0.0:
                time.sleep(float(args.request_interval))
        return _write_symbol_manifest(
            args.output_dir,
            row,
            chunks,
            requested_start=start,
            requested_end=end,
            simulation=bool(args.simulation),
        )
    except (TrafficBudgetReached, TrafficUsageUnavailable) as exc:
        exhausted = isinstance(exc, TrafficBudgetReached)
        stopped_for_traffic.value = int(exhausted) or 2
        stop_event.set()
        _emit_worker_log(
            f"[shioaji-minute] worker={worker_index} symbol={row.symbol} "
            f"symbol_index={symbol_index}/{selected_count} "
            f"status={'stopped_for_traffic' if exhausted else 'traffic_sample_unavailable'} reason={exc}"
        )
        return _partial_symbol_result(
            row, chunks, completed=completed, message=str(exc)
        )
    except MarketHoursReached as exc:
        stopped_for_market_hours.value = 1
        stop_event.set()
        _emit_worker_log(
            f"[shioaji-minute] worker={worker_index} symbol={row.symbol} "
            f"symbol_index={symbol_index}/{selected_count} "
            f"status=stopped_for_market_hours reason={exc}"
        )
        return _partial_symbol_result(
            row, chunks, completed=completed, message=str(exc)
        )
    except DownloadStopRequested as exc:
        return _partial_symbol_result(
            row, chunks, completed=completed, message=str(exc)
        )
    except Exception as exc:
        _emit_worker_log(
            f"[shioaji-minute] worker={worker_index} symbol={row.symbol} "
            f"symbol_index={symbol_index}/{selected_count} "
            f"status=failed error={type(exc).__name__}: {exc}"
        )
        return SymbolResult(
            symbol=row.symbol,
            status="failed",
            chunks_total=len(chunks),
            chunks_complete=completed,
            source_minute_rows=0,
            daily_rows=0,
            first_date=None,
            last_date=None,
            output_path="",
            message=f"{type(exc).__name__}: {exc}",
        )


def _initialize_minute_worker(api, *, api_key, secret_key, worker_index, receive_window_ms):
    """Time authentication separately from contracts, with no secret logging.

    Let the existing owner release the session and retry a failed run. Do not
    add concurrent logins or treat a larger signature window as a data receipt.
    """
    if type(receive_window_ms) is not int or receive_window_ms <= 0:
        raise ValueError("login receive window must be a positive integer in milliseconds")
    started = time.monotonic()
    try:
        api.login(api_key=api_key, secret_key=secret_key, subscribe_trade=False,
                  receive_window=receive_window_ms)
    except Exception as exc:
        kind = "signature_timeout" if "Sign data is timeout" in str(exc) else "login_failed"
        _emit_worker_log(
            f"[shioaji-minute] worker={worker_index} phase=login status=failed "
            f"elapsed_ms={(time.monotonic() - started) * 1000:.3f} "
            f"receive_window_ms={receive_window_ms} failure_kind={kind} error_type={type(exc).__name__}"
        )
        raise
    _emit_worker_log(
        f"[shioaji-minute] worker={worker_index} phase=login status=ok "
        f"elapsed_ms={(time.monotonic() - started) * 1000:.3f} receive_window_ms={receive_window_ms}"
    )
    started = time.monotonic()
    contracts = stock_contract_map(api)
    _emit_worker_log(
        f"[shioaji-minute] worker={worker_index} phase=contracts status=ok "
        f"elapsed_ms={(time.monotonic() - started) * 1000:.3f} stock_contracts={len(contracts)}"
    )
    return contracts


def _parallel_download_worker(
    worker_index: int,
    args: argparse.Namespace,
    start: date,
    end: date,
    chunks: list[tuple[date, date]],
    selected_count: int,
    task_queue: Any,
    result_queue: Any,
    error_queue: Any,
    ready_barrier: Any,
    start_event: Any,
    stop_event: Any,
    init_failures: Any,
    runtime_failures: Any,
    stopped_for_traffic: Any,
    stopped_for_market_hours: Any,
    limiter: SharedRequestRateLimiter,
    counters: SharedDownloadCounters,
    traffic_guard: SharedTrafficBudgetGuard,
) -> None:
    api: Any | None = None
    contracts_by_code: dict[str, Any] = {}
    host_rate_limiter = SharedRateLimiter(
        1.0 / DEFAULT_REQUESTS_PER_SECOND,
        name="shioaji_quote_query",
    )
    init_error = ""
    try:
        if not stop_event.is_set():
            import shioaji as sj

            api_key = os.environ.get("SHIOAJI_API_KEY", "").strip()
            secret_key = os.environ.get("SHIOAJI_SECRET_KEY", "").strip()
            api = sj.Shioaji(simulation=bool(args.simulation))
            api.set_event_callback(lambda _code, _event_code, _info, _event: None)
            contracts_by_code = _initialize_minute_worker(
                api, api_key=api_key, secret_key=secret_key, worker_index=worker_index,
                receive_window_ms=getattr(args, "login_receive_window_ms", 30_000),
            )
            _emit_worker_log(
                f"[shioaji-minute] worker={worker_index} login=ok "
                f"stock_contracts={len(contracts_by_code)}"
            )
    except Exception as exc:
        init_error = f"worker={worker_index} {type(exc).__name__}: {exc}"
        with init_failures.get_lock():
            init_failures.value += 1
        error_queue.put(("init", init_error))
    try:
        ready_barrier.wait(timeout=120.0)
        start_event.wait()
        if init_error or stop_event.is_set():
            return
        while not stop_event.is_set():
            task = task_queue.get()
            if task is None:
                break
            symbol_index, row = task
            result = _download_symbol(
                api,
                contracts_by_code,
                row,
                symbol_index=int(symbol_index),
                selected_count=selected_count,
                worker_index=worker_index,
                args=args,
                start=start,
                end=end,
                chunks=chunks,
                limiter=limiter,
                host_rate_limiter=host_rate_limiter,
                counters=counters,
                traffic_guard=traffic_guard,
                stop_event=stop_event,
                stopped_for_traffic=stopped_for_traffic,
                stopped_for_market_hours=stopped_for_market_hours,
            )
            result_queue.put((int(symbol_index), result))
    except Exception as exc:
        message = f"worker={worker_index} {type(exc).__name__}: {exc}"
        with runtime_failures.get_lock():
            runtime_failures.value += 1
        error_queue.put(("runtime", message))
        stop_event.set()
    finally:
        if api is not None:
            try:
                api.logout()
            except Exception:
                pass


def _run(args: argparse.Namespace) -> None:
    stop_at = datetime.fromisoformat(args.stop_at) if args.stop_at else None
    if stop_at is not None and stop_at.tzinfo is None:
        raise ValueError("--stop-at must contain a timezone offset")
    start = date.fromisoformat(str(args.start_date))
    end = date.fromisoformat(str(args.end_date))
    if start < SHIOAJI_STOCK_HISTORY_START:
        raise ValueError(
            f"Shioaji stock history starts at {SHIOAJI_STOCK_HISTORY_START}; got {start}"
        )
    if start > end:
        raise ValueError("--start-date must not be after --end-date")
    if not 1 <= int(args.chunk_days) <= MAX_KBAR_QUERY_DAYS:
        raise ValueError("--chunk-days must be between 1 and 30")
    if not 1 <= int(args.workers) <= SHIOAJI_MAX_CONNECTIONS:
        raise ValueError(f"--workers must be between 1 and {SHIOAJI_MAX_CONNECTIONS}")
    if not 0.0 < float(args.requests_per_second) <= DEFAULT_REQUESTS_PER_SECOND:
        raise ValueError(
            "--requests-per-second must be positive and no greater than "
            f"{DEFAULT_REQUESTS_PER_SECOND:g}"
        )
    if args.retry_source_gaps and not args.all_symbols:
        raise ValueError("--retry-source-gaps requires --all-symbols")
    if float(args.request_interval) < 0.0:
        raise ValueError("--request-interval must be nonnegative")
    if float(args.traffic_check_interval) <= 0.0:
        raise ValueError("--traffic-check-interval must be positive")
    validate_historical_traffic_fraction(args.max_traffic_fraction)

    universe = _load_universe(args.base_stock_root)
    selected = select_universe(
        universe,
        symbols=str(args.symbols),
        universe_csv=args.universe_csv,
        all_symbols=bool(args.all_symbols),
        max_symbols=int(args.max_symbols),
    )
    args.historical_stock_units = historical_stock_units(args.historical_stock_unit, selected)
    from downloader.download_tw_public_data import _validated_taiex_session_dates

    calendar_root = args.calendar_root or args.base_stock_root.parent
    official_sessions, calendar_sha256 = _validated_taiex_session_dates(
        calendar_root,
        # A single-day publication-lag repair needs the preceding reference
        # session to prove its provisional tail. Keep that calendar context;
        # the actual request/chunk range remains exactly start..end.
        max(SHIOAJI_STOCK_HISTORY_START, start - timedelta(days=14)),
        end,
    )
    if not any(start <= day <= end for day in official_sessions):
        raise RuntimeError("receipt-backed official calendar has no selected sessions")
    args.resolved_calendar_root = str(calendar_root.resolve())
    args.official_calendar_sha256 = calendar_sha256
    args.official_session_dates = frozenset(official_sessions)
    chunks = list(iter_date_chunks(start, end, int(args.chunk_days)))
    if args.dry_run:
        api_query_chunks = 0
        for row in selected:
            expected_dates = _positive_volume_dates(row.base_path, start, end)
            expected_dates &= set(args.official_session_dates)
            expected_dates |= provisional_publication_tail_dates(
                row.base_path, start=start, end=end, expected_dates=expected_dates,
                official_dates=args.official_session_dates,
            )
            api_query_chunks += len(
                {
                    (value - start).days // int(args.chunk_days)
                    for value in expected_dates
                    if start <= value <= end
                }
            )
        print(
            f"[shioaji-minute] dry_run symbols={len(selected)} "
            f"receipt_chunks={len(selected) * len(chunks)} "
            f"api_query_chunks={api_query_chunks} range={start}..{end} "
            f"workers={int(args.workers)} "
            f"requests_per_second={float(args.requests_per_second):g} "
            f"output={args.output_dir}",
            flush=True,
        )
        return
    if _taiwan_market_hours_now() and not args.allow_market_hours:
        message = (
            "Refusing historical minute backfill during Taiwan market hours "
            "(07:45-14:31 live-priority window)."
        )
        summary_path = _write_market_hours_stop(
            args.output_dir,
            args=args,
            selected=selected,
            message=message,
        )
        print(
            f"[shioaji-minute] status=stopped_for_market_hours "
            f"api_requests=0 summary={summary_path}",
            flush=True,
        )
        raise RuntimeError(message)
    if stop_at is not None and datetime.now(TAIPEI) >= stop_at:
        summary_path = _write_preflight_stop(
            args.output_dir,
            args=args,
            selected=selected,
            message=f"scheduled deadline reached: {stop_at.isoformat()}",
            state="stopped_for_schedule",
        )
        print(
            f"[shioaji-minute] status=stopped_for_schedule "
            f"api_requests=0 summary={summary_path}",
            flush=True,
        )
        return
    api_key = os.environ.get("SHIOAJI_API_KEY", "").strip()
    secret_key = os.environ.get("SHIOAJI_SECRET_KEY", "").strip()
    if not api_key or not secret_key:
        raise RuntimeError(
            "Set SHIOAJI_API_KEY and SHIOAJI_SECRET_KEY locally; credentials "
            "are intentionally not accepted as command-line arguments."
        )

    context = mp.get_context("spawn")
    workers = int(args.workers)
    task_queue = context.Queue()
    result_queue = context.Queue()
    error_queue = context.Queue()
    pending=enumerate(selected,start=1)
    if (args.all_symbols and args.simulation and not args.retry_source_gaps
            and args.output_dir.resolve()==(REPO_ROOT/"data_tw_minute/shioaji_1m").resolve()):
        observed = datetime.now(TAIPEI)
        pending,priority=paper_exposure_queue(selected,REPO_ROOT/"artifacts/live/tw_day_trade_simulation/positions.json",
                                             observed=observed)
        print(f"[shioaji-minute] priority={priority['source']} count={priority['prioritized']}/{priority['selected']}",flush=True)
        pending, recovery_count = prioritize_opening_repair(
            pending, REPO_ROOT / "artifacts/data_repair/shioaji_minute_full/priority" / f"{end}.json",
            target_session=end, observed=observed,
        )
        if recovery_count:
            print(f"[shioaji-minute] priority=requested_session_opening_repair date={end} count={recovery_count}", flush=True)
    for symbol_index, row in pending:
        task_queue.put((symbol_index, row))
    for _ in range(workers):
        task_queue.put(None)

    ready_barrier = context.Barrier(workers + 1)
    start_event = context.Event()
    stop_event = context.Event()
    deadline_reached = threading.Event()
    deadline_timer: threading.Timer | None = None
    if stop_at is not None:
        def request_deadline_stop() -> None:
            deadline_reached.set()
            stop_event.set()

        deadline_timer = threading.Timer(
            max(0.0, (stop_at - datetime.now(TAIPEI)).total_seconds()),
            request_deadline_stop,
        )
        deadline_timer.daemon = True
        deadline_timer.start()
    init_failures = context.Value("i", 0)
    runtime_failures = context.Value("i", 0)
    stopped_for_traffic = context.Value("b", 0)
    stopped_for_market_hours = context.Value("b", 0)
    limiter = SharedRequestRateLimiter(
        context,
        requests_per_second=float(args.requests_per_second),
    )
    counters = SharedDownloadCounters(context)
    traffic_guard = SharedTrafficBudgetGuard(
        context,
        max_fraction=float(args.max_traffic_fraction),
        check_interval_seconds=float(args.traffic_check_interval),
    )
    processes = [
        context.Process(
            target=_parallel_download_worker,
            name=f"shioaji-minute-{worker_index}",
            args=(
                worker_index,
                args,
                start,
                end,
                chunks,
                len(selected),
                task_queue,
                result_queue,
                error_queue,
                ready_barrier,
                start_event,
                stop_event,
                init_failures,
                runtime_failures,
                stopped_for_traffic,
                stopped_for_market_hours,
                limiter,
                counters,
                traffic_guard,
            ),
        )
        for worker_index in range(1, workers + 1)
    ]

    started = time.monotonic()
    result_items: list[tuple[int, SymbolResult]] = []
    error_items: list[tuple[str, str]] = []
    fatal_error = ""
    try:
        for process in processes:
            process.start()
        try:
            ready_barrier.wait(timeout=180.0)
        except Exception as exc:
            fatal_error = f"worker readiness failed: {type(exc).__name__}: {exc}"
            stop_event.set()
        if init_failures.value:
            fatal_error = (
                f"{int(init_failures.value)}/{workers} Shioaji workers "
                "failed login or contract initialization"
            )
            stop_event.set()
        print(
            f"[shioaji-minute] parallel_workers={workers} "
            f"requests_per_second={float(args.requests_per_second):g} "
            f"sliding_window={SHIOAJI_QUOTE_LIMIT_REQUESTS}/"
            f"{SHIOAJI_QUOTE_LIMIT_WINDOW_SECONDS:g}s "
            f"start_allowed={str(not stop_event.is_set()).lower()}",
            flush=True,
        )
        start_event.set()

        while any(process.is_alive() for process in processes):
            try:
                result_items.append(result_queue.get(timeout=0.5))
            except Empty:
                pass
        for process in processes:
            process.join(timeout=5.0)
        while True:
            try:
                result_items.append(result_queue.get_nowait())
            except Empty:
                break
        while True:
            try:
                error_items.append(error_queue.get_nowait())
            except Empty:
                break
        bad_exits = [
            f"{process.name}={process.exitcode}"
            for process in processes
            if process.exitcode not in {0, None}
        ]
        if bad_exits and not fatal_error:
            fatal_error = "worker exits: " + ",".join(bad_exits)
        if runtime_failures.value and not fatal_error:
            fatal_error = (
                f"{int(runtime_failures.value)} parallel worker runtime failure(s)"
            )
        if error_items:
            detail = "; ".join(message for _, message in error_items)
            fatal_error = f"{fatal_error}; {detail}".strip("; ")
    finally:
        if deadline_timer is not None:
            deadline_timer.cancel()
        stop_event.set()
        start_event.set()
        for process in processes:
            if process.is_alive():
                process.join(timeout=10.0)
            if process.is_alive():
                process.terminate()
                process.join(timeout=5.0)

    # A quota stop can leave thousands of unconsumed tasks in the parent-side
    # multiprocessing feeder buffer.  Do not let Queue's interpreter-exit join
    # turn a completed run into a hung systemd service.
    for queue in (task_queue, result_queue, error_queue):
        try:
            queue.cancel_join_thread()
            queue.close()
        except (AttributeError, OSError, ValueError):
            pass

    deduplicated = {int(symbol_index): result for symbol_index, result in result_items}
    results = [deduplicated[index] for index in sorted(deduplicated)]
    incomplete_results = len(results) != len(selected) or any(
        item.status not in {"complete", "complete_with_source_gaps", "contract_unavailable"}
        for item in results
    )
    failed_symbols = [row.symbol for row in results if row.status == "failed"]
    if failed_symbols and not fatal_error:
        fatal_error = f"symbol downloads failed: count={len(failed_symbols)} sample={failed_symbols[:10]}"
    traffic = traffic_guard.last_usage()
    counter_snapshot = counters.snapshot()
    rate_snapshot = limiter.snapshot()
    elapsed_seconds = round(time.monotonic() - started, 3)
    published_summary_path = _write_run_summary(
        args.output_dir,
        args=args,
        selected=selected,
        results=results,
        traffic=traffic,
        stopped_for_traffic=stopped_for_traffic.value == 1,
        stopped_for_market_hours=bool(stopped_for_market_hours.value),
        stopped_for_schedule=deadline_reached.is_set() and incomplete_results,
        counters=counter_snapshot,
        rate=rate_snapshot,
        fatal_error=fatal_error,
        traffic_sample_unavailable=stopped_for_traffic.value == 2,
    )
    state = (
        "failed"
        if fatal_error
        else (
            ("stopped_for_traffic" if stopped_for_traffic.value == 1 else "traffic_sample_unavailable")
            if stopped_for_traffic.value
            else (
                "stopped_for_market_hours"
                if stopped_for_market_hours.value
                else (
                    "stopped_for_schedule"
                    if deadline_reached.is_set() and incomplete_results
                    else "finished"
                )
            )
        )
    )
    _atomic_write_json(
        args.output_dir / "progress.json",
        {
            "schema_version": 2,
            "state": state,
            "parallel_workers": workers,
            "requests_per_second_limit": float(args.requests_per_second),
            "selected_symbols": len(selected),
            "reported_symbols": len(results),
            "processed_chunks_this_run": counter_snapshot["processed_chunks"],
            "queried_chunks_this_run": counter_snapshot["queried_chunks"],
            "skipped_empty_chunks_this_run": counter_snapshot["skipped_empty_chunks"],
            "api_requests_started_this_run": int(rate_snapshot["total_requests"]),
            "observed_request_start_rps": float(rate_snapshot["overall_rps"]),
            "request_window_rps": float(rate_snapshot["window_rps"]),
            "elapsed_seconds": elapsed_seconds,
            "traffic_used_bytes": traffic[0] if traffic else None,
            "traffic_limit_bytes": traffic[1] if traffic else None,
            "fatal_error": fatal_error or None,
            "updated_at_utc": datetime.now(timezone.utc)
            .replace(microsecond=0)
            .isoformat(),
        },
    )
    print(
        f"[shioaji-minute] complete={sum(x.status == 'complete' for x in results)} "
        f"complete_with_gaps="
        f"{sum(x.status == 'complete_with_source_gaps' for x in results)} "
        f"failed={sum(x.status == 'failed' for x in results)} "
        f"partial={sum(x.status == 'partial' for x in results)} "
        f"api_requests={int(rate_snapshot['total_requests'])} "
        f"request_rps={float(rate_snapshot['overall_rps']):.3f} "
        f"summary={published_summary_path}",
        flush=True,
    )
    if fatal_error:
        raise RuntimeError(fatal_error)


def main() -> None:
    args = parse_args()
    from stockagent.data_sync.shioaji_minute_workspace_guard import writer_guard
    with writer_guard(args.output_dir):
        _run(args)


if __name__ == "__main__":
    main()
