from __future__ import annotations

try:
    from downloader.source_parquet_io import parquet as _source_parquet_reader
except ModuleNotFoundError:
    from source_parquet_io import parquet as _source_parquet_reader
from stockagent.data.working_parquet import logical_path, path_exists, source_is_file, source_name
from stockagent.data.working_parquet import SourceWorkingCapacityDeferred
from stockagent.data_sync.workspace_volume import WorkspaceMountProbeTimeout
from stockagent.data.partitioned_parquet import discover_sources


import argparse
import json
import os
import sys
import threading
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request

import polars as pl
import pyarrow as pa
try:
    from downloader.source_parquet_io import parquet as pq
except ModuleNotFoundError:
    from source_parquet_io import parquet as pq
from stockagent.data.working_parquet import write_working_parquet

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
REPO_ROOT = SCRIPT_DIR.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(1, str(REPO_ROOT))

from common import (
    PersistentProgress,
    SharedRateLimiter,
    atomic_write_text,
    describe_rate_limit,
    parquet_temporal_metadata,
    resolve_end_date,
    resolve_incremental_reconcile_start_ms,
    resolve_request_interval,
    retry_delay_seconds,
    run_parallel_tasks,
)
from artifact_io import archive_run_reports
from downloader.dataset_lock import (
    DEFAULT_LOCK_TIMEOUT_SECONDS,
    exclusive_dataset_lock,
    parse_lock_timeout_seconds,
)
from candle_frame_buffer import CandleFrameBuffer
from candle_columns import numeric_candle_page
from quality_priority import collect_with_quality_priority, prioritize_records
from http_transport import RETRYABLE_NETWORK_ERRORS
from http_pool import close_pooled_connections, pooled_urlopen as urlopen
from ohlcv_hot_tail import (
    CandleBaseCoverage,
    CandleBaseProofs,
    canonical_date_frame,
    has_contiguous_timestamps,
    hot_tail_path,
    hot_tail_write_options,
    plan_candle_reconcile_windows,
    read_logical_parquet,
    remove_hot_tail,
    tail_newer_summary,
    validated_candle_timestamps,
)


BASE_URL = "https://api.bybit.com"
INSTRUMENTS_ENDPOINT = "/v5/market/instruments-info"
KLINE_ENDPOINT = "/v5/market/kline"
OUTPUT_COLUMNS = ["date", "open", "max", "min", "close", "adjclose", "Trading_Volume"]
KLINE_INTERVAL = "1"
KLINE_INTERVAL_LABEL = "1m"
CANDLE_INTERVAL_MS = 60 * 1000
BYBIT_MAX_KLINE_LIMIT = "1000"
BYBIT_MAX_CANDLES_PER_REQUEST = int(BYBIT_MAX_KLINE_LIMIT)
BYBIT_WINDOW_SPAN_MS = (BYBIT_MAX_CANDLES_PER_REQUEST - 1) * CANDLE_INTERVAL_MS


def _read_parquet(path: Path) -> pl.DataFrame:
    return pl.from_arrow(pq.read_table(path))


def _read_parquet_row_count(path: Path) -> int:
    return int(pq.ParquetFile(path, memory_map=True).metadata.num_rows)


def _stored_parquet_inventory(
    output_dir: Path,
    *,
    current_codes: set[str],
    locked_results: Sequence[DownloadResult] = (),
    base_proofs: CandleBaseProofs | None = None,
) -> dict[str, Any]:
    """Census current membership, reusing exact counts within this writer lock."""

    started = time.monotonic()
    # A catalogue selector can intentionally expose another generation of the
    # same name. Only reuse counts for ordinary heads owned by this download.
    ordinary_heads = not (output_dir / '.source_membership.json').is_file()
    verified_rows = {}
    if locked_results and ordinary_heads:
        multiplicity = Counter(result.code for result in locked_results)
        for result in locked_results:
            name = f'{result.code}_features.parquet'
            if (result.status in {'updated', 'skipped_up_to_date'}
                    and result.code in current_codes and multiplicity[result.code] == 1
                    and result.output_path == str(output_dir / name)):
                verified_rows[name] = result.rows
    output_roots = {output_dir, output_dir.resolve()}
    reused = 0
    stored_rows = 0
    retained_rows = 0
    retained_symbols: list[str] = []
    paths = sorted(discover_sources(output_dir, '*_features.parquet'))
    for path in paths:
        name = source_name(path)
        code = name.removesuffix("_features.parquet")
        logical = logical_path(path)
        ordinary_head = ordinary_heads and logical.parent in output_roots
        if ordinary_head and name in verified_rows:
            rows = verified_rows[name]
            reused += 1
        else:
            coverage = (
                CandleBaseCoverage(output_dir / name, _load_existing_candle_info,
                                   proofs=base_proofs, require_contiguous=False)
                if ordinary_head and base_proofs is not None else None
            )
            rows = _load_logical_existing_candle_info(
                path, require_contiguous=False, base_coverage=coverage,
            ).rows
        stored_rows += rows
        if code not in current_codes:
            retained_symbols.append(code)
            retained_rows += rows
    if locked_results:
        print(f'[bybit-inventory] files={len(paths)} reused={reused} '
              f'read={len(paths) - reused} elapsed_seconds={time.monotonic() - started:.6f}',
              flush=True)
    return {
        "stored_symbol_count": len(paths),
        "stored_row_count": stored_rows,
        "retained_historical_symbol_count": len(retained_symbols),
        "retained_historical_row_count": retained_rows,
        "retained_historical_symbols": retained_symbols,
    }


def _read_date_column(path: Path) -> pl.DataFrame:
    return pl.from_arrow(pq.read_table(path, columns=["date"], memory_map=True))


def _write_parquet(frame: pl.DataFrame, path: Path) -> None:
    write_working_parquet(path, frame,**hot_tail_write_options(path))


@dataclass(slots=True)
class SymbolRecord:
    code: str
    name: str
    market: str
    bybit_symbol: str
    category: str
    base_coin: str | None
    quote_coin: str | None
    settle_coin: str | None
    contract_type: str | None
    status: str | None
    launch_time: str | None
    symbol_type: str | None
    funding_interval_minutes: int | None
    is_pre_listing: bool
    price_tick_size: float | None
    minimum_order_quantity: float | None
    quantity_step: float | None
    minimum_notional_value: float | None
    maximum_order_quantity: float | None
    maximum_market_order_quantity: float | None
    maximum_leverage: float | None
    unified_margin_trade: bool


@dataclass(slots=True)
class DownloadResult:
    asset_class: str
    code: str
    bybit_symbol: str
    market: str
    status: str
    rows: int
    output_path: str | None
    message: str | None = None


@dataclass(slots=True)
class ExistingCandleInfo:
    rows: int
    latest_ms: int | None
    interval_ok: bool
    earliest_ms: int | None = None
    error: str | None = None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download Bybit perpetual futures one-minute bars to parquet files."
    )
    parser.add_argument("--output-dir", default="data_bybit/1m", help="Output folder.")
    parser.add_argument(
        "--mode",
        choices=["incremental", "daily-update", "full"],
        default="incremental",
        help="incremental: reconcile missing head/tail coverage; daily-update: deprecated alias; full: reconcile requested coverage; --refresh forces rebuild.",
    )
    parser.add_argument(
        "--start-date", default="2018-01-01", help="Inclusive start date YYYY-MM-DD; per-symbol launch time is the lower bound"
    )
    parser.add_argument(
        "--end-date", default="today", help="Inclusive end date YYYY-MM-DD or 'today'"
    )
    parser.add_argument(
        "--categories",
        nargs="+",
        default=["linear", "inverse"],
        help="Bybit categories to fetch: linear inverse (default: both)",
    )
    parser.add_argument(
        "--workers", type=int, default=16, help="Parallel symbol workers"
    )
    parser.add_argument(
        "--limit", type=int, default=None, help="Optional symbol limit for quick tests"
    )
    parser.add_argument(
        "--symbols",
        nargs="*",
        default=None,
        help="Optional exact Bybit symbols; useful for product-specific updates.",
    )
    parser.add_argument(
        "--refresh", action="store_true", help="Re-download even if parquet exists"
    )
    parser.add_argument(
        "--tail-only",
        action="store_true",
        help=(
            "Fetch only the reconciliation tail. Missing historical heads are "
            "left for a separate full/backfill repair."
        ),
    )
    parser.add_argument(
        "--request-interval",
        type=float,
        default=None,
        help="Global minimum seconds between API requests. Default uses official Bybit public REST IP profile.",
    )
    parser.add_argument(
        "--max-retries", type=int, default=8, help="Max retries per HTTP request"
    )
    parser.add_argument(
        "--retry-base",
        type=float,
        default=0.6,
        help="Base seconds for exponential backoff",
    )
    parser.add_argument(
        "--archive-report-dir",
        default=None,
        help="Optional per-run report archive before later jobs replace latest reports.",
    )
    parser.add_argument(
        "--lock-timeout-seconds",
        type=parse_lock_timeout_seconds,
        default=DEFAULT_LOCK_TIMEOUT_SECONDS,
        help="Maximum dataset-writer lock wait; 0 makes one nonblocking attempt.",
    )
    return parser.parse_args()


def _resolve_categories(values: list[str]) -> list[str]:
    normalized: list[str] = []
    for value in values:
        text = value.strip().lower()
        if text == "all":
            normalized.extend(["linear", "inverse"])
            continue
        if text in {"linear", "inverse"}:
            normalized.append(text)

    unique = sorted(set(normalized))
    if not unique:
        raise ValueError("No valid categories. Use: linear inverse or all.")
    return unique


def _date_to_ms(date_str: str, *, end_of_day: bool) -> int:
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    if end_of_day:
        dt = dt.replace(hour=23, minute=59, second=59, microsecond=999000)
    return int(dt.timestamp() * 1000)


def _normalize_date_frame(frame: pl.DataFrame) -> pl.DataFrame:
    if frame.is_empty() or "date" not in frame.columns:
        return frame
    reused = canonical_date_frame(frame)
    if reused is not None:
        return reused
    normalized = frame.with_columns(
        pl.col("date")
        .str.to_datetime(strict=False)
        .dt.strftime("%Y-%m-%d %H:%M:%S")
        .alias("date")
        if frame.schema.get("date") == pl.String
        else pl.col("date")
        .cast(pl.Datetime("us"), strict=False)
        .dt.strftime("%Y-%m-%d %H:%M:%S")
        .alias("date")
    )
    return normalized.drop_nulls("date").sort("date")


def _ms_to_date_string(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


def _latest_closed_candle_start_ms(now: datetime | None = None) -> int:
    current = (
        now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc)
    )
    current_ms = int(current.timestamp() * 1000)
    return (current_ms // CANDLE_INTERVAL_MS) * CANDLE_INTERVAL_MS - CANDLE_INTERVAL_MS


def _frames_equal(left: pl.DataFrame, right: pl.DataFrame) -> bool:
    common = [column for column in left.columns if column in right.columns]
    if not common or left.height != right.height:
        return False
    return left.select(common).equals(right.select(common))


def _merge_existing_with_fresh(
    existing_df: pl.DataFrame, fresh_df: pl.DataFrame, effective_start_ms: int,
    *, preserve_existing: bool = False,
) -> tuple[pl.DataFrame, bool]:
    existing = _normalize_date_frame(existing_df)
    cutoff = _ms_to_date_string(effective_start_ms)
    kept_existing = (
        existing.filter(pl.col("date") < cutoff)
        if "date" in existing.columns and not preserve_existing
        else existing
    )
    combined = (
        pl.concat([kept_existing, fresh_df], how="diagonal_relaxed")
        .unique(subset=["date"], keep="last", maintain_order=True)
        .sort("date")
    )
    return combined, not _frames_equal(existing, combined)


def _frame_matches_1m_interval(frame: pl.DataFrame) -> bool:
    if frame.is_empty() or "date" not in frame.columns:
        return True

    parsed = (
        _normalize_date_frame(frame)
        .select(pl.col("date").str.to_datetime(strict=False).alias("date"))
        .drop_nulls("date")
    )
    if parsed.height == 0:
        return True
    if parsed.select(
        (
            (pl.col("date").dt.second() != 0)
            | (pl.col("date").dt.microsecond() != 0)
        ).any()
    ).item():
        return False
    if parsed.height < 2:
        return True

    deltas = (
        parsed.sort("date")
        .select(pl.col("date").diff().dt.total_seconds().alias("delta"))
        .drop_nulls("delta")
    )
    if deltas.is_empty():
        return True
    return bool(
        deltas.select(
            pl.col("delta").eq(CANDLE_INTERVAL_MS // 1000).all()
        ).item()
    )


def _latest_ms_from_date_frame(frame: pl.DataFrame) -> int | None:
    if frame.is_empty() or "date" not in frame.columns:
        return None
    parsed = _normalize_date_frame(frame)
    if parsed.is_empty():
        return None
    latest = parsed.select(pl.col("date").str.to_datetime(strict=False).max()).item()
    if latest is None:
        return None
    return int(latest.replace(tzinfo=timezone.utc).timestamp() * 1000)


def _can_skip_existing_middle(frame: pl.DataFrame, info: ExistingCandleInfo) -> bool:
    return has_contiguous_timestamps(
        frame, earliest_ms=info.earliest_ms, latest_ms=info.latest_ms,
        interval_ms=CANDLE_INTERVAL_MS,
    )

def _earliest_ms_from_date_frame(frame: pl.DataFrame) -> int | None:
    if frame.is_empty() or "date" not in frame.columns:
        return None
    parsed = _normalize_date_frame(frame)
    if parsed.is_empty():
        return None
    earliest = parsed.select(pl.col("date").str.to_datetime(strict=False).min()).item()
    if earliest is None:
        return None
    return int(earliest.replace(tzinfo=timezone.utc).timestamp() * 1000)


def _load_existing_candle_info(
    path: Path,
    *,
    require_contiguous: bool = True,
    open_file=None,
) -> ExistingCandleInfo:
    try:
        parquet = (open_file or pq.ParquetFile)(path, memory_map=True)
        row_count, earliest_ms, latest_ms, interval_likely_ok = (
            parquet_temporal_metadata(
                parquet,
                column="date",
                expected_interval_ms=CANDLE_INTERVAL_MS,
            )
        )
        if "date" not in set(parquet.schema_arrow.names):
            return ExistingCandleInfo(
                rows=row_count,
                latest_ms=None,
                interval_ok=False,
                error="missing date column",
            )
        if (
            earliest_ms is not None
            and latest_ms is not None
            and interval_likely_ok is True
            and latest_ms >= earliest_ms
            and (latest_ms - earliest_ms) % CANDLE_INTERVAL_MS == 0
            and (
                not require_contiguous
                or row_count
                == (latest_ms - earliest_ms) // CANDLE_INTERVAL_MS + 1
            )
        ):
            return ExistingCandleInfo(
                rows=row_count,
                latest_ms=latest_ms,
                interval_ok=True,
                earliest_ms=earliest_ms,
            )
        date_frame = (pl.from_arrow(parquet.read(columns=["date"])) if open_file is not None
                      else _read_date_column(path))
        return ExistingCandleInfo(
            rows=row_count,
            latest_ms=_latest_ms_from_date_frame(date_frame),
            interval_ok=_frame_matches_1m_interval(date_frame),
            earliest_ms=_earliest_ms_from_date_frame(date_frame),
        )
    except (SourceWorkingCapacityDeferred, WorkspaceMountProbeTimeout):
        raise
    except Exception as exc:
        return ExistingCandleInfo(
            rows=0,
            latest_ms=None,
            interval_ok=False,
            error=f"{type(exc).__name__}: {exc}",
        )


def _base_covers_tail_gaps(
    path: Path, tail_dates: pl.DataFrame, base: ExistingCandleInfo, tail: ExistingCandleInfo,
) -> bool:
    if base.latest_ms is None:
        return False
    timestamps = validated_candle_timestamps(
        tail_dates, earliest_ms=tail.earliest_ms, latest_ms=tail.latest_ms,
        interval_ms=CANDLE_INTERVAL_MS,
    )
    if timestamps is None or timestamps.n_unique() != len(timestamps):
        return False
    timestamps_ms = timestamps // 1_000_000
    gaps = timestamps_ms.diff().drop_nulls() > CANDLE_INTERVAL_MS
    if not gaps.any():
        return False
    first_missing = timestamps_ms.head(-1).filter(gaps) + CANDLE_INTERVAL_MS
    last_missing = timestamps_ms.slice(1).filter(gaps) - CANDLE_INTERVAL_MS
    if last_missing[-1] > base.latest_ms:
        return False

    dtype = pq.read_schema(path).field("date").type
    for start, end in zip(first_missing, last_missing, strict=True):
        if pa.types.is_timestamp(dtype):
            bounds = [datetime.fromtimestamp(value / 1000, tz=timezone.utc) for value in (start, end)]
            if dtype.tz is None:
                bounds = [bound.replace(tzinfo=None) for bound in bounds]
        else:
            bounds = [_ms_to_date_string(value) for value in (start, end)]
        rows = pq.read_table(
            path, columns=["date"], filters=[("date", ">=", bounds[0]), ("date", "<=", bounds[1])],
        )
        if not has_contiguous_timestamps(
            pl.from_arrow(rows), earliest_ms=start, latest_ms=end, interval_ms=CANDLE_INTERVAL_MS,
        ):
            return False
    return True


def _load_logical_existing_candle_info(
    path: Path,
    *,
    require_contiguous: bool = True,
    base_coverage=None,
) -> ExistingCandleInfo:
    base = (base_coverage.read()
            if base_coverage is not None else
            _load_existing_candle_info(path, require_contiguous=require_contiguous))
    tail_path = hot_tail_path(path)
    if not source_is_file(tail_path) or base.error is not None:
        return base
    tail = _load_existing_candle_info(tail_path)
    if tail.error is not None:
        return ExistingCandleInfo(
            rows=base.rows,
            latest_ms=base.latest_ms,
            interval_ok=False,
            earliest_ms=base.earliest_ms,
            error=f"hot tail: {tail.error}",
        )
    if base.latest_ms is None:
        return tail

    tail_dates = _read_date_column(tail_path)
    newer_count, first_new = tail_newer_summary(
        tail_dates, base_latest_ms=base.latest_ms, normalize=_normalize_date_frame,
    )
    contiguous = first_new is None or int(
        first_new.replace(tzinfo=timezone.utc).timestamp() * 1000
    ) <= base.latest_ms + CANDLE_INTERVAL_MS
    earliest_values = [
        value for value in (base.earliest_ms, tail.earliest_ms) if value is not None
    ]
    latest_values = [
        value for value in (base.latest_ms, tail.latest_ms) if value is not None
    ]
    # A sparse overlay can still have complete coverage where the base has
    # every absent key. Only read those exact base keys on the uncommon path.
    tail_ok = tail.interval_ok or (
        base.interval_ok and _base_covers_tail_gaps(path, tail_dates, base, tail)
    )
    return ExistingCandleInfo(
        rows=base.rows + newer_count,
        latest_ms=max(latest_values) if latest_values else None,
        interval_ok=bool(base.interval_ok and tail_ok and contiguous),
        earliest_ms=min(earliest_values) if earliest_values else None,
    )


def _iter_windows(start_ms: int, end_ms: int) -> list[tuple[int, int]]:
    """Return inclusive API windows with one boundary candle of overlap.

    Bybit returns at most 1,000 reverse-sorted rows.  Retaining the previous
    window's last candle as the next window's first candle makes the traversal
    robust to either endpoint being omitted transiently; normalization removes
    the deliberate duplicate.  Never advance by ``chunk_end + interval`` here.
    """

    windows: list[tuple[int, int]] = []
    cursor = start_ms

    while cursor <= end_ms:
        chunk_end = min(cursor + BYBIT_WINDOW_SPAN_MS, end_ms)
        windows.append((cursor, chunk_end))
        if chunk_end >= end_ms:
            break
        cursor = chunk_end

    return windows


def _fetch_sparse_head(
    client: Any,
    record: SymbolRecord,
    start_ms: int,
    end_ms: int,
    candles: CandleFrameBuffer,
    page_progress_callback: Any,
) -> dict[str, Any]:
    """Walk returned keys, not thousands of presumed populated minute pages.

    The official endpoint returns the newest (at most 1,000) rows in a bounded
    interval. Moving the upper bound before the oldest returned key retrieves
    earlier data without assuming every minute exists. An empty response only
    proves this *current request* returned no earlier rows; it is not a listing
    date, a synthetic candle, or a permanent historical-completeness receipt.
    """
    cursor = end_ms
    pages = rows = 0
    remaining_interval_empty = False
    while cursor >= start_ms:
        payload = client.get(KLINE_ENDPOINT, {
            "category": record.category,
            "symbol": record.bybit_symbol,
            "interval": KLINE_INTERVAL,
            "start": str(start_ms),
            "end": str(cursor),
            "limit": BYBIT_MAX_KLINE_LIMIT,
        })
        pages += 1
        if page_progress_callback is not None:
            page_progress_callback(record.code)
        result = payload.get("result") if isinstance(payload, dict) else None
        chunk = result.get("list") if isinstance(result, dict) else None
        if not isinstance(chunk, list) or len(chunk) > BYBIT_MAX_CANDLES_PER_REQUEST:
            raise ValueError("Bybit historical head response violates the page contract")
        if not chunk:
            remaining_interval_empty = True
            break
        timestamps = []
        for row in chunk:
            if not isinstance(row, (list, tuple)) or len(row) < 7:
                raise ValueError("Bybit historical head response has an incomplete candle")
            timestamp = int(row[0])
            if not start_ms <= timestamp <= cursor or timestamp % CANDLE_INTERVAL_MS:
                raise ValueError("Bybit historical head response has an out-of-window key")
            timestamps.append(timestamp)
        candles.extend(chunk)
        rows += len(chunk)
        cursor = min(timestamps) - CANDLE_INTERVAL_MS
    return {
        "start_ms": start_ms, "end_ms": end_ms, "request_pages": pages,
        "returned_rows": rows, "remaining_interval_empty": remaining_interval_empty,
        "history_complete": False,
    }


class BybitClient:
    def __init__(
        self, request_interval: float | None, max_retries: int, retry_base: float
    ) -> None:
        self.request_interval = resolve_request_interval(
            "bybit_public_rest", request_interval
        )
        self.max_retries = max(0, max_retries)
        self.retry_base = max(0.1, retry_base)
        self.limiter = SharedRateLimiter(
            self.request_interval,
            name="bybit_public_rest",
        )
        print(
            f"[bybit] {describe_rate_limit('bybit_public_rest', self.request_interval)}",
            flush=True,
        )

    def _defer_retry(
        self,
        attempt: int,
        *,
        headers: Any = None,
        minimum_seconds: float = 0.0,
    ) -> None:
        retry_after = headers.get("Retry-After") if headers is not None else None
        delay = retry_delay_seconds(
            attempt,
            base=self.retry_base,
            retry_after=retry_after,
        )
        if headers is not None:
            reset_value = headers.get("X-Bapi-Limit-Reset-Timestamp")
            try:
                reset_delay = float(reset_value) / 1000.0 - time.time()
            except (TypeError, ValueError):
                reset_delay = 0.0
            delay = max(delay, reset_delay)
        self.limiter.defer(max(delay, float(minimum_seconds)))

    def get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        last_error: Exception | None = None
        for attempt in range(self.max_retries + 1):
            self.limiter.wait()
            url = f"{BASE_URL}{path}?{urlencode(params)}"
            req = Request(
                url,
                headers={
                    "User-Agent": "Mozilla/5.0",
                    "Accept": "application/json",
                },
            )

            try:
                with urlopen(req, timeout=30) as response:
                    response_headers = response.headers
                    payload = json.load(response)

                if int(payload.get("retCode", -1)) == 0:
                    return payload

                code = str(payload.get("retCode"))
                message = str(payload.get("retMsg") or "")
                retriable_code = {"10006", "429", "10000", "10016"}
                if code in retriable_code:
                    self._defer_retry(attempt, headers=response_headers)
                    if attempt < self.max_retries:
                        continue
                raise RuntimeError(f"Bybit API error retCode={code} retMsg={message}")

            except HTTPError as exc:
                last_error = exc
                if exc.code in {403, 429, 500, 502, 503, 504}:
                    if exc.code == 403:
                        close_pooled_connections()
                    self._defer_retry(
                        attempt,
                        headers=exc.headers,
                        minimum_seconds=600.0 if exc.code == 403 else 0.0,
                    )
                    if attempt < self.max_retries:
                        exc.close()
                        continue
                raise
            except RETRYABLE_NETWORK_ERRORS as exc:
                last_error = exc
                if attempt < self.max_retries:
                    self._defer_retry(attempt)
                    continue
                raise

        if last_error is not None:
            raise last_error
        raise RuntimeError("Bybit request failed without explicit error")


def _fetch_perp_symbols(
    client: BybitClient,
    categories: list[str],
    limit: int | None = None,
) -> list[SymbolRecord]:
    records: list[SymbolRecord] = []

    for category in categories:
        cursor: str | None = None
        while True:
            params: dict[str, Any] = {
                "category": category,
                "limit": "1000",
            }
            if cursor:
                params["cursor"] = cursor

            payload = client.get(INSTRUMENTS_ENDPOINT, params)
            result = payload.get("result", {})
            items = result.get("list", [])

            for item in items:
                if item.get("status") != "Trading":
                    continue
                contract_type = str(item.get("contractType") or "")
                if "Perpetual" not in contract_type:
                    continue

                symbol = item.get("symbol")
                if not symbol:
                    continue

                market = f"bybit_{category}_perp"
                price_filter = item.get("priceFilter") or {}
                lot_filter = item.get("lotSizeFilter") or {}
                leverage_filter = item.get("leverageFilter") or {}

                def optional_float(value: object) -> float | None:
                    return (
                        float(value)
                        if value not in {None, ""}
                        else None
                    )

                records.append(
                    SymbolRecord(
                        code=symbol,
                        name=symbol,
                        market=market,
                        bybit_symbol=symbol,
                        category=category,
                        base_coin=item.get("baseCoin"),
                        quote_coin=item.get("quoteCoin"),
                        settle_coin=item.get("settleCoin"),
                        contract_type=item.get("contractType"),
                        status=item.get("status"),
                        launch_time=_ms_to_date_string(int(item["launchTime"]))
                        if item.get("launchTime")
                        else None,
                        symbol_type=str(item.get("symbolType") or "").strip(),
                        funding_interval_minutes=(
                            int(item["fundingInterval"])
                            if item.get("fundingInterval") not in {None, ""}
                            else None
                        ),
                        is_pre_listing=bool(item.get("isPreListing", False)),
                        price_tick_size=optional_float(price_filter.get("tickSize")),
                        minimum_order_quantity=optional_float(
                            lot_filter.get("minOrderQty")
                        ),
                        quantity_step=optional_float(lot_filter.get("qtyStep")),
                        minimum_notional_value=optional_float(
                            lot_filter.get("minNotionalValue")
                        ),
                        maximum_order_quantity=optional_float(
                            lot_filter.get("maxOrderQty")
                        ),
                        maximum_market_order_quantity=optional_float(
                            lot_filter.get("maxMktOrderQty")
                        ),
                        maximum_leverage=optional_float(
                            leverage_filter.get("maxLeverage")
                        ),
                        unified_margin_trade=bool(
                            item.get("unifiedMarginTrade", False)
                        ),
                    )
                )

            cursor = result.get("nextPageCursor")
            if not cursor:
                break

    records.sort(key=lambda x: (x.category, x.bybit_symbol))
    if limit is not None:
        return records[:limit]
    return records


def _normalize_candles(raw_rows: list[list[str]]) -> pl.DataFrame:
    schema = {"ts": pl.Int64, "open": pl.Float64, "max": pl.Float64, "min": pl.Float64,
              "close": pl.Float64, "bybit_volume": pl.Float64, "bybit_turnover": pl.Float64}
    frame = numeric_candle_page(raw_rows, schema, timestamp="ts", skip_short_rows=True)
    if frame is None:
        return _normalize_candles_reference(raw_rows)
    return (frame.with_columns(pl.col("close").alias("adjclose"),
                               pl.col("bybit_volume").alias("Trading_Volume"))
            .sort("ts").unique(subset=["date"], keep="last").sort("ts")
            .select([*OUTPUT_COLUMNS, "bybit_volume", "bybit_turnover"]))


def _normalize_candles_reference(raw_rows: list[list[str]]) -> pl.DataFrame:
    """Keep legacy empty/falsey volume and malformed-row behavior unchanged."""
    rows: list[dict[str, Any]] = []
    for row in raw_rows:
        if len(row) < 7:
            continue

        ts = int(row[0])
        volume = float(row[5]) if row[5] else 0.0
        turnover = float(row[6]) if row[6] else 0.0
        rows.append(
            {
                "ts": ts,
                "date": _ms_to_date_string(ts),
                "open": float(row[1]),
                "max": float(row[2]),
                "min": float(row[3]),
                "close": float(row[4]),
                "adjclose": float(row[4]),
                "Trading_Volume": volume,
                "bybit_volume": volume,
                "bybit_turnover": turnover,
            }
        )

    if not rows:
        return pl.DataFrame({column: [] for column in OUTPUT_COLUMNS})

    return (
        pl.DataFrame(rows)
        .sort("ts")
        .unique(subset=["date"], keep="last")
        .sort("ts")
        .drop("ts")
    )


def _download_symbol_1m(
    client: BybitClient,
    record: SymbolRecord,
    output_dir: Path,
    start_ms: int,
    end_ms: int,
    mode: str,
    refresh: bool,
    tail_only: bool = False,
    page_progress_callback: Any = None,
    base_proofs: CandleBaseProofs | None = None,
) -> DownloadResult:
    output_path = output_dir / f"{record.code}_features.parquet"
    base_coverage = (CandleBaseCoverage(output_path, _load_existing_candle_info,
                                       proofs=base_proofs, require_contiguous=False)
                     if tail_only and base_proofs is not None else None)
    existing_info: ExistingCandleInfo | None = None
    missing_head = False
    effective_start_ms = start_ms
    closed_end_ms = min(end_ms, _latest_closed_candle_start_ms())
    if record.launch_time:
        effective_start_ms = max(
            effective_start_ms,
            int(
                datetime.strptime(record.launch_time, "%Y-%m-%d %H:%M:%S")
                .replace(tzinfo=timezone.utc)
                .timestamp()
                * 1000
            ),
        )

    requested_start_ms = effective_start_ms

    if path_exists(output_path) and not refresh:
        existing_info = _load_logical_existing_candle_info(
            output_path,
            require_contiguous=False,
            base_coverage=base_coverage,
        )
        if existing_info.error is not None or not existing_info.interval_ok:
            if tail_only:
                return DownloadResult(
                    asset_class="crypto_bybit_perp",
                    code=record.code,
                    bybit_symbol=record.bybit_symbol,
                    market=record.market,
                    status="repair_required",
                    rows=existing_info.rows,
                    output_path=str(output_path),
                    message=(
                        "Existing parquet failed the 1m contract; tail-only mode "
                        "will not overwrite historical data. Run a backfill repair."
                    ),
                )
            print(
                f"[bybit] {record.bybit_symbol}: existing parquet does not look like "
                f"{KLINE_INTERVAL_LABEL}; rebuilding from start_date"
            )
            existing_info = None

        if existing_info is not None and existing_info.rows > 0:
            effective_start_ms, missing_head = resolve_incremental_reconcile_start_ms(
                expected_first_ms=effective_start_ms,
                earliest_existing_ms=existing_info.earliest_ms,
                latest_existing_ms=existing_info.latest_ms,
                overlap_ms=CANDLE_INTERVAL_MS,
                repair_missing_head=not tail_only,
            )
            if tail_only and effective_start_ms > end_ms:
                return DownloadResult(
                    asset_class="crypto_bybit_perp",
                    code=record.code,
                    bybit_symbol=record.bybit_symbol,
                    market=record.market,
                    status="skipped_up_to_date",
                    rows=existing_info.rows,
                    output_path=str(output_path),
                )
    elif tail_only:
        effective_start_ms = max(
            effective_start_ms,
            closed_end_ms - 24 * 60 * CANDLE_INTERVAL_MS,
        )

    request_windows: list[tuple[int, int]] | None = None
    existing_frame: pl.DataFrame | None = None
    preserve_existing = False
    sparse_head: tuple[int, int] | None = None
    if not tail_only and existing_info is not None and existing_info.rows:
        existing_frame = read_logical_parquet(output_path)
        if existing_info.earliest_ms is not None:
            requested_start_ms = max(start_ms, min(requested_start_ms, existing_info.earliest_ms))
        planned = plan_candle_reconcile_windows(
            existing_frame, earliest_ms=existing_info.earliest_ms, latest_ms=existing_info.latest_ms,
            start_ms=requested_start_ms, end_ms=closed_end_ms, interval_ms=CANDLE_INTERVAL_MS,
        )
        ranges = planned if planned is not None else [(requested_start_ms, closed_end_ms)]
        if ranges and requested_start_ms < ranges[0][0] < requested_start_ms + CANDLE_INTERVAL_MS:
            # Preserve the exact launch boundary in the source request; its
            # filter still excludes every prelaunch candle.
            ranges[0] = (requested_start_ms, ranges[0][1])
        if planned is not None and existing_info.earliest_ms is not None:
            head_end = min(closed_end_ms, existing_info.earliest_ms - CANDLE_INTERVAL_MS)
            if head_end - requested_start_ms > BYBIT_WINDOW_SPAN_MS:
                # Exclude the known first candle from the emptiness probe. Its
                # boundary revision, real internal gaps and tail remain in the
                # normal reconcile plan, including merged head/gap windows.
                sparse_head = (requested_start_ms, head_end)
                ranges = [(max(lo, head_end + CANDLE_INTERVAL_MS), hi)
                          for lo, hi in ranges if hi > head_end]
        request_windows = [window for lo, hi in ranges for window in _iter_windows(lo, hi)]
        # Window repairs must never drop healthy rows between the requests.
        preserve_existing = True
        if request_windows:
            effective_start_ms = min(window[0] for window in request_windows)
    if request_windows is None:
        request_windows = _iter_windows(effective_start_ms, closed_end_ms)

    candles = CandleFrameBuffer(_normalize_candles)
    received_rows = False
    probe_message = None
    if sparse_head is not None:
        probe = _fetch_sparse_head(client, record, *sparse_head, candles, page_progress_callback)
        received_rows = probe["returned_rows"] > 0
        probe_message = json.dumps({"source_head_probe": probe}, sort_keys=True)
    for window_start, window_end in request_windows:
        payload = client.get(
            KLINE_ENDPOINT,
            {
                "category": record.category,
                "symbol": record.bybit_symbol,
                "interval": KLINE_INTERVAL,
                "start": str(window_start),
                "end": str(window_end),
                "limit": BYBIT_MAX_KLINE_LIMIT,
            },
        )
        if page_progress_callback is not None:
            page_progress_callback(record.code)
        chunk = payload.get("result", {}).get("list", [])
        if chunk:
            received_rows = True
            candles.extend(
                row
                for row in chunk
                if window_start <= int(row[0]) <= window_end
            )

    if not received_rows:
        if existing_info is not None and existing_info.rows > 0:
            return DownloadResult(
                asset_class="crypto_bybit_perp",
                code=record.code,
                bybit_symbol=record.bybit_symbol,
                market=record.market,
                status="skipped_up_to_date",
                rows=existing_info.rows,
                output_path=str(output_path),
                message=probe_message,
            )
        return DownloadResult(
            asset_class="crypto_bybit_perp",
            code=record.code,
            bybit_symbol=record.bybit_symbol,
            market=record.market,
            status="skipped_no_data",
            rows=0,
            output_path=None,
            message="No candles returned by Bybit.",
        )

    df = candles.finish()
    if df.is_empty():
        if existing_info is not None and existing_info.rows > 0:
            return DownloadResult(
                asset_class="crypto_bybit_perp",
                code=record.code,
                bybit_symbol=record.bybit_symbol,
                market=record.market,
                status="skipped_up_to_date",
                rows=existing_info.rows,
                output_path=str(output_path),
                message=probe_message,
            )
        return DownloadResult(
            asset_class="crypto_bybit_perp",
            code=record.code,
            bybit_symbol=record.bybit_symbol,
            market=record.market,
            status="skipped_no_data",
            rows=0,
            output_path=None,
            message="No rows in requested date range.",
        )

    if existing_info is not None and existing_info.rows > 0:
        if tail_only:
            tail_path = hot_tail_path(output_path)
            fresh_latest = _latest_ms_from_date_frame(df)
            if (
                not source_is_file(tail_path)
                and fresh_latest is not None
                and existing_info.latest_ms is not None
                and fresh_latest <= existing_info.latest_ms
            ):
                return DownloadResult(
                    asset_class="crypto_bybit_perp",
                    code=record.code,
                    bybit_symbol=record.bybit_symbol,
                    market=record.market,
                    status="skipped_up_to_date",
                    rows=existing_info.rows,
                    output_path=str(output_path),
                    message=probe_message,
                )
            if source_is_file(tail_path):
                df, changed = _merge_existing_with_fresh(
                    _read_parquet(tail_path), df, effective_start_ms, preserve_existing=True,
                )
            else:
                changed = True
            if not changed:
                return DownloadResult(
                    asset_class="crypto_bybit_perp",
                    code=record.code,
                    bybit_symbol=record.bybit_symbol,
                    market=record.market,
                    status="skipped_up_to_date",
                    rows=existing_info.rows,
                    output_path=str(output_path),
                )
            _write_parquet(df, tail_path)
            logical = _load_logical_existing_candle_info(
                output_path, require_contiguous=False, base_coverage=base_coverage,
            )
            return DownloadResult(
                asset_class="crypto_bybit_perp",
                code=record.code,
                bybit_symbol=record.bybit_symbol,
                market=record.market,
                status="updated",
                rows=logical.rows,
                output_path=str(output_path),
            )
        combined, changed = _merge_existing_with_fresh(
            existing_frame if existing_frame is not None else read_logical_parquet(output_path),
            df, effective_start_ms,
            preserve_existing=preserve_existing,
        )
        if not changed:
            if not source_is_file(hot_tail_path(output_path)):
                return DownloadResult(
                    asset_class="crypto_bybit_perp",
                    code=record.code,
                    bybit_symbol=record.bybit_symbol,
                    market=record.market,
                    status="skipped_up_to_date",
                    rows=existing_info.rows,
                    output_path=str(output_path),
                    message=probe_message,
                )
        df = combined

    output_dir.mkdir(parents=True, exist_ok=True)
    _write_parquet(df, output_path)
    remove_hot_tail(output_path)

    return DownloadResult(
        asset_class="crypto_bybit_perp",
        code=record.code,
        bybit_symbol=record.bybit_symbol,
        market=record.market,
        status="updated",
        rows=df.height,
        output_path=str(output_path),
        message=probe_message,
    )


def main() -> None:
    started_at = datetime.now(timezone.utc)
    args = parse_args()
    if args.tail_only and (args.refresh or args.mode == "full"):
        raise ValueError("--tail-only cannot be combined with --refresh or --mode full")
    output_dir = Path(args.output_dir)
    from stockagent.data_sync.bybit_workspace_guard import dataset_writer_guard
    with dataset_writer_guard(output_dir,timeout_seconds=args.lock_timeout_seconds) as acquisition:
        _run_locked_download(
            args, output_dir, started_at=started_at,
            lock_wait_seconds=acquisition.wait_seconds,
        )


def _run_locked_download(
    args: argparse.Namespace, output_dir: Path, *,
    started_at: datetime, lock_wait_seconds: float,
) -> None:
    from stockagent.data.working_parquet import require_source_acquisition_capacity
    require_source_acquisition_capacity(output_dir)
    base_proofs = CandleBaseProofs(output_dir) if args.tail_only and not args.refresh else None
    work_started_at = datetime.now(timezone.utc)
    work_started = time.monotonic()
    categories = _resolve_categories(args.categories)

    start_date = args.start_date.strip()
    end_date = resolve_end_date(args.end_date)
    start_ms = _date_to_ms(start_date, end_of_day=False)
    end_ms = _date_to_ms(end_date, end_of_day=True)

    client = BybitClient(
        request_interval=args.request_interval,
        max_retries=args.max_retries,
        retry_base=args.retry_base,
    )

    symbols = _fetch_perp_symbols(client, categories=categories)
    requested_symbols = {
        str(value).strip().upper()
        for value in (args.symbols or [])
        if str(value).strip()
    }
    if requested_symbols:
        symbols = [
            item for item in symbols if item.bybit_symbol.upper() in requested_symbols
        ]
        missing_symbols = requested_symbols - {
            item.bybit_symbol.upper() for item in symbols
        }
        if missing_symbols:
            raise ValueError(
                f"requested Bybit perpetual symbols unavailable: {sorted(missing_symbols)}"
            )
    if args.limit is not None:
        symbols = symbols[: max(0, int(args.limit))]
    if not symbols:
        raise RuntimeError("No Bybit perpetual symbols found for selected categories.")
    full_scope = not requested_symbols and args.limit is None and set(categories) == {"inverse", "linear"}
    symbols = prioritize_records(symbols, output_dir, tail_only=args.tail_only)

    report_root = output_dir
    if requested_symbols:
        report_root = output_dir / 'quality_repair_runs' / started_at.strftime('%Y%m%dT%H%M%S%fZ')
        report_root.mkdir(parents=True, exist_ok=False)
    symbols_path = report_root / "symbols.csv"
    atomic_write_text(
        symbols_path,
        pl.DataFrame([asdict(s) for s in symbols]).write_csv(),
    )

    total_symbols = len(symbols)
    pipeline_progress = PersistentProgress(
        report_root / "progress.json",
        label="Bybit 永續合約 1 分鐘 K線",
        total=total_symbols,
        unit="symbol",
        basis=(
            "completed symbols divided by full elapsed time; request pages are "
            "separate telemetry because listing age changes endpoint depth"
        ),
        started_at=started_at,
    )
    print(
        "[bybit] start "
        f"symbols={total_symbols} interval={KLINE_INTERVAL_LABEL} "
        f"workers={args.workers} request_interval={client.request_interval:.6f}s"
    )

    progress_lock = threading.Lock()
    started_symbols = 0
    finished_symbols = 0

    def _worker(record: SymbolRecord) -> DownloadResult:
        nonlocal started_symbols, finished_symbols

        with progress_lock:
            started_symbols += 1
            started_idx = started_symbols

        if started_idx <= 5 or started_idx % 50 == 0:
            print(
                f"[bybit] start symbol {started_idx}/{total_symbols} "
                f"{record.bybit_symbol} ({record.category})"
            )

        result = collect_with_quality_priority(lambda page: _download_symbol_1m(
            client,
            record,
            output_dir,
            start_ms,
            end_ms,
            args.mode,
            args.refresh,
            tail_only=args.tail_only,
            page_progress_callback=page,
            base_proofs=base_proofs,
        ), root=output_dir, code=record.code, tail_only=args.tail_only,
            page_observer=lambda _code: pipeline_progress.observe('candles', 'request_pages'))
        pipeline_progress.update("candles", result.status)

        with progress_lock:
            finished_symbols += 1
            done_idx = finished_symbols

        if done_idx <= 5 or done_idx % 25 == 0:
            print(
                f"[bybit] done symbol {done_idx}/{total_symbols} "
                f"{record.bybit_symbol} status={result.status} rows={result.rows}"
            )

        return result

    def _on_error(record: SymbolRecord, exc: Exception) -> DownloadResult:
        result = DownloadResult(
            asset_class="crypto_bybit_perp",
            code=record.code,
            bybit_symbol=record.bybit_symbol,
            market=record.market,
            status="failed",
            rows=0,
            output_path=None,
            message=str(exc),
        )
        pipeline_progress.update("candles", result.status)
        return result

    results = run_parallel_tasks(
        symbols,
        _worker,
        max_workers=args.workers,
        desc="download:bybit",
        unit="symbol",
        on_error=_on_error,
        on_deferred=lambda: pipeline_progress.finish(state="source_deferred"),
        minute_capacity_report=report_root,
        resume_full_minute_pass=args.tail_only and full_scope,
    )
    report_path = report_root / "download_report.csv"
    summary_path = report_root / "download_summary.json"

    result_rows = [asdict(r) for r in results]
    result_df = (
        pl.DataFrame(result_rows, infer_schema_length=None).sort(
            ["status", "bybit_symbol"]
        )
        if result_rows
        else pl.DataFrame()
    )
    atomic_write_text(report_path, result_df.write_csv())
    status_counts: dict[str, int] = {}
    row_count = 0
    for result in results:
        status_counts[result.status] = status_counts.get(result.status, 0) + 1
        row_count += int(result.rows)
    stored_inventory = _stored_parquet_inventory(
        output_dir,
        current_codes={record.code for record in symbols},
        locked_results=results,
        base_proofs=base_proofs,
    )
    if base_proofs is not None:
        base_proofs.finish()

    ended_at = datetime.now(timezone.utc)
    summary = {
        "asset_class": "crypto_bybit_perp",
        "interval": KLINE_INTERVAL_LABEL,
        "requested_symbol_filter": sorted(requested_symbols) or None,
        "provider_scope_is_complete": full_scope,
        "symbol_count": len(symbols),
        "row_count": row_count,
        "current_symbol_count": len(symbols),
        "current_row_count": row_count,
        **stored_inventory,
        "status_counts": status_counts,
        "tail_only": args.tail_only,
        "categories": categories,
        "start_date": start_date,
        "end_date": end_date,
        "started_at_utc": started_at.isoformat(),
        "ended_at_utc": ended_at.isoformat(),
        "elapsed_seconds": (ended_at - started_at).total_seconds(),
        "lock_wait_seconds": round(lock_wait_seconds, 6),
        "work_started_at_utc": work_started_at.isoformat(),
        "work_elapsed_seconds": round(time.monotonic() - work_started, 6),
    }
    atomic_write_text(
        summary_path,
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
    )
    if args.archive_report_dir:
        archive_run_reports(
            args.archive_report_dir,
            (symbols_path, report_path, summary_path),
        )
    source_incomplete = sum(
        result.status in {"failed", "repair_required"} for result in results
    )
    pipeline_progress.finish(
        failed=bool(source_incomplete),
        require_exact=True,
    )

    print(f"[bybit] symbols.csv -> {symbols_path}")
    print(f"[bybit] download_report.csv -> {report_path}")
    print(f"[bybit] download_summary.json -> {summary_path}")
    print(f"[bybit] report: {json.dumps(summary, ensure_ascii=False)}")
    if source_incomplete or pipeline_progress.current != pipeline_progress.total:
        raise RuntimeError(
            "Bybit download incomplete: "
            f"{source_incomplete} source symbols, "
            f"progress {pipeline_progress.current}/{pipeline_progress.total}"
        )
    print("[bybit] complete")


if __name__ == "__main__":
    from downloader.common import run_source_cli
    raise SystemExit(run_source_cli(main))
