from __future__ import annotations

try:
    from downloader.source_parquet_io import parquet as _source_parquet_reader
except ModuleNotFoundError:
    from source_parquet_io import parquet as _source_parquet_reader
from stockagent.data.working_parquet import path_exists, source_is_file, source_name
from stockagent.data.working_parquet import SourceWorkingCapacityDeferred
from stockagent.data_sync.workspace_volume import WorkspaceMountProbeTimeout


import argparse
import hashlib
import json
import math
import os
import sys
import threading
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request

import polars as pl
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

from common import (  # noqa: E402
    feature_capacity_deferral,
    pending_feature_capacity_codes,
    SharedRateLimiter,
    parquet_temporal_metadata,
    provider_rate_limit,
    resolve_end_date,
    resolve_incremental_reconcile_start_ms,
    retry_delay_seconds,
    run_parallel_tasks,
)
from artifact_io import (  # noqa: E402
    archive_run_reports as _archive_run_reports,
    atomic_write_parquet,
    atomic_write_text,
)
from candle_frame_buffer import CandleFrameBuffer  # noqa: E402
from candle_columns import numeric_candle_page  # noqa: E402
from http_transport import RETRYABLE_NETWORK_ERRORS  # noqa: E402
from http_pool import pooled_urlopen as urlopen  # noqa: E402
from quality_priority import collect_with_quality_priority, prioritize_records  # noqa: E402
from downloader.dataset_lock import (  # noqa: E402
    DEFAULT_LOCK_TIMEOUT_SECONDS,
    exclusive_dataset_lock,
    parse_lock_timeout_seconds,
)
from binance_historical_features import (  # noqa: E402
    FEATURE_STAGE_IDS,
    feature_run_summary_path,
    feature_catalog_payload,
    preserved_statistics_clock,
    result_rows as historical_feature_result_rows,
    run_historical_feature_downloads,
    stage_latency_summary,
)
from ohlcv_hot_tail import (  # noqa: E402
    CandleBaseCoverage,
    CandleBaseProofs,
    canonical_date_frame,
    hot_tail_path,
    hot_tail_write_options,
    invalid_candle_values,
    plan_candle_reconcile_windows,
    read_logical_parquet,
    remove_hot_tail,
    tail_newer_summary,
)


BASE_URL = "https://fapi.binance.com"
EXCHANGE_INFO_ENDPOINT = "/fapi/v1/exchangeInfo"
KLINE_ENDPOINT = "/fapi/v1/klines"
KLINE_INTERVAL = "1m"
CANDLE_INTERVAL_MS = 60 * 1000

# Binance charges request weight 2 for [100, 500) rows. 499 therefore yields
# 249.5 bars/weight, the best documented kline efficiency tier.
KLINE_LIMIT = 499
KLINE_REQUEST_WEIGHT = 2.0
KLINE_PAGE_POLICY = {
    "version": 1,
    "maximum_limit": KLINE_LIMIT,
    "selection": "min_remaining_window_slots_and_best_bulk_rows_per_weight_limit",
    "request_weight": "1_for_limit_below_100_else_2_up_to_499",
    "source_url": "https://developers.binance.info/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data",
}
OUTPUT_COLUMNS = [
    "date",
    "open",
    "max",
    "min",
    "close",
    "adjclose",
    "Trading_Volume",
    "binance_volume_base",
    "binance_volume_quote",
    "binance_trade_count",
    "binance_taker_buy_base_volume",
    "binance_taker_buy_quote_volume",
    "binance_close_time_ms",
]


def _kline_page_request(remaining_slots: int) -> tuple[int, float]:
    """Avoid charging bulk weight for a small tail or final historical page."""
    if remaining_slots < 1:
        raise ValueError("a kline request requires at least one remaining slot")
    limit = min(KLINE_LIMIT, remaining_slots)
    return limit, 1.0 if limit < 100 else KLINE_REQUEST_WEIGHT


@dataclass(slots=True)
class SymbolRecord:
    code: str
    name: str
    market: str
    binance_symbol: str
    pair: str | None
    base_asset: str | None
    quote_asset: str | None
    margin_asset: str | None
    contract_type: str | None
    status: str | None
    onboard_time: str | None
    current_exchange_info: bool = True
    underlying_type: str | None = None


@dataclass(slots=True)
class ExistingCandleInfo:
    rows: int
    latest_ms: int | None
    interval_ok: bool
    earliest_ms: int | None = None
    error: str | None = None


@dataclass(slots=True)
class DownloadResult:
    asset_class: str
    code: str
    binance_symbol: str
    market: str
    status: str
    rows: int
    output_path: str | None
    first_date: str | None = None
    last_date: str | None = None
    message: str | None = None


class _PipelineProgress:
    def __init__(
        self,
        path: Path,
        *,
        total_units: int,
        started_at: datetime,
    ) -> None:
        self.path = path
        self.started_at = started_at
        self.total = max(0, int(total_units))
        self.current = 0
        self.status_counts: dict[str, int] = {}
        self.telemetry_counts: dict[str, int] = {}
        self.recent_errors: list[dict[str, str]] = []
        self.previous_run = self._load_previous_run()
        self._lock = threading.Lock()
        self._last_telemetry_publish = 0.0
        self._write("running", "initializing")

    def _load_previous_run(self) -> dict[str, object] | None:
        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            return None
        if not isinstance(payload, dict):
            return None
        keys = (
            "state",
            "phase",
            "current",
            "total",
            "unit",
            "ratio",
            "started_at_utc",
            "updated_at_utc",
            "status_counts",
            "telemetry_counts",
            "recent_errors",
        )
        return {key: payload.get(key) for key in keys if key in payload}

    def _write(self, state: str, phase: str) -> None:
        observed = datetime.now(timezone.utc)
        elapsed = max(0.001, (observed - self.started_at).total_seconds())
        rate = self.current / elapsed if self.current else 0.0
        remaining = max(0, self.total - self.current)
        eta_seconds = int(math.ceil(remaining / rate)) if rate > 0 else None
        if state == "source_deferred":
            eta_seconds = None
            phase = "waiting_for_admission"
        payload = {
            "schema_version": 1,
            "state": state,
            "label": "Binance USD-M K線與歷史特徵",
            "phase": phase,
            "current": self.current,
            "total": self.total,
            "unit": "symbol-or-feature-stage",
            "ratio": self.current / self.total if self.total else 1.0,
            "started_at_utc": self.started_at.isoformat(),
            "updated_at_utc": observed.isoformat(),
            "elapsed_seconds": elapsed,
            "items_per_second": rate,
            "remaining_seconds": eta_seconds,
            "estimated_complete_at_utc": (
                (observed + timedelta(seconds=eta_seconds)).isoformat()
                if eta_seconds is not None
                else None
            ),
            "status_counts": dict(sorted(self.status_counts.items())),
            "telemetry_counts": dict(sorted(self.telemetry_counts.items())),
            "recent_errors": list(self.recent_errors),
            "previous_run": self.previous_run,
            "basis": (
                "completed symbols and feature stages divided by full elapsed time; "
                "request pages are separate telemetry because endpoint depth varies"
            ),
        }
        _write_text_atomic(
            self.path,
            json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        )

    def update(
        self,
        phase: str,
        status: str,
        *,
        item: str | None = None,
        message: str | None = None,
    ) -> None:
        with self._lock:
            self.current = min(self.total, self.current + 1)
            self.status_counts[status] = self.status_counts.get(status, 0) + 1
            if status in {"failed", "partial"}:
                self.recent_errors.append(
                    {
                        "phase": str(phase),
                        "item": str(item or "unknown"),
                        "status": str(status),
                        "message": str(message or "no error detail supplied"),
                    }
                )
                self.recent_errors = self.recent_errors[-20:]
            self._write("running", phase)

    def observe_request_page(self, phase: str) -> None:
        """Track HTTP pages without falsely advancing logical completion."""

        with self._lock:
            self.telemetry_counts["request_pages"] = (
                self.telemetry_counts.get("request_pages", 0) + 1
            )
            observed = datetime.now(timezone.utc).timestamp()
            if observed - self._last_telemetry_publish >= 1.0:
                self._last_telemetry_publish = observed
                self._write("running", phase)

    def revise_total(self, total: int, *, phase: str) -> None:
        with self._lock:
            new_total = int(total)
            if new_total < self.current:
                raise ValueError("progress total cannot be below completed units")
            self.total = new_total
            self._write("running", phase)

    def finish(self, *, failed: bool = False, state: str | None = None) -> None:
        with self._lock:
            incomplete = self.current != self.total
            if not failed and not incomplete:
                self.current = self.total
            final_state = state or ("failed" if failed else "partial" if incomplete else "complete")
            self._write(final_state, "complete")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Download Binance USD-M perpetual one-minute candles with dynamic "
            "request-weight pacing and atomic parquet publication."
        )
    )
    parser.add_argument("--output-dir", default="data_binance/1m")
    parser.add_argument(
        "--lock-timeout-seconds",
        type=parse_lock_timeout_seconds,
        default=DEFAULT_LOCK_TIMEOUT_SECONDS,
        help="Maximum dataset-writer lock wait; 0 makes one nonblocking attempt.",
    )
    parser.add_argument(
        "--mode",
        choices=["incremental", "daily-update", "full"],
        default="incremental",
        help=(
            "incremental fetches the missing tail; daily-update is an alias; "
            "full reconciles requested head and tail coverage; --refresh forces rebuild."
        ),
    )
    parser.add_argument("--start-date", default="2019-09-08")
    parser.add_argument("--end-date", default="today")
    parser.add_argument(
        "--workers",
        type=int,
        default=32,
        help="Concurrent symbol workers; official shared buckets control actual request starts.",
    )
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--refresh", action="store_true")
    parser.add_argument(
        "--tail-only",
        action="store_true",
        help=(
            "Fetch only the missing/reconciliation tail. Do not restart from the "
            "requested historical start merely because the local head is shorter; "
            "use a separate full/backfill run to repair historical heads."
        ),
    )
    parser.add_argument(
        "--request-weight-per-minute",
        type=float,
        default=None,
        help=(
            "Optional slower IP weight budget. Runtime exchangeInfo is always "
            "authoritative and a higher requested value is clamped."
        ),
    )
    parser.add_argument("--max-retries", type=int, default=8)
    parser.add_argument('--symbols', nargs='+', default=None,
                        help='Explicit quality-repair subset; retain the full catalog and global reports.')
    parser.add_argument("--retry-base", type=float, default=0.6)
    parser.add_argument(
        "--skip-historical-features",
        action="store_true",
        help=(
            "Skip mark/index/premium, funding, OI, positioning, taker-flow and "
            "basis enrichment. The default captures every anonymous historical feature."
        ),
    )
    parser.add_argument(
        "--feature-workers",
        type=int,
        default=None,
        help="Parallel feature workers; defaults to --workers.",
    )
    parser.add_argument(
        "--archive-report-dir",
        default=None,
        help="Optional per-run source report archive before a later job overwrites it.",
    )
    return parser.parse_args()


def _date_to_ms(value: str, *, end_of_day: bool) -> int:
    parsed = datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    if end_of_day:
        parsed = parsed.replace(hour=23, minute=59, second=59, microsecond=999000)
    return int(parsed.timestamp() * 1000)


def _ms_to_date_string(value: int) -> str:
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


def _latest_closed_candle_start_ms(now: datetime | None = None) -> int:
    current = (
        now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc)
    )
    current_ms = int(current.timestamp() * 1000)
    return (current_ms // CANDLE_INTERVAL_MS) * CANDLE_INTERVAL_MS - CANDLE_INTERVAL_MS


def _normalize_date_frame(frame: pl.DataFrame) -> pl.DataFrame:
    if frame.is_empty() or "date" not in frame.columns:
        return frame
    expected = None
    if "binance_close_time_ms" in frame.columns:
        close_ms = pl.col("binance_close_time_ms").cast(pl.Int64, strict=False)
        valid_close = close_ms.is_not_null() & (
            close_ms % CANDLE_INTERVAL_MS == CANDLE_INTERVAL_MS - 1
        )
        expected = pl.when(valid_close).then(
            pl.from_epoch(close_ms - (CANDLE_INTERVAL_MS - 1), time_unit="ms")
        ).otherwise(None)
    reused = canonical_date_frame(frame, expected_timestamps=expected)
    if reused is not None:
        return reused
    parsed_date = (
        pl.col("date").str.to_datetime(strict=False)
        if frame.schema.get("date") == pl.String
        else pl.col("date").cast(pl.Datetime("us"), strict=False)
    )
    expression = parsed_date
    if "binance_close_time_ms" in frame.columns:
        close_time_ms = pl.col("binance_close_time_ms").cast(pl.Int64, strict=False)
        valid_close_time = close_time_ms.is_not_null() & (
            close_time_ms % CANDLE_INTERVAL_MS == CANDLE_INTERVAL_MS - 1
        )
        # Binance kline close time redundantly identifies the exact open-time
        # minute.  Prefer it only when it satisfies the documented interval
        # boundary.  This repairs a persisted date-string bit flip without
        # rounding an ambiguous timestamp or inventing a candle.
        canonical_open = pl.from_epoch(
            close_time_ms - (CANDLE_INTERVAL_MS - 1),
            time_unit="ms",
        )
        expression = (
            pl.when(valid_close_time).then(canonical_open).otherwise(parsed_date)
        )
    return (
        frame.with_columns(expression.dt.strftime("%Y-%m-%d %H:%M:%S").alias("date"))
        .drop_nulls("date")
        .sort("date")
    )


def _latest_ms(frame: pl.DataFrame) -> int | None:
    normalized = _normalize_date_frame(frame)
    if normalized.is_empty() or "date" not in normalized.columns:
        return None
    latest = normalized.select(pl.col("date").str.to_datetime().max()).item()
    if latest is None:
        return None
    return int(latest.replace(tzinfo=timezone.utc).timestamp() * 1000)


def _earliest_ms(frame: pl.DataFrame) -> int | None:
    normalized = _normalize_date_frame(frame)
    if normalized.is_empty() or "date" not in normalized.columns:
        return None
    earliest = normalized.select(pl.col("date").str.to_datetime().min()).item()
    if earliest is None:
        return None
    return int(earliest.replace(tzinfo=timezone.utc).timestamp() * 1000)


def _frame_matches_1m_interval(frame: pl.DataFrame) -> bool:
    normalized = _normalize_date_frame(frame)
    if normalized.height < 3 or "date" not in normalized.columns:
        return True
    parsed = normalized.select(
        pl.col("date").str.to_datetime(strict=False).alias("date")
    ).drop_nulls("date")
    deltas = (
        parsed.select(pl.col("date").diff().dt.total_seconds().alias("delta"))
        .drop_nulls("delta")
        .filter(pl.col("delta") > 0)
    )
    if deltas.is_empty():
        return True
    median_delta = float(deltas.select(pl.col("delta").median()).item())
    return median_delta <= (CANDLE_INTERVAL_MS / 1000) * 4


def _load_existing_info(path: Path, *, open_file=None) -> ExistingCandleInfo:
    try:
        parquet = (open_file or pq.ParquetFile)(path, memory_map=True)
        rows, earliest_ms, latest_ms, interval_likely_ok = parquet_temporal_metadata(
            parquet,
            column="date",
            expected_interval_ms=CANDLE_INTERVAL_MS,
        )
        if "date" not in set(parquet.schema_arrow.names):
            return ExistingCandleInfo(
                rows=rows,
                latest_ms=None,
                interval_ok=False,
                error="missing date column",
            )
        if (
            earliest_ms is not None
            and latest_ms is not None
            and interval_likely_ok is True
        ):
            return ExistingCandleInfo(
                rows=rows,
                latest_ms=latest_ms,
                interval_ok=True,
                earliest_ms=earliest_ms,
            )
        dates = pl.from_arrow(parquet.read(columns=["date"]) if open_file is not None
                              else pq.read_table(path, columns=["date"], memory_map=True))
        return ExistingCandleInfo(
            rows=rows,
            latest_ms=_latest_ms(dates),
            interval_ok=_frame_matches_1m_interval(dates),
            earliest_ms=_earliest_ms(dates),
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


def _load_logical_existing_info(path: Path, *, base_coverage=None) -> ExistingCandleInfo:
    """Return coverage for the immutable base plus its bounded hot tail."""

    base = (base_coverage.read() if base_coverage is not None
            else _load_existing_info(path))
    tail_path = hot_tail_path(path)
    if not source_is_file(tail_path) or base.error is not None:
        return base
    tail = _load_existing_info(tail_path)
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

    newer_count, first_new = tail_newer_summary(
        pl.from_arrow(pq.read_table(tail_path, columns=["date"], memory_map=True)),
        base_latest_ms=base.latest_ms, normalize=_normalize_date_frame,
    )
    contiguous = (
        first_new is None
        or int(first_new.replace(tzinfo=timezone.utc).timestamp() * 1000)
        <= base.latest_ms + CANDLE_INTERVAL_MS
    )
    return ExistingCandleInfo(
        rows=base.rows + newer_count,
        latest_ms=max(
            value for value in (base.latest_ms, tail.latest_ms) if value is not None
        ),
        interval_ok=bool(base.interval_ok and tail.interval_ok and contiguous),
        earliest_ms=min(
            value for value in (base.earliest_ms, tail.earliest_ms) if value is not None
        ),
    )


def _read_parquet(path: Path) -> pl.DataFrame:
    return pl.from_arrow(pq.read_table(path, memory_map=True))


def _write_parquet_atomic(frame: pl.DataFrame, path: Path) -> None:
    # Candle merges retain feature values. Preserve their clock proof only if
    # every contributing base/tail source agrees; mixed legacy tails migrate.
    metadata = preserved_statistics_clock([path, hot_tail_path(path)])
    table = frame.to_arrow().replace_schema_metadata(metadata or None)
    write_working_parquet(path, table,**hot_tail_write_options(path))


def _write_text_atomic(path: Path, text: str) -> None:
    atomic_write_text(path, text)


def _write_csv_atomic(frame: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{source_name(path)}.{os.getpid()}.tmp")
    try:
        frame.write_csv(temporary)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _merge_existing_with_fresh(
    existing: pl.DataFrame,
    fresh: pl.DataFrame,
    effective_start_ms: int,
) -> tuple[pl.DataFrame, bool]:
    normalized = _normalize_date_frame(existing)
    cutoff = _ms_to_date_string(effective_start_ms)
    kept = normalized.filter(pl.col("date") < cutoff)
    overlap_existing = normalized.filter(pl.col("date") >= cutoff)
    overlap = pl.concat(
        [
            overlap_existing.with_columns(pl.lit(0).alias("__priority")),
            fresh.with_columns(pl.lit(1).alias("__priority")),
        ],
        how="diagonal_relaxed",
    ).sort(["date", "__priority"])
    values = [
        column for column in overlap.columns if column not in {"date", "__priority"}
    ]
    merged_overlap = (
        overlap.group_by("date", maintain_order=True)
        .agg([pl.col(column).drop_nulls().last().alias(column) for column in values])
        .sort("date")
    )
    combined = pl.concat([kept, merged_overlap], how="diagonal_relaxed").sort("date")
    common = [column for column in normalized.columns if column in combined.columns]
    unchanged = (
        normalized.height == combined.height
        and bool(common)
        and normalized.select(common).equals(combined.select(common))
    )
    return combined, not unchanged


def _validate_candles(frame: pl.DataFrame) -> None:
    missing = [column for column in OUTPUT_COLUMNS if column not in frame.columns]
    if missing:
        raise ValueError(f"normalized Binance candles missing columns: {missing}")
    if frame.select(pl.col("date").is_duplicated().any()).item():
        raise ValueError("normalized Binance candles contain duplicate timestamps")
    invalid = frame.filter(
        invalid_candle_values()
        | (pl.col("binance_volume_quote") < 0)
        | (pl.col("binance_trade_count") < 0)
    )
    if not invalid.is_empty():
        raise ValueError(f"Binance returned {invalid.height} invalid OHLCV rows")


def _normalize_candles(raw_rows: list[list[Any]]) -> pl.DataFrame:
    schema = {
        "open_time_ms": pl.Int64, "open": pl.Float64, "max": pl.Float64,
        "min": pl.Float64, "close": pl.Float64, "binance_volume_base": pl.Float64,
        "binance_close_time_ms": pl.Int64, "binance_volume_quote": pl.Float64,
        "binance_trade_count": pl.Int64, "binance_taker_buy_base_volume": pl.Float64,
        "binance_taker_buy_quote_volume": pl.Float64,
    }
    frame = numeric_candle_page(raw_rows, schema, timestamp="open_time_ms", skip_short_rows=True)
    if frame is None:
        return _normalize_candles_reference(raw_rows)
    frame = (frame.with_columns(pl.col("close").alias("adjclose"),
                               pl.col("binance_volume_base").alias("Trading_Volume"))
             .sort("open_time_ms").unique(subset=["date"], keep="last", maintain_order=True)
             .sort("date").select(OUTPUT_COLUMNS))
    _validate_candles(frame)
    return frame


def _normalize_candles_reference(raw_rows: list[list[Any]]) -> pl.DataFrame:
    """Scalar compatibility/error oracle for uncommon payload representations."""
    rows: list[dict[str, Any]] = []
    for row in raw_rows:
        if len(row) < 11:
            continue
        open_time = int(row[0])
        close = float(row[4])
        rows.append(
            {
                "open_time_ms": open_time,
                "date": _ms_to_date_string(open_time),
                "open": float(row[1]),
                "max": float(row[2]),
                "min": float(row[3]),
                "close": close,
                "adjclose": close,
                "Trading_Volume": float(row[5]),
                "binance_volume_base": float(row[5]),
                "binance_volume_quote": float(row[7]),
                "binance_trade_count": int(row[8]),
                "binance_taker_buy_base_volume": float(row[9]),
                "binance_taker_buy_quote_volume": float(row[10]),
                "binance_close_time_ms": int(row[6]),
            }
        )
    if not rows:
        return pl.DataFrame({column: [] for column in OUTPUT_COLUMNS})
    frame = (
        pl.DataFrame(rows)
        .sort("open_time_ms")
        .unique(subset=["date"], keep="last", maintain_order=True)
        .drop("open_time_ms")
        .sort("date")
    )
    _validate_candles(frame)
    return frame


def _safe_symbol(value: str) -> str:
    # Binance explicitly permits non-ASCII symbol names. Preserve the exact
    # exchange identifier and reject only values that are unsafe as one local
    # filename component.
    symbol = str(value).strip()
    if (
        not symbol
        or symbol in {".", ".."}
        or "/" in symbol
        or "\\" in symbol
        or any(ord(character) < 32 for character in symbol)
    ):
        raise ValueError(f"unsafe Binance symbol: {value!r}")
    return symbol


class BinanceClient:
    def __init__(
        self,
        *,
        requested_weight_per_minute: float | None,
        max_retries: int,
        retry_base: float,
    ) -> None:
        fallback = provider_rate_limit("binance_usdm_request_weight")
        requested = (
            fallback.requests
            if requested_weight_per_minute is None
            else max(0.001, float(requested_weight_per_minute))
        )
        self.requested_weight_per_minute = requested
        self.weight_per_minute = min(float(fallback.requests), requested)
        self.max_retries = max(0, int(max_retries))
        self.retry_base = max(0.1, float(retry_base))
        self._limiter_lock = threading.Lock()
        self.limiter = self._new_limiter(self.weight_per_minute)
        self._endpoint_limiters = {
            "/fapi/v1/fundingRate": SharedRateLimiter(
                provider_rate_limit("binance_usdm_funding_history").interval_seconds,
                name="binance_usdm_funding_history",
            ),
            "futures_data": SharedRateLimiter(
                provider_rate_limit("binance_usdm_statistics_history").interval_seconds,
                name="binance_usdm_statistics_history",
            ),
        }

    @staticmethod
    def _new_limiter(weight_per_minute: float) -> SharedRateLimiter:
        return SharedRateLimiter(
            60.0 / max(0.001, float(weight_per_minute)),
            name="binance_usdm_request_weight",
        )

    def endpoint_limiter_activity(self) -> dict[str, dict[str, float | int | str]]:
        """Report local grants; shared IP quota may include other processes."""

        return {
            key: {
                **limiter.grant_activity(),
                "interval_seconds": limiter.interval_seconds,
                "sharing_scope": "per_ip_local_process",
            }
            for key, limiter in self._endpoint_limiters.items()
        }

    def configure_exchange_limits(self, payload: dict[str, Any]) -> None:
        candidates: list[float] = []
        interval_seconds = {
            "SECOND": 1.0,
            "MINUTE": 60.0,
            "HOUR": 3600.0,
            "DAY": 86400.0,
        }
        for row in payload.get("rateLimits", []):
            if row.get("rateLimitType") != "REQUEST_WEIGHT":
                continue
            unit_seconds = interval_seconds.get(str(row.get("interval") or "").upper())
            try:
                seconds = unit_seconds * float(row.get("intervalNum"))
                limit = float(row.get("limit"))
            except (TypeError, ValueError):
                continue
            if seconds and seconds > 0 and limit > 0:
                candidates.append(limit * 60.0 / seconds)
        if not candidates:
            raise RuntimeError(
                "Binance exchangeInfo has no usable REQUEST_WEIGHT limit"
            )
        observed_weight_per_minute = min(candidates)
        effective = min(observed_weight_per_minute, self.requested_weight_per_minute)
        with self._limiter_lock:
            self.weight_per_minute = effective
            self.limiter = self._new_limiter(effective)

    def _defer_retry(
        self,
        limiter: SharedRateLimiter,
        attempt: int,
        *,
        headers: Any = None,
    ) -> None:
        retry_after = headers.get("Retry-After") if headers is not None else None
        limiter.defer(
            retry_delay_seconds(
                attempt,
                base=self.retry_base,
                retry_after=retry_after,
            )
        )

    def get(self, path: str, params: dict[str, Any], *, weight: float) -> Any:
        last_error: Exception | None = None
        for attempt in range(self.max_retries + 1):
            with self._limiter_lock:
                limiter = self.limiter
            endpoint_limiter = None
            if path == "/fapi/v1/fundingRate":
                endpoint_limiter = self._endpoint_limiters[path]
            elif path.startswith("/futures/data/"):
                endpoint_limiter = self._endpoint_limiters["futures_data"]
            if endpoint_limiter is not None:
                endpoint_limiter.wait()
            limiter.wait(cost=weight)
            query = f"?{urlencode(params)}" if params else ""
            request = Request(
                f"{BASE_URL}{path}{query}",
                headers={"Accept": "application/json", "User-Agent": "stockAgent/1"},
            )
            try:
                with urlopen(request, timeout=30) as response:
                    response_headers = response.headers
                    payload = json.load(response)
                if isinstance(payload, dict) and int(payload.get("code", 0)) < 0:
                    code = int(payload["code"])
                    if code in {-1003, -1008}:
                        self._defer_retry(limiter, attempt, headers=response_headers)
                        if attempt < self.max_retries:
                            continue
                    raise RuntimeError(
                        f"Binance API error code={code} msg={payload.get('msg')}"
                    )
                return payload
            except HTTPError as exc:
                last_error = exc
                if exc.code in {418, 429, 500, 502, 503, 504}:
                    self._defer_retry(limiter, attempt, headers=exc.headers)
                    if attempt < self.max_retries:
                        exc.close()
                        continue
                raise
            except RETRYABLE_NETWORK_ERRORS as exc:
                last_error = exc
                if attempt < self.max_retries:
                    self._defer_retry(limiter, attempt)
                    continue
                raise
        if last_error is not None:
            raise last_error
        raise RuntimeError("Binance request failed without explicit error")


def _symbol_from_exchange_info(row: dict[str, Any]) -> SymbolRecord | None:
    if row.get("contractType") != "PERPETUAL" or row.get("status") != "TRADING":
        return None
    symbol = _safe_symbol(str(row.get("symbol") or ""))
    if not symbol:
        return None
    onboard = row.get("onboardDate")
    return SymbolRecord(
        code=symbol,
        name=symbol,
        market="binance_usdm_perp",
        binance_symbol=symbol,
        pair=row.get("pair"),
        base_asset=row.get("baseAsset"),
        quote_asset=row.get("quoteAsset"),
        margin_asset=row.get("marginAsset"),
        contract_type=row.get("contractType"),
        status=row.get("status"),
        onboard_time=_ms_to_date_string(int(onboard)) if onboard else None,
        current_exchange_info=True,
        underlying_type=row.get("underlyingType"),
    )


def _load_prior_symbols(path: Path) -> list[SymbolRecord]:
    if not path_exists(path):
        return []
    try:
        rows = pl.read_csv(path).to_dicts()
    except Exception:
        return []
    records: list[SymbolRecord] = []
    for row in rows:
        try:
            symbol = _safe_symbol(
                str(row.get("binance_symbol") or row.get("code") or "")
            )
        except ValueError:
            continue
        records.append(
            SymbolRecord(
                code=symbol,
                name=str(row.get("name") or symbol),
                market="binance_usdm_perp",
                binance_symbol=symbol,
                pair=row.get("pair"),
                base_asset=row.get("base_asset"),
                quote_asset=row.get("quote_asset"),
                margin_asset=row.get("margin_asset"),
                contract_type=row.get("contract_type"),
                status=row.get("status"),
                onboard_time=row.get("onboard_time"),
                current_exchange_info=False,
                underlying_type=row.get("underlying_type"),
            )
        )
    return records


def _fetch_symbols(
    client: BinanceClient,
    symbols_path: Path,
    *,
    limit: int | None,
) -> tuple[list[SymbolRecord], dict[str, Any]]:
    payload = client.get(EXCHANGE_INFO_ENDPOINT, {}, weight=1.0)
    if not isinstance(payload, dict):
        raise RuntimeError("Binance exchangeInfo returned a non-object payload")
    client.configure_exchange_limits(payload)
    by_symbol: dict[str, SymbolRecord] = {
        record.binance_symbol: record for record in _load_prior_symbols(symbols_path)
    }
    for row in payload.get("symbols", []):
        record = _symbol_from_exchange_info(row)
        if record is not None:
            by_symbol[record.binance_symbol] = record
    records = sorted(by_symbol.values(), key=lambda record: record.binance_symbol)
    if limit is not None:
        records = records[: max(0, int(limit))]
    return records, payload


def _first_available_candle_ms(
    client: BinanceClient,
    symbol: str,
    *,
    start_ms: int,
    end_ms: int,
) -> int | None:
    """Check the provider's first actual bar, not exchangeInfo's listing date."""
    payload = client.get(
        KLINE_ENDPOINT,
        {
            "symbol": symbol,
            "interval": KLINE_INTERVAL,
            "startTime": str(start_ms),
            "endTime": str(end_ms + CANDLE_INTERVAL_MS - 1),
            "limit": "1",
        },
        weight=1.0,
    )
    if not isinstance(payload, list) or len(payload) > 1:
        raise RuntimeError("Binance first-candle probe returned an invalid payload")
    if not payload:
        return None  # No proof that the existing historical head is complete.
    row = payload[0]
    if not isinstance(row, list) or len(row) < 11:
        raise RuntimeError("Binance first-candle probe returned an invalid candle")
    first_ms = int(row[0])
    if first_ms < start_ms or first_ms > end_ms:
        raise RuntimeError("Binance first-candle probe returned an out-of-range candle")
    return first_ms


def _download_symbol(
    client: BinanceClient,
    record: SymbolRecord,
    output_dir: Path,
    *,
    start_ms: int,
    end_ms: int,
    mode: str,
    refresh: bool,
    tail_only: bool = False,
    page_progress_callback: Any = None,
    base_proofs: CandleBaseProofs | None = None,
) -> DownloadResult:
    output_path = output_dir / f"{record.code}_features.parquet"
    base_coverage = (CandleBaseCoverage(output_path, _load_existing_info, proofs=base_proofs)
                     if tail_only and base_proofs is not None else None)
    existing: ExistingCandleInfo | None = None
    effective_start = start_ms
    closed_end = min(end_ms, _latest_closed_candle_start_ms())
    if record.onboard_time:
        effective_start = max(
            effective_start,
            int(
                datetime.strptime(record.onboard_time, "%Y-%m-%d %H:%M:%S")
                .replace(tzinfo=timezone.utc)
                .timestamp()
                * 1000
            ),
        )

    requested_start = effective_start

    if path_exists(output_path) and not refresh:
        existing = _load_logical_existing_info(output_path, base_coverage=base_coverage)
        if existing.error is not None or not existing.interval_ok:
            if tail_only:
                return DownloadResult(
                    "crypto_binance_usdm_perp",
                    record.code,
                    record.binance_symbol,
                    record.market,
                    "repair_required",
                    existing.rows,
                    str(output_path),
                    message=(
                        "Existing parquet failed the 1m contract; tail-only mode "
                        "will not overwrite historical data. Run a backfill repair."
                    ),
                )
            print(
                f"[binance] {record.binance_symbol}: invalid existing parquet; "
                "rebuilding from requested start",
                flush=True,
            )
            existing = None
        elif existing.rows and existing.latest_ms is not None:
            effective_start, missing_head = resolve_incremental_reconcile_start_ms(
                expected_first_ms=effective_start,
                earliest_existing_ms=existing.earliest_ms,
                latest_existing_ms=existing.latest_ms,
                overlap_ms=CANDLE_INTERVAL_MS,
                repair_missing_head=not tail_only,
            )
            if missing_head and not tail_only and effective_start <= closed_end:
                # exchangeInfo.onboardDate can precede the first published
                # candle by days or more. Probe the actual source head before
                # repeatedly downloading years of already-present history.
                first_available = _first_available_candle_ms(
                    client,
                    record.binance_symbol,
                    start_ms=effective_start,
                    end_ms=closed_end,
                )
                if first_available is not None and existing.earliest_ms is not None:
                    requested_start = max(requested_start, first_available)
                    if first_available >= existing.earliest_ms:
                        effective_start, _ = resolve_incremental_reconcile_start_ms(
                            expected_first_ms=effective_start,
                            earliest_existing_ms=existing.earliest_ms,
                            latest_existing_ms=existing.latest_ms,
                            overlap_ms=CANDLE_INTERVAL_MS,
                            repair_missing_head=False,
                        )
                    else:
                        effective_start = first_available
    elif tail_only:
        effective_start = max(
            effective_start,
            closed_end - 24 * 60 * CANDLE_INTERVAL_MS,
        )

    existing_frame: pl.DataFrame | None = None
    request_windows = [(effective_start, closed_end)]
    if not tail_only and existing is not None and existing.rows:
        # Inspect the actual logical dates once, then reuse this frame for the
        # merge. A current last bar is not evidence of a complete middle.
        existing_frame = read_logical_parquet(output_path)
        if existing.earliest_ms is not None:
            # Current exchangeInfo can postdate retained source history. Its
            # snapshot listing clock must not suppress an observed old gap.
            requested_start = max(start_ms, min(requested_start, existing.earliest_ms))
        planned = plan_candle_reconcile_windows(
            existing_frame, earliest_ms=existing.earliest_ms, latest_ms=existing.latest_ms,
            start_ms=min(requested_start, effective_start), end_ms=closed_end,
            interval_ms=CANDLE_INTERVAL_MS,
        )
        request_windows = planned if planned is not None else [(requested_start, closed_end)]
        # At this fixed 499-row weight tier, combine small disjoint windows
        # that fit in one response. Large healthy middles are never fetched.
        packed: list[tuple[int, int]] = []
        for low, high in request_windows:
            if packed and (high - packed[-1][0]) // CANDLE_INTERVAL_MS + 1 <= KLINE_LIMIT:
                packed[-1] = (packed[-1][0], high)
            else:
                packed.append((low, high))
        request_windows = packed
        if request_windows:
            effective_start = min(window[0] for window in request_windows)

    if not request_windows or effective_start > closed_end:
        if existing is not None and existing.rows:
            return DownloadResult(
                "crypto_binance_usdm_perp",
                record.code,
                record.binance_symbol,
                record.market,
                "skipped_up_to_date",
                existing.rows,
                str(output_path),
            )
        return DownloadResult(
            "crypto_binance_usdm_perp",
            record.code,
            record.binance_symbol,
            record.market,
            "unavailable_outside_listing_window",
            0,
            None,
            message="Requested range ends before listing or before a completed candle.",
        )

    candles = CandleFrameBuffer(_normalize_candles)
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    for window_start, window_end in request_windows:
        cursor = window_start
        while cursor <= window_end:
            page_limit, page_weight = _kline_page_request(
                (window_end - cursor) // CANDLE_INTERVAL_MS + 1
            )
            payload = client.get(
                KLINE_ENDPOINT,
                {
                    "symbol": record.binance_symbol,
                    "interval": KLINE_INTERVAL,
                    "startTime": str(cursor),
                    "endTime": str(window_end + CANDLE_INTERVAL_MS - 1),
                    "limit": str(page_limit),
                },
                weight=page_weight,
            )
            if page_progress_callback is not None:
                page_progress_callback(record.code)
            if not isinstance(payload, list):
                raise RuntimeError("Binance kline endpoint returned a non-list payload")
            chunk = [row for row in payload if isinstance(row, list) and len(row) >= 11]
            if not chunk:
                break
            candles.extend(
                row for row in chunk if window_start <= int(row[0]) <= window_end
                and int(row[6]) < now_ms
            )
            last_open = max(int(row[0]) for row in chunk)
            next_cursor = last_open + CANDLE_INTERVAL_MS
            if next_cursor <= cursor:
                raise RuntimeError("Binance kline pagination made no forward progress")
            cursor = next_cursor
            if len(chunk) < page_limit:
                break

    fresh = candles.finish()
    if fresh.is_empty():
        if existing is not None and existing.rows:
            return DownloadResult(
                "crypto_binance_usdm_perp",
                record.code,
                record.binance_symbol,
                record.market,
                "skipped_up_to_date",
                existing.rows,
                str(output_path),
            )
        return DownloadResult(
            "crypto_binance_usdm_perp",
            record.code,
            record.binance_symbol,
            record.market,
            "unavailable_no_data",
            0,
            None,
            message="No completed Binance candles in the requested range.",
        )

    frame = fresh
    if existing is not None and existing.rows:
        if tail_only:
            tail_path = hot_tail_path(output_path)
            fresh_latest = _latest_ms(fresh)
            if (
                not source_is_file(tail_path)
                and fresh_latest is not None
                and existing.latest_ms is not None
                and fresh_latest <= existing.latest_ms
            ):
                return DownloadResult(
                    "crypto_binance_usdm_perp",
                    record.code,
                    record.binance_symbol,
                    record.market,
                    "skipped_up_to_date",
                    existing.rows,
                    str(output_path),
                    _ms_to_date_string(existing.earliest_ms)
                    if existing.earliest_ms is not None
                    else None,
                    _ms_to_date_string(existing.latest_ms)
                    if existing.latest_ms is not None
                    else None,
                )
            if source_is_file(tail_path):
                frame, changed = _merge_existing_with_fresh(
                    _read_parquet(tail_path), fresh, effective_start
                )
            else:
                changed = True
            if not changed:
                return DownloadResult(
                    "crypto_binance_usdm_perp",
                    record.code,
                    record.binance_symbol,
                    record.market,
                    "skipped_up_to_date",
                    existing.rows,
                    str(output_path),
                    _ms_to_date_string(existing.earliest_ms)
                    if existing.earliest_ms is not None
                    else None,
                    _ms_to_date_string(existing.latest_ms)
                    if existing.latest_ms is not None
                    else None,
                )
            _validate_candles(frame)
            _write_parquet_atomic(frame, tail_path)
            logical = _load_logical_existing_info(output_path, base_coverage=base_coverage)
            return DownloadResult(
                "crypto_binance_usdm_perp",
                record.code,
                record.binance_symbol,
                record.market,
                "updated",
                logical.rows,
                str(output_path),
                _ms_to_date_string(logical.earliest_ms)
                if logical.earliest_ms is not None
                else None,
                _ms_to_date_string(logical.latest_ms)
                if logical.latest_ms is not None
                else None,
            )
        frame, changed = _merge_existing_with_fresh(
            existing_frame if existing_frame is not None else read_logical_parquet(output_path),
            fresh, effective_start
        )
        if not changed:
            if not source_is_file(hot_tail_path(output_path)):
                return DownloadResult(
                    "crypto_binance_usdm_perp",
                    record.code,
                    record.binance_symbol,
                    record.market,
                    "skipped_up_to_date",
                    existing.rows,
                    str(output_path),
                )
    _validate_candles(frame)
    _write_parquet_atomic(frame, output_path)
    remove_hot_tail(output_path)
    return DownloadResult(
        "crypto_binance_usdm_perp",
        record.code,
        record.binance_symbol,
        record.market,
        "updated",
        frame.height,
        str(output_path),
        frame["date"].min(),
        frame["date"].max(),
    )


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    args = parse_args()
    if args.tail_only and (args.refresh or args.mode == "full"):
        raise ValueError("--tail-only cannot be combined with --refresh or --mode full")
    output_dir = Path(args.output_dir)
    from stockagent.data_sync.workspace_source_handoff import guard_path
    guard_path(output_dir)
    with exclusive_dataset_lock(
        output_dir / ".download.lock", provider="binance",
        timeout_seconds=args.lock_timeout_seconds,
    ) as acquisition:
        # The workspace alias may have changed while this writer waited.
        guard_path(output_dir)
        _run_locked_download(args, output_dir, lock_wait_seconds=acquisition.wait_seconds)


def _run_locked_download(
    args: argparse.Namespace, output_dir: Path, *, lock_wait_seconds: float,
) -> None:
    from stockagent.data.working_parquet import require_source_acquisition_capacity
    require_source_acquisition_capacity(output_dir)
    base_proofs = CandleBaseProofs(output_dir) if args.tail_only and not args.refresh else None
    work_started = time.monotonic()
    report_root = output_dir
    symbols_path = output_dir / "symbols.csv"
    report_path = output_dir / "download_report.csv"
    summary_path = output_dir / "download_summary.json"
    receipt_path = output_dir / "download_receipt.json"
    progress_path = output_dir / "progress.json"
    start_date = args.start_date.strip()
    end_date = resolve_end_date(args.end_date)
    start_ms = _date_to_ms(start_date, end_of_day=False)
    end_ms = _date_to_ms(end_date, end_of_day=True)
    started_at = datetime.now(timezone.utc)

    client = BinanceClient(
        requested_weight_per_minute=args.request_weight_per_minute,
        max_retries=args.max_retries,
        retry_base=args.retry_base,
    )
    requested_symbols = getattr(args, "symbols", None)
    symbols, exchange_info = _fetch_symbols(
        client,
        symbols_path,
        limit=None if requested_symbols else args.limit,
    )
    if requested_symbols:
        wanted = {_safe_symbol(value) for value in requested_symbols}
        symbols = [row for row in symbols if row.binance_symbol in wanted]
        missing = wanted - {row.binance_symbol for row in symbols}
        if missing:
            raise ValueError('requested Binance symbols unavailable in retained source catalog')
        # A repair subset must not replace the global catalog, latest job
        # summary or progress. Its source files still use the canonical root.
        reports = output_dir / 'quality_repair_runs' / started_at.strftime('%Y%m%dT%H%M%S%fZ')
        reports.mkdir(parents=True, exist_ok=False)
        report_root = reports
        symbols_path = reports / 'symbols.csv'
        report_path = reports / report_path.name
        summary_path = reports / summary_path.name
        receipt_path = reports / receipt_path.name
        progress_path = reports / progress_path.name
    if not symbols:
        raise RuntimeError("No Binance USD-M perpetual symbols found")
    symbols = prioritize_records(symbols, output_dir, tail_only=args.tail_only)
    _write_csv_atomic(pl.DataFrame([asdict(row) for row in symbols]), symbols_path)
    pipeline_progress = _PipelineProgress(
        progress_path,
        total_units=len(symbols)
        + len(symbols)
        * (0 if args.skip_historical_features else len(FEATURE_STAGE_IDS)),
        started_at=started_at,
    )

    print(
        "[binance] start "
        f"symbols={len(symbols)} interval={KLINE_INTERVAL} workers={args.workers} "
        f"weight_per_minute={client.weight_per_minute:.2f} "
        f"kline_limit={KLINE_LIMIT} kline_weight={KLINE_REQUEST_WEIGHT:g}",
        flush=True,
    )

    def worker(record: SymbolRecord) -> DownloadResult:
        result = collect_with_quality_priority(lambda page: _download_symbol(
            client,
            record,
            output_dir,
            start_ms=start_ms,
            end_ms=end_ms,
            mode=args.mode,
            refresh=args.refresh,
            tail_only=args.tail_only,
            page_progress_callback=page,
            base_proofs=base_proofs,
        ), root=output_dir, code=record.code, tail_only=args.tail_only,
            page_observer=lambda _code: pipeline_progress.observe_request_page('candles'))
        pipeline_progress.update(
            "candles", result.status, item=record.code, message=result.message
        )
        return result

    def on_error(record: SymbolRecord, exc: Exception) -> DownloadResult:
        result = DownloadResult(
            "crypto_binance_usdm_perp",
            record.code,
            record.binance_symbol,
            record.market,
            "failed",
            0,
            None,
            message=f"{type(exc).__name__}: {exc}",
        )
        pipeline_progress.update(
            "candles", result.status, item=record.code, message=result.message
        )
        return result

    results = run_parallel_tasks(
        symbols,
        worker,
        max_workers=args.workers,
        desc="download:binance",
        unit="symbol",
        on_error=on_error,
        on_deferred=lambda: pipeline_progress.finish(state="source_deferred"),
        minute_capacity_report=report_root,
        resume_full_minute_pass=args.tail_only and not requested_symbols and args.limit is None,
    )
    if base_proofs is not None:
        base_proofs.finish()

    feature_catalog_path = report_root / "binance_historical_feature_catalog.json"
    _write_text_atomic(
        feature_catalog_path,
        json.dumps(feature_catalog_payload(), ensure_ascii=False, indent=2) + "\n",
    )
    observed_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    historical_feature_results = []
    if not args.skip_historical_features:
        # Tail refreshes must enrich only symbols with newly written candles.
        # Otherwise a quiet/delisted symbol with no hot tail would make the
        # daily pass rewrite its entire multi-year base Parquet.
        updated_codes = {result.code for result in results if result.status == "updated"}
        if args.tail_only:
            retry_codes = pending_feature_capacity_codes(output_dir / 'historical_feature_report.csv')
            updated_codes.update(record.code for record in symbols if record.code in retry_codes
                                 and source_is_file(hot_tail_path(output_dir / f'{record.code}_features.parquet')))
        feature_symbols = (
            [record for record in symbols if record.code in updated_codes]
            if args.tail_only
            else symbols
        )
        feature_symbols = [
            record for record in feature_symbols
            if source_is_file(output_dir / f"{record.code}_features.parquet")
        ]
        pipeline_progress.revise_total(
            len(symbols) + len(feature_symbols) * len(FEATURE_STAGE_IDS),
            phase="historical-features",
        )
        historical_feature_results = run_historical_feature_downloads(
            client,
            feature_symbols,
            output_dir,
            start_ms=start_ms,
            end_ms=end_ms,
            workers=args.feature_workers or args.workers,
            tail_only=args.tail_only,
            observed_at_ms=max(observed_at_ms, int(time.time() * 1000)),
            stage_progress_callback=lambda code, stage, status: (
                pipeline_progress.update(stage, status, item=code)
            ),
        )
    historical_feature_report_path = report_root / "historical_feature_report.csv"
    feature_rows = historical_feature_result_rows(historical_feature_results)
    feature_report = (
        pl.DataFrame(feature_rows, infer_schema_length=None)
        if feature_rows
        else pl.DataFrame(
            schema={
                "code": pl.String,
                "binance_symbol": pl.String,
                "status": pl.String,
                "rows": pl.Int64,
                "output_path": pl.String,
                "changed": pl.Boolean,
                "stage_status_json": pl.String,
                "coverage_json": pl.String,
                "errors_json": pl.String,
                "stage_elapsed_seconds_json": pl.String,
                "total_elapsed_seconds": pl.Float64,
            }
        )
    )
    if not args.skip_historical_features or not source_is_file(historical_feature_report_path):
        _write_csv_atomic(feature_report, historical_feature_report_path)

    historical_by_code = {result.code: result for result in historical_feature_results}
    result_rows = []
    for result in results:
        row = asdict(result)
        historical = historical_by_code.get(result.code)
        row.update(
            {
                "historical_feature_status": (
                    historical.status
                    if historical is not None
                    else "disabled_or_missing"
                ),
                "historical_feature_changed": (
                    historical.changed if historical is not None else False
                ),
                "historical_feature_coverage_json": (
                    historical.coverage_json if historical is not None else "{}"
                ),
                "historical_feature_errors_json": (
                    historical.errors_json if historical is not None else "{}"
                ),
            }
        )
        result_rows.append(row)
    report = pl.DataFrame(result_rows, infer_schema_length=None).sort(
        ["status", "binance_symbol"]
    )
    _write_csv_atomic(report, report_path)

    status_counts: dict[str, int] = {}
    for result in results:
        status_counts[result.status] = status_counts.get(result.status, 0) + 1
    historical_status_counts: dict[str, int] = {}
    for result in historical_feature_results:
        historical_status_counts[result.status] = (
            historical_status_counts.get(result.status, 0) + 1
        )
    ended_at = datetime.now(timezone.utc)
    limiter_activity = client.limiter.grant_activity()
    summary = {
        "asset_class": "crypto_binance_usdm_perp",
        "interval": KLINE_INTERVAL,
        "requested_symbol_filter": requested_symbols,
        "provider_scope_is_complete": not requested_symbols and args.limit is None,
        "symbol_count": len(symbols),
        "status_counts": status_counts,
        "row_count": sum(int(result.rows) for result in results),
        "historical_features_enabled": not args.skip_historical_features,
        "historical_feature_report_is_current_run": not args.skip_historical_features,
        "tail_only": args.tail_only,
        "historical_feature_status_counts": historical_status_counts,
        "historical_feature_availability_contract": "current_exchange_premarket_index_unavailable_v1",
        "historical_feature_source_unavailable_symbols": sum(
            result.status == "source_unavailable" for result in historical_feature_results
        ),
        "historical_feature_stage_latency": stage_latency_summary(historical_feature_results),
        "historical_feature_report": str(historical_feature_report_path),
        "historical_feature_catalog": str(feature_catalog_path),
        "start_date": start_date,
        "end_date": end_date,
        "started_at_utc": started_at.isoformat(),
        "ended_at_utc": ended_at.isoformat(),
        "elapsed_seconds": (ended_at - started_at).total_seconds(),
        "lock_wait_seconds": round(lock_wait_seconds, 6),
        "work_started_at_utc": started_at.isoformat(),
        "work_elapsed_seconds": round(time.monotonic() - work_started, 6),
        "exchange_server_time_ms": exchange_info.get("serverTime"),
        "request_weight_per_minute": client.weight_per_minute,
        "kline_limit": KLINE_LIMIT,
        "kline_request_weight": KLINE_REQUEST_WEIGHT,
        "kline_page_policy": KLINE_PAGE_POLICY,
        "limiter_activity": limiter_activity,
        "endpoint_limiter_activity": client.endpoint_limiter_activity(),
    }
    summary_text = json.dumps(summary, ensure_ascii=False, indent=2) + "\n"
    _write_text_atomic(
        feature_run_summary_path(
            report_root, features_enabled=not args.skip_historical_features
        ),
        summary_text,
    )
    _write_text_atomic(summary_path, summary_text)
    receipt = {
        "contract_version": 1,
        "source": {
            "provider": "Binance USD-M Futures",
            "base_url": BASE_URL,
            "exchange_info_endpoint": EXCHANGE_INFO_ENDPOINT,
            "kline_endpoint": KLINE_ENDPOINT,
            "official_documentation": (
                "https://developers.binance.com/en/docs/catalog/"
                "core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data"
            ),
        },
        "artifacts": {
            source_name(path): {"bytes": path.stat().st_size, "sha256": _sha256(path)}
            for path in (
                symbols_path,
                report_path,
                summary_path,
                historical_feature_report_path,
                feature_catalog_path,
            )
        },
        "status_counts": status_counts,
        "tail_only": args.tail_only,
        "generated_at_utc": ended_at.isoformat(),
    }
    _write_text_atomic(
        receipt_path,
        json.dumps(receipt, ensure_ascii=False, indent=2) + "\n",
    )
    if args.archive_report_dir:
        _archive_run_reports(
            Path(args.archive_report_dir),
            (
                symbols_path,
                report_path,
                summary_path,
                receipt_path,
                historical_feature_report_path,
                feature_catalog_path,
            ),
        )
    failed = status_counts.get("failed", 0) + status_counts.get("repair_required", 0)
    feature_incomplete = historical_status_counts.get(
        "failed", 0
    ) + historical_status_counts.get("partial", 0)
    capacity = feature_capacity_deferral(historical_feature_results)
    pipeline_progress.finish(failed=bool(failed or feature_incomplete),
        state='capacity_deferred' if capacity and not (failed or feature_incomplete) else None)

    print(f"[binance] symbols -> {symbols_path}")
    print(f"[binance] report -> {report_path}")
    print(f"[binance] summary -> {summary_path}")
    print(f"[binance] receipt -> {receipt_path}")
    print(f"[binance] feature report -> {historical_feature_report_path}")
    print(f"[binance] feature catalog -> {feature_catalog_path}")
    print(f"[binance] report: {json.dumps(summary, ensure_ascii=False)}")
    if failed:
        raise RuntimeError(f"Binance download incomplete: {failed} symbols failed")
    if feature_incomplete:
        raise RuntimeError(
            "Binance historical features incomplete: "
            f"{feature_incomplete} symbols were partial or failed"
        )
    if capacity:
        raise capacity
    print("[binance] complete")


if __name__ == "__main__":
    from downloader.common import run_source_cli
    raise SystemExit(run_source_cli(main))
