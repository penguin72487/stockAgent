from __future__ import annotations

try:
    from downloader.source_parquet_io import parquet as _source_parquet_reader
except ModuleNotFoundError:
    from source_parquet_io import parquet as _source_parquet_reader
from stockagent.data.working_parquet import path_exists, source_is_file
from stockagent.data.working_parquet import SourceWorkingCapacityDeferred
from stockagent.data_sync.workspace_volume import WorkspaceMountProbeTimeout


import argparse
import json
import math
import os
import sys
import threading
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen as archive_urlopen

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
from artifact_io import archive_run_reports  # noqa: E402
from candle_frame_buffer import CandleFrameBuffer  # noqa: E402
from candle_columns import numeric_candle_page  # noqa: E402
from quality_priority import collect_with_quality_priority, prioritize_records  # noqa: E402
from http_transport import RETRYABLE_NETWORK_ERRORS  # noqa: E402
from http_pool import pooled_urlopen as urlopen  # noqa: E402
from downloader.dataset_lock import (  # noqa: E402
    DEFAULT_LOCK_TIMEOUT_SECONDS,
    exclusive_dataset_lock,
    parse_lock_timeout_seconds,
)
from okx_historical_features import (  # noqa: E402
    FEATURE_STAGE_IDS,
    feature_acquisition_payload,
    feature_run_summary_path,
    feature_catalog_payload,
    result_rows as historical_feature_result_rows,
    run_historical_feature_downloads,
    stage_latency_summary,
)
from ohlcv_hot_tail import (
    CandleBaseCoverage,
    CandleBaseProofs,
    canonical_date_frame,
    plan_candle_reconcile_windows,  # noqa: E402
    hot_tail_path,
    hot_tail_write_options,
    read_logical_parquet,
    remove_hot_tail,
    tail_newer_summary,
)


BASE_URL = "https://www.okx.com"
INSTRUMENTS_ENDPOINT = "/api/v5/public/instruments"
HISTORY_CANDLES_ENDPOINT = "/api/v5/market/history-candles"
RECENT_CANDLES_ENDPOINT = "/api/v5/market/candles"
RECENT_CANDLE_ENTRIES = 1440
RECENT_RETENTION_MARGIN_ENTRIES = 300
CANDLE_ROUTING_CONTRACT = {
    "version": 1,
    "recent_endpoint": RECENT_CANDLES_ENDPOINT,
    "history_endpoint": HISTORY_CANDLES_ENDPOINT,
    "recent_entries": RECENT_CANDLE_ENTRIES,
    "retention_margin_entries": RECENT_RETENTION_MARGIN_ENTRIES,
    "selection": "complete_closed_contiguous_1m_page_inside_safe_retention",
    "fallback": "same_cursor_history_on_empty_short_or_invalid_recent_page",
    "transport_errors": "propagate_without_switching_endpoint",
}
OUTPUT_COLUMNS = ["date", "open", "max", "min", "close", "adjclose", "Trading_Volume"]
KLINE_BAR = "1m"
CANDLE_INTERVAL_MS = 60 * 1000
OKX_HISTORY_LIMIT = "300"
VOLUME_UNIT_CONTRACT = {
    "Trading_Volume": "quote_currency",
    "okx_volume_contract": "contracts",
    "okx_volume_base": "base_currency",
    "okx_volume_quote": "quote_currency",
    "missing_volume_policy": "reject_no_cross_unit_fallback",
    "unit_source": "https://www.okx.com/docs-v5/en/#rest-api-market-data-get-candlesticks",
}


def _read_parquet(path: Path) -> pl.DataFrame:
    return pl.from_arrow(pq.read_table(path))


def _read_parquet_row_count(path: Path) -> int:
    return int(pq.ParquetFile(path, memory_map=True).metadata.num_rows)


def _read_date_column(path: Path) -> pl.DataFrame:
    return pl.from_arrow(pq.read_table(path, columns=["date"], memory_map=True))


def _write_parquet(frame: pl.DataFrame, path: Path) -> None:
    write_working_parquet(path, frame,**hot_tail_write_options(path))


@dataclass(slots=True)
class SymbolRecord:
    code: str
    name: str
    market: str
    okx_symbol: str
    base_ccy: str | None
    quote_ccy: str | None
    settle_ccy: str | None
    ct_type: str | None
    inst_family: str | None
    uly: str | None
    state: str | None
    list_time: str | None


@dataclass(slots=True)
class DownloadResult:
    asset_class: str
    code: str
    okx_symbol: str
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
        description="Download all OKX perpetual swap one-minute bars to parquet files."
    )
    parser.add_argument("--output-dir", default="data_okx/1m", help="Output folder.")
    parser.add_argument(
        "--mode",
        choices=["incremental", "daily-update", "full"],
        default="incremental",
        help="incremental: reconcile missing head/tail coverage; daily-update: deprecated alias; full: reconcile requested coverage; --refresh forces rebuild.",
    )
    parser.add_argument(
        "--start-date", default="2018-01-01", help="Inclusive start date YYYY-MM-DD; per-symbol listing time is the lower bound"
    )
    parser.add_argument(
        "--end-date", default="today", help="Inclusive end date YYYY-MM-DD or 'today'"
    )
    parser.add_argument(
        "--workers", type=int, default=16, help="Parallel symbol workers"
    )
    parser.add_argument(
        "--limit", type=int, default=None, help="Optional symbol limit for quick tests"
    )
    parser.add_argument('--symbols', nargs='+', default=None,
                        help='Exact quality-repair subset; preserve global catalog and reports.')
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
        help="Optional slower per-endpoint minimum interval. Default uses each endpoint's official profile.",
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
        "--skip-historical-features",
        action="store_true",
        help=(
            "Download only canonical 1m candles. By default, point-in-time "
            "reconstructable OKX historical features are also updated."
        ),
    )
    parser.add_argument(
        "--skip-funding-archive",
        action="store_true",
        help=(
            "Skip OKX monthly historical funding ZIP files and use only the "
            "three-month REST funding history."
        ),
    )
    parser.add_argument(
        "--feature-workers",
        type=int,
        default=None,
        help="Parallel workers for historical features; defaults to --workers.",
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


INSTRUMENT_RATE_LIMITED_PROFILES = frozenset({
    "okx_funding_rate_history", "okx_open_interest_history", "okx_taker_volume_contract",
    "okx_long_short_account_ratio", "okx_top_trader_account_ratio", "okx_top_trader_position_ratio",
})


class OkxClient:
    def __init__(
        self, request_interval: float | None, max_retries: int, retry_base: float,
        *, prefer_recent_candles: bool = True,
    ) -> None:
        self.request_interval = resolve_request_interval(
            "okx_history_candles", request_interval
        )
        self.request_interval_override = request_interval
        self.prefer_recent_candles = prefer_recent_candles
        self._candle_routes = {"recent_pages": 0, "history_fallback_pages": 0}
        self.max_retries = max(0, max_retries)
        self.retry_base = max(0.1, retry_base)
        self._limiter_lock = threading.Lock()
        self._limiters: dict[str, SharedRateLimiter] = {}
        print(
            f"[okx] {describe_rate_limit('okx_history_candles', self.request_interval)}",
            flush=True,
        )

    def _limiter_for_request(
        self, path: str, params: dict[str, Any] | None = None
    ) -> SharedRateLimiter:
        profile_by_path = {
            HISTORY_CANDLES_ENDPOINT: "okx_history_candles",
            RECENT_CANDLES_ENDPOINT: "okx_recent_candles",
            "/api/v5/market/history-mark-price-candles": (
                "okx_history_mark_price_candles"
            ),
            "/api/v5/market/history-index-candles": "okx_history_index_candles",
            "/api/v5/market/index-candles": "okx_index_candles",
            "/api/v5/public/funding-rate-history": "okx_funding_rate_history",
            "/api/v5/public/market-data-history": "okx_market_data_history",
            "/api/v5/rubik/stat/contracts/open-interest-history": "okx_open_interest_history",
            "/api/v5/rubik/stat/taker-volume-contract": "okx_taker_volume_contract",
            "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract": "okx_long_short_account_ratio",
            "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract-top-trader": "okx_top_trader_account_ratio",
            "/api/v5/rubik/stat/contracts/long-short-position-ratio-contract-top-trader": "okx_top_trader_position_ratio",
        }
        profile_name = profile_by_path.get(path)
        interval = self.request_interval
        limiter_name = f"okx:{path}"
        if profile_name is not None:
            interval = resolve_request_interval(profile_name, self.request_interval_override)
            limiter_name = profile_name
        if profile_name in INSTRUMENT_RATE_LIMITED_PROFILES:
            instrument = str((params or {}).get("instId") or "unknown")
            limiter_name = f"{limiter_name}:{instrument}"

        with self._limiter_lock:
            limiter = self._limiters.get(limiter_name)
            if limiter is None:
                limiter = SharedRateLimiter(interval, name=limiter_name)
                self._limiters[limiter_name] = limiter
            return limiter

    def limiter_activity(self) -> dict[str, dict[str, float | int | str]]:
        """Process-local grants, grouped by endpoint; not provider-wide usage."""

        with self._limiter_lock:
            limiters = list(self._limiters.items())
        grouped: dict[str, dict[str, float | int | str]] = {}
        for name, limiter in limiters:
            endpoint = name.split(":", 1)[0]
            activity = limiter.grant_activity()
            entry = grouped.setdefault(
                endpoint,
                {
                    "interval_seconds": limiter.interval_seconds,
                    "limiter_count": 0,
                    "sharing_scope": (
                        "per_instrument" if endpoint in INSTRUMENT_RATE_LIMITED_PROFILES
                        else "per_endpoint"
                    ),
                    "grants_total": 0,
                    "grants_last_60s": 0,
                    "pending_claim_observations": 0,
                },
            )
            entry["limiter_count"] = int(entry["limiter_count"]) + 1
            for key in (
                "grants_total",
                "grants_last_60s",
                "pending_claim_observations",
            ):
                entry[key] = int(entry[key]) + int(activity[key])
        return grouped

    def _defer_retry(
        self,
        limiter: SharedRateLimiter,
        attempt: int,
        *,
        retry_after: str | None = None,
    ) -> None:
        limiter.defer(
            retry_delay_seconds(
                attempt,
                base=self.retry_base,
                retry_after=retry_after,
            )
        )

    def candle_route_activity(self) -> dict[str, int]:
        with self._limiter_lock:
            return dict(self._candle_routes)

    def get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        # Latest candles have a separate, faster official bucket. Keep old
        # pages on history and require a complete confirmed page before reuse.
        # No catch-all fallback: a 429/ban/network failure is not permission
        # to evade that endpoint's persisted backpressure through another URL.
        if self.prefer_recent_candles and path == HISTORY_CANDLES_ENDPOINT:
            try:
                limit, after = int(params.get("limit", 300)), int(params["after"])
                newest = ((after - 1) // CANDLE_INTERVAL_MS) * CANDLE_INTERVAL_MS
                closed = _latest_closed_candle_start_ms()
                floor = closed - (RECENT_CANDLE_ENTRIES - RECENT_RETENTION_MARGIN_ENTRIES) * CANDLE_INTERVAL_MS
                eligible = (params.get("bar") == KLINE_BAR and 1 <= limit <= 300
                            and newest <= closed and newest - (limit - 1) * CANDLE_INTERVAL_MS >= floor)
            except (ValueError, TypeError, KeyError):
                eligible = False
            if eligible:
                payload = self._get(RECENT_CANDLES_ENDPOINT, params)
                chunk = payload.get("data")
                try:
                    complete = isinstance(chunk, list) and len(chunk) == limit and all(
                        isinstance(row, list) and len(row) >= 9 and str(row[8]) == "1"
                        and int(row[0]) == newest - index * CANDLE_INTERVAL_MS
                        for index, row in enumerate(chunk)
                    )
                except (ValueError, TypeError):
                    complete = False
                with self._limiter_lock:
                    key = "recent_pages" if complete else "history_fallback_pages"
                    self._candle_routes[key] += 1
                if complete:
                    return payload
        return self._get(path, params)

    def _get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        last_error: Exception | None = None
        limiter = self._limiter_for_request(path, params)
        for attempt in range(self.max_retries + 1):
            limiter.wait()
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
                    retry_after = response.headers.get("Retry-After")
                    payload = json.load(response)

                if payload.get("code") == "0":
                    return payload

                msg = str(payload.get("msg") or "")
                code = str(payload.get("code") or "")
                retriable_code = {"50011", "50040", "50061"}
                if code in retriable_code:
                    self._defer_retry(limiter, attempt, retry_after=retry_after)
                    if attempt < self.max_retries:
                        continue
                raise RuntimeError(f"OKX API error code={code} msg={msg}")

            except HTTPError as exc:
                last_error = exc
                if exc.code in {429, 500, 502, 503, 504}:
                    self._defer_retry(
                        limiter,
                        attempt,
                        retry_after=(
                            exc.headers.get("Retry-After")
                            if exc.headers is not None
                            else None
                        ),
                    )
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
        raise RuntimeError("OKX request failed without explicit error")

    def get_bytes(self, url: str) -> bytes:
        last_error: Exception | None = None
        limiter = self._limiter_for_request("okx-public-archive")
        for attempt in range(self.max_retries + 1):
            limiter.wait()
            req = Request(
                url,
                headers={
                    "User-Agent": "Mozilla/5.0",
                    "Accept": "application/zip,application/octet-stream,*/*",
                },
            )
            try:
                with archive_urlopen(req, timeout=60) as response:
                    return response.read()
            except HTTPError as exc:
                last_error = exc
                if exc.code in {429, 500, 502, 503, 504}:
                    self._defer_retry(
                        limiter,
                        attempt,
                        retry_after=(
                            exc.headers.get("Retry-After")
                            if exc.headers is not None
                            else None
                        ),
                    )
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
        raise RuntimeError("OKX binary request failed without explicit error")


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
    existing_df: pl.DataFrame, fresh_df: pl.DataFrame, effective_start_ms: int
) -> tuple[pl.DataFrame, bool]:
    existing = _normalize_date_frame(existing_df)
    cutoff = _ms_to_date_string(effective_start_ms)
    kept_existing = (
        existing.filter(pl.col("date") < cutoff)
        if "date" in existing.columns
        else existing
    )
    overlap_existing = (
        existing.filter(pl.col("date") >= cutoff)
        if "date" in existing.columns
        else pl.DataFrame()
    )
    overlap = pl.concat(
        [
            overlap_existing.with_columns(pl.lit(0).alias("__source_priority")),
            fresh_df.with_columns(pl.lit(1).alias("__source_priority")),
        ],
        how="diagonal_relaxed",
    ).sort(["date", "__source_priority"])
    value_columns = [
        column
        for column in overlap.columns
        if column not in {"date", "__source_priority"}
    ]
    merged_overlap = (
        overlap.group_by("date", maintain_order=True)
        .agg(
            [
                pl.col(column).drop_nulls().last().alias(column)
                for column in value_columns
            ]
        )
        .sort("date")
    )
    combined = pl.concat(
        [kept_existing, merged_overlap],
        how="diagonal_relaxed",
    ).sort("date")
    return combined, not _frames_equal(existing, combined)


def _frame_matches_1m_interval(frame: pl.DataFrame) -> bool:
    if frame.is_empty() or "date" not in frame.columns:
        return True

    parsed = (
        _normalize_date_frame(frame)
        .select(pl.col("date").str.to_datetime(strict=False).alias("date"))
        .drop_nulls("date")
    )
    if parsed.height < 3:
        return True

    deltas = (
        parsed.sort("date")
        .select(pl.col("date").diff().dt.total_seconds().alias("delta"))
        .drop_nulls("delta")
        .filter(pl.col("delta") > 0)
    )
    if deltas.is_empty():
        return True

    median_delta = float(deltas.select(pl.col("delta").median()).item())
    large_gap_share = float(
        deltas.select(pl.col("delta").ge(12 * 60 * 60).mean()).item()
    )
    if large_gap_share > 0.05:
        return False
    midnight_share = float(
        parsed.select(
            (
                pl.col("date").dt.hour().eq(0)
                & pl.col("date").dt.minute().eq(0)
                & pl.col("date").dt.second().eq(0)
            )
            .mean()
            .alias("midnight_share")
        ).item()
    )
    if midnight_share > 0.95 and median_delta >= 12 * 60 * 60:
        return False
    return median_delta <= (CANDLE_INTERVAL_MS / 1000) * 4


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


def _load_existing_candle_info(path: Path, *, open_file=None) -> ExistingCandleInfo:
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


def _load_logical_existing_candle_info(path: Path, *, base_coverage=None) -> ExistingCandleInfo:
    base = (base_coverage.read() if base_coverage is not None
            else _load_existing_candle_info(path))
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

    newer_count, first_new = tail_newer_summary(
        _read_date_column(tail_path), base_latest_ms=base.latest_ms,
        normalize=_normalize_date_frame,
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
    return ExistingCandleInfo(
        rows=base.rows + newer_count,
        latest_ms=max(latest_values) if latest_values else None,
        interval_ok=bool(base.interval_ok and tail.interval_ok and contiguous),
        earliest_ms=min(earliest_values) if earliest_values else None,
    )


def _fetch_swap_symbols(
    client: OkxClient, limit: int | None = None
) -> list[SymbolRecord]:
    payload = client.get(INSTRUMENTS_ENDPOINT, {"instType": "SWAP"})
    records: list[SymbolRecord] = []

    for item in payload.get("data", []):
        if item.get("state") != "live":
            continue
        inst_id = item.get("instId")
        if not inst_id:
            continue
        code = inst_id.replace("-", "")
        records.append(
            SymbolRecord(
                code=code,
                name=inst_id,
                market="okx_swap",
                okx_symbol=inst_id,
                base_ccy=item.get("baseCcy"),
                quote_ccy=item.get("quoteCcy"),
                settle_ccy=item.get("settleCcy"),
                ct_type=item.get("ctType"),
                inst_family=item.get("instFamily"),
                uly=item.get("uly"),
                state=item.get("state"),
                list_time=_ms_to_date_string(int(item["listTime"]))
                if item.get("listTime")
                else None,
            )
        )

    records.sort(key=lambda x: x.okx_symbol)
    if limit is not None:
        return records[:limit]
    return records


def _normalize_candles(raw_rows: list[list[str]]) -> pl.DataFrame:
    schema = {
        "ts": pl.Int64, "open": pl.Float64, "max": pl.Float64, "min": pl.Float64,
        "close": pl.Float64, "okx_volume_contract": pl.Float64,
        "okx_volume_base": pl.Float64, "okx_volume_quote": pl.Float64, "okx_confirm": pl.Int64,
    }
    frame = numeric_candle_page(raw_rows, schema, timestamp="ts", skip_short_rows=False)
    if frame is None or frame.select(pl.any_horizontal([
        ~pl.col(name).is_finite() | (pl.col(name) < 0)
        for name in ("okx_volume_contract", "okx_volume_base", "okx_volume_quote")
    ]).any()).item():
        return _normalize_candles_reference(raw_rows)
    return (frame.with_columns(pl.col("close").alias("adjclose"),
                               pl.col("okx_volume_quote").alias("Trading_Volume"))
            .sort("ts").unique(subset=["date"], keep="last").sort("ts")
            .select([*OUTPUT_COLUMNS, "okx_volume_contract", "okx_volume_base",
                     "okx_volume_quote", "okx_confirm"]))


def _normalize_candles_reference(raw_rows: list[list[str]]) -> pl.DataFrame:
    """Preserve documented rejection, units and Python conversion semantics."""
    rows: list[dict[str, Any]] = []
    for row in raw_rows:
        if len(row) < 9:
            raise ValueError("OKX candle lacks documented volume/confirmation fields")
        # Preserve the existing quote-volume training ABI. Contracts, base
        # currency and quote currency are different dimensions; a missing quote
        # value must never fall back to a contract count (nor to a guessed zero).
        volumes = []
        for field, raw in zip(("vol", "volCcy", "volCcyQuote"), row[5:8]):
            try:
                value = float(raw)
            except (ValueError, TypeError) as exc:
                raise ValueError(f"OKX candle has missing/invalid {field}") from exc
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"OKX candle has nonfinite/negative {field}")
            volumes.append(value)
        ts = int(row[0])
        rows.append(
            {
                "ts": ts,
                "date": _ms_to_date_string(ts),
                "open": float(row[1]),
                "max": float(row[2]),
                "min": float(row[3]),
                "close": float(row[4]),
                "adjclose": float(row[4]),
                "Trading_Volume": volumes[2],
                "okx_volume_contract": volumes[0],
                "okx_volume_base": volumes[1],
                "okx_volume_quote": volumes[2],
                "okx_confirm": int(row[8]) if row[8] else 0,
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
    client: OkxClient,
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
    base_coverage = (CandleBaseCoverage(output_path, _load_existing_candle_info, proofs=base_proofs)
                     if tail_only and base_proofs is not None else None)
    existing_info: ExistingCandleInfo | None = None
    effective_start_ms = start_ms
    closed_end_ms = min(end_ms, _latest_closed_candle_start_ms())
    if record.list_time:
        effective_start_ms = max(
            effective_start_ms,
            int(
                datetime.strptime(record.list_time, "%Y-%m-%d %H:%M:%S")
                .replace(tzinfo=timezone.utc)
                .timestamp()
                * 1000
            ),
        )

    requested_start_ms = effective_start_ms
    if path_exists(output_path) and not refresh:
        existing_info = _load_logical_existing_candle_info(output_path, base_coverage=base_coverage)
        if existing_info.error is not None or not existing_info.interval_ok:
            if tail_only:
                return DownloadResult(
                    asset_class="crypto_okx_perp",
                    code=record.code,
                    okx_symbol=record.okx_symbol,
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
                f"[okx] {record.okx_symbol}: existing parquet does not look like "
                f"{KLINE_BAR}; rebuilding from start_date"
            )
            existing_info = None

        if existing_info is not None and existing_info.rows > 0:
            effective_start_ms, _ = resolve_incremental_reconcile_start_ms(
                expected_first_ms=effective_start_ms,
                earliest_existing_ms=existing_info.earliest_ms,
                latest_existing_ms=existing_info.latest_ms,
                overlap_ms=CANDLE_INTERVAL_MS,
                repair_missing_head=not tail_only,
            )
            if tail_only and effective_start_ms > closed_end_ms:
                return DownloadResult(
                    asset_class="crypto_okx_perp",
                    code=record.code,
                    okx_symbol=record.okx_symbol,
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

    request_windows = [(effective_start_ms, closed_end_ms)]
    existing_frame: pl.DataFrame | None = None
    if not tail_only and existing_info is not None and existing_info.rows > 0:
        # The merge needs this logical frame anyway. Inspect actual dates,
        # rather than trusting footer counts or ignoring internal minute gaps.
        existing_frame = read_logical_parquet(output_path)
        if existing_info.earliest_ms is not None:
            requested_start_ms = max(start_ms, min(requested_start_ms, existing_info.earliest_ms))
        planned = plan_candle_reconcile_windows(
            existing_frame, earliest_ms=existing_info.earliest_ms,
            latest_ms=existing_info.latest_ms, start_ms=requested_start_ms,
            end_ms=closed_end_ms, interval_ms=CANDLE_INTERVAL_MS,
        )
        if planned is None:
            # No proof for omitting middle requests is not permission to drop
            # old observations or historical feature columns. Keep the legacy
            # merge contract after a full network reconciliation.
            request_windows = [(requested_start_ms, closed_end_ms)]
        else:
            request_windows = planned
            if not request_windows:
                return DownloadResult(
                    asset_class="crypto_okx_perp", code=record.code,
                    okx_symbol=record.okx_symbol, market=record.market,
                    status="skipped_up_to_date", rows=existing_info.rows,
                    output_path=str(output_path),
                )

    if request_windows:
        # Gap/head responses may precede the revision tail. Their old boundary
        # rows must enter the merge's overlap, not remain in a separate prefix.
        effective_start_ms = min(start for start, _ in request_windows)
    candles = CandleFrameBuffer(_normalize_candles)
    received_rows = False
    for window_start, window_end in request_windows:
        if window_start > window_end:
            continue
        # OKX 'after' returns older records. +1 includes the exact boundary
        # without walking down from today's latest page for historical heads.
        cursor_after = window_end + 1
        while True:
            payload = client.get(
                HISTORY_CANDLES_ENDPOINT,
                {
                    "instId": record.okx_symbol,
                    "bar": KLINE_BAR,
                    "limit": OKX_HISTORY_LIMIT,
                    "after": str(cursor_after),
                },
            )
            if page_progress_callback is not None:
                page_progress_callback(record.code)
            chunk = payload.get("data", [])
            if not chunk:
                break
            oldest_ms = min(int(row[0]) for row in chunk)
            if oldest_ms >= cursor_after:
                raise RuntimeError(
                    f"OKX pagination made no progress for {record.okx_symbol}"
                )
            received_rows = True
            candles.extend(
                row for row in chunk
                if window_start <= int(row[0]) <= window_end
                and (len(row) < 9 or str(row[8]) == "1")
            )
            if oldest_ms <= window_start:
                break
            cursor_after = oldest_ms

    if not received_rows:
        return DownloadResult(
            asset_class="crypto_okx_perp",
            code=record.code,
            okx_symbol=record.okx_symbol,
            market=record.market,
            status="failed",
            rows=0,
            output_path=None,
            message="No candles returned by OKX.",
        )

    df = candles.finish()
    if df.is_empty():
        if existing_info is not None and existing_info.rows > 0:
            return DownloadResult(
                asset_class="crypto_okx_perp",
                code=record.code,
                okx_symbol=record.okx_symbol,
                market=record.market,
                status="skipped_up_to_date",
                rows=existing_info.rows,
                output_path=str(output_path),
            )
        return DownloadResult(
            asset_class="crypto_okx_perp",
            code=record.code,
            okx_symbol=record.okx_symbol,
            market=record.market,
            status="failed",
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
                    asset_class="crypto_okx_perp",
                    code=record.code,
                    okx_symbol=record.okx_symbol,
                    market=record.market,
                    status="skipped_up_to_date",
                    rows=existing_info.rows,
                    output_path=str(output_path),
                )
            if source_is_file(tail_path):
                df, changed = _merge_existing_with_fresh(
                    _read_parquet(tail_path), df, effective_start_ms
                )
            else:
                changed = True
            if not changed:
                return DownloadResult(
                    asset_class="crypto_okx_perp",
                    code=record.code,
                    okx_symbol=record.okx_symbol,
                    market=record.market,
                    status="skipped_up_to_date",
                    rows=existing_info.rows,
                    output_path=str(output_path),
                )
            _write_parquet(df, tail_path)
            logical = _load_logical_existing_candle_info(output_path, base_coverage=base_coverage)
            return DownloadResult(
                asset_class="crypto_okx_perp",
                code=record.code,
                okx_symbol=record.okx_symbol,
                market=record.market,
                status="updated",
                rows=logical.rows,
                output_path=str(output_path),
            )
        combined, changed = _merge_existing_with_fresh(
            existing_frame if existing_frame is not None else read_logical_parquet(output_path),
            df, effective_start_ms,
        )
        if not changed:
            if not source_is_file(hot_tail_path(output_path)):
                return DownloadResult(
                    asset_class="crypto_okx_perp",
                    code=record.code,
                    okx_symbol=record.okx_symbol,
                    market=record.market,
                    status="skipped_up_to_date",
                    rows=existing_info.rows,
                    output_path=str(output_path),
                )
        df = combined

    output_dir.mkdir(parents=True, exist_ok=True)
    _write_parquet(df, output_path)
    remove_hot_tail(output_path)

    return DownloadResult(
        asset_class="crypto_okx_perp",
        code=record.code,
        okx_symbol=record.okx_symbol,
        market=record.market,
        status="updated",
        rows=df.height,
        output_path=str(output_path),
    )


def main() -> None:
    started_at = datetime.now(timezone.utc)
    args = parse_args()
    if args.tail_only and (args.refresh or args.mode == "full"):
        raise ValueError("--tail-only cannot be combined with --refresh or --mode full")
    output_dir = Path(args.output_dir)
    from stockagent.data_sync.workspace_source_handoff import guard_path
    guard_path(output_dir)
    with exclusive_dataset_lock(
        output_dir / ".download.lock", provider="okx",
        timeout_seconds=args.lock_timeout_seconds,
    ) as acquisition:
        guard_path(output_dir)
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

    start_date = args.start_date.strip()
    end_date = resolve_end_date(args.end_date)
    start_ms = _date_to_ms(start_date, end_of_day=False)
    end_ms = _date_to_ms(end_date, end_of_day=True)

    client = OkxClient(
        request_interval=args.request_interval,
        max_retries=args.max_retries,
        retry_base=args.retry_base,
    )

    requested_symbols = getattr(args, "symbols", None)
    symbols = _fetch_swap_symbols(client, limit=None if requested_symbols else args.limit)
    report_root = output_dir
    if requested_symbols:
        wanted = set(requested_symbols)
        symbols = [row for row in symbols if row.code in wanted or row.okx_symbol in wanted]
        if wanted - {value for row in symbols for value in (row.code, row.okx_symbol)}:
            raise ValueError('requested OKX symbols unavailable in live source catalog')
        report_root = output_dir / 'quality_repair_runs' / started_at.strftime('%Y%m%dT%H%M%S%fZ')
        report_root.mkdir(parents=True, exist_ok=False)
    if not symbols:
        raise RuntimeError("No live OKX SWAP symbols found.")
    symbols = prioritize_records(symbols, output_dir, tail_only=args.tail_only)

    symbols_path = report_root / "symbols.csv"
    atomic_write_text(
        symbols_path,
        pl.DataFrame([asdict(s) for s in symbols]).write_csv(),
    )
    pipeline_progress = PersistentProgress(
        report_root / "progress.json",
        label="OKX 永續合約 1 分鐘 K線與歷史特徵",
        total=len(symbols)
        + len(symbols)
        * (0 if args.skip_historical_features else len(FEATURE_STAGE_IDS)),
        unit="symbol-or-feature-stage",
        basis=(
            "completed symbols and feature stages divided by full elapsed time; "
            "request pages are separate telemetry because endpoint depth varies"
        ),
        started_at=started_at,
    )

    def _worker(record: SymbolRecord) -> DownloadResult:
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
        return result

    def _on_error(record: SymbolRecord, exc: Exception) -> DownloadResult:
        result = DownloadResult(
            asset_class="crypto_okx_perp",
            code=record.code,
            okx_symbol=record.okx_symbol,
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
        desc="download:okx",
        unit="symbol",
        on_error=_on_error,
        on_deferred=lambda: pipeline_progress.finish(state="source_deferred"),
        minute_capacity_report=report_root,
        resume_full_minute_pass=args.tail_only and not requested_symbols and args.limit is None,
    )
    if base_proofs is not None:
        base_proofs.finish()

    feature_catalog_path = report_root / "okx_historical_feature_catalog.json"
    atomic_write_text(
        feature_catalog_path,
        json.dumps(feature_catalog_payload(), ensure_ascii=False, indent=2) + "\n",
    )

    historical_feature_results = []
    if not args.skip_historical_features:
        # A tail-only cycle may update only a subset of instruments.  Never
        # rewrite an unchanged multi-year base just to poll short-retention
        # features; enrich the newly written hot tail instead.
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
            include_funding_archive=not args.skip_funding_archive,
            tail_only=args.tail_only,
            stage_progress_callback=lambda _code, stage, status: (
                pipeline_progress.update(stage, status)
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
                "okx_symbol": pl.String,
                "status": pl.String,
                "rows": pl.Int64,
                "output_path": pl.String,
                "changed": pl.Boolean,
                "stage_status_json": pl.String,
                "coverage_json": pl.String,
                "errors_json": pl.String,
                "stage_elapsed_seconds_json": pl.String,
                "total_elapsed_seconds": pl.Float64,
                "index_acquisition_json": pl.String,
            }
        )
    )
    if not args.skip_historical_features or not source_is_file(historical_feature_report_path):
        atomic_write_text(
            historical_feature_report_path,
            feature_report.write_csv(),
        )

    report_path = report_root / "download_report.csv"
    summary_path = report_root / "download_summary.json"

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
    result_df = (
        pl.DataFrame(result_rows, infer_schema_length=None).sort(
            ["status", "okx_symbol"]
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
    historical_status_counts: dict[str, int] = {}
    for result in historical_feature_results:
        historical_status_counts[result.status] = (
            historical_status_counts.get(result.status, 0) + 1
        )

    ended_at = datetime.now(timezone.utc)
    summary = {
        "asset_class": "crypto_okx_perp",
        "interval": KLINE_BAR,
        "volume_units": VOLUME_UNIT_CONTRACT,
        "candle_routing_contract": CANDLE_ROUTING_CONTRACT,
        "candle_route_activity": client.candle_route_activity(),
        "requested_symbol_filter": requested_symbols,
        "provider_scope_is_complete": not requested_symbols and args.limit is None,
        "symbol_count": len(symbols),
        "row_count": row_count,
        "status_counts": status_counts,
        "historical_features_enabled": not args.skip_historical_features,
        "historical_feature_report_is_current_run": not args.skip_historical_features,
        "tail_only": args.tail_only,
        "funding_archive_enabled": (
            not args.skip_historical_features and not args.skip_funding_archive
        ),
        "historical_feature_status_counts": historical_status_counts,
        "historical_feature_stage_latency": stage_latency_summary(historical_feature_results),
        "historical_feature_acquisition": feature_acquisition_payload(),
        "request_limiter_activity": client.limiter_activity(),
        "historical_feature_report": str(historical_feature_report_path),
        "historical_feature_catalog": str(feature_catalog_path),
        "start_date": start_date,
        "end_date": end_date,
        "started_at_utc": started_at.isoformat(),
        "ended_at_utc": ended_at.isoformat(),
        "elapsed_seconds": (ended_at - started_at).total_seconds(),
        "lock_wait_seconds": round(lock_wait_seconds, 6),
        "work_started_at_utc": work_started_at.isoformat(),
        "work_elapsed_seconds": round(time.monotonic() - work_started, 6),
    }
    summary_text = json.dumps(summary, ensure_ascii=False, indent=2) + "\n"
    atomic_write_text(
        feature_run_summary_path(
            report_root, features_enabled=not args.skip_historical_features
        ),
        summary_text,
    )
    atomic_write_text(summary_path, summary_text)
    if args.archive_report_dir:
        archive_run_reports(
            args.archive_report_dir,
            (
                symbols_path,
                report_path,
                summary_path,
                historical_feature_report_path,
                feature_catalog_path,
            ),
        )
    source_incomplete = sum(
        result.status in {"failed", "repair_required"} for result in results
    )
    feature_incomplete = sum(
        result.status in {"failed", "partial"} for result in historical_feature_results
    )
    capacity = feature_capacity_deferral(historical_feature_results)
    pipeline_progress.finish(
        failed=bool(source_incomplete or feature_incomplete),
        state='capacity_deferred' if capacity and not (source_incomplete or feature_incomplete) else None,
        require_exact=True,
    )

    print(f"[okx] symbols.csv -> {symbols_path}")
    print(f"[okx] download_report.csv -> {report_path}")
    print(f"[okx] download_summary.json -> {summary_path}")
    print(f"[okx] historical_feature_report.csv -> {historical_feature_report_path}")
    print(f"[okx] okx_historical_feature_catalog.json -> {feature_catalog_path}")
    print(f"[okx] report: {json.dumps(summary, ensure_ascii=False)}")
    if source_incomplete or feature_incomplete or pipeline_progress.current != pipeline_progress.total:
        raise RuntimeError(
            "OKX download incomplete: "
            f"{source_incomplete} source symbols, {feature_incomplete} historical features, "
            f"progress {pipeline_progress.current}/{pipeline_progress.total}"
        )
    if capacity:
        raise capacity
    print("[okx] complete")


if __name__ == "__main__":
    from downloader.common import run_source_cli
    raise SystemExit(run_source_cli(main))
