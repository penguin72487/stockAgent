from __future__ import annotations

import argparse
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import time
from typing import Callable

import numpy as np
import polars as pl
try:
    from downloader.source_parquet_io import read_parquet as read_source_parquet
except ModuleNotFoundError:  # direct downloader CLI
    from source_parquet_io import read_parquet as read_source_parquet
from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data.tw_public_incremental import table_content_sha256
from stockagent.data.working_parquet import MINUTE_TAIL_LAYOUT, path_exists, resolve_working_source, source_is_file, source_stat
import pyarrow as pa
from stockagent.data import parquet_io as pq

from common import PersistentProgress, atomic_write_text
from artifact_io import atomic_write_parquet, sha256_file
from feature_stage_timing import stage_latency_summary
from ohlcv_hot_tail import CandleBaseProofs, hot_tail_path, logical_mtime_ns, logical_parts, read_logical_parquet
from download_bybit_funding_history import _historical_instrument_records


LEGACY_CONTRACT_VERSION = 6
MIDNIGHT_EXECUTION_CONTRACT_VERSION = 7
FUNDING_CONTRACT_VERSION = 3
DECISION_CUTOFF_MINUTES_UTC = 0
DEFAULT_EXECUTION_MINUTES_UTC = 5
EXPECTED_MINUTE_ROWS = 1440
MODEL_LOOKBACK_DAYS = 32
MODEL_RAW_SESSION_WINDOW_DAYS = MODEL_LOOKBACK_DAYS + 1
CANONICAL_MINUTE_DATE_PATTERN = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"


@dataclass(slots=True)
class MaterializeResult:
    symbol: str
    status: str
    rows: int
    executable_return_rows: int
    incomplete_feature_sessions_retained: int
    execution_sessions_excluded: int
    funding_events: int
    output_path: str | None
    output_sha256: str | None
    message: str | None = None
    build_mode: str = "unknown"
    stage_elapsed_seconds_json: str = "{}"


def _run_symbol_jobs(
    records: list[dict[str, object]],
    work: Callable[[dict[str, object]], MaterializeResult],
    *,
    workers: int,
    progress: PersistentProgress,
) -> list[MaterializeResult]:
    """Retry only a source-version race, once, after the first wave drains.

    A raw-minute writer can atomically replace a source while one symbol is
    being read.  Re-running that symbol with a fresh identity is safe; treating
    an incomplete or changed read as success is not.  Draining the first wave
    before retry gives the writer time to finish without delaying healthy
    symbols or counting a failed attempt as completed progress.
    """

    completed: list[MaterializeResult] = []
    pending = records
    for attempt in range(2):
        retry: list[dict[str, object]] = []
        with ThreadPoolExecutor(max_workers=max(1, int(workers))) as executor:
            futures = {executor.submit(work, record): record for record in pending}
            for future in as_completed(futures):
                record = futures[future]
                symbol = str(record["code"])
                try:
                    result = future.result()
                except Exception as exc:
                    if (
                        attempt == 0
                        and type(exc) is RuntimeError
                        and str(exc)
                        == "Bybit source changed during daily materialization"
                    ):
                        retry.append(record)
                        continue
                    result = MaterializeResult(
                        symbol, "failed", 0, 0, 0, 0, 0, None, None,
                        f"{type(exc).__name__}: {exc}",
                    )
                completed.append(result)
                progress.update("materialize", result.status)
        if not retry:
            break
        progress.heartbeat("retry_source_changed")
        pending = retry
    return sorted(completed, key=lambda item: item.symbol)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Materialize midnight-cutoff Bybit perpetual daily features and "
            "00:00 or legacy 00:05 UTC executions with "
            "official funding cash flows embedded in a total-return adjclose."
        )
    )
    parser.add_argument("--input-dir", default="data_bybit/1m")
    parser.add_argument("--funding-dir", default="data_bybit/funding")
    parser.add_argument("--output-dir", default="data_bybit/perpetual_daily")
    parser.add_argument(
        "--workers", type=int, default=max(1, min(12, os.cpu_count() or 1))
    )
    parser.add_argument("--symbols", nargs="*", default=None)
    parser.add_argument(
        "--historical-instruments", type=Path,
        help="Explicit retained instrument CSV for requested historical symbols; funding coverage is still required.",
    )
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--refresh", action="store_true")
    parser.add_argument(
        "--execution-minute-utc",
        type=int,
        choices=(0, 5),
        default=DEFAULT_EXECUTION_MINUTES_UTC,
        help=(
            "minute after 00:00 UTC used for the executor-only Kline open; "
            "0 is the zero-latency research contract and 5 preserves v6"
        ),
    )
    args = parser.parse_args()
    if args.historical_instruments is not None and not any(
        str(value).strip() for value in (args.symbols or [])
    ):
        parser.error("--historical-instruments requires explicit nonempty --symbols")
    return args


def _contract_version(execution_minutes_utc: int) -> int:
    if execution_minutes_utc == 0:
        return MIDNIGHT_EXECUTION_CONTRACT_VERSION
    if execution_minutes_utc == 5:
        return LEGACY_CONTRACT_VERSION
    raise ValueError("execution_minutes_utc must be 0 or 5")


def _clock_hhmm(execution_minutes_utc: int) -> str:
    _contract_version(execution_minutes_utc)
    return f"00:{execution_minutes_utc:02d}"


def _sha256(path: Path) -> str:
    from stockagent.data.partitioned_parquet import resolve_source
    return sha256_file(resolve_source(path))


def _write_parquet_atomic(
    frame: pl.DataFrame,
    path: Path,
    *,
    before_replace: Callable[[], None] | None = None,
) -> None:
    from stockagent.data.working_parquet import store_table
    store_table(path, frame, source_identity={'contract':'bybit_daily_materialization_v1'},
                before_commit=before_replace)


def _parse_utc(column: str, schema: pl.Schema) -> pl.Expr:
    return (
        pl.col(column).str.to_datetime(strict=False, time_zone="UTC")
        if schema[column] == pl.String
        else pl.col(column).cast(pl.Datetime("us", "UTC"), strict=False)
    )


def _receipt_utc(value: object) -> datetime:
    resolved = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if resolved.tzinfo is None:
        resolved = resolved.replace(tzinfo=timezone.utc)
    return resolved.astimezone(timezone.utc)


def _standard_instruments(path: Path) -> pl.DataFrame:
    if not source_is_file(path):
        raise FileNotFoundError(
            f"missing current Bybit instrument snapshot: {path}; run funding downloader first"
        )
    frame = pl.read_csv(path, infer_schema_length=10_000)
    required = {
        "code",
        "category",
        "quote_coin",
        "settle_coin",
        "contract_type",
        "status",
        "symbol_type",
        "is_pre_listing",
        "funding_interval_minutes",
    }
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"instrument snapshot missing columns: {sorted(missing)}")
    return frame.filter(
        (pl.col("category") == "linear")
        & (pl.col("quote_coin") == "USDT")
        & (pl.col("settle_coin") == "USDT")
        & pl.col("contract_type").cast(pl.String).str.contains("LinearPerpetual")
        & (pl.col("status") == "Trading")
        & pl.col("symbol_type").fill_null("").cast(pl.String).str.strip_chars().eq("")
        & ~pl.col("is_pre_listing").cast(pl.Boolean, strict=False).fill_null(False)
    ).sort("code")


def _select_materialize_instruments(
    current_path: Path, requested: set[str], historical_path: Path | None
) -> pl.DataFrame:
    if historical_path is not None and not requested:
        raise ValueError("historical instruments require explicit nonempty symbols")
    if historical_path is not None and not source_is_file(historical_path):
        raise FileNotFoundError(f"missing historical instrument CSV: {historical_path}")
    instruments = _standard_instruments(current_path)
    if not requested:
        return instruments
    instruments = instruments.filter(pl.col("code").str.to_uppercase().is_in(requested))
    missing = requested - set(instruments["code"].str.to_uppercase().to_list())
    if historical_path is not None and missing:
        current = pl.read_csv(current_path, infer_schema_length=10_000)
        conflicts = current.filter(pl.col("code").str.to_uppercase().is_in(missing))
        for row in conflicts.to_dicts():
            if (
                row["category"] != "linear" or row["quote_coin"] != "USDT"
                or row["settle_coin"] != "USDT"
                or "LinearPerpetual" not in str(row["contract_type"] or "")
                or str(row["symbol_type"] or "").strip() or bool(row["is_pre_listing"])
            ):
                raise ValueError(f"current instrument identity conflicts with historical request: {row['code']}")
        historical = pl.DataFrame([asdict(record) for record in _historical_instrument_records(historical_path, missing)])
        instruments = pl.concat([instruments, historical], how="diagonal_relaxed").sort("code")
        missing = requested - set(instruments["code"].str.to_uppercase().to_list())
    if missing:
        raise ValueError(f"symbols outside standard linear-USDT universe: {sorted(missing)}")
    return instruments


def _read_daily_source(
    source_path: Path,
    *,
    read_from_utc: datetime | None,
    base_proofs: CandleBaseProofs | None,
) -> pl.DataFrame:
    with ExitStack() as stack:
        snapshots = None
        if base_proofs is not None:
            generation = resolve_working_source(source_path)
            if generation != source_path:
                parts = logical_parts(source_path)
                if not parts or parts[0] != generation:
                    raise ValueError("Bybit candle base changed during source selection")
                base_proofs.pin_reference(source_path, generation)
                snapshots = tuple(stack.enter_context(ParquetSource(part, _member_witness=
                                  base_proofs if index == 0 else None)) for index, part in enumerate(parts))
        schema = snapshots[0].schema if snapshots else pq.read_schema(source_path)
        columns = ["date", "open", "max", "min", "close", "Trading_Volume"]
        missing = set(columns) - set(schema.names)
        if missing:
            raise ValueError(f"one-minute source missing columns: {sorted(missing)}")
        if "bybit_turnover" in schema.names:
            columns.append("bybit_turnover")
        filters = None
        if read_from_utc is not None:
            if read_from_utc.tzinfo is None or read_from_utc.utcoffset() != timedelta(0):
                raise ValueError("read_from_utc must be timezone-aware UTC")
            date_type = schema.field("date").type
            if not (pa.types.is_string(date_type) or pa.types.is_large_string(date_type)):
                raise ValueError("bounded Bybit read requires canonical string timestamps")
            filters = [("date", ">=", read_from_utc.strftime("%Y-%m-%d %H:%M:%S"))]
        return read_logical_parquet(source_path, columns=columns, filters=filters, pinned_parts=snapshots)


def _policy_tradable() -> pl.Expr:
    return (
        (pl.col("minute_grid_complete").cast(pl.Int16).rolling_sum(
            window_size=MODEL_RAW_SESSION_WINDOW_DAYS,
            min_samples=MODEL_RAW_SESSION_WINDOW_DAYS,
        ) == MODEL_RAW_SESSION_WINDOW_DAYS)
        & (pl.col("__decision_cutoff_utc") - pl.col("__decision_cutoff_utc").shift(MODEL_LOOKBACK_DAYS)
           == pl.duration(days=MODEL_LOOKBACK_DAYS))
    ).fill_null(False)


def _daily_bars(
    source_path: Path,
    *,
    execution_minutes_utc: int = DEFAULT_EXECUTION_MINUTES_UTC,
    read_from_utc: datetime | None = None,
    audit: dict[str, object] | None = None,
    base_proofs: CandleBaseProofs | None = None,
) -> tuple[pl.DataFrame, int, int]:
    _contract_version(execution_minutes_utc)
    raw = _read_daily_source(source_path, read_from_utc=read_from_utc, base_proofs=base_proofs)
    if audit is not None:
        audit["canonical_string_dates"] = bool(
            raw.schema.get("date") == pl.String
            and raw.select(
                pl.col("date")
                .str.contains(CANONICAL_MINUTE_DATE_PATTERN)
                .fill_null(False)
                .all()
            ).item()
        )
    timestamp = _parse_utc("date", raw.schema)
    normalized = (
        raw.with_columns(timestamp.alias("__ts"))
        .drop_nulls(["__ts", "open", "max", "min", "close"])
        .sort("__ts")
    )
    if normalized.select(pl.col("__ts").is_duplicated().any()).item():
        raise ValueError("duplicate one-minute timestamps")
    if normalized.select(
        (
            (pl.col("__ts").dt.second() != 0) | (pl.col("__ts").dt.microsecond() != 0)
        ).any()
    ).item():
        raise ValueError("one-minute timestamps are off grid")
    normalized = normalized.with_columns(
        (
            (
                pl.col("__ts") - pl.duration(minutes=DECISION_CUTOFF_MINUTES_UTC)
            ).dt.date()
            + pl.duration(days=1)
        ).alias("__session_end_date")
    )
    aggregations = [
        pl.col("open").first().cast(pl.Float64).alias("open"),
        pl.col("max").max().cast(pl.Float64).alias("max"),
        pl.col("min").min().cast(pl.Float64).alias("min"),
        pl.col("close").last().cast(pl.Float64).alias("close"),
        pl.col("Trading_Volume").sum().cast(pl.Float64).alias("Trading_Volume"),
        pl.len().cast(pl.Int32).alias("source_minute_rows"),
        pl.col("__ts").n_unique().cast(pl.Int32).alias("unique_minute_rows"),
        pl.col("__ts").first().alias("first_minute_utc"),
        pl.col("__ts").last().alias("last_minute_utc"),
    ]
    if "bybit_turnover" in normalized.columns:
        aggregations.append(
            pl.col("bybit_turnover").sum().cast(pl.Float64).alias("bybit_turnover")
        )
    grouped = (
        normalized.group_by("__session_end_date", maintain_order=True)
        .agg(aggregations)
        .with_columns(
            pl.col("__session_end_date")
            .cast(pl.Datetime("us"))
            .dt.replace_time_zone("UTC")
            .alias("__decision_cutoff_utc")
        )
        .with_columns(
            (
                pl.col("__decision_cutoff_utc")
                + pl.duration(minutes=execution_minutes_utc)
            ).alias("__boundary_utc")
        )
        .join(
            normalized.select(
                pl.col("__ts").alias("__execution_time_utc"),
                pl.col("open").cast(pl.Float64).alias("execution_price"),
            ),
            left_on="__boundary_utc",
            right_on="__execution_time_utc",
            how="left",
        )
        .with_columns(
            (
                (pl.col("source_minute_rows") == EXPECTED_MINUTE_ROWS)
                & (pl.col("unique_minute_rows") == EXPECTED_MINUTE_ROWS)
                & pl.col("execution_price").is_finite()
                & (pl.col("execution_price") > 0.0)
                & (
                    pl.col("first_minute_utc")
                    == pl.col("__decision_cutoff_utc") - pl.duration(days=1)
                )
                & (
                    pl.col("last_minute_utc")
                    == pl.col("__decision_cutoff_utc") - pl.duration(minutes=1)
                )
            ).alias("minute_grid_complete")
        )
    )
    if "bybit_turnover" in grouped.columns:
        grouped = grouped.with_columns(
            pl.when(pl.col("execution_price") > 0.0)
            .then(pl.col("bybit_turnover") / pl.col("execution_price"))
            .otherwise(None)
            .alias("execution_volume_equivalent")
        )
    grouped = (
        grouped.sort("__decision_cutoff_utc")
        .with_columns(
            (pl.col("execution_price").is_finite() & (pl.col("execution_price") > 0.0))
            .fill_null(False)
            .alias("execution_available")
        )
        .with_columns(_policy_tradable().alias("policy_tradable"))
    )
    incomplete_retained = int(
        grouped.select(
            ((~pl.col("minute_grid_complete")) & pl.col("execution_available")).sum()
        ).item()
    )
    execution_excluded = int(
        grouped.select((~pl.col("execution_available")).sum()).item()
    )
    if audit is not None:
        audit["execution_excluded_dates"] = (
            grouped.filter(~pl.col("execution_available"))
            .get_column("__session_end_date")
            .cast(pl.String)
            .to_list()
        )
    # A missing feature minute must never erase a real execution mark. Retain
    # every execution-valued row for recurrent valuation and funding accounting;
    # policy_tradable remains false until a complete causal 32-day feature
    # window (plus the predecessor required by delta features) is available.
    executable_marks = grouped.filter(pl.col("execution_available")).sort(
        "__boundary_utc"
    )
    return executable_marks, incomplete_retained, execution_excluded


def _file_identity(path: Path) -> dict[str, int] | None:
    if not path_exists(path):
        return None
    if path.is_symlink() or not source_is_file(path):
        raise ValueError(f"materialization source is not a regular file: {path}")
    from stockagent.data.partitioned_parquet import resolve_source
    actual = resolve_source(path)
    info = actual.stat(follow_symlinks=False)
    return {
        "device": info.st_dev,
        "inode": info.st_ino,
        "size": info.st_size,
        "mtime_ns": info.st_mtime_ns,
        "ctime_ns": info.st_ctime_ns,
    }


def _tail_start_date(path: Path) -> str | None:
    if not source_is_file(path):
        return None
    parquet = pq.ParquetFile(path)
    try:
        index = parquet.schema.names.index("date")
    except ValueError as exc:
        raise ValueError("hot tail has no date column") from exc
    date_values = pl.from_arrow(parquet.read(columns=["date"]))
    if date_values.schema.get("date") != pl.String or not date_values.select(
        pl.col("date")
        .str.contains(CANONICAL_MINUTE_DATE_PATTERN)
        .fill_null(False)
        .all()
    ).item():
        raise ValueError("hot tail has noncanonical minute timestamps")
    starts: list[date] = []
    for group_index in range(parquet.metadata.num_row_groups):
        stats = parquet.metadata.row_group(group_index).column(index).statistics
        if stats is None or not stats.has_min_max:
            raise ValueError("hot tail has no complete date statistics")
        starts.append(date.fromisoformat(str(stats.min)[:10]))
    if not starts:
        raise ValueError("hot tail has no row groups")
    return min(starts).isoformat()


def _closed_tail_digest(path: Path, boundary: datetime) -> str | None:
    """Prove the already executable portion of the ordinary minute hot tail."""
    if not source_is_file(path):
        return None
    with ParquetSource(path) as source:
        # Other physical layouts still use the full, source-bound build.
        layout = (source.manifest or {}).get("source_identity", {}).get("working_layout")
        if layout not in ("minute_hot_tail_v1", MINUTE_TAIL_LAYOUT) or source.rows > 8192:
            return None
        columns = ["date", "open", "max", "min", "close", "Trading_Volume"]
        if "bybit_turnover" in source.schema.names:
            columns.append("bybit_turnover")
        frame = pl.from_arrow(source.read(columns=columns))
    if frame.schema.get("date") != pl.String or not frame.select(
        pl.col("date").str.contains(CANONICAL_MINUTE_DATE_PATTERN).fill_null(False).all()
    ).item():
        return None
    timestamps = frame["date"].str.to_datetime(strict=False, time_zone="UTC")
    if (timestamps.null_count() or timestamps.n_unique() != frame.height
            or (timestamps.dt.second() != 0).any()
            or (frame.height and timestamps.max().date() > boundary.date())):
        return None
    # The rest of this UTC date can contribute only an excluded session in
    # this invocation. Retain its presence, including the price-null rule.
    eligible = frame.filter(timestamps <= boundary).sort("date")
    late = frame.filter(timestamps > boundary)
    if late.drop_nulls(["open", "max", "min", "close"]).height != late.height:
        return None
    late_session_present = not late.is_empty()
    digest = hashlib.sha256(bytes.fromhex(table_content_sha256(eligible.to_arrow())))
    digest.update(bytes([late_session_present]))
    return digest.hexdigest()


def _daily_from_verified_output(path: Path, *, contract_version: int) -> pl.DataFrame:
    prior = read_source_parquet(path)
    required = {
        "date", "execution_price", "source_minute_rows", "unique_minute_rows",
        "minute_grid_complete", "policy_tradable", "execution_available",
        "first_minute_utc", "last_minute_utc", "bybit_perpetual_contract_version",
    }
    if required - set(prior.columns):
        raise ValueError("prior daily output lacks incremental input columns")
    versions = prior.get_column("bybit_perpetual_contract_version")
    if prior.is_empty() or versions.null_count() or versions.n_unique() != 1 or int(versions[0]) != contract_version:
        raise ValueError("prior daily output uses a different execution contract")
    dates = prior.get_column("date")
    if dates.null_count() or dates.n_unique() != prior.height or not dates.is_sorted():
        raise ValueError("prior daily dates are not unique and ordered")
    return (
        prior.with_columns(pl.col("date").str.to_date(strict=True).alias("__session_end_date"))
        .with_columns(
            pl.col("__session_end_date")
            .cast(pl.Datetime("us"))
            .dt.replace_time_zone("UTC")
            .alias("__decision_cutoff_utc")
        )
        .with_columns(
            (
                pl.col("__decision_cutoff_utc")
                + pl.duration(minutes=DEFAULT_EXECUTION_MINUTES_UTC if contract_version == LEGACY_CONTRACT_VERSION else 0)
            ).alias("__boundary_utc")
        )
    )


def _incremental_daily_bars(
    source: Path,
    target: Path,
    sidecar: Path,
    *,
    execution_minutes_utc: int,
    base_proofs: CandleBaseProofs | None = None,
) -> tuple[pl.DataFrame, int, int, list[str]] | None:
    if not source_is_file(sidecar) or not source_is_file(target):
        return None
    try:
        proof = json.loads(sidecar.read_text(encoding="utf-8"))
        if (
            proof.get("schema_version") != 1
            or proof.get("execution_contract_version") != _contract_version(execution_minutes_utc)
            or proof.get("canonical_string_dates") is not True
            or proof.get("base_identity") != _file_identity(source)
            or proof.get("output_sha256") != _sha256(target)
        ):
            return None
        prior = _daily_from_verified_output(
            target, contract_version=_contract_version(execution_minutes_utc)
        )
        old_tail_start = proof.get("tail_start_date")
        new_tail_start = _tail_start_date(hot_tail_path(source))
        earliest = min(
            (date.fromisoformat(value) for value in (old_tail_start, new_tail_start) if value),
            default=None,
        )
        excluded_before = proof["execution_excluded_dates"]
        if not isinstance(excluded_before, list) or not all(isinstance(value, str) for value in excluded_before):
            return None
        if earliest is None:
            daily = prior
            excluded_dates = excluded_before
        else:
            read_from = datetime.combine(
                earliest - timedelta(days=1),
                datetime.min.time(),
                tzinfo=timezone.utc,
            )
            tail_audit: dict[str, object] = {}
            suffix, _, _ = _daily_bars(
                source,
                execution_minutes_utc=execution_minutes_utc,
                read_from_utc=read_from,
                audit=tail_audit,
                base_proofs=base_proofs,
            )
            if tail_audit.get("canonical_string_dates") is not True:
                return None
            daily = pl.concat(
                [
                    prior.filter(pl.col("__session_end_date") < earliest),
                    suffix.filter(pl.col("__session_end_date") >= earliest),
                ],
                how="diagonal_relaxed",
            ).sort("__decision_cutoff_utc")
            # The verified prefix already carries the historical minute-grid
            # results. Its omitted execution-less sessions could never make
            # a window eligible: the exact calendar span exposes every gap.
            # Recompute the rolling mask across the prefix/suffix boundary.
            daily = daily.with_columns(
                pl.when(pl.col("__session_end_date") >= earliest)
                .then(_policy_tradable())
                .otherwise(pl.col("policy_tradable"))
                .alias("policy_tradable")
            )
            excluded_dates = [value for value in excluded_before if value < earliest.isoformat()]
            excluded_dates.extend(
                value
                for value in tail_audit["execution_excluded_dates"]
                if value >= earliest.isoformat()
            )
        incomplete = int(
            daily.select(
                ((~pl.col("minute_grid_complete")) & pl.col("execution_available")).sum()
            ).item()
        )
        return daily, incomplete, len(excluded_dates), excluded_dates
    except (KeyError, OSError, TypeError, ValueError, pl.exceptions.PolarsError):
        return None


def _attach_funding_total_return(
    daily: pl.DataFrame,
    funding_path: Path | pl.DataFrame,
    coverage_row: dict[str, object],
    *,
    execution_minutes_utc: int = DEFAULT_EXECUTION_MINUTES_UTC,
) -> tuple[pl.DataFrame, int, int]:
    contract_version = _contract_version(execution_minutes_utc)
    execution_clock = _clock_hhmm(execution_minutes_utc)
    if "execution_available" not in daily.columns:
        daily = daily.with_columns(
            (pl.col("execution_price").is_finite() & (pl.col("execution_price") > 0.0))
            .fill_null(False)
            .alias("execution_available")
        )
    if "policy_tradable" not in daily.columns:
        daily = daily.with_columns(
            pl.col("minute_grid_complete")
            .cast(pl.Boolean, strict=False)
            .fill_null(False)
            .alias("policy_tradable")
        )
    head_complete_value = str(coverage_row.get("head_complete", "")).strip().lower()
    if head_complete_value not in {"1", "true", "yes"}:
        raise ValueError("funding coverage is not head-complete")
    # Bounded repair callers may merge verified old events and an official
    # API tail in memory, without duplicating a complete funding source file.
    funding = funding_path if isinstance(funding_path, pl.DataFrame) else read_source_parquet(funding_path)
    required = {
        "funding_time_utc",
        "funding_rate",
        "funding_mark_price",
        "bybit_funding_contract_version",
    }
    missing = required - set(funding.columns)
    if missing:
        raise ValueError(f"funding parquet missing columns: {sorted(missing)}")
    if (
        funding.height
        and int(funding["bybit_funding_contract_version"].max())
        != FUNDING_CONTRACT_VERSION
    ):
        raise ValueError(
            "funding parquet uses an incompatible launch-boundary/mark-price contract"
        )
    coverage_start = _receipt_utc(coverage_row["coverage_start_utc"])
    coverage_end = _receipt_utc(coverage_row["coverage_end_utc"])
    funding_times = (
        funding.with_columns(
            _parse_utc("funding_time_utc", funding.schema).alias("__ts")
        )
        .drop_nulls(["__ts", "funding_rate", "funding_mark_price"])
        .sort("__ts")
    )
    event_ts = funding_times["__ts"].to_list()
    event_rates = funding_times["funding_rate"].cast(pl.Float64).to_numpy()
    event_marks = funding_times["funding_mark_price"].cast(pl.Float64).to_numpy()

    boundaries = daily["__boundary_utc"].to_list()
    decision_cutoffs = daily["__decision_cutoff_utc"].to_list()
    execution_prices = daily["execution_price"].cast(pl.Float64).to_numpy()
    row_count = daily.height
    adjclose = np.asarray(execution_prices, dtype=np.float64).copy()
    event_counts = np.zeros(row_count, dtype=np.int32)
    funding_coefficients = np.full(row_count, np.nan, dtype=np.float64)
    funding_rate_sums = np.full(row_count, np.nan, dtype=np.float64)
    funding_last_rates = np.full(row_count, np.nan, dtype=np.float64)
    funding_last_event_times = np.full(
        row_count, np.datetime64("NaT", "us"), dtype="datetime64[us]"
    )
    price_returns = np.full(row_count, np.nan, dtype=np.float64)
    effective_returns = np.full(row_count, np.nan, dtype=np.float64)
    quarantined = np.ones(row_count, dtype=bool)
    executable = 0
    for row in range(max(0, row_count - 1)):
        start = boundaries[row]
        end = boundaries[row + 1]
        consecutive = end - start == timedelta(days=1)
        covered = start >= coverage_start and end <= coverage_end
        if (
            not consecutive
            or not covered
            or execution_prices[row] <= 0.0
            or execution_prices[row + 1] <= 0.0
        ):
            adjclose[row + 1] = execution_prices[row + 1]
            continue
        left = bisect_right(event_ts, start)
        right = bisect_right(event_ts, end)
        coefficient = 0.0
        rate_sum = 0.0
        last_rate = np.nan
        last_event_time = np.datetime64("NaT", "us")
        for cursor in range(left, right):
            coefficient += (
                float(event_marks[cursor]) / float(execution_prices[row])
            ) * float(event_rates[cursor])
            rate_sum += float(event_rates[cursor])
            last_rate = float(event_rates[cursor])
            last_event_time = np.datetime64(event_ts[cursor].replace(tzinfo=None), "us")
        count = right - left
        price_return = (
            float(execution_prices[row + 1]) / float(execution_prices[row]) - 1.0
        )
        effective_return = price_return - coefficient
        if not np.isfinite(effective_return) or 1.0 + effective_return <= 0.0:
            adjclose[row + 1] = execution_prices[row + 1]
            continue
        event_counts[row] = count
        funding_coefficients[row] = coefficient
        funding_rate_sums[row] = rate_sum
        funding_last_rates[row] = last_rate
        funding_last_event_times[row] = last_event_time
        price_returns[row] = price_return
        effective_returns[row] = effective_return
        quarantined[row] = False
        adjclose[row + 1] = adjclose[row] * (1.0 + effective_return)
        executable += 1

    previous_event_counts = np.full(row_count, np.nan, dtype=np.float64)
    previous_coefficients = np.full(row_count, np.nan, dtype=np.float64)
    previous_rate_sums = np.full(row_count, np.nan, dtype=np.float64)
    previous_last_rates = np.full(row_count, np.nan, dtype=np.float64)
    previous_last_event_times = np.full(
        row_count, np.datetime64("NaT", "us"), dtype="datetime64[us]"
    )
    # Model-side funding features end at the midnight decision cutoff, while
    # Model features always stop at the 00:00 decision cutoff. For the v7
    # zero-latency research contract, a funding event exactly on the boundary
    # settles before the new 00:00 target is valued: (start, end] belongs to the
    # position carried into end, while a newly opened position starts after it.
    for row in range(1, row_count):
        start = decision_cutoffs[row - 1]
        end = decision_cutoffs[row]
        if (
            end - start != timedelta(days=1)
            or start < coverage_start
            or end > coverage_end
            or execution_prices[row - 1] <= 0.0
        ):
            continue
        left = bisect_right(event_ts, start)
        right = bisect_right(event_ts, end)
        previous_event_counts[row] = right - left
        previous_rate_sums[row] = float(event_rates[left:right].sum())
        previous_coefficients[row] = float(
            (
                event_marks[left:right]
                / float(execution_prices[row - 1])
                * event_rates[left:right]
            ).sum()
        )
        if right > 0:
            previous_last_rates[row] = float(event_rates[right - 1])
            previous_last_event_times[row] = np.datetime64(
                event_ts[right - 1].replace(tzinfo=None), "us"
            )
    decision_cutoffs_us = np.asarray(
        [
            value.astimezone(timezone.utc).replace(tzinfo=None)
            if value.tzinfo is not None
            else value
            for value in decision_cutoffs
        ],
        dtype="datetime64[us]",
    )
    previous_funding_age_hours = (
        decision_cutoffs_us - previous_last_event_times
    ).astype("timedelta64[s]").astype(np.float64) / 3600.0
    previous_funding_age_hours[np.isnat(previous_last_event_times)] = np.nan

    result = daily.with_columns(
        pl.Series("adjclose", adjclose),
        pl.Series("funding_event_count_to_next", event_counts),
        pl.Series("funding_cashflow_coefficient_to_next", funding_coefficients),
        pl.Series("funding_rate_sum_to_next", funding_rate_sums),
        pl.Series("funding_last_rate_to_next", funding_last_rates),
        pl.Series("price_simple_return_to_next", price_returns),
        pl.Series("funding_adjusted_simple_return_to_next", effective_returns),
        pl.Series("funding_event_count_previous_session", previous_event_counts),
        pl.Series(
            "funding_cashflow_coefficient_previous_session", previous_coefficients
        ),
        pl.Series("funding_rate_sum_previous_session", previous_rate_sums),
        pl.Series("funding_last_rate_previous_session", previous_last_rates),
        pl.Series("funding_age_hours_at_decision", previous_funding_age_hours),
        pl.Series("return_quarantined", quarantined),
        pl.lit(contract_version, dtype=pl.Int16).alias(
            "bybit_perpetual_contract_version"
        ),
        pl.lit("00:00", dtype=pl.String).alias("decision_cutoff_utc"),
        pl.lit(execution_clock, dtype=pl.String).alias("daily_boundary_utc"),
    ).with_columns(pl.col("__session_end_date").cast(pl.String).alias("date"))
    output_columns = [
        "date",
        "open",
        "max",
        "min",
        "close",
        "execution_price",
        "adjclose",
        "Trading_Volume",
    ]
    if "bybit_turnover" in result.columns:
        output_columns.append("bybit_turnover")
    if "execution_volume_equivalent" in result.columns:
        output_columns.append("execution_volume_equivalent")
    output_columns.extend(
        [
            "source_minute_rows",
            "unique_minute_rows",
            "minute_grid_complete",
            "policy_tradable",
            "execution_available",
            "first_minute_utc",
            "last_minute_utc",
            "funding_event_count_to_next",
            "funding_cashflow_coefficient_to_next",
            "funding_rate_sum_to_next",
            "funding_last_rate_to_next",
            "price_simple_return_to_next",
            "funding_adjusted_simple_return_to_next",
            "funding_event_count_previous_session",
            "funding_cashflow_coefficient_previous_session",
            "funding_rate_sum_previous_session",
            "funding_last_rate_previous_session",
            "funding_age_hours_at_decision",
            "return_quarantined",
            "bybit_perpetual_contract_version",
            "decision_cutoff_utc",
            "daily_boundary_utc",
        ]
    )
    return result.select(output_columns), executable, int(event_counts.sum())


def main() -> None:
    args = parse_args()
    from stockagent.data_sync.bybit_workspace_guard import writer_guard,dataset_writer_guard
    with dataset_writer_guard(args.output_dir),writer_guard(args.input_dir,args.funding_dir):
        _run_with_workspace_guard(args)


def _run_with_workspace_guard(args) -> None:
    started = datetime.now(timezone.utc)
    input_dir = Path(args.input_dir)
    funding_dir = Path(args.funding_dir)
    output_dir = Path(args.output_dir)
    execution_minutes_utc = int(args.execution_minute_utc)
    contract_version = _contract_version(execution_minutes_utc)
    execution_clock = _clock_hhmm(execution_minutes_utc)
    output_dir.mkdir(parents=True, exist_ok=True)
    instruments_path = funding_dir / "instruments.csv"
    coverage_path = funding_dir / "funding_coverage.csv"
    receipt_identity_before = (
        _file_identity(instruments_path), _file_identity(coverage_path)
    )
    requested = {
        str(value).strip().upper()
        for value in (args.symbols or [])
        if str(value).strip()
    }
    historical_path = getattr(args, "historical_instruments", None)
    instruments = _select_materialize_instruments(
        funding_dir / "instruments.csv", requested, historical_path
    )
    if args.limit is not None:
        instruments = instruments.head(max(0, int(args.limit)))
    if not source_is_file(coverage_path):
        raise FileNotFoundError(f"missing funding coverage receipt: {coverage_path}")
    coverage = {
        str(row["symbol"]): row
        for row in pl.read_csv(coverage_path, infer_schema_length=10_000).to_dicts()
    }
    if receipt_identity_before != (
        _file_identity(instruments_path), _file_identity(coverage_path)
    ):
        raise RuntimeError("Bybit funding receipt changed while loading symbol coverage")
    records = instruments.to_dicts()
    base_proofs = CandleBaseProofs(input_dir) if not args.refresh else None
    execution_boundary_today = started.replace(hour=0, minute=execution_minutes_utc, second=0, microsecond=0)
    progress = PersistentProgress(
        output_dir / "progress.json",
        label=f"Bybit 永續日頻 00:00 決策 / {execution_clock} 執行",
        total=len(records),
        unit="symbol",
        basis="completed local 1m plus official funding materializations",
        started_at=started,
    )
    def work(record: dict[str, object]) -> MaterializeResult:
        work_started = time.perf_counter()
        symbol = str(record["code"])
        source = input_dir / f"{symbol}_features.parquet"
        funding_path = funding_dir / f"{symbol}_funding.parquet"
        target = output_dir / f"{symbol}_features.parquet"
        sidecar = output_dir / f"{symbol}_features.materialize.json"
        if not source_is_file(source):
            raise FileNotFoundError(f"missing one-minute source: {source}")
        if not source_is_file(funding_path) or symbol not in coverage:
            raise FileNotFoundError(
                f"missing complete funding source/receipt for {symbol}"
            )
        tail = hot_tail_path(source)
        source_identity = (
            _file_identity(source), _file_identity(tail), _file_identity(funding_path),
            _file_identity(instruments_path), _file_identity(coverage_path),
        )
        if source_identity[-2:] != receipt_identity_before:
            raise RuntimeError("Bybit source changed during daily materialization")

        def assert_sources_unchanged() -> None:
            if source_identity != (
                _file_identity(source), _file_identity(tail), _file_identity(funding_path),
                _file_identity(instruments_path), _file_identity(coverage_path),
            ):
                raise RuntimeError("Bybit source changed during daily materialization")

        closed_inputs = None
        retained_output_sha256 = None
        has_closed_proof = False
        prior_proof = {}
        if not args.refresh:
            try:
                prior_record = json.loads(sidecar.read_bytes()) if source_is_file(sidecar) else {}
                prior_proof = prior_record if isinstance(prior_record, dict) else {}
                has_closed_proof = isinstance(prior_proof.get("closed_inputs"), dict)
                digest = _closed_tail_digest(tail, execution_boundary_today)
                if digest is not None:
                    closed_inputs = {
                        "boundary_utc": execution_boundary_today.isoformat(), "tail_sha256": digest,
                        "base_identity": source_identity[0], "funding_identity": source_identity[2],
                        "funding_coverage": {key: str(coverage[symbol][key]) for key in (
                            "head_complete", "coverage_start_utc", "coverage_end_utc",
                        )},
                    }
                    if (source_is_file(target) and prior_proof.get("schema_version") == 1
                            and prior_proof.get("canonical_string_dates") is True
                            and prior_proof.get("closed_inputs") == closed_inputs
                            and prior_proof.get("execution_contract_version") == contract_version
                            and prior_proof.get("last_output_date", "9999") <= started.date().isoformat()):
                        output_sha = _sha256(target)
                        if prior_proof.get("output_sha256") == output_sha:
                            retained_output_sha256 = output_sha
            except (OSError, ValueError, KeyError, TypeError, AttributeError, pl.exceptions.PolarsError):
                closed_inputs = None
        candidate = None
        if not args.refresh and source_is_file(target) and (
            retained_output_sha256 is not None or (not has_closed_proof and source_stat(target).st_mtime_ns
            >= max(logical_mtime_ns(source), source_stat(funding_path).st_mtime_ns))
        ):
            candidate = read_source_parquet(target)
        if candidate is not None and {"bybit_perpetual_contract_version", "execution_volume_equivalent"} <= set(candidate.columns):
            versions = candidate["bybit_perpetual_contract_version"]
            if versions.null_count() or versions.min() != contract_version or versions.max() != contract_version:
                candidate = None
        else:
            candidate = None
        if candidate is not None:
            frame = candidate
            target_sha256 = retained_output_sha256 or _sha256(target)
            assert_sources_unchanged()
            elapsed = round(time.perf_counter() - work_started, 6)
            build_mode = "reused_closed_input" if retained_output_sha256 is not None else "skipped_up_to_date"
            excluded = prior_proof.get("execution_excluded_dates")
            return MaterializeResult(
                symbol,
                "skipped_up_to_date",
                frame.height,
                int((~frame["return_quarantined"]).sum()),
                int((~frame["minute_grid_complete"] & frame["execution_available"]).sum()),
                len(excluded) if prior_proof.get("output_sha256") == target_sha256 and isinstance(excluded, list) else 0,
                int(frame["funding_event_count_to_next"].sum()),
                str(target),
                target_sha256,
                build_mode=build_mode,
                stage_elapsed_seconds_json=json.dumps(
                    {"up_to_date_proof": elapsed, "total": elapsed},
                    sort_keys=True,
                ),
            )
        incremental = (
            _incremental_daily_bars(
                source,
                target,
                sidecar,
                execution_minutes_utc=execution_minutes_utc,
                base_proofs=base_proofs,
            )
            if not args.refresh
            else None
        )
        if incremental is None:
            daily_audit: dict[str, object] = {}
            daily, incomplete_retained, execution_excluded = _daily_bars(
                source,
                execution_minutes_utc=execution_minutes_utc,
                audit=daily_audit,
                base_proofs=base_proofs,
            )
            excluded_dates = daily_audit["execution_excluded_dates"]
            canonical_string_dates = daily_audit["canonical_string_dates"]
            build_mode = "full"
        else:
            daily, incomplete_retained, execution_excluded, excluded_dates = incremental
            canonical_string_dates = True
            build_mode = "incremental"
        daily_done = time.perf_counter()
        output, executable, events = _attach_funding_total_return(
            daily,
            funding_path,
            coverage[symbol],
            execution_minutes_utc=execution_minutes_utc,
        )
        funding_done = time.perf_counter()
        _write_parquet_atomic(output, target, before_replace=assert_sources_unchanged)
        output_sha256 = _sha256(target)
        assert_sources_unchanged()
        try:
            tail_start_date = _tail_start_date(tail)
        except ValueError:
            # A source without row-group statistics still has a valid full
            # materialization, but cannot certify a bounded future rebuild.
            tail_start_date = None
            incremental_proof_available = False
        else:
            incremental_proof_available = True
        if incremental_proof_available and canonical_string_dates:
            atomic_write_text(
                sidecar,
                json.dumps(
                    {
                        "schema_version": 1,
                        "execution_contract_version": contract_version,
                        "canonical_string_dates": True,
                        "base_identity": source_identity[0],
                        "tail_start_date": tail_start_date,
                        "execution_excluded_dates": excluded_dates,
                        "output_sha256": output_sha256,
                        "closed_inputs": closed_inputs,
                        "last_output_date": output["date"].max(),
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                ) + "\n",
            )
        work_done = time.perf_counter()
        return MaterializeResult(
            symbol,
            "updated",
            output.height,
            executable,
            incomplete_retained,
            execution_excluded,
            events,
            str(target),
            output_sha256,
            build_mode=build_mode,
            stage_elapsed_seconds_json=json.dumps(
                {
                    "daily_bars": round(daily_done - work_started, 6),
                    "funding_join": round(funding_done - daily_done, 6),
                    "write_and_proof": round(work_done - funding_done, 6),
                    "total": round(work_done - work_started, 6),
                },
                sort_keys=True,
            ),
        )

    ordered = _run_symbol_jobs(
        records, work, workers=args.workers, progress=progress
    )
    atomic_write_text(
        output_dir / "materialize_report.csv",
        pl.DataFrame(
            [asdict(item) for item in ordered], infer_schema_length=None
        ).write_csv(),
    )
    completed_symbols = {item.symbol for item in ordered if item.status != "failed"}
    selected_instruments = instruments.filter(pl.col("code").is_in(completed_symbols))
    atomic_write_text(output_dir / "symbols.csv", selected_instruments.write_csv())
    failed = [item for item in ordered if item.status == "failed"]
    summary = {
        "contract_version": contract_version,
        "product": "bybit_standard_linear_usdt_perpetual",
        "historical_instruments": (
            {"path": str(historical_path), "sha256": _sha256(historical_path),
             "role": "historical_product_identity_only_not_current_trading_eligibility"}
            if historical_path is not None else None
        ),
        "decision_cutoff_utc": "00:00",
        "execution_boundary_utc": execution_clock,
        "decision_to_execution_lag_minutes": execution_minutes_utc,
        "position_contract": "daily_rebalance_positions_may_carry",
        "feature_session_contract": "previous_calendar_day_0000_through_2359_utc",
        "execution_price_contract": (
            "first_official_1m_kline_open_at_00:00_utc_zero_latency_research_assumption"
            if execution_minutes_utc == 0
            else "first_official_1m_kline_open_at_00:05_utc_after_five_minute_decision_lag"
        ),
        "funding_contract": "official_event_rate_times_official_hourly_mark_open_over_execution_price",
        "symbols": len(records),
        "completed_symbols": len(records) - len(failed),
        "failed_symbols": len(failed),
        "build_mode_counts": {
            mode: sum(item.build_mode == mode for item in ordered)
            for mode in ("full", "incremental", "skipped_up_to_date", "reused_closed_input", "unknown")
        },
        "stage_latency": stage_latency_summary(ordered),
        "source_base_proof_hits": base_proofs.hits if base_proofs else 0,
        "source_base_proof_misses": base_proofs.misses if base_proofs else 0,
        "rows": sum(item.rows for item in ordered),
        "executable_return_rows": sum(item.executable_return_rows for item in ordered),
        "incomplete_feature_sessions_retained": sum(
            item.incomplete_feature_sessions_retained for item in ordered
        ),
        "execution_sessions_excluded": sum(
            item.execution_sessions_excluded for item in ordered
        ),
        "funding_events": sum(item.funding_events for item in ordered),
        "started_at_utc": started.isoformat(),
        "ended_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    atomic_write_text(
        output_dir / "materialize_summary.json",
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
    )
    progress.finish(failed=bool(failed), require_exact=True)
    print(json.dumps(summary, ensure_ascii=False))
    if failed:
        raise RuntimeError(f"daily materialization failed for {len(failed)} symbols")


if __name__ == "__main__":
    main()
