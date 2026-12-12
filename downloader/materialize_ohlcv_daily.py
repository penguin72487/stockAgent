from __future__ import annotations

import argparse
import json
import os
from contextlib import ExitStack
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
import sys

import polars as pl
try:
    from downloader.source_parquet_io import read_parquet as read_source_parquet, scan_parquet as scan_source_parquet
except ModuleNotFoundError:  # direct downloader CLI
    from source_parquet_io import read_parquet as read_source_parquet, scan_parquet as scan_source_parquet
from stockagent.data.working_parquet import (
    require_working_stream_headroom, resolve_working_source, source_is_file, source_name, source_stat,
    SourceWorkingCapacityDeferred,
)
from stockagent.data_sync.workspace_volume import WorkspaceMountProbeTimeout
from stockagent.data.partitioned_parquet import ParquetSource, discover_sources
import pyarrow as pa
from stockagent.data import parquet_io as pq

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
REPO_ROOT = SCRIPT_DIR.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(1, str(REPO_ROOT))

from common import PersistentProgress, atomic_write_text, run_parallel_tasks  # noqa: E402
from downloader.dataset_lock import (  # noqa: E402
    DEFAULT_LOCK_TIMEOUT_SECONDS,
    exclusive_dataset_lock,
    parse_lock_timeout_seconds,
)
from ohlcv_hot_tail import CandleBaseProofs, hot_tail_path, logical_mtime_ns, read_logical_parquet  # noqa: E402


@dataclass(slots=True)
class MaterializeResult:
    symbol: str
    status: str
    rows: int
    partial_days: int
    output_path: str | None
    message: str | None = None
    first_data_date: str | None = None
    last_data_date: str | None = None
    last_day_minute_rows: int | None = None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Materialize deterministic UTC daily OHLCV from canonical one-minute "
            "parquet without issuing another provider request."
        )
    )
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--provider", required=True)
    parser.add_argument(
        "--workers", type=int, default=max(1, min(16, os.cpu_count() or 1))
    )
    parser.add_argument("--refresh", action="store_true")
    parser.add_argument("--immutable-source-snapshot", action="store_true")
    parser.add_argument(
        "--lock-timeout-seconds", type=parse_lock_timeout_seconds,
        default=DEFAULT_LOCK_TIMEOUT_SECONDS,
    )
    return parser.parse_args()


def _write_parquet_atomic(frame: pl.DataFrame, path: Path) -> None:
    from stockagent.data.working_parquet import write_working_parquet
    write_working_parquet(path, frame, reserve_as_written=True, retry_pending_capacity=True)


def _daily_frame(
    path: Path, *, start_day: date | None = None, excluded_day: date | None = None,
    pinned_parts: tuple[ParquetSource, ...] | None = None,
) -> pl.DataFrame:
    required = {"date", "open", "max", "min", "close", "Trading_Volume"}
    arrow_schema = pinned_parts[0].schema if pinned_parts else pq.read_schema(path)
    schema = set(arrow_schema.names)
    missing = required - schema
    if missing:
        raise ValueError(f"missing canonical one-minute columns: {sorted(missing)}")
    selected = [
        name
        for name in (
            "date",
            "open",
            "max",
            "min",
            "close",
            "Trading_Volume",
        )
        if name in schema
    ]
    filters = None
    if start_day is not None:
        date_type = arrow_schema.field("date").type
        if pa.types.is_string(date_type) or pa.types.is_large_string(date_type):
            filter_value: object = start_day.isoformat()
        elif pa.types.is_date(date_type):
            filter_value = start_day
        elif pa.types.is_timestamp(date_type):
            filter_value = datetime.combine(start_day, time.min)
            if date_type.tz:
                filter_value = filter_value.replace(tzinfo=timezone.utc)
        else:
            filter_value = start_day.isoformat()
        filters = [("date", ">=", filter_value)]
    frame = read_logical_parquet(
        path,
        columns=selected,
        filters=filters,
        pinned_parts=pinned_parts,
    )
    if frame.is_empty():
        return pl.DataFrame()
    timestamp = (
        pl.col("date").str.to_datetime(strict=False, time_zone="UTC")
        if frame.schema["date"] == pl.String
        else pl.col("date").cast(pl.Datetime("us", "UTC"), strict=False)
    )
    normalized = (
        frame.with_columns(timestamp.alias("__ts"))
        .drop_nulls(["__ts", "open", "max", "min", "close"])
        .sort("__ts")
        .with_columns(pl.col("__ts").dt.date().alias("__day"))
    )
    if normalized.is_empty():
        return pl.DataFrame()
    if normalized.select(pl.col("__ts").is_duplicated().any()).item():
        raise ValueError(
            "duplicate one-minute timestamps would double-count daily volume"
        )
    off_grid = normalized.select(
        (
            (pl.col("__ts").dt.second() != 0) | (pl.col("__ts").dt.microsecond() != 0)
        ).any()
    ).item()
    if off_grid:
        raise ValueError("timestamps are not aligned to the canonical one-minute grid")
    # A daily bar is a completed UTC calendar day.  The current day's partial
    # minute stream remains solely in the 1m dataset until the next UTC day.
    normalized = normalized.filter(
        pl.col("__day") < pl.lit(excluded_day or datetime.now(timezone.utc).date())
    )
    if normalized.is_empty():
        return pl.DataFrame()
    return (
        normalized.group_by("__day", maintain_order=True)
        .agg(
            pl.col("open").first().cast(pl.Float64).alias("open"),
            pl.col("max").max().cast(pl.Float64).alias("max"),
            pl.col("min").min().cast(pl.Float64).alias("min"),
            pl.col("close").last().cast(pl.Float64).alias("close"),
            pl.col("close").last().cast(pl.Float64).alias("adjclose"),
            pl.col("Trading_Volume").sum().cast(pl.Float64).alias("Trading_Volume"),
            pl.len().cast(pl.Int32).alias("source_minute_rows"),
            pl.col("__ts").first().alias("first_minute_utc"),
            pl.col("__ts").last().alias("last_minute_utc"),
        )
        .with_columns(
            pl.col("__day").cast(pl.String).alias("date"),
            pl.lit(1440, dtype=pl.Int32).alias("expected_minute_rows"),
            (pl.col("source_minute_rows") / 1440.0).alias("minute_coverage_ratio"),
            (pl.col("source_minute_rows") == 1440).alias("minute_grid_complete"),
        )
        .select(
            "date",
            "open",
            "max",
            "min",
            "close",
            "adjclose",
            "Trading_Volume",
            "source_minute_rows",
            "expected_minute_rows",
            "minute_coverage_ratio",
            "minute_grid_complete",
            "first_minute_utc",
            "last_minute_utc",
        )
        .sort("date")
    )


def main() -> None:
    args = parse_args()
    started = datetime.now(timezone.utc)
    from stockagent.data_sync.bybit_workspace_guard import writer_guard as bybit_writer_guard
    from stockagent.data_sync.yahoo_workspace_guard import yahoo_writer_guard
    with yahoo_writer_guard(args.input_dir, args.output_dir, timeout_seconds=args.lock_timeout_seconds), \
            bybit_writer_guard(args.input_dir, args.output_dir, timeout_seconds=args.lock_timeout_seconds):
        _run_with_workspace_guard(args, started=started)


def _run_with_workspace_guard(args: argparse.Namespace, *, started: datetime) -> None:
    from stockagent.data_sync.workspace_source_handoff import guard_path
    input_dir = Path(args.input_dir)
    output_dir = Path(args.output_dir)
    guard_path(input_dir)
    guard_path(output_dir)
    with exclusive_dataset_lock(
        output_dir.parent / f".{output_dir.name}.materialize.lock",
        provider=f"{args.provider.lower()}_daily_materialize",
        timeout_seconds=args.lock_timeout_seconds,
        kernel_wait=True,
        storage_maintenance=False,
    ):
        # Capture the base and tail together under the collector's lock. The
        # working store retains sealed generations when a writer moves a ref.
        with exclusive_dataset_lock(
            input_dir / ".download.lock",
            provider=f"{args.provider.lower()}_daily_materialize_source",
            timeout_seconds=args.lock_timeout_seconds,
            kernel_wait=True,
            storage_maintenance=False,
        ) as acquisition:
            guard_path(input_dir)
            guard_path(output_dir)
            base_proofs = CandleBaseProofs(input_dir) if args.immutable_source_snapshot and not args.refresh else None
            pinned = _pin_working_sources(input_dir, base_proofs) if args.immutable_source_snapshot else None
            if pinned is None:
                _run_locked_materialization(
                    args, started=started, lock_wait_seconds=acquisition.wait_seconds,
                )
                return
        _run_locked_materialization(
            args, started=started, lock_wait_seconds=acquisition.wait_seconds,
            pinned=pinned, base_proofs=base_proofs,
        )


def _pin_working_sources(
    input_dir: Path, base_proofs: CandleBaseProofs | None,
) -> dict[Path, tuple[Path, ...]] | None:
    pinned: dict[Path, tuple[Path, ...]] = {}
    for source in sorted(discover_sources(input_dir, "*_features.parquet")):
        logical = input_dir / source_name(source)
        tail = hot_tail_path(logical)
        # Discovery can already return a sealed generation. Keep that exact
        # selection and use the logical origin solely for naming/auxiliary data.
        current_base = resolve_working_source(logical)
        base_generation = source.resolve(strict=True) if source != logical else current_base
        tail_generation = resolve_working_source(tail)
        if not (base_generation.name.startswith("generation_") and
                base_generation.parent.name.endswith(".parquet.manifest.json.parts")):
            return None
        if tail_generation == tail and tail.is_file():
            return None
        if base_proofs is not None and current_base == base_generation:
            base_proofs.pin_reference(logical, base_generation)
        pinned[logical] = (
            (base_generation,) if tail_generation == tail else (base_generation, tail_generation)
        )
    return pinned or None


def _saved_result(source: Path, target: Path, status: str, frame: pl.LazyFrame) -> MaterializeResult:
    stats = frame.select(
        pl.len().alias("rows"),
        (~pl.col("minute_grid_complete")).sum().alias("partial"),
        pl.col("date").min().alias("first"),
        pl.col("date").max().alias("last"),
        pl.col("source_minute_rows").sort_by("date").last().alias("last_day_rows"),
    ).collect().row(0, named=True)
    return MaterializeResult(
        Path(source_name(source)).stem, status, stats["rows"], stats["partial"], str(target),
        first_data_date=stats["first"], last_data_date=stats["last"],
        last_day_minute_rows=stats["last_day_rows"],
    )


def _run_locked_materialization(
    args: argparse.Namespace, *, started: datetime, lock_wait_seconds: float,
    pinned: dict[Path, tuple[Path, ...]] | None = None,
    base_proofs: CandleBaseProofs | None = None,
) -> None:
    input_dir = Path(args.input_dir)
    output_dir = Path(args.output_dir)
    paths = list(pinned) if pinned is not None else sorted(discover_sources(input_dir, '*_features.parquet'))
    required_day = (started.date() - timedelta(days=1)).isoformat()
    output_dir.mkdir(parents=True, exist_ok=True)
    try:
        previous = json.loads((output_dir / "download_summary.json").read_text())
    except (OSError, ValueError):
        previous = {}
    same_completed_day = (
        isinstance(previous, dict) and previous.get("latest_completed_utc_day") == required_day
        and not previous.get("status_counts", {}).get("failed")
    )
    processing_started = datetime.now(timezone.utc)
    progress = PersistentProgress(
        output_dir / "progress.json",
        label=f"{args.provider} 1 分鐘轉日線",
        total=len(paths),
        unit="symbol",
        basis="Processed symbol snapshots per second after the source lock and capture; unresolved source gaps are separate.",
        started_at=processing_started,
    )
    def work(source: Path) -> MaterializeResult:
        target = output_dir / source_name(source)
        parts = pinned[source] if pinned is not None else None
        if (
            not args.refresh
            and parts is None
            and same_completed_day
            and source_is_file(target)
            and source_stat(target).st_mtime_ns >= logical_mtime_ns(source)
            and {"minute_grid_complete", "source_minute_rows"} <= set(pq.read_schema(target).names)
        ):
            return _saved_result(source, target, "skipped_up_to_date", scan_source_parquet(target))
        existing: pl.DataFrame | None = None
        recompute_start: date | None = None
        # Full reconciliation must ignore the existing projection, including its
        # mtime/schema. Historical head repairs and older corrections cannot be
        # discovered by a two-day tail read.
        if (
            not args.refresh
            and source_is_file(target)
            and {"minute_grid_complete", "source_minute_rows"} <= set(pq.read_schema(target).names)
        ):
            existing = read_source_parquet(target)
            if existing.height and "date" in existing.columns:
                last_day = date.fromisoformat(str(existing["date"].max())[:10])
                recompute_start = last_day - timedelta(days=1)
        with ExitStack() as resources:
            snapshots = tuple(
                resources.enter_context(ParquetSource(part, _member_witness=base_proofs if i == 0 else None))
                for i, part in enumerate(parts)
            ) if parts else None
            frame = _daily_frame(source, start_day=recompute_start, excluded_day=started.date(), pinned_parts=snapshots)
        if frame.is_empty():
            # An empty refresh is not deletion authority. Preserve an existing
            # projection and report a skip, without treating it as rebuilt.
            if (
                args.refresh
                and source_is_file(target)
                and {"minute_grid_complete", "source_minute_rows"} <= set(pq.read_schema(target).names)
            ):
                existing = read_source_parquet(target)
            if existing is not None:
                return _saved_result(source, target, "skipped_no_completed_day", existing.lazy())
            return MaterializeResult(target.stem, "skipped_no_data", 0, 0, None)
        if existing is not None:
            replace_from = str(frame["date"].min())
            frame = pl.concat(
                [existing.filter(pl.col("date") < replace_from), frame],
                how="diagonal_relaxed",
            ).sort("date")
            if frame.equals(existing):
                return _saved_result(source, target, "skipped_daily_unchanged", existing.lazy())
        _write_parquet_atomic(frame, target)
        return _saved_result(source, target, "updated", frame.lazy())

    def failed(source: Path, error: Exception) -> MaterializeResult:
        return MaterializeResult(Path(source_name(source)).stem, "failed", 0, 0, None,
                                 f"{type(error).__name__}: {error}")

    try:
        require_working_stream_headroom(output_dir, retry_pending=True)
        results = run_parallel_tasks(
            paths, work, max_workers=args.workers, desc=f"{args.provider} daily", unit="symbol",
            on_error=failed, on_result=lambda result: progress.update("daily_materialize", result.status),
        )
    except (SourceWorkingCapacityDeferred, WorkspaceMountProbeTimeout):
        progress.finish(state="source_deferred")
        raise

    status_counts: dict[str, int] = {}
    for result in results:
        status_counts[result.status] = status_counts.get(result.status, 0) + 1
    ended = datetime.now(timezone.utc)
    payload = {
        "schema_version": 2,
        "provider": args.provider,
        "source_granularity": "1m",
        "requested_reconciliation_scope": "full_source" if args.refresh else "incremental",
        "lock_wait_seconds": lock_wait_seconds,
        "processing_seconds": (ended - processing_started).total_seconds(),
        "output_granularity": "daily",
        "timestamp_contract": "UTC calendar day aggregated from completed one-minute bars",
        "input_dir": str(input_dir),
        "output_dir": str(output_dir),
        "symbol_count": len(paths),
        "symbols_through_latest_completed_day": sum(result.last_data_date == required_day for result in results),
        "symbols_with_complete_latest_minute_grid": sum(
            result.last_data_date == required_day and result.last_day_minute_rows == 1440
            for result in results
        ),
        "first_data_date": min((result.first_data_date for result in results if result.first_data_date), default=None),
        "last_data_date": max((result.last_data_date for result in results if result.last_data_date), default=None),
        "latest_completed_utc_day": required_day,
        "source_read_mode": "sealed_generations" if pinned is not None else "collector_lock",
        "output_contract": "logical_symbol_daily_v1",
        "minute_base_proof_hits": base_proofs.hits if base_proofs else 0,
        "provider_calls": 0,
        "row_count": sum(result.rows for result in results),
        "partial_day_count": sum(result.partial_days for result in results),
        "status_counts": dict(sorted(status_counts.items())),
        "started_at_utc": started.isoformat(),
        "ended_at_utc": ended.isoformat(),
    }
    atomic_write_text(
        output_dir / "download_summary.json",
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
    )
    report = pl.DataFrame(
        [asdict(result) for result in results], infer_schema_length=None
    )
    atomic_write_text(
        output_dir / "download_report.csv",
        report.sort(["status", "symbol"]).write_csv() if report.height else "",
    )
    failed = any(result.status == "failed" for result in results)
    progress.finish(failed=failed)
    if failed:
        raise RuntimeError("daily materialization incomplete; see download_report.csv")


if __name__ == "__main__":
    from downloader.common import run_source_cli
    raise SystemExit(run_source_cli(main, reuse_workspace_probe=True))
