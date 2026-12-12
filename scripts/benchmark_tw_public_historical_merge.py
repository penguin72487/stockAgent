#!/usr/bin/env python3
"""Read-only A/B for a stable institutional-date or snapshot-vintage refresh.

The latest raw body must represent the same accepted rows already in the
canonical Parquet. If the official source changed, report ineligibility instead
of measuring a fictitious cache hit or writing into the live dataset.
"""

from __future__ import annotations

import argparse
from datetime import date
import json
from pathlib import Path
import resource
import sys
import time

import polars as pl


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.download_tw_public_data import (  # noqa: E402
    DEFAULT_DATASETS,
    _append_common_columns,
    _merge_frames,
    _parse_historical_response_content,
    _partitioned_snapshot_delta,
    _read_existing,
    _unchanged_historical_overlap,
)
from stockagent.data.partitioned_parquet import ParquetSource, source_exists  # noqa: E402


DATASETS = ("twse_institutional_trades", "tpex_institutional_trades")
SNAPSHOTS = ("taifex_daily_options", "twse_api_exchangereport_twt84u")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=DATASETS + SNAPSHOTS, required=True)
    parser.add_argument("--date", type=date.fromisoformat, help="institutional observation day (required for historical feeds)")
    parser.add_argument(
        "--live-root",
        type=Path,
        default=Path("/srv/stockagent-live/data_tw_public"),
    )
    args = parser.parse_args()
    if (args.dataset in DATASETS) != (args.date is not None):
        parser.error("supply --date only for an institutional historical feed")
    return args


def snapshot_recheck(path: Path) -> dict:
    # Only an already recorded row is used, never a made-up new receipt.
    # Both paths below are readers; even if publication races this benchmark
    # neither can append to or rewrite the live source.
    with ParquetSource(path) as base:
        incoming = pl.from_arrow(base.table(tail_rows=1))
        started = time.perf_counter()
        with ParquetSource(path) as checked:
            delta = _partitioned_snapshot_delta(checked, incoming)
        fast_s = time.perf_counter() - started
        started = time.perf_counter()
        original = _read_existing(path)
        expected = _merge_frames(original, incoming, refresh=False)
        unchanged = original.equals(expected, null_equal=True)
        old_s = time.perf_counter() - started
        if delta is None or delta.height != 0 or not unchanged:
            raise ValueError("tail row is not a verified unchanged single-resource snapshot")
        return {"scope": "existing_vintage_noop_read_only", "dataset": path.stem,
                "source_generation_sha256": base.byte_sha256, "archive_rows": base.rows,
                "part_count": len(base.members), "same_ordered_rows_and_schema": True,
                "projected_seconds": round(fast_s, 6), "full_merge_seconds": round(old_s, 6)}


def main() -> int:
    args = parse_args()
    name = args.dataset
    day = args.date
    root = args.live_root
    path = root / f"{name}.parquet"
    if name in SNAPSHOTS:
        print(json.dumps(snapshot_recheck(path), sort_keys=True))
        return 0
    raw_path = root / "raw" / name / f"{day.isoformat()}.json"
    if not source_exists(path) or not raw_path.is_file():
        raise FileNotFoundError(f"canonical parquet or accepted raw is absent: {path}, {raw_path}")

    spec = DEFAULT_DATASETS[name]
    parsed, _ = _parse_historical_response_content(
        spec, day, raw_path.read_bytes(), "json"
    )
    source = ParquetSource(path)
    observed_urls = (
        source.scan()
        .filter(pl.col("date") == day.isoformat())
        .select(pl.col("_url").unique())
        .collect()
        .get_column("_url")
        .to_list()
    )
    if len(observed_urls) != 1 or not isinstance(observed_urls[0], str):
        raise ValueError("date does not have exactly one accepted source URL")
    incoming = _append_common_columns(
        parsed,
        spec,
        fetched_at="benchmark-only-download-clock",
        url=observed_urls[0],
    )
    source.verify()
    started = time.perf_counter()
    fast_noop = _unchanged_historical_overlap(path, incoming, refresh=False)
    fast_seconds = time.perf_counter() - started
    fast_peak_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    result: dict[str, object] = {
        "dataset": name,
        "date": day.isoformat(),
        "archive_rows": None,
        "incoming_rows": incoming.height,
        "fast_path_eligible": fast_noop,
        "fast_seconds": round(fast_seconds, 6),
        "fast_process_peak_rss_kib": fast_peak_kib,
        "old_seconds": None,
        "old_process_peak_rss_kib": None,
        "old_noop": None,
        "source_path": str(path),
        "read_only": True,
    }
    if fast_noop:
        started = time.perf_counter()
        existing = _read_existing(path)
        merged = _merge_frames(existing, incoming, refresh=False)
        stable = [column for column in merged.columns if column != "_downloaded_at_utc"]
        old_noop = (
            existing.columns == merged.columns
            and existing.height == merged.height
            and existing.select(stable).equals(
                merged.select(stable), null_equal=True
            )
        )
        result.update({
            "archive_rows": existing.height,
            "old_seconds": round(time.perf_counter() - started, 6),
            "old_process_peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "old_noop": old_noop,
        })
        if not old_noop:
            raise AssertionError("fast no-op disagrees with the original full merge")
    source.verify()
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
