#!/usr/bin/env python3
"""Materialize causal developing-daily-candle features into minute receipts.

The schema-4 Shioaji dataset remains immutable.  This one-way, resumable
upgrade writes a fresh schema-5 root containing the original ten minute
microstructure fields plus fifteen current-session-to-date daily-candle
fields.  Every row is computable at that completed minute.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import ctypes
from datetime import date, datetime, time, timezone
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.build_shioaji_tw_minute_dataset import (  # noqa: E402
    FEATURE_STATISTICS_CONTRACT as SOURCE_STATISTICS_CONTRACT,
)
from stockagent.data_sync.desync_snapshots import rename_without_overwrite  # noqa: E402
from stockagent.data_sync.immutable_replication import open_readonly_no_symlinks  # noqa: E402
from stockagent.data.tw_minute import (  # noqa: E402
    MINUTE_DATASET_SCHEMA_VERSION,
    MINUTE_DEVELOPING_CANDLE_CONTRACT,
    MINUTE_DEVELOPING_CANDLE_FEATURE_COLUMNS,
    MINUTE_FEATURE_COLUMNS,
    MINUTE_FEATURE_STATISTICS_CONTRACT,
    MINUTE_MICROSTRUCTURE_FEATURE_COLUMNS,
    add_developing_daily_candle_features,
    summarize_minute_sessions_for_next_day,
)


SOURCE_SCHEMA_VERSION = 4
_FD_ROOT = Path("/proc/self/fd")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source-root",
        type=Path,
        default=Path("data_tw_minute/research_dataset_stats_v4"),
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        default=Path("data_tw_minute/research_dataset_developing_v5"),
    )
    parser.add_argument(
        "--daily-stock-root",
        type=Path,
        default=Path("data_tw_public/stocks"),
        help="Used only to seed the completed session before the first minute date.",
    )
    parser.add_argument("--seed-workers", type=int, default=32)
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Check payload and preceding session inputs. Use a fresh root if published data differ.",
    )
    parser.add_argument(
        "--max-dates",
        type=int,
        default=None,
        help="Bounded smoke/debug upgrade; the resulting manifest is not research-ready.",
    )
    return parser.parse_args()


@contextmanager
def _directory(path: Path):
    # Only the root FD is a deliberate procfs alias. Its children are ordinary directories.
    if path.parent == _FD_ROOT and path.name.isdecimal():
        fd = os.dup(int(path.name))
    else:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        yield fd
    finally:
        os.close(fd)


def _private_directory(info: os.stat_result) -> None:
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_mode & 0o022
    ):
        raise RuntimeError("minute output requires an owner-controlled directory")


def _private_names(path: Path, expected: os.stat_result) -> set[str]:
    _private_directory(expected)
    with _directory(path) as fd:
        if _file_stamp(os.fstat(fd)) != _file_stamp(expected):
            raise RuntimeError(f"minute directory changed: {path}")
        names = set(os.listdir(fd))
        if _file_stamp(path.lstat()) != _file_stamp(expected):
            raise RuntimeError(f"minute directory changed: {path}")
        return names


def _sync_directory(path: Path) -> None:
    with _directory(path) as fd:
        os.fsync(fd)


def _open_data(path: Path) -> int:
    if not path.is_relative_to(_FD_ROOT):
        return open_readonly_no_symlinks(path.absolute())
    with _directory(path.parent) as directory:
        return os.open(
            path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
        )


@contextmanager
def _reader(path: Path, expected=None):
    """Reject changed files before handing a descriptor to a parser, then recheck."""
    before = _stamp(path) if expected is None else expected
    fd = _open_data(path)
    try:

        def check():
            current = os.fstat(fd)
            if (
                not stat.S_ISREG(current.st_mode)
                or _file_stamp(current) != before
                or _stamp(path) != before
            ):
                raise RuntimeError(f"minute input changed or redirected: {path}")

        check()
        os.set_blocking(fd, True)
        with os.fdopen(fd, "rb", closefd=False) as stream:
            yield stream
        check()
    finally:
        os.close(fd)


def _read_json(path: Path, *, expected=None, digest=None) -> dict[str, Any]:
    with _reader(path, expected) as stream:
        raw = stream.read()
        if digest is not None:
            digest.update(raw)
        value = json.loads(raw.decode("utf-8"))
    if not isinstance(value, dict):
        raise RuntimeError(f"JSON root is not an object: {path}")
    return value


@contextmanager
def _new_file(path: Path, mode: str):
    with _directory(path.parent) as parent:
        _private_directory(os.fstat(parent))

        def opener(name, flags):
            return os.open(
                name, flags | os.O_NOFOLLOW | os.O_EXCL, 0o600, dir_fd=parent
            )

        with open(
            path.name, mode, encoding=None if "b" in mode else "utf-8", opener=opener
        ) as handle:
            yield handle


def _sync_file(handle) -> tuple[int, ...]:
    handle.flush()
    position = handle.tell()
    os.fsync(handle.fileno())
    info = os.fstat(handle.fileno())
    if not position or info.st_size != position or info.st_nlink != 1:
        raise RuntimeError("minute output length or link count changed")
    return _file_stamp(info)


def _stage_json(path: Path, payload: dict[str, Any]) -> tuple[int, ...]:
    with _new_file(path, "x") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")
        return _sync_file(handle)


def _sha256(path: Path, *, expected=None, footer=None) -> str:
    with _reader(path, expected) as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if footer is not None:
            stream.seek(0)
            _check_footer(stream, footer)
    return digest


def _file_stamp(info: os.stat_result) -> tuple[int, ...]:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _stamp(path: Path, *, private=False) -> tuple[int, ...]:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or (private and info.st_nlink != 1):
        raise RuntimeError(f"unexpected minute file: {path}")
    return _file_stamp(info)


def _generation(path: Path) -> tuple | None:
    """Observe a manifest or an entire private partition, never a partial pair."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    members = ()
    if path.name == "manifest.json":
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise RuntimeError(f"unexpected minute manifest: {path}")
    else:
        names = ("data.parquet", "summary.json")
        if _private_names(path, info) != set(names):
            raise RuntimeError(f"refusing unknown or partial minute partition: {path}")
        members = tuple(_stamp(path / name, private=True) for name in names)
    return (
        info.st_dev,
        info.st_ino,
        info.st_size,
        info.st_mtime_ns,
        members,
        info.st_ctime_ns,
    )


def _exchange(staged: Path, target: Path) -> None:
    """Linux RENAME_EXCHANGE. Do not approximate this with two renames."""
    rename = ctypes.CDLL(None, use_errno=True).renameat2
    rename.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    rename.restype = ctypes.c_int
    if rename(-100, os.fsencode(staged), -100, os.fsencode(target), 2):
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), str(target))


def _publish(
    staged: Path, target: Path, previous: tuple | None, check_owner, *, written: tuple
) -> tuple:
    """Keep the old generation at staged on extension or replacement. No clobber fallback."""
    _sync_directory(staged.parent if staged.name == "manifest.json" else staged)
    incoming = _generation(staged)
    check_owner()
    if (
        incoming is None
        or incoming != _generation(staged)
        or (_stamp(staged) if staged.name == "manifest.json" else incoming[4])
        != written
        or _generation(target) != previous
    ):
        raise RuntimeError(
            f"minute destination or staged bytes changed before commit: {target}"
        )
    if previous is None:
        rename_without_overwrite(staged, target)
    else:
        _exchange(staged, target)
        # Rename changes ctime only on the moved entry itself.
        prior = _generation(staged)
        if prior is None or prior[:-1] != previous[:-1]:
            raise RuntimeError(f"unexpected prior generation preserved at {staged}")
    _sync_directory(target.parent)
    if target.parent != staged.parent:
        _sync_directory(staged.parent)
    current = _generation(target)
    if current is None or current[:-1] != incoming[:-1]:
        raise RuntimeError(f"minute publication changed: {target}")
    return current


def _input_sha256(value: Any) -> str:
    """Canonical UTF-8 encoding of an input identity, independent of JSON spacing."""
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _previous_sha256(previous: pl.DataFrame) -> str:
    # Serialize values, not chunk boundaries, categorical IDs or incidental row
    # order. The prior can span several days for a symbol with a missing close.
    return _input_sha256(
        (
            [(k, str(t)) for k, t in previous.schema.items()],
            previous.sort("symbol").rows(),
        )
    )


def _source_partition_path(root: Path, summary: dict[str, Any]) -> Path:
    name = f"trade_date={summary['trade_date']}/data.parquet"
    path = root / name
    # The stats-v4 builder hardlinks payloads and writes relative paths.
    # An identically named path in the caller's working directory is unrelated.
    if summary.get("output") not in {name, str(path)} or path.resolve() != path:
        raise RuntimeError(f"unexpected minute partition path: {path}")
    return path


def _validated_bars(
    path: Path,
    summary: dict[str, Any],
    observed: dict[Path, tuple[int, ...]],
    universe: set[str],
) -> pl.DataFrame:
    before = _stamp(path)
    with _reader(path, before) as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != summary.get(
            "output_sha256"
        ):
            raise RuntimeError(f"source minute partition checksum mismatch: {path}")
        stream.seek(0)
        frame = pl.read_parquet(stream)
    observed[path] = before
    day = date.fromisoformat(summary["trade_date"])
    if frame.is_empty() or not {
        "ts",
        "date",
        "symbol",
        "minutes_from_open",
        "Close",
        "session_last_ts",
        "session_close",
        "session_exit_valid",
        "feature_valid",
        "label_valid_1m",
        *MINUTE_MICROSTRUCTURE_FEATURE_COLUMNS,
    }.issubset(frame.columns):
        raise RuntimeError(f"incomplete minute source: {path}")
    symbols = frame["symbol"].unique()
    if (
        frame.schema["ts"] != pl.Datetime("ns")
        or frame.schema["date"] != pl.Date
        or frame.schema["session_last_ts"] != frame.schema["ts"]
        or any(
            frame.schema[k] != pl.Boolean
            for k in ("feature_valid", "label_valid_1m", "session_exit_valid")
        )
        or frame["feature_valid"].sum() != summary["feature_valid_rows"]
        or frame["label_valid_1m"].sum() != summary["label_valid_rows"]
        or frame.height != summary.get("rows")
        or len(symbols) != summary.get("symbols")
        or frame["ts"].n_unique() != summary.get("bars")
        or not set(symbols.to_list()) <= universe
    ):
        raise RuntimeError(f"minute source schema, symbols or counts differ: {path}")
    ts = pl.col("ts")
    minute = ts.dt.hour().cast(pl.Int32) * 60 + ts.dt.minute().cast(pl.Int32) - 540
    valid = (
        (ts.dt.date() == day)
        & (pl.col("date") == day)
        & (ts.dt.second() == 0)
        & (ts.dt.nanosecond() == 0)
        & (pl.col("minutes_from_open") == minute)
        & minute.is_between(1, 270)
        & pl.col("symbol").is_not_null()
    )
    if not frame.select(valid.fill_null(False).all()).item():
        raise RuntimeError(
            f"minute clock differs from the partition or bar label: {path}"
        )
    if frame.select(pl.struct("symbol", "ts").is_duplicated().any()).item():
        raise RuntimeError(f"duplicate minute in {path}")
    # Recheck the builder's per-symbol close before it can change a later day.
    # Missing the final bar must retain an earlier valid symbol session.
    last = ts.max().over("symbol")
    close = pl.col("Close").get(ts.arg_max()).over("symbol")
    exit_valid = (
        (last.dt.hour() == 13) & (last.dt.minute() == 30) & (close > 0)
    ).fill_null(False)
    correct = (
        pl.col("session_last_ts").eq_missing(last)
        & pl.col("session_close").eq_missing(close)
        & pl.col("session_exit_valid").eq_missing(exit_valid)
    )
    if not frame.select(correct.all()).item():
        raise RuntimeError(f"stale minute session close: {path}")
    return frame


def _feature_statistics(day_frame: pl.DataFrame) -> dict[str, Any]:
    valid = day_frame.filter(pl.col("feature_valid"))
    if valid.is_empty():
        return {
            "feature_counts": {name: 0 for name in MINUTE_FEATURE_COLUMNS},
            "feature_sums": {name: 0.0 for name in MINUTE_FEATURE_COLUMNS},
            "feature_sum_squares": {name: 0.0 for name in MINUTE_FEATURE_COLUMNS},
        }
    row = valid.select(
        *[
            pl.col(name).count().alias(f"{name}__count")
            for name in MINUTE_FEATURE_COLUMNS
        ],
        *[
            pl.col(name).cast(pl.Float64).sum().alias(f"{name}__sum")
            for name in MINUTE_FEATURE_COLUMNS
        ],
        *[
            (pl.col(name).cast(pl.Float64) ** 2).sum().alias(f"{name}__sum_square")
            for name in MINUTE_FEATURE_COLUMNS
        ],
    ).row(0, named=True)
    return {
        "feature_counts": {
            name: int(row[f"{name}__count"] or 0) for name in MINUTE_FEATURE_COLUMNS
        },
        "feature_sums": {
            name: float(row[f"{name}__sum"] or 0.0) for name in MINUTE_FEATURE_COLUMNS
        },
        "feature_sum_squares": {
            name: float(row[f"{name}__sum_square"] or 0.0)
            for name in MINUTE_FEATURE_COLUMNS
        },
    }


def _seed_path(root: Path, symbol: str) -> Path:
    # Same symbol contract as canonical_chunk_path. Never treat symbols as paths.
    if not isinstance(symbol, str) or not symbol.isalnum():
        raise RuntimeError("invalid minute symbol")
    return root / f"{symbol}_features.parquet"


def _seed_date(
    daily_stock_root: Path,
    *,
    benchmark: str,
    first_minute_date: date,
    expected: tuple | None,
) -> date:
    path = _seed_path(daily_stock_root, benchmark)
    if expected is None:
        raise RuntimeError(f"daily seed benchmark is missing: {path}")
    with _reader(path, expected) as stream:
        value = (
            pl.scan_parquet(stream)
            .select("date")
            .filter(pl.col("date") < pl.lit(first_minute_date))
            .max()
            .collect()
            .item()
        )
    if not isinstance(value, date):
        raise RuntimeError("daily source has no completed seed session")
    return value


def _load_seed_sessions(
    daily_stock_root: Path,
    *,
    symbols: list[str],
    seed_date: date,
    workers: int,
    seed_inputs: dict,
) -> pl.DataFrame:
    columns = ["date", "open", "max", "min", "close", "Trading_Volume"]

    def load_one(symbol: str) -> dict[str, Any]:
        path = _seed_path(daily_stock_root, symbol)
        if seed_inputs[symbol] is None:
            return {"symbol": symbol}
        with _reader(path, seed_inputs[symbol]) as stream:
            table = pq.read_table(
                stream,
                columns=columns,
                filters=[("date", "=", seed_date)],
            )
        if table.num_rows > 1:
            raise RuntimeError(f"duplicate daily seed: {symbol} on {seed_date}")
        if table.num_rows == 0:
            return {"symbol": symbol}
        values = table.to_pydict()
        return {
            "symbol": symbol,
            "Open": values["open"][0],
            "High": values["max"][0],
            "Low": values["min"][0],
            "Close": values["close"][0],
            "volume_shares": values["Trading_Volume"][0],
        }

    with ThreadPoolExecutor(max_workers=max(1, int(workers))) as executor:
        rows = list(executor.map(load_one, symbols))
    raw = pl.DataFrame(rows, infer_schema_length=None).with_columns(
        pl.lit(datetime.combine(seed_date, time(13, 30))).alias("ts"),
        (
            pl.col("Open").is_not_null()
            & pl.col("High").is_not_null()
            & pl.col("Low").is_not_null()
            & pl.col("Close").is_not_null()
            & pl.col("volume_shares").is_not_null()
        ).alias("source_volume_unit_valid"),
        pl.lit(True).alias("session_exit_valid"),
    )
    return summarize_minute_sessions_for_next_day(raw).with_columns(
        pl.lit(str(seed_date)).alias("_previous_trade_date")
    )


def _validate_partition_metadata(summary, schema):
    source = schema == SOURCE_SCHEMA_VERSION
    columns = (
        MINUTE_MICROSTRUCTURE_FEATURE_COLUMNS if source else MINUTE_FEATURE_COLUMNS
    )
    contract = (
        SOURCE_STATISTICS_CONTRACT if source else MINUTE_FEATURE_STATISTICS_CONTRACT
    )
    if (
        summary.get("schema_version") != schema
        or summary.get("status") != "ok"
        or summary.get("source") != "shioaji_kbars_1m"
        or summary.get("model_feature_columns") != list(columns)
        or summary.get("feature_statistics_contract") != contract
        or any(
            type(summary.get(k)) is not int or summary[k] < 0
            for k in (
                "rows",
                "symbols",
                "bars",
                "feature_valid_rows",
                "label_valid_rows",
            )
        )
        or min(summary["rows"], summary["symbols"], summary["bars"]) < 1
        or max(summary["feature_valid_rows"], summary["label_valid_rows"])
        > summary["rows"]
    ):
        raise RuntimeError("invalid minute partition schema, state or counts")
    for key in ("feature_counts", "feature_sums", "feature_sum_squares"):
        stats = summary.get(key)
        if not isinstance(stats, dict) or set(stats) != set(columns):
            raise RuntimeError(f"incomplete minute {key}")
        for value in stats.values():
            if (
                type(value) not in (int, float)
                or not math.isfinite(value)
                or (
                    key == "feature_counts"
                    and (
                        type(value) is not int or value != summary["feature_valid_rows"]
                    )
                )
                or (key == "feature_sum_squares" and value < 0)
            ):
                raise RuntimeError(f"invalid minute {key}")


def _check_footer(stream, summary: dict) -> None:
    """Check physical availability of every column used by MinuteDatasetIndex.load_day."""
    with pq.ParquetFile(stream) as file:
        schema = file.schema_arrow
        flags = {"feature_valid", "label_valid_1m", "session_exit_valid"}
        numeric = {
            *MINUTE_FEATURE_COLUMNS,
            "execution_open_next_1m",
            "exit_close_next_1m",
            "future_volume_shares_next_1m",
            "session_close",
        }
        if "symbol" not in schema.names or len(set(schema.names)) != len(schema.names):
            raise RuntimeError("invalid minute parquet columns")
        symbol = schema.field("symbol").type
        if pa.types.is_dictionary(symbol):
            symbol = symbol.value_type
        if (
            file.metadata.num_rows != summary["rows"]
            or not (pa.types.is_string(symbol) or pa.types.is_large_string(symbol))
            or not (flags | numeric | {"ts", "symbol"}) <= set(schema.names)
            or schema.field("ts").type != pa.timestamp("ns")
            or any(schema.field(k).type != pa.bool_() for k in flags)
            or any(
                not (
                    pa.types.is_floating(schema.field(k).type)
                    or pa.types.is_integer(schema.field(k).type)
                )
                for k in numeric
            )
        ):
            raise RuntimeError("unusable minute parquet footer")


def _partition_summary(
    source: dict, previous_sha256: str, output_sha256: str, metrics: dict
) -> dict:
    """Same inherited fields for both a new partition and an audited replay."""
    row = {
        **source,
        "schema_version": MINUTE_DATASET_SCHEMA_VERSION,
        "feature_statistics_contract": MINUTE_FEATURE_STATISTICS_CONTRACT,
        "developing_candle_contract": MINUTE_DEVELOPING_CANDLE_CONTRACT,
        "source_schema_version": SOURCE_SCHEMA_VERSION,
        "source_output_sha256": source["output_sha256"],
        "source_partition_summary_sha256": _input_sha256(source),
        "previous_sessions_sha256": previous_sha256,
        "model_feature_columns": list(MINUTE_FEATURE_COLUMNS),
        "output": f"trade_date={source['trade_date']}/data.parquet",
        "output_sha256": output_sha256,
        **metrics,
    }
    row.pop("partition_summary_sha256", None)
    row["partition_summary_sha256"] = _input_sha256(row)
    return row


def _reusable_partition(
    partition: Path,
    *,
    trade_date: str,
    source_summary: dict,
    previous_sha256: str,
    expected_files: tuple,
) -> dict[str, Any] | None:
    summary_path = partition / "summary.json"
    output = partition / "data.parquet"
    summary = _read_json(summary_path, expected=expected_files[1])
    signature = summary.pop("partition_summary_sha256", None)
    _validate_partition_metadata(summary, MINUTE_DATASET_SCHEMA_VERSION)
    if not (
        summary.get("trade_date") == trade_date
        and summary.get("schema_version") == MINUTE_DATASET_SCHEMA_VERSION
        and summary.get("source_schema_version") == SOURCE_SCHEMA_VERSION
        and all(
            isinstance(summary.get(k), str) and re.fullmatch("[0-9a-f]{64}", summary[k])
            for k in (
                "source_output_sha256",
                "source_partition_summary_sha256",
                "previous_sessions_sha256",
            )
        )
        and summary.get("developing_candle_contract")
        == MINUTE_DEVELOPING_CANDLE_CONTRACT
        and summary.get("output") == f"trade_date={trade_date}/data.parquet"
        and signature == _input_sha256(summary)
        and summary.get("output_sha256")
        == _sha256(output, expected=expected_files[0], footer=summary)
    ):
        raise RuntimeError(f"unverified minute partition: {partition}")
    if (
        summary["source_partition_summary_sha256"] != _input_sha256(source_summary)
        or summary["previous_sessions_sha256"] != previous_sha256
    ):
        return None
    keys = (
        "feature_counts",
        "feature_sums",
        "feature_sum_squares",
        "feature_valid_rows",
    )
    expected = _partition_summary(
        source_summary,
        previous_sha256,
        summary["output_sha256"],
        {k: summary[k] for k in keys},
    )
    if expected["partition_summary_sha256"] != signature:
        raise RuntimeError("minute output no longer matches its source summary")
    return expected


def _advance_completed_symbol_sessions(
    previous_sessions: pl.DataFrame,
    current_sessions: pl.DataFrame,
) -> pl.DataFrame:
    """Replace baselines only for symbols with a verified completed close."""

    completed = current_sessions.filter(pl.col("previous_session_valid"))
    if completed.is_empty():
        return previous_sessions
    completed_symbols = completed.select("symbol")
    retained = previous_sessions.join(completed_symbols, on="symbol", how="anti")
    return pl.concat([retained, completed], how="vertical").sort("symbol")


def _destination_manifest(
    source_manifest: dict[str, Any],
    source_digest: str,
    seed_date: date,
    output_summaries: list[dict[str, Any]],
    *,
    written_at: str,
) -> dict[str, Any]:
    dates = source_manifest["dates"]
    complete = len(output_summaries) == len(dates) and source_manifest["research_ready"]
    return {
        **source_manifest,
        "schema_version": MINUTE_DATASET_SCHEMA_VERSION,
        "feature_statistics_contract": MINUTE_FEATURE_STATISTICS_CONTRACT,
        "status": "research_ready" if complete else "research_subset",
        "research_ready": complete,
        "dates": dates[: len(output_summaries)],
        "partitions": output_summaries,
        "model_feature_columns": list(MINUTE_FEATURE_COLUMNS),
        "minute_microstructure_feature_columns": list(
            MINUTE_MICROSTRUCTURE_FEATURE_COLUMNS
        ),
        "developing_candle_feature_columns": list(
            MINUTE_DEVELOPING_CANDLE_FEATURE_COLUMNS
        ),
        "developing_candle_contract": MINUTE_DEVELOPING_CANDLE_CONTRACT,
        "developing_candle_seed_date": str(seed_date),
        "source_schema_version": SOURCE_SCHEMA_VERSION,
        "source_manifest_sha256": source_digest,
        "written_at_utc": written_at,
    }


def _session_inputs(
    root: Path, symbols: list[str]
) -> dict[str, tuple[int, ...] | None]:
    result = {}
    for symbol in symbols:
        path = _seed_path(root, symbol)
        try:
            result[symbol] = _stamp(path)
        except FileNotFoundError:
            result[symbol] = None
    return result


def main() -> None:
    args = parse_args()
    source_root = args.source_root.resolve()
    output_root = args.output_root.absolute()
    if output_root.resolve() != output_root:
        raise RuntimeError(
            "use the canonical output root, without symlinks or parent aliases"
        )
    daily_stock_root = args.daily_stock_root.resolve()
    for root in (source_root, daily_stock_root):
        if root.is_relative_to(output_root) or output_root.is_relative_to(root):
            raise RuntimeError("output root must not overlap input roots")
    output_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(output_root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        _private_directory(os.fstat(fd))
        if output_root.resolve() != output_root or not os.path.samestat(
            os.fstat(fd), output_root.lstat()
        ):
            raise RuntimeError("output root changed during acquisition")
        _sync_directory(output_root.parent)
        _upgrade(args, source_root, output_root, daily_stock_root, lock_fd=fd)
    finally:
        os.close(fd)


def _upgrade(
    args: argparse.Namespace,
    source_root: Path,
    output_root: Path,
    daily_stock_root: Path,
    *,
    lock_fd: int,
) -> None:
    named_root = output_root
    output_root = _FD_ROOT / str(lock_fd)

    def check_root():
        _private_directory(os.fstat(lock_fd))
        if named_root.resolve() != named_root or not os.path.samestat(
            os.fstat(lock_fd), named_root.lstat()
        ):
            raise RuntimeError("minute output root no longer owns its name")

    check_root()
    source_manifest_path = source_root / "manifest.json"
    observed = {source_manifest_path: _stamp(source_manifest_path)}
    digest = hashlib.sha256()
    source_manifest = _read_json(
        source_manifest_path, expected=observed[source_manifest_path], digest=digest
    )
    source_digest = digest.hexdigest()
    if source_manifest.get("schema_version") != SOURCE_SCHEMA_VERSION:
        raise RuntimeError("developing-candle upgrade requires schema-4 input")
    ready = source_manifest.get("research_ready")
    if (
        type(ready) is not bool
        or source_manifest.get("status")
        != ("research_ready" if ready else "research_subset")
        or source_manifest.get("feature_statistics_contract")
        != SOURCE_STATISTICS_CONTRACT
    ):
        raise RuntimeError(
            "schema-4 source status or statistics contract is inconsistent"
        )
    if (
        tuple(source_manifest.get("model_feature_columns", ()))
        != MINUTE_MICROSTRUCTURE_FEATURE_COLUMNS
    ):
        raise RuntimeError("schema-4 minute feature columns are incompatible")
    if (
        source_manifest.get("source") != "shioaji_kbars_1m"
        or source_manifest.get("decision_clock") != "completed_right_labelled_1m_bar"
        or source_manifest.get("execution_clock") != "next_1m_bar_open_proxy"
        or source_manifest.get("timezone", "Asia/Taipei") != "Asia/Taipei"
    ):
        raise RuntimeError("unexpected schema-4 source or clock contract")
    symbols = source_manifest.get("symbols")
    dates = source_manifest.get("dates")
    partitions = source_manifest.get("partitions")
    if (
        not all(isinstance(v, list) for v in (symbols, dates, partitions))
        or not symbols
        or not dates
        or len(partitions) != len(dates)
        or not all(isinstance(s, str) and s.isalnum() for s in symbols)
        or len(set(symbols)) != len(symbols)
    ):
        raise RuntimeError("source minute manifest is incomplete")
    if (
        not all(
            isinstance(day, str) and date.fromisoformat(day).isoformat() == day
            for day in dates
        )
        or dates != sorted(set(dates))
        or any(
            not isinstance(row, dict)
            or row.get("trade_date") != day
            or row.get("schema_version") != SOURCE_SCHEMA_VERSION
            for row, day in zip(partitions, dates, strict=True)
        )
    ):
        raise RuntimeError("inconsistent source minute calendar or partition schema")
    for row in partitions:
        _validate_partition_metadata(row, SOURCE_SCHEMA_VERSION)
    allowed = {"manifest.json", *(f"trade_date={day}" for day in dates)}
    for member in output_root.iterdir():
        if not args.resume:
            raise RuntimeError(
                f"output root already exists; inspect before --resume: {named_root}"
            )
        if not member.is_symlink():
            if member.name in allowed:
                continue
            # A crash can leave a partial staging area. It never supplies a
            # published partition and must not be automatically cleaned up.
            if (
                re.fullmatch(r"\.minute-v5-[a-z0-9_]{8}", member.name)
                and member.is_dir()
            ):
                contents = _private_names(member, member.lstat())
                for name in contents:
                    _stamp(member / name, private=True)
                if contents == {"manifest.json"} or contents <= {
                    "data.parquet",
                    "summary.json",
                }:
                    continue
        raise RuntimeError(f"unknown minute output member: {member.name}")

    maximum = len(partitions) if args.max_dates is None else max(0, args.max_dates)
    selected_partitions = partitions[:maximum]
    target = output_root / "manifest.json"
    existing = None
    published = []
    manifest_generation = _generation(target)

    def check_owner():
        check_root()
        if _generation(target) != manifest_generation:
            raise RuntimeError("minute manifest changed during upgrade")

    if manifest_generation is not None:
        existing = _read_json(
            target, expected=manifest_generation[:4] + manifest_generation[-1:]
        )
        published = existing.get("partitions")
        if (
            not isinstance(published, list)
            or existing.get("schema_version") != MINUTE_DATASET_SCHEMA_VERSION
            or existing.get("source_manifest_sha256") != source_digest
            or existing.get("dates") != dates[: len(published)]
            or len(published) > len(selected_partitions)
            or (
                len(published) < len(partitions)
                and (
                    existing.get("status") != "research_subset"
                    or existing.get("research_ready") is not False
                )
            )
        ):
            raise RuntimeError(
                "destination manifest differs; preserve it and use a fresh output root"
            )

    seed_inputs = _session_inputs(daily_stock_root, symbols)

    first_date = date.fromisoformat(dates[0])
    benchmark = "2330" if "2330" in symbols else symbols[0]
    seed_date = _seed_date(
        daily_stock_root,
        benchmark=benchmark,
        first_minute_date=first_date,
        expected=seed_inputs[benchmark],
    )
    if existing is not None:
        written = existing.get("written_at_utc")
        if not isinstance(written, str) or _input_sha256(existing) != _input_sha256(
            _destination_manifest(
                source_manifest, source_digest, seed_date, published, written_at=written
            )
        ):
            raise RuntimeError(
                "destination manifest metadata differs; use a fresh output root"
            )
    previous_sessions = _load_seed_sessions(
        daily_stock_root,
        symbols=symbols,
        seed_date=seed_date,
        workers=args.seed_workers,
        seed_inputs=seed_inputs,
    )
    print(
        f"[tw-minute-v5] seed_date={seed_date} "
        f"valid_symbols={previous_sessions['previous_session_valid'].sum()} "
        f"total_symbols={len(symbols)}",
        flush=True,
    )

    universe = set(symbols)
    output_summaries: list[dict[str, Any]] = []
    generations = {}
    for position, source_summary in enumerate(selected_partitions, start=1):
        trade_date = str(source_summary.get("trade_date", ""))
        source_path = _source_partition_path(source_root, source_summary)
        raw = _validated_bars(source_path, source_summary, observed, universe)
        current_sessions = summarize_minute_sessions_for_next_day(raw).with_columns(
            pl.lit(trade_date).alias("_previous_trade_date")
        )
        check_owner()
        partition = output_root / f"trade_date={trade_date}"
        previous_generation = _generation(partition)
        if previous_generation is not None and not args.resume:
            raise RuntimeError("unexpected minute partition appeared during build")
        previous_sha256 = _previous_sha256(previous_sessions)
        summary = None
        if previous_generation is not None:
            summary = _reusable_partition(
                partition,
                trade_date=trade_date,
                source_summary=source_summary,
                previous_sha256=previous_sha256,
                expected_files=previous_generation[4],
            )
            if _generation(partition) != previous_generation:
                raise RuntimeError(
                    f"minute partition changed during reuse: {trade_date}"
                )
        # A visible manifest commits its prefix. Never repair those members
        # in place, even if the payload is missing or predates the input keys.
        if position <= len(published) and (
            summary is None
            or _input_sha256(summary) != _input_sha256(published[position - 1])
        ):
            raise RuntimeError(
                f"published partition {trade_date} differs; use a fresh output root"
            )
        if summary is None:
            day_frame = add_developing_daily_candle_features(raw, previous_sessions)
            check_owner()
            staged = Path(tempfile.mkdtemp(prefix=".minute-v5-", dir=output_root))
            output = staged / "data.parquet"
            with _new_file(output, "xb") as handle:
                day_frame.write_parquet(
                    handle,
                    compression="zstd",
                    compression_level=7,
                    statistics=True,
                    row_group_size=128_000,
                )
                data_stamp = _sync_file(handle)
            summary = _partition_summary(
                source_summary,
                previous_sha256,
                _sha256(output, expected=data_stamp, footer=source_summary),
                {
                    "feature_valid_rows": int(day_frame["feature_valid"].sum()),
                    **_feature_statistics(day_frame),
                },
            )
            _validate_partition_metadata(summary, MINUTE_DATASET_SCHEMA_VERSION)
            summary_stamp = _stage_json(staged / "summary.json", summary)
            previous_generation = _publish(
                staged,
                partition,
                previous_generation,
                check_owner,
                written=(data_stamp, summary_stamp),
            )
            check_owner()
            action = "wrote"
        else:
            action = "reused"
        generations[partition] = previous_generation
        output_summaries.append(summary)
        previous_sessions = _advance_completed_symbol_sessions(
            previous_sessions, current_sessions
        )
        print(
            f"[tw-minute-v5] {action}={position}/{len(selected_partitions)} "
            f"date={trade_date} rows={raw.height} "
            f"valid={summary['feature_valid_rows']}",
            flush=True,
        )

    complete = len(selected_partitions) == len(partitions) and ready
    if complete and not any(s["feature_valid_rows"] for s in output_summaries):
        raise RuntimeError("no usable v5 sessions in a complete research dataset")

    def check_all():
        if (
            _session_inputs(daily_stock_root, symbols) != seed_inputs
            or _sha256(source_manifest_path, expected=observed[source_manifest_path])
            != source_digest
            or any(_stamp(path) != generation for path, generation in observed.items())
            or any(
                _generation(path) != generation
                for path, generation in generations.items()
            )
        ):
            raise RuntimeError(
                "upgrade inputs or outputs changed; inspect before reuse"
            )
        check_owner()

    check_owner()
    if existing is None or len(published) < len(selected_partitions):
        output_manifest = _destination_manifest(
            source_manifest,
            source_digest,
            seed_date,
            output_summaries,
            written_at=datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        )
        staged = (
            Path(tempfile.mkdtemp(prefix=".minute-v5-", dir=output_root))
            / "manifest.json"
        )
        manifest_stamp = _stage_json(staged, output_manifest)
        manifest_generation = _publish(
            staged, target, manifest_generation, check_all, written=manifest_stamp
        )
        check_owner()
        if existing is None:
            staged.parent.rmdir()
            os.fsync(lock_fd)
    check_all()
    print(
        f"[tw-minute-v5] complete={complete} dates={len(output_summaries)} "
        f"output={named_root}",
        flush=True,
    )


if __name__ == "__main__":
    main()
