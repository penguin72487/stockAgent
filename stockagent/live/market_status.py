from __future__ import annotations

import hashlib
import json
import math
import os
from concurrent.futures import ThreadPoolExecutor
from collections import OrderedDict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from pathlib import Path
from threading import RLock
from typing import Any
from zoneinfo import ZoneInfo

try:
    import pyarrow.parquet as pq
except Exception:  # pragma: no cover - optional fast metadata reader
    pq = None

from stockagent.live.market_config import LiveMarketConfig


FEATURE_SUFFIX = "_features.parquet"
TW_HOLIDAY_SCHEDULE_NAME = "twse_api_holidayschedule_holidayschedule.parquet"
TW_TRADING_DAY_MARKERS = ("開始交易", "最後交易")
TW_HOLIDAY_DATASET = "twse_api_holidayschedule_holidayschedule"
TW_HOLIDAY_SOURCE = "TWSE OpenAPI"
TW_ACTUAL_SESSION_NAME = "twse_taiex_ohlc.parquet"


def _read_verified_single_parquet_file(path: Path, *, columns: list[str]):
    """Read one already selected file without dataset discovery/import work.

    The callers retain their receipt SHA, exact file generation and row-level
    validation before a calendar decision can use this table.
    """
    with pq.ParquetFile(path) as source:
        return source.read(columns=columns)


@dataclass(slots=True)
class CheckpointInfo:
    fold_id: int | None
    path: Path
    mtime: str
    size_bytes: int
    fingerprint: str
    metrics_path: Path | None
    best_metric: str | None
    train_years: list[int]
    val_years: list[int]
    test_years: list[int]


@dataclass(slots=True)
class DataFreshness:
    parquet_root: Path | None
    last_data_date: str | None
    panel_date: str | None
    benchmark_date: str | None
    expected_latest_date: str | None
    fresh: bool
    reason: str | None
    scanned_files: int
    total_files: int
    sampled: bool


@dataclass(slots=True)
class MarketRuntimeStatus:
    cfg: LiveMarketConfig
    enabled: bool
    status: str
    checkpoint: CheckpointInfo | None
    data: DataFreshness
    market_open: bool
    market_open_reason: str | None
    config_fingerprint: str | None
    config_path: Path | None
    output_dir: Path | None


@dataclass(frozen=True, slots=True)
class TwStockDayDecision:
    # Actual sessions and scheduled sessions are deliberately different evidence.
    status: str  # actual_open, scheduled_open, closed, unknown
    reason: str

    @property
    def is_session(self) -> bool:
        return self.status in {"actual_open", "scheduled_open"}


def resolve_repo_path(value: str | Path | None, *, root: Path | None = None) -> Path | None:
    if value is None:
        return None
    path = Path(value)
    if path.is_absolute():
        return path
    base = root or Path.cwd()
    return base / path


def infer_market_type(cfg: LiveMarketConfig, parquet_root: str | Path | None = None) -> str:
    explicit = (cfg.market_type or "").strip().lower()
    if explicit:
        return explicit
    text = " ".join(str(part).lower() for part in (cfg.market, parquet_root or "", cfg.config_path))
    if "crypto" in text or "okx" in text or "bybit" in text:
        return "crypto"
    if "forex" in text or "fx" in text:
        return "forex"
    if "us" in text:
        return "us"
    if "tw" in text or "taiwan" in text:
        return "tw"
    return "generic"


def short_file_fingerprint(path: Path | None, *, chunk_bytes: int = 1024 * 1024) -> str | None:
    if path is None or not path.exists() or not path.is_file():
        return None
    h = hashlib.sha256()
    size = path.stat().st_size
    h.update(str(size).encode("ascii"))
    with path.open("rb") as handle:
        first = handle.read(chunk_bytes)
        h.update(first)
        if size > chunk_bytes:
            handle.seek(max(0, size - chunk_bytes))
            h.update(handle.read(chunk_bytes))
    return h.hexdigest()[:12]


def _mtime_iso(path: Path) -> str:
    return datetime.fromtimestamp(path.stat().st_mtime).astimezone().isoformat(timespec="seconds")


def _latest_checkpoint(output_dir: Path | None) -> tuple[int | None, Path] | None:
    if output_dir is None or not output_dir.exists():
        return None
    candidates: list[tuple[int, Path]] = []
    for path in output_dir.glob("fold_*/checkpoint_best.pt"):
        try:
            fold = int(path.parent.name.removeprefix("fold_"))
        except ValueError:
            continue
        candidates.append((fold, path))
    if not candidates:
        return None
    return sorted(candidates, key=lambda item: item[0])[-1]


def _read_json(path: Path) -> Any | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def _metric_line(metrics: dict[str, Any]) -> str | None:
    parts: list[str] = []
    if "best_val_loss" in metrics:
        try:
            parts.append(f"best_val_loss={float(metrics['best_val_loss']):.6g}")
        except Exception:
            pass
    for scope, key in (("val_metrics", "sharpe"), ("test_metrics", "sharpe"), ("test_metrics", "cumulative_return")):
        value = metrics.get(scope, {}).get(key) if isinstance(metrics.get(scope), dict) else None
        if value is None:
            continue
        label = f"{scope.removesuffix('_metrics')}_{key}"
        try:
            if key == "cumulative_return":
                parts.append(f"{label}={float(value):.2%}")
            else:
                parts.append(f"{label}={float(value):.3g}")
        except Exception:
            continue
    return " ".join(parts) if parts else None


def checkpoint_info(
    cfg: LiveMarketConfig,
    *,
    root: Path | None = None,
    output_dir: Path | None = None,
) -> CheckpointInfo | None:
    explicit = resolve_repo_path(cfg.checkpoint_path, root=root)
    fold_id: int | None = cfg.fold_id
    checkpoint: Path | None = None
    if explicit is not None:
        checkpoint = explicit if explicit.exists() else None
        if checkpoint is not None and fold_id is None:
            try:
                fold_id = int(checkpoint.parent.name.removeprefix("fold_"))
            except ValueError:
                fold_id = None
    elif fold_id is not None and output_dir is not None:
        candidate = output_dir / f"fold_{int(fold_id):02d}" / "checkpoint_best.pt"
        checkpoint = candidate if candidate.exists() else None
    else:
        latest = _latest_checkpoint(output_dir)
        if latest is not None:
            fold_id, checkpoint = latest
    if checkpoint is None:
        return None

    metrics_path = checkpoint.parent / "metrics.json"
    metrics_raw = _read_json(metrics_path)
    metrics = metrics_raw if isinstance(metrics_raw, dict) else {}
    return CheckpointInfo(
        fold_id=fold_id,
        path=checkpoint,
        mtime=_mtime_iso(checkpoint),
        size_bytes=int(checkpoint.stat().st_size),
        fingerprint=short_file_fingerprint(checkpoint) or "",
        metrics_path=metrics_path if metrics_path.exists() else None,
        best_metric=_metric_line(metrics),
        train_years=[int(x) for x in metrics.get("train_years", []) if isinstance(x, int)],
        val_years=[int(x) for x in metrics.get("val_years", []) if isinstance(x, int)],
        test_years=[int(x) for x in metrics.get("test_years", []) if isinstance(x, int)],
    )


def _feature_path(root: Path, symbol: str | None) -> Path | None:
    from stockagent.data.partitioned_parquet import logical_name, resolve_source
    if not symbol:
        return None
    direct = resolve_source(root / f"{symbol}{FEATURE_SUFFIX}")
    if direct.is_file():
        return direct
    normalized = str(symbol).replace(".", "").replace("-", "").replace("_", "")
    for path in _feature_files(root):
        candidate = logical_name(path).removesuffix(FEATURE_SUFFIX).replace(".", "").replace("-", "").replace("_", "")
        if candidate.upper() == normalized.upper():
            return path
    return None


def _date_to_text(value: Any, *, date_only: bool = True) -> str | None:
    if value is None:
        return None
    text = str(value)
    if not text or text.lower() in {"none", "nat"}:
        return None
    text = text.replace("T", " ")
    if date_only:
        return text[:10]
    if "." in text:
        text = text.split(".", 1)[0]
    return text[:19]


def _max_date_from_parquet_uncached(path: Path, *, date_only: bool = True) -> str | None:
    if pq is not None:
        try:
            meta = pq.ParquetFile(path).metadata
            date_idx: int | None = None
            schema = meta.schema
            for idx in range(schema.num_columns):
                if schema.column(idx).name == "date":
                    date_idx = idx
                    break
            if date_idx is not None:
                best: Any | None = None
                for row_group_idx in range(meta.num_row_groups):
                    stats = meta.row_group(row_group_idx).column(date_idx).statistics
                    if stats is None or stats.max is None:
                        continue
                    best = stats.max if best is None or str(stats.max) > str(best) else best
                parsed = _date_to_text(best, date_only=date_only)
                if parsed:
                    return parsed
        except Exception:
            pass
    try:
        import polars as pl

        value = pl.scan_parquet(path).select(pl.col("date").max().alias("max_date")).collect().item()
        return _date_to_text(value, date_only=date_only)
    except Exception:
        return None


def _file_identity(path: Path) -> tuple[int, ...]:
    stat = path.stat()
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


class _UncacheableParquetDate(ValueError):
    """A failed or concurrently changing read must not become a cache hit."""


@lru_cache(maxsize=512)
def _max_date_from_parquet_cached(
    path_text: str, date_only: bool, identity: tuple[int, ...],
) -> str:
    path = Path(path_text)
    value = _max_date_from_parquet_uncached(path, date_only=date_only)
    if value is None or _file_identity(path) != identity:
        raise _UncacheableParquetDate("parquet date unavailable or source changed during read")
    return value


def _max_date_from_parquet(path: Path, *, date_only: bool = True) -> str | None:
    # Cache only an immutable scalar bound to the actual file identity. The
    # expected session/market clock is still recomputed on every status check;
    # this is not the display TTL cache and cannot make yesterday's file fresh.
    from stockagent.data.partitioned_parquet import MANIFEST_SUFFIX, ParquetSource, resolve_source
    requested = Path(path)
    for _ in range(2):
        try:
            path = resolve_source(requested)
            if path.name.endswith(MANIFEST_SUFFIX):
                # Every immutable member is byte-verified before even a scalar
                # date-cache hit. A recent last-year footer cannot certify a
                # missing/corrupt older partition. Reuse metadata, not old proofs.
                with ParquetSource(path) as source:
                    dates = [_max_date_from_parquet_cached(str(member), date_only, _file_identity(member))
                             for member in source.members]
                    if not dates or any(value is None for value in dates):
                        return None
                    source.verify()
                    if resolve_source(requested).resolve() != source.path:
                        raise _UncacheableParquetDate("Parquet ABI changed during date read")
                    return max(dates)
            identity = _file_identity(path)
            value = _max_date_from_parquet_cached(str(path.absolute()), date_only, identity)
            if _file_identity(path) == identity:
                return value
        except (_UncacheableParquetDate, OSError, ValueError, KeyError, TypeError):
            continue
    return None


@lru_cache(maxsize=64)
def _feature_files_cached(root_text: str, identity: tuple[int, ...]) -> tuple[Path, ...]:
    from stockagent.data.partitioned_parquet import discover_sources
    root = Path(root_text)
    try:
        paths = tuple(discover_sources(root, f"*{FEATURE_SUFFIX}"))
    except ValueError as exc:
        raise OSError("ambiguous feature source inventory") from exc
    if _file_identity(root) != identity:
        raise OSError("feature directory changed during inventory read")
    return paths


def _feature_files(root: Path) -> tuple[Path, ...]:
    # The directory identity binds names only, never the contents/freshness of
    # a feature file. Appends inside an existing file are checked by the
    # per-file date identity; add/remove/rename invalidates this inventory.
    for _ in range(2):
        try:
            identity = _file_identity(root)
            paths = _feature_files_cached(str(root.absolute()), identity)
            if _file_identity(root) == identity:
                return paths
        except OSError:
            continue
    raise OSError("feature inventory is unavailable or changing")


_DATA_LOCATOR_CACHE: OrderedDict[str, tuple[dict[Path, tuple[int, ...]], tuple[Any, Any]]] = OrderedDict()
_DATA_LOCATOR_LOCK = RLock()


def _validated_data_locator(config_path: str | Path) -> tuple[Any, Any]:
    """Reuse immutable data-location scalars, not a mutable/stale runtime status.

    The canonical loader validates all values and records the entire inherited
    source graph. Parent edits, replacements, deletions and invalid configs all
    invalidate reuse. The decision clock and data files are checked separately
    on every call; no display TTL participates in the opening gate.
    """
    from stockagent.config import load_config

    path = Path(config_path).expanduser()
    if not path.is_absolute():
        path = path.resolve()
    key = str(path)
    with _DATA_LOCATOR_LOCK:
        cached = _DATA_LOCATOR_CACHE.get(key)
        if cached is not None:
            sources, locator = cached
            try:
                unchanged = all(_file_identity(source) == signature for source, signature in sources.items())
            except OSError:
                unchanged = False
            if unchanged:
                _DATA_LOCATOR_CACHE.move_to_end(key)
                return locator
            del _DATA_LOCATOR_CACHE[key]
    sources: dict[Path, tuple[int, ...]] = {}
    config = load_config(path, source_signatures=sources)
    if not sources or any(_file_identity(source) != signature for source, signature in sources.items()):
        raise ValueError("config source changed during data-location validation")
    locator = (config.data.parquet_root, config.data.benchmark_name)
    with _DATA_LOCATOR_LOCK:
        _DATA_LOCATOR_CACHE[key] = (sources, locator)
        _DATA_LOCATOR_CACHE.move_to_end(key)
        while len(_DATA_LOCATOR_CACHE) > 64:
            _DATA_LOCATOR_CACHE.popitem(last=False)
    return locator


def _parse_datetime_text(value: str, tz: ZoneInfo) -> datetime | None:
    text = str(value or "").replace("T", " ").strip()
    if not text:
        return None
    for fmt, size in (("%Y-%m-%d %H:%M:%S", 19), ("%Y-%m-%d %H:%M", 16), ("%Y-%m-%d", 10)):
        try:
            parsed = datetime.strptime(text[:size], fmt)
            return parsed.replace(tzinfo=tz)
        except Exception:
            continue
    return None


def _parse_hhmm(value: str | None, default: time) -> time:
    if not value:
        return default
    hour, minute = str(value).split(":", 1)
    return time(hour=int(hour), minute=int(minute[:2]))


def _nth_weekday(year: int, month: int, weekday: int, nth: int) -> date:
    cur = date(year, month, 1)
    while cur.weekday() != weekday:
        cur += timedelta(days=1)
    return cur + timedelta(days=7 * (nth - 1))


def _last_weekday(year: int, month: int, weekday: int) -> date:
    cur = date(year, month + 1, 1) - timedelta(days=1) if month < 12 else date(year, 12, 31)
    while cur.weekday() != weekday:
        cur -= timedelta(days=1)
    return cur


def _observed(day: date) -> date:
    if day.weekday() == 5:
        return day - timedelta(days=1)
    if day.weekday() == 6:
        return day + timedelta(days=1)
    return day


def _easter(year: int) -> date:
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _us_market_holidays(year: int) -> set[date]:
    holidays = {
        _observed(date(year, 1, 1)),
        _nth_weekday(year, 1, 0, 3),
        _nth_weekday(year, 2, 0, 3),
        _easter(year) - timedelta(days=2),
        _last_weekday(year, 5, 0),
        _observed(date(year, 6, 19)),
        _observed(date(year, 7, 4)),
        _nth_weekday(year, 9, 0, 1),
        _nth_weekday(year, 11, 3, 4),
        _observed(date(year, 12, 25)),
    }
    return {day for day in holidays if day.year == year}


def _tw_holiday_schedule_path(parquet_root: Path | None) -> Path | None:
    if parquet_root is None:
        return None
    candidates = (
        parquet_root / TW_HOLIDAY_SCHEDULE_NAME,
        parquet_root.parent / TW_HOLIDAY_SCHEDULE_NAME,
    )
    return next((path for path in candidates if path.is_file()), None)


def _tw_public_root(parquet_root: Path | None) -> Path | None:
    if parquet_root is None:
        return None
    return parquet_root.parent if parquet_root.name == "stocks" else parquet_root


def _parse_roc_calendar_date(value: object) -> date | None:
    text = str(value or "").strip()
    if not text.isdigit() or len(text) not in {7, 8}:
        return None
    try:
        roc_year = int(text[:-4])
        return date(roc_year + 1911, int(text[-4:-2]), int(text[-2:]))
    except ValueError:
        return None


@lru_cache(maxsize=16)
def _verified_tw_exchange_schedule_cached(
    path_text: str,
    size_bytes: int,
    mtime_ns: int,
    device: int,
    inode: int,
    year: int,
) -> tuple[tuple[tuple[date, tuple[str, ...]], ...], str]:
    """Validate the latest official year snapshot for stock-session gates."""

    path = Path(path_text)
    required = {
        "Name",
        "Date",
        "_dataset",
        "_source",
        "_as_of_date",
    }
    rows: list[dict[str, object]] = []
    if pq is not None:
        try:
            schema = set(pq.read_schema(path).names)
            if not required.issubset(schema):
                raise ValueError("official holiday schedule provenance columns are missing")
            table = _read_verified_single_parquet_file(path, columns=sorted(required))
            rows = table.to_pylist()
        except Exception as exc:
            raise ValueError(f"official holiday schedule is unreadable: {exc}") from exc
    else:
        try:
            import polars as pl

            frame = pl.read_parquet(path, columns=sorted(required))
            rows = frame.to_dicts()
        except Exception as exc:
            raise ValueError(f"official holiday schedule is unreadable: {exc}") from exc

    snapshots: dict[str, dict[date, set[str]]] = {}
    as_of_dates: set[str] = set()
    for row in rows:
        if str(row.get("_dataset") or "") != TW_HOLIDAY_DATASET:
            raise ValueError("official holiday schedule dataset provenance mismatch")
        if str(row.get("_source") or "") != TW_HOLIDAY_SOURCE:
            raise ValueError("official holiday schedule source provenance mismatch")
        as_of = str(row.get("_as_of_date") or "")[:10]
        try:
            date.fromisoformat(as_of)
        except ValueError as exc:
            raise ValueError("official holiday schedule has invalid as-of dates") from exc
        day = _parse_roc_calendar_date(row.get("Date"))
        if day is None:
            raise ValueError("official holiday schedule has an invalid event date")
        if day.year != int(year):
            continue
        as_of_dates.add(as_of)
        name = str(row.get("Name") or "").strip()
        if not name:
            raise ValueError("official holiday schedule has an empty event name")
        snapshots.setdefault(as_of, {}).setdefault(day, set()).add(name)

    # The append-only feed rolls to the following year before December ends.
    # Select the latest snapshot of the requested event year; a newly published
    # next-year calendar cannot remove this year's still-authoritative schedule.
    # Within that year, later corrections still replace older event markers.
    as_of = max(as_of_dates) if as_of_dates else ""
    names_by_day = snapshots.get(as_of, {})
    if not names_by_day:
        raise ValueError(f"official holiday schedule has no rows for {year}")
    previous_max = max(
        (len(events) for snapshot, events in snapshots.items() if snapshot < as_of),
        default=0,
    )
    if previous_max >= 4 and len(names_by_day) * 4 < previous_max * 3:
        raise ValueError("latest official holiday snapshot is unexpectedly incomplete")
    stat = path.stat()
    if (stat.st_size, stat.st_mtime_ns, stat.st_dev, stat.st_ino) != (
        size_bytes, mtime_ns, device, inode,
    ):
        raise ValueError("official holiday schedule changed during verification")
    return (
        tuple(
            (day, tuple(sorted(names)))
            for day, names in sorted(names_by_day.items())
        ),
        as_of,
    )


def tw_actual_session_receipt_inputs(summary: Any) -> dict[str, Any]:
    """Exact receipt inputs shared by session verification and feature proofs.

    Collection timestamps and report paths do not certify a non-session.
    Keep the verifier on this projection so its feature dependency cannot
    silently omit a newly consumed receipt field.
    """
    if not isinstance(summary, dict):
        raise ValueError("TAIEX actual-session receipt is not an object")
    receipt = summary.get("output_receipt") or {}
    if not isinstance(receipt, dict):
        raise ValueError("TAIEX actual-session output receipt is not an object")
    projected = {
        **{name: summary.get(name) for name in (
            "dataset", "source", "source_product", "coverage_complete",
            "replacement_promoted", "failed_count", "unresolved_month_count",
            "effective_start_date", "effective_end_date", "output_rows",
        )},
        "output_receipt": {name: receipt.get(name) for name in ("size", "sha256")},
    }
    if "source_byte_lineage" in receipt:
        projected["output_receipt"]["source_byte_lineage"] = receipt["source_byte_lineage"]
    return projected


@lru_cache(maxsize=8)
def _verified_tw_actual_sessions_cached(
    path_text: str,
    path_size: int,
    path_mtime_ns: int,
    path_device: int,
    path_inode: int,
    path_ctime_ns: int,
    summary_text: str,
    summary_size: int,
    summary_mtime_ns: int,
    summary_device: int,
    summary_inode: int,
    summary_ctime_ns: int,
) -> tuple[frozenset[date], date, date, date]:
    """Verify the immutable byte receipt before using absence as closure proof."""

    path = Path(path_text)
    summary_path = Path(summary_text)
    summary = tw_actual_session_receipt_inputs(
        json.loads(summary_path.read_text(encoding="utf-8"))
    )
    receipt = summary.get("output_receipt") or {}
    if (
        summary.get("dataset") != "twse_taiex_ohlc"
        or summary.get("source") != "TWSE"
        or summary.get("source_product") != "indicesReport/MI_5MINS_HIST"
        or summary.get("coverage_complete") is not True
        or summary.get("replacement_promoted") is not True
        or int(summary.get("failed_count", -1)) != 0
        or int(summary.get("unresolved_month_count", -1)) != 0
        or int(receipt.get("size", -1)) != path_size
        or hashlib.sha256(path.read_bytes()).hexdigest() != receipt.get("sha256")
    ):
        raise ValueError("TAIEX actual-session receipt is incomplete or mismatched")
    path_stat = path.stat()
    summary_stat = summary_path.stat()
    if (
        (path_stat.st_size, path_stat.st_mtime_ns, path_stat.st_dev, path_stat.st_ino, path_stat.st_ctime_ns)
        != (path_size, path_mtime_ns, path_device, path_inode, path_ctime_ns)
        or (summary_stat.st_size, summary_stat.st_mtime_ns, summary_stat.st_dev, summary_stat.st_ino, summary_stat.st_ctime_ns)
        != (summary_size, summary_mtime_ns, summary_device, summary_inode, summary_ctime_ns)
    ):
        raise ValueError("TAIEX actual-session files changed during verification")
    if pq is None:
        raise ValueError("pyarrow is required to verify TAIEX actual sessions")
    columns = ["date", "opening_index", "highest_index", "lowest_index", "closing_index"]
    from stockagent.data.parquet_lineage import ParquetLineage
    from stockagent.data.partitioned_parquet import is_partition_manifest
    lineage = ParquetLineage(path) if is_partition_manifest(path) or "source_byte_lineage" in receipt else None
    if lineage is not None and receipt.get("source_byte_lineage") != lineage.identity:
        raise ValueError("TAIEX actual-session partition lineage disagrees with its receipt")
    rows = (lineage.source.read(columns=columns) if lineage is not None
            else _read_verified_single_parquet_file(path, columns=columns)).to_pylist()
    sessions: set[date] = set()
    for row in rows:
        day = row["date"]
        if isinstance(day, datetime):
            day = day.date()
        if not isinstance(day, date) or day in sessions:
            raise ValueError("TAIEX actual-session dates are invalid or duplicated")
        values = [float(row[key]) for key in columns[1:]]
        if not all(math.isfinite(value) and value > 0 for value in values):
            raise ValueError("TAIEX actual-session OHLC is invalid")
        if values[1] < max(values[0], values[2], values[3]) or values[2] > min(values[0], values[1], values[3]):
            raise ValueError("TAIEX actual-session OHLC bounds are invalid")
        sessions.add(day)
    start = date.fromisoformat(str(summary["effective_start_date"])[:10])
    end = date.fromisoformat(str(summary["effective_end_date"])[:10])
    last_observed = max(sessions, default=date.min)
    if (
        not sessions
        or len(sessions) != int(summary.get("output_rows", -1))
        or min(sessions) != start
        or last_observed > end
    ):
        raise ValueError("TAIEX actual-session range or row count is invalid")
    path_stat = path.stat()
    summary_stat = summary_path.stat()
    if (
        (path_stat.st_size, path_stat.st_mtime_ns, path_stat.st_dev, path_stat.st_ino, path_stat.st_ctime_ns)
        != (path_size, path_mtime_ns, path_device, path_inode, path_ctime_ns)
        or (summary_stat.st_size, summary_stat.st_mtime_ns, summary_stat.st_dev, summary_stat.st_ino, summary_stat.st_ctime_ns)
        != (summary_size, summary_mtime_ns, summary_device, summary_inode, summary_ctime_ns)
    ):
        raise ValueError("TAIEX actual-session files changed during verification")
    if lineage is not None:
        lineage.verify()
    return frozenset(sessions), start, end, last_observed


def tw_stock_day_decision(
    day: date,
    holidays: tuple[str, ...] = (),
    *,
    parquet_root: Path | None,
    observed: datetime | None = None,
) -> TwStockDayDecision:
    """Classify an actual/scheduled stock session, closure, or missing evidence.

    Only a receipt-verified completed historical range proves a day *had no*
    session. Current/future weekdays use the latest official TWSE schedule;
    a missing calendar remains unknown, not a fabricated trading day.
    """

    if day.isoformat() in holidays:
        return TwStockDayDecision("closed", f"{day.isoformat()} is a configured market holiday")
    local_now = observed.astimezone(ZoneInfo("Asia/Taipei")) if observed else datetime.now(ZoneInfo("Asia/Taipei"))
    public_root = _tw_public_root(parquet_root)
    unobserved_archive_tail = False
    if public_root is not None:
        logical_path = public_root / TW_ACTUAL_SESSION_NAME
        summary_path = logical_path.with_suffix(".summary.json")
        if summary_path.is_file():
            try:
                from stockagent.data.partitioned_parquet import resolve_source, is_partition_manifest
                from stockagent.data.parquet_lineage import ParquetLineage
                path = resolve_source(logical_path)
                actual = None
                if path.is_file():
                    # Verify current member generations on cache hits too. An
                    # unchanged manifest cannot conceal changed/missing parts.
                    if is_partition_manifest(path):
                        ParquetLineage(path).verify()
                    path_stat = path.stat()
                    summary_stat = summary_path.stat()
                    actual = _verified_tw_actual_sessions_cached(
                        str(path.resolve()), path_stat.st_size, path_stat.st_mtime_ns,
                        path_stat.st_dev, path_stat.st_ino, path_stat.st_ctime_ns,
                        str(summary_path.resolve()), summary_stat.st_size, summary_stat.st_mtime_ns,
                        summary_stat.st_dev, summary_stat.st_ino, summary_stat.st_ctime_ns,
                    )
            except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                if day < local_now.date():
                    return TwStockDayDecision("unknown", f"TAIEX actual-session calendar is unverified: {exc}")
            else:
                if actual is not None:
                    sessions, start, end, last_observed = actual
                    if day in sessions and day <= local_now.date():
                        return TwStockDayDecision("actual_open", "receipt-verified TWSE TAIEX actual session")
                    if start <= day <= end and day < local_now.date():
                        if day <= last_observed:
                            return TwStockDayDecision("closed", "receipt-verified TWSE TAIEX historical non-session")
                        # The requested end is not the last actual observation.
                        # At the tail, an incomplete but valid month can still
                        # contain yesterday's last print. Only the official
                        # schedule may independently prove closure here.
                        unobserved_archive_tail = True

    path = _tw_holiday_schedule_path(parquet_root)
    if path is None:
        if day.weekday() >= 5:
            return TwStockDayDecision("closed", f"{day.isoformat()} is a weekend")
        return TwStockDayDecision("unknown", "official TWSE holiday schedule is missing")
    try:
        stat = path.stat()
        rows, as_of = _verified_tw_exchange_schedule_cached(
            str(path.resolve()), stat.st_size, stat.st_mtime_ns,
            stat.st_dev, stat.st_ino, day.year,
        )
    except (OSError, ValueError) as exc:
        return TwStockDayDecision("unknown", f"official TWSE holiday schedule is unverified: {exc}")
    if date.fromisoformat(as_of) > local_now.date():
        if day.weekday() >= 5:
            return TwStockDayDecision("closed", f"{day.isoformat()} is a weekend")
        return TwStockDayDecision("unknown", "official TWSE schedule snapshot is newer than observation time")
    names = dict(rows).get(day, ())
    markers = [name for name in names if any(marker in name for marker in TW_TRADING_DAY_MARKERS)]
    if markers and len(markers) != len(names):
        return TwStockDayDecision("unknown", "official TWSE holiday schedule has conflicting open/closed events")
    if names and not markers:
        return TwStockDayDecision("closed", f"official TWSE schedule as-of {as_of}: {', '.join(names)}")
    if day.weekday() >= 5 and not markers:
        return TwStockDayDecision("closed", f"official TWSE schedule as-of {as_of}: {day.isoformat()} is a weekend")
    scheduled = ', '.join(markers) if markers else 'ordinary weekday session'
    detail = f"official TWSE schedule as-of {as_of}: {scheduled}"
    if unobserved_archive_tail:
        return TwStockDayDecision("unknown", f"scheduled session missing from TAIEX archive tail; {detail}")
    return TwStockDayDecision("scheduled_open", detail)


def tw_stock_clearing_day_closed(day: date, *, parquet_root: Path) -> bool:
    """Require calendar evidence before closing a settlement-report date."""
    if tw_stock_day_decision(day, parquet_root=parquet_root).status != "closed":
        return False
    path = _tw_holiday_schedule_path(parquet_root)
    if path is None:
        return False
    try:
        stat = path.stat()
        rows, as_of = _verified_tw_exchange_schedule_cached(
            str(path.resolve()), stat.st_size, stat.st_mtime_ns, stat.st_dev, stat.st_ino, day.year,
        )
    except (OSError, ValueError):
        return False
    if date.fromisoformat(as_of) > datetime.now(ZoneInfo("Asia/Taipei")).date():
        return False
    events = dict(rows).get(day, ())
    if any("僅辦理" in name and any(word in name for word in ("結算", "交割")) for name in events):
        return False
    return bool(events) or day.weekday() >= 5


def verified_tw_stock_session_day(
    day: date,
    holidays: tuple[str, ...] = (),
    *,
    parquet_root: Path | None,
) -> tuple[bool, str]:
    """Return a fail-closed TWSE/TPEx stock-session decision with evidence."""
    decision = tw_stock_day_decision(day, holidays, parquet_root=parquet_root)
    return decision.is_session, decision.reason


def tw_stock_preopen_session_pair(
    observed: datetime, *, parquet_root: Path,
) -> tuple[date, date] | None:
    """Verify the upcoming cash session and its last completed cash session.

    A missing historical receipt is not a holiday. Stop at the first date
    that isn't proved closed; never silently fall back to an older anchor.
    This is a market-calendar decision, independent of the UI's rollover.
    """
    local = observed.astimezone(ZoneInfo("Asia/Taipei"))
    session = local.date()
    if not tw_stock_day_decision(session, parquet_root=parquet_root, observed=local).is_session:
        return None
    for offset in range(1, 41):
        candidate = session - timedelta(days=offset)
        prior = tw_stock_day_decision(candidate, parquet_root=parquet_root, observed=local)
        if prior.status == "actual_open":
            return session, candidate
        if prior.status != "closed":
            return None
    return None


def is_trading_day(
    market_type: str,
    day: date,
    holidays: tuple[str, ...] = (),
    *,
    parquet_root: Path | None = None,
) -> bool:
    kind = market_type.lower()
    if kind == "crypto":
        return True
    if kind in {"tw", "taiwan"}:
        root = parquet_root or Path(__file__).resolve().parents[2] / "data_tw_public"
        return tw_stock_day_decision(day, holidays, parquet_root=root).is_session
    if day.weekday() >= 5:
        return False
    if day.isoformat() in set(holidays):
        return False
    if kind == "us" and day in _us_market_holidays(day.year):
        return False
    return True


def expected_latest_data_date(
    cfg: LiveMarketConfig,
    *,
    market_type: str,
    now: datetime | None = None,
    parquet_root: Path | None = None,
) -> str | None:
    kind = market_type.lower()
    if kind == "crypto":
        return None
    tz = ZoneInfo(cfg.timezone or "Asia/Taipei")
    local_now = now.astimezone(tz) if now is not None else datetime.now(tz)
    ready = _parse_hhmm(cfg.data_ready_time, time(hour=18, minute=0))
    candidate = local_now.date()
    if local_now.time() < ready:
        candidate -= timedelta(days=1)
    for _ in range(370):
        if kind in {"tw", "taiwan"}:
            root = parquet_root or Path(__file__).resolve().parents[2] / "data_tw_public"
            decision = tw_stock_day_decision(candidate, cfg.holidays, parquet_root=root, observed=local_now)
            if decision.status == "unknown":
                return None
            if decision.is_session:
                return candidate.isoformat()
        elif is_trading_day(kind, candidate, cfg.holidays, parquet_root=parquet_root):
            return candidate.isoformat()
        candidate -= timedelta(days=1)
    return None


def market_is_open(
    cfg: LiveMarketConfig,
    *,
    market_type: str,
    now: datetime | None = None,
    parquet_root: Path | None = None,
) -> tuple[bool, str | None]:
    kind = market_type.lower()
    if kind == "crypto":
        return True, None
    tz = ZoneInfo(cfg.timezone or "Asia/Taipei")
    local_now = now.astimezone(tz) if now is not None else datetime.now(tz)
    if kind in {"tw", "taiwan"}:
        root = parquet_root or Path(__file__).resolve().parents[2] / "data_tw_public"
        decision = tw_stock_day_decision(local_now.date(), cfg.holidays, parquet_root=root, observed=local_now)
        if decision.status == "unknown":
            return False, f"market calendar unverified: {decision.reason}"
        if not decision.is_session:
            return False, f"{local_now.date().isoformat()} is not a trading day"
    elif not is_trading_day(kind, local_now.date(), cfg.holidays, parquet_root=parquet_root):
        return False, f"{local_now.date().isoformat()} is not a trading day"
    if kind == "forex":
        return True, None
    open_t = _parse_hhmm(cfg.open_time, time(hour=9, minute=0))
    close_t = _parse_hhmm(cfg.close_time, time(hour=16, minute=0))
    if open_t <= local_now.time() <= close_t:
        return True, None
    return False, f"market closed at {local_now.strftime('%Y-%m-%d %H:%M %Z')}"


def data_freshness(
    cfg: LiveMarketConfig,
    *,
    root: Path | None = None,
    now: datetime | None = None,
) -> DataFreshness:
    # Loading the training config pulls in the tensor backtest stack.  Keep that
    # dependency out of lightweight market-calendar/scheduler imports; boot and
    # historical collectors only pay the cost when freshness is actually read.
    config_path = resolve_repo_path(cfg.config_path, root=root)
    parquet_root: Path | None = None
    benchmark_name: str | None = None
    try:
        data_root, benchmark_name = _validated_data_locator(config_path or cfg.config_path)
        parquet_root = resolve_repo_path(data_root, root=root)
    except Exception:
        return DataFreshness(None, None, None, None, None, False, "config load failed", 0, 0, False)

    if parquet_root is None or not parquet_root.exists():
        return DataFreshness(parquet_root, None, None, None, None, False, "parquet root missing", 0, 0, False)

    market_type = infer_market_type(cfg, parquet_root)
    crypto_intraday = market_type.lower() == "crypto"
    try:
        feature_files = _feature_files(parquet_root)
        benchmark_path = _feature_path(parquet_root, benchmark_name)
    except (OSError, ValueError):
        return DataFreshness(parquet_root, None, None, None, None, False, "feature inventory unavailable", 0, 0, False)
    total_files = len(feature_files)
    # Daily canonical pipelines certify the whole data layer before promotion.
    # Runtime freshness therefore follows the configured benchmark/session
    # anchor instead of stat/read-scanning thousands of symbol files on every
    # Discord command. Intraday feeds still scan their configured sample because
    # they do not have one daily close anchor.
    if not crypto_intraday and benchmark_path is not None:
        selected = [benchmark_path]
        sampled = total_files > 1
    else:
        selected = list(feature_files)
        sampled = False
        limit = max(0, int(cfg.freshness_scan_limit))
        if limit > 0 and len(selected) > limit:
            sampled = True
            selected = sorted(
                selected,
                key=lambda path: path.stat().st_mtime,
                reverse=True,
            )[:limit]
        if benchmark_path is not None and benchmark_path not in selected:
            selected.append(benchmark_path)

    date_only = not crypto_intraday
    if len(selected) > 1:
        try:
            workers = max(1, int(os.getenv("STOCKAGENT_FRESHNESS_WORKERS", "16") or "16"))
        except Exception:
            workers = 16
        with ThreadPoolExecutor(max_workers=min(workers, len(selected))) as executor:
            max_dates = list(executor.map(lambda path: _max_date_from_parquet(path, date_only=date_only), selected))
    else:
        max_dates = [_max_date_from_parquet(path, date_only=date_only) for path in selected]

    last_data_date: str | None = None
    for max_date in max_dates:
        if max_date and (last_data_date is None or max_date > last_data_date):
            last_data_date = max_date
    dates_by_path = dict(zip(selected, max_dates))
    benchmark_date = dates_by_path.get(benchmark_path) if benchmark_path is not None else None
    panel_date = last_data_date
    expected = expected_latest_data_date(
        cfg,
        market_type=market_type,
        now=now,
        parquet_root=parquet_root,
    )

    fresh = False
    reason: str | None = None
    if last_data_date is None:
        reason = "no dated parquet rows found"
    elif market_type == "crypto":
        tz = ZoneInfo(cfg.timezone or "UTC")
        local_now = now.astimezone(tz) if now is not None else datetime.now(tz)
        latest_dt = _parse_datetime_text(last_data_date, tz)
        if cfg.freshness_max_lag_minutes is not None and latest_dt is not None:
            age_minutes = max(0.0, (local_now - latest_dt).total_seconds() / 60.0)
            fresh = age_minutes <= max(0, int(cfg.freshness_max_lag_minutes))
            if not fresh:
                reason = f"latest data {last_data_date} is {age_minutes:.1f} minutes old"
        else:
            try:
                age_days = (local_now.date() - date.fromisoformat(last_data_date[:10])).days
            except Exception:
                age_days = 9999
            fresh = age_days <= max(0, int(cfg.freshness_max_lag_days))
            if not fresh:
                reason = f"latest data {last_data_date} is {age_days} days old"
    elif expected is not None:
        benchmark_fresh = benchmark_date is None or benchmark_date >= expected
        fresh = last_data_date >= expected and benchmark_fresh
        if not fresh:
            if last_data_date < expected:
                reason = f"latest data {last_data_date} older than expected {expected}"
            else:
                reason = f"benchmark data {benchmark_date} older than expected {expected}"
    else:
        reason = "expected latest session is unknown because the trading calendar is unverified"

    return DataFreshness(
        parquet_root=parquet_root,
        last_data_date=last_data_date,
        panel_date=panel_date,
        benchmark_date=benchmark_date,
        expected_latest_date=expected,
        fresh=fresh,
        reason=reason,
        scanned_files=len(selected),
        total_files=total_files,
        sampled=sampled,
    )


def runtime_status(
    cfg: LiveMarketConfig,
    *,
    root: Path | None = None,
    enabled_override: bool | None = None,
    now: datetime | None = None,
) -> MarketRuntimeStatus:
    config_path = resolve_repo_path(cfg.config_path, root=root)
    output_dir = resolve_repo_path(cfg.output_dir, root=root)
    freshness = data_freshness(cfg, root=root, now=now)
    market_type = infer_market_type(cfg, freshness.parquet_root)
    checkpoint = checkpoint_info(cfg, root=root, output_dir=output_dir)
    enabled = bool(cfg.enabled if enabled_override is None else enabled_override)
    is_open, open_reason = market_is_open(
        cfg,
        market_type=market_type,
        now=now,
        parquet_root=freshness.parquet_root,
    )
    if not enabled:
        status = "disabled"
    elif checkpoint is None:
        status = "unsupported"
    elif not freshness.fresh:
        status = "stale"
    else:
        status = "ready"
    return MarketRuntimeStatus(
        cfg=cfg,
        enabled=enabled,
        status=status,
        checkpoint=checkpoint,
        data=freshness,
        market_open=is_open,
        market_open_reason=open_reason,
        config_fingerprint=short_file_fingerprint(config_path),
        config_path=config_path,
        output_dir=output_dir,
    )


class _UncacheableReturnSummary(ValueError):
    """Failed or changing reads must not become reusable performance facts."""


@lru_cache(maxsize=128)
def _cumulative_recent_returns_cached(
    target_text: str, window_days: int, identity: tuple[int, ...],
) -> dict[str, Any]:
    from stockagent.live.performance_contract import compound_simple_returns, simple_return_frame
    import polars as pl

    target = Path(target_text)
    if _file_identity(target) != identity:
        raise _UncacheableReturnSummary("return artifact changed before read")
    frame = pl.read_parquet(target) if target.suffix == ".parquet" else pl.read_csv(target)
    if _file_identity(target) != identity:
        raise _UncacheableReturnSummary("return artifact changed during read")
    if frame.height == 0:
        raise _UncacheableReturnSummary("empty return artifact")
    frame = frame.sort("date").tail(max(1, int(window_days)))
    dates = frame.get_column("date").to_list()
    date_only = not any(":" in str(item) for item in dates)
    frame = simple_return_frame(frame)
    strat_ret = compound_simple_returns(frame["portfolio_return"].to_list())
    bench_ret = compound_simple_returns(frame["benchmark_return"].to_list())
    if strat_ret is None or bench_ret is None:
        raise _UncacheableReturnSummary("return summary unavailable")
    return {
        "window_days": int(frame.height),
        "start_date": _date_to_text(dates[0], date_only=date_only),
        "end_date": _date_to_text(dates[-1], date_only=date_only),
        "strategy_return": float(strat_ret),
        "benchmark_return": float(bench_ret),
        "excess_return": float(strat_ret - bench_ret),
        "source_path": str(target),
        "return_type": "simple",
        "source": "model_backtest_returns",
    }


def cumulative_recent_returns(path: Path | None, *, window_days: int, prefer_integer: bool = True) -> dict[str, Any] | None:
    if path is None or not path.exists():
        return None
    from stockagent.live.performance_contract import resolve_return_artifact
    target = resolve_return_artifact(path.parent if path.name == "checkpoint_best.pt" else path, prefer_integer=prefer_integer)
    if target is None:
        return None
    try:
        # Resolve preferred membership each time: a newly published integer
        # artifact supersedes the old research table without waiting for a TTL.
        identity = _file_identity(target)
        result = _cumulative_recent_returns_cached(str(target), int(window_days), identity)
        if _file_identity(target) != identity:
            return None
        # Callers annotate their summary; never expose the cached dictionary.
        return dict(result)
    except Exception:
        return None
