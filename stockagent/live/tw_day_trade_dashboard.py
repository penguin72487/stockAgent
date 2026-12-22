"""Read-only, source-backed dashboard snapshot for stock day-trade simulation."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Mapping
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import (
    date as datetime_date,
    datetime,
    time as datetime_time,
    timedelta,
    timezone,
)
from functools import lru_cache, wraps
import gzip
import hashlib
import heapq
import io
import json
import logging
import math
import os
from pathlib import Path
import pickle
import re
import stat as stat_module
import sys
import tempfile
import threading
import time
import uuid
from typing import Any, Final
from weakref import WeakValueDictionary
from zoneinfo import ZoneInfo

try:
    from msgspec import DecodeError as _ProjectionDecodeError
    from msgspec import Struct as _HistoryPointStorage
    from msgspec import UNSET as _PROJECTION_UNSET, defstruct as _projection_struct
    from msgspec.json import Decoder as _ProjectionDecoder
except ImportError:
    class _HistoryPointStorage:
        __slots__ = ()

    _HistoryPointMeta = type(Mapping)
    _NATIVE_HISTORY_POINTS = False
else:
    # Keep the Mapping contract used by session projections while letting the
    # optional native record allocate and initialize chart fields in one call.
    class _HistoryPointMeta(type(_HistoryPointStorage), type(Mapping)):
        pass

    _NATIVE_HISTORY_POINTS = True

from stockagent import private_json
from stockagent.backtest.tw_day_trade_contract import MARGIN_CARRY_CONTRACT
from stockagent.data.tw_stock_futures_catalog import load_stock_futures_catalog
from stockagent.live.dashboard_updates import metadata_signature
from stockagent.live.performance_contract import (
    capital_return,
    paper_account_performance,
)
from stockagent.live.market_status import (
    _tw_holiday_schedule_path,
    verified_tw_stock_session_day,
)

from stockagent.live.benchmark_accounting import (
    DAILY_RETURN_BASIS_PREVIOUS_CLOSE,
    TX_FULLY_COLLATERALIZED_CAPITAL_BASIS,
    fully_collateralized_futures_notional,
    previous_close_return,
)
from stockagent.live.benchmark_history_projection import (
    BENCHMARK_HISTORY_INTERIOR_FIELDS as _BENCHMARK_HISTORY_INTERIOR_FIELDS,
    BenchmarkProjection,
    load_benchmark_projection,
    projection_head_path as benchmark_projection_head_path,
)
from stockagent.live.tw_day_trade_cash_valuation import CASH_WAITING_MARK, CASH_WAITING_QUALITY_BIT
from stockagent.live import carried_valuation_view
from stockagent.live.tw_day_trade_service_sync import (
    CapturedPaperUnsupported as _CapturedSnapshotUnsupported,
    paper_commit_identity as _snapshot_commit_identity,
    DISCORD_SERVICE_STATUS_FILENAME,
    age_seconds,
    load_service_sync,
    paper_journal_generations,
    scoped_paper_journal_generations,
    record_captured_paper_dependency,
    read_json_object,
)
from stockagent.live.paper_mode_snapshot import CONTRACT as MODE_SNAPSHOT_CONTRACT, MANIFEST_KEY, expand_paper_state
from stockagent.live.paper_journal import (
    PaperJournalProjectionChanged,
    head_for_source_generation,
    managed as _managed_journal,
    open_paper_journal,
    open_paper_journal_from_parent,
    open_paper_journal_range,
    sealed_projection_bytes,
    snapshot_of,
)
from stockagent.live.tw_day_trade_service_sync import (
    capture_committed_journal_tail, accept_committed_journal_tail, captured_paper_source_stat,
)


DASHBOARD_SCHEMA_VERSION: Final[int] = 5
DEFAULT_MAX_SOURCE_AGE_SECONDS: Final[float] = 30.0
TAIPEI: Final[ZoneInfo] = ZoneInfo("Asia/Taipei")
# This clock selects the public page's follow-latest date only. The
# reference, opening, broker and overnight owners keep their own clocks.
TW_DAY_TRADE_DASHBOARD_ROLLOVER: Final[datetime_time] = datetime_time(8)
DEFAULT_CALENDAR_PARQUET_ROOT: Final[Path] = (
    Path(__file__).resolve().parents[2] / "data_tw_public/stocks"
)
BENCHMARK_HISTORY_FILENAME: Final[str] = "benchmark_history.json"
OVERNIGHT_HISTORY_FILENAME: Final[str] = "overnight_history.json"
OVERNIGHT_SIGNAL_HISTORY_FILENAME: Final[str] = "overnight_signal_history.parquet"
OVERNIGHT_EVENT_HISTORY_FILENAME: Final[str] = "overnight_event_history.parquet"
OVERNIGHT_POSITION_HISTORY_DIRNAME: Final[str] = "overnight_position_history"
DEFAULT_OPENING_GATE_PATH: Final[Path] = (
    Path(__file__).resolve().parents[2]
    / "artifacts/data_refresh/tw_public/preopen_gate/latest.json"
)
DEFAULT_UNATTENDED_GUARDIAN_PATH: Final[Path] = (
    Path(__file__).resolve().parents[2]
    / "artifacts/operations/tw_day_trade_guardian/latest.json"
)
CHART_RANGE_SECONDS: Final[dict[str, int | None]] = {
    "1h": 60 * 60,
    "1d": 24 * 60 * 60,
    "1w": 7 * 24 * 60 * 60,
    "1mo": 30 * 24 * 60 * 60,
    "1q": 90 * 24 * 60 * 60,
    "1y": 365 * 24 * 60 * 60,
    "all": None,
}
@dataclass(frozen=True)
class _LedgerLineCount:
    generation: tuple[int, ...]
    count: int
    prefix_sha256: str | None
    journal_head: str | None


_LINE_COUNT_CACHE: dict[Path, _LedgerLineCount] = {}
_LINE_COUNT_LOCK = threading.Lock()
_LINE_COUNT_BACKGROUND_LOCK = threading.Lock()
_LINE_COUNT_BACKGROUND_PENDING: set[Path] = set()
_LINE_COUNT_BACKGROUND_RETRY_AFTER: dict[Path, float] = {}
_SIGNAL_LINE_COUNT_SYNC_MAX_BYTES = 16 * 1024**2
_TAIL_CACHE: dict[
    tuple[Any, ...], tuple[tuple[int, ...], list[dict[str, Any]]]
] = {}
_TAIL_CACHE_LOCK = threading.Lock()
_TAIL_CACHE_MAX_ENTRIES: Final[int] = 16
_OPENING_FAILED_ATTEMPT_FIELDS: Final[tuple[str, ...]] = (
    "source", "status", "session_date", "market", "recorded_at",
    "error_type", "error_code", "error_message", "failure_stage",
    "opening_input_coverage",
)
_OPENING_TAIL_PROJECTION_CONTRACT: Final[str] = "opening_failure_fields_v1:" + hashlib.sha256(
    json.dumps(_OPENING_FAILED_ATTEMPT_FIELDS).encode()
).hexdigest()
_OPENING_DIAGNOSTIC_PROJECTION_CONTRACT: Final[str] = (
    _OPENING_TAIL_PROJECTION_CONTRACT + ":dashboard_corrupt_line_marker_v1"
)
_OPENING_CORRUPT_LINE: Final[str] = "__stockagent_opening_telemetry_corrupt_line__"
_TAIL_PROJECTION_MAX_BYTES: Final[int] = 32 * 1024**2
_OPENING_FAILURE_DECODER = (
    _ProjectionDecoder(_projection_struct(
        "_OpeningFailedAttempt",
        [(name, Any, _PROJECTION_UNSET) for name in _OPENING_FAILED_ATTEMPT_FIELDS],
    ))
    if _NATIVE_HISTORY_POINTS else None
)


@dataclass(frozen=True)
class _CompleteSessionRows:
    signature: tuple[int, int, int, int, int]
    # Private in-memory bytes produced only by our own Pickler below. Never
    # persist this payload or populate it from a file, receipt, or request.
    payload: bytes


_SESSION_TAIL_CACHE: dict[
    tuple[Path, int | None, str, bool],
    tuple[int, int, int, int, int, list[dict[str, Any]]] | _CompleteSessionRows,
] = {}
_SESSION_TAIL_CACHE_LOCK = threading.Lock()
_SESSION_FACTS_CACHE_MAX_ITEM_BYTES: Final[int] = 8 * 1024 * 1024
_SESSION_FACTS_CACHE_MAX_BYTES: Final[int] = 32 * 1024 * 1024
_LATEST_SESSION_BLOCK_CACHE: dict[
    tuple[Path, int, str, bool], tuple[int, int, int, int, int, list[dict[str, Any]]]
] = {}
_LATEST_SESSION_BLOCK_CACHE_LOCK = threading.Lock()
_SIGNAL_FEATURE_SUMMARY_CACHE: dict[
    tuple[int, int, int, int, int], dict[str, Any]
] = {}
_SIGNAL_FEATURE_SUMMARY_CACHE_LOCK = threading.Lock()
_SIGNAL_FEATURE_SUMMARY_CACHE_MAX_ENTRIES: Final[int] = 256
_SIGNAL_FEATURE_SUMMARY_CACHE_MAX_ITEM_BYTES: Final[int] = 256 * 1024
_AVAILABLE_SESSION_DATES_CACHE: dict[Path, tuple[tuple[Any, ...], list[str]]] = {}
_AVAILABLE_SESSION_DATES_CACHE_LOCK = threading.Lock()
_OBJECT_CACHE: dict[Path, tuple[tuple[int, ...], bytes, dict[str, Any]]] = {}
_OBJECT_CACHE_LOCK = threading.Lock()
@dataclass(slots=True)
class _SignalPageCacheEntry:
    payload: dict[str, Any]
    source_rows: tuple[dict[str, Any], ...]
    overlay_signature: str
    feature_checked_at: float
    record_count_extra: int = 0
    position_sources: tuple[tuple[str, tuple[int, ...] | None], ...] = ()


_SIGNAL_PAGE_CACHE: dict[tuple[Any, ...], _SignalPageCacheEntry] = {}
_SIGNAL_PAGE_CACHE_LOCK = threading.Lock()
_DETAIL_QUERY_LOCKS: WeakValueDictionary[tuple[Any, ...], Any] = WeakValueDictionary()
_DETAIL_QUERY_LOCKS_GUARD = threading.Lock()
_SIGNAL_RANGE_SUMMARY_CACHE: dict[
    tuple[Any, ...],
    tuple[dict[str, dict[str, float | int]], dict[str, dict[str, Any]]],
] = {}
_SIGNAL_RANGE_SUMMARY_CACHE_LOCK = threading.Lock()
_SIGNAL_RANGE_SUMMARY_CACHE_MAX_ENTRIES: Final[int] = 16
_SIGNAL_FEATURE_PAGE_CHECK_INTERVAL_SECONDS: Final[float] = 1.0
_SIGNAL_LEDGER_FRAME_CACHE: dict[tuple[Any, ...], tuple[Any, Any]] = {}
_SIGNAL_LEDGER_FRAME_CACHE_LOCK = threading.Lock()
_EVENT_PAGE_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_EVENT_PAGE_CACHE_LOCK = threading.Lock()
_HISTORY_SNAPSHOT_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_HISTORY_SNAPSHOT_CACHE_LOCK = threading.Lock()
_HISTORY_SNAPSHOT_CACHE_MAX_ENTRIES: Final[int] = 4


class _HistoryPoint(_HistoryPointStorage, Mapping[str, Any], metaclass=_HistoryPointMeta):
    """Compact chart row; materialize the public dictionary only when needed.

    The session-projection helpers retain their mapping interface. The full
    minute transport reads attributes directly instead of allocating a large
    dictionary and repeatedly hashing its field names for every observed point.
    """

    series_id: str
    series_type: str
    market: object
    benchmark_id: object
    minute: str
    session_date: str
    timestamp_seconds: float
    return_fraction: float
    return_pct: float
    cumulative_return_fraction: float
    cumulative_return_pct: float
    _initial_capital_twd: float | None
    _total_equity_twd: float | None
    _wealth_index: float
    valuation_stale: bool
    historical_minute_replay: bool
    minute_valuation_contract: object
    valuation_source: object
    valuation_executable: object
    fresh_trade_position_count: object
    last_trade_carried_position_count: object
    missing_price_position_count: object
    fresh_trade_notional_coverage_ratio: object

    def __getitem__(self, key: str) -> Any:
        if key not in _HISTORY_POINT_KEYS:
            raise KeyError(key)
        return getattr(self, key)

    def __iter__(self):
        return iter(_HISTORY_POINT_FIELDS)

    def __len__(self) -> int:
        return len(_HISTORY_POINT_FIELDS)

    def get(self, key: str, default: Any = None) -> Any:
        return getattr(self, key) if key in _HISTORY_POINT_KEYS else default

    def as_dict(self) -> dict[str, Any]:
        return {key: getattr(self, key) for key in _HISTORY_POINT_FIELDS}


if not _NATIVE_HISTORY_POINTS:
    _HistoryPoint = dataclass(slots=True)(_HistoryPoint)

_HISTORY_POINT_FIELDS: Final[tuple[str, ...]] = tuple(_HistoryPoint.__annotations__)
_HISTORY_POINT_KEYS: Final[frozenset[str]] = frozenset(_HISTORY_POINT_FIELDS)
_HISTORY_PROJECTION_CACHE_SCHEMA_VERSION: Final[int] = 4
_HISTORY_PROJECTION_CACHE_MAX_COMPRESSED_BYTES: Final[int] = 64 * 1024 * 1024
_HISTORY_SESSION_PROJECTION_SCHEMA_VERSION: Final[int] = 5
_HISTORY_SESSION_PROJECTION_MAX_COMPRESSED_BYTES: Final[int] = 4 * 1024 * 1024
_HISTORY_PROJECTION_WORK: dict[Path, dict[str, Any]] = {}
_HISTORY_PROJECTION_WORK_LOCK = threading.Lock()
_MAX_LEDGER_LINE_BYTES: Final[int] = 8 * 1024 * 1024
_COLUMNAR_LEDGER_MIN_BYTES: Final[int] = 256 * 1024
_COLUMNAR_LEDGER_MAX_BYTES: Final[int] = 256 * 1024 * 1024
_COLUMNAR_LEDGER_WRITE_BUFFER_BYTES: Final[int] = 8 * 1024 * 1024
_DETAIL_SESSION_PROJECTION_VERSION: Final[int] = 2
# A full, row-group-streamed progressive session can exceed the older 32 MiB
# single-buffer output while remaining small relative to its multi-GiB source.
# This is a private cache read bound, not a limit on ledger/session content.
_DETAIL_SESSION_PROJECTION_MAX_BYTES: Final[int] = 128 * 1024 * 1024
_DETAIL_SESSION_PROJECTION_INTERMEDIATE_MAX_BYTES: Final[int] = 256 * 1024 * 1024
_DETAIL_SESSION_PROJECTION_ROW_GROUP_ROWS: Final[int] = 65_536
_LATEST_SIGNAL_SESSION_CONTRACT: Final[str] = "latest_signal_per_session_mode_symbol_v2"
_HISTORY_MARK_COLUMN_TYPES: Final[dict[str, str]] = {
    "session_date": "string", "market": "string", "benchmark_id": "string",
    "minute": "string", "recorded_at": "string", "initial_capital_twd": "float",
    "total_equity_twd": "float", "return_pct": "float", "return_fraction": "float",
    "valuation_stale": "bool", "historical_minute_replay": "bool",
    "historical_counterfactual_replay": "bool", "minute_valuation_contract": "string",
    "valuation_source": "string", "valuation_executable": "bool",
    "fresh_trade_position_count": "int", "last_trade_carried_position_count": "int",
    "missing_price_position_count": "int", "fresh_trade_notional_coverage_ratio": "float",
}
_SIGNAL_PAGE_COLUMN_TYPES: Final[dict[str, str]] = {
    "action": "string",
    "ask": "float",
    "bid": "float",
    "counterfactual_open_replay": "bool",
    "counterfactual_0901_price_fill": "bool",
    "historical_open_fallback_fill": "bool",
    "recorded_at_basis": "string",
    "replay_generated_at": "string",
    "counterfactual_overnight_replay": "bool",
    "day_trade_eligible": "bool",
    "exchange_quote_at": "string",
    "execution_price": "float",
    "filled_shares": "int",
    "filled_weight": "float",
    "inventory_weight_after": "float",
    "lower_limit": "float",
    "market": "string",
    "model_trained_for_overnight": "bool",
    "name": "string",
    "open_reconstructed_at": "string",
    "order_limit_price": "float",
    "quote_at": "string",
    "raw_score": "float",
    "reason": "string",
    "requested_shares": "int",
    "score": "float",
    "sell_first_allowed": "bool",
    "session_date": "string",
    "side": "string",
    "signal_at": "string",
    "signal_id": "string",
    "signal_source_path": "string",
    "simtrade": "bool",
    "simulation_replay": "bool",
    "sizing_capital_twd": "float",
    "sizing_open_price": "float",
    "sizing_price_at_decision": "float",
    "sizing_price_at_13_25": "float",
    "source_signal_at": "string",
    "status": "string",
    "symbol": "string",
    "target_weight": "float",
    "target_unsubmitted_shares": "int",
    "temporary_day_trade_model_adapter": "bool",
    "top_book_capacity_shares": "int",
    "upper_limit": "float",
}
_SIGNAL_PAGE_NARROW_COLUMNS: Final[tuple[str, ...]] = (
    "session_date", "market", "signal_id", "symbol", "name", "target_weight",
    "filled_weight", "filled_shares", "inventory_weight_after",
    "sizing_capital_twd", "ask", "bid", "sizing_open_price",
    "execution_price", "requested_shares", "reason", "status",
    "__projection_row",
)
# Quote-side columns can legitimately be absent from an entire historical
# projection. The canonical summary treats them as unknown, not zero prices;
# it must not discard a complete shard and fall back to a truncated raw tail.
_SIGNAL_PAGE_REQUIRED_COLUMNS: Final[frozenset[str]] = frozenset({
    "filled_shares", "filled_weight", "market", "reason",
    "requested_shares", "session_date", "signal_id", "sizing_open_price",
    "status", "symbol", "target_weight",
})
_EVENT_PAGE_COLUMN_TYPES: Final[dict[str, str]] = {
    "order_id": "string",
    "commission_rebate_accrued_twd": "float",
    "depth_assumption": "string",
    "fee_and_tax_twd": "float",
    "fill_at": "string",
    "fill_contract": "string",
    "historical_open_fallback_fill": "bool",
    "recorded_at_basis": "string",
    "replay_generated_at": "string",
    "filled_quantity": "int",
    "gross_fee_and_tax_twd": "float",
    "gross_pnl_twd": "float",
    "market": "string",
    "net_pnl_twd": "float",
    "order_type": "string",
    "price": "float",
    "price_limit_offset_ticks": "int",
    "pricing_rule": "string",
    "purpose": "string",
    "quantity": "int",
    "quote_at": "string",
    "recorded_at": "string",
    "remaining_quantity": "int",
    "replay_basis": "string",
    "requested_quantity": "int",
    "session_date": "string",
    "side": "string",
    "simulation_only": "bool",
    "simulation_replay": "bool",
    "status": "string",
    "symbol": "string",
    "unfilled_quantity": "int",
}
_SESSION_DATE_FIELD_PATTERN: Final[re.Pattern[bytes]] = re.compile(
    rb'"session_date"\s*:\s*"(\d{4}-\d{2}-\d{2})"'
)


@dataclass
class _LedgerSessionIndex:
    device: int
    inode: int
    observed_size: int
    modified_ns: int
    scanned_offset: int
    spans: dict[str, list[tuple[int, int]]]
    prefix_sha256: str | None = None
    changed_ns: int | None = None
    # Append extensions keep this lineage; any complete rescan gets a new
    # lineage even if byte spans happen to be unchanged after a correction.
    lineage: str = field(default_factory=lambda: uuid.uuid4().hex)
    # A runtime-only observation for complete-session readers. Legacy disk
    # indices have no ctime proof; this does not invent one across restarts.
    facts_signature: tuple[int, int, int, int, int] | None = None
    journal_head: str | None = None
    # Count complete LF records during the SAME verified byte-span pass.
    # Old indexes remain readable; None requests the canonical count fallback.
    line_count: int | None = None


_LEDGER_SESSION_INDEX_CACHE: dict[tuple[Path, bool], _LedgerSessionIndex] = {}
_LEDGER_SESSION_INDEX_SCHEMA_VERSION: Final[int] = 1
_LEDGER_SESSION_INDEX_CACHE_ENV: Final[str] = "STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR"


def _accepted_reseal_predecessor(source, generation, head):
    if source.name != "signals.jsonl" or not head:
        return None
    record = source.parent / "journal_heads/signals.jsonl.reseal-receipt.json"
    try:
        observed = metadata_signature(record.lstat())
        if record.is_symlink() or not 0 < observed[2] <= 4096:
            return None
        value = json.loads(record.read_bytes())
        prior = tuple(value["previous_generation"])
        if (value.get("contract") != "accepted_same_head_signal_reseal_v1"
                or tuple(value["generation"]) != generation or len(prior) != 5
                or prior[:3] != generation[:3] or value["head"]["sha256"] != head
                or value["sealed_prefix_bytes"] != generation[2]
                or head_for_source_generation(source, generation) != head
                or metadata_signature(record.lstat()) != observed):
            return None
        return prior
    except (OSError, KeyError, TypeError, ValueError):
        return None


def _persistent_ledger_index_path(
    source: Path, *, recorded_at_fallback: bool
) -> Path | None:
    cache_root = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
    if not cache_root:
        return None
    root = Path(cache_root)
    if not root.is_dir():
        return None
    identity = (
        f"{source.resolve()}\0recorded_at_fallback={int(recorded_at_fallback)}"
    ).encode("utf-8")
    digest = hashlib.sha256(identity).hexdigest()
    return root / f"ledger-session-index-v1-{digest}.json"


def _can_probe_immutable_index_rebind(
    source: Path, stat: os.stat_result, *, inode: int, observed_size: int,
    scanned_offset: int, journal_head: str | None,
) -> bool:
    # A fully indexed, content-addressed generation can be a predecessor
    # candidate after an accepted clone/exchange. A pathname or equal length
    # is not a proof. The caller must still prove ancestry with the canonical
    # journal reader before reusing any offset, date or derived lineage.
    return (
        inode != stat.st_ino
        and 0 < scanned_offset == observed_size <= stat.st_size
        and re.fullmatch(r"[0-9a-f]{64}", journal_head or "") is not None
        and _managed_journal(source)
    )


def _load_persistent_ledger_index(
    source: Path,
    *,
    recorded_at_fallback: bool,
    stat: os.stat_result,
    verified_payload: bytes | None = None,
) -> _LedgerSessionIndex | None:
    try:
        if verified_payload is None:
            cache_path = _persistent_ledger_index_path(source, recorded_at_fallback=recorded_at_fallback)
            if cache_path is None or not cache_path.is_file():
                return None
            verified_payload = cache_path.read_bytes()
        payload = json.loads(verified_payload)
        if not isinstance(payload, Mapping):
            return None
        if int(payload.get("schema_version") or 0) != (
            _LEDGER_SESSION_INDEX_SCHEMA_VERSION
        ):
            return None
        if str(payload.get("source") or "") != str(source.resolve()):
            return None
        if bool(payload.get("recorded_at_fallback")) != bool(recorded_at_fallback):
            return None
        device = int(payload.get("device"))
        inode = int(payload.get("inode"))
        observed_size = int(payload.get("observed_size"))
        modified_ns = int(payload.get("modified_ns"))
        scanned_offset = int(payload.get("scanned_offset"))
        journal_head = payload.get("journal_head")
        if not isinstance(journal_head, str):
            journal_head = None
        rebound_candidate = _can_probe_immutable_index_rebind(
            source, stat, inode=inode, observed_size=observed_size,
            scanned_offset=scanned_offset, journal_head=journal_head,
        )
        if inode != stat.st_ino and not rebound_candidate:
            return None
        if device != stat.st_dev and not any(
            re.fullmatch(r"[0-9a-f]{64}", str(payload.get(key)))
            for key in ("prefix_sha256", "journal_head")
        ):
            # A boot-local device number may change on remount. Such a disk
            # index is only a candidate: the caller MUST verify the complete
            # retained prefix/immutable ancestry, never take its metadata hit.
            return None
        if not 0 <= scanned_offset <= observed_size <= stat.st_size:
            return None
        if not rebound_candidate and stat.st_size == observed_size and stat.st_mtime_ns != modified_ns:
            if _accepted_reseal_predecessor(source, metadata_signature(stat), payload.get("journal_head")) != (
                    device, inode, observed_size, modified_ns, payload.get("changed_ns")):
                return None
        raw_spans = payload.get("spans")
        if not isinstance(raw_spans, Mapping):
            return None
        spans: dict[str, list[tuple[int, int]]] = {}
        for raw_date, raw_ranges in raw_spans.items():
            session_date = str(raw_date)
            datetime_date.fromisoformat(session_date)
            if not isinstance(raw_ranges, list):
                return None
            validated: list[tuple[int, int]] = []
            for raw_range in raw_ranges:
                if not isinstance(raw_range, list) or len(raw_range) != 2:
                    return None
                start, end = int(raw_range[0]), int(raw_range[1])
                if not 0 <= start < end <= observed_size:
                    return None
                validated.append((start, end))
            spans[session_date] = validated
        line_count = payload.get("line_count")
        if line_count is not None and (type(line_count) is not int or not 0 <= line_count <= scanned_offset):
            return None
        return _LedgerSessionIndex(
            device=device,
            inode=inode,
            observed_size=observed_size,
            modified_ns=modified_ns,
            scanned_offset=scanned_offset,
            spans=spans,
            prefix_sha256=(str(payload["prefix_sha256"]) if re.fullmatch(
                r"[0-9a-f]{64}", str(payload.get("prefix_sha256"))) else None),
            changed_ns=(int(payload["changed_ns"]) if payload.get("changed_ns") is not None else None),
            lineage=(str(payload["lineage"]) if re.fullmatch(r"[0-9a-f]{32}", str(payload.get("lineage")))
                     else uuid.uuid4().hex),
            journal_head=(str(payload["journal_head"]) if re.fullmatch(
                r"[0-9a-f]{64}", str(payload.get("journal_head"))) else None),
            line_count=line_count,
        )
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return None


def _ledger_index_payload(source, recorded_at_fallback, index):
    return {
        "schema_version": _LEDGER_SESSION_INDEX_SCHEMA_VERSION,
        "source": str(source.resolve()),
        "recorded_at_fallback": bool(recorded_at_fallback),
        "device": index.device,
        "inode": index.inode,
        "observed_size": index.observed_size,
        "modified_ns": index.modified_ns,
        "scanned_offset": index.scanned_offset,
        "prefix_sha256": index.prefix_sha256,
        "changed_ns": index.changed_ns,
        "lineage": index.lineage,
        "journal_head": index.journal_head,
        "line_count": index.line_count,
        "spans": {
            session_date: [[start, end] for start, end in ranges]
            for session_date, ranges in index.spans.items()
        },
    }


def _persist_ledger_index(source: Path, *, recorded_at_fallback: bool, index: _LedgerSessionIndex) -> None:
    cache_path = _persistent_ledger_index_path(source, recorded_at_fallback=recorded_at_fallback)
    if cache_path is None:
        return
    payload = _ledger_index_payload(source, recorded_at_fallback, index)
    temporary = cache_path.with_name(
        f".{cache_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    )
    try:
        encoded = (
            json.dumps(payload, ensure_ascii=True, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        with temporary.open("xb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, cache_path)
    except OSError:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


_EVENT_CATALOG_CONTRACT = b"verified-paper-event-session-spans-v1"
_RAW_STATUS_CATALOG_CONTRACT = b"verified-paper-raw-status-session-spans-v1"
_EVENT_CATALOG_LIMIT = 8 << 20
_DURABLE_SESSION_POLICIES = {"orders.jsonl":False,"fills.jsonl":False,"marks.jsonl":True,
                             "benchmark_marks.jsonl":True,"events.jsonl":True,"latency.jsonl":True}
_RAW_STATUS_JOURNALS = frozenset(("marks.jsonl", "benchmark_marks.jsonl", "events.jsonl", "latency.jsonl"))


def _event_catalog_path(source):
    return source.parent.with_name(source.parent.name + "_event_session_indexes") / (source.name + ".v1")


def _event_catalog_contract(source: Path) -> bytes | None:
    if source.name not in _DURABLE_SESSION_POLICIES or source.is_symlink() or not source.is_file():
        return None
    if _managed_journal(source):
        return _EVENT_CATALOG_CONTRACT
    if source.name in _RAW_STATUS_JOURNALS:
        return _RAW_STATUS_CATALOG_CONTRACT
    return None


def _event_catalog_seed(source, *, stat, recorded_at_fallback=False):
    """Private producer output; raw growth still requires the original prefix SHA proof."""
    contract = _event_catalog_contract(source)
    if _DURABLE_SESSION_POLICIES.get(source.name) is not recorded_at_fallback or contract is None:
        return None
    path = _event_catalog_path(source)
    try:
        if path.parent.is_symlink():
            return None
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as stream:
            observed = os.fstat(stream.fileno())
            if not stat_module.S_ISREG(observed.st_mode) or not 0 < observed.st_size <= _EVENT_CATALOG_LIMIT:
                return None
            data = stream.read(_EVENT_CATALOG_LIMIT + 1)
            if len(data) != observed.st_size or metadata_signature(observed) != metadata_signature(path.lstat()):
                return None
        header, _, body = data.partition(b"\n")
        if header != contract + b" " + hashlib.sha256(body).hexdigest().encode():
            return None
        index = _load_persistent_ledger_index(source, stat=stat, recorded_at_fallback=recorded_at_fallback, verified_payload=body)
        if index is None or index.line_count is None or index.scanned_offset != index.observed_size:
            return None
        if contract == _EVENT_CATALOG_CONTRACT:
            head = head_for_source_generation(source, metadata_signature(stat))
            if (not head or not index.journal_head or index.prefix_sha256 is not None
                    or (index.observed_size == stat.st_size and index.journal_head != head)):
                return None
        else:
            if (index.journal_head is not None or index.prefix_sha256 is None or index.changed_ns is None
                    or (index.device, index.inode) != (stat.st_dev, stat.st_ino)
                    or (index.observed_size == stat.st_size and index.changed_ns != stat.st_ctime_ns)):
                return None
        # A shorter seed is only a candidate. The index reader still verifies
        # either immutable ancestry or the complete old raw prefix before reuse.
        previous_end = 0
        for start, end in sorted(item for values in index.spans.values() for item in values):
            if start < previous_end:
                return None
            previous_end = end
        return index
    except (OSError, ValueError, TypeError):
        return None


def maintain_event_session_index(source: Path) -> dict:
    """Sole producer: never certify an HTTP/process cache. This writes outside the financial ledger."""
    from downloader.artifact_io import atomic_write_bytes
    import fcntl
    contract = _event_catalog_contract(source)
    if contract is None:
        raise ValueError("source is not eligible for a scheduled session catalog")
    fallback = _DURABLE_SESSION_POLICIES[source.name]
    path = _event_catalog_path(source)
    if path.parent.is_symlink():
        raise ValueError("event catalog directory must not be a symlink")
    path.parent.mkdir(mode=0o700, exist_ok=True)
    with os.fdopen(os.open(path.with_suffix(".lock"), os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CREAT, 0o600), "rb") as lock:
        if not stat_module.S_ISREG(os.fstat(lock.fileno()).st_mode):
            raise ValueError("event catalog lock must be regular")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        stat = source.stat()
        generation = metadata_signature(stat)
        head = head_for_source_generation(source, generation)
        immutable = contract == _EVENT_CATALOG_CONTRACT
        if immutable != bool(head):
            raise ValueError("event journal enrollment does not match its source generation")
        method = "immutable_head" if immutable else "raw_prefix_sha256"
        previous = _event_catalog_seed(source, stat=stat, recorded_at_fallback=fallback)
        if (previous is not None and previous.journal_head == head and
                (previous.device, previous.inode, previous.observed_size, previous.modified_ns, previous.changed_ns) == generation):
            return {"status":"unchanged_verified", "head":head, "verification":method,
                    "indexed_bytes":0, "rows":previous.line_count}
        index = _ledger_session_index(source, recorded_at_fallback=fallback, observed_signature=generation,
                                      producer_catalog_only=True)
        if (index is None or index.journal_head != head or index.line_count is None or index.scanned_offset != stat.st_size
                or (not immutable and index.prefix_sha256 is None) or metadata_signature(source.stat()) != generation
                or _event_catalog_contract(source) != contract or head_for_source_generation(source, generation) != head):
            raise OSError("event catalog generation incomplete or changed")
        body = json.dumps(_ledger_index_payload(source, fallback, index),separators=(",", ":"), sort_keys=True).encode()
        sealed = contract + b" " + hashlib.sha256(body).hexdigest().encode() + b"\n" + body
        if len(sealed) > _EVENT_CATALOG_LIMIT:
            raise ValueError("event catalog exceeds reader limit")
        atomic_write_bytes(path, sealed, durable=True, mode=0o600)
        accepted = _event_catalog_seed(source, stat=source.stat(), recorded_at_fallback=fallback)
        if (accepted is None or accepted.journal_head != head or accepted.prefix_sha256 != index.prefix_sha256
                or accepted.spans != index.spans):
            raise OSError("event catalog independent readback failed")
        reused = previous.observed_size if previous is not None and previous.lineage == index.lineage else 0
        return {"status":"published", "head":head, "verification":method, "indexed_bytes":stat.st_size-reused, "rows":index.line_count,
                "sessions":len(index.spans), "catalog_bytes":len(sealed)}


_ORDERED_EVENTS_ABI = "paper_event_physical_order_parquet_v1:" + hashlib.sha256(
    json.dumps(_EVENT_PAGE_COLUMN_TYPES, sort_keys=True).encode()).hexdigest()


def _ordered_events_places(source):
    base = _event_catalog_path(source).parent / "physical-event-frames"
    if base.is_symlink() or base.parent.is_symlink():
        raise ValueError("invalid private event projection root")
    return base, base / (source.name + ".head")


@lru_cache(maxsize=1024)
def _verified_event_file(path, signature, expected):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        stat = os.fstat(stream.fileno())
        if not stat_module.S_ISREG(stat.st_mode) or metadata_signature(stat) != signature:
            return False
        return (hashlib.file_digest(stream, "sha256").hexdigest() == expected
                and metadata_signature(os.fstat(stream.fileno())) == signature)


def _physical_event_manifest(source, *, pinned_head=None):
    """Read all sealed fragments or none. A missing/corrupt optional projection is not an empty result."""
    try:
        base, path = _ordered_events_places(source)
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat_module.S_ISREG(info.st_mode) or not 0 < info.st_size <= 4 << 20:
                return None
            checksum, separator, body = stream.read((4 << 20)+1).partition(b"\n")
            if (not separator or metadata_signature(info) != metadata_signature(path.lstat())
                    or checksum != hashlib.sha256(body).hexdigest().encode()):
                return None
        value = json.loads(body)
        if (value["abi"] != _ORDERED_EVENTS_ABI or value["source"] != str(source.resolve())
                or not re.fullmatch("[0-9a-f]{64}",value["head"])
                or (pinned_head is not None and pinned_head != value["head"])):
            return None
        cursor, files = 0, []
        if not isinstance(value["segments"],list) or len(value["segments"]) > 10000:
            return None
        for part in value["segments"]:
            begin,end,rows,size,digest = part
            if (not all(type(n) is int for n in (begin,end,rows,size))
                    or begin != cursor or end <= begin or rows < 0 or size <= 0
                    or not re.fullmatch("[0-9a-f]{64}",digest)):
                return None
            member = base / (digest+".parquet")
            signature = metadata_signature(member.lstat())
            if signature[2] != size or not _verified_event_file(member,signature,digest):
                return None
            files.append((member,signature))
            cursor = end
        return (value,files) if cursor == value["source_bytes"] else None
    except (OSError,KeyError,TypeError,ValueError):
        return None


def maintain_physical_event_projection(source):
    """Compact each *new immutable source suffix* once, in native physical order, not sorted by date."""
    import fcntl
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.json as paj
    import pyarrow.parquet as pq
    from downloader.artifact_io import atomic_write_bytes
    source=Path(source)
    if source.name not in ("orders.jsonl","fills.jsonl"):
        raise ValueError("unsupported event projection")
    base,path = _ordered_events_places(source)
    base.mkdir(parents=True,exist_ok=True,mode=0o700)
    generation = metadata_signature(source.stat())
    head = head_for_source_generation(source,generation)
    if not head:
        raise ValueError("physical event projection requires the native immutable journal")
    with os.fdopen(os.open(path.with_suffix(".lock"),os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW|os.O_NONBLOCK,0o600),"rb") as lock:
        if not stat_module.S_ISREG(os.fstat(lock.fileno()).st_mode):
            raise ValueError("invalid event writer lock")
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        previous = _physical_event_manifest(source)
        old = previous[0] if previous is not None else {}
        if old.get("head")==head and old["source_bytes"]==generation[2]:
            if head_for_source_generation(source,generation)!=head:
                raise OSError("event source changed")
            return {"status":"unchanged_verified","new_bytes":0,"new_rows":0,"head":head}
        if old.get("source_bytes",0) > generation[2]:
            old = {}
        parent_size = old.get("source_bytes",0)
        with open_paper_journal_from_parent(source,parent_head=old.get("head"),parent_size=parent_size,
                                            minimum_offset=max(0,parent_size-1)) as stream:
            snapshot=snapshot_of(stream)
            if snapshot is None or snapshot.head["sha256"]!=head or metadata_signature(os.fstat(stream.fileno()))!=generation:
                raise OSError("source generation changed during event projection admission")
            append=bool(old and snapshot.extends(old["head"],parent_size))
            start=parent_size if append else 0
            parts=list(old["segments"]) if append else []
            rows=0
            if generation[2]>start:
                stream.seek(generation[2]-1)
                if stream.read(1)!=b"\n":
                    raise ValueError("uncommitted partial event line")
                stream.seek(start)
                schema=pa.schema([(name,{"bool":pa.bool_(),"string":pa.string(),"int":pa.int64(),"float":pa.float64()}[kind])
                                  for name,kind in _EVENT_PAGE_COLUMN_TYPES.items()])
                with tempfile.NamedTemporaryFile(dir=base,prefix=".event-",suffix=".partial") as temporary:
                    with paj.open_json(stream,read_options=paj.ReadOptions(block_size=4<<20,use_threads=True),
                            parse_options=paj.ParseOptions(explicit_schema=schema,unexpected_field_behavior="ignore")) as batches, \
                            pq.ParquetWriter(temporary,schema,compression="zstd",write_statistics=True) as out:
                        for batch in batches:
                            days=batch.column(schema.get_field_index("session_date"))
                            if days.null_count or not all(datetime_date.fromisoformat(day).isoformat()==day
                                                          for day in pc.unique(days).to_pylist()):
                                raise ValueError("noncanonical event day; retain original event reader")
                            out.write_batch(batch)
                            rows+=batch.num_rows
                    temporary.flush()
                    os.fsync(temporary.fileno())
                    size=temporary.tell()
                    temporary.seek(0)
                    digest=hashlib.file_digest(temporary,"sha256").hexdigest()
                    member=base/(digest+".parquet")
                    try:
                        os.link(temporary.name,member)
                    except FileExistsError:
                        if not _verified_event_file(member,metadata_signature(member.lstat()),digest):
                            # The original financial source was independently reread and
                            # reproduced this exact hash. Repair only the named private
                            # derivative, keeping the damaged inode for investigation.
                            damaged = member.lstat()
                            if not stat_module.S_ISREG(damaged.st_mode):
                                raise ValueError("nonregular event object; manual inspection required")
                            quarantine = base / f".rejected-{digest}-{damaged.st_ino}-{damaged.st_ctime_ns}"
                            os.link(member,quarantine,follow_symlinks=False)
                            if not os.path.samestat(quarantine.lstat(),member.lstat()):
                                raise OSError("event derivative changed while preserving failed bytes")
                            replacement = base / (".verified-"+uuid.uuid4().hex)
                            os.link(temporary.name,replacement)
                            try:
                                os.replace(replacement,member)
                            finally:
                                replacement.unlink(missing_ok=True)
                    parts.append([start,generation[2],rows,size,digest])
        if head_for_source_generation(source,generation)!=head:
            raise OSError("event source changed before publication")
        body=json.dumps({"abi":_ORDERED_EVENTS_ABI,"source":str(source.resolve()),"head":head,
                         "source_bytes":generation[2],"segments":parts},separators=(",",":")).encode()
        atomic_write_bytes(path,hashlib.sha256(body).hexdigest().encode()+b"\n"+body,durable=True,mode=0o600)
        if _physical_event_manifest(source,pinned_head=head) is None:
            raise OSError("event fragments failed sealed readback")
        return {"status":"published","head":head,"new_bytes":generation[2]-start,"new_rows":rows,
                "segments":len(parts),"compressed_bytes":sum(p[3] for p in parts)}


def _physical_event_frames(source,index,days):
    if source.name not in ("orders.jsonl","fills.jsonl") or not index.journal_head:
        return None
    generation=(index.device,index.inode,index.observed_size,index.modified_ns,index.changed_ns)
    result=_physical_event_manifest(source,pinned_head=index.journal_head)
    if result is None or result[0]["source_bytes"]!=generation[2]:
        return None
    import polars as pl
    frames = []
    for path,signature in result[1]:
        frames.append(pl.scan_parquet(path).filter(pl.col("session_date").is_in(days)).collect())
        if metadata_signature(path.lstat())!=signature:
            raise OSError("verified physical event fragment changed")
    if head_for_source_generation(source,generation)!=index.journal_head:
        raise OSError("event source changed during read")
    return frames


@dataclass(frozen=True)
class _BenchmarkHistoryIndex:
    device: int
    inode: int
    size: int
    modified_ns: int
    origins: dict[str, Mapping[str, Any]]
    marks: tuple[Mapping[str, Any], ...]
    marks_by_session: dict[str, tuple[Mapping[str, Any], ...]]
    load_error: str | None = None


def _empty_benchmark_history_index() -> _BenchmarkHistoryIndex:
    return _BenchmarkHistoryIndex(
        device=0,
        inode=0,
        size=0,
        modified_ns=0,
        origins={},
        marks=(),
        marks_by_session={},
        load_error="benchmark_history_index_warming",
    )


def _benchmark_index_from_projection(
    source: Path, projection: BenchmarkProjection
) -> _BenchmarkHistoryIndex:
    stat = Path(source).stat()
    marks_by_session = {
        str(session_date): tuple(projection.marks_by_session.get(session_date, ()))
        for session_date in projection.session_entries
    }
    return _BenchmarkHistoryIndex(
        device=stat.st_dev,
        inode=stat.st_ino,
        size=stat.st_size,
        modified_ns=stat.st_mtime_ns,
        origins=projection.origins,
        marks=projection.marks,
        marks_by_session=marks_by_session,
        load_error=None,
    )


_BENCHMARK_HISTORY_INDEX_CACHE: dict[Path, _BenchmarkHistoryIndex] = {}
_BENCHMARK_HISTORY_INDEX_LOCK = threading.Lock()
_BENCHMARK_HISTORY_CACHE_SCHEMA_VERSION: Final[int] = 2
_BENCHMARK_HISTORY_CACHE_MAX_COMPRESSED_BYTES: Final[int] = 64 * 1024 * 1024
@dataclass(frozen=True, slots=True)
class _PositionHistoryEntry:
    identity: str
    source_index: int
    row_index: int
    session_date: str
    market: str
    symbol: str
    name: str
    signed_shares: int
    target_weight: float


@dataclass(frozen=True, slots=True)
class _PositionHistoryIndex:
    source_signature: tuple[tuple[str, int, int, int, int, int], ...]
    sources: tuple[Path, ...]
    entries: tuple[_PositionHistoryEntry, ...]
    per_source_entries: tuple[tuple[_PositionHistoryEntry, ...], ...]
    # Only newly decoded inputs. The count owner persists its own generation-
    # bound cache. Locators deliberately omit some rows and deduplicate others.
    raw_counts: tuple[tuple[tuple[str, int, int, int, int, int], int], ...] = ()


_POSITION_HISTORY_INDEX_CACHE: dict[Path | tuple[Path, str], _PositionHistoryIndex] = {}
_POSITION_HISTORY_INDEX_SCHEMA_VERSION: Final[int] = 3


_SESSION_CLOCK_BUILD_LOCK = threading.Lock()


@lru_cache(maxsize=32)
def _session_clock_cached(
    local_date: str,
    after_rollover: bool,
    parquet_root: Path,
    calendar_signature: tuple,
    rollover_local_time: datetime_time,
) -> dict[str, Any]:
    """Presentation clock only: a verified session is not a readiness/fill claim."""
    today = datetime_date.fromisoformat(local_date)
    display_date = None
    next_rollover = None
    # Include long exchange holiday breaks, without inventing a weekday calendar.
    for offset in range(40):
        day = today - timedelta(days=offset + (not after_rollover))
        valid, reason = verified_tw_stock_session_day(day, parquet_root=parquet_root)
        if valid:
            display_date = day.isoformat()
            break
        if "missing" in reason or "unverified" in reason:
            break
    for offset in range(40):
        day = today + timedelta(days=offset + after_rollover)
        valid, reason = verified_tw_stock_session_day(day, parquet_root=parquet_root)
        if valid:
            next_rollover = datetime.combine(
                day, rollover_local_time, tzinfo=TAIPEI
            ).isoformat()
            break
        if "missing" in reason or "unverified" in reason:
            break
    return {
        "display_session_date": display_date,
        "next_rollover_at": next_rollover,
        "rollover_local_time": rollover_local_time.strftime("%H:%M"),
        "timezone": "Asia/Taipei",
        "calendar_verified": display_date is not None and next_rollover is not None,
        "readiness_implied": False,
    }


def dashboard_session_clock(
    observed: datetime,
    *,
    rollover_local_time: datetime_time = TW_DAY_TRADE_DASHBOARD_ROLLOVER,
) -> dict[str, Any]:
    parquet_root = DEFAULT_CALENDAR_PARQUET_ROOT
    path = _tw_holiday_schedule_path(parquet_root)
    try:
        stat = path.stat() if path is not None else None
        signature = (
            (str(path.resolve()), stat.st_ino, stat.st_size, stat.st_mtime_ns)
            if stat
            else ()
        )
    except OSError:
        signature = ()
    local = observed.astimezone(TAIPEI)
    # Concurrent cold notifications, status and details must not all verify
    # the same calendar from disk before any of them populates the cache.
    with _SESSION_CLOCK_BUILD_LOCK:
        return dict(
            _session_clock_cached(
                local.date().isoformat(),
                local.time() >= rollover_local_time,
                parquet_root,
                signature,
                rollover_local_time,
            )
        )


def build_dashboard_revision(
    *,
    state_dir: Path,
    discord_service_status_path: Path | None = None,
    discord_markets_field: str = "day_trade_markets",
    discord_engine_revision_field: str = "engine_state_revision",
    now: datetime | None = None,
    _engine_receipt: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Return the tiny cross-service commit/ack state used for fast polling."""

    observed = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    root = Path(state_dir)
    engine = dict(_engine_receipt) if _engine_receipt is not None else load_service_sync(root)
    if engine is None:
        try:
            status = _object(root / "status.json")
        except (OSError, ValueError, json.JSONDecodeError):
            status = {}
        engine = {
            "state_revision": status.get("state_revision"),
            "content_revision": status.get("content_revision"),
            "engine_run_id": status.get("engine_run_id"),
            "published_at": status.get("updated_at"),
            "enabled_markets": sorted((status.get("modes") or {}).keys()),
            "modes": status.get("modes") or {},
        }

    bot_path = (
        Path(discord_service_status_path)
        if discord_service_status_path is not None
        else None
    )
    try:
        bot = read_json_object(bot_path) if bot_path is not None else None
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        bot = None

    engine_revision = int(engine.get("state_revision") or 0)
    content_revision = int(engine.get("content_revision") or engine_revision)
    bot_revision = int((bot or {}).get(discord_engine_revision_field) or 0)
    engine_markets = sorted(str(item) for item in engine.get("enabled_markets") or ())
    bot_markets = sorted(
        str(item) for item in (bot or {}).get(discord_markets_field) or ()
    )
    engine_liveness_at = engine.get("heartbeat_at") or engine.get("published_at")
    engine_age = age_seconds(engine_liveness_at, now=observed)
    bot_age = age_seconds((bot or {}).get("updated_at"), now=observed)
    bot_fresh = bot_age is not None and bot_age <= 5.0
    bot_connected = bool((bot or {}).get("discord_connected", False))
    synchronized = bool(
        bot is not None
        and bot_fresh
        and bot_connected
        and engine_revision > 0
        and bot_revision == engine_revision
        and bot_markets == engine_markets
    )
    if bot_path is None:
        status_text = "engine_committed"
    elif bot is None or not bot_fresh:
        status_text = "discord_stale"
    elif not bot_connected:
        status_text = "discord_connecting"
    elif bot_revision != engine_revision or bot_markets != engine_markets:
        status_text = "catching_up"
    else:
        status_text = "synchronized"

    preopen_revision = "none"
    if bot_path is not None:
        preopen_path = bot_path.with_name("preopen_readiness.json")
        try:
            preopen_stat = preopen_path.stat()
            preopen_revision = f"{preopen_stat.st_size}:{preopen_stat.st_mtime_ns}"
        except OSError:
            preopen_revision = "missing"

    session_rollover_time = (
        datetime_time(13, 0)
        if discord_markets_field == "overnight_markets"
        else TW_DAY_TRADE_DASHBOARD_ROLLOVER
    )
    session_clock = (
        dashboard_session_clock(
            observed,
            rollover_local_time=session_rollover_time,
        )
        if discord_markets_field in {"day_trade_markets", "overnight_markets"}
        else {}
    )
    session_token = session_clock.get("display_session_date") or "unverified"
    return {
        "schema_version": 1,
        "generated_at_utc": observed.isoformat(timespec="milliseconds"),
        "revision_token": f"{content_revision}:{preopen_revision}:{session_token}",
        "session_clock": session_clock,
        "state_revision": engine_revision,
        "content_revision": content_revision,
        "engine_generation": hashlib.sha256(
            ("public_paper_engine_v1:" + engine["engine_run_id"]).encode()
        ).hexdigest()[:32] if isinstance(engine.get("engine_run_id"), str) and engine["engine_run_id"] else None,
        "engine_published_at": engine.get("published_at"),
        "engine_heartbeat_at": engine_liveness_at,
        "engine_age_seconds": (
            round(engine_age, 3) if engine_age is not None else None
        ),
        "enabled_markets": engine_markets,
        "discord": {
            "available": bot is not None,
            "connected": bot_connected,
            "updated_at": (bot or {}).get("updated_at"),
            "age_seconds": round(bot_age, 3) if bot_age is not None else None,
            "engine_state_revision": bot_revision,
            "day_trade_markets": bot_markets,
            "markets": bot_markets,
            "markets_field": discord_markets_field,
        },
        "status": status_text,
        "synchronized": synchronized,
        "revision_lag": max(0, engine_revision - bot_revision),
        "contract": (
            "Discord publishes immutable signals; the paper engine owns the ledger "
            "and publishes this commit revision last; the dashboard is read-only."
        ),
    }


def _object(path: Path, *, use_cache: bool = True) -> dict[str, Any]:
    from stockagent.live.tw_day_trade_service_sync import captured_paper_object
    captured = captured_paper_object(path)
    if captured is not None:
        return captured
    cache_key = path.resolve()
    signature = metadata_signature(path.stat())
    record_captured_paper_dependency(("json", str(cache_key)), signature,
        lambda: metadata_signature(path.stat()))
    if use_cache:
        with _OBJECT_CACHE_LOCK:
            cached = _OBJECT_CACHE.get(cache_key)
            if cached is not None and cached[0] == signature:
                return dict(cached[2])
    # Bind bytes to the open descriptor, not a new pathname after replacement.
    with open_paper_journal(path, "rb") as stream:
        opened = metadata_signature(os.fstat(stream.fileno()))
        raw = stream.read()
        finished = metadata_signature(os.fstat(stream.fileno()))
    payload = private_json.loads(raw)
    if not isinstance(payload, dict):
        raise ValueError(f"JSON root is not an object: {path}")
    if MANIFEST_KEY in payload:
        # Never cache a decoded manifest by its parent inode alone: child
        # corruption must fail even when state.json itself did not change.
        return expand_paper_state(payload, path.parent, use_cache=use_cache)
    if (
        use_cache
        and signature == opened == finished == metadata_signature(path.stat())
    ):
        digest = hashlib.blake2b(raw, digest_size=16).digest()
        with _OBJECT_CACHE_LOCK:
            _OBJECT_CACHE[cache_key] = (signature, digest, payload)
            while len(_OBJECT_CACHE) > 512:
                _OBJECT_CACHE.pop(next(iter(_OBJECT_CACHE)))
    return dict(payload)


def _unattended_guardian_status(*, path: Path, observed: datetime) -> dict[str, Any]:
    try:
        receipt = _object(path)
    except (OSError, ValueError, json.JSONDecodeError):
        return {
            "status": "missing",
            "ready": False,
            "age_seconds": None,
            "failure_count": 1,
            "warning_count": 0,
            "action_count": 0,
            "components": {},
        }
    receipt_age = age_seconds(receipt.get("observed_at_taipei"), now=observed)
    components = receipt.get("components")
    components = dict(components) if isinstance(components, Mapping) else {}
    time_sync = components.get("time_sync")
    source_events = components.get("source_events")
    runtime_sync = components.get("runtime_sync")
    public_dashboard = components.get("public_dashboard")
    post_close = components.get("post_close_flat")
    disks = components.get("disks")
    disk_rows = dict(disks) if isinstance(disks, Mapping) else {}
    return {
        "status": str(receipt.get("status") or "unknown"),
        "ready": bool(receipt.get("ready") is True),
        "observed_at_taipei": receipt.get("observed_at_taipei"),
        "age_seconds": round(receipt_age, 3) if receipt_age is not None else None,
        "failure_count": len(receipt.get("failures") or ()),
        "warning_count": len(receipt.get("warnings") or ()),
        "action_count": len(receipt.get("actions") or ()),
        "simulation_only": receipt.get("simulation_only") is True,
        "production_order_possible": bool(
            receipt.get("production_order_possible", True)
        ),
        "components": {
            "time_sync": bool(
                isinstance(time_sync, Mapping) and time_sync.get("ready") is True
            ),
            "source_events": bool(
                isinstance(source_events, Mapping)
                and source_events.get("ready") is True
            ),
            "runtime_sync": bool(
                isinstance(runtime_sync, Mapping) and runtime_sync.get("ready") is True
            ),
            "public_dashboard": bool(
                isinstance(public_dashboard, Mapping)
                and public_dashboard.get("ready") is True
            ),
            "post_close_flat": bool(
                isinstance(post_close, Mapping) and post_close.get("ready") is True
            ),
            **(
                {
                    "post_close_accounting": bool(
                        components["post_close_accounting"].get("ready")
                    )
                }
                if isinstance(components.get("post_close_accounting"), Mapping)
                else {}
            ),
            "disk": bool(
                disk_rows
                and all(
                    isinstance(row, Mapping) and row.get("ready") is True
                    for row in disk_rows.values()
                )
            ),
        },
    }


def _as_path(path: Path, value: Any) -> Path | None:
    if value in ("", None):
        return None
    candidate = Path(str(value))
    if not candidate.is_absolute():
        candidate = path / candidate
    return candidate


def _read_signal_feature_record(summary_path: Path) -> dict[str, Any]:
    try:
        signature = summary_path.stat()
    except OSError:
        return {"drivers": []}
    cache_key = (
        signature.st_dev,
        signature.st_ino,
        signature.st_size,
        signature.st_mtime_ns,
        signature.st_ctime_ns,
    )
    with _SIGNAL_FEATURE_SUMMARY_CACHE_LOCK:
        cached = _SIGNAL_FEATURE_SUMMARY_CACHE.get(cache_key)
        if cached is not None:
            return {**cached, "drivers": list(cached["drivers"])}
    try:
        summary = _object(summary_path)
        # Only the canonical reader can certify stable descriptor/path bytes.
        # Manifests are intentionally absent from its parent-inode cache, so
        # child validation cannot be bypassed by this derived feature cache.
        with _OBJECT_CACHE_LOCK:
            source_cache = _OBJECT_CACHE.get(summary_path.resolve())
        stable = (
            source_cache is not None
            and source_cache[0] == cache_key == metadata_signature(summary_path.stat())
        )
    except (OSError, ValueError, json.JSONDecodeError):
        return {"drivers": []}
    publication = summary.get("source_publication_contract") or {}
    explanation = summary.get("model_explanation")
    withheld = (publication.get("feature_proxy_publication_allowed") is False
                or isinstance(explanation, Mapping)
                and explanation.get("feature_proxy_publication_allowed") is False)
    raw_drivers = (
        explanation.get("all_feature_drivers")
        if isinstance(explanation, Mapping)
        else None
    )
    if not isinstance(raw_drivers, list):
        raw_drivers = (
            explanation.get("top_feature_drivers")
            if isinstance(explanation, Mapping)
            else None
        )
    if withheld or not isinstance(raw_drivers, list):
        raw_drivers = []  # Never return private input/proxy values, even from stale summaries.
    drivers: list[dict[str, Any]] = []
    for item in raw_drivers:
        if not isinstance(item, Mapping):
            continue
        feature = str(item.get("feature") or "")
        if not feature:
            continue

        driver: dict[str, Any] = {"feature": feature}
        for field, raw_value in item.items():
            field_key = str(field)
            if field_key in {"feature", "_internal", "path", "source_path"}:
                continue
            if field_key == "weighted_abs_value":
                value = _finite_float(raw_value)
                driver[field_key] = value if value is not None else 0.0
            else:
                driver[field_key] = raw_value
        if not any(key != "feature" for key in driver):
            # Keep legacy fallback behavior for compatibility with older summaries.
            driver["weighted_abs_value"] = 0.0
        drivers.append(driver)
    record = {"drivers": drivers}
    if withheld:
        record.update(feature_proxy_publication_allowed=False,
                      publication_reason="model_derived_signals_only")
    for field in ("research_only", "historical_point_in_time_proven"):
        if type(publication.get(field)) is bool:
            record[field] = publication[field]
    cacheable = (
        stable
        and signature.st_size < 64 * 1024 * 1024
        and len(json.dumps(drivers, separators=(",", ":")).encode("utf-8"))
        <= _SIGNAL_FEATURE_SUMMARY_CACHE_MAX_ITEM_BYTES
    )
    with _SIGNAL_FEATURE_SUMMARY_CACHE_LOCK:
        if cacheable:
            if len(_SIGNAL_FEATURE_SUMMARY_CACHE) >= (
                _SIGNAL_FEATURE_SUMMARY_CACHE_MAX_ENTRIES
            ):
                _SIGNAL_FEATURE_SUMMARY_CACHE.pop(
                    next(iter(_SIGNAL_FEATURE_SUMMARY_CACHE))
                )
            _SIGNAL_FEATURE_SUMMARY_CACHE[cache_key] = record
    return {**record, "drivers": list(drivers)}


def _read_signal_feature_drivers(summary_path: Path) -> list[dict[str, Any]]:
    return _read_signal_feature_record(summary_path)["drivers"]


def _signal_row_key(row: Mapping[str, Any]) -> str:
    session_date = str(row.get("session_date") or "")
    market = str(row.get("market") or "")
    symbol = str(row.get("symbol") or "")
    signal_at = str(row.get("signal_at") or "")
    if session_date and market and symbol:
        if signal_at:
            return f"{session_date}|{market}|{symbol}|{signal_at}"
        return f"{session_date}|{market}|{symbol}"
    return ""


def _committed_scoped_repair_superseded_signals(
    state: Mapping[str, Any],
) -> frozenset[tuple[str, str, str]]:
    """Current read model hides only an explicitly committed failed attempt.

    The original journal remains authoritative audit history. A candidate or
    unrelated/newer signal cannot suppress another signal's observations.
    """
    identities = set()
    for market, mode in (state.get("modes") or {}).items():
        if not isinstance(mode, Mapping):
            continue
        proof = mode.get("opening_repair")
        if not isinstance(proof, Mapping):
            continue
        original_id = str(proof.get("original_signal_id") or "")
        committed_id = str(mode.get("signal_id") or "")
        day = str(mode.get("session_date") or "")[:10]
        if (proof.get("contract") == "never_filled_original_signal_append_only_minute_repair_v2"
                and proof.get("simulation_only") is True
                and proof.get("original_weights_preserved") is True
                and mode.get("simulation_replay") is True
                and original_id and day
                and committed_id.startswith(original_id + ":minute-repair:")
                and committed_id in (mode.get("processed_signal_ids") or ())):
            identities.add((day, str(market), original_id))
    return frozenset(identities)


def _signal_feature_roots(
    state: Mapping[str, Any], state_dir: Path
) -> tuple[dict[str, list[Path]], list[Path]]:
    mode_roots: dict[str, list[Path]] = {}
    fallback_roots: list[Path] = []
    for market, mode in (state.get("modes") or {}).items():
        if not isinstance(mode, Mapping):
            continue
        summary_path = _as_path(state_dir, mode.get("signal_source_path"))
        if (
            not summary_path
            or not summary_path.is_file()
            or summary_path.name != "summary.json"
        ):
            continue
        roots = summary_path.parent.parent.parent
        if not roots:
            continue
        market_key = str(market)
        mode_roots.setdefault(market_key, [])
        if roots not in mode_roots[market_key]:
            mode_roots[market_key].append(roots)
        if roots not in fallback_roots:
            fallback_roots.append(roots)
    return mode_roots, fallback_roots


def _lookup_signal_feature_drivers(
    state_dir: Path,
    state: Mapping[str, Any],
    rows: list[Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    output: dict[str, dict[str, Any]] = {}
    if not rows:
        return output
    market_roots, fallback_roots = _signal_feature_roots(state, state_dir)
    # Cache both present and absent exact candidates for one response only.
    # Many rows share a decision, but another row can name a different direct
    # path for that decision, so a miss must never be cached by signal_id.
    checked: dict[Path, dict[str, Any] | None] = {}
    for row in rows:
        signal_id = str(row.get("signal_id") or "")
        if not signal_id:
            continue
        session_date = str(row.get("session_date") or "")[:10]
        market = str(row.get("market") or "")
        row_key = _signal_row_key(row)
        if signal_id in output:
            if row_key:
                output.setdefault(row_key, output[signal_id])
            continue
        candidates: list[Path] = []
        direct_path = _as_path(state_dir, row.get("signal_source_path"))
        if direct_path:
            candidates.append(direct_path)
        candidate_roots = []
        candidate_roots.extend(market_roots.get(market, []))
        candidate_roots.extend(fallback_roots)
        for candidate_root in candidate_roots:
            if session_date:
                candidates.append(
                    candidate_root / session_date / signal_id / "summary.json"
                )
        for candidate in candidates:
            if candidate not in checked:
                checked[candidate] = (_read_signal_feature_record(candidate)
                    if candidate.name == "summary.json" and candidate.is_file() else None)
            record = checked[candidate]
            if record is None:
                continue
            if record["drivers"] or record.get("feature_proxy_publication_allowed") is False:
                output[signal_id] = record
                if row_key:
                    output.setdefault(row_key, record)
                break
    return output


def _signal_valuation_position(position: Mapping[str, Any]) -> dict[str, Any]:
    """Reuse canonical accounting, exposing only the signal's valuation DTO."""
    safe = _safe_position(position)
    fields = (
        "position_id", "market", "session_date", "symbol", "signal_id",
        "filled_shares", "signed_shares", "entry_price", "entry_at",
        "historical_open_fallback_fill", "recorded_at_basis", "replay_generated_at",
        "last_mark_price", "last_mark_quote_source", "last_quote_at", "last_complete_net_pnl_twd",
        "realized_net_pnl_twd", "unrealized_net_pnl_twd", "total_net_pnl_twd",
        "reconciled_total_net_pnl_twd", "net_pnl_twd", "valuation_stale",
        "exit_price", "exit_at", "exit_exchange_at", "last_exit_price", "last_exit_at",
        "exit_replay_contract", "exit_reconstructed_at", "exit_simulation_replay",
        "recovery_original_entries_unchanged",
        "nontrade_settlement_contract", "nontrade_settlement_shares", "nontrade_accounting_at",
        "nontrade_reference_observed_at", "nontrade_reference_before_entry", "nontrade_reference_time_unknown",
        "nontrade_assumed_exit_fee_twd", "nontrade_settlement_net_pnl_twd", "execution_realized_net_pnl_twd",
        "broker_first_execution",
    )
    return {"contract": "signal_ledger_valuation_v1",
            **{field: safe[field] for field in fields if field in safe}}


def _signal_position_overlays(
    state: Mapping[str, Any],
    *, rows: list[Mapping[str, Any]] | None = None,
) -> tuple[dict[tuple[str, str, str, str], Mapping[str, Any]], str]:
    """Fingerprint only position fields used to amend a cached signal page."""

    selected = ({(str(row.get("session_date") or "")[:10], str(row.get("market") or ""),
                  str(row.get("symbol") or ""), str(row.get("signal_id") or "")) for row in rows}
                if rows is not None else None)
    overlays: dict[tuple[str, str, str, str], Mapping[str, Any]] = {}
    for raw_mode in (state.get("modes") or {}).values():
        if not isinstance(raw_mode, Mapping):
            continue
        for position in (raw_mode.get("positions") or {}).values():
            if not isinstance(position, Mapping):
                continue
            identity = (
                str(position.get("session_date") or "")[:10],
                str(position.get("market") or raw_mode.get("market") or ""),
                str(position.get("symbol") or ""),
                str(position.get("signal_id") or ""),
            )
            if selected is not None and identity not in selected:
                continue
            overlays[identity] = position
        for order in (raw_mode.get("pending_entry_orders") or {}).values():
            if not isinstance(order, Mapping) or order.get("status") != "cancelled_entry_price_guard":
                continue
            template = order.get("position") or {}
            if not isinstance(template, Mapping):
                continue
            identity = (
                str(template.get("session_date") or "")[:10],
                str(template.get("market") or raw_mode.get("market") or ""),
                str(template.get("symbol") or ""),
                str(template.get("signal_id") or ""),
            )
            if selected is not None and identity not in selected:
                continue
            # A cancelled zero-fill order is NOT a position. Overlay only its
            # non-price rejection metadata; keep private quote prices private.
            overlay = dict(overlays[identity]) if identity in overlays else {"_entry_rejection_only": True}
            overlay["entry_remainder_rejection"] = {
                "reason": order.get("last_wait_reason"),
                "cancelled_at": order.get("cancelled_at"),
                "cancelled_shares": int(order.get("remaining_shares") or 0),
                "entry_price_guard_contract": order.get("entry_price_guard_contract"),
            }
            overlays[identity] = overlay
        if raw_mode.get("day_trade_signal_update_policy") == "progressive_open_reference_rebalance_v1":
            inventory: dict[str, list[int]] = {}
            for position in (raw_mode.get("positions") or {}).values():
                signed = int(position.get("signed_shares") or 0)
                if signed:
                    value = inventory.setdefault(str(position["symbol"]), [0, 0])
                    value[0] += signed
                    value[1] += 1
            for symbol, target in (raw_mode.get("signal_inventory_targets") or {}).items():
                identity = (str(raw_mode.get("session_date") or ""), str(raw_mode.get("market") or ""),
                            symbol, str(raw_mode.get("signal_id") or ""))
                if selected is not None and identity not in selected:
                    continue
                # This is current inventory, NOT a fill attributed to the
                # latest signal. Original acquisition cohorts stay separate.
                overlay = dict(overlays.get(identity) or {"_entry_rejection_only": True})
                signed, cohorts = inventory.get(symbol, [0, 0])
                reduction = (raw_mode.get("signal_reductions") or {}).get(symbol) or {}
                overlay["current_target_inventory"] = {"signed_shares": signed, "cohort_count": cohorts,
                    "reduction_requested_shares": int(reduction.get("requested_shares") or 0),
                    "reduction_filled_shares": int(reduction.get("filled_shares") or 0),
                    "target_signed_shares": target,
                    "signal_revision": (raw_mode.get("opening_signal_revision") or {}).get("index")}
                overlays[identity] = overlay
    if not overlays:
        return overlays, ""
    material = []
    for identity, position in sorted(overlays.items()):
        completion = position.get("manual_entry_completion")
        if not isinstance(completion, Mapping):
            completion = {}
        material.append((
            identity,
            str(position.get("filled_shares")),
            str(position.get("requested_shares")),
            str(position.get("entry_price")),
            str(completion.get("contract")),
            str(completion.get("recorded_at")),
            str(completion.get("broker_fill")),
            None if position.get("_entry_rejection_only") else _signal_valuation_position(position),
            position.get("entry_remainder_rejection"),
            position.get("current_target_inventory"),
        ))
    encoded = json.dumps(material, separators=(",", ":")).encode("utf-8")
    return overlays, hashlib.sha256(encoded).hexdigest()


def _signal_position_source_signature(path: Path) -> tuple[int, ...] | None:
    try:
        result = metadata_signature(path.stat())
    except FileNotFoundError:
        result = None
    record_captured_paper_dependency(("signal_archive", str(path.resolve())), result,
        lambda: _signal_position_source_signature(path))
    return result


def _signal_page_position_overlays(
    root: Path, state: Mapping[str, Any], rows: list[Mapping[str, Any]],
    current: Mapping[tuple[str, str, str, str], Mapping[str, Any]],
) -> tuple[dict[tuple[str, str, str, str], Mapping[str, Any]], tuple]:
    """Join only this signal page's exact archived acquisitions.

    Current decisions use the in-memory state only. Historical pages read the
    canonical per-session/mode archives, not the independently sorted first
    page of positions and not the whole position-history index.
    """
    requested: dict[str, set[str]] = {}
    identities = set()
    for row in rows:
        market, day = str(row.get("market") or ""), str(row.get("session_date") or "")[:10]
        signal_id = str(row.get("signal_id") or "")
        mode = (state.get("modes") or {}).get(market) or {}
        current_day = str(mode.get("session_date") or "")[:10]
        if not signal_id or not current_day or not day or day >= current_day:
            continue
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", market) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
            raise ValueError("invalid archived signal identity")
        requested.setdefault(day, set()).add(market)
        identities.add((day, market, str(row.get("symbol") or ""), signal_id))
    if not requested:
        return dict(current), ()
    paths = sorted(root / directory / day / f"{market}.json"
                   for day, markets in requested.items() for market in markets
                   for directory in ("position_history", OVERNIGHT_POSITION_HISTORY_DIRNAME))
    sources = tuple((str(path), _signal_position_source_signature(path)) for path in paths)
    matched: dict[tuple[str, str, str, str], list[Mapping[str, Any]]] = {}
    for day, markets in requested.items():
        for position in _historical_positions(root, day, markets=frozenset(markets)):
            identity = (str(position.get("session_date") or "")[:10], str(position.get("market") or ""),
                        str(position.get("symbol") or ""), str(position.get("signal_id") or ""))
            if identity in identities:
                matched.setdefault(identity, []).append(position)
    # A carry can appear in later inventory-session archives under the same
    # original acquisition date. Never mistake its earlier open snapshot for
    # the final lifecycle. Use the existing canonical deduplicating locator
    # reader only for unresolved filled/carry cohorts, not every historical
    # page and never for current opening signals.
    unresolved = set()
    for row in rows:
        identity = (str(row.get("session_date") or "")[:10], str(row.get("market") or ""),
                    str(row.get("symbol") or ""), str(row.get("signal_id") or ""))
        candidates = matched.get(identity) or []
        if identity in identities and (any(int(item.get("signed_shares") or 0) for item in candidates)
                or (int(row.get("filled_shares") or 0) > 0 and len(candidates) != 1)):
            unresolved.add(identity)
    if unresolved:
        markets = {identity[1] for identity in unresolved}
        index = (_position_history_index(root, market=next(iter(markets))) if len(markets) == 1
                 else _position_history_index(root))
        keys = {(identity[1], identity[2]) for identity in unresolved}
        # Locator dates are INVENTORY dates; a later carry archive retains
        # the acquisition's original session/signal only in its actual row.
        entries = [entry for entry in index.entries if (entry.market, entry.symbol) in keys]
        hydrated = _rehydrate_position_entries(index, entries)
        for identity in unresolved:
            matched.pop(identity, None)
        for position in hydrated.values():
            identity = (str(position.get("session_date") or "")[:10], str(position.get("market") or ""),
                        str(position.get("symbol") or ""), str(position.get("signal_id") or ""))
            if identity in unresolved:
                matched.setdefault(identity, []).append(position)
        extra = [(str(root / row[0]), tuple(row[1:])) for row in index.source_signature]
        directories = {root / directory for directory in ("position_history", OVERNIGHT_POSITION_HISTORY_DIRNAME)}
        directories.update(path.parent for path in index.sources)
        extra.extend((str(path), _signal_position_source_signature(path)) for path in sorted(directories))
        combined = dict(sources)
        for path, signature in extra:
            if path in combined and combined[path] != signature:
                raise DashboardSnapshotChanged("archived valuation changed before carry lookup")
            combined[path] = signature
        sources = tuple(combined.items())
    if any(_signal_position_source_signature(Path(path)) != signature for path, signature in sources):
        raise DashboardSnapshotChanged("archived signal valuation changed during read")
    overlays = dict(current)
    for identity, positions in matched.items():
        # Never choose an arbitrary cohort or invent an aggregate. Existing
        # current-state overlays remain authoritative on a duplicate identity.
        if len(positions) != 1:
            continue
        live = overlays.get(identity)
        if live is None or live.get("_entry_rejection_only"):
            merged = dict(positions[0]) | dict(live or {})
            merged.pop("_entry_rejection_only", None)
            overlays[identity] = merged
    return overlays, sources


def _overlay_signal_page_rows(
    source_rows: list[Mapping[str, Any]],
    overlays: Mapping[tuple[str, str, str, str], Mapping[str, Any]],
    futures_catalog: Any,
) -> list[dict[str, Any]]:
    page: list[dict[str, Any]] = []
    for source_row in source_rows:
        row = dict(source_row)
        overlay = overlays.get((
            str(row.get("session_date") or "")[:10],
            str(row.get("market") or ""),
            str(row.get("symbol") or ""),
            str(row.get("signal_id") or ""),
        ))
        if isinstance(overlay, Mapping) and not overlay.get("_entry_rejection_only"):
            # A signal page must not rely on an independently paginated
            # position page to establish whether this exact signal was filled.
            row["position"] = _signal_valuation_position(overlay)
            current_filled = int(overlay.get("filled_shares") or 0)
            ledger_filled = int(row.get("filled_shares") or 0)
            if current_filled > ledger_filled:
                row["initial_filled_shares"] = ledger_filled
                row["filled_shares"] = current_filled
                row["requested_shares"] = int(
                    overlay.get("requested_shares") or row.get("requested_shares") or 0
                )
                row["target_unsubmitted_shares"] = max(
                    0, int(row["requested_shares"]) - current_filled
                )
                row["execution_price"] = overlay.get("entry_price")
                row["status"] = (
                    "ready" if int(row["target_unsubmitted_shares"]) == 0
                    else "partial_depth"
                )
                row["reason"] = "paper_entry_completed_after_initial_execution"
                completion = overlay.get("manual_entry_completion")
                if isinstance(completion, Mapping):
                    row["entry_completion_contract"] = completion.get("contract")
                    row["entry_completion_recorded_at"] = completion.get("recorded_at")
                    row["entry_completion_broker_fill"] = bool(
                        completion.get("broker_fill")
                    )
        rejection = overlay.get("entry_remainder_rejection") if isinstance(overlay, Mapping) else None
        if isinstance(overlay, Mapping) and "current_target_inventory" in overlay:
            row["current_target_inventory"] = dict(overlay["current_target_inventory"])
            for field in ("reduction_requested_shares", "reduction_filled_shares"):
                row[field] = row["current_target_inventory"].get(field, 0)
        if isinstance(rejection, Mapping):
            row["entry_remainder_rejection"] = dict(rejection)
            row["initial_execution_reason"] = row.get("reason")
            row["reason"] = rejection.get("reason")
            row["status"] = "partial_depth" if int(row.get("filled_shares") or 0) else "skipped"
        row["stock_futures"] = futures_catalog.membership(
            str(row.get("symbol") or "")
        )
        if bool(row.get("counterfactual_open_replay")):
            row["open_reconstructed_at"] = row.get("open_reconstructed_at") or row.get(
                "signal_at"
            )
        page.append(row)
    return page


def _overlay_broker_first_execution(page, state):
    """Attach only the latest exact intent observation for selected page rows.

    This is outside the cached immutable signal page so a late report does not
    require reindexing history or reusing a stale response. Nothing from the
    private broker book is copied without the public field allowlist.
    """
    from stockagent.live.tw_day_trade_broker_first import overlay_broker_first_execution

    return overlay_broker_first_execution(page, state)


class _VerifiedTailRows(list):
    """Projected rows plus bounded physical-line provenance for append reuse."""

    __slots__ = ("line_slots", "source_size", "prefix_sha256", "terminated", "journal_head")

    def __init__(self, slots, size, digest, terminated, journal_head=None):
        super().__init__(row for _, row in slots if row is not None)
        self.line_slots = tuple(slots)
        self.source_size = size
        self.prefix_sha256 = digest.hexdigest() if digest is not None else None
        self.terminated = terminated
        self.journal_head = journal_head


def _jsonl_tail_start(handle, size_bytes: int, maximum_rows: int, *, minimum_offset: int = 0) -> int:
    cursor = size_bytes
    remaining = maximum_rows
    if cursor:
        handle.seek(cursor - 1)
        remaining += handle.read(1) == b"\n"
    while cursor > minimum_offset:
        chunk_size = min(1 << 20, cursor - minimum_offset)
        cursor -= chunk_size
        handle.seek(cursor)
        chunk = handle.read(chunk_size)
        newline_count = chunk.count(b"\n")
        if newline_count >= remaining:
            boundary = len(chunk)
            for _ in range(remaining):
                boundary = chunk.rfind(b"\n", 0, boundary)
            return cursor + boundary + 1
        remaining -= newline_count
    return minimum_offset


def _hash_jsonl_prefix(handle, size_bytes: int):
    digest = hashlib.sha256()
    handle.seek(0)
    remaining = size_bytes
    while remaining:
        chunk = handle.read(min(1 << 20, remaining))
        if not chunk:
            raise OSError("JSONL source truncated while validating its prefix")
        digest.update(chunk)
        remaining -= len(chunk)
    return digest


def _tail_file_signature(stat) -> tuple[int, ...]:
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _read_jsonl_tail(
    path: Path,
    maximum_rows: int,
    size_bytes: int,
    row_projection: Callable[[dict[str, Any]], dict[str, Any]] | None,
    row_decoder: Callable[[bytes], Any] | None = None,
    *,
    verified_append: bool = False,
) -> list[dict[str, Any]]:
    """Read the last N physical JSONL lines without retaining the raw tail.

    Find its byte boundary in bounded blocks, then decode one line at a time.
    Blank lines still count toward N, and LF/CRLF and an unterminated last line
    retain the original tail semantics. Never consume a concurrent append past
    the observed size. Projection happens before a decoded row is retained.
    """
    result: list[dict[str, Any]] = []
    with open_paper_journal(path, "rb") as handle:
        start = _jsonl_tail_start(handle, size_bytes, maximum_rows)
        snapshot = snapshot_of(handle)
        digest = _hash_jsonl_prefix(handle, start) if verified_append and snapshot is None else None
        slots = []
        terminated = True
        handle.seek(start)
        while handle.tell() < size_bytes:
            offset = handle.tell()
            line = handle.readline(size_bytes - handle.tell())
            if not line:
                break
            if digest is not None:
                digest.update(line)
            terminated = line.endswith(b"\n")
            row = None
            if not line.strip():
                payload = None
            else:
                payload = row_decoder(line) if row_decoder else json.loads(line.decode("utf-8"))
            if isinstance(payload, dict):
                row = row_projection(payload) if row_projection else payload
                result.append(row)
            if verified_append:
                slots.append((offset, row))
        if verified_append:
            return _VerifiedTailRows(slots, size_bytes, digest, terminated,
                                     snapshot.head["sha256"] if snapshot is not None else None)
    return result


def _read_verified_jsonl_append(path, maximum_rows, signature, cached, row_projection, row_decoder):
    """Validate ALL old bytes before reusing a single previously decoded row.

    Legacy files retain complete-prefix hashing. An enrolled immutable stream
    may instead prove exact byte ancestry from its content-addressed parent;
    inode/size growth alone never authorizes skipping rewrite detection.
    """
    previous_signature, previous = cached
    if (not isinstance(previous, _VerifiedTailRows)
            or previous_signature[:2] != signature[:2]
            or signature[2] <= previous.source_size):
        return None
    decode_start = previous.source_size
    if not previous.terminated and previous.line_slots:
        decode_start = previous.line_slots[-1][0]
    with open_paper_journal_from_parent(
        path, parent_head=previous.journal_head, parent_size=previous.source_size,
        minimum_offset=max(0, decode_start - 1),
    ) as handle:
        if _tail_file_signature(os.fstat(handle.fileno())) != signature:
            return None
        # The old physical-line offsets already locate that part of the tail.
        # Scan only appended bytes (plus a previously unterminated final line),
        # not the same potentially-huge N-line window again.
        start = _jsonl_tail_start(handle, signature[2], maximum_rows, minimum_offset=decode_start)
        if start >= previous.source_size:
            if start != decode_start:
                # No old physical line survives. Decode only the new last N
                # lines, ignoring corrupt older lines exactly as a cold read.
                return None
        snapshot = snapshot_of(handle)
        if snapshot is not None and snapshot.extends(previous.journal_head, previous.source_size):
            digest = None
        else:
            if previous.prefix_sha256 is None:
                return None
            digest = _hash_jsonl_prefix(handle, previous.source_size)
            if digest.hexdigest() != previous.prefix_sha256:
                return None
        # A valid unterminated object may acquire more bytes or split CRLF.
        # Remove and re-read it. Blank/nonobject rows still occupy deque slots.
        slots = deque(((offset, row) for offset, row in previous.line_slots
                       if offset < decode_start), maxlen=maximum_rows)
        handle.seek(max(start, decode_start))
        terminated = True
        while handle.tell() < signature[2]:
            offset = handle.tell()
            line = handle.readline(signature[2] - offset)
            if not line:
                break
            if digest is not None:
                digest.update(line[max(0, previous.source_size - offset):])
            terminated = line.endswith(b"\n")
            payload = (row_decoder(line) if row_decoder else json.loads(line.decode("utf-8"))) if line.strip() else None
            row = (row_projection(payload) if row_projection else payload) if isinstance(payload, dict) else None
            slots.append((offset, row))
        return _VerifiedTailRows(slots, signature[2], digest, terminated,
                                 snapshot.head["sha256"] if snapshot is not None else None)


def _opening_tail_projection_path(
    path: Path, maximum_rows: int, *, contract: str = _OPENING_TAIL_PROJECTION_CONTRACT,
) -> Path | None:
    cache_root = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
    if not cache_root or not Path(cache_root).is_dir():
        return None
    identity = [str(path.resolve()), maximum_rows, contract]
    digest = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
    return Path(cache_root) / f"opening-tail-projection-v1-{digest}.json"


def _load_opening_tail_projection(
    cache_path: Path, path: Path, maximum_rows: int, *,
    contract: str = _OPENING_TAIL_PROJECTION_CONTRACT,
):
    """Restore only a byte-generation-bound derived tail, never source truth.

    A changed raw prefix still goes through the existing complete SHA check in
    the append reader. Replacements/ctime-only rewrites cannot become hits.
    Cache damage is a miss; damage in the authoritative JSONL still raises.
    """
    try:
        fd = os.open(cache_path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as handle:
            before = os.fstat(handle.fileno())
            if not stat_module.S_ISREG(before.st_mode) or before.st_size > _TAIL_PROJECTION_MAX_BYTES:
                return None
            body = handle.read(_TAIL_PROJECTION_MAX_BYTES + 1)
            if _tail_file_signature(before) != _tail_file_signature(os.fstat(handle.fileno())):
                return None
        if _tail_file_signature(before) != _tail_file_signature(cache_path.lstat()):
            return None
        prefix_marker, checksum_marker = b'{"payload":', b',"sha256":"'
        boundary = body.rfind(checksum_marker)
        checksum = body[boundary + len(checksum_marker):] if boundary >= 0 else b""
        if (body.startswith(prefix_marker) and boundary >= len(prefix_marker)
                and len(checksum) == 66 and checksum.endswith(b'"}')):
            # Canonical writes already store exactly the bytes whose SHA was
            # recorded. Check the bytes before parsing, instead of sorting and
            # encoding all decoded diagnostics again on every process restart.
            encoded = body[len(prefix_marker):boundary]
            if hashlib.sha256(encoded).hexdigest().encode("ascii") != checksum[:64]:
                return None
            value = private_json.loads(encoded)
        else:
            # Older non-compact envelopes retain their semantic checksum check.
            envelope = private_json.loads(body)
            value = envelope["payload"]
            if envelope["sha256"] != hashlib.sha256(private_json.ledger_bytes(value)).hexdigest():
                return None
        if (value["contract"] != contract
                or value["source"] != str(path.resolve()) or value["maximum_rows"] != maximum_rows):
            return None
        generation, slots = value["generation"], value["line_slots"]
        prefix = value["prefix_sha256"]
        if (not isinstance(generation, list) or len(generation) != 5
                or any(type(item) is not int or item < 0 for item in generation)
                or not isinstance(prefix, str) or re.fullmatch(r"[0-9a-f]{64}", prefix) is None
                or type(value["terminated"]) is not bool
                or not isinstance(slots, list) or len(slots) > maximum_rows):
            return None
        previous_offset = -1
        for slot in slots:
            if (not isinstance(slot, list) or len(slot) != 2
                    or type(slot[0]) is not int or not previous_offset < slot[0] < generation[2]
                    or slot[1] is not None and not isinstance(slot[1], dict)):
                return None
            previous_offset = slot[0]
        restored = _VerifiedTailRows(slots, generation[2], None, value["terminated"])
        restored.prefix_sha256 = prefix
        return tuple(generation), restored
    except (OSError, KeyError, TypeError, ValueError, RecursionError, OverflowError):
        return None


def _store_opening_tail_projection(cache_path: Path, path: Path, maximum_rows: int,
                                   signature: tuple[int, ...], rows: list, *,
                                   contract: str = _OPENING_TAIL_PROJECTION_CONTRACT) -> None:
    if not isinstance(rows, _VerifiedTailRows) or rows.journal_head is not None:
        return
    try:
        value = {"contract": contract, "source": str(path.resolve()),
                 "maximum_rows": maximum_rows, "generation": list(signature),
                 "prefix_sha256": rows.prefix_sha256, "terminated": rows.terminated,
                 "line_slots": rows.line_slots}
        payload = private_json.ledger_bytes(value)
        digest = hashlib.sha256(payload).hexdigest().encode("ascii")
        encoded = b'{"payload":' + payload + b',"sha256":"' + digest + b'"}'
        if len(encoded) <= _TAIL_PROJECTION_MAX_BYTES:
            _atomic_private_bytes(cache_path, encoded)
    except (OSError, TypeError, ValueError, RecursionError, OverflowError):
        pass  # An optional derived cache cannot invalidate a valid source read.


def _tail(
    path: Path,
    maximum_rows: int,
    *,
    row_projection: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    row_decoder: Callable[[bytes], Any] | None = None,
    verified_append: bool = False,
) -> list[dict[str, Any]]:
    if maximum_rows <= 0 or not path.is_file():
        return []
    cache_key = (path.resolve(), int(maximum_rows), row_projection, row_decoder, verified_append)
    # Public/member/owner requests join one identical cold read. Other sources
    # and projections stay independent; this is not a global concurrency cap.
    with _shared_query_lock(("jsonl_tail", *cache_key)):
        stat = path.stat()
        signature = _tail_file_signature(stat)
        with _TAIL_CACHE_LOCK:
            cached = _TAIL_CACHE.get(cache_key)
        projection_contract = (
            _OPENING_DIAGNOSTIC_PROJECTION_CONTRACT
            if row_decoder is _decode_opening_latency_row_for_dashboard
            else _OPENING_TAIL_PROJECTION_CONTRACT
        )
        projection_path = (
            _opening_tail_projection_path(path, maximum_rows, contract=projection_contract)
            if verified_append and row_projection is None
            and row_decoder in (_decode_opening_latency_row, _decode_opening_latency_row_for_dashboard)
            else None
        )
        if cached is None and projection_path is not None:
            cached = _load_opening_tail_projection(
                projection_path, path, maximum_rows, contract=projection_contract,
            )
        if cached and cached[0] == signature and _tail_file_signature(path.stat()) == signature:
            with _TAIL_CACHE_LOCK:
                if cache_key not in _TAIL_CACHE and len(_TAIL_CACHE) >= _TAIL_CACHE_MAX_ENTRIES:
                    _TAIL_CACHE.pop(next(iter(_TAIL_CACHE)))
                _TAIL_CACHE[cache_key] = cached
            return list(cached[1])
        result = (_read_verified_jsonl_append(path, maximum_rows, signature, cached, row_projection, row_decoder)
                  if verified_append and cached else None)
        if result is None:
            kwargs = {"verified_append": True} if verified_append else {}
            result = _read_jsonl_tail(path, maximum_rows, stat.st_size, row_projection, row_decoder, **kwargs)
        final_stat = path.stat()
        reusable = _tail_file_signature(final_stat) == signature
        if (not reusable and verified_append and isinstance(result, _VerifiedTailRows)
                and result.prefix_sha256 is not None and metadata_signature(final_stat)[:2] == signature[:2]
                and final_stat.st_size > result.source_size):
            # A continuously appended diagnostic must not force decoding the
            # same 10,000 rows forever. Prove every byte in the captured prefix
            # again before retaining its OLD generation; inode/size growth
            # alone is never append ancestry. The next read still validates
            # that prefix before consuming the suffix.
            with open_paper_journal(path, "rb") as handle:
                before = os.fstat(handle.fileno())
                reusable = (metadata_signature(before)[:2] == signature[:2]
                    and before.st_size >= result.source_size
                    and _hash_jsonl_prefix(handle, result.source_size).hexdigest() == result.prefix_sha256)
                after = os.fstat(handle.fileno())
                current = path.stat()
                reusable = (reusable and metadata_signature(after)[:2] == signature[:2]
                    and metadata_signature(current)[:2] == signature[:2]
                    and min(after.st_size, current.st_size) >= result.source_size)
        if reusable:
            with _TAIL_CACHE_LOCK:
                if cache_key not in _TAIL_CACHE and len(_TAIL_CACHE) >= _TAIL_CACHE_MAX_ENTRIES:
                    _TAIL_CACHE.pop(next(iter(_TAIL_CACHE)))
                _TAIL_CACHE[cache_key] = (signature, result)
            if projection_path is not None:
                _store_opening_tail_projection(
                    projection_path, path, maximum_rows, signature, result,
                    contract=projection_contract,
                )
        return list(result)


def _ledger_row_session_date(
    row: Mapping[str, Any], *, recorded_at_fallback: bool
) -> str:
    explicit = str(row.get("session_date") or "")[:10]
    if explicit:
        try:
            datetime_date.fromisoformat(explicit)
        except ValueError:
            return ""
        return explicit
    fallback_timestamp = row.get("recorded_at") or row.get("minute")
    if not recorded_at_fallback or not fallback_timestamp:
        return ""
    try:
        return _timestamp(fallback_timestamp).astimezone(TAIPEI).date().isoformat()
    except (TypeError, ValueError):
        return ""


def _ledger_line_session_date(line: bytes, *, recorded_at_fallback: bool) -> str:
    """Extract the index key without decoding a complete, often wide row.

    Every canonical execution ledger has a top-level ISO ``session_date``.
    Regex extraction makes index construction proportional to bytes copied,
    rather than to allocation of every nested JSON field.  If nested and
    top-level values ever disagree, or the field is absent, fall back to the
    strict JSON path so unusual/legacy rows retain the original semantics.
    Requested spans are always decoded and validated again before publication.
    """

    # Most canonical signal rows contain one date field and a large numeric
    # payload. Locate the literal with the bytes implementation; still scan
    # for a second literal and preserve the exact mixed/legacy JSON fallback.
    date_key = b'"session_date"'
    first = line.find(date_key)
    match = _SESSION_DATE_FIELD_PATTERN.match(line, first) if first >= 0 else None
    if match is not None and line.find(date_key, match.end()) < 0:
        day = _ledger_matched_day(match.group(1))
        if day:
            return day
    matches = {match.group(1) for match in _SESSION_DATE_FIELD_PATTERN.finditer(line)}
    if len(matches) == 1:
        day = _ledger_matched_day(next(iter(matches)))
        if day:
            return day
    payload = json.loads(line)
    if not isinstance(payload, Mapping):
        return ""
    return _ledger_row_session_date(payload, recorded_at_fallback=recorded_at_fallback)


@lru_cache(maxsize=512)
def _ledger_matched_day(raw: bytes) -> str:
    day = raw.decode("ascii")
    try:
        datetime_date.fromisoformat(day)
    except ValueError:
        return ""
    return day


def _ledger_index_blocks(handle: Any, *, length: int):
    """Yield only newline-complete bytes from the requested physical range.

    Partial legacy end-of-file records remain unindexed until the next
    observation. A final metadata fence still proves the captured generation.
    """
    remaining, tail = length, b""
    while remaining:
        block = handle.read(min(8 << 20, remaining))
        if not block:
            break
        remaining -= len(block)
        if tail:
            block = tail + block
        end = block.rfind(b"\n") + 1
        tail = block[end:]
        if len(tail) > _MAX_LEDGER_LINE_BYTES:
            raise ValueError("dashboard ledger line is too large")
        if end:
            yield block if end == len(block) else block[:end]


def _ledger_session_index(
    path: Path, *, recorded_at_fallback: bool = True, force_refresh: bool = False,
    observed_signature: tuple[int, int, int, int, int] | None = None,
    producer_catalog_only: bool = False,
) -> _LedgerSessionIndex | None:
    """Incrementally index append-only ledger byte spans by session date.

    Dashboard date discovery needs only a few dates and byte offsets. Keeping
    tens of thousands of decoded signal dictionaries merely to learn those
    dates amplified a 105 MiB ledger into hundreds of MiB of resident Python
    objects. This index parses each complete line once, retains only compact
    contiguous byte spans, and parses only appended bytes on later calls.
    A changed mutable archive still needs a complete prefix SHA check: size
    growth alone cannot prove its old sessions were not corrected as well.
    """

    source = Path(path)
    if not source.is_file():
        return None
    cache_key = (source.resolve(), bool(recorded_at_fallback))
    # One writer per exact source and index policy. Independent paper journals
    # must not wait behind a large prefix verification for another file.
    with _shared_query_lock(("ledger_session_index", *cache_key)):
        for _attempt in range(3):
            stat = source.stat()
            if observed_signature is not None and metadata_signature(stat) != observed_signature:
                if metadata_signature(stat)[:4] == observed_signature[:4]:
                    # Even a rejected handoff observed this earlier ctime.
                    # Preserve that invalidation evidence on an unobserved
                    # matching legacy index, including a disk-only one, so a
                    # retry cannot adopt its old spans under the new ctime.
                    rejected_index = _LEDGER_SESSION_INDEX_CACHE.get(cache_key)
                    if rejected_index is None:
                        rejected_index = _load_persistent_ledger_index(
                            source, recorded_at_fallback=recorded_at_fallback, stat=stat,
                        )
                    if rejected_index is not None and rejected_index.facts_signature is None and (
                        rejected_index.device, rejected_index.inode,
                        rejected_index.observed_size, rejected_index.modified_ns,
                    ) == observed_signature[:4]:
                        rejected_index.facts_signature = observed_signature
                        _LEDGER_SESSION_INDEX_CACHE[cache_key] = rejected_index
                raise DashboardSnapshotChanged(f"dashboard ledger changed before index handoff: {source}")
            cached = None if force_refresh or producer_catalog_only else _LEDGER_SESSION_INDEX_CACHE.get(cache_key)
            if cached is None and not force_refresh and not producer_catalog_only:
                cached = _load_persistent_ledger_index(
                    source,
                    recorded_at_fallback=recorded_at_fallback,
                    stat=stat,
                )
                if cached is None and source.name == "signals.jsonl" and not recorded_at_fallback:
                    cached = _checkpoint_signal_index(source, stat)
            if cached is None and not force_refresh:
                cached = _event_catalog_seed(source, stat=stat, recorded_at_fallback=recorded_at_fallback)
            if cached is not None:
                _LEDGER_SESSION_INDEX_CACHE[cache_key] = cached
            if cached is not None and cached.observed_size == stat.st_size and cached.changed_ns != stat.st_ctime_ns:
                generation = metadata_signature(stat)
                cached_generation = (cached.device, cached.inode, cached.observed_size,
                                     cached.modified_ns, cached.changed_ns)
                if _accepted_reseal_predecessor(source, generation, cached.journal_head) == cached_generation:
                    cached = replace(cached, modified_ns=generation[3], changed_ns=generation[4],
                                     facts_signature=observed_signature)
                    _LEDGER_SESSION_INDEX_CACHE[cache_key] = cached
                    _persist_ledger_index(source, recorded_at_fallback=recorded_at_fallback, index=cached)
                    return cached
            if (
                observed_signature is not None and cached is not None
                and cached.facts_signature is not None
                and cached.facts_signature[:4] == observed_signature[:4]
                and cached.facts_signature[4] != observed_signature[4]
            ):
                # The complete-reader observation and index publication share
                # this lock. Concurrent readers cannot adopt a new ctime while
                # silently reusing spans observed under the previous one.
                cached = None
                force_refresh = True
            rebound_candidate = cached is not None and _can_probe_immutable_index_rebind(
                source, stat, inode=cached.inode, observed_size=cached.observed_size,
                scanned_offset=cached.scanned_offset, journal_head=cached.journal_head,
            )
            can_extend = rebound_candidate or bool(
                cached is not None
                and cached.inode == stat.st_ino
                and stat.st_size >= cached.observed_size
                and not (
                    stat.st_size == cached.observed_size
                    and (stat.st_mtime_ns != cached.modified_ns
                         or stat.st_ctime_ns != cached.changed_ns)
                )
            )
            if (
                can_extend
                and cached is not None
                and cached.device == stat.st_dev
                and cached.inode == stat.st_ino
                and stat.st_size == cached.observed_size
                and stat.st_mtime_ns == cached.modified_ns
                and stat.st_ctime_ns == cached.changed_ns
            ):
                current_head = head_for_source_generation(source, metadata_signature(stat))
                if current_head == cached.journal_head:
                    if observed_signature is not None:
                        # Initial stat above matched this read-before observation.
                        # Keep it even if the second fence fails, so another reader
                        # cannot adopt changed ctime with these same legacy spans.
                        cached.facts_signature = observed_signature
                        if metadata_signature(source.stat()) != observed_signature:
                            raise DashboardSnapshotChanged(f"dashboard ledger changed during index handoff: {source}")
                    return cached
                if cached.journal_head is not None:
                    # A reseal without a raw change requires explicit refresh;
                    # do not conceal a disappeared or unexpectedly moved head.
                    raise OSError(f"journal head changed during index handoff: {source}")

            if can_extend and cached is not None:
                scanned_offset = cached.scanned_offset
                spans = {key: list(value) for key, value in cached.spans.items()}
                line_count = cached.line_count
            else:
                scanned_offset = 0
                spans = {}
                line_count = 0

            # A valid immutable head lets an append-only index inspect just
            # the new suffix. The default reader would walk every historical
            # object merely to open the file, even though those objects were
            # already accepted by the persisted index. If the old head is not
            # an ancestor, fall back to the full reconstruction below.
            parent = cached if can_extend else None
            # A raw index (including a remount) has no immutable parent.
            # Open the full canonical stream from byte zero for its SHA proof.
            if parent is not None and parent.journal_head is None:
                reader = open_paper_journal(source, "rb")
            else:
                reader = open_paper_journal_from_parent(
                    source, parent_head=parent.journal_head if parent else None,
                    parent_size=parent.observed_size if parent else 0,
                    minimum_offset=max(scanned_offset - 1, 0),
                )
            with reader as handle:
                if metadata_signature(os.fstat(handle.fileno())) != metadata_signature(stat):
                    continue
                snapshot = snapshot_of(handle)
                prefix_digest = hashlib.sha256() if snapshot is None else None
                if can_extend and cached is not None:
                    prefix_proven = (snapshot is not None and snapshot.extends(
                        cached.journal_head, cached.observed_size))
                    if not prefix_proven and not rebound_candidate and cached.prefix_sha256 is not None:
                        # One-time bridge when enrolling a legacy journal:
                        # verify its exact retained bytes from the new head,
                        # without re-parsing dates or rebuilding valid shards.
                        validation_digest = prefix_digest if prefix_digest is not None else hashlib.sha256()
                        remaining = scanned_offset
                        # Legacy indexes lack a count. Derive it for free
                        # from bytes already read for mandatory prefix proof.
                        count_prefix = line_count is None
                        if count_prefix:
                            line_count = 0
                        while remaining:
                            chunk = handle.read(min(1024 * 1024, remaining))
                            if not chunk:
                                raise OSError(f"dashboard ledger prefix was truncated: {source}")
                            validation_digest.update(chunk)
                            if count_prefix:
                                line_count += chunk.count(b"\n")
                            remaining -= len(chunk)
                        prefix_proven = validation_digest.hexdigest() == cached.prefix_sha256
                    if not prefix_proven:
                        # Growth / inode replacement can be a different
                        # history. Never resurrect its predecessor's spans
                        # without the exact retained-byte/ancestry proof.
                        can_extend, scanned_offset, spans = False, 0, {}
                        line_count = 0
                        prefix_digest = hashlib.sha256() if snapshot is None else None
                handle.seek(scanned_offset)
                for block in _ledger_index_blocks(handle, length=stat.st_size - scanned_offset):
                    if prefix_digest is not None:
                        prefix_digest.update(block)
                    lines = block.split(b"\n")
                    lines.pop()  # The final newline delimits, but isn't another record.
                    if line_count is not None:
                        line_count += len(lines)
                    for line in lines:
                        length = len(line) + 1
                        if length > _MAX_LEDGER_LINE_BYTES:
                            raise ValueError(f"dashboard ledger line is too large: {source}")
                        line_start = scanned_offset
                        scanned_offset += length
                        if not line.strip():
                            continue
                        session_date = _ledger_line_session_date(line, recorded_at_fallback=recorded_at_fallback)
                        if session_date:
                            date_spans = spans.setdefault(session_date, [])
                            if date_spans and date_spans[-1][1] == line_start:
                                date_spans[-1] = (date_spans[-1][0], scanned_offset)
                            else:
                                date_spans.append((line_start, scanned_offset))
                if metadata_signature(os.fstat(handle.fileno())) != metadata_signature(stat):
                    continue

            final_stat = source.stat()
            if observed_signature is not None and metadata_signature(final_stat) != observed_signature:
                raise DashboardSnapshotChanged(f"dashboard ledger changed during index build: {source}")
            if metadata_signature(final_stat) != metadata_signature(stat):
                continue
            result = _LedgerSessionIndex(
                device=stat.st_dev,
                inode=stat.st_ino,
                observed_size=stat.st_size,
                modified_ns=stat.st_mtime_ns,
                scanned_offset=scanned_offset,
                spans=spans,
                prefix_sha256=prefix_digest.hexdigest() if prefix_digest is not None else None,
                journal_head=snapshot.head["sha256"] if snapshot is not None else None,
                changed_ns=stat.st_ctime_ns,
                lineage=cached.lineage if can_extend and cached is not None else uuid.uuid4().hex,
                facts_signature=observed_signature,
                line_count=line_count,
            )
            _LEDGER_SESSION_INDEX_CACHE[cache_key] = result
            _persist_ledger_index(
                source,
                recorded_at_fallback=recorded_at_fallback,
                index=result,
            )
            return result
    raise DashboardSnapshotChanged(f"dashboard ledger changed repeatedly while indexing: {source}")


def _checkpoint_signal_index(source: Path, stat) -> _LedgerSessionIndex | None:
    """Recover the verified span map without restoring a year's Parquets."""
    path = _persistent_ledger_index_path(source, recorded_at_fallback=False)
    if path is None:
        return None
    from scripts.maintain_public_signal_read_model import lookup_signal_members

    found = lookup_signal_members(source, (path.name,), limits=(_EVENT_CATALOG_LIMIT,))
    if found is None:
        return None
    fence, (payload,) = found
    # Read admission is the same gate as complete recovery: a stale database
    # does not prove this generation. The original index/fallback paths remain
    # available and are never replaced with an empty result.
    generation = metadata_signature(stat)
    if (list(generation) != fence[1] or head_for_source_generation(source, generation) != fence[2]):
        return None
    index = _load_persistent_ledger_index(source, recorded_at_fallback=False, stat=stat,
                                          verified_payload=payload)
    if (index is None or index.scanned_offset != generation[2]
            or index.journal_head != fence[2]
            or (index.device,index.inode,index.observed_size,index.modified_ns,index.changed_ns) != generation
            or metadata_signature(source.stat()) != generation):
        return None
    if index.line_count is None:
        # Older, complete indexes predate the optional global LF count. They
        # still prove date membership. Only derive the count when the verified
        # session shards account for *every* source byte (no undated records).
        folder = _detail_session_projection_root(source, _SIGNAL_PAGE_COLUMN_TYPES)
        spans = sorted(span for ranges in index.spans.values() for span in ranges)
        if (folder is not None and spans and spans[0][0] == 0 and spans[-1][1] == index.scanned_offset
                and all(a[1] == b[0] for a, b in zip(spans, spans[1:]))):
            days = tuple(index.spans)
            parts = lookup_signal_members(source, tuple(f"{folder.name}/{day}.json" for day in days),
                                          limits=(1 << 20,) * len(days), expected_fence=fence)
            if parts:
                try:
                    count = 0
                    for day, blob in zip(days, parts[1], strict=True):
                        row = json.loads(blob)
                        if (not isinstance(row, dict) or row.get("schema_version") != _DETAIL_SESSION_PROJECTION_VERSION
                                or row.get("source") != fence[0] or row.get("source_lineage") != index.lineage
                                or row.get("spans") != [list(pair) for pair in index.spans[day]]
                                or type(row.get("rows")) is not int or not 0 < row["rows"] <= sum(b-a for a,b in index.spans[day])):
                            break
                        count += row["rows"]
                    else:
                        index.line_count = count
                except (TypeError, ValueError):
                    pass  # unavailable auxiliary count never invalidates the proven date index
    return index


def _open_selected_ledger_spans(
    source: Path, selected_spans: list[tuple[int, int, str]],
):
    """Verify only the immutable lineage needed for these indexed bytes."""

    earliest = min((start for start, _end, _day in selected_spans), default=0)
    if earliest > 0 and _managed_journal(source):
        return open_paper_journal_range(source, minimum_offset=earliest - 1)
    return open_paper_journal(source, "rb")


def _rows_for_sessions(
    path: Path,
    session_dates: list[str] | tuple[str, ...],
    maximum_rows: int | None,
    *,
    recorded_at_fallback: bool = False,
    projected_schema: Mapping[str, str] | None = None,
    force_index_refresh: bool = False,
    observed_signature: tuple[int, int, int, int, int] | None = None,
) -> dict[str, tuple[dict[str, Any], ...]]:
    """Read only byte spans belonging to the requested retained sessions."""

    selected_dates = tuple(
        dict.fromkeys(str(value) for value in session_dates if value)
    )
    if (maximum_rows is not None and maximum_rows <= 0) or not selected_dates:
        return {}
    index = (
        _ledger_session_index(
            path, recorded_at_fallback=recorded_at_fallback,
            force_refresh=force_index_refresh, observed_signature=observed_signature,
        )
        if force_index_refresh or observed_signature is not None else
        _ledger_session_index(path, recorded_at_fallback=recorded_at_fallback)
    )
    if index is None:
        return {}
    selected_spans = sorted(
        (start, end, session_date)
        for session_date in selected_dates
        for start, end in index.spans.get(session_date, ())
    )
    source = Path(path)
    stat = source.stat()
    if (stat.st_dev, stat.st_ino) != (index.device, index.inode):
        raise DashboardSnapshotChanged(f"dashboard ledger changed before indexed read: {source}")
    if not selected_spans:
        # The complete per-session index has already proven that this date has
        # no rows. Reopening an enrolled journal would walk its entire historic
        # node chain merely to return an empty result. Admit this shortcut only
        # for the exact unchanged raw generation and immutable journal head.
        if index.changed_ns != stat.st_ctime_ns or index.observed_size != stat.st_size:
            raise DashboardSnapshotChanged(f"dashboard ledger changed before empty-session read: {source}")
        if _managed_journal(source):
            from stockagent.live.paper_journal import _pointer
            pointer = _pointer(source)
            generation = (stat.st_dev, stat.st_ino, stat.st_size,
                          stat.st_mtime_ns, stat.st_ctime_ns)
            if (pointer["head"]["sha256"] != index.journal_head
                    or tuple(pointer["source_generation"]) != generation):
                raise OSError(f"dashboard journal head changed before empty-session read: {source}")
        if metadata_signature(source.stat()) != metadata_signature(stat):
            raise DashboardSnapshotChanged(f"dashboard ledger changed during empty-session read: {source}")
        return {}
    columnar = _columnar_ledger_frame(
        source,
        selected_spans=selected_spans,
        maximum_rows=maximum_rows,
        projected_schema=projected_schema,
    )
    if columnar is not None:
        _, frame = columnar
        grouped: dict[str, list[dict[str, Any]]] = {}
        for payload in frame.to_dicts():
            session_date = _ledger_row_session_date(
                payload,
                recorded_at_fallback=recorded_at_fallback,
            )
            if session_date in selected_dates:
                grouped.setdefault(session_date, []).append(payload)
        return {key: tuple(value) for key, value in grouped.items()}

    # The contract retains only the last maximum_rows matching records. Reading
    # and decoding years of discarded prefixes is unnecessary (3 GiB in the
    # live signal ledger). Walk indexed spans backwards and stop at that exact
    # bound, then restore the original source order. Unlimited readers retain
    # their full scan and validation path below.
    if maximum_rows is not None:
        newest_first: list[tuple[str, dict[str, Any]]] = []
        with _open_selected_ledger_spans(source, selected_spans) as handle:
            for start, end, indexed_date in reversed(selected_spans):
                handle.seek(end - 1)
                if handle.read(1) != b"\n":
                    raise ValueError(f"dashboard ledger span is invalid: {source}")
                cursor, remainder = end, b""
                while cursor > start and len(newest_first) < maximum_rows:
                    size = min(1 << 20, cursor - start)
                    cursor -= size
                    handle.seek(cursor)
                    chunk = handle.read(size)
                    if len(chunk) != size:
                        raise ValueError(f"dashboard ledger span is invalid: {source}")
                    lines = (chunk + remainder).split(b"\n")
                    remainder = lines[0] if cursor > start else b""
                    complete = lines[1:] if cursor > start else lines
                    if len(remainder) > _MAX_LEDGER_LINE_BYTES:
                        raise ValueError(
                            f"dashboard ledger line is too large: {source}"
                        )
                    for line in reversed(complete):
                        if not line.strip():
                            continue
                        if len(line) > _MAX_LEDGER_LINE_BYTES:
                            raise ValueError(
                                f"dashboard ledger line is too large: {source}"
                            )
                        payload = json.loads(line)
                        if not isinstance(payload, dict):
                            continue
                        row_date = _ledger_row_session_date(
                            payload, recorded_at_fallback=recorded_at_fallback
                        )
                        if row_date == indexed_date:
                            newest_first.append((row_date, payload))
                            if len(newest_first) >= maximum_rows:
                                break
                if len(newest_first) >= maximum_rows:
                    break
        grouped: dict[str, list[dict[str, Any]]] = {}
        for row_date, payload in reversed(newest_first):
            grouped.setdefault(row_date, []).append(payload)
        return {key: tuple(value) for key, value in grouped.items()}

    retained: deque[tuple[str, dict[str, Any]]] | list[tuple[str, dict[str, Any]]] = (
        deque(maxlen=maximum_rows) if maximum_rows is not None else []
    )
    with _open_selected_ledger_spans(source, selected_spans) as handle:
        for start, end, indexed_date in selected_spans:
            handle.seek(start)
            while handle.tell() < end:
                remaining = end - handle.tell()
                line = handle.readline(min(_MAX_LEDGER_LINE_BYTES + 1, remaining))
                if not line.endswith(b"\n") or len(line) > _MAX_LEDGER_LINE_BYTES:
                    raise ValueError(f"dashboard ledger span is invalid: {source}")
                if not line.strip():
                    continue
                payload = json.loads(line)
                if not isinstance(payload, dict):
                    continue
                session_date = _ledger_row_session_date(
                    payload,
                    recorded_at_fallback=recorded_at_fallback,
                )
                if session_date == indexed_date:
                    retained.append((session_date, payload))
    grouped: dict[str, list[dict[str, Any]]] = {}
    for session_date, row in retained:
        grouped.setdefault(session_date, []).append(row)
    return {key: tuple(value) for key, value in grouped.items()}


def _write_recent_ledger_lines(
    source: Path,
    *,
    selected_spans: list[tuple[int, int, str]],
    maximum_rows: int,
    target: Any,
) -> int:
    """Copy the newest selected physical rows without decoding their payloads.

    The signal ledger is several GiB because each row retains model evidence.
    A public page needs at most ``maximum_rows`` and only a small field
    projection.  Materializing 100,000 full Python dictionaries expanded that
    bounded slice to roughly 2 GiB.  Copying raw lines newest-first into an
    anonymous temporary file lets the native JSON reader project before any
    Python objects exist while preserving the exact append-only source bytes.
    """

    if maximum_rows <= 0:
        return 0
    copied = 0
    pending: list[bytes] = []
    pending_bytes = 0

    def flush() -> None:
        nonlocal pending_bytes
        if pending:
            target.writelines(pending)
            pending.clear()
            pending_bytes = 0

    with _open_selected_ledger_spans(Path(source), selected_spans) as handle:
        for start, end, _indexed_date in reversed(selected_spans):
            handle.seek(end - 1)
            if handle.read(1) != b"\n":
                raise ValueError(f"dashboard ledger span is invalid: {source}")
            cursor, remainder = end, b""
            while cursor > start and copied < maximum_rows:
                size = min(1 << 20, cursor - start)
                cursor -= size
                handle.seek(cursor)
                chunk = handle.read(size)
                if len(chunk) != size:
                    raise ValueError(f"dashboard ledger span is invalid: {source}")
                lines = (chunk + remainder).split(b"\n")
                remainder = lines[0] if cursor > start else b""
                complete = lines[1:] if cursor > start else lines
                if len(remainder) > _MAX_LEDGER_LINE_BYTES:
                    raise ValueError(f"dashboard ledger line is too large: {source}")
                for line in reversed(complete):
                    if not line.strip():
                        continue
                    if len(line) > _MAX_LEDGER_LINE_BYTES:
                        raise ValueError(
                            f"dashboard ledger line is too large: {source}"
                        )
                    encoded = line + b"\n"
                    pending.append(encoded)
                    pending_bytes += len(encoded)
                    copied += 1
                    if pending_bytes >= _COLUMNAR_LEDGER_WRITE_BUFFER_BYTES:
                        flush()
                    if copied >= maximum_rows:
                        break
            if copied >= maximum_rows:
                break
    flush()
    target.flush()
    target.seek(0)
    return copied


def _projected_ledger_schema(pl: Any, projected_schema: Mapping[str, str] | None) -> Any:
    if projected_schema is None:
        return None
    types = {"bool": pl.Boolean, "float": pl.Float64, "int": pl.Int64, "string": pl.String}
    return {field: types[kind] for field, kind in projected_schema.items()}


def _ledger_span_batches(handle: Any, start: int, end: int, *, batch_bytes: int = 4 << 20):
    """Read complete NDJSON records with bounded block I/O, not per-row seeks.

    A progressive session can be many GiB. Calling tell/readline/tell for each
    row costs millions of Python and file-position operations before the native
    decoder even sees its bytes. Preserve exact span/order/line limits while
    finding batch boundaries in native byte operations. This never truncates a
    session, reads into another span, or treats an incomplete record as valid.
    """
    if not 0 <= start <= end or batch_bytes <= 0:
        raise ValueError("invalid ledger span or batch size")
    handle.seek(start)
    remaining, tail = end - start, b""
    while remaining:
        size = min(batch_bytes, remaining)
        block = handle.read(size)
        if len(block) != size:
            raise ValueError("dashboard ledger span was truncated")
        remaining -= size
        combined = tail + block
        boundary = combined.rfind(b"\n") + 1
        if boundary:
            payload, tail = combined[:boundary], combined[boundary:]
            # Batches smaller than the per-line ceiling are safe by size.
            # Only a long carried record needs the more expensive line check.
            if len(payload) > _MAX_LEDGER_LINE_BYTES and max(map(len, payload.split(b"\n"))) >= _MAX_LEDGER_LINE_BYTES:
                raise ValueError("dashboard ledger line is too large")
            yield payload
        else:
            tail = combined
        if len(tail) >= _MAX_LEDGER_LINE_BYTES:
            raise ValueError("dashboard ledger line is too large")
    if tail:
        raise ValueError("dashboard ledger span ends with an incomplete record")


def _columnar_ledger_frame(
    source: Path,
    *,
    selected_spans: list[tuple[int, int, str]],
    maximum_rows: int | None,
    projected_schema: Mapping[str, str] | None = None,
    minimum_bytes: int | None = None,
) -> tuple[Any, Any] | None:
    """Decode sufficiently large indexed NDJSON spans into a columnar frame.

    Date filtering first resolves immutable byte spans from the append-only
    ledger index.  Decoding those spans one JSON object at a time dominates a
    cold filter request and temporarily expands every field into Python
    objects.  Polars parses the same bounded bytes in native code and lets
    callers project/filter before materializing Python rows.  Small fixtures,
    unavailable optional runtimes, and unusual schemas retain the strict
    stdlib path below, so this is an optimization rather than a new storage
    authority.
    """

    total_bytes = sum(end - start for start, end, _ in selected_spans)
    if total_bytes < (
        _COLUMNAR_LEDGER_MIN_BYTES if minimum_bytes is None else minimum_bytes
    ):
        return None
    needs_bounded_tail = total_bytes > _COLUMNAR_LEDGER_MAX_BYTES
    try:
        import polars as pl
    except ImportError:
        return None

    schema = _projected_ledger_schema(pl, projected_schema)

    def read_frame(source_stream: Any) -> Any:
        frame = pl.read_ndjson(
            source_stream,
            schema=schema,
            infer_schema_length=None if schema is not None else 1_000,
            batch_size=4_096,
            low_memory=schema is not None,
            rechunk=False,
        )
        if schema is not None and frame.height:
            null_counts = frame.null_count().row(0)
            frame = frame.drop(
                column
                for column, null_count in zip(frame.columns, null_counts, strict=True)
                if null_count == frame.height
            )
        return frame

    try:
        if needs_bounded_tail and maximum_rows is None:
            # A complete session is not a recent-row query. Project bounded
            # complete-line batches before retaining them, never the full raw
            # multi-GiB payload or a silently truncated tail.
            frames = []
            with _open_selected_ledger_spans(Path(source), selected_spans) as handle:
                for start, end, _ in selected_spans:
                    for payload in _ledger_span_batches(handle, start, end):
                        frames.append(read_frame(io.BytesIO(payload)))
            frame = pl.concat(frames, how="diagonal_relaxed", rechunk=False)
        elif needs_bounded_tail:
            cache_root = str(
                os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or ""
            ).strip()
            temporary_root = Path(cache_root) if cache_root else None
            with tempfile.TemporaryFile(dir=temporary_root) as temporary:
                _write_recent_ledger_lines(
                    source,
                    selected_spans=selected_spans,
                    maximum_rows=int(maximum_rows or 0),
                    target=temporary,
                )
                # The temporary stream is newest-first. Restore append order so
                # callers retain the same latest-signal overwrite semantics as
                # the strict JSON implementation.
                frame = read_frame(temporary).reverse()
        else:
            cursor = 0
            covers_complete_file = bool(selected_spans)
            for start, end, _ in selected_spans:
                if start != cursor:
                    covers_complete_file = False
                    break
                cursor = end
            covers_complete_file &= cursor == Path(source).stat().st_size
            if covers_complete_file and not _managed_journal(Path(source)):
                frame = read_frame(source)
            else:
                chunks: list[bytes] = []
                with _open_selected_ledger_spans(Path(source), selected_spans) as handle:
                    for start, end, _ in selected_spans:
                        handle.seek(start)
                        chunk = handle.read(end - start)
                        if len(chunk) != end - start or (
                            chunk and not chunk.endswith(b"\n")
                        ):
                            raise ValueError(
                                f"dashboard ledger span is invalid: {source}"
                            )
                        chunks.append(chunk)
                payload = chunks[0] if len(chunks) == 1 else b"".join(chunks)
                frame = read_frame(io.BytesIO(payload))
    except Exception:
        # Mixed legacy rows can defeat bounded schema inference.  The existing
        # line-by-line decoder remains the correctness fallback and will still
        # surface malformed JSON instead of silently dropping it.
        return None
    if maximum_rows is not None and frame.height > maximum_rows:
        frame = frame.tail(maximum_rows)
    return pl, frame


_SIGNAL_READ_SCRATCH = ContextVar("dashboard_signal_read_scratch", default=None)


def _detail_session_projection_root(
    source: Path, projected_schema: Mapping[str, str]
) -> Path | None:
    cache_name = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
    if not cache_name or not Path(cache_name).is_dir():
        return None
    contract = json.dumps(
        [str(source.resolve()), sorted(projected_schema.items())],
        separators=(",", ":"),
    ).encode("utf-8")
    digest = hashlib.sha256(contract).hexdigest()
    folder = f"detail-session-projection-v{_DETAIL_SESSION_PROJECTION_VERSION}-{digest}"
    private = _SIGNAL_READ_SCRATCH.get()
    return (private[1].get(folder, Path(cache_name)) if private else Path(cache_name)) / folder


@dataclass(frozen=True, slots=True)
class _VerifiedSessionProjection:
    path: Path
    body: bytes | None
    rows: int
    signature: tuple[int, int, int, int, int]
    sha256: str


@contextmanager
def _open_session_projection(path: Path, signature: tuple[int, ...]):
    """Pin the generation before reading and refuse a changed/rebound shard."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat_module.S_ISREG(info.st_mode) or metadata_signature(info) != signature:
            raise OSError("session projection changed before read")
        yield stream
        if (metadata_signature(os.fstat(stream.fileno())) != signature
                or metadata_signature(path.lstat()) != signature):
            raise OSError("session projection changed during read")


@lru_cache(maxsize=4096)
def _session_projection_sha256(path: Path, signature: tuple[int, ...]) -> str:
    """Cache only the digest, never the file contents or the ledger receipt."""
    with _open_session_projection(path, signature) as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _validated_projected_ledger_session_file(
    source: Path,
    *,
    index: _LedgerSessionIndex,
    session_date: str,
    projected_schema: Mapping[str, str],
    load_body: bool = True,
) -> _VerifiedSessionProjection | None:
    """Verify one derived shard against its exact canonical ledger span."""

    spans = index.spans.get(session_date)
    root = _detail_session_projection_root(source, projected_schema)
    if not spans or root is None:
        return None
    try:
        stat = source.stat()
        if metadata_signature(stat) != (
            index.device, index.inode, index.observed_size, index.modified_ns, index.changed_ns
        ):
            return None
        receipt_path = root / f"{session_date}.json"
        parquet_path = root / f"{session_date}.parquet"
        if receipt_path.is_symlink() or parquet_path.is_symlink():
            return None
        receipt = json.loads(receipt_path.read_bytes())
        shard_stat = parquet_path.stat()
        if not (
            isinstance(receipt, Mapping)
            and receipt.get("schema_version") == _DETAIL_SESSION_PROJECTION_VERSION
            and receipt.get("source") == str(source.resolve())
            and isinstance(receipt.get("source_identity"), list)
            and len(receipt["source_identity"]) == 2
            and all(type(value) is int for value in receipt["source_identity"])
            # A preserved lineage proves the complete retained prefix (or
            # immutable ancestry). Across inode changes, the index preserves
            # lineage only after proving a managed journal clone/ancestor.
            # Exact relative spans and the shard's own SHA remain mandatory.
            and receipt.get("source_lineage") == index.lineage
            and receipt.get("spans") == [list(span) for span in spans]
            and isinstance(receipt.get("source_observed_size"), int)
            and 0 < receipt["source_observed_size"] <= stat.st_size
            and (
                (receipt["source_identity"][1] != index.inode
                 and index.journal_head is not None
                 and head_for_source_generation(source, metadata_signature(stat)) == index.journal_head)
                or (receipt["source_identity"][1] == index.inode and (
                    stat.st_size > receipt["source_observed_size"]
                    or (stat.st_mtime_ns, stat.st_ctime_ns) ==
                        (receipt.get("source_modified_ns"), receipt.get("source_changed_ns"))
                    or _accepted_reseal_predecessor(source, metadata_signature(stat), index.journal_head) == (
                        *receipt["source_identity"], receipt["source_observed_size"],
                        receipt.get("source_modified_ns"), receipt.get("source_changed_ns"))
                ))
            )
            and 0 < shard_stat.st_size <= _DETAIL_SESSION_PROJECTION_MAX_BYTES
            and isinstance(receipt.get("rows"), int)
            and receipt["rows"] > 0
        ):
            return None
        signature = (
            shard_stat.st_dev, shard_stat.st_ino, shard_stat.st_size,
            shard_stat.st_mtime_ns, shard_stat.st_ctime_ns,
        )
        encoded = None
        if load_body:
            with _open_session_projection(parquet_path, signature) as stream:
                encoded = stream.read(signature[2] + 1)
            if len(encoded) != signature[2]:
                return None
            digest = hashlib.sha256(encoded).hexdigest()
        else:
            # The receipt, selected spans and source generation are still
            # checked every time. Only an unchanged shard avoids a new scan.
            with _shared_query_lock(("session_projection_sha256", parquet_path)):
                digest = _session_projection_sha256(parquet_path, signature)
        if (metadata_signature(parquet_path.lstat()) != signature
                or digest != receipt.get("parquet_sha256")
                or metadata_signature(source.stat()) != metadata_signature(stat)):
            return None
        return _VerifiedSessionProjection(parquet_path, encoded, receipt["rows"], signature, digest)
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return None


def _projected_ledger_session_frame(
    source: Path,
    *,
    index: _LedgerSessionIndex,
    session_date: str,
    projected_schema: Mapping[str, str],
) -> Any | None:
    """Load one exact ledger session, rebuilding only that derived projection.

    The append-only ledger and its validated byte-span index remain authority.
    A same-size rewrite invalidates the cache; later appends to other sessions
    do not. Cached Parquet is private, atomic, and checked before every read.
    """

    spans = index.spans.get(session_date)
    if not spans:
        return None
    root = _detail_session_projection_root(source, projected_schema)
    if root is None:
        return None
    try:
        stat = source.stat()
    except OSError:
        return None
    if metadata_signature(stat) != (
        index.device, index.inode, index.observed_size, index.modified_ns, index.changed_ns
    ):
        return None
    try:
        import polars as pl
    except ImportError:
        return None
    receipt_path = root / f"{session_date}.json"
    parquet_path = root / f"{session_date}.parquet"
    validated = _validated_projected_ledger_session_file(
        source,
        index=index,
        session_date=session_date,
        projected_schema=projected_schema,
    )
    try:
        if validated is not None and validated.body is not None:
            frame = pl.read_parquet(io.BytesIO(validated.body))
            if frame.height == validated.rows:
                return frame
    except (OSError, TypeError, ValueError, pl.exceptions.PolarsError):
        pass
    columnar = _columnar_ledger_frame(
        source,
        selected_spans=[(start, end, session_date) for start, end in spans],
        maximum_rows=None,
        projected_schema=projected_schema,
        minimum_bytes=0,
    )
    if columnar is None:
        return None
    frame = columnar[1]
    try:
        updated = _ledger_session_index(source, recorded_at_fallback=False)
        if (
            updated is None
            or (updated.device, updated.inode) != (index.device, index.inode)
            or updated.lineage != index.lineage
            or updated.spans.get(session_date) != spans
        ):
            return None
        buffer = io.BytesIO()
        frame.write_parquet(buffer, compression="zstd")
        encoded = buffer.getvalue()
        if not 0 < len(encoded) <= _DETAIL_SESSION_PROJECTION_MAX_BYTES:
            return frame
        _atomic_private_bytes(parquet_path, encoded)
        receipt = {
            "schema_version": _DETAIL_SESSION_PROJECTION_VERSION,
            "source": str(source.resolve()),
            "source_identity": [index.device, index.inode],
            "source_observed_size": index.observed_size,
            "source_modified_ns": index.modified_ns,
            "source_changed_ns": index.changed_ns,
            "source_lineage": index.lineage,
            "spans": [list(span) for span in spans],
            "parquet_sha256": hashlib.sha256(encoded).hexdigest(),
            "rows": frame.height,
        }
        _atomic_private_bytes(
            receipt_path,
            json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode("utf-8"),
        )
    except (OSError, TypeError, ValueError):
        # Cache publication failure cannot invalidate a successfully decoded
        # authoritative ledger session.
        pass
    return frame


def _verified_session_projection_prefix(source, *, index, session_date, projected_schema):
    """Bind a prior shard to the exact prefix of this accepted index lineage."""
    root = _detail_session_projection_root(source, projected_schema)
    if root is None or not index.journal_head or index.scanned_offset != index.observed_size:
        return None
    try:
        receipt_path = root / f"{session_date}.json"
        receipt_signature = _projected_file_signature(receipt_path)
        if receipt_signature is None or not 0 < receipt_signature[2] < 1 << 20:
            return None
        with _open_session_projection(receipt_path, receipt_signature) as stream:
            receipt = json.loads(stream.read(receipt_signature[2] + 1))
        size = receipt.get("source_observed_size") if isinstance(receipt, dict) else None
        if type(size) is not int or not 0 < size < index.observed_size:
            return None
        spans = index.spans.get(session_date, ())
        prefix = [(start, min(end, size)) for start, end in spans if start < size]
        suffix = [(max(start, size), end) for start, end in spans if end > size]
        if not prefix or not suffix:
            return None
        # Do not pass a historical raw source generation as though it were the
        # current one. The canonical validator checks the *current* raw
        # generation, exact old coverage, same verified index lineage and SHA.
        clipped = replace(index, spans={session_date: prefix})
        valid = _validated_projected_ledger_session_file(
            source, index=clipped, session_date=session_date, projected_schema=projected_schema)
        if valid is not None and _projected_file_signature(receipt_path) == receipt_signature:
            return valid, suffix
    except (OSError, TypeError, ValueError):
        pass
    return None


_PROJECTION_PREFETCH_LEASE = threading.Lock()


@contextmanager
def _prefetch_projection_batches(handle, spans):
    """Overlap verification/decoding of the next block with columnar writes.

    One reader owns the journal cursor. At most one extra block and worker
    are admitted across concurrent requests. The caller still owns the
    pinned handle and waits for that worker before inspecting or closing it.
    """
    blocks = (payload for start, end in spans
              for payload in _ledger_span_batches(handle, start, end, batch_bytes=16 << 20))
    if not _PROJECTION_PREFETCH_LEASE.acquire(blocking=False):
        yield blocks
        return
    try:
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="signal-projection-read") as executor:
            def prefetched():
                pending = executor.submit(next, blocks, None)
                while (payload := pending.result()) is not None:
                    pending = executor.submit(next, blocks, None)
                    yield payload
            yield prefetched()
    finally:
        _PROJECTION_PREFETCH_LEASE.release()


def _materialize_projected_ledger_session_bounded(
    source: Path, *, index: _LedgerSessionIndex, session_date: str,
    projected_schema: Mapping[str, str], diagnostic: dict[str, Any] | None = None,
) -> bool:
    """Build a receipted full-session shard without retaining all rows in RAM.

    This is the same complete session projection, not a recent-tail substitute.
    Fixed-schema row groups are streamed to a private temporary file, then
    columns that were null for the entire session are removed as in the
    existing reader. The source generation and spans remain fenced at publish.
    """
    def rejected(reason: str, **details: Any) -> bool:
        if diagnostic is not None:
            diagnostic.update(reason=reason, **details)
        logging.getLogger(__name__).warning(
            "bounded signal session projection unavailable: day=%s reason=%s details=%s",
            session_date, reason, details,
        )
        return False

    spans = index.spans.get(session_date)
    root = _detail_session_projection_root(source, projected_schema)
    if not spans or root is None:
        return rejected("missing_spans_or_cache")
    try:
        import polars as pl
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        return rejected("columnar_runtime_unavailable")

    expected_generation = (
        index.device, index.inode, index.observed_size, index.modified_ns, index.changed_ns,
    )
    lock = _shared_query_lock(("bounded_session_projection", source.resolve(), session_date))
    with lock:
        if _validated_projected_ledger_session_file(
            source, index=index, session_date=session_date, projected_schema=projected_schema,
            load_body=False,
        ) is not None:
            return True
        try:
            if metadata_signature(source.stat()) != expected_generation:
                return rejected("source_generation_changed_before_read")
            root.mkdir(parents=True, exist_ok=True)
            schema = _projected_ledger_schema(pl, projected_schema)
            populated: set[str] = set()
            prefix = _verified_session_projection_prefix(
                source, index=index, session_date=session_date, projected_schema=projected_schema)
            prior_rows = 0
            prior = None
            read_spans = spans
            if prefix is not None:
                verified_prefix, delta = prefix
                if verified_prefix.body is not None:
                    prior = pq.ParquetFile(io.BytesIO(verified_prefix.body))
                    if (prior.metadata.num_rows != verified_prefix.rows
                            or not set(prior.schema_arrow.names) <= schema.keys()):
                        return rejected("verified_prefix_parquet_schema_or_count")
                    prior_rows, read_spans = verified_prefix.rows, delta
                    populated.update(prior.schema_arrow.names)
            rows = 0
            with tempfile.TemporaryFile(dir=root) as temporary:
                writer = None
                pending_tables: list[Any] = []
                pending_rows = 0

                def flush_pending() -> None:
                    nonlocal pending_rows
                    if pending_tables:
                        writer.write_table(pa.concat_tables(pending_tables))
                        pending_tables.clear()
                        pending_rows = 0

                try:
                    # For an admitted append, open only the needed immutable
                    # suffix and retain its existing generation/read fences.
                    with open_paper_journal_range(source, minimum_offset=read_spans[0][0]) as handle:
                        if metadata_signature(os.fstat(handle.fileno())) != expected_generation:
                            return rejected("source_generation_changed_at_open")
                        with _prefetch_projection_batches(handle, read_spans) as batches:
                            for payload in batches:
                                frame = pl.read_ndjson(
                                    io.BytesIO(payload), schema=schema, infer_schema_length=None,
                                    batch_size=4096, low_memory=True, rechunk=False,
                                )
                                if not frame.height:
                                    continue
                                populated.update(column for column, count in zip(
                                    frame.columns, frame.null_count().row(0), strict=True,
                                ) if count < frame.height)
                                table = frame.to_arrow()
                                if writer is None:
                                    writer = pq.ParquetWriter(temporary, table.schema, compression="zstd")
                                pending_tables.append(table)
                                pending_rows += frame.height
                                rows += frame.height
                                if pending_rows >= _DETAIL_SESSION_PROJECTION_ROW_GROUP_ROWS:
                                    flush_pending()
                                    if temporary.tell() > _DETAIL_SESSION_PROJECTION_INTERMEDIATE_MAX_BYTES:
                                        return rejected("temporary_projection_exceeds_limit",
                                                        bytes=temporary.tell(), rows=rows)
                        if metadata_signature(os.fstat(handle.fileno())) != expected_generation:
                            return rejected("source_generation_changed_during_read")
                    flush_pending()
                finally:
                    if writer is not None:
                        writer.close()
                if not rows or not populated or temporary.tell() > _DETAIL_SESSION_PROJECTION_INTERMEDIATE_MAX_BYTES:
                    return rejected("empty_or_oversized_temporary_projection",
                                    bytes=temporary.tell(), rows=rows)
                temporary.seek(0)
                original = pq.ParquetFile(temporary)
                columns = [column for column in schema if column in populated]
                selected_schema = pa.schema([original.schema_arrow.field(column) for column in columns])
                result = io.BytesIO()
                with pq.ParquetWriter(result, selected_schema, compression="zstd") as selected:
                    if prior is not None:
                        old_columns = set(prior.schema_arrow.names)
                        for group in range(prior.num_row_groups):
                            old = prior.read_row_group(group)
                            aligned = pa.Table.from_arrays([
                                old[field.name] if field.name in old_columns else pa.nulls(old.num_rows, type=field.type)
                                for field in selected_schema
                            ], schema=selected_schema)
                            selected.write_table(aligned)
                            if result.tell() > _DETAIL_SESSION_PROJECTION_MAX_BYTES:
                                return rejected("final_projection_exceeds_limit", bytes=result.tell(), rows=rows+prior_rows)
                    for group in range(original.num_row_groups):
                        selected.write_table(original.read_row_group(group, columns=columns))
                        if result.tell() > _DETAIL_SESSION_PROJECTION_MAX_BYTES:
                            return rejected("final_projection_exceeds_limit", bytes=result.tell(), rows=rows)
                encoded = result.getvalue()
            if not 0 < len(encoded) <= _DETAIL_SESSION_PROJECTION_MAX_BYTES:
                return rejected("invalid_final_projection_size", bytes=len(encoded), rows=rows)
            updated = _ledger_session_index(source, recorded_at_fallback=False)
            if (updated is None or metadata_signature(source.stat()) != expected_generation
                    or (updated.device, updated.inode) != (index.device, index.inode)
                    or updated.lineage != index.lineage or updated.spans.get(session_date) != spans):
                return rejected("source_generation_changed_before_publish")
            _atomic_private_bytes(root / f"{session_date}.parquet", encoded)
            receipt = {
                "schema_version": _DETAIL_SESSION_PROJECTION_VERSION,
                "source": str(source.resolve()),
                "source_identity": [index.device, index.inode],
                "source_observed_size": index.observed_size,
                "source_modified_ns": index.modified_ns,
                "source_changed_ns": index.changed_ns,
                "source_lineage": index.lineage,
                "spans": [list(span) for span in spans],
                "parquet_sha256": hashlib.sha256(encoded).hexdigest(),
                "rows": rows + prior_rows,
            }
            _atomic_private_bytes(root / f"{session_date}.json", json.dumps(
                receipt, sort_keys=True, separators=(",", ":"),
            ).encode("utf-8"))
            verified = _validated_projected_ledger_session_file(
                source, index=index, session_date=session_date, projected_schema=projected_schema,
                load_body=False,
            ) is not None
            if not verified:
                return rejected("published_projection_readback_failed")
            if diagnostic is not None:
                diagnostic.update(reason="verified", bytes=len(encoded), rows=rows + prior_rows,
                    reused_rows=prior_rows, source_bytes_read=sum(end-start for start,end in read_spans))
            return True
        except PaperJournalProjectionChanged:
            raise
        except (OSError, TypeError, ValueError, pl.exceptions.PolarsError, pa.ArrowException) as exc:
            # Small sessions may use the exact fallback; no incomplete shard is published.
            return rejected("projection_exception", error_type=type(exc).__name__)


def _projected_file_signature(path: Path) -> tuple[int, int, int, int, int] | None:
    try:
        stat = path.stat()
    except OSError:
        return None
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _select_latest_signal_symbols(frame, pl):
    """Last decision per session/mode, then last occurrence of each symbol."""
    latest = frame.group_by(["session_date", "market"], maintain_order=True).agg(
        pl.col("signal_id").last()
    )
    return frame.join(
        latest, on=["session_date", "market", "signal_id"], how="inner", maintain_order="left",
    ).unique(subset=["session_date", "market", "symbol"], keep="last", maintain_order=True)


def _latest_signal_session_frame(
    source: Path, *, day: str, full_path: Path, full_signature: tuple[int, int, int, int, int],
    full_sha256: str, full_rows: int,
) -> Any | None:
    """Reuse the exact last decision per mode from one verified full shard."""
    import polars as pl

    root = _detail_session_projection_root(source, _SIGNAL_PAGE_COLUMN_TYPES)
    if root is None:
        return None
    root = root / "latest-decisions-v2"
    parquet_path, receipt_path = root / f"{day}.parquet", root / f"{day}.json"
    schema_identity = hashlib.sha256(json.dumps(
        [_LATEST_SIGNAL_SESSION_CONTRACT, _SIGNAL_PAGE_NARROW_COLUMNS,
         sorted(_SIGNAL_PAGE_COLUMN_TYPES.items())], separators=(",", ":"),
    ).encode()).hexdigest()
    expected = {"contract": _LATEST_SIGNAL_SESSION_CONTRACT, "day": day,
                "source": str(source.resolve()), "full_sha256": full_sha256,
                "full_rows": full_rows, "schema_sha256": schema_identity}

    def load(*, parent: bool = False) -> Any | None:
        try:
            if receipt_path.is_symlink() or parquet_path.is_symlink():
                return None
            receipt = json.loads(receipt_path.read_bytes())
            identity = ("contract", "day", "source", "schema_sha256") if parent else tuple(expected)
            if not isinstance(receipt, dict) or any(receipt.get(key) != expected[key] for key in identity):
                return None
            before = _projected_file_signature(parquet_path)
            if before is None or not 0 < before[2] <= _DETAIL_SESSION_PROJECTION_MAX_BYTES:
                return None
            body = parquet_path.read_bytes()
            if (_projected_file_signature(parquet_path) != before
                    or hashlib.sha256(body).hexdigest() != receipt.get("parquet_sha256")
                    or _projected_file_signature(full_path) != full_signature):
                return None
            frame = pl.read_parquet(io.BytesIO(body))
            if (frame.height != receipt.get("rows") or not _SIGNAL_PAGE_REQUIRED_COLUMNS.issubset(frame.columns)
                    or "__projection_row" not in frame.columns):
                return None
            return (frame, receipt) if parent else frame
        except (OSError, TypeError, ValueError, pl.exceptions.PolarsError):
            return None

    # Different generations of one day share ONE derived index writer. An old
    # builder must not replace the new generation's parent while it appends.
    lock = _shared_query_lock(("latest_signal_session", source.resolve(), day))
    with lock:
        cached = load()
        if cached is not None:
            return cached
        try:
            if _projected_file_signature(full_path) != full_signature:
                return None
            current = pl.scan_parquet(full_path).with_row_index("__projection_row")
            if current.select(pl.len()).collect().item() != full_rows:
                return None
            current_schema = current.collect_schema()
            typed = _projected_ledger_schema(pl, _SIGNAL_PAGE_COLUMN_TYPES)
            current = current.select(
                (pl.col(column).cast(typed[column], strict=True) if column in current_schema
                 else pl.lit(None, dtype=typed[column]).alias(column))
                if column != "__projection_row" else pl.col(column)
                for column in _SIGNAL_PAGE_NARROW_COLUMNS
            )
            # The canonical verified session receipt proves retained-prefix
            # ancestry. File growth or a larger Parquet row count alone does
            # NOT admit incremental reuse.
            provenance = None
            try:
                full_receipt_path = full_path.with_suffix(".json")
                full_receipt = json.loads(full_receipt_path.read_bytes())
                if (isinstance(full_receipt, dict)
                        and full_receipt.get("schema_version") == _DETAIL_SESSION_PROJECTION_VERSION
                        and full_receipt.get("source") == expected["source"]
                        and full_receipt.get("parquet_sha256") == full_sha256
                        and full_receipt.get("rows") == full_rows
                        and isinstance(full_receipt.get("source_lineage"), str)
                        and full_receipt["source_lineage"]
                        and isinstance(full_receipt.get("source_identity"), list)
                        and isinstance(full_receipt.get("spans"), list)):
                    provenance = {key: full_receipt[key] for key in ("source_lineage", "source_identity", "spans")}
            except (OSError, ValueError, TypeError):
                pass  # No proven parent: retain the full verified oracle.

            def extends(previous, newer):
                return (isinstance(previous, list) and bool(previous) and isinstance(newer, list)
                    and len(newer) >= len(previous)
                    and all(isinstance(pair, list) and len(pair) == 2
                            and all(type(value) is int for value in pair) and 0 <= pair[0] < pair[1]
                            for pair in [*previous, *newer])
                    and previous[:-1] == newer[:len(previous) - 1]
                    and previous[-1][0] == newer[len(previous) - 1][0]
                    and previous[-1][1] <= newer[len(previous) - 1][1]
                    and newer[-1][1] > previous[-1][1])

            key_columns = ["session_date", "market", "signal_id"]
            selected, seen, build_kind, delta_rows = current, None, "full_scan", full_rows
            previous = load(parent=True) if provenance is not None else None
            if previous is not None:
                parent_frame, parent_receipt = previous
                count, raw_seen = parent_receipt.get("full_rows"), parent_receipt.get("seen_decision_keys")
                parent_provenance = parent_receipt.get("source_provenance")
                if (type(count) is int and 0 < count < full_rows
                        and isinstance(parent_provenance, dict)
                        and all(parent_provenance.get(key) == provenance[key] for key in ("source_lineage", "source_identity"))
                        and extends(parent_provenance.get("spans"), provenance["spans"])
                        and isinstance(raw_seen, list)
                        and all(isinstance(key, list) and len(key) == 3
                            and all(isinstance(value, str) and value for value in key) for key in raw_seen)):
                    delta = current.slice(count).collect()
                    delta_keys = set(delta.select(key_columns).unique().iter_rows())
                    old_keys = set(map(tuple, raw_seen))
                    retained_keys = set(parent_frame.select(key_columns).unique().iter_rows())
                    # A late repair can append rows for an older signal ID.
                    # If that ID was discarded from the latest view, replay
                    # the complete oracle; do not silently lose its old rows.
                    if (delta.height == full_rows - count
                            and all(all(isinstance(value, str) and value for value in key) for key in delta_keys)
                            and not (delta_keys & (old_keys - retained_keys))):
                        selected = pl.concat([parent_frame, delta], how="vertical").lazy()
                        seen = old_keys | delta_keys
                        build_kind, delta_rows = "verified_append_delta", delta.height
            if seen is None:
                seen = set(current.select(key_columns).unique().collect().iter_rows())
            frame = _select_latest_signal_symbols(selected, pl).collect()
            if _projected_file_signature(full_path) != full_signature:
                return None
            buffer = io.BytesIO()
            frame.write_parquet(buffer, compression="zstd")
            body = buffer.getvalue()
            if not 0 < len(body) <= _DETAIL_SESSION_PROJECTION_MAX_BYTES:
                return None
            _atomic_private_bytes(parquet_path, body)
            safe_seen = (sorted(seen) if all(all(isinstance(value, str) and value for value in key) for key in seen)
                         else None)
            receipt = {**expected, "rows": frame.height, "parquet_sha256": hashlib.sha256(body).hexdigest(),
                "source_provenance": provenance, "seen_decision_keys": safe_seen,
                "build_kind": build_kind, "delta_rows_read": delta_rows}
            _atomic_private_bytes(receipt_path, json.dumps(
                receipt, sort_keys=True, separators=(",", ":"),
            ).encode("utf-8"))
            return load()
        except (OSError, TypeError, ValueError, pl.exceptions.PolarsError):
            return None


def _validated_signal_days(source, index, selected_dates):
    """Verify daily files independently, retaining source order and request-local scratch."""
    days = [d for d in selected_dates if index.spans.get(d)]
    scratch = _SIGNAL_READ_SCRATCH.get()

    def check(day):
        token = _SIGNAL_READ_SCRATCH.set(scratch)
        try:
            return day, _validated_projected_ledger_session_file(
                source, index=index, session_date=day, projected_schema=_SIGNAL_PAGE_COLUMN_TYPES,
                load_body=False,
            )
        finally:
            _SIGNAL_READ_SCRATCH.reset(token)

    if len(days) < 16:
        return list(map(check, days))
    # Only small receipts and streaming digest reads run concurrently.
    # Keep the large Polars materialization / latest revision merge serial.
    with ThreadPoolExecutor(max_workers=4, thread_name_prefix="tw-signal-proof") as pool:
        return list(pool.map(check, days))


def _narrow_signal_page_projection(
    source: Path,
    *,
    index: _LedgerSessionIndex,
    selected_session_dates: list[str],
    mode: str = "all",
    revision_scope: str = "all",
) -> tuple[Any, dict[str, tuple[Path, tuple[int, int, int, int, int]]], Any, int] | None:
    """Load only fields used by the full-history filter, audit and top-K."""

    try:
        import polars as pl

        paths: dict[str, tuple[Path, tuple[int, int, int, int, int]]] = {}
        rows_by_day: dict[str, int] = {}
        hashes_by_day: dict[str, str] = {}
        expected_rows = 0
        for day, validated in _validated_signal_days(source, index, selected_session_dates):
            if validated is None:
                return None
            paths[day] = (validated.path, validated.signature)
            rows_by_day[day] = validated.rows
            hashes_by_day[day] = validated.sha256
            expected_rows += validated.rows
        if not paths:
            return None
        lazy = pl.concat(
            [
                pl.scan_parquet(path).with_row_index("__projection_row")
                for path, _ in paths.values()
            ],
            how="diagonal_relaxed",
        )
        full_schema = lazy.collect_schema()
        selected_mode = str(mode or "").strip()
        scoped = bool(selected_mode and selected_mode != "all")
        # Keep the original row indices for exact top-K rehydration. Exclude
        # other modes before materializing their millions of narrow rows;
        # counts still validate the complete receipted session projection.
        if scoped and revision_scope != "latest":
            if lazy.select(pl.len()).collect().item() != expected_rows:
                return None
        if revision_scope == "latest" and _SIGNAL_PAGE_REQUIRED_COLUMNS.issubset(full_schema):
            # Each date/mode is independent. Reduce one session at a time so
            # obsolete intraday revisions from many days are never resident
            # together. Keep original row indices for exact rehydration.
            latest_frames = []
            for day, (path, signature) in paths.items():
                current = _latest_signal_session_frame(
                    source, day=day, full_path=path, full_signature=signature,
                    full_sha256=hashes_by_day[day], full_rows=rows_by_day[day],
                )
                if current is None:
                    return None
                if scoped:
                    current = current.filter(pl.col("market").fill_null("") == selected_mode)
                latest_frames.append(current)
            frame = pl.concat(latest_frames, how="diagonal_relaxed", rechunk=False)
        else:
            if scoped:
                lazy = lazy.filter(pl.col("market").fill_null("") == selected_mode)
            frame = lazy.select(
                column for column in _SIGNAL_PAGE_NARROW_COLUMNS
                if column in full_schema
            ).collect()
        # These descriptors repeat across thousands of rows per session. Keep
        # ordering keys as strings, but dictionary-encode the non-ordering
        # identity/status fields only inside this transient narrow frame.
        frame = frame.with_columns(
            pl.col(column).cast(pl.Categorical)
            for column in ("signal_id", "reason", "status")
            if column in frame.columns
        )
        if not _SIGNAL_PAGE_REQUIRED_COLUMNS.issubset(frame.columns) or (not scoped and revision_scope != "latest" and frame.height != expected_rows) or not all(
            _projected_file_signature(path) == signature
            for path, signature in paths.values()
        ):
            return None
        stat = source.stat()
        if (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns) != (
            index.device, index.inode, index.observed_size, index.modified_ns
        ):
            return None
        return frame, paths, full_schema, expected_rows
    except (OSError, TypeError, ValueError, pl.exceptions.PolarsError):
        return None


def _closed_default_signal_values(path, signature, head, keys, rows=None):
    """One replaceable, source-bound raw page, shared across cold processes.

    Only the default first page of the current sealed ledger uses this slot.
    Position, feature and public-price enrichment stay outside it.
    """
    target = path.parent / "latest-closed-default-signal-values-v1"
    maximum = 4 * 1024**2
    expected = {"contract": "closed_signal_page_raw_values_v1", "closed_head": head,
                "projection": path.name, "generation": list(signature),
                "keys": [[str(key["session_date"])[:10], int(key["__projection_row"])] for key in keys]}
    try:
        if _projected_file_signature(path) != signature:
            return None
        if rows is not None:
            # Reject non-JSON objects rather than converting an unexpected
            # physical type into a different canonical value on restart.
            raw = json.dumps({"source": expected, "rows": rows}, ensure_ascii=False,
                             separators=(",", ":")).encode()
            if len(raw) + 65 <= maximum:
                _atomic_private_bytes(target, hashlib.sha256(raw).hexdigest().encode() + b"\n" + raw)
            return None
        fd = os.open(target, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(fd)
            if not stat_module.S_ISREG(info.st_mode) or not 0 < info.st_size <= maximum:
                return None
            header, separator, body = stream.read(maximum + 1).partition(b"\n")
            if not separator or len(header) + 1 + len(body) != info.st_size:
                return None
            if metadata_signature(info) != metadata_signature(os.fstat(fd)):
                return None
        if header != hashlib.sha256(body).hexdigest().encode():
            return None
        value = json.loads(body)
        selected = value["rows"]
        if (value["source"] != expected or not isinstance(selected, list)
                or len(selected) != len(keys) or not all(isinstance(item, dict) for item in selected)
                or _projected_file_signature(path) != signature):
            return None
        return selected
    except (OSError, KeyError, TypeError, ValueError):
        return None  # A disposable read model miss must not change authority.


def _physical_signal_page_rows(path, indices, pl):
    """Push the page's physical row window into Parquet before adding the index."""
    # Each row locator was produced by this same validated projected file.
    # The absolute offset must survive slicing: later joins use the original
    # physical row, not its position within this display page. Contiguous
    # slices let Polars skip whole row groups, without decoding extra footers
    # or fanning out file descriptors when selected offsets are dispersed.
    if not indices:
        raise ValueError("invalid physical signal page offsets")
    first = min(indices)
    if first < 0:
        raise ValueError("invalid physical signal page offsets")
    return (pl.scan_parquet(path).slice(first, max(indices) - first + 1)
            .with_row_index("__projection_row", offset=first)
            .filter(pl.col("__projection_row").is_in(indices)))


def _rehydrate_narrow_signal_page(
    page_keys: list[dict[str, Any]],
    paths: Mapping[str, tuple[Path, tuple[int, int, int, int, int]]],
    full_schema: Any,
    memory_frames: Mapping[str, Any] | None = None,
    *, sealed_default_head: str | None = None,
) -> list[dict[str, Any]] | None:
    """Read complete rows only for the selected top-K, preserving page order."""

    if not page_keys:
        return [] if all(
            _projected_file_signature(path) == signature
            for path, signature in paths.values()
        ) else None
    sealed_shard = next(iter(paths.values())) if sealed_default_head and len(paths) == 1 and not memory_frames else None
    if sealed_shard:
        cached = _closed_default_signal_values(*sealed_shard, sealed_default_head, page_keys)
        if cached is not None:
            return cached
    try:
        import polars as pl

        memory_frames = memory_frames or {}
        by_date: dict[str, list[int]] = {}
        for key in page_keys:
            day = str(key.get("session_date") or "")[:10]
            index = int(key["__projection_row"])
            if day not in paths and day not in memory_frames:
                return None
            by_date.setdefault(day, []).append(index)
        selected = pl.concat(
            [
                (_physical_signal_page_rows(paths[day][0], indices, pl)
                 if day in paths else memory_frames[day].lazy().filter(pl.col("__projection_row").is_in(indices)))
                for day, indices in by_date.items()
            ],
            how="diagonal_relaxed",
        )
        selected_schema = selected.collect_schema()
        rows = selected.select(
            pl.col(column).cast(dtype, strict=True).alias(column)
            if column in selected_schema else pl.lit(None, dtype=dtype).alias(column)
            for column, dtype in full_schema.items()
        ).collect().to_dicts()
        lookup: dict[tuple[str, int], dict[str, Any]] = {}
        for row in rows:
            identity = (
                str(row.get("session_date") or "")[:10],
                int(row["__projection_row"]),
            )
            if identity in lookup:
                return None
            lookup[identity] = row
        if len(lookup) != len(page_keys) or any(
            _projected_file_signature(path) != signature
            for path, signature in paths.values()
        ):
            return None
        page: list[dict[str, Any]] = []
        for key in page_keys:
            identity = (
                str(key.get("session_date") or "")[:10],
                int(key["__projection_row"]),
            )
            row = lookup.get(identity)
            if row is None:
                return None
            complete_row = {
                name: value for name, value in row.items()
                if name != "__projection_row"
            }
            if complete_row.get("signal_source_path") is None:
                # The original full-history path keeps this sparse column in
                # a separate categorical index and omits null page values.
                complete_row.pop("signal_source_path", None)
            page.append(complete_row)
        if sealed_shard:
            _closed_default_signal_values(*sealed_shard, sealed_default_head, page_keys, page)
        return page
    except (OSError, TypeError, ValueError, OverflowError, KeyError, pl.exceptions.PolarsError):
        return None


@contextmanager
def _projected_recent_ledger_batches(
    source: Path,
    *,
    selected_spans: list[tuple[int, int, str]],
    maximum_rows: int,
    projected_schema: Mapping[str, str],
):
    """Yield projected newest-first batches through a bounded Arrow stream.

    Unlike a DataFrame conversion, batches are discarded as soon as their rows
    have updated the caller's counters and bounded page heap.  This keeps a
    wide event archive from becoming retained allocator memory in the public
    gateway after each date-filter interaction.
    """

    total_bytes = sum(end - start for start, end, _ in selected_spans)
    if total_bytes < _COLUMNAR_LEDGER_MIN_BYTES:
        yield None
        return
    try:
        import pyarrow as pa
        import pyarrow.json as paj
    except ImportError:
        yield None
        return
    arrow_types = {
        "bool": pa.bool_(),
        "float": pa.float64(),
        "int": pa.int64(),
        "string": pa.string(),
    }
    schema = pa.schema(
        [pa.field(field, arrow_types[kind]) for field, kind in projected_schema.items()]
    )
    cache_root = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
    temporary_root = Path(cache_root) if cache_root else None
    with tempfile.TemporaryFile(dir=temporary_root) as temporary:
        _write_recent_ledger_lines(
            source,
            selected_spans=selected_spans,
            maximum_rows=maximum_rows,
            target=temporary,
        )
        with paj.open_json(
            temporary,
            read_options=paj.ReadOptions(block_size=4 << 20, use_threads=True),
            parse_options=paj.ParseOptions(
                explicit_schema=schema,
                unexpected_field_behavior="ignore",
            ),
        ) as reader:

            yield iter(reader)


def _bounded_parquet_history_rows(
    path: Path,
    *,
    session_dates: list[str] | tuple[str, ...],
    maximum_rows: int,
) -> tuple[list[dict[str, Any]], int, tuple[int, int, int, int, int] | None]:
    """Read a bounded newest slice from an immutable historical detail table."""

    source = Path(path)
    if not source.is_file() or not session_dates or maximum_rows <= 0:
        return [], 0, None
    stat = source.stat()
    signature = metadata_signature(stat)
    try:
        import polars as pl
    except ImportError as exc:  # pragma: no cover - production runtime requires Polars
        raise RuntimeError(
            "Polars is required for historical dashboard tables"
        ) from exc
    selected = [str(value) for value in session_dates]
    lazy = pl.scan_parquet(source).filter(pl.col("session_date").is_in(selected))
    total = int(lazy.select(pl.len().alias("rows")).collect().item())
    if total == 0:
        return [], 0, signature
    frame = (
        lazy.sort(["session_date", "market", "symbol"])
        .tail(int(maximum_rows))
        .collect()
    )
    final_stat = source.stat()
    if metadata_signature(final_stat) != signature:
        raise OSError(f"historical dashboard table changed while reading: {source}")
    return frame.to_dicts(), total, signature


class _SessionRowsTooLarge(Exception):
    pass


class _SessionRowsBuffer(io.BytesIO):
    def write(self, value: bytes) -> int:
        if self.tell() + len(value) > _SESSION_FACTS_CACHE_MAX_ITEM_BYTES:
            raise _SessionRowsTooLarge
        return super().write(value)


def _complete_session_rows(
    path: Path, session_date: str, *, recorded_at_fallback: bool,
) -> list[dict[str, Any]]:
    """Reuse complete raw facts; cache bounds never limit the returned rows."""

    signature = metadata_signature(path.stat())
    cache_key = (path.resolve(), None, str(session_date), bool(recorded_at_fallback))
    with _SESSION_TAIL_CACHE_LOCK:
        cached = _SESSION_TAIL_CACHE.get(cache_key)
    if isinstance(cached, _CompleteSessionRows) and cached.signature == signature:
        # Only our own in-process Pickler creates these bytes. Each load owns a
        # new nested graph; callers cannot mutate facts retained by the cache.
        rows = pickle.loads(cached.payload)
        if metadata_signature(path.stat()) != signature:
            raise DashboardSnapshotChanged(f"dashboard ledger changed during cached read: {path}")
        return rows

    index_key = (path.resolve(), bool(recorded_at_fallback))
    with _shared_query_lock(("ledger_session_index", *index_key)):
        previous_index = _LEDGER_SESSION_INDEX_CACHE.get(index_key)
        index_signature = previous_index.facts_signature if previous_index else None
    observations = [index_signature]
    if isinstance(cached, _CompleteSessionRows):
        observations.append(cached.signature)
    # Capture both observations BEFORE any index refresh. A same-size rewrite
    # with restored mtime defeats the legacy four-field index signature. Do not
    # reload that stale persistent index when we have observed this change.
    force_refresh = any(
        prior is not None and prior[:4] == signature[:4] and prior[4] != signature[4]
        for prior in observations
    )
    with _SESSION_TAIL_CACHE_LOCK:
        _SESSION_TAIL_CACHE.pop(cache_key, None)
    options = {"force_index_refresh": True} if force_refresh else {}
    # Hand off this exact read-before signature under the index lock. Publishing
    # it only after JSON decoding leaves another reader free to cache old spans
    # under a newly observed ctime. It is runtime invalidation evidence, not a
    # persisted integrity proof; losing both observations restores the legacy
    # four-field disk-index boundary.
    rows = list(_rows_for_sessions(
        path, [session_date], None, recorded_at_fallback=recorded_at_fallback,
        observed_signature=signature, **options,
    ).get(session_date, ()))
    if metadata_signature(path.stat()) != signature:
        raise DashboardSnapshotChanged(f"dashboard ledger changed during complete session read: {path}")
    try:
        with _SessionRowsBuffer() as buffer:
            pickle.Pickler(buffer, protocol=5).dump(rows)
            encoded = buffer.getvalue()
    except (_SessionRowsTooLarge, pickle.PicklingError, TypeError, RecursionError):
        # An uncacheable session remains complete and readable. Source errors
        # and resource exhaustion are not cache misses and are never swallowed.
        encoded = None
    if metadata_signature(path.stat()) != signature:
        raise DashboardSnapshotChanged(f"dashboard ledger changed before session cache publication: {path}")
    if encoded is None:
        return rows
    if len(encoded) > _SESSION_FACTS_CACHE_MAX_BYTES or _TAIL_CACHE_MAX_ENTRIES <= 0:
        return rows
    with _SESSION_TAIL_CACHE_LOCK:
        _SESSION_TAIL_CACHE.pop(cache_key, None)
        while _SESSION_TAIL_CACHE and (
            len(_SESSION_TAIL_CACHE) >= _TAIL_CACHE_MAX_ENTRIES
            or sum(len(entry.payload) for entry in _SESSION_TAIL_CACHE.values()
                   if isinstance(entry, _CompleteSessionRows)) + len(encoded)
            > _SESSION_FACTS_CACHE_MAX_BYTES
        ):
            _SESSION_TAIL_CACHE.pop(next(iter(_SESSION_TAIL_CACHE)))
        _SESSION_TAIL_CACHE[cache_key] = _CompleteSessionRows(signature, encoded)
    return rows


def _tail_for_session(
    path: Path,
    maximum_rows: int | None,
    session_date: str,
    *,
    recorded_at_fallback: bool = False,
) -> list[dict[str, Any]]:
    """Return matching rows; None preserves complete session facts, without a cap."""

    if (maximum_rows is not None and maximum_rows <= 0) or not path.is_file():
        return []
    if maximum_rows is None:
        return _complete_session_rows(
            path, session_date, recorded_at_fallback=recorded_at_fallback,
        )
    stat = path.stat()
    cache_key = (
        path.resolve(),
        int(maximum_rows),
        str(session_date),
        bool(recorded_at_fallback),
    )
    signature = metadata_signature(stat)
    with _SESSION_TAIL_CACHE_LOCK:
        cached = _SESSION_TAIL_CACHE.get(cache_key)
        if cached and cached[:5] == signature:
            return list(cached[5])

    index_cache_key = (path.resolve(), bool(recorded_at_fallback))
    persistent_index_path = _persistent_ledger_index_path(
        path, recorded_at_fallback=recorded_at_fallback
    )
    if (
        index_cache_key in _LEDGER_SESSION_INDEX_CACHE
        or persistent_index_path is not None
        and persistent_index_path.is_file()
    ):
        indexed = list(
            _rows_for_sessions(
                path,
                [session_date],
                maximum_rows,
                recorded_at_fallback=recorded_at_fallback,
            ).get(session_date, ())
        )
        final_stat = path.stat()
        if metadata_signature(final_stat) == signature:
            with _SESSION_TAIL_CACHE_LOCK:
                if len(_SESSION_TAIL_CACHE) >= _TAIL_CACHE_MAX_ENTRIES:
                    _SESSION_TAIL_CACHE.pop(next(iter(_SESSION_TAIL_CACHE)))
                _SESSION_TAIL_CACHE[cache_key] = (*signature, indexed)
        return indexed

    newest_first: list[dict[str, Any]] = []
    with open_paper_journal(path, "rb") as handle:
        cursor = handle.seek(0, 2)
        remainder = b""
        while cursor > 0 and len(newest_first) < maximum_rows:
            chunk_size = min(1 << 20, cursor)
            cursor -= chunk_size
            handle.seek(cursor)
            data = handle.read(chunk_size) + remainder
            lines = data.split(b"\n")
            remainder = lines[0]
            for line in reversed(lines[1:]):
                if not line.strip():
                    continue
                payload = json.loads(line.decode("utf-8"))
                if not isinstance(payload, dict):
                    continue
                explicit = str(payload.get("session_date") or "")
                matches = explicit == session_date
                if recorded_at_fallback and not explicit:
                    matches = _is_taipei_session_date(
                        payload.get("recorded_at"), session_date
                    )
                if matches:
                    newest_first.append(payload)
                    if len(newest_first) >= maximum_rows:
                        break
        if cursor == 0 and remainder.strip() and len(newest_first) < maximum_rows:
            payload = json.loads(remainder.decode("utf-8"))
            if isinstance(payload, dict):
                explicit = str(payload.get("session_date") or "")
                matches = explicit == session_date
                if recorded_at_fallback and not explicit:
                    matches = _is_taipei_session_date(
                        payload.get("recorded_at"), session_date
                    )
                if matches:
                    newest_first.append(payload)
    result = list(reversed(newest_first))
    final_stat = path.stat()
    if metadata_signature(final_stat) == signature:
        with _SESSION_TAIL_CACHE_LOCK:
            if len(_SESSION_TAIL_CACHE) >= _TAIL_CACHE_MAX_ENTRIES:
                _SESSION_TAIL_CACHE.pop(next(iter(_SESSION_TAIL_CACHE)))
            _SESSION_TAIL_CACHE[cache_key] = (*signature, result)
    return list(result)


def dashboard_opening_attempt_rows(state_dir: Path) -> list[dict[str, Any]]:
    """Observe the independent diagnostic journal before financial admission."""
    return _tail(Path(state_dir) / "opening_signal_latency.jsonl", 10_000,
        row_decoder=_decode_opening_latency_row_for_dashboard, verified_append=True)


def _latest_contiguous_session_rows(
    path: Path,
    session_date: str,
    maximum_rows: int,
    *,
    recorded_at_fallback: bool = False,
) -> list[dict[str, Any]]:
    """Read every span of the latest session through the reusable byte index.

    An account import appends its full history after existing accounts. Even
    the latest engine date can therefore occupy several disjoint spans. The
    persisted index is extended only for appended bytes; a date in engine state
    alone is not evidence that its rows form one contiguous tail block.
    """

    if maximum_rows <= 0 or not path.is_file():
        return []
    stat = path.stat()
    cache_key = (
        path.resolve(),
        int(maximum_rows),
        str(session_date),
        bool(recorded_at_fallback),
    )
    signature = metadata_signature(stat)
    with _LATEST_SESSION_BLOCK_CACHE_LOCK:
        cached = _LATEST_SESSION_BLOCK_CACHE.get(cache_key)
        if cached and cached[:5] == signature:
            return list(cached[5])

    result = list(_rows_for_sessions(
        path, [session_date], maximum_rows,
        recorded_at_fallback=recorded_at_fallback,
    ).get(session_date, ()))
    final_stat = path.stat()
    if metadata_signature(final_stat) == signature:
        with _LATEST_SESSION_BLOCK_CACHE_LOCK:
            if len(_LATEST_SESSION_BLOCK_CACHE) >= _TAIL_CACHE_MAX_ENTRIES:
                _LATEST_SESSION_BLOCK_CACHE.pop(next(iter(_LATEST_SESSION_BLOCK_CACHE)))
            _LATEST_SESSION_BLOCK_CACHE[cache_key] = (*signature, result)
    return list(result)


def _percentile(values: list[float], quantile: float) -> float | None:
    finite = sorted(value for value in values if math.isfinite(value))
    if not finite:
        return None
    if len(finite) == 1:
        return round(finite[0], 3)
    position = (len(finite) - 1) * min(1.0, max(0.0, quantile))
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    value = finite[lower] + (finite[upper] - finite[lower]) * (position - lower)
    return round(value, 3)


def _latency_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    successful = [row for row in rows if str(row.get("result") or "") == "registered"]
    values = [
        float(value)
        for row in successful
        if (value := _finite_float(row.get("input_to_ledger_ms"))) is not None
    ]
    latest = successful[-1] if successful else None
    stage_names = sorted(
        {str(name) for row in successful for name in (row.get("stages") or {})}
    )
    stage_p50_ms = {
        name: _percentile(
            [
                float(value)
                for row in successful
                if (value := _finite_float((row.get("stages") or {}).get(name)))
                is not None
            ],
            0.5,
        )
        for name in stage_names
    }
    bottleneck_counts: dict[str, int] = {}
    for row in successful:
        name = str(row.get("bottleneck_stage") or "")
        if name:
            bottleneck_counts[name] = bottleneck_counts.get(name, 0) + 1
    dominant_bottleneck = (
        max(bottleneck_counts, key=lambda name: (bottleneck_counts[name], name))
        if bottleneck_counts
        else None
    )
    return {
        "schema_version": 1,
        "measurement_boundary": "signal_input_to_simulation_ledger_persisted",
        "sample_count": len(values),
        "terminal_sample_count": len(rows),
        "registered_sample_count": len(successful),
        "latest_ms": round(values[-1], 3) if values else None,
        "p50_ms": _percentile(values, 0.5),
        "p95_ms": _percentile(values, 0.95),
        "max_ms": round(max(values), 3) if values else None,
        "latest_market": latest.get("market") if latest else None,
        "latest_recorded_at": latest.get("recorded_at") if latest else None,
        "latest_ready_to_ledger_ms": latest.get("ready_to_ledger_ms")
        if latest
        else None,
        "latest_bottleneck_stage": latest.get("bottleneck_stage") if latest else None,
        "latest_bottleneck_ms": latest.get("bottleneck_ms") if latest else None,
        "dominant_bottleneck_stage": dominant_bottleneck,
        "stage_p50_ms": stage_p50_ms,
        "simulation_only": True,
        "not_external_order_or_venue_rtt": True,
    }


def _opening_latency_row_projection(row: dict[str, Any]) -> dict[str, Any]:
    """Retain exactly the failed-attempt inputs consumed by the summary below.

    Failed attempts can embed full-universe transport diagnostics on every
    retry. Keep the append-only receipt intact, but do not cache those unused
    fields in a web worker. Ready/registered rows retain their complete timing,
    transport and publication contracts, including unknown future fields.
    """
    if row.get("source") != "discord_scheduled_signal" or row.get("status") == "ready":
        return row
    return {
        name: row[name]
        for name in _OPENING_FAILED_ATTEMPT_FIELDS
        if name in row
    }


def _decode_opening_latency_row(line: bytes) -> Any:
    """Skip constructing unused failure payloads; retain stdlib compatibility.

    A typed partial decoder scans unknown JSON fields without materializing
    full-universe transport maps. Non-failures retain the complete raw schema.
    Missing msgspec or JSON extensions it rejects use the original decoder;
    corrupt receipts still raise rather than disappearing from the audit.
    """
    # A partial decoder may skip UTF-8 validation inside unknown fields. Keep
    # the original whole-line validation even for discarded diagnostics.
    text = line.decode("utf-8")
    if _OPENING_FAILURE_DECODER is not None:
        try:
            row = _OPENING_FAILURE_DECODER.decode(text)
        except _ProjectionDecodeError:
            pass
        else:
            if row.source == "discord_scheduled_signal" and row.status != "ready":
                return {
                    name: value for name in _OPENING_FAILED_ATTEMPT_FIELDS
                    if (value := getattr(row, name)) is not _PROJECTION_UNSET
                }
    payload = private_json.loads(text)
    return _opening_latency_row_projection(payload) if isinstance(payload, dict) else payload


def _decode_opening_latency_row_for_dashboard(line: bytes) -> Any:
    """Keep a damaged diagnostic line visible without failing financial reads.

    The strict decoder remains the audit/benchmark contract. A physical line
    with invalid JSON or UTF-8 is not recovered or promoted into evidence;
    the dashboard counts it and marks all aggregate timing claims incomplete.
    The original append-only bytes remain untouched.
    """
    try:
        return _decode_opening_latency_row(line)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {_OPENING_CORRUPT_LINE: True}


def _opening_signal_latency_summary(
    rows: list[dict[str, Any]],
    *,
    expected_markets: list[str],
    session_date: str,
) -> dict[str, Any]:
    """Summarize source arrival and controllable 09:00 signal stages by day."""

    goal_ms = 1_000.0
    expected = sorted({str(value) for value in expected_markets if str(value)})
    scheduled_ids = {
        (str(row.get("session_date") or "")[:10], str(row.get("market") or ""), str(row["signal_id"]))
        for row in rows
        if row.get("source") == "discord_scheduled_signal" and row.get("status") == "ready" and row.get("signal_id")
    }
    by_session: dict[str, dict[str, dict[str, Any]]] = {}
    failures_by_session: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        market = str(row.get("market") or "")
        if expected and market not in expected:
            continue
        is_attempt = str(row.get("source") or "") == "discord_scheduled_signal"
        status = str(row.get("status") or "")
        if is_attempt:
            row_session = str(row.get("session_date") or "")[:10]
            if status != "ready":
                if row_session:
                    message = str(row.get("error_message") or "")
                    reason_code = "opening_signal_attempt_failed"
                    coverage = row.get("opening_input_coverage")
                    if row.get("error_type") == "TWPublicSourceUpdatePending":
                        reason_code = "tw_public_source_update_pending"
                    elif row.get("error_type") == "TWTradingUniversePending":
                        reason_code = "tw_official_trading_universe_pending"
                    elif message.startswith("same-session TW model input coverage is not ready;"):
                        reason_code = "tw_opening_input_coverage_pending"
                        if not isinstance(coverage, Mapping):
                            names = {"active": "active", "observed_opens": "opens", "observed_quotes": "responses", "required_inputs": "required", "observed_no_prints": "no_prints"}
                            coverage = {public: int(value) for source, public in names.items()
                                        if (match := re.search(r"\b" + source + r"=(\d+)\b", message))
                                        and (value := match.group(1)) is not None}
                    safe_coverage = {name: int(value) for name in ("active", "opens", "responses", "required", "no_prints", "official_trading_count")
                                     if isinstance(coverage, Mapping)
                                     and (value := coverage.get(name)) is not None
                                     and isinstance(value, (int, float)) and math.isfinite(value) and value >= 0}
                    if isinstance(coverage, Mapping) and coverage.get("denominator_contract") == "official_current_trading_symbols_in_model_v1":
                        safe_coverage["denominator_contract"] = coverage["denominator_contract"]
                    failures_by_session.setdefault(row_session, []).append(
                        {
                            "market": market,
                            "recorded_at": row.get("recorded_at"),
                            "error_type": row.get("error_type"),
                            "error_code": row.get("error_code"),
                            "reason_code": reason_code,
                            "failure_stage": row.get("failure_stage"),
                            "opening_input_coverage": safe_coverage,
                        }
                    )
                continue
        elif str(row.get("result") or "") != "registered":
            continue

        try:
            started = _timestamp(row.get("signal_started_at"))
            ready = _timestamp(row.get("signal_ready_at"))
        except (TypeError, ValueError):
            continue
        local_started = started.astimezone(TAIPEI)
        row_session = str(row.get("session_date") or local_started.date().isoformat())
        try:
            gate = (
                _timestamp(row.get("gate_at"))
                if is_attempt
                else datetime.fromisoformat(f"{row_session}T09:00:00+08:00").astimezone(
                    timezone.utc
                )
            )
        except (TypeError, ValueError):
            continue
        queue_ms = (started - gate).total_seconds() * 1000.0
        measured_ready_ms = _finite_float(row.get("ready_from_open_ms"))
        ready_ms = (
            measured_ready_ms
            if is_attempt and measured_ready_ms is not None
            else (ready - gate).total_seconds() * 1000.0
        )
        # Scheduled recovery remains a real missed opening SLO, even after
        # five minutes. Unrelated manual/replay samples keep their old window.
        scheduled_signal_id = str(row.get("signal_id") or "")
        scheduled_match = (row_session, market, scheduled_signal_id) in scheduled_ids
        maximum_queue_ms = 15_600_000.0 if is_attempt or scheduled_match else 300_000.0
        if queue_ms < -1_000.0 or queue_ms > maximum_queue_ms or ready_ms < 0.0:
            continue
        raw_stages = row.get("stages") or {}
        stages = {
            str(name): round(float(value), 3)
            for name, raw_value in raw_stages.items()
            if (value := _finite_float(raw_value)) is not None and value >= 0.0
        }
        bottleneck_stage = (
            max(stages, key=lambda name: (stages[name], name)) if stages else None
        )
        receipt = row.get("price_receipt_timing") or {}
        source_ready_ms = _finite_float(row.get("source_ready_from_open_ms"))
        if source_ready_ms is None and isinstance(receipt, Mapping):
            source_ready_ms = _finite_float(
                receipt.get("coverage_receipt_from_open_ms")
            )
        source_to_signal_ms = _finite_float(row.get("source_ready_to_signal_ms"))
        if source_to_signal_ms is None and isinstance(receipt, Mapping):
            source_to_signal_ms = _finite_float(
                receipt.get("coverage_to_signal_ready_ms")
            )
        published_ms = _finite_float(row.get("published_from_open_ms"))
        ledger_ms = _finite_float(row.get("opening_gate_to_ledger_ms"))
        if ledger_ms is None and row.get("ledger_persisted_at"):
            try:
                ledger_ms = (_timestamp(row["ledger_persisted_at"]) - gate).total_seconds() * 1000.0
            except (TypeError, ValueError):
                pass
        if ledger_ms is not None and ledger_ms < 0.0:
            ledger_ms = None
        candidate = {
            "market": market,
            "signal_id": row.get("signal_id"),
            "started_at": row.get("signal_started_at"),
            "ready_at": row.get("signal_ready_at"),
            "published_at": row.get("artifact_published_at"),
            "consumer_detected_at": row.get("consumer_detected_at"),
            "ledger_persisted_at": row.get("ledger_persisted_at"),
            "queue_ms": round(queue_ms, 3),
            "scheduler_wake_ms": stages.get("scheduler_wake_ms"),
            "compute_ms": round(
                max(0.0, (ready - started).total_seconds() * 1000.0), 3
            ),
            "ready_from_0900_ms": round(ready_ms, 3),
            "delayed_recovery": queue_ms > 300_000.0,
            "published_from_0900_ms": published_ms,
            "input_to_ledger_ms": _finite_float(row.get("input_to_ledger_ms")),
            "ready_to_ledger_ms": _finite_float(row.get("ready_to_ledger_ms")),
            "ledger_from_0900_ms": round(ledger_ms, 3) if ledger_ms is not None else None,
            "source_ready_from_0900_ms": source_ready_ms,
            "source_ready_to_signal_ms": source_to_signal_ms,
            "stages": stages,
            "bottleneck_stage": bottleneck_stage,
            "bottleneck_ms": stages.get(bottleneck_stage) if bottleneck_stage else None,
            "price_receipt_timing": receipt if isinstance(receipt, Mapping) else {},
            "quote_transport": row.get("quote_transport")
            if isinstance(row.get("quote_transport"), Mapping)
            else {},
            "state_publication": row.get("state_publication")
            if isinstance(row.get("state_publication"), Mapping)
            else None,
            "previous_signal_history_disabled": row.get(
                "previous_signal_history_disabled"
            ),
            "telemetry_source": "opening_attempt_v2"
            if is_attempt
            else "executor_latency_v1",
        }
        existing = by_session.setdefault(row_session, {}).get(market)
        if (
            existing is not None
            and existing.get("signal_id")
            and existing.get("signal_id") == candidate.get("signal_id")
        ):
            merged_stages = {
                **(existing.get("stages") or {}),
                **candidate["stages"],
            }
            existing["stages"] = merged_stages
            merged_bottleneck = (
                max(
                    merged_stages,
                    key=lambda name: (merged_stages[name], name),
                )
                if merged_stages
                else None
            )
            existing["bottleneck_stage"] = merged_bottleneck
            existing["bottleneck_ms"] = (
                merged_stages.get(merged_bottleneck) if merged_bottleneck else None
            )
            for name in (
                "published_at",
                "consumer_detected_at",
                "ledger_persisted_at",
                "published_from_0900_ms",
                "input_to_ledger_ms",
                "ready_to_ledger_ms",
                "ledger_from_0900_ms",
                "source_ready_from_0900_ms",
                "source_ready_to_signal_ms",
            ):
                if existing.get(name) is None and candidate.get(name) is not None:
                    existing[name] = candidate[name]
            if not existing.get("price_receipt_timing"):
                existing["price_receipt_timing"] = candidate["price_receipt_timing"]
            if not existing.get("quote_transport"):
                existing["quote_transport"] = candidate["quote_transport"]
            if not existing.get("state_publication"):
                existing["state_publication"] = candidate["state_publication"]
            if is_attempt:
                existing["previous_signal_history_disabled"] = candidate[
                    "previous_signal_history_disabled"
                ]
            existing["telemetry_source"] = "opening_attempt_v2+executor_latency_v1"
            continue
        if existing is None or float(candidate["ready_from_0900_ms"]) < float(
            existing["ready_from_0900_ms"]
        ):
            by_session[row_session][market] = candidate

    trend: list[dict[str, Any]] = []
    all_sessions = sorted(set(by_session) | set(failures_by_session))
    for day in all_sessions:
        modes_by_market = by_session.get(day, {})
        mode_rows = [modes_by_market[key] for key in sorted(modes_by_market)]
        ready_values = [float(row["ready_from_0900_ms"]) for row in mode_rows]
        source_values = [
            float(value)
            for row in mode_rows
            if (value := _finite_float(row.get("source_ready_from_0900_ms")))
            is not None
        ]
        controllable_values = [
            float(value)
            for row in mode_rows
            if (value := _finite_float(row.get("source_ready_to_signal_ms")))
            is not None
        ]
        ledger_markets = sorted(row["market"] for row in mode_rows if row.get("ledger_from_0900_ms") is not None)
        ledger_values = [float(row["ledger_from_0900_ms"]) for row in mode_rows if row.get("ledger_from_0900_ms") is not None]
        ledger_complete = bool(expected) and ledger_markets == expected
        observed = sorted(modes_by_market)
        first_ready_ms = round(min(ready_values), 3) if ready_values else None
        final_ready_ms = round(max(ready_values), 3) if ready_values else None
        complete = bool(expected) and observed == expected
        latest_failures: dict[str, dict[str, Any]] = {}
        for failure in failures_by_session.get(day, ()):
            market = str(failure["market"])
            if market not in latest_failures or str(failure.get("recorded_at") or "") > str(latest_failures[market].get("recorded_at") or ""):
                latest_failures[market] = failure
        trend.append(
            {
                "session_date": day,
                "observed_mode_count": len(observed),
                "observed_markets": observed,
                "expected_mode_count": len(expected),
                "complete": complete,
                "missing_markets": sorted(set(expected) - set(observed)),
                "failure_count": len(failures_by_session.get(day, ())),
                "failures": failures_by_session.get(day, ()),
                "latest_failures": [latest_failures[market] for market in sorted(latest_failures)],
                "first_ready_ms": first_ready_ms,
                "final_ready_ms": final_ready_ms,
                "ledger_observed_mode_count": len(ledger_markets),
                "ledger_complete": ledger_complete,
                "ledger_missing_markets": sorted(set(expected) - set(ledger_markets)),
                "first_ledger_ms": round(min(ledger_values), 3) if ledger_values else None,
                "latest_observed_ledger_ms": round(max(ledger_values), 3) if ledger_values else None,
                "final_ledger_ms": round(max(ledger_values), 3) if ledger_complete else None,
                "all_ledgers_goal_met": ledger_complete and max(ledger_values) <= goal_ms,
                "first_source_ready_ms": round(min(source_values), 3)
                if source_values
                else None,
                "final_source_ready_ms": round(max(source_values), 3)
                if source_values
                else None,
                "source_ready_to_signal_p50_ms": _percentile(controllable_values, 0.5),
                "source_ready_to_signal_max_ms": round(max(controllable_values), 3)
                if controllable_values
                else None,
                "first_signal_goal_met": first_ready_ms is not None
                and first_ready_ms <= goal_ms,
                "all_modes_goal_met": complete
                and final_ready_ms is not None
                and final_ready_ms <= goal_ms,
                "modes": mode_rows,
            }
        )
    current = next(
        (dict(row) for row in reversed(trend) if row["session_date"] == session_date),
        {
            "session_date": session_date,
            "observed_mode_count": 0,
            "observed_markets": [],
            "expected_mode_count": len(expected),
            "complete": False,
            "missing_markets": expected,
            "failure_count": 0,
            "failures": [],
            "latest_failures": [],
            "first_ready_ms": None,
            "final_ready_ms": None,
            "ledger_observed_mode_count": 0,
            "ledger_complete": False,
            "ledger_missing_markets": expected,
            "first_ledger_ms": None,
            "latest_observed_ledger_ms": None,
            "final_ledger_ms": None,
            "all_ledgers_goal_met": False,
            "first_source_ready_ms": None,
            "final_source_ready_ms": None,
            "source_ready_to_signal_p50_ms": None,
            "source_ready_to_signal_max_ms": None,
            "first_signal_goal_met": False,
            "all_modes_goal_met": False,
            "modes": [],
        },
    )
    current_markets = current.get("observed_markets") or []
    previous = next(
        (
            row
            for row in reversed(trend)
            if row["session_date"] < session_date
            and row.get("final_ready_ms") is not None
            # Aggregate latency is comparable only when the same modes ran.
            # Otherwise a faster value can merely mean fewer models existed.
            and (row.get("observed_markets") or []) == current_markets
        ),
        None,
    )
    current_final = _finite_float(current.get("final_ready_ms"))
    previous_final = _finite_float((previous or {}).get("final_ready_ms"))
    change_ms = (
        round(current_final - previous_final, 3)
        if current_final is not None and previous_final is not None
        else None
    )
    current.update(
        {
            "schema_version": 2,
            "measurement_boundary": "09:00_gate_to_local_quote_coverage_to_immutable_signal_ready",
            "goal_ms": goal_ms,
            "slo_ms": goal_ms,
            "slo_met": bool(current.get("all_modes_goal_met")),
            "previous_session_date": (previous or {}).get("session_date"),
            "previous_final_ready_ms": previous_final,
            "change_vs_previous_ms": change_ms,
            "improved_vs_previous": change_ms is not None and change_ms < 0.0,
            "trend": trend[-30:],
            "metric_definitions": {
                "total": "09:00 market gate to immutable signal-ready timestamp",
                "source": "09:00 market gate to required local callback-receipt coverage",
                "controllable": "required local quote coverage to immutable signal ready",
                "ledger": "09:00 gate to actual simulation-ledger persist time, including waiting/replay; not a broker fill or full-target-fill proof",
                "clock": "timezone-aware wall clock across processes; monotonic clock within each process stage",
            },
            "simulation_only": True,
            "not_external_order_or_venue_rtt": True,
        }
    )
    return current


def _line_count_source_identity(path: Path) -> tuple[tuple[int, ...], str | None]:
    generation = _tail_file_signature(path.stat())
    return generation, head_for_source_generation(path, generation)


def _line_count(path: Path, *, exact_cache_only: bool = False) -> int | None:
    if not path.is_file():
        if _managed_journal(path):
            with open_paper_journal(path):
                pass  # An enrolled missing/nonregular projection must raise, never count as empty.
        return 0
    observed = path.stat()
    generation = _tail_file_signature(observed)
    key = path.resolve()
    # A large journal prefix verification must not serialize line counts for
    # unrelated order, fill, mark or other product journals.
    with _shared_query_lock(("ledger_line_count", key)):
        cache_root = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
        persistent_path = None
        if cache_root and Path(cache_root).is_dir():
            digest = hashlib.sha256(str(key).encode("utf-8")).hexdigest()
            persistent_path = Path(cache_root) / f"ledger-line-count-v2-{digest}.json"
        with _LINE_COUNT_LOCK:
            cached = _LINE_COUNT_CACHE.get(key)
        if cached is None or cached.generation != generation:
            # Session discovery has already read and verified these bytes.
            # Reuse its count only at the EXACT complete source generation;
            # old/partial/rewritten indexes keep the normal hash/count path.
            for fallback in (False, True):
                index = _LEDGER_SESSION_INDEX_CACHE.get((key, fallback))
                if index is None:
                    index = _load_persistent_ledger_index(path, recorded_at_fallback=fallback, stat=observed)
                if (index is not None and index.line_count is not None
                        and index.scanned_offset == index.observed_size
                        and (index.device, index.inode, index.observed_size,
                             index.modified_ns, index.changed_ns) == generation):
                    cached = _LedgerLineCount(generation, index.line_count,
                                              index.prefix_sha256, index.journal_head)
                    break
        if cached is None and persistent_path is not None:
            try:
                payload = json.loads(persistent_path.read_bytes())
                captured = payload["generation"]
                count = payload["count"]
                prefix, head = payload.get("prefix_sha256"), payload.get("journal_head")
                valid_hash = lambda value: (isinstance(value, str) and len(value) == 64
                    and all(char in "0123456789abcdef" for char in value))
                if (payload.get("schema_version") != 2 or payload.get("source") != str(key)
                        or not isinstance(captured, list) or len(captured) != 5
                        or any(type(value) is not int for value in captured)
                        or type(count) is not int or not 0 <= count <= captured[2]
                        or not (valid_hash(prefix) and head is None or valid_hash(head) and prefix is None)):
                    raise ValueError("invalid proof-bound persistent line count")
                cached = _LedgerLineCount(tuple(captured), count, prefix, head)
            except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError):
                pass
        if cached is not None and cached.generation == generation:
            # This is an exact census, not a proposed append baseline. Verify
            # its accepted head pointer and raw generation without reopening
            # all parent manifests (or repeatedly rejecting a compacted seed).
            # Any changed source still takes the byte/ancestry proof below.
            if head_for_source_generation(path, generation) == cached.journal_head:
                if _tail_file_signature(path.stat()) != generation:
                    raise OSError("line-count source changed during cache admission")
                record_captured_paper_dependency(
                    ("ledger_line_count", str(key)), (generation, cached.journal_head),
                    lambda: _line_count_source_identity(path),
                )
                with _LINE_COUNT_LOCK:
                    _LINE_COUNT_CACHE[key] = cached
                return cached.count
        if exact_cache_only:
            # The date index can cover every byte without recording a global
            # LF count. An uncached count must not put a full scan on HTTP.
            return None
        parent = cached if (cached is not None and cached.generation[:2] == generation[:2]
                            and cached.generation[2] <= generation[2]) else None
        parent_size = parent.generation[2] if parent else 0
        with open_paper_journal_from_parent(
            path, parent_head=parent.journal_head if parent else None,
            parent_size=parent_size, minimum_offset=max(parent_size - 1, 0),
        ) as handle:
            if _tail_file_signature(os.fstat(handle.fileno())) != generation:
                raise OSError("line-count source changed before read")
            snapshot = snapshot_of(handle)
            digest = hashlib.sha256() if snapshot is None else None
            start, count = 0, 0
            if cached is not None:
                if cached.generation[:2] == generation[:2] and cached.generation[2] <= generation[2]:
                    if snapshot is not None and snapshot.extends(cached.journal_head, cached.generation[2]):
                        start, count = cached.generation[2], cached.count
                    elif snapshot is None and cached.prefix_sha256 is not None:
                        prefix = _hash_jsonl_prefix(handle, cached.generation[2])
                        if prefix.hexdigest() == cached.prefix_sha256:
                            start, count, digest = cached.generation[2], cached.count, prefix
            # A growing same-inode legacy file may also have rewritten old
            # lines. Only a full-prefix hash or immutable ancestor proves reuse.
            handle.seek(start)
            remaining = generation[2] - start
            while remaining > 0:
                chunk = handle.read(min(1 << 20, remaining))
                if not chunk:
                    raise OSError("line-count source truncated while reading")
                count += chunk.count(b"\n")
                if digest is not None:
                    digest.update(chunk)
                remaining -= len(chunk)
            if (_tail_file_signature(os.fstat(handle.fileno())) != generation
                    or _tail_file_signature(path.stat()) != generation):
                raise OSError("line-count source changed during read")
            result = _LedgerLineCount(generation, count, digest.hexdigest() if digest is not None else None,
                                      snapshot.head["sha256"] if snapshot is not None else None)
        with _LINE_COUNT_LOCK:
            _LINE_COUNT_CACHE[key] = result
        if persistent_path is not None:
            temporary = persistent_path.with_name(
                f".{persistent_path.name}.{os.getpid()}.tmp"
            )
            try:
                temporary.write_text(
                    json.dumps(
                        {
                            "schema_version": 2,
                            "source": str(key),
                            "generation": list(result.generation),
                            "count": result.count,
                            "prefix_sha256": result.prefix_sha256,
                            "journal_head": result.journal_head,
                        },
                        separators=(",", ":"),
                    )
                    + "\n",
                    encoding="utf-8",
                )
                os.chmod(temporary, 0o600)
                os.replace(temporary, persistent_path)
            except OSError:
                try:
                    temporary.unlink(missing_ok=True)
                except OSError:
                    pass
        return count


def _summary_line_count(path: Path) -> int | None:
    """Avoid waiting on another request's long scan or starting one for an optional total."""
    if not path.is_file() or path.stat().st_size <= _SIGNAL_LINE_COUNT_SYNC_MAX_BYTES:
        return _line_count(path)
    lock = _shared_query_lock(("ledger_line_count", path.resolve()))
    if not lock.acquire(blocking=False):
        return None
    try:
        return _line_count(path, exact_cache_only=True)
    finally:
        lock.release()


def _signal_page_record_count(path: Path) -> int | None:
    """Do not stall a complete signal page for a cold, global line count.

    A count is returned only when it is exact for the observed file and, for
    managed journals, the immutable head. Expensive legacy prefix verification
    stays in the canonical counter, asynchronously and once per source.
    """
    if not path.is_file():
        return _line_count(path)
    generation = _tail_file_signature(path.stat())
    if generation[2] <= _SIGNAL_LINE_COUNT_SYNC_MAX_BYTES:
        return _line_count(path)
    key = path.resolve()
    with _LINE_COUNT_LOCK:
        cached = _LINE_COUNT_CACHE.get(key)
    if cached is None or cached.generation != generation:
        index = _LEDGER_SESSION_INDEX_CACHE.get((key, False))
        if (index is not None and index.line_count is not None
                and index.scanned_offset == index.observed_size
                and (index.device, index.inode, index.observed_size, index.modified_ns, index.changed_ns) == generation):
            cached = _LedgerLineCount(generation, index.line_count, index.prefix_sha256, index.journal_head)
    if (cached is not None and cached.generation == generation
            and _line_count_source_identity(path) == (generation, cached.journal_head)
            and _tail_file_signature(path.stat()) == generation):
        # The same full, generation-fenced scan counted all LFs. Reopening
        # every immutable ancestor to validate an unchanged HEAD used to do
        # costly work even on a cache *hit*. Preserve the captured dependency.
        record_captured_paper_dependency(("ledger_line_count", str(key)), (generation, cached.journal_head),
                                         lambda: _line_count_source_identity(path))
        return cached.count
    with _LINE_COUNT_BACKGROUND_LOCK:
        if (key not in _LINE_COUNT_BACKGROUND_PENDING
                and time.monotonic() >= _LINE_COUNT_BACKGROUND_RETRY_AFTER.get(key, 0.0)):
            _LINE_COUNT_BACKGROUND_PENDING.add(key)

            def build_count() -> None:
                try:
                    _line_count(path)
                except (OSError, ValueError) as exc:
                    logging.getLogger(__name__).warning("signal ledger count remains unavailable: %s", type(exc).__name__)
                    with _LINE_COUNT_BACKGROUND_LOCK:
                        _LINE_COUNT_BACKGROUND_RETRY_AFTER[key] = time.monotonic() + 30.0
                finally:
                    with _LINE_COUNT_BACKGROUND_LOCK:
                        _LINE_COUNT_BACKGROUND_PENDING.discard(key)

            try:
                threading.Thread(target=build_count, name="signal-ledger-line-count", daemon=True).start()
            except RuntimeError:
                _LINE_COUNT_BACKGROUND_PENDING.discard(key)
                _LINE_COUNT_BACKGROUND_RETRY_AFTER[key] = time.monotonic() + 30.0
    return None


def _timestamp(value: object) -> datetime:
    parsed = datetime.fromisoformat(str(value))
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp has no timezone: {value!r}")
    return parsed.astimezone(timezone.utc)


def _finite_float(value: object) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _capital_return(
    initial_capital: object, total_equity: object
) -> tuple[float | None, float | None]:
    return capital_return(initial_capital, total_equity)


def _load_benchmark_history(root: Path) -> dict[str, Any]:
    """Load the immutable benchmark origin without risking dashboard uptime."""

    path = root / BENCHMARK_HISTORY_FILENAME
    if not path.is_file():
        return {}
    try:
        payload = _object(path)
    except (OSError, json.JSONDecodeError, ValueError):
        return {"load_error": "benchmark_history_unavailable"}
    if int(payload.get("schema_version") or 0) not in {1, 2}:
        return {"load_error": "benchmark_history_schema_unsupported"}
    return payload


def _persistent_benchmark_history_path(source: Path) -> Path | None:
    cache_root = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
    if not cache_root:
        return None
    root = Path(cache_root)
    if not root.is_dir():
        return None
    digest = hashlib.sha256(str(source.resolve()).encode("utf-8")).hexdigest()
    return root / f"benchmark-history-index-v1-{digest}.json.gz"


def _persistent_history_projection_path(
    state_dir: Path, *, history_encoding: str
) -> Path | None:
    cache_root = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
    if not cache_root:
        return None
    root = Path(cache_root)
    if not root.is_dir():
        return None
    digest = hashlib.sha256(str(Path(state_dir).resolve()).encode("utf-8")).hexdigest()
    encoding_version = {
        "minute_columns_v1": "v1",
        "minute_columns_v2": "v2",
    }.get(history_encoding)
    if encoding_version is None:
        return None
    return root / f"history-projection-all-1m-{encoding_version}-{digest}.json.gz"


def _history_projection_source_fingerprint(payload: Mapping[str, Any]) -> str:
    encoded = json.dumps(
        payload,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _load_persistent_history_projection(
    state_dir: Path,
    *,
    source_fingerprint: str,
    history_encoding: str,
) -> dict[str, Any] | None:
    cache_path = _persistent_history_projection_path(
        state_dir, history_encoding=history_encoding
    )
    if cache_path is None or not cache_path.is_file():
        return None
    try:
        if cache_path.stat().st_size > _HISTORY_PROJECTION_CACHE_MAX_COMPRESSED_BYTES:
            return None
        envelope = json.loads(gzip.decompress(cache_path.read_bytes()))
        if (
            not isinstance(envelope, Mapping)
            or int(envelope.get("cache_schema_version") or 0)
            != _HISTORY_PROJECTION_CACHE_SCHEMA_VERSION
            or envelope.get("source_fingerprint") != source_fingerprint
        ):
            return None
        snapshot = envelope.get("snapshot")
        if (
            not isinstance(snapshot, dict)
            or int(snapshot.get("schema_version") or 0) != DASHBOARD_SCHEMA_VERSION
            or snapshot.get("range") != "all"
            or snapshot.get("history_encoding") != history_encoding
            or snapshot.get("history") != []
            or not isinstance(snapshot.get("minute_series"), list)
        ):
            return None
        returned_points = int(snapshot.get("returned_points") or 0)
        point_field = (
            "points" if history_encoding == "minute_columns_v1" else "minute_indexes"
        )
        observed_points = sum(
            len(series.get(point_field) or ())
            for series in snapshot["minute_series"]
            if isinstance(series, Mapping)
        )
        if history_encoding == "minute_columns_v2" and not isinstance(
            snapshot.get("minute_axis"), list
        ):
            return None
        if returned_points < 0 or observed_points != returned_points:
            return None
        return snapshot
    except (
        EOFError,
        OSError,
        TypeError,
        ValueError,
        json.JSONDecodeError,
        gzip.BadGzipFile,
    ):
        return None


def _persist_history_projection(
    state_dir: Path,
    *,
    source_fingerprint: str,
    history_encoding: str,
    snapshot: Mapping[str, Any],
) -> None:
    cache_path = _persistent_history_projection_path(
        state_dir, history_encoding=history_encoding
    )
    if cache_path is None:
        return
    temporary = cache_path.with_name(
        f".{cache_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    )
    try:
        encoded = json.dumps(
            {
                "cache_schema_version": _HISTORY_PROJECTION_CACHE_SCHEMA_VERSION,
                "source_fingerprint": source_fingerprint,
                "snapshot": snapshot,
            },
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        compressed = gzip.compress(encoded, compresslevel=1)
        if len(compressed) > _HISTORY_PROJECTION_CACHE_MAX_COMPRESSED_BYTES:
            return
        with temporary.open("xb") as handle:
            handle.write(compressed)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, cache_path)
    except (OSError, TypeError, ValueError):
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


def _history_session_projection_root(state_dir: Path) -> Path | None:
    cache_root = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
    if not cache_root:
        return None
    root = Path(cache_root)
    if not root.is_dir():
        return None
    digest = hashlib.sha256(str(Path(state_dir).resolve()).encode("utf-8")).hexdigest()
    return root / f"history-session-projection-v{_HISTORY_SESSION_PROJECTION_SCHEMA_VERSION}-{digest}"


def _history_session_head(state_dir: Path) -> dict[str, Any] | None:
    root = _history_session_projection_root(state_dir)
    if root is None:
        return None
    path = root / "head.json"
    try:
        if not path.is_file() or path.stat().st_size > 4 * 1024 * 1024:
            return None
        payload = json.loads(path.read_bytes())
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return None
    if (
        not isinstance(payload, dict)
        or int(payload.get("schema_version") or 0)
        != _HISTORY_SESSION_PROJECTION_SCHEMA_VERSION
        or not isinstance(payload.get("sessions"), Mapping)
        or not isinstance(payload.get("sources"), Mapping)
    ):
        return None
    return payload


def _atomic_private_bytes(path: Path, encoded: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(
        f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    )
    try:
        with temporary.open("xb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)
    except BaseException:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _digest_ledger_sessions(
    path: Path,
    index: _LedgerSessionIndex | None,
    *,
    previous: Mapping[str, Any] | None,
) -> tuple[dict[str, str], dict[str, Any]]:
    if index is None:
        return {}, {"identity": None, "sessions": {}}
    identity = [index.device, index.inode, index.observed_size, index.modified_ns]
    previous_identity = previous.get("identity") if isinstance(previous, Mapping) else None
    previous_sessions = previous.get("sessions") if isinstance(previous, Mapping) else None
    previous_sessions = previous_sessions if isinstance(previous_sessions, Mapping) else {}
    output: dict[str, str] = {}
    metadata: dict[str, dict[str, Any]] = {}
    source = Path(path)
    with open_paper_journal(source, "rb") as handle:
        opened = os.fstat(handle.fileno())
        if (opened.st_dev, opened.st_ino) != (index.device, index.inode):
            raise DashboardSnapshotChanged(f"dashboard ledger changed before session digest: {source}")
        for session_date in sorted(index.spans):
            spans = [list(span) for span in index.spans[session_date]]
            prior = previous_sessions.get(session_date)
            can_reuse = bool(
                isinstance(prior, Mapping)
                and previous.get("lineage") == index.lineage
                and previous_identity is not None
                and list(previous_identity[:2]) == identity[:2]
                and prior.get("spans") == spans
                and len(str(prior.get("sha256") or "")) == 64
            )
            if can_reuse:
                digest = str(prior["sha256"])
            else:
                checksum = hashlib.sha256()
                for start, end in index.spans[session_date]:
                    handle.seek(start)
                    remaining = end - start
                    while remaining > 0:
                        chunk = handle.read(min(1024 * 1024, remaining))
                        if not chunk:
                            raise OSError(f"dashboard ledger truncated: {source}")
                        checksum.update(chunk)
                        remaining -= len(chunk)
                digest = checksum.hexdigest()
            output[session_date] = digest
            metadata[session_date] = {"spans": spans, "sha256": digest}
        finished = os.fstat(handle.fileno())
    if (finished.st_dev, finished.st_ino, finished.st_size, finished.st_mtime_ns) != (
        index.device,
        index.inode,
        index.observed_size,
        index.modified_ns,
    ):
        raise DashboardSnapshotChanged(f"dashboard ledger changed during session digest: {source}")
    return output, {"identity": identity, "lineage": index.lineage, "sessions": metadata}


def _history_session_source_context(
    *,
    state_dir: Path,
    product: str,
    benchmark_history: _BenchmarkHistoryIndex,
    benchmark_projection: BenchmarkProjection | None,
    marks_path: Path,
    marks_index: _LedgerSessionIndex | None,
    live_benchmark_path: Path,
    live_benchmark_index: _LedgerSessionIndex | None,
    overnight_history_marks: tuple[Mapping[str, Any], ...],
    enabled_markets: tuple[str, ...] | None = None,
    carried_views=None,
) -> tuple[dict[str, str], dict[str, Any], list[str]]:
    previous_head = _history_session_head(state_dir) or {}
    previous_sources = previous_head.get("sources")
    previous_sources = previous_sources if isinstance(previous_sources, Mapping) else {}
    mark_digests, mark_source = _digest_ledger_sessions(
        marks_path,
        marks_index,
        previous=previous_sources.get("marks")
        if isinstance(previous_sources.get("marks"), Mapping)
        else None,
    )
    live_digests, live_source = _digest_ledger_sessions(
        live_benchmark_path,
        live_benchmark_index,
        previous=previous_sources.get("live_benchmark")
        if isinstance(previous_sources.get("live_benchmark"), Mapping)
        else None,
    )
    if benchmark_projection is not None:
        benchmark_digests = {
            str(session_date): str(entry.get("sha256") or "")
            for session_date, entry in benchmark_projection.session_entries.items()
            if isinstance(entry, Mapping) and entry.get("sha256")
        }
        benchmark_source = {
            "sha256": benchmark_projection.source_sha256,
            "size": benchmark_projection.source_size,
            "modified_ns": benchmark_projection.source_modified_ns,
        }
    else:
        benchmark_digests = {
            session_date: _history_projection_source_fingerprint(
                {"marks": list(rows)}
            )
            for session_date, rows in benchmark_history.marks_by_session.items()
        }
        benchmark_source = {
            "identity": [
                benchmark_history.device,
                benchmark_history.inode,
                benchmark_history.size,
                benchmark_history.modified_ns,
            ]
        }
    overnight_grouped: dict[str, list[Mapping[str, Any]]] = {}
    for row in overnight_history_marks:
        session_date = str(row.get("session_date") or "")[:10]
        if session_date:
            overnight_grouped.setdefault(session_date, []).append(row)
    overnight_digests = {
        session_date: _history_projection_source_fingerprint({"marks": rows})
        for session_date, rows in overnight_grouped.items()
    }
    origins_digest = _history_projection_source_fingerprint(
        {"origins": benchmark_history.origins}
    )
    session_dates = sorted(
        set(mark_digests)
        | set(live_digests)
        | set(benchmark_digests)
        | set(overnight_digests)
        | set(carried_views or {})
    )
    fingerprints = {
        session_date: _history_projection_source_fingerprint(
            {
                "schema_version": _HISTORY_SESSION_PROJECTION_SCHEMA_VERSION,
                "dashboard_schema_version": DASHBOARD_SCHEMA_VERSION,
                "product": product,
                "enabled_markets": enabled_markets,
                "marks": mark_digests.get(session_date),
                "benchmark": benchmark_digests.get(session_date),
                "live_benchmark": live_digests.get(session_date),
                "overnight": overnight_digests.get(session_date),
                **({"carried_valuation": carried_views[session_date]} if session_date in (carried_views or {}) else {}),
                # Live benchmark marks are rebased through this origin. A
                # changed origin therefore invalidates only projection shards,
                # never the canonical ledgers themselves.
                "benchmark_origins": origins_digest,
            }
        )
        for session_date in session_dates
    }
    return fingerprints, {
        "marks": mark_source,
        "live_benchmark": live_source,
        "benchmark": benchmark_source,
        "benchmark_origins_sha256": origins_digest,
    }, session_dates


def _session_projection_payload(
    *,
    session_date: str,
    source_fingerprint: str,
    grouped: Mapping[str, list[dict[str, Any]]],
    is_overnight: bool,
) -> dict[str, Any]:
    retained = {
        series_id: [
            row for row in rows if str(row.get("session_date") or "") == session_date
        ]
        for series_id, rows in grouped.items()
    }
    retained = {key: value for key, value in retained.items() if value}
    minute_axis = sorted(
        {
            int(row["timestamp_seconds"] // 60)
            for rows in retained.values()
            for row in rows
        }
    )
    minute_index = {minute: index for index, minute in enumerate(minute_axis)}
    series_payload: list[dict[str, Any]] = []
    series_summary: list[dict[str, Any]] = []
    historical_rows = sorted(
        (
            row
            for rows in retained.values()
            for row in rows
            if row["historical_minute_replay"]
        ),
        key=lambda row: (float(row["timestamp_seconds"]), str(row["series_id"])),
    )
    delayed_events = sum(row.get("valuation_source") == "source_pinned_delayed_auction_event_v1"
                         for row in historical_rows)
    coverage = [
        value
        for row in historical_rows
        if (value := _finite_float(row.get("fresh_trade_notional_coverage_ratio")))
        is not None
    ]
    for series_id, rows in retained.items():
        first = rows[0]
        last = rows[-1]
        points_per_session = (
            2
            if is_overnight and first["series_type"] == "strategy"
            else 270
            if first["series_type"] == "strategy"
            else 300
            if series_id == "benchmark_tx_continuous"
            else 271
        )
        series_payload.append(
            {
                "series_id": series_id,
                "series_type": first["series_type"],
                "minute_indexes": [
                    minute_index[int(row["timestamp_seconds"] // 60)] for row in rows
                ],
                "cumulative_return_fraction": [
                    row["cumulative_return_fraction"] for row in rows
                ],
                "cumulative_return_pct": [
                    row["cumulative_return_pct"] for row in rows
                ],
                "quality_flags": [
                    int(row["valuation_stale"])
                    | (int(row["historical_minute_replay"]) << 1)
                    | (
                        int(int(row.get("missing_price_position_count") or 0) > 0)
                        << 2
                    )
                    | (CASH_WAITING_QUALITY_BIT if row.get("valuation_source") == CASH_WAITING_MARK else 0)
                    for row in rows
                ],
            }
        )
        series_summary.append(
            {
                "series_id": series_id,
                "series_type": first["series_type"],
                "first_minute": first["minute"],
                "last_minute": last["minute"],
                "first_wealth_index": first["_wealth_index"],
                "last_wealth_index": last["_wealth_index"],
                "initial_capital_twd": first["_initial_capital_twd"],
                "start_equity_twd": first["_total_equity_twd"],
                "end_equity_twd": last["_total_equity_twd"],
                "cumulative_return_fraction": last["cumulative_return_fraction"],
                "cumulative_return_pct": last["cumulative_return_pct"],
                "point_count": len(rows),
                "delayed_auction_event_points": sum(
                    row.get("valuation_source") == "source_pinned_delayed_auction_event_v1" for row in rows),
                "expected_points_per_session": points_per_session,
            }
        )
    return {
        "schema_version": _HISTORY_SESSION_PROJECTION_SCHEMA_VERSION,
        "session_date": session_date,
        "source_fingerprint": source_fingerprint,
        "minute_axis": minute_axis,
        "minute_series": series_payload,
        "series_summary": series_summary,
        "historical": {
            "replay_points": len(historical_rows) - delayed_events,
            "delayed_auction_event_points": delayed_events,
            "carried_price_points": sum(
                int(row.get("last_trade_carried_position_count") or 0) > 0
                for row in historical_rows
            ),
            "missing_price_points": sum(
                int(row.get("missing_price_position_count") or 0) > 0
                for row in historical_rows
            ),
            "fresh_coverage_sum": sum(coverage),
            "fresh_coverage_count": len(coverage),
            "fresh_coverage_values": coverage,
            "fresh_coverage_min": min(coverage) if coverage else None,
            "valuation_contracts": sorted(
                {
                    str(value)
                    for row in historical_rows
                    if (value := row.get("minute_valuation_contract"))
                }
            ),
            "valuation_sources": sorted(
                {
                    str(value)
                    for row in historical_rows
                    if (value := row.get("valuation_source"))
                }
            ),
        },
    }


def _partition_history_rows_by_session(
    grouped: Mapping[str, list[dict[str, Any]]],
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    partitioned: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for series_id, rows in grouped.items():
        for row in rows:
            session_date = str(row.get("session_date") or "")
            if session_date:
                partitioned.setdefault(session_date, {}).setdefault(
                    series_id, []
                ).append(row)
    return partitioned


def _persist_history_session_shard(
    state_dir: Path, payload: Mapping[str, Any]
) -> dict[str, Any] | None:
    root = _history_session_projection_root(state_dir)
    if root is None:
        return None
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    digest = hashlib.sha256(encoded).hexdigest()
    session_date = str(payload["session_date"])
    relative = Path("shards") / session_date / f"{digest}.json.gz"
    target = root / relative
    if not target.is_file():
        compressed = gzip.compress(encoded, compresslevel=1, mtime=0)
        if len(compressed) > _HISTORY_SESSION_PROJECTION_MAX_COMPRESSED_BYTES:
            return None
        _atomic_private_bytes(target, compressed)
    return {
        "source_fingerprint": payload["source_fingerprint"],
        "sha256": digest,
        "path": relative.as_posix(),
        "point_count": sum(
            len(series.get("minute_indexes") or ())
            for series in payload.get("minute_series") or ()
            if isinstance(series, Mapping)
        ),
    }


def _load_history_session_shard(
    state_dir: Path,
    *,
    session_date: str,
    entry: Mapping[str, Any],
    source_fingerprint: str,
) -> dict[str, Any] | None:
    root = _history_session_projection_root(state_dir)
    if root is None or entry.get("source_fingerprint") != source_fingerprint:
        return None
    digest = str(entry.get("sha256") or "")
    relative = Path(str(entry.get("path") or ""))
    if (
        len(digest) != 64
        or relative.is_absolute()
        or ".." in relative.parts
        or relative.parts[:2] != ("shards", session_date)
    ):
        return None
    path = root / relative
    try:
        if path.stat().st_size > _HISTORY_SESSION_PROJECTION_MAX_COMPRESSED_BYTES:
            return None
        encoded = gzip.decompress(path.read_bytes())
        if hashlib.sha256(encoded).hexdigest() != digest:
            return None
        # This is a sealed private cache, not the source ledger or a change to
        # public JSON. Keep the byte hash and the decoder's stdlib fallback.
        payload = private_json.loads(encoded)
    except (EOFError, OSError, TypeError, ValueError, json.JSONDecodeError, gzip.BadGzipFile):
        return None
    if (
        not isinstance(payload, dict)
        or int(payload.get("schema_version") or 0)
        != _HISTORY_SESSION_PROJECTION_SCHEMA_VERSION
        or payload.get("session_date") != session_date
        or payload.get("source_fingerprint") != source_fingerprint
        or not isinstance(payload.get("minute_axis"), list)
        or not isinstance(payload.get("minute_series"), list)
        or not isinstance(payload.get("series_summary"), list)
    ):
        return None
    observed_points = sum(
        len(series.get("minute_indexes") or ())
        for series in payload["minute_series"]
        if isinstance(series, Mapping)
    )
    if type(entry.get("point_count")) is not int or observed_points != entry["point_count"]:
        return None
    return payload


def _persist_history_session_head(
    state_dir: Path,
    *,
    product: str,
    sources: Mapping[str, Any],
    available_session_dates: list[str],
    sessions: Mapping[str, Mapping[str, Any]],
) -> None:
    root = _history_session_projection_root(state_dir)
    if root is None:
        return
    old = _history_session_head(state_dir) or {}
    old_sessions = old.get("sessions")
    old_sessions = old_sessions if isinstance(old_sessions, Mapping) else {}
    changed = [
        {
            "schema_version": _HISTORY_SESSION_PROJECTION_SCHEMA_VERSION,
            "session_date": session_date,
            "previous_sha256": (
                old_sessions.get(session_date, {}).get("sha256")
                if isinstance(old_sessions.get(session_date), Mapping)
                else None
            ),
            "sha256": entry.get("sha256"),
            "source_fingerprint": entry.get("source_fingerprint"),
        }
        for session_date, entry in sessions.items()
        if not isinstance(old_sessions.get(session_date), Mapping)
        or old_sessions[session_date].get("sha256") != entry.get("sha256")
    ]
    removed = sorted(set(old_sessions) - set(sessions))
    changed.extend(
        {
            "schema_version": _HISTORY_SESSION_PROJECTION_SCHEMA_VERSION,
            "session_date": session_date,
            "previous_sha256": old_sessions[session_date].get("sha256"),
            "sha256": None,
            "source_fingerprint": None,
        }
        for session_date in removed
        if isinstance(old_sessions[session_date], Mapping)
    )
    if changed:
        root.mkdir(parents=True, exist_ok=True)
        delta = root / "delta.jsonl"
        descriptor = os.open(
            delta,
            os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_CLOEXEC,
            0o600,
        )
        try:
            os.chmod(delta, 0o600)
            for row in changed:
                os.write(
                    descriptor,
                    json.dumps(
                        row,
                        ensure_ascii=True,
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode("utf-8")
                    + b"\n",
                )
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    head = {
        "schema_version": _HISTORY_SESSION_PROJECTION_SCHEMA_VERSION,
        "product": product,
        "sources": sources,
        "available_session_dates": available_session_dates,
        "sessions": dict(sessions),
    }
    if old == head:
        return
    _atomic_private_bytes(
        root / "head.json",
        json.dumps(
            head,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        + b"\n",
    )


def _merge_history_session_shards(
    shards: list[Mapping[str, Any]],
    *,
    available_session_dates: list[str],
    is_overnight: bool,
) -> dict[str, Any]:
    axis: list[int] = []
    series_parts: dict[str, dict[str, Any]] = {}
    summaries: dict[str, list[Mapping[str, Any]]] = {}
    replay_points = carried_points = missing_points = delayed_event_points = 0
    coverage_values: list[float] = []
    coverage_minima: list[float] = []
    contracts: set[str] = set()
    sources: set[str] = set()
    for shard in sorted(shards, key=lambda item: str(item["session_date"])):
        local_axis = [int(value) for value in shard["minute_axis"]]
        offset = len(axis)
        axis.extend(local_axis)
        for series in shard["minute_series"]:
            series_id = str(series["series_id"])
            target = series_parts.setdefault(
                series_id,
                {
                    "series_id": series_id,
                    "series_type": series["series_type"],
                    "minute_indexes": [],
                    "cumulative_return_fraction": [],
                    "cumulative_return_pct": [],
                    "quality_flags": [],
                    "first_minute": local_axis[int(series["minute_indexes"][0])],
                },
            )
            target["minute_indexes"].extend(
                offset + int(index) for index in series["minute_indexes"]
            )
            target["cumulative_return_fraction"].extend(
                series["cumulative_return_fraction"]
            )
            target["cumulative_return_pct"].extend(series["cumulative_return_pct"])
            target["quality_flags"].extend(series["quality_flags"])
        for summary in shard["series_summary"]:
            summaries.setdefault(str(summary["series_id"]), []).append(summary)
        historical = shard.get("historical") or {}
        replay_points += int(historical.get("replay_points") or 0)
        delayed_event_points += int(historical.get("delayed_auction_event_points") or 0)
        carried_points += int(historical.get("carried_price_points") or 0)
        missing_points += int(historical.get("missing_price_points") or 0)
        coverage_values.extend(
            float(value) for value in historical.get("fresh_coverage_values") or ()
        )
        if (minimum := _finite_float(historical.get("fresh_coverage_min"))) is not None:
            coverage_minima.append(minimum)
        contracts.update(str(value) for value in historical.get("valuation_contracts") or ())
        sources.update(str(value) for value in historical.get("valuation_sources") or ())
    if axis != sorted(set(axis)):
        raise ValueError("history session projection minute axes overlap or are unsorted")
    ordered_series = sorted(
        series_parts.values(),
        key=lambda item: (int(item["first_minute"]), str(item["series_id"])),
    )
    minute_series: list[dict[str, Any]] = []
    for series in ordered_series:
        fractions = series.pop("cumulative_return_fraction")
        baseline = 1.0 + float(fractions[0])
        returns = [
            ((1.0 + float(value)) / baseline - 1.0) * 100.0
            if baseline > 0.0
            else ((1.0 + float(value)) - baseline) * 100.0
            for value in fractions
        ]
        series.pop("first_minute", None)
        minute_series.append(
            {
                "series_id": series["series_id"],
                "series_type": series["series_type"],
                "minute_indexes": series["minute_indexes"],
                "return_pct": returns,
                "cumulative_return_pct": series["cumulative_return_pct"],
                "quality_flags": series["quality_flags"],
            }
        )
    range_summary: list[dict[str, Any]] = []
    for series_id in sorted(summaries):
        parts = sorted(summaries[series_id], key=lambda item: str(item["first_minute"]))
        first = parts[0]
        last = parts[-1]
        baseline_wealth = float(first["first_wealth_index"])
        end_wealth = float(last["last_wealth_index"])
        initial_capital = _finite_float(first.get("initial_capital_twd"))
        baseline_equity = _finite_float(first.get("start_equity_twd"))
        end_equity = _finite_float(last.get("end_equity_twd"))
        if baseline_equity is None and initial_capital is not None:
            baseline_equity = initial_capital * baseline_wealth
        if end_equity is None and initial_capital is not None:
            end_equity = initial_capital * end_wealth
        period_return = (
            end_wealth / baseline_wealth - 1.0
            if baseline_wealth > 0.0
            else end_wealth - baseline_wealth
        )
        session_counts = {
            str(part["first_minute"])[:10]: int(part["point_count"])
            for part in parts
        }
        expected_per_session = int(first["expected_points_per_session"])
        expected_points = expected_per_session * len(session_counts)
        point_count = sum(session_counts.values())
        delayed_count = sum(int(part.get("delayed_auction_event_points") or 0) for part in parts)
        range_summary.append(
            {
                "series_id": series_id,
                "series_type": first["series_type"],
                "baseline_kind": "first_visible_mark",
                "baseline_at_utc": first["first_minute"],
                "baseline_equity_twd": baseline_equity,
                "initial_capital_twd": initial_capital,
                "start_at_utc": first["first_minute"],
                "end_at_utc": last["last_minute"],
                "start_equity_twd": _finite_float(first.get("start_equity_twd")),
                "end_equity_twd": end_equity,
                "range_net_pnl_twd": (
                    end_equity - baseline_equity
                    if end_equity is not None and baseline_equity is not None
                    else None
                ),
                "return_fraction": period_return,
                "return_pct": period_return * 100.0,
                "cumulative_net_pnl_twd": (
                    end_equity - initial_capital
                    if end_equity is not None and initial_capital is not None
                    else None
                ),
                "cumulative_return_fraction": last["cumulative_return_fraction"],
                "cumulative_return_pct": last["cumulative_return_pct"],
                "period_return_fraction": period_return,
                "period_return_pct": period_return * 100.0,
                "point_count": point_count,
                "delayed_auction_event_points": delayed_count,
                "session_point_counts": session_counts,
                "expected_minute_points": expected_points,
                "expected_points_per_session": expected_per_session,
                "minute_coverage_ratio": (
                    (point_count - delayed_count) / expected_points if expected_points else None
                ),
            }
        )
    returned_points = sum(
        len(series["minute_indexes"]) for series in minute_series
    )
    coverage_start = (
        datetime.fromtimestamp(axis[0] * 60, tz=timezone.utc).isoformat(timespec="minutes")
        if axis
        else None
    )
    coverage_end = (
        datetime.fromtimestamp(axis[-1] * 60, tz=timezone.utc).isoformat(timespec="minutes")
        if axis
        else None
    )
    return {
        "schema_version": DASHBOARD_SCHEMA_VERSION,
        "simulation_only": True,
        "production_order_possible": False,
        "range": "all",
        "range_seconds": None,
        "start_date": None,
        "end_date": None,
        "available_start_date": min(available_session_dates)
        if available_session_dates
        else None,
        "available_end_date": max(available_session_dates)
        if available_session_dates
        else None,
        "anchor_at_utc": (
            datetime.fromtimestamp(axis[-1] * 60, tz=timezone.utc).isoformat()
            if axis
            else None
        ),
        "coverage_start_utc": coverage_start,
        "coverage_end_utc": coverage_end,
        "raw_points_in_range": returned_points,
        "returned_points": returned_points,
        "downsampled": False,
        "curve_granularity": "auction_events" if is_overnight else "1m",
        "history_contract": (
            "13:30 official close and next-session 09:00 official open "
            "counterfactual events; no intraminute interpolation or exchange fill claim"
            if is_overnight
            else "right_labelled_one_minute"
        ),
        "expected_right_labelled_session_minute_points": 270,
        "expected_strategy_session_points_from_09_01": 270,
        "expected_stock_benchmark_session_points_including_09_00": 271,
        "expected_tx_day_session_points": 300,
        "expected_overnight_auction_event_points": 2 if is_overnight else None,
        "return_basis": "selected_range_first_visible_mark",
        "cumulative_return_basis": "initial_capital_cumulative_total_equity",
        "period_return_basis": "selected_range_first_visible_mark",
        "range_summary": range_summary,
        "historical_minute_replay_points": replay_points,
        "historical_delayed_auction_event_points": delayed_event_points,
        "historical_minute_carried_price_points": carried_points,
        "historical_minute_missing_price_points": missing_points,
        "historical_minute_min_fresh_trade_notional_coverage_ratio": (
            min(coverage_minima) if coverage_minima else None
        ),
        "historical_minute_mean_fresh_trade_notional_coverage_ratio": (
            sum(coverage_values) / len(coverage_values) if coverage_values else None
        ),
        "historical_minute_valuation_contracts": sorted(contracts),
        "historical_minute_valuation_sources": sorted(sources),
        "history": [],
        "history_encoding": "minute_columns_v2",
        "minute_axis": axis,
        "minute_series": minute_series,
    }


def _load_or_rebuild_history_session_projection(
    *,
    state_dir: Path,
    product: str,
    is_overnight: bool,
    source_fingerprints: Mapping[str, str],
    sources: Mapping[str, Any],
    available_session_dates: list[str],
    history_state: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    started = time.perf_counter()
    head = _history_session_head(state_dir)
    if head is None or head.get("product") != product:
        return None
    head_sessions = head.get("sessions")
    if not isinstance(head_sessions, Mapping):
        return None
    loaded: dict[str, dict[str, Any]] = {}
    changed: list[str] = []
    for session_date in available_session_dates:
        entry = head_sessions.get(session_date)
        shard = (
            _load_history_session_shard(
                state_dir,
                session_date=session_date,
                entry=entry,
                source_fingerprint=source_fingerprints[session_date],
            )
            if isinstance(entry, Mapping)
            else None
        )
        if shard is None:
            changed.append(session_date)
        else:
            loaded[session_date] = shard
    # Missing/backfilled dates and corrections are independent absolute-NAV
    # session projections, not a recurrence. There is no reason to recompute
    # unchanged history after 8 changes or after a date was removed. The head
    # writer records removals as tombstones; retained shards stay immutable.
    loaded_at = time.perf_counter()
    entries = {
        session_date: dict(head_sessions[session_date])
        for session_date in loaded
        if isinstance(head_sessions.get(session_date), Mapping)
    }
    for session_date in changed:
        captured: dict[str, dict[str, Any]] = {
            session_date: {
                "source_fingerprint": source_fingerprints[session_date]
            }
        }
        build_dashboard_history_snapshot(
            state_dir=state_dir,
            range_key="all",
            start_date=session_date,
            end_date=session_date,
            maximum_points_per_series=10_000,
            resolution="1m",
            history_encoding="minute_columns_v2",
            use_memory_cache=False,
            use_persistent_cache=False,
            use_session_projection=False,
            _session_projection_capture=captured,
            _committed_history_state=history_state,
        )
        shard = captured.get(session_date)
        if not isinstance(shard, dict):
            return None
        entry = _persist_history_session_shard(state_dir, shard)
        if entry is None:
            return None
        loaded[session_date] = shard
        entries[session_date] = entry
    _persist_history_session_head(
        state_dir,
        product=product,
        sources=sources,
        available_session_dates=available_session_dates,
        sessions=entries,
    )
    rebuilt_at = time.perf_counter()
    result = _merge_history_session_shards(
        list(loaded.values()),
        available_session_dates=available_session_dates,
        is_overnight=is_overnight,
    )
    with _HISTORY_PROJECTION_WORK_LOCK:
        if len(_HISTORY_PROJECTION_WORK) >= 128:
            _HISTORY_PROJECTION_WORK.pop(next(iter(_HISTORY_PROJECTION_WORK)))
        _HISTORY_PROJECTION_WORK[Path(state_dir).resolve()] = {
            "mode": "session_delta", "available_sessions": len(available_session_dates),
            "rebuilt_sessions": list(changed),
            "reused_sessions": len(available_session_dates) - len(changed),
            "removed_sessions": sorted(set(head_sessions) - set(available_session_dates)),
            "load_seconds": loaded_at - started,
            "rebuild_seconds": rebuilt_at - loaded_at,
            "merge_seconds": time.perf_counter() - rebuilt_at,
            "wall_seconds": time.perf_counter() - started,
        }
    return result


def history_projection_work(state_dir: Path) -> dict[str, Any]:
    """Last actual shard operation, separate from API/response-cache timing."""
    with _HISTORY_PROJECTION_WORK_LOCK:
        return deepcopy(_HISTORY_PROJECTION_WORK.get(Path(state_dir).resolve(), {}))


def _make_benchmark_history_index(
    payload: Mapping[str, Any], *, stat: os.stat_result
) -> _BenchmarkHistoryIndex:
    load_error = str(payload.get("load_error") or "") or None
    raw_origins = payload.get("origins")
    origins = {
        str(key): value
        for key, value in (
            raw_origins.items() if isinstance(raw_origins, Mapping) else ()
        )
        if isinstance(value, Mapping)
    }
    marks = tuple(
        row for row in (payload.get("marks") or ()) if isinstance(row, Mapping)
    )
    grouped: dict[str, list[Mapping[str, Any]]] = {}
    for row in marks:
        session_date = str(row.get("session_date") or "")[:10]
        if not session_date:
            continue
        grouped.setdefault(session_date, []).append(row)
    return _BenchmarkHistoryIndex(
        device=stat.st_dev,
        inode=stat.st_ino,
        size=stat.st_size,
        modified_ns=stat.st_mtime_ns,
        origins=origins,
        marks=marks,
        marks_by_session={key: tuple(value) for key, value in grouped.items()},
        load_error=load_error,
    )


def _load_persistent_benchmark_history_index(
    source: Path, *, stat: os.stat_result
) -> _BenchmarkHistoryIndex | None:
    cache_path = _persistent_benchmark_history_path(source)
    if cache_path is None or not cache_path.is_file():
        return None
    try:
        if cache_path.stat().st_size > _BENCHMARK_HISTORY_CACHE_MAX_COMPRESSED_BYTES:
            return None
        payload = json.loads(gzip.decompress(cache_path.read_bytes()))
        if not isinstance(payload, Mapping):
            return None
        if int(payload.get("schema_version") or 0) != (
            _BENCHMARK_HISTORY_CACHE_SCHEMA_VERSION
        ):
            return None
        if str(payload.get("source") or "") != str(source.resolve()):
            return None
        if (
            int(payload.get("device")),
            int(payload.get("inode")),
            int(payload.get("size")),
            int(payload.get("modified_ns")),
        ) != (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns):
            return None
        index = _make_benchmark_history_index(payload, stat=stat)
        if int(payload.get("mark_count") or -1) != len(index.marks):
            return None
        return index
    except (
        EOFError,
        OSError,
        TypeError,
        ValueError,
        json.JSONDecodeError,
        gzip.BadGzipFile,
    ):
        return None


def _persist_benchmark_history_index(
    source: Path, *, index: _BenchmarkHistoryIndex
) -> None:
    cache_path = _persistent_benchmark_history_path(source)
    if cache_path is None:
        return
    latest_indices: dict[tuple[str, str], int] = {}
    for row_index, row in enumerate(index.marks):
        latest_indices[
            (
                str(row.get("session_date") or ""),
                str(row.get("benchmark_id") or ""),
            )
        ] = row_index
    compact_marks = [
        dict(row)
        if latest_indices.get(
            (
                str(row.get("session_date") or ""),
                str(row.get("benchmark_id") or ""),
            )
        )
        == row_index
        else {
            key: value
            for key, value in row.items()
            if key in _BENCHMARK_HISTORY_INTERIOR_FIELDS
        }
        for row_index, row in enumerate(index.marks)
    ]
    payload = {
        "schema_version": _BENCHMARK_HISTORY_CACHE_SCHEMA_VERSION,
        "source": str(source.resolve()),
        "device": index.device,
        "inode": index.inode,
        "size": index.size,
        "modified_ns": index.modified_ns,
        "mark_count": len(index.marks),
        "load_error": index.load_error,
        "origins": index.origins,
        "marks": compact_marks,
    }
    temporary = cache_path.with_name(
        f".{cache_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    )
    try:
        encoded = json.dumps(
            payload,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        compressed = gzip.compress(encoded, compresslevel=1)
        if len(compressed) > _BENCHMARK_HISTORY_CACHE_MAX_COMPRESSED_BYTES:
            return
        with temporary.open("xb") as handle:
            handle.write(compressed)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, cache_path)
    except (OSError, TypeError, ValueError):
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


def _benchmark_history_index(root: Path) -> _BenchmarkHistoryIndex:
    """Index immutable benchmark marks once per source-file generation.

    ``benchmark_history.json`` is hundreds of MiB in production.  Filtering its
    complete in-memory mark list for one session on every status poll made an
    otherwise small request scale with all retained history.  Keep source order
    for the history endpoint and a separate O(1) session lookup for status/date
    views.  The index is invalidated by the same inode/size/mtime contract as
    the existing object cache.
    """

    path = (Path(root) / BENCHMARK_HISTORY_FILENAME).resolve()
    with _BENCHMARK_HISTORY_INDEX_LOCK:
        for _attempt in range(3):
            try:
                stat = path.stat()
            except FileNotFoundError:
                return _BenchmarkHistoryIndex(
                    device=0,
                    inode=0,
                    size=0,
                    modified_ns=0,
                    origins={},
                    marks=(),
                    marks_by_session={},
                    load_error="benchmark_history_unavailable",
                )
            signature = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
            cached = _BENCHMARK_HISTORY_INDEX_CACHE.get(path)
            if (
                cached is not None
                and (
                    cached.device,
                    cached.inode,
                    cached.size,
                    cached.modified_ns,
                )
                == signature
            ):
                return cached

            projection = load_benchmark_projection(
                state_dir=path.parent,
                source_path=path,
            )
            if projection is not None:
                result = _BenchmarkHistoryIndex(
                    device=stat.st_dev,
                    inode=stat.st_ino,
                    size=stat.st_size,
                    modified_ns=stat.st_mtime_ns,
                    origins=projection.origins,
                    marks=projection.marks,
                    marks_by_session=projection.marks_by_session,
                    load_error=None,
                )
                _BENCHMARK_HISTORY_INDEX_CACHE[path] = result
                return result

            persisted = _load_persistent_benchmark_history_index(path, stat=stat)
            if persisted is not None:
                _BENCHMARK_HISTORY_INDEX_CACHE[path] = persisted
                return persisted

            payload = _load_benchmark_history(path.parent)
            final_stat = path.stat()
            if (
                final_stat.st_dev,
                final_stat.st_ino,
                final_stat.st_size,
                final_stat.st_mtime_ns,
            ) != signature:
                continue
            result = _make_benchmark_history_index(payload, stat=stat)
            _BENCHMARK_HISTORY_INDEX_CACHE[path] = result
            _persist_benchmark_history_index(path, index=result)
            return result
    raise OSError("benchmark history changed repeatedly while indexing")


def _previous_benchmark_close(
    history: _BenchmarkHistoryIndex,
    *,
    benchmark_id: str,
    session_date: str,
    contract_code: str | None = None,
) -> Mapping[str, Any] | None:
    """Find the latest completed retained mark before a selected session."""

    wanted_contract = str(contract_code or "").strip().upper()
    for day in sorted(history.marks_by_session, reverse=True):
        if day >= session_date:
            continue
        rows = history.marks_by_session[day]
        for row in reversed(rows):
            if str(row.get("benchmark_id") or "") != benchmark_id:
                continue
            if (
                wanted_contract
                and str(row.get("contract_code") or "").upper() != wanted_contract
            ):
                continue
            price = _finite_float(row.get("last_mark_price"))
            if price is not None and price > 0.0:
                return row
    return None


def _rebase_live_benchmark(
    source: Mapping[str, Any],
    origin: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Re-anchor a live Buy-and-Hold mark to its retained prior-close origin.

    The live engine remains untouched while positions are open.  This display
    Schema 2 chain-links gross wealth at the live-process boundary. The legacy
    price-offset projection remains below only for schema-1 history files.
    """

    row = dict(source)
    if origin and int(origin.get("benchmark_accounting_contract_version") or 0) >= 2:
        for key in (
            "benchmark_accounting_contract_version",
            "holding_period",
            "daily_return_basis",
            "capital_basis",
            "maximum_leverage",
            "tracking_costs_excluded_from_return",
        ):
            if key in origin:
                row[key] = origin[key]
    if str(row.get("instrument_type") or "").startswith("stock") and str(
        row.get("valuation_source") or ""
    ).startswith("corporate_action_reference_unavailable"):
        row.update(
            {
                "total_equity_twd": None,
                "net_pnl_twd": None,
                "return_fraction": None,
                "return_pct": None,
                "valuation_stale": True,
                "benchmark_origin_error": "total_return_source_incomplete",
            }
        )
        return row
    if not origin or bool(row.get("benchmark_origin_rebased")):
        return row
    expected = origin.get("live_origin") or {}
    expected_at = str(expected.get("entry_at") or "")
    observed_at = str(row.get("origin_entry_at") or row.get("entry_at") or "")
    expected_price = _finite_float(expected.get("entry_price"))
    observed_price = _finite_float(
        row.get("origin_entry_price")
        if row.get("origin_entry_price") is not None
        else row.get("entry_price")
    )
    if (
        row.get("origin_entry_price") is None
        and str(row.get("instrument_type") or "") == "continuous_long_future"
        and int(row.get("benchmark_accounting_contract_version") or 0) >= 2
        and int(row.get("roll_count") or 0) > 0
        and observed_at == expected_at
        and expected_price is not None
    ):
        # Older rolled TX ledger rows retained the immutable origin timestamp
        # and capital, but wrote only the *new contract's* entry_price. Recover
        # origin identity from the audited 1x notional; never equate the new
        # contract price with the original buy-and-hold entry.
        origin_multiplier = _finite_float(origin.get("gross_pnl_multiplier"))
        observed_capital = _finite_float(row.get("initial_capital_twd"))
        if (
            origin_multiplier is not None
            and origin_multiplier > 0.0
            and observed_capital is not None
            and math.isclose(
                observed_capital,
                expected_price * origin_multiplier,
                rel_tol=0.0,
                abs_tol=1e-6,
            )
        ):
            observed_price = expected_price
            row["benchmark_origin_identity_source"] = "retained_origin_capital_after_roll"
    if observed_price is None and observed_at == expected_at:
        # Schema-3 benchmark marks retained entry_at but not entry_price.  The
        # audited live origin supplies that immutable value after identity is
        # established by the exact timestamp.
        observed_price = expected_price
    if (
        not expected_at
        or observed_at != expected_at
        or expected_price is None
        or observed_price is None
        or not math.isclose(observed_price, expected_price, rel_tol=0.0, abs_tol=1e-9)
    ):
        row.update(
            {
                "total_equity_twd": None,
                "net_pnl_twd": None,
                "return_fraction": None,
                "return_pct": None,
                "valuation_stale": True,
                "valuation_source": "benchmark_origin_mismatch_fail_closed",
                "benchmark_origin_error": "live_entry_no_longer_matches_audited_origin",
            }
        )
        return row

    canonical_entry = _finite_float(origin.get("entry_price"))
    canonical_capital = _finite_float(origin.get("initial_capital_twd"))
    canonical_wealth_at_live = _finite_float(
        origin.get("canonical_buy_hold_wealth_at_live_origin")
    )
    live_wealth = _finite_float(row.get("buy_hold_wealth_index"))
    if (
        canonical_entry is not None
        and canonical_capital is not None
        and canonical_capital > 0.0
        and canonical_wealth_at_live is not None
        and canonical_wealth_at_live > 0.0
        and live_wealth is not None
        and live_wealth > 0.0
    ):
        wealth = canonical_wealth_at_live * live_wealth
        performance_pnl = canonical_capital * (wealth - 1.0)
        row.update(
            {
                "entry_at": origin.get("entry_at"),
                "entry_price": canonical_entry,
                "initial_capital_twd": canonical_capital,
                "buy_hold_wealth_index": wealth,
                "performance_pnl_twd": performance_pnl,
                "gross_pnl_twd": performance_pnl,
                "net_pnl_twd": performance_pnl,
                "total_equity_twd": canonical_capital * wealth,
                "return_fraction": wealth - 1.0,
                "return_pct": (wealth - 1.0) * 100.0,
                "benchmark_origin_rebased": True,
                "benchmark_origin_session_date": origin.get("session_date"),
                "counterfactual_open_replay": False,
                "replay_basis": "cross_session_buy_and_hold_from_previous_close",
                "valuation_source": (
                    "retained_prior_close_buy_hold_history_plus_live_wealth"
                ),
            }
        )
        return row
    raw_net = _finite_float(row.get("net_pnl_twd"))
    gross_multiplier = _finite_float(origin.get("gross_pnl_multiplier"))
    if (
        canonical_entry is None
        or canonical_capital is None
        or canonical_capital <= 0.0
        or raw_net is None
        or gross_multiplier is None
        or gross_multiplier <= 0.0
    ):
        row.update(
            {
                "total_equity_twd": None,
                "net_pnl_twd": None,
                "return_fraction": None,
                "return_pct": None,
                "valuation_stale": True,
                "valuation_source": "benchmark_origin_incomplete_fail_closed",
            }
        )
        return row

    raw_initial_fee = _finite_float(expected.get("initial_fixed_fees_twd")) or 0.0
    canonical_initial_fee = _finite_float(origin.get("initial_fixed_fees_twd")) or 0.0
    raw_initial_tax = _finite_float(expected.get("initial_transaction_tax_twd")) or 0.0
    canonical_initial_tax = (
        _finite_float(origin.get("initial_transaction_tax_twd")) or 0.0
    )
    live_action_factor = _finite_float(row.get("corporate_action_factor"))
    prior_action_factor = _finite_float(
        origin.get("corporate_action_factor_to_live_entry")
    )
    mark_price = _finite_float(row.get("last_mark_price"))
    explicit_net_offset = _finite_float(origin.get("live_net_pnl_offset_twd"))
    is_continuous_future = (
        str(row.get("instrument_type") or "") == "continuous_long_future"
    )
    if is_continuous_future and explicit_net_offset is not None:
        net_pnl = raw_net + explicit_net_offset
        canonical_fee_basis = (
            _finite_float(origin.get("fixed_fees_twd_to_live_origin"))
            or canonical_initial_fee
        )
        canonical_tax_basis = (
            _finite_float(origin.get("transaction_tax_twd_to_live_origin"))
            or canonical_initial_tax
        )
    elif (
        str(row.get("instrument_type") or "").startswith("stock")
        and live_action_factor is not None
        and prior_action_factor is not None
        and mark_price is not None
    ):
        raw_gross = gross_multiplier * (
            live_action_factor * mark_price - expected_price
        )
        canonical_factor = prior_action_factor * live_action_factor
        canonical_gross = gross_multiplier * (
            canonical_factor * mark_price - canonical_entry
        )
        gross_offset = canonical_gross - raw_gross
        row["corporate_action_factor"] = canonical_factor
        net_pnl = (
            raw_net
            + gross_offset
            + raw_initial_fee
            - canonical_initial_fee
            + raw_initial_tax
            - canonical_initial_tax
        )
        canonical_fee_basis = canonical_initial_fee
        canonical_tax_basis = canonical_initial_tax
    else:
        gross_offset = (expected_price - canonical_entry) * gross_multiplier
        net_pnl = (
            raw_net
            + gross_offset
            + raw_initial_fee
            - canonical_initial_fee
            + raw_initial_tax
            - canonical_initial_tax
        )
        canonical_fee_basis = canonical_initial_fee
        canonical_tax_basis = canonical_initial_tax
    current_fixed_fees = _finite_float(row.get("fixed_fees_twd")) or 0.0
    current_transaction_tax = _finite_float(row.get("transaction_tax_twd")) or 0.0
    total_equity = canonical_capital + net_pnl
    return_fraction, return_pct = _capital_return(canonical_capital, total_equity)
    prior_close_origin = (
        int(origin.get("benchmark_accounting_contract_version") or 0) >= 2
    )
    row.update(
        {
            "entry_at": origin.get("entry_at"),
            "entry_price": canonical_entry,
            "initial_capital_twd": canonical_capital,
            "fixed_fees_twd": (
                current_fixed_fees - raw_initial_fee + canonical_fee_basis
            ),
            "transaction_tax_twd": (
                current_transaction_tax - raw_initial_tax + canonical_tax_basis
            ),
            "net_pnl_twd": net_pnl,
            "total_equity_twd": total_equity,
            "return_fraction": return_fraction,
            "return_pct": return_pct,
            "benchmark_origin_rebased": True,
            "benchmark_origin_session_date": origin.get("session_date"),
            "counterfactual_open_replay": not prior_close_origin,
            "replay_basis": (
                "cross_session_buy_and_hold_from_previous_close"
                if prior_close_origin
                else "actual_session_open_to_recorded_executable_marks"
            ),
            "valuation_source": (
                f"{row.get('valuation_source') or 'recorded_executable_mark'}"
                + (
                    "+rebased_to_previous_close_buy_hold_origin"
                    if prior_close_origin
                    else "+rebased_to_actual_session_open"
                )
            ),
        }
    )
    if origin.get("total_return_contract"):
        row["total_return_contract"] = origin.get("total_return_contract")
        row["corporate_action_coverage"] = True
        row["corporate_action_status"] = "official_reference_complete"
        row["corporate_action_coverage_end"] = origin.get(
            "corporate_action_coverage_end"
        )
        row["corporate_action_count"] = int(
            origin.get("corporate_action_count_to_live_entry") or 0
        ) + int(row.get("corporate_action_count") or 0)
        row.setdefault(
            "corporate_action_factor",
            _finite_float(origin.get("corporate_action_factor_to_live_entry")) or 1.0,
        )
    return row


def _ratio(numerator: object, denominator: object) -> float:
    top = _finite_float(numerator)
    bottom = _finite_float(denominator)
    if top is None or bottom is None or bottom <= 0.0:
        return 0.0
    return min(max(top / bottom, 0.0), 1.0)


def _seconds_between(start: object, end: object) -> float | None:
    if not start or not end:
        return None
    try:
        return max(0.0, (_timestamp(end) - _timestamp(start)).total_seconds())
    except (TypeError, ValueError):
        return None


def _is_taipei_session_date(value: object, session_date: str) -> bool:
    if not value or not session_date:
        return False
    try:
        return _timestamp(value).astimezone(TAIPEI).date().isoformat() == session_date
    except (TypeError, ValueError):
        return False


def _attach_execution_records(
    *,
    modes: list[dict[str, Any]],
    events: list[dict[str, Any]],
    observed: datetime,
    session_date: str | None = None,
) -> dict[str, Any]:
    """Attach today's append-only execution fact to every dashboard mode."""

    local = observed.astimezone(TAIPEI)
    selected_date = session_date or local.date().isoformat()
    latest_by_market: dict[str, dict[str, Any]] = {}
    latest_registered_by_market: dict[str, dict[str, Any]] = {}
    tracked = {"signal_registered", "signal_blocked", "flat_session_rearmed"}
    for event in events:
        market = str(event.get("market") or "")
        if (
            market
            and str(event.get("event") or "") in tracked
            and _is_taipei_session_date(event.get("recorded_at"), selected_date)
        ):
            latest_by_market[market] = event
            if str(event.get("event") or "") == "signal_registered":
                latest_registered_by_market[market] = event

    terminal_statuses = {"completed"}
    attempted_statuses = {"completed", "blocked"}
    status_counts: dict[str, int] = {}
    outcome_counts: dict[str, int] = {}
    for mode in modes:
        market = str(mode.get("market") or "")
        current_live_mode = bool(
            selected_date == local.date().isoformat()
            and str(mode.get("session_date") or "") == selected_date
        )
        event = latest_by_market.get(market)
        if (
            str((event or {}).get("event") or "") == "signal_blocked"
            and str((event or {}).get("reason") or "")
            == "daily_signal_already_consumed"
            and market in latest_registered_by_market
        ):
            event = latest_registered_by_market[market]
        event_name = str((event or {}).get("event") or "")
        live_registered_mode = bool(
            current_live_mode
            and event_name == "signal_registered"
            and str(mode.get("signal_id") or "")
            == str((event or {}).get("signal_id") or "")
            and _is_taipei_session_date(
                mode.get("entry_completed_at"), selected_date
            )
        )
        reason = (event or {}).get("reason")
        recorded_at = (event or {}).get("recorded_at")
        if event_name == "signal_registered":
            status = "completed"
        elif event_name == "signal_blocked":
            status = "blocked"
        elif event_name == "flat_session_rearmed":
            status = "starting"
        elif _is_taipei_session_date(mode.get("signal_at"), selected_date):
            status = "starting"
            recorded_at = mode.get("signal_at")
        elif selected_date != local.date().isoformat():
            status = "missed"
            reason = "historical_session_has_no_execution_record"
        elif local.weekday() >= 5:
            status = "waiting_trading_day"
        elif local.timetz().replace(tzinfo=None) < datetime_time(9, 0):
            status = "waiting_09_00"
        elif local.timetz().replace(tzinfo=None) < datetime_time(13, 20):
            status = "starting"
            reason = "missed_schedule_immediate_catch_up"
        else:
            status = "missed"
            reason = "entry_window_closed_without_execution_record"
        mode["today_execution_status"] = status
        mode["today_execution_event"] = event_name or None
        mode["today_execution_recorded_at"] = recorded_at
        mode["today_execution_reason"] = reason
        mode["today_execution_terminal"] = status in terminal_statuses
        event_counts = (event or {}).get("counts")
        event_counts = dict(event_counts) if isinstance(event_counts, Mapping) else {}
        fill_count = int(
            mode.get("entry_fill_count")
            if live_registered_mode and mode.get("entry_fill_count") is not None
            else (event or {}).get("entry_fill_count")
            or mode.get("entry_fill_count")
            or sum(
                int(event_counts.get(key) or 0)
                for key in (
                    "ready",
                    "partial_depth",
                    "forced_synthetic_fill",
                )
            )
        )
        event_requested = (
            None
            if live_registered_mode
            else (event or {}).get("entry_requested_shares")
        )
        requested = int(
            mode.get("entry_requested_shares") or 0
            if event_requested is None
            else event_requested
        )
        event_unfilled = (
            None if live_registered_mode else (event or {}).get("entry_unfilled_shares")
        )
        unfilled = int(
            mode.get("entry_unfilled_shares") or 0
            if event_unfilled is None
            else event_unfilled
        )
        outcome_source = (
            mode.get("entry_fill_outcome")
            if live_registered_mode
            else (event or {}).get("entry_fill_outcome")
        )
        outcome = str(outcome_source or "")
        if outcome == "no_fill" and requested == 0 and fill_count == 0:
            outcome = "no_order"
        if not outcome:
            if event_name == "signal_registered":
                outcome = (
                    "filled"
                    if fill_count and (not requested or not unfilled)
                    else "partial"
                    if fill_count
                    else "no_order"
                    if requested == 0
                    else "no_fill"
                )
            elif event_name == "signal_blocked":
                outcome = "blocked"
            else:
                outcome = "pending"
        mode["today_execution_outcome"] = outcome
        mode["today_entry_fill_count"] = fill_count
        if event is not None:
            for key in (
                "entry_requested_shares",
                "entry_filled_shares",
                "entry_unfilled_shares",
                "entry_fill_policy",
                "entry_price_offset_ticks",
                "entry_fill_is_synthetic",
                "reason_counts",
            ):
                if live_registered_mode and key != "reason_counts":
                    # The immutable registration event is the initial opening
                    # snapshot. Retry fills and terminal rejections evolve in
                    # state; replacing them here made the web page show zero
                    # fills even after durable orders/fills had committed.
                    continue
                if event.get(key) is not None:
                    target = "signal_reason_counts" if key == "reason_counts" else key
                    mode[target] = event.get(key)
        status_counts[status] = status_counts.get(status, 0) + 1
        outcome_counts[outcome] = outcome_counts.get(outcome, 0) + 1

    executed_count = sum(bool(mode.get("today_execution_terminal")) for mode in modes)
    attempted_count = sum(
        str(mode.get("today_execution_status") or "") in attempted_statuses
        for mode in modes
    )
    return {
        "session_date": selected_date,
        "policy": "missed_schedule_immediate_catch_up_before_13_20",
        "check_interval_seconds": 1,
        "executed_count": executed_count,
        "attempted_count": attempted_count,
        "blocked_count": status_counts.get("blocked", 0),
        "filled_mode_count": outcome_counts.get("filled", 0),
        "partial_mode_count": outcome_counts.get("partial", 0),
        "zero_fill_mode_count": outcome_counts.get("no_fill", 0),
        "no_order_mode_count": outcome_counts.get("no_order", 0),
        "failed_mode_count": outcome_counts.get("blocked", 0),
        "mode_count": len(modes),
        "completion_ratio": _ratio(executed_count, len(modes)),
        "all_executed": bool(modes) and executed_count == len(modes),
        "all_modes_filled": bool(modes)
        and outcome_counts.get("filled", 0) == len(modes),
        "status_counts": status_counts,
        "outcome_counts": outcome_counts,
    }


def _provisional_opening_cost_issues(root: Path) -> list[dict[str, Any]]:
    """Expose assumptions as warnings, never publish private source/cost rows."""
    try:
        recovery = (_object(root / "rebuild_receipt.json").get("retained_curve_recovery") or {})
    except FileNotFoundError:
        return []
    except (OSError, ValueError, json.JSONDecodeError):
        return [{"severity": "warning", "scope": "historical_valuation", "market": None,
            "code": "historical_valuation_evidence_unavailable", "title": "歷史估值說明暫不可讀",
            "detail": "歷史回放收據暫不可讀；不能據此宣稱來源完整。", "count": 1}]
    if not isinstance(recovery, Mapping):
        return [{"severity": "warning", "scope": "historical_valuation", "market": None,
            "code": "historical_valuation_evidence_unavailable", "title": "歷史估值說明格式異常",
            "detail": "歷史回放收據格式異常；不能據此宣稱來源完整。", "count": 1}]
    targets = recovery.get("provisional_opening_cost_valuation_targets") or []
    groups: dict[tuple[str, str], set[str]] = {}
    for item in targets:
        if (isinstance(item, list) and len(item) == 3
                and all(isinstance(value, str) for value in item)):
            market, day, symbol = item
            groups.setdefault((market, day), set()).add(symbol)
    issues = [{"severity": "warning", "scope": "historical_valuation", "market": market,
        "code": "provisional_opening_cost_valuation", "title": f"{day} 09:01 暫定成本估值",
        "detail": (f"{', '.join(sorted(symbols))} 缺少當時行情，該分鐘僅按原帳本進場成本暫定估值；"
                   "保留原成交與實際記錄時間，不是可成交報價，來源補齊後結果可能改變。"),
        "count": len(symbols), "observed_at": f"{day}T09:01:00+08:00"}
        for (market, day), symbols in sorted(groups.items())]
    first_bar_groups: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for item in recovery.get("provisional_opening_first_bar_references") or []:
        if (isinstance(item, Mapping) and all(isinstance(item.get(k), str)
                for k in ("market", "session_date", "symbol", "source_minute"))):
            first_bar_groups.setdefault((item["market"], item["session_date"]), set()).add(
                (item["symbol"], item["source_minute"]))
    for (market, day), references in sorted(first_bar_groups.items()):
        clocks = ", ".join(f"{symbol} {minute[11:16]}" for symbol, minute in sorted(references))
        issues.append({"severity": "warning", "scope": "historical_valuation", "market": market,
            "code": "provisional_opening_first_bar_valuation", "title": f"{day} 09:01 首個成交棒暫定估值",
            "detail": (f"{clocks}：缺少 09:01 成交棒，採當日已驗證來源的第一個成交棒估值；"
                       "含較晚的事後觀測，不是 09:01 當時行情、可成交報價或補造成交。"
                       "原成交及實際記錄時間不變，來源補齊後結果可能改變。"),
            "count": len(references), "observed_at": min(m for _, m in references)})
    return issues


def _operational_issues(
    *,
    modes: list[dict[str, Any]],
    preopen: Mapping[str, Any],
    observed: datetime,
) -> list[dict[str, Any]]:
    """Build a public-safe, deduplicated list of actionable dashboard issues."""

    issues: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    observed_taipei = (
        observed.astimezone(TAIPEI)
        if observed.tzinfo is not None
        else observed.replace(tzinfo=TAIPEI)
    )

    def add(
        *,
        severity: str,
        scope: str,
        code: str,
        title: str,
        detail: str,
        market: str | None = None,
        count: int = 1,
        observed_at: object = None,
    ) -> None:
        key = (scope, market or "", code)
        if key in seen:
            return
        seen.add(key)
        issues.append(
            {
                "severity": severity,
                "scope": scope,
                "market": market,
                "code": code,
                "title": title,
                "detail": detail,
                "count": max(1, int(count)),
                "observed_at": observed_at or observed.isoformat(timespec="seconds"),
            }
        )

    for row in preopen.get("markets") or ():
        if not isinstance(row, Mapping) or row.get("status") != "failed":
            continue
        add(
            severity="error",
            scope="preopen_model",
            market=str(row.get("market") or "") or None,
            code=str(row.get("public_error_code") or "preopen_data_update_failed"),
            title="盤前模型資料準備失敗",
            detail=str(
                row.get("public_error_message")
                or "盤前資料或模型準備未完成；此模式不可視為 READY。"
            ),
            observed_at=row.get("completed_at") or preopen.get("updated_at"),
        )
    simulation = preopen.get("simulation")
    simulation = dict(simulation) if isinstance(simulation, Mapping) else {}
    for component, row in (simulation.get("components") or {}).items():
        if not isinstance(row, Mapping) or row.get("status") != "failed":
            continue
        labels = {
            "eligibility": "當日當沖資格驗證失敗",
            "shioaji_quote": "行情連線驗證失敗",
        }
        add(
            severity="error",
            scope="preopen_executor",
            code=f"preopen_{component}_failed",
            title=labels.get(str(component), "模擬執行器盤前驗證失敗"),
            detail=str(
                row.get("public_error_message")
                or "模擬執行器盤前守門未通過；不得將流程狀態當成成交。"
            ),
            observed_at=row.get("checked_at") or simulation.get("updated_at"),
        )

    reason_messages = {
        "official_session_no_trade_print": (
            "warning",
            "官方確認本日無成交價",
            "交易所日資料已有該證券列，但 OHLC 全空；本日沒有可用開盤成交價，已保持空倉。",
        ),
        "official_open_price_unavailable": (
            "error",
            "官方開盤價不可用",
            "歷史回補缺少有效官方開盤價，09:01 反事實計價已停止；不使用 Bid/Ask、最後價或 +1 Tick 替代。",
        ),
        "observed_09_01_minute_vwap_unavailable": (
            "error",
            "09:01 首分鐘成交價不可用",
            "舊版漏跑回補缺少右標記 09:01 首分鐘價格，該股票保持空倉；不以 09:00 開盤價、Bid/Ask、最後價或 +1 Tick 替代。",
        ),
        "observed_09_01_minute_price_unavailable": (
            "error",
            "09:01 首分鐘成交價不可用",
            "漏跑回補連來源 K 棒都沒有有效的右標記 09:01 價格，該股票保持空倉；只有缺 tick 時會改用同一根 K 棒價格。",
        ),
        "synthetic_open_tick_price_unavailable": (
            "error",
            "開盤價 Tick 價格不可用",
            "無法從開盤價與合法 Tick 計算成交價，未建立持倉。",
        ),
        "exact_session_eligibility_missing": (
            "error",
            "當日當沖資格缺漏",
            "缺少該交易日官方資格資料，已 fail-closed。",
        ),
        "price_limit_unavailable": (
            "error",
            "價格界線未提供或不適用",
            "未取得可驗證的當日價格界線，或該商品不適用漲跌幅限制；無法建立本策略的 TP／SL，未建立或增加該筆新持倉；既有持倉不因此被移除。",
        ),
        "entry_bracket_unavailable": (
            "error", "TP／SL 缺漏，已拒絕進場",
            "無法確認原始止盈／止損區間，不建立或增加部位；既有出場機制不受影響。",
        ),
        "entry_bracket_invalid": (
            "error", "TP／SL 區間無效，已拒絕進場",
            "止盈／止損沒有形成正確方向的有效區間，不建立或增加部位。",
        ),
        "entry_price_at_or_beyond_take_profit": (
            "info", "市價已觸及 TP，不進場",
            "進場價必須嚴格位於原始 TP／SL 之間；碰到或超出 TP 即跳過，不移動界線配合成交。",
        ),
        "entry_price_at_or_beyond_stop_loss": (
            "info", "市價已觸及 SL，不進場",
            "進場價必須嚴格位於原始 TP／SL 之間；碰到或超出 SL 即跳過，不移動界線配合成交。",
        ),
        "no_executable_best_quote": (
            "error",
            "最佳一檔報價不可用",
            "沒有可稽核的最佳買賣價，未建立持倉。",
        ),
        "quote_not_after_signal": (
            "error",
            "報價未晚於訊號",
            "報價不符合因果時間邊界，未建立持倉。",
        ),
        "quote_after_local_observation": (
            "error",
            "報價時間超前本機觀測",
            "報價時間戳不符合本機觀測邊界，未建立持倉。",
        ),
        "marketable_depth_unavailable": (
            "error",
            "可成交深度不可用",
            "沒有足夠的可驗證深度，未宣稱成交。",
        ),
    }
    for mode in modes:
        market = str(mode.get("market") or "") or None
        label = str(mode.get("label") or market or "模式")
        if mode.get("simulation_replay") is True and mode.get("provisional_minute_source_coverage") is True:
            add(
                severity="warning", scope="replay", market=market,
                code="provisional_minute_source_coverage",
                title=f"{label} 暫定回放，分鐘來源可能不完整",
                detail=("只依已觀測成交價格模擬；缺少分鐘不推定有成交。"
                        "缺口期間估值沿用先前觀測，取得獨立資料後結果可能改變；"
                        "這不是券商成交。"),
                observed_at=mode.get("source_signal_at"),
            )
        elif mode.get("cumulative_provisional_minute_source_coverage") is True:
            add(
                severity="warning", scope="replay", market=market,
                code="cumulative_provisional_minute_source_coverage",
                title=f"{label} 累積績效包含暫定歷史",
                detail=("先前回放的分鐘來源可能不完整；其假設仍影響累積權益，"
                        "即使今日不再是回放，結果也可能改變；這不是券商成交。"),
                observed_at=mode.get("provisional_history_from"),
            )
        nontrade_count = int(mode.get("nontrade_settlement_count") or 0)
        if nontrade_count:
            add(severity="warning", scope="replay", market=market,
                code="nontrade_book_settlement", title=f"{label} 非成交假設帳面結算",
                detail=(f"{nontrade_count} 筆部位以最後觀測成交價估算帳面結算及假設成本；"
                        "這不是模擬成交、券商成交或交易所成交，績效可能改變。"),
                count=nontrade_count, observed_at=mode.get("closing_auction_settled_at"))
        settlement = mode.get("manual_close_settlement")
        if isinstance(settlement, Mapping):
            last_prices = settlement.get("last_traded_prices") or []
            price_detail = "；".join(
                f"{p.get('symbol')}：{float(p.get('price') or 0):.2f} 元（價格日期 {p.get('price_date')}）"
                for p in last_prices
                if isinstance(p, Mapping)
            )
            basis = "收盤價／最後成交價" if last_prices else "官方收盤價"
            add(
                severity="warning",
                scope="mode",
                market=market,
                code="manual_official_close_settlement",
                title=f"{label} {'收盤價／最後成交價' if last_prices else '收盤價'}補登清算",
                detail=f"依使用者要求按{basis}清算 {int(settlement.get('settled_count') or 0)} 筆；這是模擬帳本補登，不是當時的券商或交易所成交。剩餘 {int(settlement.get('remaining_count') or 0)} 筆。"
                + (
                    f"最後成交價：{price_detail}；不是本日收盤成交。"
                    if last_prices
                    else ""
                ),
                observed_at=settlement.get("recorded_at"),
            )
        if mode.get("checkpoint_ready") is False:
            add(
                severity="error",
                scope="mode",
                market=market,
                code="checkpoint_not_ready",
                title=f"{label} 模型權重未就緒",
                detail="checkpoint 未通過載入與契約驗證，模式不可執行。",
                observed_at=mode.get("signal_at"),
            )
        engine_status = str(mode.get("engine_status") or "")
        if engine_status.startswith(("critical", "blocked")):
            execution_details = {
                "critical_ledger_state_divergence": (
                    "模擬帳本提交與執行狀態不一致，該模式已暫停新訊號及行情處理；"
                    "若仍有未平模擬持倉，停損及收盤沖銷不會自動處理。"
                    "須先核對原始事件、委託、成交及持倉，不能直接解除隔離或視為券商成交。"
                ),
                "critical_day_trade_exit_unresolved": "當沖部位未能在當日沖銷；缺資料、容量不足或程式異常不得當成一般隔夜持倉。",
                "critical_adverse_limit_exception": "不利漲跌停且退出方向無對手量，保留例外證據；下一交易時段優先沖銷，並非券商已核准融資融券。",
                "critical_prior_inventory_liquidation": "前日殘餘部位優先沖銷，清理前不建立新的當沖曝險，不依新訊號留用舊庫存。",
                "critical_legacy_carry_requires_review": "本日帳本按舊規則留下殘餘；新規則已設定，未倒改本日訊號或成交。",
            }
            add(
                severity="error",
                scope="mode",
                market=market,
                code=engine_status,
                title=f"{label} 執行器已阻擋",
                detail=execution_details.get(
                    engine_status,
                    "執行器偵測到安全性或資料契約錯誤，未繼續建立新部位。",
                ),
                observed_at=mode.get("signal_at"),
            )
        open_position_count = int(mode.get("open_position_count") or 0)
        if mode.get("counterfactual_open_replay"):
            try:
                source_at = _timestamp(mode.get("source_signal_at"))
                replay_at = _timestamp(mode.get("signal_at"))
            except (TypeError, ValueError, OverflowError):
                source_at = replay_at = None
            if source_at is not None and replay_at is not None and source_at > replay_at:
                add(
                    severity="error", scope="replay", market=market,
                    code="replay_signal_after_simulated_time",
                    title=f"{label} 回放訊號晚於模擬時間",
                    detail=(
                        f"訊號資料時間為 {source_at.astimezone(TAIPEI).isoformat(timespec='seconds')}，"
                        f"帳本模擬時間為 {replay_at.astimezone(TAIPEI).isoformat(timespec='seconds')}；"
                        "不能視為當時已取得的訊號或即時成交，需重新核對來源並驗收回放。"
                    ),
                    observed_at=mode.get("source_signal_at"),
                )
        try:
            mode_session_date = datetime_date.fromisoformat(
                str(mode.get("session_date") or observed_taipei.date().isoformat())
            )
        except ValueError:
            mode_session_date = observed_taipei.date()
        position_is_residual = (
            mode_session_date < observed_taipei.date()
            or (
                mode_session_date == observed_taipei.date()
                and observed_taipei.timetz().replace(tzinfo=None)
                >= datetime_time(13, 30)
            )
        )
        if (
            market
            and market.startswith("tw_day_trade")
            and open_position_count
            and position_is_residual
        ):
            stale_position_count = int(mode.get("stale_position_count") or 0)
            force_exit_failures = int(mode.get("force_exit_failures") or 0)
            account = mode.get("account_performance") or {}
            research_carry = (
                (mode.get("margin_carry_contract") or account.get("margin_carry_contract"))
                == MARGIN_CARRY_CONTRACT
                and not mode.get("intraday_contract")
            )
            add(
                severity="warning" if research_carry else "error",
                scope="mode",
                market=market,
                code="research_margin_carry" if research_carry else "intraday_residual_open",
                title=f"{label} 研究假設下保留融資融券部位" if research_carry else f"{label} 仍有當日殘餘部位",
                detail=(
                    f"依此帳戶記錄的融資融券研究假設保留 {open_position_count} 筆部位，"
                    f"其中 {stale_position_count} 筆估值沿用先前價格；後續按模型目標差額調整。"
                    "這是紙上帳戶假設，未驗證券商授信或成交。"
                    if research_carry else
                    f"仍有 {open_position_count} 筆模擬持倉未於當日清倉；"
                    f"其中 {stale_position_count} 筆估值已過期，"
                    f"強制退出失敗 {force_exit_failures} 次。"
                    f"執行器狀態：{engine_status or 'unknown'}。"
                    "這是必須優先沖銷的異常殘餘，不是正常隔夜持倉或券商成交保證。"
                ),
                count=open_position_count,
                observed_at=(
                    mode.get("residual_conversion_completed_at")
                    or mode.get("closing_auction_settled_at")
                    or mode.get("last_mark_at")
                ),
            )
        outcome = str(mode.get("today_execution_outcome") or "")
        if outcome in {"no_fill", "partial", "blocked"}:
            remaining = int(mode.get("entry_unfilled_shares") or 0)
            remaining_text = f"，尚有 {remaining:,} 股未成交" if remaining else ""
            existing_text = (
                f"；另有 {open_position_count} 筆先前建立的未平模擬持倉"
                if open_position_count else "；目前沒有未平模擬持倉"
            )
            add(
                severity="error" if outcome in {"no_fill", "blocked"} else "warning",
                scope="entry_fill",
                market=market,
                code=f"entry_{outcome}",
                title=f"{label} 本次訊號未完整成交",
                detail=(
                    f"本次訊號尚無新增成交{remaining_text}{existing_text}。"
                    if outcome == "no_fill"
                    else f"本次訊號僅有部分目標股數成交{remaining_text}{existing_text}。"
                    if outcome == "partial"
                    else f"本次訊號遭安全守門阻擋{existing_text}。"
                ),
                observed_at=mode.get("today_execution_recorded_at"),
            )
        reasons = mode.get("signal_reason_counts")
        reasons = dict(reasons) if isinstance(reasons, Mapping) else {}
        for reason, count in (mode.get("entry_price_guard_rejection_counts") or {}).items():
            reasons[reason] = max(int(reasons.get(reason) or 0), int(count or 0))
        # ``below_one_board_lot`` is an expected capital/lot conversion result,
        # not a service incident.  Its complete model row remains visible in
        # the signal table and execution audit instead of occupying the global
        # operational-warning surface.
        for reason, count in reasons.items():
            presentation = reason_messages.get(str(reason))
            if presentation is None or not int(count or 0):
                continue
            severity, title, detail = presentation
            add(
                severity=severity,
                scope="entry_reason",
                market=market,
                code=str(reason),
                title=f"{label}：{title}",
                detail=detail,
                count=int(count or 0),
                observed_at=mode.get("today_execution_recorded_at"),
            )
    severity_order = {"error": 0, "warning": 1, "info": 2}
    issues.sort(
        key=lambda row: (
            severity_order.get(str(row.get("severity")), 9),
            str(row.get("market") or ""),
            str(row.get("code") or ""),
        )
    )
    return issues


@lru_cache(maxsize=2048)
def _session_directory_has_json(path_text: str, generation: tuple[int, ...]) -> bool:
    """Cache membership, not file contents or financial completeness."""
    path = Path(path_text)
    result = next(path.glob("*.json"), None) is not None
    if metadata_signature(path.stat()) != generation:
        raise DashboardSnapshotChanged("session directory changed during date discovery")
    return result


def _archived_session_dates(directory: Path) -> tuple[str, ...]:
    """Re-list only changed day directories; keep the complete date selector.

    Child generations are checked every time: a file added/removed inside an
    existing day need not alter its parent's mtime. No source JSON is decoded.
    """
    try:
        before = metadata_signature(directory.stat())
    except FileNotFoundError:
        record_captured_paper_dependency(("position_catalog", str(directory)), (),
            lambda: _archived_session_dates(directory))
        return ()
    dates = []
    for child in directory.iterdir():
        try:
            info = child.stat()
        except FileNotFoundError:
            raise DashboardSnapshotChanged("session directory disappeared during date discovery")
        if stat_module.S_ISDIR(info.st_mode) and _session_directory_has_json(
                str(child), metadata_signature(info)):
            dates.append(child.name)
    if metadata_signature(directory.stat()) != before:
        raise DashboardSnapshotChanged("archive membership changed during date discovery")
    result = tuple(sorted(set(dates)))
    record_captured_paper_dependency(("position_catalog", str(directory)), result,
        lambda: _archived_session_dates(directory))
    return result


def _available_session_dates(
    *,
    root: Path,
    state: Mapping[str, Any],
    observed: datetime,
    include_ledger_dates: bool = True,
    include_benchmark_history_dates: bool = True,
    include_preopen_session: bool = False,
    session_rollover_time: datetime_time = TW_DAY_TRADE_DASHBOARD_ROLLOVER,
    ledger_filenames: tuple[str, ...] | None = None,
) -> list[str]:
    root = Path(root)
    display_session = (
        dashboard_session_clock(
            observed,
            rollover_local_time=session_rollover_time,
        ).get("display_session_date")
        if include_preopen_session
        else None
    )
    mode_dates = tuple(
        sorted(
            {
                str(raw_mode["session_date"])[:10]
                for raw_mode in (state.get("modes") or {}).values()
                if isinstance(raw_mode, Mapping) and raw_mode.get("session_date")
            }
        )
    )
    tracked_ledgers = (
        (
            ledger_filenames
            if ledger_filenames is not None
            else (
                "marks.jsonl",
                "signals.jsonl",
                "orders.jsonl",
                "fills.jsonl",
                "benchmark_marks.jsonl",
                "events.jsonl",
            )
        )
        if include_ledger_dates
        else ()
    )
    tracked_filenames = (
        *tracked_ledgers,
        *((BENCHMARK_HISTORY_FILENAME,) if include_benchmark_history_dates else ()),
    )

    def signature(path: Path) -> tuple[int, int, int, int] | None:
        try:
            stat = path.stat()
        except FileNotFoundError:
            return None
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns

    position_history_dates = _archived_session_dates(root / "position_history")
    overnight_position_history_dates = _archived_session_dates(root / OVERNIGHT_POSITION_HISTORY_DIRNAME)
    overnight_history_path = root / OVERNIGHT_HISTORY_FILENAME
    cache_signature: tuple[Any, ...] = (
        mode_dates,
        tuple((filename, signature(root / filename)) for filename in tracked_filenames),
        signature(root / "rebuild_receipt.json"),
        position_history_dates,
        overnight_position_history_dates,
        signature(overnight_history_path),
        observed.astimezone(TAIPEI).date().isoformat(),
        display_session,
    )
    resolved_root = root.resolve()
    with _AVAILABLE_SESSION_DATES_CACHE_LOCK:
        cached = _AVAILABLE_SESSION_DATES_CACHE.get(resolved_root)
        if cached is not None and cached[0] == cache_signature:
            return list(cached[1])

    dates: set[str] = set()
    for raw_mode in (state.get("modes") or {}).values():
        if isinstance(raw_mode, Mapping) and raw_mode.get("session_date"):
            dates.add(str(raw_mode["session_date"])[:10])
    # The accepted replay calendar includes cash-only sessions as well as
    # traded days. Status/date discovery must not hash a many-GiB signal prefix
    # on every append; actual detail readers keep their strict journal fences.
    if (root / "rebuild_receipt.json").is_file():
        replay = _object(root / "rebuild_receipt.json")
        if replay.get("simulation_only") is True and replay.get("production_order_possible") is False:
            for session in replay.get("sessions") or ():
                raw_date = session.get("session_date") if isinstance(session, Mapping) else None
                try:
                    parsed = datetime_date.fromisoformat(str(raw_date))
                except (TypeError, ValueError):
                    continue
                dates.add(parsed.isoformat())
    if include_ledger_dates:
        for filename in tracked_ledgers:
            # Core execution ledgers carry an explicit session_date and their
            # detail readers use that exact contract. Reuse the same compact
            # index instead of building a duplicate fallback index over every
            # row. events.jsonl is the sole retained legacy stream whose date
            # is derived from recorded_at in Taipei time.
            index = _ledger_session_index(
                root / filename,
                recorded_at_fallback=filename == "events.jsonl",
            )
            if index is not None:
                dates.update(index.spans)
    if include_benchmark_history_dates:
        benchmark_history = _benchmark_history_index(root)
        dates.update(benchmark_history.marks_by_session)
    for raw_date in position_history_dates:
        try:
            datetime_date.fromisoformat(raw_date)
        except ValueError:
            continue
        dates.add(raw_date)
    for raw_date in overnight_position_history_dates:
        try:
            datetime_date.fromisoformat(raw_date)
        except ValueError:
            continue
        dates.add(raw_date)
    if overnight_history_path.is_file():
        overnight_history = _object(overnight_history_path)
        if (
            overnight_history.get("product") == "tw_overnight"
            and overnight_history.get("simulation_only") is True
            and overnight_history.get("production_order_possible") is False
        ):
            for row in overnight_history.get("marks") or ():
                if not isinstance(row, Mapping):
                    continue
                raw_date = str(row.get("session_date") or "")[:10]
                try:
                    datetime_date.fromisoformat(raw_date)
                except ValueError:
                    continue
                dates.add(raw_date)
    if display_session:
        dates.add(display_session)
    elif not dates:
        # Empty ledgers still need a dated waiting view. Require the same
        # verified calendar rather than accepting a bare weekday guess.
        verified_session = dashboard_session_clock(
            observed,
            rollover_local_time=session_rollover_time,
        ).get("display_session_date")
        if verified_session:
            dates.add(verified_session)
    result = sorted(dates, reverse=True)
    with _AVAILABLE_SESSION_DATES_CACHE_LOCK:
        if len(_AVAILABLE_SESSION_DATES_CACHE) >= _TAIL_CACHE_MAX_ENTRIES:
            _AVAILABLE_SESSION_DATES_CACHE.pop(
                next(iter(_AVAILABLE_SESSION_DATES_CACHE))
            )
        _AVAILABLE_SESSION_DATES_CACHE[resolved_root] = (cache_signature, result)
    return list(result)


class DashboardSessionUnavailable(ValueError):
    """Valid date selection with no retained session, not a service failure."""


def _qualified_chart_date(root: Path, day: str, *, today: datetime_date) -> bool:
    """Date-picker admission only. A chart never certifies a signal, position or fill."""
    try:
        parsed = datetime_date.fromisoformat(day)
    except (TypeError, ValueError):
        return False
    if parsed.isoformat() != day or parsed >= today:
        return False
    projected = load_benchmark_projection(state_dir=root, source_path=root / BENCHMARK_HISTORY_FILENAME,
                                          selected_sessions=(day,))
    if projected is not None and projected.marks_by_session.get(day):
        return True
    return bool(carried_valuation_view.accepted(root,start=day,end=day).get(day))


def _select_session_date(requested: str | None, available: list[str]) -> str:
    text = str(requested or "").strip()
    if text:
        try:
            datetime_date.fromisoformat(text)
        except ValueError as exc:
            raise ValueError(f"invalid dashboard session date: {text}") from exc
        if text not in available:
            raise DashboardSessionUnavailable(f"dashboard session date is unavailable: {text}")
        return text
    if not available:
        raise DashboardSessionUnavailable("dashboard has no available session dates")
    return available[0]


def _select_session_range(
    *,
    start_date: str | None,
    end_date: str | None,
    session_date: str | None,
    available: list[str],
) -> tuple[str, str, list[str]]:
    """Resolve calendar boundaries over the actual retained trading sessions."""

    if not available:
        raise DashboardSessionUnavailable("dashboard has no available session dates")
    if session_date and not start_date and not end_date:
        selected_end = _select_session_date(session_date, available)
        selected_start = selected_end
    else:
        selected_end = str(end_date or session_date or start_date or available[0])
        selected_start = str(start_date or session_date or selected_end)
        try:
            datetime_date.fromisoformat(selected_start)
            datetime_date.fromisoformat(selected_end)
        except ValueError as exc:
            raise ValueError("invalid detail date range") from exc
    if selected_start > selected_end:
        raise ValueError("detail start_date must not be after end_date")
    selected_dates = sorted(
        value for value in available if selected_start <= value <= selected_end
    )
    return selected_start, selected_end, selected_dates


def _all_json_objects(path: Path):
    if not path.is_file():
        return
    with open_paper_journal(path, "r", encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            payload = private_json.loads(line)
            if isinstance(payload, dict):
                yield payload


def _native_ledger_frame(
    path: Path, *, projected_schema: Mapping[str, str] | None = None,
) -> tuple[Any, Any] | None:
    """Read a complete bounded ledger into a native columnar frame when safe."""

    source = Path(path)
    try:
        size = source.stat().st_size
    except FileNotFoundError:
        return None
    if not _COLUMNAR_LEDGER_MIN_BYTES <= size <= _COLUMNAR_LEDGER_MAX_BYTES:
        return None
    try:
        import polars as pl

        try:
            # A valid optional field first appearing after row 1000 does not
            # raise a parser error: bounded inference silently drops it. Chart
            # readers therefore use their explicit financial/provenance schema.
            schema = _projected_ledger_schema(pl, projected_schema)
            frame = pl.read_ndjson(
                source,
                schema=schema,
                infer_schema_length=None if schema is not None else 1_000,
                rechunk=False,
            )
        except Exception:
            # A short-lived field may be null throughout the bounded inference
            # prefix and become typed later in the ledger.  One native
            # full-schema retry is still much cheaper than hundreds of
            # thousands of Python ``json.loads`` calls.
            frame = pl.read_ndjson(
                source,
                schema=_projected_ledger_schema(pl, projected_schema),
                infer_schema_length=None,
                rechunk=False,
            )
    except Exception:
        return None
    return pl, frame


def _all_ledger_objects(path: Path):
    """Stream a complete production ledger through the native JSON reader.

    The all-history view is the one legitimate caller that needs every row.
    Decoding hundreds of MiB one Python ``json.loads`` call at a time leaves
    the GIL on the critical path.  Reuse the same bounded columnar regime as
    date-selected reads, but iterate the native frame instead of materializing
    a second ``list[dict]`` copy.  Small fixtures and schema variants retain the
    strict line decoder, so this changes neither source authority nor failure
    semantics.
    """

    source = Path(path)
    native = _native_ledger_frame(source)
    if native is not None:
        _, frame = native
        yield from frame.iter_rows(named=True)
        return
    # Optional native acceleration must not make a legacy mixed-schema ledger
    # less readable than the canonical stdlib decoder.
    yield from _all_json_objects(source)


def _downsample_chart_series(
    rows: list[dict[str, Any]], *, maximum_points: int
) -> list[dict[str, Any]]:
    """Preserve endpoints and local return extrema in a bounded curve."""

    rows.sort(key=lambda row: float(row["timestamp_seconds"]))
    if len(rows) <= maximum_points:
        return rows
    bucket_count = max(1, (maximum_points - 2) // 2)
    interior = rows[1:-1]
    output = [rows[0]]
    for bucket_index in range(bucket_count):
        start = len(interior) * bucket_index // bucket_count
        stop = len(interior) * (bucket_index + 1) // bucket_count
        bucket = interior[start:stop]
        if not bucket:
            continue
        extrema = {
            min(
                range(len(bucket)),
                key=lambda index: float(bucket[index].get("return_pct") or 0.0),
            ),
            max(
                range(len(bucket)),
                key=lambda index: float(bucket[index].get("return_pct") or 0.0),
            ),
        }
        output.extend(bucket[index] for index in sorted(extrema))
    output.append(rows[-1])
    return output[:maximum_points]


def build_dashboard_history_snapshot(
    *,
    state_dir: Path,
    range_key: str = "1d",
    start_date: str | datetime_date | None = None,
    end_date: str | datetime_date | None = None,
    maximum_points_per_series: int = 2_000,
    resolution: str = "sampled",
    history_encoding: str = "minute_columns_v1",
    use_memory_cache: bool = True,
    use_persistent_cache: bool = True,
    use_session_projection: bool = True,
    _session_projection_capture: dict[str, dict[str, Any]] | None = None,
    _committed_history_state: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Return cross-session strategy and total-return benchmark curves.

    Time windows are anchored to the newest retained observation rather than
    wall-clock time, so historical/replay ledgers remain inspectable.  Longer
    windows scan only the mark ledgers. Legacy sampled responses preserve
    extrema; resolution=1m transports every minute in compact numeric columns.
    """

    normalized_range = str(range_key or "1d").strip().lower()
    if normalized_range not in CHART_RANGE_SECONDS:
        raise ValueError(f"unsupported chart range: {range_key}")
    if not 100 <= int(maximum_points_per_series) <= 10_000:
        raise ValueError("maximum_points_per_series must be between 100 and 10000")
    if resolution not in {"sampled", "1m"}:
        raise ValueError("unsupported history resolution")
    if history_encoding not in {"minute_columns_v1", "minute_columns_v2"}:
        raise ValueError("unsupported history encoding")
    selected_start = (
        start_date
        if isinstance(start_date, datetime_date)
        else datetime_date.fromisoformat(str(start_date))
        if start_date
        else None
    )
    selected_end = (
        end_date
        if isinstance(end_date, datetime_date)
        else datetime_date.fromisoformat(str(end_date))
        if end_date
        else None
    )
    if selected_start is not None and selected_end is not None:
        if selected_start > selected_end:
            raise ValueError("history start_date must not be after end_date")
    explicit_dates = selected_start is not None or selected_end is not None
    root = Path(state_dir)
    try:
        state = (dict(_committed_history_state) if _committed_history_state is not None
                 else _object(root / "state.json"))
    except (OSError, ValueError, json.JSONDecodeError):
        state = {}
    is_overnight = str(state.get("product") or "") == "tw_overnight"
    product = str(state.get("product") or "tw_day_trade")
    configured_markets = state.get("enabled_markets")
    enabled_strategy_markets = (
        tuple(sorted(str(market) for market in configured_markets))
        if isinstance(configured_markets, list)
        else None
    )
    carried_views = ({} if is_overnight else carried_valuation_view.accepted(root, start=selected_start,
                     end=selected_end, markets=enabled_strategy_markets))
    session_projection_eligible = bool(
        use_session_projection
        and normalized_range == "all"
        and resolution == "1m"
        and history_encoding == "minute_columns_v2"
        and selected_start is None
        and selected_end is None
        and _history_session_projection_root(root) is not None
    )
    benchmark_source = root / BENCHMARK_HISTORY_FILENAME
    benchmark_projection = load_benchmark_projection(
        state_dir=root,
        source_path=benchmark_source,
        selected_sessions=(),
    )
    if benchmark_projection is not None and explicit_dates:
        selected_benchmark_sessions = [
            session_date
            for session_date in benchmark_projection.session_entries
            if (
                selected_start is None
                or session_date >= selected_start.isoformat()
            )
            and (selected_end is None or session_date <= selected_end.isoformat())
        ]
        selected_projection = load_benchmark_projection(
            state_dir=root,
            source_path=benchmark_source,
            selected_sessions=selected_benchmark_sessions,
        )
        benchmark_history = (
            _benchmark_index_from_projection(benchmark_source, selected_projection)
            if selected_projection is not None
            else _benchmark_history_index(root)
        )
    elif benchmark_projection is not None and session_projection_eligible:
        # The source head provides exact session fingerprints. Do not decode
        # 115k benchmark rows merely to decide that private chart shards remain
        # reusable after a canonical append.
        benchmark_history = _benchmark_index_from_projection(
            benchmark_source, benchmark_projection
        )
    else:
        benchmark_history = _benchmark_history_index(root)
    benchmark_origins = benchmark_history.origins
    deduplicated: dict[tuple[str, str], _HistoryPoint] = {}
    canonical_benchmark_keys: set[tuple[str, str]] = set()
    marks_path = root / "marks.jsonl"
    live_benchmark_path = root / "benchmark_marks.jsonl"
    overnight_history_path = root / OVERNIGHT_HISTORY_FILENAME
    overnight_history = (
        _object(overnight_history_path)
        if is_overnight and overnight_history_path.is_file()
        else {}
    )
    overnight_history_valid = bool(
        overnight_history.get("product") == "tw_overnight"
        and overnight_history.get("simulation_only") is True
        and overnight_history.get("production_order_possible") is False
        and int(overnight_history.get("schema_version") or 0) == 1
    )
    overnight_history_marks = tuple(
        row
        for row in (overnight_history.get("marks") or ())
        if overnight_history_valid and isinstance(row, Mapping)
    )
    try:
        overnight_history_stat = overnight_history_path.stat()
        overnight_history_signature = (
            overnight_history_stat.st_dev,
            overnight_history_stat.st_ino,
            overnight_history_stat.st_size,
            overnight_history_stat.st_mtime_ns,
        )
    except FileNotFoundError:
        overnight_history_signature = None
    marks_recorded_at_fallback = False
    live_benchmark_recorded_at_fallback = False
    marks_index = None
    live_benchmark_index = None
    if explicit_dates or session_projection_eligible:
        marks_index = _ledger_session_index(
            marks_path, recorded_at_fallback=marks_recorded_at_fallback
        )
        if (
            marks_index is not None
            and not marks_index.spans
            and marks_path.stat().st_size > 0
        ):
            # Legacy fixtures/ledgers may omit session_date but retain a timestamp.
            # Production marks carry session_date, so its already-warm compact
            # index is reused without a second full-file scan.
            marks_recorded_at_fallback = True
            marks_index = _ledger_session_index(
                marks_path, recorded_at_fallback=marks_recorded_at_fallback
            )
        live_benchmark_index = _ledger_session_index(
            live_benchmark_path,
            recorded_at_fallback=live_benchmark_recorded_at_fallback,
        )
        if (
            live_benchmark_index is not None
            and not live_benchmark_index.spans
            and live_benchmark_path.stat().st_size > 0
        ):
            live_benchmark_recorded_at_fallback = True
            live_benchmark_index = _ledger_session_index(
                live_benchmark_path,
                recorded_at_fallback=live_benchmark_recorded_at_fallback,
            )
    available_session_dates = {
        *carried_views,
        *(marks_index.spans if marks_index is not None else ()),
        *benchmark_history.marks_by_session,
        *(live_benchmark_index.spans if live_benchmark_index is not None else ()),
        *(
            str(row.get("session_date") or "")[:10]
            for row in overnight_history_marks
            if row.get("session_date")
        ),
    }

    selected_sessions = (
        sorted(
            session_date
            for session_date in available_session_dates
            if (selected_start is None or session_date >= selected_start.isoformat())
            and (selected_end is None or session_date <= selected_end.isoformat())
        )
        if explicit_dates
        else []
    )

    def selected_span_signature(
        index: _LedgerSessionIndex | None, source: Path
    ) -> tuple[Any, ...]:
        if not explicit_dates:
            try:
                stat = source.stat()
            except FileNotFoundError:
                return ("missing",)
            return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
        if index is None:
            return ("missing",)
        signed_sessions = set(selected_sessions)
        # Canonical ledgers are append-only between atomic replacements.  An
        # older selected session therefore keeps the same byte spans while the
        # current session grows.  Keying only its visible spans avoids reparsing
        # an old 270-point curve every minute; inode changes still invalidate
        # the cache after an atomic historical promotion.
        return (
            index.device,
            index.inode,
            tuple(
                (session_date, tuple(index.spans.get(session_date, ())))
                for session_date in sorted(signed_sessions)
            ),
        )

    history_cache_key = (
        root.resolve(),
        normalized_range,
        selected_start.isoformat() if selected_start else None,
        selected_end.isoformat() if selected_end else None,
        int(maximum_points_per_series),
        resolution,
        history_encoding,
        enabled_strategy_markets,
        *((_history_projection_source_fingerprint(carried_views),) if carried_views else ()),
        selected_span_signature(marks_index, marks_path),
        (
            benchmark_history.device,
            benchmark_history.inode,
            benchmark_history.size,
            benchmark_history.modified_ns,
        ),
        overnight_history_signature,
        selected_span_signature(live_benchmark_index, live_benchmark_path),
    )
    persistent_projection_eligible = bool(
        use_persistent_cache
        and normalized_range == "all"
        and resolution == "1m"
        and selected_start is None
        and selected_end is None
    )
    projection_source_fingerprint = _history_projection_source_fingerprint(
        {
            "dashboard_schema_version": DASHBOARD_SCHEMA_VERSION,
            "product": str(state.get("product") or "tw_day_trade"),
            "enabled_markets": enabled_strategy_markets,
            **({"carried_valuation": carried_views} if carried_views else {}),
            "marks": selected_span_signature(marks_index, marks_path),
            "benchmark_history": (
                benchmark_history.device,
                benchmark_history.inode,
                benchmark_history.size,
                benchmark_history.modified_ns,
            ),
            "overnight_history": overnight_history_signature,
            "live_benchmark": selected_span_signature(
                live_benchmark_index, live_benchmark_path
            ),
        }
    )
    if use_memory_cache:
        with _HISTORY_SNAPSHOT_CACHE_LOCK:
            cached_history = _HISTORY_SNAPSHOT_CACHE.get(history_cache_key)
            if cached_history is not None:
                return dict(cached_history)
    if persistent_projection_eligible:
        persisted_history = _load_persistent_history_projection(
            root,
            source_fingerprint=projection_source_fingerprint,
            history_encoding=history_encoding,
        )
        if persisted_history is not None:
            if use_memory_cache:
                with _HISTORY_SNAPSHOT_CACHE_LOCK:
                    if (
                        len(_HISTORY_SNAPSHOT_CACHE)
                        >= _HISTORY_SNAPSHOT_CACHE_MAX_ENTRIES
                    ):
                        _HISTORY_SNAPSHOT_CACHE.pop(next(iter(_HISTORY_SNAPSHOT_CACHE)))
                    _HISTORY_SNAPSHOT_CACHE[history_cache_key] = persisted_history
            return dict(persisted_history)

    session_source_fingerprints: dict[str, str] | None = None
    session_source_context: dict[str, Any] | None = None
    session_source_dates: list[str] | None = None
    if session_projection_eligible:
        (
            session_source_fingerprints,
            session_source_context,
            session_source_dates,
        ) = _history_session_source_context(
            state_dir=root,
            product=product,
            benchmark_history=benchmark_history,
            benchmark_projection=benchmark_projection,
            marks_path=marks_path,
            marks_index=marks_index,
            live_benchmark_path=live_benchmark_path,
            live_benchmark_index=live_benchmark_index,
            overnight_history_marks=overnight_history_marks,
            enabled_markets=enabled_strategy_markets,
            carried_views=carried_views,
        )
        sharded = _load_or_rebuild_history_session_projection(
            state_dir=root,
            product=product,
            is_overnight=is_overnight,
            source_fingerprints=session_source_fingerprints,
            sources=session_source_context,
            available_session_dates=session_source_dates,
            history_state={"product": product, "enabled_markets": configured_markets},
        )
        if sharded is not None:
            if persistent_projection_eligible:
                _persist_history_projection(
                    root,
                    source_fingerprint=projection_source_fingerprint,
                    history_encoding=history_encoding,
                    snapshot=sharded,
                )
            if use_memory_cache:
                with _HISTORY_SNAPSHOT_CACHE_LOCK:
                    if (
                        len(_HISTORY_SNAPSHOT_CACHE)
                        >= _HISTORY_SNAPSHOT_CACHE_MAX_ENTRIES
                    ):
                        _HISTORY_SNAPSHOT_CACHE.pop(
                            next(iter(_HISTORY_SNAPSHOT_CACHE))
                        )
                    _HISTORY_SNAPSHOT_CACHE[history_cache_key] = sharded
            return dict(sharded)
        if benchmark_projection is not None and benchmark_projection.session_entries:
            # No reusable private chart head exists yet (or too many sessions
            # changed). Bootstrap once from the complete verified source
            # projection, then publish all private session shards below.
            benchmark_history = _benchmark_history_index(root)
            benchmark_origins = benchmark_history.origins

    # Several accounts and all benchmarks share the same observed minute.
    # Convert its clock once; do not infer missing minutes or alter timezone rules.
    strategy_start = datetime_time(9, 1)
    strategy_end = datetime_time(13, 30)

    @lru_cache(maxsize=131_072)
    def observed_clock(raw_timestamp: str):
        # The same retained minute appears across every strategy and benchmark.
        # Parse its ISO timestamp once, rather than once per series and then
        # converting the same epoch back into a datetime for presentation.
        utc = _timestamp(raw_timestamp)
        timestamp_seconds = utc.timestamp()
        local = utc.astimezone(TAIPEI)
        local_clock = local.timetz().replace(tzinfo=None)
        strategy_clock_valid = (
            (local_clock.hour == 9 and local_clock.minute == 0)
            or (local_clock.hour == 13 and local_clock.minute == 30)
            if is_overnight
            else strategy_start <= local_clock <= strategy_end
        )
        return (
            timestamp_seconds,
            strategy_clock_valid,
            utc.isoformat(timespec="minutes"),
            local.date().isoformat(),
        )

    def add_values(
        series_type: str,
        canonical: bool,
        values: tuple,
    ) -> None:
        """Project only chart fields, independent of the source row container."""

        # Native decoding already supplies this tuple. Pass it through intact
        # instead of allocating and expanding twenty call arguments per mark.
        (
            market, benchmark_id, raw_minute, raw_recorded_at,
            initial_capital_value, total_equity_value,
            return_pct_value, return_fraction_value, valuation_stale,
            historical_minute_replay, historical_counterfactual_replay,
            minute_valuation_contract, valuation_source, valuation_executable,
            fresh_trade_position_count, last_trade_carried_position_count,
            missing_price_position_count, fresh_trade_notional_coverage_ratio,
        ) = values
        series_id = str(market if series_type == "strategy" else benchmark_id or "")
        if not series_id:
            return
        if (
            series_type == "strategy"
            and enabled_strategy_markets is not None
            and series_id not in enabled_strategy_markets
        ):
            return
        chart_clock = None
        for raw_timestamp in (raw_minute, raw_recorded_at):
            if not raw_timestamp:
                continue
            try:
                chart_clock = observed_clock(str(raw_timestamp))
                break
            except (TypeError, ValueError):
                continue
        if chart_clock is None:
            return
        timestamp_seconds, strategy_clock_valid, minute, session_date = chart_clock
        # Full-history requests deliberately skip the separate byte-span index;
        # the rows already being projected are the cheapest exact authority for
        # their available trading dates.
        available_session_dates.add(session_date)
        if series_type == "strategy" and not strategy_clock_valid:
            delayed_event = (valuation_source == "source_pinned_delayed_auction_event_v1"
                             and bool(historical_minute_replay)
                             and datetime.fromtimestamp(timestamp_seconds, TAIPEI).time() == datetime_time(13, 33))
            # Signal publication can happen during 09:00, but the canonical
            # regular curve remains 09:01..13:30. An explicitly source-pinned
            # delayed close is a separate 13:33 event, not a fabricated 13:31
            # or 13:32 minute, nor a backdated 13:30 value.
            if not delayed_event:
                return
        return_fraction, return_pct = _capital_return(
            initial_capital_value, total_equity_value
        )
        if return_pct is None:
            return_pct = _finite_float(return_pct_value)
            return_fraction = _finite_float(return_fraction_value)
        if return_pct is None:
            return
        if return_fraction is None:
            return_fraction = float(return_pct) / 100.0
        initial_capital = _finite_float(initial_capital_value)
        total_equity = _finite_float(total_equity_value)
        wealth_index = 1.0 + float(return_fraction)
        # A leveraged reference can truthfully cross zero. Dropping those rows
        # creates a false hole in the minute curve; only logarithmic display is
        # undefined, not the observed equity/PnL itself.
        if not math.isfinite(wealth_index):
            return
        if total_equity is None and initial_capital is not None:
            total_equity = initial_capital * wealth_index
        point_key = (series_id, minute)
        if not canonical and point_key in canonical_benchmark_keys:
            # A historical Close/reference mark and an old live Bid/Ask mark
            # are different valuation contracts. Do not weave both into one
            # completed curve according to incidental file-read order.
            return
        if canonical:
            canonical_benchmark_keys.add(point_key)
        deduplicated[point_key] = _HistoryPoint(
            series_id,
            series_type,
            market if series_type == "strategy" else None,
            benchmark_id if series_type == "benchmark" else None,
            minute,
            session_date,
            timestamp_seconds,
            return_fraction,
            return_pct,
            return_fraction,
            return_pct,
            initial_capital,
            total_equity,
            wealth_index,
            bool(valuation_stale),
            bool(historical_minute_replay or historical_counterfactual_replay),
            minute_valuation_contract,
            valuation_source,
            valuation_executable,
            fresh_trade_position_count,
            last_trade_carried_position_count,
            missing_price_position_count,
            fresh_trade_notional_coverage_ratio,
        )

    projected_ledger_fields = (
        "market",
        "benchmark_id",
        "minute",
        "recorded_at",
        "initial_capital_twd",
        "total_equity_twd",
        "return_pct",
        "return_fraction",
        "valuation_stale",
        "historical_minute_replay",
        "historical_counterfactual_replay",
        "minute_valuation_contract",
        "valuation_source",
        "valuation_executable",
        "fresh_trade_position_count",
        "last_trade_carried_position_count",
        "missing_price_position_count",
        "fresh_trade_notional_coverage_ratio",
    )

    def add(
        source: Mapping[str, Any], *, series_type: str, canonical: bool = False
    ) -> None:
        # Explicit projection keeps the semantic path identical for canonical
        # history, live marks, legacy rows and small test fixtures.
        add_values(
            series_type,
            canonical,
            (
                source.get("market"),
                source.get("benchmark_id"),
                source.get("minute"),
                source.get("recorded_at"),
                source.get("initial_capital_twd"),
                source.get("total_equity_twd"),
                source.get("return_pct"),
                source.get("return_fraction"),
                source.get("valuation_stale", False),
                source.get("historical_minute_replay", False),
                source.get("historical_counterfactual_replay", False),
                source.get("minute_valuation_contract"),
                source.get("valuation_source"),
                source.get("valuation_executable"),
                source.get("fresh_trade_position_count"),
                source.get("last_trade_carried_position_count"),
                source.get("missing_price_position_count"),
                source.get("fresh_trade_notional_coverage_ratio"),
            ),
        )

    def add_complete_ledger(path: Path, *, series_type: str) -> None:
        """Project a full ledger positionally before entering Python."""

        native = _native_ledger_frame(path, projected_schema=_HISTORY_MARK_COLUMN_TYPES)
        if native is None:
            if not path.is_file():
                return
            # Large ledgers retain bounded streaming instead of lifting the
            # columnar memory cap. Decode the same complete chart projection
            # natively, without allocating unused source fields or dict.get
            # calls for every value. Legacy documents use the shared fallback.
            with open_paper_journal(path, "r", encoding="utf-8") as handle:
                while lines := handle.readlines(4 * 1024 * 1024):
                    for values in private_json.projected_object_rows(lines, projected_ledger_fields):
                        add_values(series_type, False, values)
            return
        pl, frame = native
        expressions = [
            pl.col(field) if field in frame.columns else pl.lit(None).alias(field)
            for field in projected_ledger_fields
        ]
        for values in frame.select(expressions).iter_rows(named=False):
            add_values(series_type, False, values)

    if explicit_dates:
        selected_date_set = set(selected_sessions)
        for row in overnight_history_marks:
            if str(row.get("session_date") or "")[:10] in selected_date_set:
                add(row, series_type="strategy")
        strategy_rows = _rows_for_sessions(
            marks_path,
            selected_sessions,
            None,
            recorded_at_fallback=marks_recorded_at_fallback,
            projected_schema=_HISTORY_MARK_COLUMN_TYPES,
        )
        for session_date in selected_sessions:
            for row in strategy_rows.get(session_date, ()):
                add(row, series_type="strategy")
        for session_date in selected_sessions:
            for row in benchmark_history.marks_by_session.get(session_date, ()):
                add(row, series_type="benchmark", canonical=True)
        live_benchmark_rows = _rows_for_sessions(
            live_benchmark_path,
            selected_sessions,
            None,
            recorded_at_fallback=live_benchmark_recorded_at_fallback,
        )
        for session_date in selected_sessions:
            for source in live_benchmark_rows.get(session_date, ()):
                benchmark_id = str(source.get("benchmark_id") or "")
                add(
                    _rebase_live_benchmark(source, benchmark_origins.get(benchmark_id)),
                    series_type="benchmark",
                )

    else:
        for row in overnight_history_marks:
            add(row, series_type="strategy")
        add_complete_ledger(marks_path, series_type="strategy")
        for row in benchmark_history.marks:
            add(row, series_type="benchmark", canonical=True)
        for source in _all_ledger_objects(live_benchmark_path) or ():
            benchmark_id = str(source.get("benchmark_id") or "")
            add(
                _rebase_live_benchmark(source, benchmark_origins.get(benchmark_id)),
                series_type="benchmark",
            )

    if carried_views:
        # A native mark supersedes the entire reconstructed market/day; do
        # not splice incompatible native and estimated account trajectories.
        native_days = {(row.session_date, row.market) for row in deduplicated.values()
                       if row.series_type == "strategy"}
        for day, entries in carried_views.items():
            for market, sha in entries.items():
                if (day, market) not in native_days:
                    for retained in carried_valuation_view.read_rows(root, day, market, sha):
                        add(retained, series_type="strategy")
    rows = sorted(
        deduplicated.values(),
        key=lambda row: (row.timestamp_seconds, row.series_id),
    )
    available_dates = [
        datetime_date.fromisoformat(session_date)
        for session_date in available_session_dates
    ]
    if selected_start is not None or selected_end is not None:
        rows = [
            row
            for row in rows
            if (
                selected_start is None
                or datetime.fromtimestamp(
                    row.timestamp_seconds, tz=timezone.utc
                )
                .astimezone(TAIPEI)
                .date()
                >= selected_start
            )
            and (
                selected_end is None
                or datetime.fromtimestamp(
                    row.timestamp_seconds, tz=timezone.utc
                )
                .astimezone(TAIPEI)
                .date()
                <= selected_end
            )
        ]
    anchor = max((row.timestamp_seconds for row in rows), default=None)
    duration = CHART_RANGE_SECONDS[normalized_range]
    cutoff = (
        None
        if selected_start is not None
        or selected_end is not None
        or anchor is None
        or duration is None
        else anchor - duration
    )
    if cutoff is not None:
        rows = [row for row in rows if row.timestamp_seconds >= cutoff]

    historical_rows = [row for row in rows if row.historical_minute_replay]
    delayed_event_points = sum(row.valuation_source == "source_pinned_delayed_auction_event_v1"
                               for row in historical_rows)
    fresh_coverage = [
        value
        for row in historical_rows
        if (value := _finite_float(row.fresh_trade_notional_coverage_ratio))
        is not None
    ]
    grouped: dict[str, list[_HistoryPoint]] = {}
    for row in rows:
        grouped.setdefault(row.series_id, []).append(row)
    range_summary: list[dict[str, Any]] = []
    for series_id, series_rows in sorted(grouped.items()):
        # Grouping preserves the already sorted global chronology.
        first = series_rows[0]
        last = series_rows[-1]
        baseline_wealth = first._wealth_index
        initial_capital = first._initial_capital_twd
        baseline_equity = first._total_equity_twd
        end_equity = last._total_equity_twd
        if baseline_equity is None and initial_capital is not None:
            baseline_equity = initial_capital * baseline_wealth
        if end_equity is None and initial_capital is not None:
            end_equity = initial_capital * last._wealth_index
        cumulative_net_pnl = (
            end_equity - initial_capital
            if end_equity is not None and initial_capital is not None
            else None
        )
        # The chart is a normalized view over the visible selection: each
        # series starts at exactly 0%.  Its underlying cumulative equity and
        # P&L remain untouched and continue from the original account capital.
        # A reference that has crossed zero cannot use a return ratio, so keep
        # the existing finite wealth-index difference fallback in that case.
        for row in series_rows:
            wealth = row._wealth_index
            selected_return_fraction = (
                wealth / baseline_wealth - 1.0
                if baseline_wealth > 0.0
                else wealth - baseline_wealth
            )
            row.return_fraction = selected_return_fraction
            row.return_pct = selected_return_fraction * 100.0
        period_return_fraction = last.return_fraction
        period_return_pct = float(period_return_fraction) * 100.0
        session_point_counts: dict[str, int] = {}
        for row in series_rows:
            session = row.session_date
            session_point_counts[session] = session_point_counts.get(session, 0) + 1
        # The strategy is 09:01..13:30 because there is deliberately no
        # fabricated 09:00 position. Cash benchmarks retain the 09:00 official
        # open, while the right-labelled TX day session covers 08:46..13:45.
        points_per_session = (
            2
            if is_overnight and first.series_type == "strategy"
            else 270
            if first.series_type == "strategy"
            else 300
            if series_id == "benchmark_tx_continuous"
            else 271
        )
        expected_minute_points = points_per_session * len(session_point_counts)
        delayed_count = sum(row.valuation_source == "source_pinned_delayed_auction_event_v1"
                            for row in series_rows)
        range_summary.append(
            {
                "series_id": series_id,
                "series_type": first.series_type,
                "baseline_kind": "first_visible_mark",
                "baseline_at_utc": first.minute,
                "baseline_equity_twd": baseline_equity,
                "initial_capital_twd": initial_capital,
                "start_at_utc": first.minute,
                "end_at_utc": last.minute,
                "start_equity_twd": first._total_equity_twd,
                "end_equity_twd": end_equity,
                "range_net_pnl_twd": (
                    end_equity - baseline_equity
                    if end_equity is not None and baseline_equity is not None
                    else None
                ),
                "return_fraction": last.return_fraction,
                "return_pct": last.return_pct,
                "cumulative_net_pnl_twd": cumulative_net_pnl,
                "cumulative_return_fraction": last.cumulative_return_fraction,
                "cumulative_return_pct": last.cumulative_return_pct,
                "period_return_fraction": period_return_fraction,
                "period_return_pct": period_return_pct,
                "point_count": len(series_rows),
                "delayed_auction_event_points": delayed_count,
                "session_point_counts": session_point_counts,
                "expected_minute_points": expected_minute_points,
                "expected_points_per_session": points_per_session,
                "minute_coverage_ratio": (
                    (len(series_rows) - delayed_count) / expected_minute_points
                    if expected_minute_points
                    else None
                ),
            }
        )
    sampled = (
        rows
        if resolution == "1m"
        else [
            row
            for series_rows in grouped.values()
            for row in _downsample_chart_series(
                series_rows, maximum_points=int(maximum_points_per_series)
            )
        ]
    )
    if resolution != "1m":
        sampled.sort(
            key=lambda row: (row.timestamp_seconds, row.series_id)
        )
        sampled = [row.as_dict() for row in sampled]
        for row in sampled:
            for internal_key in (
                "timestamp_seconds",
                "_initial_capital_twd",
                "_total_equity_twd",
                "_wealth_index",
            ):
                row.pop(internal_key, None)
    coverage_start = sampled[0]["minute"] if sampled else None
    coverage_end = sampled[-1]["minute"] if sampled else None
    payload = {
        "schema_version": DASHBOARD_SCHEMA_VERSION,
        "simulation_only": True,
        "production_order_possible": False,
        "range": normalized_range,
        "range_seconds": duration,
        "start_date": selected_start.isoformat() if selected_start else None,
        "end_date": selected_end.isoformat() if selected_end else None,
        "available_start_date": min(available_dates).isoformat()
        if available_dates
        else None,
        "available_end_date": max(available_dates).isoformat()
        if available_dates
        else None,
        "anchor_at_utc": (
            datetime.fromtimestamp(anchor, tz=timezone.utc).isoformat()
            if anchor is not None
            else None
        ),
        "coverage_start_utc": coverage_start,
        "coverage_end_utc": coverage_end,
        "raw_points_in_range": len(rows),
        "returned_points": len(sampled),
        "downsampled": len(sampled) < len(rows),
        "curve_granularity": "auction_events" if is_overnight else "1m",
        "history_contract": (
            "13:30 official close and next-session 09:00 official open "
            "counterfactual events; no intraminute interpolation or exchange fill claim"
            if is_overnight
            else "right_labelled_one_minute"
        ),
        "expected_right_labelled_session_minute_points": 270,
        "expected_strategy_session_points_from_09_01": 270,
        "expected_stock_benchmark_session_points_including_09_00": 271,
        "expected_tx_day_session_points": 300,
        "expected_overnight_auction_event_points": 2 if is_overnight else None,
        "return_basis": "selected_range_first_visible_mark",
        "cumulative_return_basis": "initial_capital_cumulative_total_equity",
        "period_return_basis": "selected_range_first_visible_mark",
        "range_summary": range_summary,
        "historical_minute_replay_points": len(historical_rows) - delayed_event_points,
        "historical_delayed_auction_event_points": delayed_event_points,
        "historical_minute_carried_price_points": sum(
            int(row.last_trade_carried_position_count or 0) > 0
            for row in historical_rows
        ),
        "historical_minute_missing_price_points": sum(
            int(row.missing_price_position_count or 0) > 0
            for row in historical_rows
        ),
        "historical_minute_min_fresh_trade_notional_coverage_ratio": (
            min(fresh_coverage) if fresh_coverage else None
        ),
        "historical_minute_mean_fresh_trade_notional_coverage_ratio": (
            sum(fresh_coverage) / len(fresh_coverage) if fresh_coverage else None
        ),
        "historical_minute_valuation_contracts": sorted(
            {
                str(value)
                for row in historical_rows
                if (value := row.minute_valuation_contract)
            }
        ),
        "historical_minute_valuation_sources": sorted(
            {
                str(value)
                for row in historical_rows
                if (value := row.valuation_source)
            }
        ),
        "history": sampled,
    }
    if resolution == "1m" and history_encoding == "minute_columns_v1":
        # Lossless columnar transport avoids repeating IDs, timestamps and
        # field names hundreds of thousands of times. Each row is an actual
        # retained minute; the browser must not reconstruct interpolated rows.
        payload["history_encoding"] = "minute_columns_v1"
        payload["minute_series"] = [
            {
                "series_id": series_id,
                "series_type": values[0].series_type,
                "points": [
                    [
                        int(row.timestamp_seconds // 60),
                        row.return_pct,
                        row.cumulative_return_pct,
                        int(row.valuation_stale)
                        | (int(row.historical_minute_replay) << 1)
                        | (
                            int(int(row.missing_price_position_count or 0) > 0)
                            << 2
                        )
                        | (CASH_WAITING_QUALITY_BIT if row.valuation_source == CASH_WAITING_MARK else 0),
                    ]
                    for row in values
                ],
            }
            for series_id, values in grouped.items()
        ]
        payload["history"] = []
    elif resolution == "1m":
        # V2 stores each observed epoch-minute once, then uses per-series
        # indexes and parallel numeric columns. It remains lossless while the
        # browser can feed the values directly to a Canvas renderer.
        minute_axis = sorted(
            {int(row.timestamp_seconds // 60) for row in sampled}
        )
        minute_index = {minute: index for index, minute in enumerate(minute_axis)}
        payload["history_encoding"] = "minute_columns_v2"
        payload["minute_axis"] = minute_axis
        payload["minute_series"] = [
            {
                "series_id": series_id,
                "series_type": values[0].series_type,
                "minute_indexes": [
                    minute_index[int(row.timestamp_seconds // 60)]
                    for row in values
                ],
                "return_pct": [row.return_pct for row in values],
                "cumulative_return_pct": [
                    row.cumulative_return_pct for row in values
                ],
                "quality_flags": [
                    int(row.valuation_stale)
                    | (int(row.historical_minute_replay) << 1)
                    | (
                        int(
                            int(row.missing_price_position_count or 0) > 0
                        )
                        << 2
                    )
                    | (CASH_WAITING_QUALITY_BIT if row.valuation_source == CASH_WAITING_MARK else 0)
                    for row in values
                ],
            }
            for series_id, values in grouped.items()
        ]
        payload["history"] = []
    if _session_projection_capture is not None:
        partitioned = _partition_history_rows_by_session(grouped)
        for session_date, capture in list(_session_projection_capture.items()):
            source_fingerprint = str(capture.get("source_fingerprint") or "")
            _session_projection_capture[session_date] = _session_projection_payload(
                session_date=session_date,
                source_fingerprint=source_fingerprint,
                grouped=partitioned.get(session_date, {}),
                is_overnight=is_overnight,
            )
    if (
        session_projection_eligible
        and session_source_fingerprints is not None
        and session_source_context is not None
        and session_source_dates is not None
    ):
        partitioned = _partition_history_rows_by_session(grouped)
        shards = [
            _session_projection_payload(
                session_date=session_date,
                source_fingerprint=session_source_fingerprints[session_date],
                grouped=partitioned.get(session_date, {}),
                is_overnight=is_overnight,
            )
            for session_date in session_source_dates
        ]
        session_entries: dict[str, Mapping[str, Any]] = {}
        # First-time materialization is independent by content-addressed path.
        # Bounded parallel compression/fsync removes a serial 137-file latency
        # staircase without changing the read-only request or source ledgers.
        with ThreadPoolExecutor(
            max_workers=min(8, max(1, len(shards))),
            thread_name_prefix="history-shard",
        ) as executor:
            entries = list(
                executor.map(
                    lambda shard: _persist_history_session_shard(root, shard),
                    shards,
                )
            )
        for shard, entry in zip(shards, entries, strict=True):
            if entry is None:
                session_entries = {}
                break
            session_entries[str(shard["session_date"])] = entry
        if len(session_entries) == len(session_source_dates):
            _persist_history_session_head(
                root,
                product=product,
                sources=session_source_context,
                available_session_dates=session_source_dates,
                sessions=session_entries,
            )
    if persistent_projection_eligible:
        _persist_history_projection(
            root,
            source_fingerprint=projection_source_fingerprint,
            history_encoding=history_encoding,
            snapshot=payload,
        )
    if use_memory_cache:
        with _HISTORY_SNAPSHOT_CACHE_LOCK:
            if len(_HISTORY_SNAPSHOT_CACHE) >= _HISTORY_SNAPSHOT_CACHE_MAX_ENTRIES:
                _HISTORY_SNAPSHOT_CACHE.pop(next(iter(_HISTORY_SNAPSHOT_CACHE)))
            _HISTORY_SNAPSHOT_CACHE[history_cache_key] = payload
    return dict(payload)


def _preopen_progress(
    *,
    path: Path | None,
    modes: list[dict[str, Any]],
    observed: datetime,
    session_date: str | None = None,
) -> dict[str, Any]:
    session_date = session_date or observed.astimezone(TAIPEI).date().isoformat()
    payload: dict[str, Any] = {}
    if path is not None and Path(path).is_file():
        try:
            payload = _object(Path(path))
        except (OSError, ValueError, json.JSONDecodeError):
            payload = {}
    updated_at = payload.get("updated_at")
    source_age_seconds: float | None = None
    same_trading_date = False
    if updated_at:
        try:
            updated = _timestamp(updated_at)
            source_age_seconds = max(0.0, (observed - updated).total_seconds())
            same_trading_date = (
                updated.astimezone(TAIPEI).date().isoformat() == session_date
            )
        except (TypeError, ValueError):
            pass

    raw_markets = payload.get("markets") if same_trading_date else {}
    if not isinstance(raw_markets, Mapping):
        raw_markets = {}
    rows: list[dict[str, Any]] = []
    local_time = observed.astimezone(TAIPEI).time()
    final_arm_current_process_required = (
        observed.astimezone(TAIPEI).date().isoformat() == session_date
        and datetime_time(8, 55) <= local_time < datetime_time(9, 0)
    )
    process_run_id = str(payload.get("run_id") or "")
    for mode in modes:
        market = str(mode.get("market") or "")
        signal_market = str(mode.get("signal_market") or market)
        reuses_signal = signal_market != market
        raw = raw_markets.get(signal_market)
        item = dict(raw) if isinstance(raw, Mapping) else {}
        status = str(item.get("status") or "pending")
        step = max(0, int(item.get("step") or 0))
        total = max(0, int(item.get("total") or 0))
        if status == "ready":
            progress_ratio = 1.0
        elif status == "failed":
            progress_ratio = 1.0
        elif total:
            progress_ratio = _ratio(step, total)
        else:
            progress_ratio = 0.0
        elapsed_seconds = _finite_float(item.get("elapsed_seconds"))
        if elapsed_seconds is None and item.get("started_at"):
            end = (
                item.get("completed_at") if status in {"ready", "failed"} else observed
            )
            elapsed_seconds = _seconds_between(item.get("started_at"), end)
        symbol_count = int(item.get("symbol_count") or 0)
        latency = item.get("live_latency")
        latency = dict(latency) if isinstance(latency, Mapping) else {}
        final_arm = item.get("final_arm")
        final_arm = dict(final_arm) if isinstance(final_arm, Mapping) else {}
        final_arm_latency = final_arm.get("live_latency")
        final_arm_latency = (
            dict(final_arm_latency) if isinstance(final_arm_latency, Mapping) else {}
        )
        final_arm_quote_prewarm = final_arm.get("quote_prewarm")
        final_arm_quote_prewarm = (
            dict(final_arm_quote_prewarm)
            if isinstance(final_arm_quote_prewarm, Mapping)
            else {}
        )
        final_arm_requested = int(final_arm_quote_prewarm.get("requested_count") or 0)
        final_arm_run_id = str(final_arm.get("run_id") or "")
        final_arm_contract_ready = bool(
            final_arm.get("status") == "ready"
            and final_arm_run_id
            and _is_taipei_session_date(final_arm.get("completed_at"), session_date)
            and final_arm_latency.get("panel_cache_hit") is True
            and final_arm_latency.get("checkpoint_cache_hit") is True
            and final_arm_latency.get("model_cache_hit") is True
            and final_arm_quote_prewarm.get("ready") is True
            and final_arm_quote_prewarm.get("run_id") == final_arm_run_id
            and final_arm_quote_prewarm.get("connection_scope") == "process"
            and final_arm_requested > 0
            and int(final_arm_quote_prewarm.get("primed_count") or 0)
            == final_arm_requested
            and int(final_arm_quote_prewarm.get("resolved_count") or 0)
            == final_arm_requested
            and int(final_arm_quote_prewarm.get("missing_count") or 0) == 0
        )
        final_arm_hot_ready = bool(
            final_arm_contract_ready
            and process_run_id
            and final_arm_run_id == process_run_id
        )
        preparation_status = status
        recovered_signal_id = str(mode.get("signal_id") or "")
        recovered_at = mode.get("entry_completed_at")
        recovered_late = bool(
            status in {"failed", "pending"}
            and str(mode.get("engine_status") or "") in {"active", "completed"}
            and str(mode.get("session_date") or "") == session_date
            and recovered_signal_id
            and _is_taipei_session_date(recovered_at, session_date)
        )
        if recovered_late:
            # Preserve the failed/pending preparation stage while reflecting
            # the newer durable engine fact. A mode deployed after the morning
            # receipt is necessarily pending there, but its same-session
            # signal/entry is still a truthful late recovery. The separate
            # opening gate keeps the missed 09:00 SLO visible.
            status = "recovered_late"
        if (
            final_arm_current_process_required
            and status == "ready"
            and not final_arm_hot_ready
        ):
            status = "pending"
        inference_ms = _finite_float(latency.get("model_inference_ms"))
        price_limits = item.get("preopen_price_limits")
        price_limits = dict(price_limits) if isinstance(price_limits, Mapping) else {}
        same_session = item.get("same_session_eligibility")
        same_session = dict(same_session) if isinstance(same_session, Mapping) else {}
        rule_venues = same_session.get("venues")
        rule_venues = dict(rule_venues) if isinstance(rule_venues, Mapping) else {}
        requested = int(price_limits.get("requested_count") or 0)
        prepared = int(price_limits.get("prepared_count") or 0)
        rate = (
            symbol_count / elapsed_seconds
            if symbol_count and elapsed_seconds and elapsed_seconds > 0.0
            else None
        )
        inference_rate = (
            symbol_count / (inference_ms / 1000.0)
            if symbol_count and inference_ms and inference_ms > 0.0
            else None
        )
        rows.append(
            {
                "market": market,
                "label": mode.get("label") or market,
                "signal_market": signal_market,
                "reuses_signal": reuses_signal,
                "status": status,
                "preparation_status": preparation_status,
                "recovered_late": recovered_late,
                "recovered_signal_id": (
                    recovered_signal_id if recovered_late else None
                ),
                "recovered_at": recovered_at if recovered_late else None,
                "progress_ratio": round(progress_ratio, 6),
                "step": step or None,
                "total": total or None,
                "message": (
                    f"重用 {signal_market} 已準備的訊號與模型，不重複推論"
                    if reuses_signal and status == "ready"
                    else item.get("message")
                ),
                "started_at": item.get("started_at"),
                "completed_at": item.get("completed_at"),
                "elapsed_seconds": (
                    round(elapsed_seconds, 3) if elapsed_seconds is not None else None
                ),
                "panel_date": item.get("panel_date"),
                "symbol_count": symbol_count or None,
                "symbols_per_second": round(rate, 3) if rate is not None else None,
                "model_inference_ms": inference_ms,
                "model_symbols_per_second": (
                    round(inference_rate, 3) if inference_rate is not None else None
                ),
                "compute_before_publish_ms": _finite_float(
                    latency.get("compute_before_publish_ms")
                ),
                "checkpoint_cache_hit": latency.get("checkpoint_cache_hit"),
                "model_cache_hit": latency.get("model_cache_hit"),
                "panel_cache_hit": latency.get("panel_cache_hit"),
                "final_arm_status": final_arm.get("status"),
                "final_arm_contract_ready": final_arm_contract_ready,
                "final_arm_current_process_required": (
                    final_arm_current_process_required
                ),
                "final_arm_hot_ready": final_arm_hot_ready,
                "final_arm_completed_at": final_arm.get("completed_at"),
                "final_arm_elapsed_seconds": _finite_float(
                    final_arm.get("elapsed_seconds")
                ),
                "final_arm_attempts": int(final_arm.get("attempts") or 0),
                "final_arm_panel_cache_hit": final_arm_latency.get("panel_cache_hit"),
                "final_arm_checkpoint_cache_hit": final_arm_latency.get(
                    "checkpoint_cache_hit"
                ),
                "final_arm_model_cache_hit": final_arm_latency.get("model_cache_hit"),
                "final_arm_quote_ready": final_arm_quote_prewarm.get("ready"),
                "final_arm_quote_connection_scope": final_arm_quote_prewarm.get(
                    "connection_scope"
                ),
                "final_arm_quote_requested": int(
                    final_arm_quote_prewarm.get("requested_count") or 0
                ),
                "final_arm_quote_primed": int(
                    final_arm_quote_prewarm.get("primed_count") or 0
                ),
                "final_arm_quote_resolved": int(
                    final_arm_quote_prewarm.get("resolved_count") or 0
                ),
                "final_arm_quote_missing": int(
                    final_arm_quote_prewarm.get("missing_count") or 0
                ),
                "final_arm_quote_snapshot_prefetched": final_arm_quote_prewarm.get(
                    "snapshot_prefetched"
                ),
                "final_arm_mis_fallback_ready": (
                    dict(final_arm.get("tw_mis_fallback_prewarm") or {}).get("ready")
                    if isinstance(final_arm.get("tw_mis_fallback_prewarm"), Mapping)
                    else None
                ),
                "final_arm_compute_ms": _finite_float(
                    final_arm_latency.get("compute_before_publish_ms")
                ),
                "final_arm_error": final_arm.get("error"),
                "final_arm_public_error_code": (
                    "final_arm_failed" if final_arm.get("error") else None
                ),
                "final_arm_public_error_message": (
                    "08:55 最後武裝驗證失敗；快取或模型尚未達到 HOT READY。"
                    if final_arm.get("error")
                    else None
                ),
                "price_limit_prepared": prepared,
                "price_limit_requested": requested,
                "price_limit_coverage_ratio": _ratio(prepared, requested),
                "price_limit_missing": int(price_limits.get("missing_count") or 0),
                "eligibility_target_date": same_session.get("target_date"),
                "eligibility_coverage": rule_venues,
                "eligibility_ready": bool(rule_venues)
                and all(
                    bool(dict(value).get("covered"))
                    for value in rule_venues.values()
                    if isinstance(value, Mapping)
                ),
                "preparation_error": item.get("error"),
                "error": None if recovered_late else item.get("error"),
                "public_error_code": (
                    "preopen_recovered_late"
                    if recovered_late
                    else "preopen_data_update_failed"
                    if status == "failed"
                    else None
                ),
                "public_error_message": (
                    "盤前準備曾失敗，但今日訊號與模擬帳本已耐久提交；"
                    "09:00 準時性事故仍保留於 opening gate。"
                    if recovered_late
                    else "盤前公開資料、特徵或模型準備失敗；請查看此模式並等待重新驗證。"
                    if status == "failed"
                    else None
                ),
            }
        )

    ready_count = sum(row["status"] in {"ready", "recovered_late"} for row in rows)
    recovered_count = sum(row["status"] == "recovered_late" for row in rows)
    failed_count = sum(row["status"] == "failed" for row in rows)
    terminal_count = ready_count + failed_count
    running_count = sum(row["status"] == "running" for row in rows)
    starts = [row["started_at"] for row in rows if row.get("started_at")]
    ends = [row["completed_at"] for row in rows if row.get("completed_at")]
    wall_elapsed = None
    if starts and ends:
        wall_elapsed = _seconds_between(min(starts), max(ends))
    overall_status = (
        "failed"
        if failed_count
        else "recovered_late"
        if recovered_count
        else "ready"
        if rows and ready_count == len(rows)
        else "running"
        if running_count or (same_trading_date and terminal_count)
        else "pending"
    )
    return {
        "status": overall_status,
        "session_date": session_date,
        "updated_at": updated_at if same_trading_date else None,
        "source_age_seconds": (
            round(source_age_seconds, 3)
            if same_trading_date and source_age_seconds is not None
            else None
        ),
        "ready_count": ready_count,
        "recovered_count": recovered_count,
        "failed_count": failed_count,
        "running_count": running_count,
        "completed_count": terminal_count,
        "total_count": len(rows),
        "progress_ratio": _ratio(terminal_count, len(rows)),
        "wall_elapsed_seconds": round(wall_elapsed, 3)
        if wall_elapsed is not None
        else None,
        "modes_per_minute": (
            round(terminal_count * 60.0 / wall_elapsed, 3)
            if terminal_count and wall_elapsed and wall_elapsed > 0.0
            else None
        ),
        "markets": rows,
        "source_path": str(path) if path is not None else None,
    }


def _simulation_preopen_progress(
    *, path: Path, observed: datetime, session_date: str | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    if path.is_file():
        try:
            payload = _object(path)
        except (OSError, ValueError, json.JSONDecodeError):
            payload = {}
    session_date = session_date or observed.astimezone(TAIPEI).date().isoformat()
    if payload.get("session_date") != session_date:
        return {
            "status": "pending",
            "ready": False,
            "session_date": session_date,
            "updated_at": None,
            "components": {},
            "source_path": str(path),
        }
    components = payload.get("components")
    components = dict(components) if isinstance(components, Mapping) else {}
    safe_components: dict[str, dict[str, Any]] = {}
    for name in ("eligibility", "shioaji_quote"):
        raw = components.get(name)
        row = dict(raw) if isinstance(raw, Mapping) else {}
        details = row.get("details")
        details = dict(details) if isinstance(details, Mapping) else {}
        safe_components[name] = {
            "status": row.get("status") or "pending",
            "checked_at": row.get("checked_at"),
            "elapsed_ms": _finite_float(row.get("elapsed_ms")),
            "proof": details.get("proof"),
            "symbol_count": int(details.get("symbol_count") or 0) or None,
            "error": row.get("error"),
            "public_error_code": (
                f"preopen_{name}_failed" if row.get("status") == "failed" else None
            ),
            "public_error_message": (
                "盤前執行器驗證失敗；此守門項目尚未就緒。"
                if row.get("status") == "failed"
                else None
            ),
        }
    ready = bool(
        payload.get("status") == "ready"
        and all(row.get("status") == "ready" for row in safe_components.values())
    )
    return {
        "status": payload.get("status") or "pending",
        "ready": ready,
        "session_date": session_date,
        "updated_at": payload.get("updated_at"),
        "components": safe_components,
        "source_path": str(path),
    }


def _session_progress(
    *,
    observed: datetime,
    mode_count: int,
    modes: list[dict[str, Any]],
    marks: list[dict[str, Any]],
) -> dict[str, Any]:
    local = observed.astimezone(TAIPEI)
    day = local.date()

    def at(hour: int, minute: int) -> datetime:
        return datetime.combine(day, datetime_time(hour, minute), tzinfo=TAIPEI)

    preopen_at = at(8, 15)
    signal_at = at(9, 0)
    exit_limit_at = at(13, 20)
    force_exit_at = at(13, 24)
    closing_auction_at = at(13, 25)
    session_end_at = at(13, 30)
    if local < preopen_at:
        phase = "waiting_prewarm"
        label = "等待 08:15 預熱"
        phase_start, phase_end = at(0, 0), preopen_at
        next_label, next_at = "開始預熱", preopen_at
    elif local < signal_at:
        phase = "preopen"
        label = "盤前預熱"
        phase_start, phase_end = preopen_at, signal_at
        next_label, next_at = "09:00 訊號閘門", signal_at
    elif local < exit_limit_at:
        phase = "active"
        label = "盤中每分鐘估值"
        phase_start, phase_end = signal_at, exit_limit_at
        next_label, next_at = "13:20 限價退出", exit_limit_at
    elif local < force_exit_at:
        phase = "exit_limit"
        label = "13:20 限價退出"
        phase_start, phase_end = exit_limit_at, force_exit_at
        next_label, next_at = "13:24 市價強平", force_exit_at
    elif local < closing_auction_at:
        phase = "force_exit"
        label = "13:24 市價強平重試"
        phase_start, phase_end = force_exit_at, closing_auction_at
        next_label, next_at = "13:25 收盤集合競價", closing_auction_at
    elif local < session_end_at:
        phase = "closing_auction"
        label = "13:25 收盤集合競價"
        phase_start, phase_end = closing_auction_at, session_end_at
        next_label, next_at = "13:30 撮合／帳務完成", session_end_at
    else:
        phase = "complete"
        label = "本日流程結束"
        phase_start, phase_end = signal_at, session_end_at
        next_label, next_at = "已完成", session_end_at

    signal_completed = sum(bool(mode.get("today_execution_terminal")) for mode in modes)
    entry_completed = signal_completed
    exit_started = sum(
        _is_taipei_session_date(mode.get("exit_limit_submitted_at"), day.isoformat())
        or _is_taipei_session_date(mode.get("force_exit_started_at"), day.isoformat())
        or _is_taipei_session_date(
            mode.get("closing_auction_submitted_at"), day.isoformat()
        )
        for mode in modes
    )
    unique_mode_minutes = {
        (str(row.get("market")), str(row.get("minute")))
        for row in marks
        if row.get("market") and row.get("minute")
    }
    elapsed_active_minutes = 0
    if local >= signal_at:
        elapsed_active_minutes = max(
            0,
            min(
                int((min(local, session_end_at) - signal_at).total_seconds() // 60),
                270,
            ),
        )
    expected_mode_marks = elapsed_active_minutes * max(0, mode_count)
    mark_tracking_completed_modes = sum(
        str(mode.get("session_date") or "") == day.isoformat()
        and int(mode.get("open_position_count") or 0) == 0
        and _is_taipei_session_date(
            mode.get("residual_conversion_completed_at"), day.isoformat()
        )
        for mode in modes
    )
    mark_tracking_complete = bool(
        local >= session_end_at
        and mode_count > 0
        and mark_tracking_completed_modes == mode_count
    )
    # Once every mode is durably flat, later flat-forward rows carry no new
    # valuation information.  Do not compare the observed curve against a
    # fictitious 265-minute requirement after an earlier valid exit.
    if mark_tracking_complete:
        expected_mode_marks = len(unique_mode_minutes)
    return {
        "phase": phase,
        "label": label,
        "phase_progress_ratio": _ratio(
            (min(max(local, phase_start), phase_end) - phase_start).total_seconds(),
            (phase_end - phase_start).total_seconds(),
        ),
        "session_progress_ratio": _ratio(
            (min(max(local, signal_at), session_end_at) - signal_at).total_seconds(),
            (session_end_at - signal_at).total_seconds(),
        ),
        "next_milestone_label": next_label,
        "next_milestone_at": next_at.isoformat(timespec="seconds"),
        "seconds_to_next_milestone": max(0.0, (next_at - local).total_seconds()),
        "decision_interval_seconds": 60,
        "signal_completed_modes": signal_completed,
        "entry_completed_modes": entry_completed,
        "exit_started_modes": exit_started,
        "mode_count": mode_count,
        "signal_progress_ratio": _ratio(signal_completed, mode_count),
        "entry_progress_ratio": _ratio(entry_completed, mode_count),
        "exit_progress_ratio": _ratio(exit_started, mode_count),
        "observed_mode_minutes": len(unique_mode_minutes),
        "expected_mode_minutes": expected_mode_marks,
        "mark_tracking_completed_modes": mark_tracking_completed_modes,
        "mark_tracking_complete": mark_tracking_complete,
        "mark_progress_ratio": _ratio(len(unique_mode_minutes), expected_mode_marks),
        "mark_rows_per_minute": (
            round(len(unique_mode_minutes) / elapsed_active_minutes, 3)
            if elapsed_active_minutes
            else 0.0
        ),
    }


def _overnight_session_progress(
    *,
    observed: datetime,
    mode_count: int,
    modes: list[dict[str, Any]],
    marks: list[dict[str, Any]],
) -> dict[str, Any]:
    """Present the close-to-next-open clock without day-trade phase leakage."""

    local = observed.astimezone(TAIPEI)
    day = local.date()

    def at(hour: int, minute: int) -> datetime:
        return datetime.combine(day, datetime_time(hour, minute), tzinfo=TAIPEI)

    switch_at = at(13, 0)
    decision_at = at(13, 20)
    close_at = at(13, 30)
    delayed_close_deadline = at(13, 34)
    if local < switch_at:
        phase = "waiting_switch"
        label = "等待 13:00 切換"
        phase_start, phase_end = at(0, 0), switch_at
        next_label, next_at = "切換並等待", switch_at
    elif local < decision_at:
        phase = "armed_waiting_calculation"
        label = "已切換・等待 13:20 計算"
        phase_start, phase_end = switch_at, decision_at
        next_label, next_at = "開始計算", decision_at
    elif local < close_at:
        phase = "calculation_and_order_submission"
        label = "計算完成即送收盤模擬單"
        phase_start, phase_end = decision_at, close_at
        next_label, next_at = "13:30 正式收盤撮合", close_at
    elif local < delayed_close_deadline:
        phase = "close_auction_settlement"
        label = "核對正式收盤撮合證據"
        phase_start, phase_end = close_at, delayed_close_deadline
        next_label, next_at = "延緩收市證據截止", delayed_close_deadline
    else:
        phase = "complete"
        label = "本日收盤進場流程結束"
        phase_start, phase_end = decision_at, delayed_close_deadline
        next_label, next_at = "已完成", delayed_close_deadline

    session_date = day.isoformat()
    signal_completed = sum(
        str(mode.get("session_date") or "") == session_date
        and bool(mode.get("signal_id"))
        for mode in modes
    )
    terminal_statuses = {
        "carrying_to_next_open",
        "flat_no_executable_signal",
        "flat_close_orders_expired",
        "critical_actual_close_print_missing",
        "session_complete",
    }
    entry_completed = sum(
        str(mode.get("session_date") or "") == session_date
        and str(mode.get("engine_status") or "") in terminal_statuses
        for mode in modes
    )
    unique_mode_minutes = {
        (str(row.get("market")), str(row.get("minute")))
        for row in marks
        if row.get("market") and row.get("minute")
    }
    return {
        "phase": phase,
        "label": label,
        "phase_progress_ratio": _ratio(
            (min(max(local, phase_start), phase_end) - phase_start).total_seconds(),
            (phase_end - phase_start).total_seconds(),
        ),
        "session_progress_ratio": _ratio(
            (min(max(local, switch_at), delayed_close_deadline) - switch_at).total_seconds(),
            (delayed_close_deadline - switch_at).total_seconds(),
        ),
        "next_milestone_label": next_label,
        "next_milestone_at": next_at.isoformat(timespec="seconds"),
        "seconds_to_next_milestone": max(0.0, (next_at - local).total_seconds()),
        "decision_interval_seconds": 60,
        "signal_completed_modes": signal_completed,
        "entry_completed_modes": entry_completed,
        "exit_started_modes": 0,
        "mode_count": mode_count,
        "signal_progress_ratio": _ratio(signal_completed, mode_count),
        "entry_progress_ratio": _ratio(entry_completed, mode_count),
        "exit_progress_ratio": 0.0,
        "observed_mode_minutes": len(unique_mode_minutes),
        "expected_mode_minutes": 0,
        "mark_tracking_completed_modes": entry_completed,
        "mark_tracking_complete": bool(mode_count and entry_completed == mode_count),
        "mark_progress_ratio": 1.0 if entry_completed == mode_count and mode_count else 0.0,
        "mark_rows_per_minute": 0.0,
    }


def _safe_position(position: Mapping[str, Any]) -> dict[str, Any]:
    allowed = (
        "position_id",
        "market",
        "signal_market",
        "session_date",
        "signal_id",
        "signal_at",
        "source_signal_at",
        "open_reconstructed_at",
        "symbol",
        "name",
        "side",
        "target_weight",
        "requested_shares",
        "target_unsubmitted_shares",
        "filled_shares",
        "signed_shares",
        "lot_size",
        "entry_at",
        "entry_quote_at",
        "entry_price",
        "entry_price_source",
        "entry_open_capacity_proxy_shares",
        "historical_open_fallback_fill",
        "recorded_at_basis",
        "replay_generated_at",
        "inventory_basis_price",
        "odd_lot_execution_policy",
        "share_replacement_contract",
        "share_replacement_halted_until",
        "sizing_open_price",
        "entry_fee_twd",
        "remaining_entry_fee_twd",
        "entry_gross_fee_and_tax_twd",
        "entry_commission_rebate_accrued_twd",
        "upper_limit",
        "lower_limit",
        "take_profit_price",
        "stop_trigger_price",
        "price_limit_offset_ticks",
        "bracket_price_policy",
        "bracket_cross_evidence",
        "fill_guaranteed",
        "take_profit_order_status",
        "stop_order_status",
        "eod_limit_price",
        "eod_limit_submitted_at",
        "eod_limit_order_status",
        "eod_limit_liquidity_status",
        "closing_auction_limit_price",
        "closing_auction_order_status",
        "status",
        "last_mark_at",
        "last_quote_at",
        "last_mark_price",
        "last_mark_quote_source",
        "last_complete_net_pnl_twd",
        "total_net_pnl_twd",
        "realized_net_pnl_twd",
        "valuation_stale",
        "last_exit_at",
        "last_exit_quote_at",
        "last_exit_price",
        "last_exit_quantity",
        "exit_at",
        "exit_quote_at",
        "exit_price",
        "gross_pnl_twd",
        "net_pnl_twd",
        "exit_reason",
        "simulation_replay",
        "replay_basis",
        "replay_source",
        "counterfactual_open_replay",
        "carry_type",
        "margin_carry_contract",
        "margin_converted_at",
        "margin_exception_evidence",
        "manual_close_settlement",
        "manual_entry_completion",
        "mandatory_exit_pending",
        "stop_triggered_at",
        "exit_quote_status",
        "margin_cost_accrued_through",
        "margin_cost_twd",
        "current_target_signal_id",
        "inventory_session_date",
    )
    row = {key: position.get(key) for key in allowed if key in position}
    if "broker_first_execution" in position:
        from stockagent.live.tw_day_trade_broker_first import public_broker_first_outcome

        execution = public_broker_first_outcome(
            position["broker_first_execution"], market=position.get("market"),
            symbol=position.get("symbol"), session_date=position.get("session_date"))
        if execution is not None:
            row["broker_first_execution"] = execution
    # Retained-inventory recovery does not turn the original entry into a
    # replay. Publish its distinct exit/record clocks without internal IDs or
    # source paths, including when the original entry's replay flag is false.
    recovery = position.get("historical_execution_continuation")
    if (isinstance(recovery, Mapping)
            and recovery.get("contract") == "post_interruption_retained_inventory_minute_replay_v1"
            and recovery.get("session_date") == position.get("session_date")
            and recovery.get("simulation_only") is True
            and recovery.get("broker_orders") is False
            and recovery.get("original_entries_unchanged") is True):
        try:
            recorded = datetime.fromisoformat(str(recovery.get("reconstructed_at") or ""))
            boundary = datetime.fromisoformat(str(recovery.get("completed_after") or ""))
            exited = datetime.fromisoformat(str(position.get("exit_at") or position.get("last_exit_at") or ""))
            valid_clock = (recorded.tzinfo is not None and boundary.tzinfo is not None
                           and exited.tzinfo is not None and recorded >= exited > boundary)
        except (ValueError, TypeError):
            valid_clock = False
        if valid_clock:
            row.update(exit_replay_contract=recovery["contract"],
                       exit_reconstructed_at=recovery["reconstructed_at"],
                       exit_simulation_replay=True, recovery_original_entries_unchanged=True)
    nontrade = position.get("nontrade_settlement")
    if (isinstance(nontrade, Mapping)
            and nontrade.get("contract") == "last_observed_trade_nonexecution_book_settlement_v1"
            and nontrade.get("simulated_fill") is False
            and nontrade.get("broker_fill") is False and nontrade.get("exchange_fill") is False):
        reference = nontrade.get("reference") if isinstance(nontrade.get("reference"), Mapping) else {}
        row.update({"nontrade_settlement_contract": nontrade["contract"],
                    "nontrade_settlement_shares": nontrade.get("quantity"),
                    "nontrade_accounting_at": nontrade.get("accounting_at"),
                    "nontrade_reference_observed_at": reference.get("reference_observed_at"),
                    "nontrade_reference_before_entry": nontrade.get("reference_before_simulated_entry"),
                    "nontrade_reference_time_unknown": reference.get("source_clock_basis") == "official_daily_close_last_trade_time_unknown",
                    "nontrade_assumed_exit_fee_twd": nontrade.get("assumed_exit_fee_and_tax_twd"),
                    "nontrade_settlement_net_pnl_twd": nontrade.get("net_pnl_twd")})
        realized_total = _finite_float(position.get("realized_net_pnl_twd"))
        estimated = _finite_float(nontrade.get("net_pnl_twd"))
        if realized_total is not None and estimated is not None:
            row["execution_realized_net_pnl_twd"] = realized_total - estimated
    completion = position.get("manual_entry_completion")
    if isinstance(completion, Mapping):
        row["entry_completion_contract"] = completion.get("contract")
        row["entry_completion_recorded_at"] = completion.get("recorded_at")
        row["entry_completion_broker_fill"] = bool(completion.get("broker_fill"))
    if bool(position.get("counterfactual_open_replay")):
        row["open_reconstructed_at"] = (
            position.get("open_reconstructed_at")
            or position.get("entry_at")
            or position.get("signal_at")
        )
    signed_shares = int(position.get("signed_shares") or 0)
    realized = _finite_float(position.get("realized_net_pnl_twd"))
    if realized is None and signed_shares == 0:
        realized = _finite_float(position.get("net_pnl_twd"))
    unrealized = (
        0.0
        if signed_shares == 0
        else _finite_float(position.get("last_complete_net_pnl_twd"))
    )
    if realized is not None:
        row["realized_net_pnl_twd"] = realized
    row["unrealized_net_pnl_twd"] = unrealized
    if realized is not None and unrealized is not None:
        reconciled_total = realized + unrealized
        row["reconciled_total_net_pnl_twd"] = reconciled_total
        raw_total = _finite_float(position.get("total_net_pnl_twd"))
        row["pnl_reconciliation_difference_twd"] = (
            None if raw_total is None else raw_total - reconciled_total
        )
    return row


def _summary_position(position: Mapping[str, Any]) -> dict[str, Any]:
    """Only fields used by snapshot counts, identity deduplication and settlement warnings."""
    if "nontrade_settlement" in position or "broker_first_execution" in position:
        return _safe_position(position)
    return {key: position[key] for key in (
        "position_id", "market", "session_date", "signed_shares", "requested_shares", "filled_shares",
    ) if key in position}


def _historical_positions(root: Path, session_date: str, *, markets: frozenset[str] | None = None,
                          summary_only: bool = False) -> list[dict[str, Any]]:
    """Load deterministic per-mode position snapshots for one prior session."""

    rows: list[dict[str, Any]] = []
    for directory in ("position_history", OVERNIGHT_POSITION_HISTORY_DIRNAME):
        session_root = root / directory / session_date
        if not session_root.is_dir():
            continue
        paths = (sorted(session_root.glob("*.json")) if markets is None else
                 [session_root / f"{market}.json" for market in sorted(markets)])
        for path in paths:
            if markets is not None and not path.is_file():
                continue
            # A full date-range query can touch hundreds of immutable snapshots.
            # Retaining every decoded graph in the generic object cache turns a
            # 203 MiB source tree into multiple GiB of long-lived Python objects.
            # Page responses and the compact position index own their caches;
            # these source documents are intentionally decoded one at a time.
            payload = _object(path, use_cache=False)
            if str(payload.get("session_date") or "") != session_date:
                continue
            for position in payload.get("positions") or ():
                if isinstance(position, Mapping):
                    if summary_only:
                        rows.append(_summary_position(position))
                        continue
                    rows.append(
                        _safe_position(
                            dict(position) | {"inventory_session_date": session_date}
                        )
                    )
    return rows


def _persistent_position_history_index_path(root: Path, *, market: str = "", session_date: str = "") -> Path | None:
    cache_root = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
    if not cache_root or not Path(cache_root).is_dir():
        return None
    identity = str(Path(root).resolve()) + ("\0market=" + market if market else "")
    if session_date:
        identity += "\0session=" + session_date
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    return Path(cache_root) / f"position-history-index-v1-{digest}.json.gz"


def _position_history_source_signature(
    root: Path,
    *, market: str = "", session_date: str = "", _record_dependency: bool = True,
) -> tuple[tuple[Path, tuple[str, int, int, int, int, int]], ...]:
    if market and not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", market):
        raise ValueError("invalid position archive market")
    if session_date and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", session_date):
        raise ValueError("invalid position archive session")
    prefix = str(root) + os.sep
    sources = sorted(
        path
        for directory in ("position_history", OVERNIGHT_POSITION_HISTORY_DIRNAME)
        for path in (Path(root) / directory).glob(
            f"{session_date or '*'}/{market or '*'}.json")
    )
    output: list[tuple[Path, tuple[str, int, int, int, int, int]]] = []
    for path in sources:
        absolute = str(path)
        if not absolute.startswith(prefix):
            raise OSError(f"position history source escaped root: {path}")
        stat = path.stat()
        output.append(
            (
                path,
                (absolute[len(prefix):], *metadata_signature(stat)),
            )
        )
    result = tuple(output)
    if _record_dependency:
        record_captured_paper_dependency(("position_inventory", str(root), market, session_date), result,
            lambda: _position_history_source_signature(root, market=market, session_date=session_date))
    return result


def _position_history_index(root: Path, *, market: str = "", session_date: str = "") -> _PositionHistoryIndex:
    """Return a compact, immutable locator index for archived positions.

    The UI sorts and filters on nine scalar fields; retaining all 45k wide
    position dictionaries wastes hundreds of MiB.  This index keeps only those
    scalars plus an exact file/row locator.  The selected page is rehydrated
    from at most the files that actually contribute visible rows.
    """

    resolved_root = Path(root).resolve()
    cache_key = (resolved_root, market) if market else resolved_root
    if session_date:
        cache_key = (resolved_root, market, session_date)
    # Cold all-mode history must not hold up an independent single-mode page.
    # The same source/mode still has exactly one builder and cache publisher.
    with _shared_query_lock(("position_history_index", cache_key)):
        inventory = _position_history_source_signature(resolved_root, market=market, session_date=session_date)
        signature = tuple(item[1] for item in inventory)
        cached = _POSITION_HISTORY_INDEX_CACHE.get(cache_key)
        if cached is not None and cached.source_signature == signature:
            return cached

        cache_path = _persistent_position_history_index_path(resolved_root, market=market, session_date=session_date)
        reusable: _PositionHistoryIndex | None = cached
        if reusable is None and cache_path is not None and cache_path.is_file():
            try:
                payload = json.loads(gzip.decompress(cache_path.read_bytes()))
                if (
                    not isinstance(payload, Mapping)
                    or int(payload.get("schema_version") or 0)
                    != _POSITION_HISTORY_INDEX_SCHEMA_VERSION
                    or str(payload.get("root") or "") != str(resolved_root)
                ):
                    raise ValueError("position history index contract mismatch")
                prior_signature = tuple(
                    tuple(item) for item in (payload.get("source_signature") or ())
                )
                prior_sources = tuple(payload.get("sources") or ())
                prior_groups = payload.get("per_source_entries") or ()
                if (
                    len(prior_signature) != len(prior_sources)
                    or len(prior_sources) != len(prior_groups)
                    or any(
                        str(prior_signature[index][0]) != prior_sources[index]
                        for index in range(len(prior_sources))
                    )
                ):
                    raise ValueError("position history source list mismatch")
                per_source_entries: list[tuple[_PositionHistoryEntry, ...]] = []
                for source_index, values_group in enumerate(prior_groups):
                    group = tuple(
                        _PositionHistoryEntry(
                            identity=str(values[0]),
                            source_index=int(values[1]),
                            row_index=int(values[2]),
                            session_date=sys.intern(str(values[3])),
                            market=sys.intern(str(values[4])),
                            symbol=sys.intern(str(values[5])),
                            name=str(values[6]),
                            signed_shares=int(values[7]),
                            target_weight=float(values[8]),
                        )
                        for values in values_group
                    )
                    if any(
                        entry.source_index != source_index or entry.row_index < 0
                        for entry in group
                    ):
                        raise ValueError("position history locator is outside source")
                    per_source_entries.append(group)
                deduplicated = {
                    entry.identity: entry
                    for group in per_source_entries
                    for entry in group
                }
                reusable = _PositionHistoryIndex(
                    prior_signature,
                    tuple(resolved_root / name for name in prior_sources),
                    tuple(deduplicated.values()),
                    tuple(per_source_entries),
                )
                if prior_signature == signature:
                    _POSITION_HISTORY_INDEX_CACHE[cache_key] = reusable
                    return reusable
            except (
                EOFError,
                OSError,
                TypeError,
                ValueError,
                KeyError,
                IndexError,
                gzip.BadGzipFile,
            ):
                reusable = None

        reusable_by_path = {}
        if reusable is not None:
            reusable_by_path = {
                old_signature[0]: (old_signature, reusable.per_source_entries[index])
                for index, old_signature in enumerate(reusable.source_signature)
            }

        sources = tuple(item[0] for item in inventory)
        per_source_entries = []
        deduplicated: dict[str, _PositionHistoryEntry] = {}
        raw_counts = []
        for source_index, path in enumerate(sources):
            old = reusable_by_path.get(signature[source_index][0])
            if old is not None and old[0] == signature[source_index]:
                previous_group = old[1]
                group = tuple(
                    entry
                    if entry.source_index == source_index
                    else _PositionHistoryEntry(
                        identity=entry.identity,
                        source_index=source_index,
                        row_index=entry.row_index,
                        session_date=entry.session_date,
                        market=entry.market,
                        symbol=entry.symbol,
                        name=entry.name,
                        signed_shares=entry.signed_shares,
                        target_weight=entry.target_weight,
                    )
                    for entry in previous_group
                )
            else:
                session_date = path.parent.name
                payload = _object(path, use_cache=False)
                if metadata_signature(path.stat()) != signature[source_index][1:]:
                    raise DashboardSnapshotChanged("position archive changed during indexing")
                raw_counts.append((signature[source_index], len(payload.get("positions") or ())))
                group_rows: list[_PositionHistoryEntry] = []
                if str(payload.get("session_date") or "") == session_date:
                    for row_index, position in enumerate(payload.get("positions") or ()):
                        if not isinstance(position, Mapping):
                            continue
                        market = str(position.get("market") or "")
                        symbol = str(position.get("symbol") or "")
                        identity = str(
                            position.get("position_id")
                            or f"{session_date}:{market}:{symbol}"
                        )
                        group_rows.append(_PositionHistoryEntry(
                            identity=identity,
                            source_index=source_index,
                            row_index=row_index,
                            session_date=sys.intern(session_date),
                            market=sys.intern(market),
                            symbol=sys.intern(symbol),
                            name=str(position.get("name") or ""),
                            signed_shares=int(position.get("signed_shares") or 0),
                            target_weight=_finite_float(position.get("target_weight")) or 0.0,
                        ))
                group = tuple(group_rows)
            per_source_entries.append(group)
            for entry in group:
                deduplicated[entry.identity] = entry
        result = _PositionHistoryIndex(
            signature,
            sources,
            tuple(deduplicated.values()),
            tuple(per_source_entries),
            tuple(raw_counts),
        )
        _POSITION_HISTORY_INDEX_CACHE[cache_key] = result

        if cache_path is not None:
            temporary = cache_path.with_name(
                f".{cache_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
            )
            try:
                encoded = json.dumps(
                    {
                        "schema_version": _POSITION_HISTORY_INDEX_SCHEMA_VERSION,
                        "root": str(resolved_root),
                        "source_signature": signature,
                        "sources": [str(path.relative_to(resolved_root)) for path in sources],
                        "per_source_entries": [
                            [
                                [
                                    entry.identity,
                                    entry.source_index,
                                    entry.row_index,
                                    entry.session_date,
                                    entry.market,
                                    entry.symbol,
                                    entry.name,
                                    entry.signed_shares,
                                    entry.target_weight,
                                ]
                                for entry in group
                            ]
                            for group in result.per_source_entries
                        ],
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                    allow_nan=False,
                ).encode("utf-8")
                compressed = gzip.compress(encoded, compresslevel=1)
                with temporary.open("xb") as handle:
                    handle.write(compressed)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.chmod(temporary, 0o600)
                os.replace(temporary, cache_path)
            except (OSError, TypeError, ValueError):
                try:
                    temporary.unlink(missing_ok=True)
                except OSError:
                    pass
        return result


def _rehydrate_position_entries(
    index: _PositionHistoryIndex,
    entries: list[_PositionHistoryEntry],
) -> dict[str, dict[str, Any]]:
    requested: dict[int, dict[int, str]] = {}
    for entry in entries:
        requested.setdefault(entry.source_index, {})[entry.row_index] = entry.identity
    output: dict[str, dict[str, Any]] = {}
    for source_index, rows in requested.items():
        path = index.sources[source_index]
        payload = _object(path, use_cache=False)
        positions = payload.get("positions") or ()
        for row_index, identity in rows.items():
            if row_index >= len(positions) or not isinstance(
                positions[row_index], Mapping
            ):
                raise OSError(f"position history index changed while reading: {path}")
            source = positions[row_index]
            observed_identity = str(
                source.get("position_id")
                or f"{path.parent.name}:{source.get('market') or ''}:{source.get('symbol') or ''}"
            )
            if observed_identity != identity:
                raise OSError(f"position history index changed while reading: {path}")
            output[identity] = _safe_position(
                dict(source) | {"inventory_session_date": path.parent.name}
            )
    return output


def _historical_position_count(root: Path) -> int:
    """Count archived positions while decoding only new or changed snapshots."""

    history_root = Path(root) / "position_history"
    paths = sorted(history_root.glob("*/*.json"))
    index = _POSITION_HISTORY_INDEX_CACHE.get(Path(root).resolve())
    measured = dict(index.raw_counts) if index is not None else {}
    cache_root = str(os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV) or "").strip()
    cache_path: Path | None = None
    retained: Mapping[str, Any] = {}
    if cache_root and Path(cache_root).is_dir():
        digest = hashlib.sha256(str(history_root.resolve()).encode("utf-8")).hexdigest()
        cache_path = Path(cache_root) / f"historical-position-count-v1-{digest}.json"
        try:
            payload = json.loads(cache_path.read_bytes())
            if (
                isinstance(payload, Mapping)
                and int(payload.get("schema_version") or 0) == 1
                and str(payload.get("root") or "") == str(history_root.resolve())
            ):
                raw_entries = payload.get("entries")
                if isinstance(raw_entries, Mapping):
                    retained = raw_entries
        except (OSError, TypeError, ValueError, json.JSONDecodeError):
            pass

    entries: dict[str, dict[str, int]] = {}
    total = 0
    changed = len(retained) != len(paths)
    for path in paths:
        stat = path.stat()
        relative = str(path.relative_to(history_root))
        cached = retained.get(relative)
        try:
            cached_matches = bool(
                isinstance(cached, Mapping)
                and int(cached.get("device") or -1) == stat.st_dev
                and int(cached.get("inode") or -1) == stat.st_ino
                and int(cached.get("size") or -1) == stat.st_size
                and int(cached.get("modified_ns") or -1) == stat.st_mtime_ns
                and int(cached.get("changed_ns") or -1) == stat.st_ctime_ns
                and type(cached.get("count")) is int and cached["count"] >= 0
            )
        except (TypeError, ValueError):
            cached_matches = False
        if cached_matches and isinstance(cached, Mapping):
            count = int(cached["count"])
        else:
            # Never count overnight archives or unique IDs in place of raw day rows.
            source = (str(Path("position_history") / relative), *metadata_signature(stat))
            if source in measured:
                count = measured[source]
            else:
                count = len((_object(path).get("positions") or ()))
            changed = True
        entries[relative] = {
            "device": stat.st_dev,
            "inode": stat.st_ino,
            "size": stat.st_size,
            "modified_ns": stat.st_mtime_ns,
            "changed_ns": stat.st_ctime_ns,
            "count": count,
        }
        total += count

    if cache_path is not None and changed:
        temporary = cache_path.with_name(
            f".{cache_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        try:
            temporary.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "root": str(history_root.resolve()),
                        "entries": entries,
                        "count": total,
                    },
                    separators=(",", ":"),
                )
                + "\n",
                encoding="utf-8",
            )
            os.chmod(temporary, 0o600)
            os.replace(temporary, cache_path)
        except OSError:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
    return total


class DashboardSnapshotChanged(OSError):
    """A snapshot crossed an incomplete/replaced engine commit; retry a new view."""


def _require_snapshot_commit(state, status, receipt) -> tuple:
    from stockagent.live.tw_day_trade_service_sync import require_paper_commit_identity, PaperReadChanged
    try:
        return require_paper_commit_identity(state, status, receipt)
    except PaperReadChanged as exc:
        raise DashboardSnapshotChanged(str(exc)) from exc


def _snapshot_input_generations(paths: tuple[Path, ...]) -> tuple:
    generations = []
    for path in paths:
        try:
            generations.append(metadata_signature(path.stat()))
        except FileNotFoundError:
            generations.append(None)
    return tuple(generations)


def _capture_committed_snapshot_inputs_once(root: Path) -> tuple[dict, dict, dict]:
    from stockagent.live.tw_day_trade_service_sync import capture_committed_paper_inputs_once, PaperReadChanged
    try:
        return capture_committed_paper_inputs_once(root)
    except PaperReadChanged as exc:
        raise DashboardSnapshotChanged(str(exc)) from exc


def _capture_committed_snapshot_inputs(root: Path) -> tuple[dict, dict, dict]:
    from stockagent.live.tw_day_trade_service_sync import capture_committed_paper_inputs
    return capture_committed_paper_inputs(root, capture_once=_capture_committed_snapshot_inputs_once)


def _ordered_latest_minute_values(
    latest: Mapping[tuple[str, str], Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Use the latest appended revision at each key, ordered by market clock."""
    return [dict(row) for (_key, row) in sorted(
        latest.items(), key=lambda item: (item[0][1], item[0][0]))]


def _opening_latency_diagnostics(root, day, markets, opening_rows):
    malformed = sum(row == {_OPENING_CORRUPT_LINE: True} for row in opening_rows)
    attempts = [row for row in opening_rows if row != {_OPENING_CORRUPT_LINE: True}] if malformed else opening_rows
    summary = _opening_signal_latency_summary(
        [*attempts, *_tail(root / "latency.jsonl", 2_000)],
        expected_markets=markets, session_date=day,
    )
    summary["integrity"] = {
        "state": "partial_corrupt" if malformed else "window_readable",
        "scope": "last_physical_lines", "maximum_lines": 10_000, "malformed_lines": malformed,
    }
    if malformed:
        # Corrupt physical rows can invalidate extrema, mode coverage and
        # the SLO. Keep individually decoded facts, but do not assert success.
        for aggregate in [summary, *summary.get("trend", [])]:
            aggregate.update(complete=False, ledger_complete=False,
                final_ledger_ms=None, first_signal_goal_met=None,
                all_modes_goal_met=None, all_ledgers_goal_met=None)
        summary["change_vs_previous_ms"] = None
    return summary


def dashboard_opening_diagnostics(state_dir: Path, day: str, markets: list[str], *,
                                  publish_catalog=False, dated_slot=False, lookup_only=False):
    """Observe exact diagnostic sources independently of the financial commit.

    The maintenance owner also covers dates of retained accounts. The source
    generation, day and complete roster must match even on a dated cache hit.
    """
    root = Path(state_dir).resolve()
    files = (root / "opening_signal_latency.jsonl", root / "latency.jsonl")
    contract = "dashboard_opening_diagnostics_v1"
    slot = _opening_tail_projection_path(files[0], 10_000, contract=contract)
    owner_slot = _event_catalog_path(root / "orders.jsonl").with_name("opening-diagnostics.v1")
    if dated_slot:
        if datetime_date.fromisoformat(day).isoformat() != day:
            raise ValueError("expected an ISO session date")
        owner_slot = owner_slot.with_name(f"opening-diagnostics-{day}.v1")
    if owner_slot.parent.is_symlink():
        if publish_catalog:
            raise ValueError("invalid diagnostic catalog parent")
        owner_slot = None
    roster = sorted(set(markets))
    maximum = 4 * 1024**2
    with _shared_query_lock((contract, root)):
        signatures = _snapshot_input_generations(files)
        key = [contract, str(root), day, roster, [list(value) if value else None for value in signatures]]
        if publish_catalog and not all(sig is not None and sig[2] > 0 for sig in signatures):
            return None  # absent inputs are not a verified closed-session window
        for candidate in ((owner_slot,) if publish_catalog else (slot,owner_slot)):
            if candidate is None:
                continue
            try:
                fd = os.open(candidate, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                with os.fdopen(fd, "rb") as stream:
                    info = os.fstat(fd)
                    if not stat_module.S_ISREG(info.st_mode) or not 0 < info.st_size <= maximum:
                        raise ValueError("invalid diagnostic read model")
                    checksum, _, body = stream.read(maximum + 1).partition(b"\n")
                    if (len(checksum) + 1 + len(body) != info.st_size
                            or _tail_file_signature(info) != _tail_file_signature(os.fstat(fd))
                            or _tail_file_signature(info) != _tail_file_signature(candidate.lstat())
                            or checksum != hashlib.sha256(body).hexdigest().encode("ascii")):
                        raise ValueError("invalid diagnostic read-model checksum")
                value, summary = private_json.loads(body)
                if (value == key and isinstance(summary, dict)
                        and type(summary["integrity"]["malformed_lines"]) is int
                        and _snapshot_input_generations(files) == signatures):
                    return day, roster, summary
            except (OSError, KeyError, TypeError, ValueError, RecursionError):
                pass
        if lookup_only:
            return None
        if publish_catalog:
            # The producer is certifying a single observed window, NOT claiming
            # append ancestry. Read its physical last 10,000 lines from source;
            # unrelated older bytes and application caches cannot affect it.
            opening = _read_jsonl_tail(files[0], 10_000, signatures[0][2], None,
                                       _decode_opening_latency_row_for_dashboard)
        else:
            opening = dashboard_opening_attempt_rows(root)
        summary = _opening_latency_diagnostics(root, day, roster, opening)
        if _snapshot_input_generations(files) != signatures:
            return None
        target = owner_slot if publish_catalog else slot
        if target is not None:
            try:
                body = json.dumps([key, summary], ensure_ascii=False,
                                  separators=(",", ":")).encode("utf-8")
                if len(body) + 65 <= maximum:
                    packet = hashlib.sha256(body).hexdigest().encode("ascii") + b"\n" + body
                    if publish_catalog:
                        from downloader.artifact_io import atomic_write_bytes
                        atomic_write_bytes(target, packet, durable=True, mode=0o600)
                    else:
                        _atomic_private_bytes(target,packet)
                elif publish_catalog:
                    raise ValueError("diagnostic source model exceeds readback limit")
            except (OSError, TypeError, ValueError, RecursionError):
                if publish_catalog:
                    raise
        return day, roster, summary


def dated_opening_diagnostics(root: Path, day: str, markets):
    """Pre-commit lookup only. A miss keeps the normal physical window fallback."""
    if not (isinstance(day, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", day)
            and isinstance(markets, list) and markets and all(type(m) is str for m in markets)):
        return None
    for dated in (True, False):
        value = dashboard_opening_diagnostics(root, day, markets, dated_slot=dated, lookup_only=True)
        if value is not None:
            return value
    return None


def _inventory_reconciliation(mark, ledger, *, session, signal, revision):
    """Describe both clocks without substituting later state into the historical mark."""
    if (not isinstance(mark, Mapping) or not isinstance(ledger, Mapping)
            or not signal or ledger.get("signal_id") != signal
            or mark.get("session_date") != session or ledger.get("session_date") != session
            or type(revision) is not int or revision < 1):
        return None
    minute, observed = mark.get("minute"), ledger.get("last_mark_at")
    recorded, opened = mark.get("open_position_count"), ledger.get("open_position_count")
    if (not _is_taipei_session_date(minute, session) or recorded == opened
            or any(type(n) is not int or n < 0 for n in (recorded, opened))):
        return None
    try:
        cut, current = _timestamp(minute), _timestamp(observed)
    except (TypeError, ValueError, OverflowError):
        return None
    positions = ledger.get("positions")
    if current < cut or not isinstance(positions, Mapping):
        return None
    held = same_time = 0
    for position in positions.values():
        if not isinstance(position, Mapping) or type(position.get("signed_shares")) is not int:
            return None
        if position["signed_shares"]:
            held += 1
            continue
        receipt = position.get("terminal_close_receipt")
        if (position.get("exit_reason") != "13_30_unlimited_close_paper_settlement"
                or not isinstance(receipt, Mapping) or receipt.get("broker_fill") is not False
                or position.get("exit_exchange_at") or position.get("exchange_match_at")
                or position.get("broker_fill")):
            continue
        try:
            if _timestamp(position.get("exit_at")) == cut:
                same_time += 1
        except (TypeError, ValueError, OverflowError):
            continue
    if held != opened:
        return None
    return {
        "contract": "paper_mark_and_current_inventory_v1",
        "session_date": session, "mark_at": cut.astimezone(TAIPEI).isoformat(),
        "mark_count": recorded, "mark_stale": bool(mark.get("valuation_stale") or mark.get("stale_position_count")),
        "ledger_mark_at": current.astimezone(TAIPEI).isoformat(), "ledger_count": held,
        "ledger_revision": revision, "same_time_paper_exits": same_time,
        "count_difference_matches": bool(same_time and recorded - held == same_time),
    }


def build_dashboard_snapshot(
    *,
    state_dir: Path,
    preopen_readiness_path: Path | None = None,
    discord_service_status_path: Path | None = None,
    session_date: str | None = None,
    now: datetime | None = None,
    max_source_age_seconds: float = DEFAULT_MAX_SOURCE_AGE_SECONDS,
    maximum_signal_rows: int = 0,
    maximum_event_rows: int = 2_000,
    maximum_mark_rows: int = 4_000,
    include_position_rows: bool = True,
    include_order_fill_rows: bool = True,
    include_ledger_session_dates: bool = True,
    unattended_guardian_path: Path = DEFAULT_UNATTENDED_GUARDIAN_PATH,
    discord_markets_field: str = "day_trade_markets",
    discord_engine_revision_field: str = "engine_state_revision",
    require_committed_revision: bool = False,
    captured_commit_as_of: bool = False,
    _opening_attempt_rows: list[dict[str, Any]] | None = None,
    _opening_diagnostics=None,
) -> dict[str, Any]:
    root = Path(state_dir)

    # Discord owns this diagnostic journal independently of the paper commit.
    # Snapshot it once before the financial consistency window: appends after
    # this observation must not trigger another full-prefix verification while
    # financial state is being assembled. The tail's generation-verified
    # cache never treats inode/size growth alone as proof of append ancestry.
    opening_attempt_rows = _opening_attempt_rows
    if session_date and _opening_diagnostics is None and opening_attempt_rows is None:
        receipt = load_service_sync(root)
        if receipt:
            _opening_diagnostics = dated_opening_diagnostics(
                root, session_date, receipt.get("enabled_markets"))
    if _opening_diagnostics is None and opening_attempt_rows is None:
        opening_attempt_rows = dashboard_opening_attempt_rows(root)
    # Interactive views must not stamp a committed revision onto a mixture of
    # individually atomic files. Legacy forensic/report readers may still ask
    # for the explicitly stale diagnostic view. This guard reads only compact
    # receipts/metadata; it neither locks the executor nor reparses state twice.
    commit_paths = (root / "state.json", root / "status.json") + (
        (Path(preopen_readiness_path),) if preopen_readiness_path is not None else ())
    captured = bool(require_committed_revision and captured_commit_as_of)
    if captured:
        try:
            commit_receipt, state, status = _capture_committed_snapshot_inputs(root)
        except _CapturedSnapshotUnsupported:
            captured = False
    if captured:
        # State/status are pinned by their open descriptors; preopen remains a
        # separately-owned pathname and must stay unchanged across projection.
        checked_paths = commit_paths[2:]
        commit_generations = _snapshot_input_generations(checked_paths)
    else:
        commit_receipt = load_service_sync(root) if require_committed_revision else None
        checked_paths = commit_paths
        commit_generations = _snapshot_input_generations(checked_paths) if require_committed_revision else ()
        state = _object(root / "state.json")
        status = _object(root / "status.json")
    commit_identity = (
        _require_snapshot_commit(state, status, commit_receipt)
        if require_committed_revision else None)
    journal_generations = (commit_receipt.get("journal_generations")
                           if isinstance(commit_receipt, Mapping) else None)
    compact_journal_names = (("marks.jsonl", "benchmark_marks.jsonl", "events.jsonl")
        if captured and not include_ledger_session_dates and not include_order_fill_rows
        and maximum_signal_rows == 0 else None)
    if journal_generations is not None and compact_journal_names is not None:
        journal_generations = scoped_paper_journal_generations(journal_generations, compact_journal_names)

    def current_journal_generations():
        return (paper_journal_generations(root, names=compact_journal_names)
                if compact_journal_names is not None else paper_journal_generations(root))

    if (require_committed_revision and journal_generations is not None
            and current_journal_generations() != journal_generations):
        raise DashboardSnapshotChanged("paper journals are ahead of the committed snapshot")
    observed = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    resolved_discord_status_path = (
        Path(discord_service_status_path)
        if discord_service_status_path is not None
        else (
            Path(preopen_readiness_path).with_name(DISCORD_SERVICE_STATUS_FILENAME)
            if preopen_readiness_path is not None
            else None
        )
    )
    service_sync = build_dashboard_revision(
        state_dir=root,
        discord_service_status_path=resolved_discord_status_path,
        discord_markets_field=discord_markets_field,
        discord_engine_revision_field=discord_engine_revision_field,
        now=observed,
        _engine_receipt=commit_receipt if captured else None,
    )
    if require_committed_revision and (
        service_sync.get("state_revision") != commit_identity[1]
        or service_sync.get("content_revision") != commit_identity[2]
        or service_sync.get("engine_generation") != hashlib.sha256(
            ("public_paper_engine_v1:" + commit_identity[0]).encode()).hexdigest()[:32]
    ):
        raise DashboardSnapshotChanged("dashboard commit changed before snapshot projection")
    session_rollover_time = (
        datetime_time(13, 0)
        if discord_markets_field == "overnight_markets"
        else TW_DAY_TRADE_DASHBOARD_ROLLOVER
    )
    unattended_guardian = _unattended_guardian_status(
        path=Path(unattended_guardian_path), observed=observed
    )
    available_session_dates = _available_session_dates(
        root=root,
        state=state,
        observed=observed,
        include_ledger_dates=include_ledger_session_dates,
        include_benchmark_history_dates=include_ledger_session_dates,
        include_preopen_session=discord_markets_field
        in {"day_trade_markets", "overnight_markets"},
        session_rollover_time=session_rollover_time,
    )
    if (not include_ledger_session_dates and session_date and session_date not in available_session_dates
            and _qualified_chart_date(root, session_date, today=observed.astimezone(TAIPEI).date())):
        # A valuation-only date need not have any execution/position archive.
        # Validate just its source, not every journal since January.
        available_session_dates = sorted([*available_session_dates,session_date],reverse=True)
    clock_session = service_sync.get("session_clock", {}).get("display_session_date")
    selected_session_date = _select_session_date(
        session_date
        or (clock_session if clock_session in available_session_dates else None),
        available_session_dates,
    )
    local_observed = observed.astimezone(TAIPEI)
    current_view = selected_session_date == local_observed.date().isoformat()
    selected_observed = (
        observed
        if current_view
        else datetime.combine(
            datetime_date.fromisoformat(selected_session_date),
            datetime_time(13, 30),
            tzinfo=TAIPEI,
        )
    )
    commit_updated_at = status.get("updated_at")
    commit_updated = _timestamp(commit_updated_at)
    commit_age = max(0.0, (observed - commit_updated).total_seconds())
    state_revision = int(state.get("state_revision") or 0)
    status_revision = int(status.get("state_revision") or 0)
    engine_receipt = commit_receipt if captured else load_service_sync(root)
    sync_revision = int((engine_receipt or {}).get("state_revision") or 0)
    state_run_id = str(state.get("engine_run_id") or "")
    status_run_id = str(status.get("engine_run_id") or "")
    sync_run_id = str((engine_receipt or {}).get("engine_run_id") or "")
    committed_identity_present = bool(
        state_revision or status_revision or state_run_id or status_run_id
    )
    heartbeat_matches_commit = bool(
        state_revision > 0
        and state_revision == status_revision == sync_revision
        and state_run_id
        and state_run_id == status_run_id == sync_run_id
    )
    heartbeat_at = (engine_receipt or {}).get("heartbeat_at") or (
        engine_receipt or {}
    ).get("published_at")
    heartbeat_age = (
        age_seconds(heartbeat_at, now=observed) if heartbeat_matches_commit else None
    )
    source_updated_at = heartbeat_at if heartbeat_age is not None else commit_updated_at
    source_age = heartbeat_age if heartbeat_age is not None else commit_age
    health = str(status.get("health") or "unknown")
    if (
        source_age > float(max_source_age_seconds)
        or (committed_identity_present and not heartbeat_matches_commit)
    ):
        health = "stale"
    benchmark_history = (
        _benchmark_history_index(root)
        if include_ledger_session_dates
        else _empty_benchmark_history_index()
    )
    benchmark_origins = benchmark_history.origins
    benchmark_history_marks = [
        dict(row)
        for row in benchmark_history.marks_by_session.get(selected_session_date, ())
    ]

    modes: list[dict[str, Any]] = []
    positions: list[dict[str, Any]] = []
    configured_markets = state.get("enabled_markets")
    has_enabled_market_contract = isinstance(configured_markets, list)
    enabled_markets = {str(market) for market in (configured_markets or ())}
    project_position = _safe_position if include_position_rows else _summary_position
    for market, raw_mode in (state.get("modes") or {}).items():
        if has_enabled_market_contract and str(market) not in enabled_markets:
            continue
        mode = dict(raw_mode) if isinstance(raw_mode, Mapping) else {}
        return_fraction, return_pct = _capital_return(
            mode.get("initial_capital_twd"), mode.get("total_equity_twd")
        )
        mode_positions = [
            project_position(item)
            for item in (mode.get("positions") or {}).values()
            if isinstance(item, Mapping)
        ]
        position_requested_shares = sum(
            int(item.get("requested_shares") or item.get("filled_shares") or 0)
            for item in mode_positions
        )
        position_filled_shares = sum(
            int(item.get("filled_shares") or 0) for item in mode_positions
        )
        recorded_requested_shares = mode.get("entry_requested_shares")
        recorded_filled_shares = mode.get("entry_filled_shares")
        recorded_unfilled_shares = mode.get("entry_unfilled_shares")
        entry_requested_shares = int(
            position_requested_shares
            if recorded_requested_shares is None
            else recorded_requested_shares
        )
        entry_filled_shares = int(
            position_filled_shares
            if recorded_filled_shares is None
            else recorded_filled_shares
        )
        entry_unfilled_shares = int(
            max(0, entry_requested_shares - entry_filled_shares)
            if recorded_unfilled_shares is None
            else recorded_unfilled_shares
        )
        entry_fill_outcome = mode.get("entry_fill_outcome") or (
            "partial"
            if entry_filled_shares and entry_unfilled_shares
            else "filled"
            if entry_filled_shares
            else "pending"
        )
        positions.extend(mode_positions)
        modes.append(
            {
                "market": market,
                "label": mode.get("label"),
                "signal_market": mode.get("signal_market") or market,
                "price_limit_offset_ticks": mode.get("price_limit_offset_ticks", 0),
                "bracket_price_policy": mode.get("bracket_price_policy"),
                "fill_guaranteed": bool(mode.get("fill_guaranteed", False)),
                # Preserve the currently deployed execution contract before a
                # historical session view below restores the contract recorded
                # by that session's immutable signal event.  The dashboard must
                # show both facts instead of making a legacy replay look like
                # the active policy (or rewriting it as though it had used the
                # active policy).
                "configured_entry_fill_policy": (
                    mode.get("configured_entry_fill_policy")
                    or mode.get("entry_fill_policy")
                ),
                "configured_entry_price_offset_ticks": mode.get(
                    "entry_price_offset_ticks", 0
                ),
                "configured_entry_fill_is_synthetic": bool(
                    mode.get("entry_fill_is_synthetic", False)
                ),
                "entry_fill_policy": mode.get("entry_fill_policy"),
                "entry_price_offset_ticks": mode.get("entry_price_offset_ticks", 0),
                "entry_fill_is_synthetic": bool(
                    mode.get("entry_fill_is_synthetic", False)
                ),
                "entry_best_quote_fill_count": int(
                    mode.get("entry_best_quote_fill_count") or 0
                ),
                "entry_synthetic_fallback_fill_count": int(
                    mode.get("entry_synthetic_fallback_fill_count") or 0
                ),
                "entry_0901_vwap_fill_count": int(
                    mode.get("entry_0901_vwap_fill_count") or 0
                ),
                "entry_0901_close_fill_count": int(
                    mode.get("entry_0901_close_fill_count") or 0
                ),
                "entry_0901_minute_price_fill_count": int(
                    mode.get("entry_0901_minute_price_fill_count")
                    or mode.get("entry_0901_vwap_fill_count")
                    or 0
                ),
                "engine_status": mode.get("engine_status"),
                "model_adapter": mode.get("model_adapter"),
                "model_trained_for_overnight": mode.get(
                    "model_trained_for_overnight"
                ),
                "checkpoint_ready": mode.get("checkpoint_ready"),
                "readiness_error": mode.get("readiness_error"),
                "checkpoint_path": mode.get("checkpoint_path"),
                "checkpoint_fingerprint": mode.get("checkpoint_fingerprint"),
                "config_path": mode.get("config_path"),
                "config_fingerprint": mode.get("config_fingerprint"),
                "live_output_dir": mode.get("live_output_dir"),
                "target_weights_path": mode.get("target_weights_path"),
                "target_positions_path": mode.get("target_positions_path"),
                "executed_positions_path": mode.get("executed_positions_path"),
                "target_symbol_count": mode.get("target_symbol_count"),
                "target_risk": mode.get("target_risk") or {},
                "session_date": mode.get("session_date"),
                "signal_id": mode.get("signal_id"),
                "signal_at": mode.get("signal_at"),
                "source_signal_at": mode.get("source_signal_at"),
                "open_reconstructed_at": (
                    (mode.get("open_reconstructed_at") or mode.get("signal_at"))
                    if bool(mode.get("counterfactual_open_replay", False))
                    else None
                ),
                "feature_cutoff_date": mode.get("feature_cutoff_date"),
                "signal_counts": mode.get("signal_counts") or {},
                "day_trade_signal_update_policy": mode.get("day_trade_signal_update_policy"),
                "opening_signal_revision": mode.get("opening_signal_revision") or {},
                "inventory_rebalance": mode.get("inventory_rebalance"),
                "signal_reason_counts": mode.get("signal_reason_counts") or {},
                "entry_price_guard_contract": mode.get("entry_price_guard_contract"),
                "configured_entry_price_guard_contract": mode.get("configured_entry_price_guard_contract"),
                "entry_price_guard_rejection_counts": mode.get("entry_price_guard_rejection_counts") or {},
                "entry_price_guard_skipped_shares": int(mode.get("entry_price_guard_skipped_shares") or 0),
                "entry_fill_count": int(
                    len(mode_positions)
                    if mode.get("entry_fill_count") is None
                    else mode.get("entry_fill_count")
                ),
                "entry_requested_shares": entry_requested_shares,
                "entry_filled_shares": entry_filled_shares,
                "entry_unfilled_shares": entry_unfilled_shares,
                "intraday_contract": mode.get("intraday_contract"),
                "configured_intraday_contract": mode.get(
                    "configured_intraday_contract"
                ),
                "pending_entry_shares": mode.get("pending_entry_shares", 0),
                "pending_entry_reason_counts": mode.get(
                    "pending_entry_reason_counts"
                ) or {},
                "manual_close_settlement": mode.get("manual_close_settlement"),
                "closing_auction_pending_count": mode.get(
                    "closing_auction_pending_count", 0
                ),
                "margin_exception_count": mode.get("margin_exception_count", 0),
                "unresolved_exit_count": mode.get("unresolved_exit_count", 0),
                "entry_fill_outcome": entry_fill_outcome,
                "initial_capital_twd": mode.get("initial_capital_twd"),
                "total_equity_twd": mode.get("total_equity_twd"),
                "last_mark_at": mode.get("last_mark_at"),
                "valuation_stale": mode.get("valuation_stale", False),
                "return_fraction": return_fraction,
                "return_pct": return_pct,
                "cumulative_realized_net_pnl_twd": mode.get(
                    "cumulative_realized_net_pnl_twd"
                ),
                "cumulative_nontrade_settlement_net_pnl_twd": mode.get("cumulative_nontrade_settlement_net_pnl_twd"),
                "nontrade_settlement_count": mode.get("nontrade_settlement_count", 0),
                "nontrade_settlement_shares": mode.get("nontrade_settlement_shares", 0),
                "cumulative_commission_rebate_accrued_twd": mode.get(
                    "cumulative_commission_rebate_accrued_twd"
                ),
                "open_net_liquidation_pnl_twd": mode.get(
                    "open_net_liquidation_pnl_twd"
                ),
                "open_position_count": mode.get("open_position_count", 0),
                "stale_position_count": mode.get("stale_position_count", 0),
                "indicative_valuation_position_count": mode.get("indicative_valuation_position_count", 0),
                "entry_completed_at": mode.get("entry_completed_at"),
                "exit_limit_submitted_at": mode.get("exit_limit_submitted_at"),
                "force_exit_started_at": mode.get("force_exit_started_at"),
                "closing_auction_submitted_at": mode.get(
                    "closing_auction_submitted_at"
                ),
                "closing_auction_settled_at": mode.get("closing_auction_settled_at"),
                "residual_conversion_completed_at": mode.get(
                    "residual_conversion_completed_at"
                ),
                "force_exit_failures": mode.get("force_exit_failures", 0),
                "terminal_flatten_count": mode.get("terminal_flatten_count", 0),
                "terminal_close_contract": mode.get("terminal_close_contract"),
                "configured_terminal_close_contract": mode.get("configured_terminal_close_contract"),
                "terminal_flatten_degraded_count": mode.get(
                    "terminal_flatten_degraded_count", 0
                ),
                "eligibility_coverage": mode.get("eligibility_coverage") or {},
                "current_eligibility_coverage": mode.get("current_eligibility_coverage")
                or {},
                "simulation_replay": bool(mode.get("simulation_replay", False)),
                "provisional_minute_source_coverage": bool(mode.get("simulation_replay")
                    and mode.get("provisional_minute_source_coverage")),
                "cumulative_provisional_minute_source_coverage": (
                    mode.get("cumulative_provisional_minute_source_coverage") is True
                ),
                "provisional_history_from": mode.get("provisional_history_from"),
                "replay_basis": mode.get("replay_basis"),
                "replay_source": mode.get("replay_source"),
                "counterfactual_open_replay": bool(
                    mode.get("counterfactual_open_replay", False)
                ),
                "entry_fill_contract": mode.get("entry_fill_contract"),
                "entry_liquidity_assumption": mode.get("entry_liquidity_assumption"),
                "position_count": len(mode_positions),
            }
        )

    benchmarks: list[dict[str, Any]] = []
    for benchmark_id, raw_benchmark in (state.get("benchmarks") or {}).items():
        if not isinstance(raw_benchmark, Mapping):
            continue
        benchmark_origin = benchmark_origins.get(str(benchmark_id))
        benchmark = _rebase_live_benchmark(
            raw_benchmark,
            benchmark_origin,
        )
        if _finite_float(benchmark.get("daily_return_pct")) is None:
            is_tx = str(benchmark.get("instrument_type") or "") == (
                "continuous_long_future"
            )
            retained_close = _previous_benchmark_close(
                benchmark_history,
                benchmark_id=str(benchmark_id),
                session_date=selected_session_date,
                contract_code=(
                    str(benchmark.get("contract_code") or "") if is_tx else None
                ),
            )
            if is_tx:
                origin_contract = str(
                    (benchmark_origin or {}).get("latest_completed_contract_code") or ""
                ).upper()
                current_contract = str(benchmark.get("contract_code") or "").upper()
                origin_close_date = str(
                    (benchmark_origin or {}).get("latest_completed_close_date") or ""
                )
                use_origin_close = (
                    origin_contract == current_contract
                    and bool(origin_close_date)
                    and origin_close_date < selected_session_date
                )
                daily_reference = (
                    _finite_float(
                        (benchmark_origin or {}).get("latest_completed_close")
                    )
                    if use_origin_close
                    else _finite_float((retained_close or {}).get("last_mark_price"))
                )
                previous_close_source = str(
                    (benchmark_origin or {}).get("latest_completed_close_source")
                    if use_origin_close
                    else "retained_receipt_backed_same_contract_close"
                )
            else:
                daily_reference = _finite_float(
                    benchmark.get("current_session_reference_price")
                ) or _finite_float((retained_close or {}).get("last_mark_price"))
                previous_close_source = str(
                    benchmark.get("previous_official_close_source")
                    or "retained_official_total_return_close"
                )
            daily_fraction, daily_pct = previous_close_return(
                benchmark.get("last_mark_price"),
                daily_reference,
            )
            benchmark.update(
                {
                    "daily_return_fraction": daily_fraction,
                    "daily_return_pct": daily_pct,
                    "daily_return_basis": DAILY_RETURN_BASIS_PREVIOUS_CLOSE,
                    "daily_return_reference_price": daily_reference,
                    "daily_return_previous_close": daily_reference,
                    "daily_return_previous_close_date": (
                        (
                            origin_close_date
                            if is_tx and use_origin_close
                            else (retained_close or {}).get("session_date")
                        )
                        or benchmark.get("previous_official_close_date")
                    ),
                    "daily_return_previous_close_source": previous_close_source,
                }
            )
        if str(benchmark.get("instrument_type") or "") == "continuous_long_future":
            current_notional = fully_collateralized_futures_notional(
                benchmark.get("last_mark_price"),
                benchmark.get("multiplier_twd_per_point") or 200.0,
            )
            benchmark.update(
                {
                    "capital_basis": TX_FULLY_COLLATERALIZED_CAPITAL_BASIS,
                    "current_contract_notional_twd": current_notional,
                    "fully_collateralized_account_equity_twd": current_notional,
                    "collateral_coverage_ratio": (
                        1.0 if current_notional is not None else None
                    ),
                    "maximum_leverage": 1.0,
                    "tracking_costs_excluded_from_return": True,
                }
            )
        return_fraction, return_pct = _capital_return(
            benchmark.get("initial_capital_twd"), benchmark.get("total_equity_twd")
        )
        benchmark["benchmark_id"] = str(benchmark.get("benchmark_id") or benchmark_id)
        benchmark["return_fraction"] = return_fraction
        benchmark["return_pct"] = return_pct
        benchmarks.append(benchmark)

    def current(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [
            row
            for row in rows
            if not row.get("session_date")
            or str(row.get("session_date")) == selected_session_date
        ]

    def current_event(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [
            row
            for row in rows
            if str(row.get("session_date") or "") == selected_session_date
            or _is_taipei_session_date(row.get("recorded_at"), selected_session_date)
        ]

    def observed_on_selected_date(
        rows: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        return [
            row
            for row in rows
            if _is_taipei_session_date(row.get("recorded_at"), selected_session_date)
            or (
                not row.get("recorded_at")
                and str(row.get("session_date") or "") == selected_session_date
            )
        ]

    state_session_dates = {
        str(raw_mode.get("session_date") or "")[:10]
        for raw_mode in (state.get("modes") or {}).values()
        if isinstance(raw_mode, Mapping) and raw_mode.get("session_date")
    }
    use_contiguous_tail = (
        not include_ledger_session_dates
        and selected_session_date in state_session_dates
    )

    def selected_session_rows(
        filename: str,
        maximum_rows: int,
        *,
        recorded_at_fallback: bool = False,
    ) -> list[dict[str, Any]]:
        path = root / filename
        if use_contiguous_tail:
            return _latest_contiguous_session_rows(
                path,
                selected_session_date,
                maximum_rows,
                recorded_at_fallback=recorded_at_fallback,
            )
        return _tail_for_session(
            path,
            maximum_rows,
            selected_session_date,
            recorded_at_fallback=recorded_at_fallback,
        )

    def session_facts(filename: str) -> list[dict[str, Any]]:
        # Rendering limits cannot limit the evidence used for account balances,
        # execution completion, or minute coverage. Read only this session's
        # indexed spans, including fragments appended by later account imports.
        rows = _tail_for_session(
            root / filename, None, selected_session_date,
            recorded_at_fallback=True,
        )
        return [
            row for row in rows
            if not has_enabled_market_contract
            or not row.get("market")
            or str(row["market"]) in enabled_markets
        ]

    signals = current(_tail(root / "signals.jsonl", maximum_signal_rows))
    # The compact public projection discards these display-only rows. Events,
    # marks and latency remain independently loaded as execution/health facts.
    orders = (
        selected_session_rows("orders.jsonl", maximum_event_rows)
        if include_order_fill_rows else []
    )
    fills = (
        selected_session_rows("fills.jsonl", maximum_event_rows)
        if include_order_fill_rows else []
    )
    raw_marks = session_facts("marks.jsonl")
    marks_by_mode_minute: dict[tuple[str, str], dict[str, Any]] = {}
    for source_row in raw_marks:
        row = dict(source_row)
        return_fraction, return_pct = _capital_return(
            row.get("initial_capital_twd"), row.get("total_equity_twd")
        )
        row["return_fraction"] = return_fraction
        row["return_pct"] = return_pct
        marks_by_mode_minute[(str(row.get("market")), str(row.get("minute")))] = row
    # A replay may append corrected 09:01..13:30 rows after the original
    # session. Updating an existing dict key does not move its insertion
    # position: without a clock sort the final "latest" mark can regress to
    # 11:41 even when a newer 13:30 mark exists.
    marks = _ordered_latest_minute_values(marks_by_mode_minute)
    raw_benchmark_marks = session_facts("benchmark_marks.jsonl")
    benchmark_marks_by_id_minute: dict[tuple[str, str], dict[str, Any]] = {}
    for source_row in [*benchmark_history_marks, *raw_benchmark_marks]:
        benchmark_id = str(source_row.get("benchmark_id") or "")
        row = _rebase_live_benchmark(
            source_row,
            benchmark_origins.get(benchmark_id),
        )
        return_fraction, return_pct = _capital_return(
            row.get("initial_capital_twd"), row.get("total_equity_twd")
        )
        row["return_fraction"] = return_fraction
        row["return_pct"] = return_pct
        benchmark_marks_by_id_minute[
            (str(row.get("benchmark_id")), str(row.get("minute")))
        ] = row
    benchmark_marks = _ordered_latest_minute_values(benchmark_marks_by_id_minute)
    events = session_facts("events.jsonl")
    latency_rows = selected_session_rows(
        "latency.jsonl",
        min(maximum_event_rows, 2_000),
        recorded_at_fallback=True,
    )
    latency = _latency_summary(latency_rows)
    today_session_date = local_observed.date().isoformat()
    from stockagent.data.tw_current_trading_universe import public_current_universe
    current_trading_universe = public_current_universe(today_session_date)
    today_latency_rows = (
        latency_rows
        if selected_session_date == today_session_date
        else _tail_for_session(
            root / "latency.jsonl",
            min(maximum_event_rows, 2_000),
            today_session_date,
            recorded_at_fallback=True,
        )
    )
    today_latency = _latency_summary(today_latency_rows)
    today_latency["session_date"] = today_session_date
    latency_markets = sorted({str(row.get("market") or "") for row in modes} - {""})
    if _opening_diagnostics is not None and _opening_diagnostics[:2] == (selected_session_date, latency_markets):
        opening_signal_latency = dict(_opening_diagnostics[2])
    else:
        if opening_attempt_rows is None:
            opening_attempt_rows = dashboard_opening_attempt_rows(root)
        opening_signal_latency = _opening_latency_diagnostics(
            root, selected_session_date, latency_markets, opening_attempt_rows)
    malformed_opening_attempt_rows = opening_signal_latency["integrity"]["malformed_lines"]

    pending_session_markets = {
        str(mode.get("market"))
        for mode in modes
        if str(mode.get("session_date") or "") != selected_session_date
    }
    if not current_view or pending_session_markets:
        latest_marks = {
            str(row.get("market") or ""): row for row in marks if row.get("market")
        }
        events_by_market: dict[str, list[dict[str, Any]]] = {}
        for event in events:
            market = str(event.get("market") or "")
            if market:
                events_by_market.setdefault(market, []).append(event)
        selected_positions_by_market: dict[str, int] = {}
        archived_positions = _historical_positions(root, selected_session_date, summary_only=not include_position_rows)
        current_state_positions = [
            position
            for position in positions
            if str(position.get("session_date") or "") == selected_session_date
            or (current_view and int(position.get("signed_shares") or 0) != 0)
        ]
        positions_by_id = {
            str(position.get("position_id") or ""): position
            for position in [*archived_positions, *current_state_positions]
            if position.get("position_id")
        }
        positions = list(positions_by_id.values())
        for position in positions:
            market = str(position.get("market") or "")
            selected_positions_by_market[market] = (
                selected_positions_by_market.get(market, 0) + 1
            )
        for mode in modes:
            market = str(mode.get("market") or "")
            if current_view and market not in pending_session_markets:
                continue
            ledger_date = mode.get("session_date")
            ledger_status = mode.get("engine_status")
            ledger_open = int(mode.get("open_position_count") or 0)
            retained_inventory = (
                current_view and isinstance(ledger_date, str)
                and re.fullmatch(r"\d{4}-\d{2}-\d{2}", ledger_date)
                and ledger_date < selected_session_date and ledger_open > 0
            )
            if retained_inventory:
                # Moving the display clock to today does not move existing
                # inventory or erase the last committed operational state.
                mode["retained_inventory"] = {
                    "session_date": ledger_date,
                    "engine_status": ledger_status,
                    "open_position_count": ledger_open,
                }
            market_events = events_by_market.get(market, [])
            signal_event = next(
                (
                    event
                    for event in reversed(market_events)
                    if str(event.get("event") or "")
                    in {"signal_registered", "signal_blocked"}
                ),
                None,
            )
            last_mark = latest_marks.get(market)
            mode["session_date"] = selected_session_date
            mode["signal_id"] = (signal_event or {}).get("signal_id")
            # A stored mode can still describe an earlier manual close. Expose
            # it only for its own date, preserving a source-bound mark receipt.
            settlement = (last_mark or {}).get("manual_close_settlement") or mode.get("manual_close_settlement")
            if (not isinstance(settlement, Mapping) or settlement.get("session_date") != selected_session_date
                    or settlement.get("broker_fill") is not False):
                settlement = None
            mode["manual_close_settlement"] = settlement
            if not current_view and commit_identity is not None:
                reconciliation = _inventory_reconciliation(
                    last_mark, state["modes"].get(market), session=selected_session_date,
                    signal=mode["signal_id"], revision=state_revision)
                if reconciliation is not None:
                    mode["inventory_reconciliation"] = reconciliation
            mode["signal_at"] = (signal_event or {}).get("recorded_at")
            mode["source_signal_at"] = (signal_event or {}).get("source_signal_at")
            mode["entry_completed_at"] = (
                (signal_event or {}).get("recorded_at")
                if (signal_event or {}).get("event") == "signal_registered"
                else None
            )
            mode["signal_counts"] = (signal_event or {}).get("counts") or {}
            mode["signal_reason_counts"] = (signal_event or {}).get(
                "reason_counts"
            ) or {}
            mode["entry_fill_count"] = int(
                (signal_event or {}).get("entry_fill_count") or 0
            )
            mode["entry_requested_shares"] = int(
                (signal_event or {}).get("entry_requested_shares") or 0
            )
            mode["entry_filled_shares"] = int(
                (signal_event or {}).get("entry_filled_shares") or 0
            )
            mode["entry_unfilled_shares"] = int(
                (signal_event or {}).get("entry_unfilled_shares") or 0
            )
            mode["entry_fill_outcome"] = (signal_event or {}).get(
                "entry_fill_outcome"
            ) or "pending"
            mode["entry_fill_policy"] = (signal_event or {}).get(
                "entry_fill_policy"
            ) or mode.get("entry_fill_policy")
            mode["entry_price_offset_ticks"] = int(
                (signal_event or {}).get("entry_price_offset_ticks")
                or mode.get("entry_price_offset_ticks")
                or 0
            )
            mode["entry_fill_is_synthetic"] = bool(
                (signal_event or {}).get("entry_fill_is_synthetic")
                or mode.get("entry_fill_is_synthetic", False)
            )
            mode["entry_best_quote_fill_count"] = int(
                (signal_event or {}).get("entry_best_quote_fill_count") or 0
            )
            mode["entry_synthetic_fallback_fill_count"] = int(
                (signal_event or {}).get("entry_synthetic_fallback_fill_count") or 0
            )
            mode["entry_0901_vwap_fill_count"] = int(
                (signal_event or {}).get("entry_0901_vwap_fill_count") or 0
            )
            mode["entry_0901_close_fill_count"] = int(
                (signal_event or {}).get("entry_0901_close_fill_count") or 0
            )
            mode["entry_0901_minute_price_fill_count"] = int(
                (signal_event or {}).get("entry_0901_minute_price_fill_count")
                or (signal_event or {}).get("entry_0901_vwap_fill_count")
                or 0
            )
            mode["simulation_replay"] = bool(
                (signal_event or {}).get("simulation_replay", False)
            )
            mode["provisional_minute_source_coverage"] = bool(
                (signal_event or {}).get("provisional_minute_source_coverage", False)
            )
            mode["replay_basis"] = (signal_event or {}).get("replay_basis")
            mode["counterfactual_open_replay"] = bool(
                (signal_event or {}).get("counterfactual_open_replay", False)
            )
            mode["open_reconstructed_at"] = (
                (
                    (signal_event or {}).get("open_reconstructed_at")
                    or (signal_event or {}).get("recorded_at")
                )
                if mode["counterfactual_open_replay"]
                else None
            )
            mode["position_count"] = selected_positions_by_market.get(market, 0)
            mode["exit_limit_submitted_at"] = next(
                (
                    event.get("recorded_at")
                    for event in reversed(market_events)
                    if event.get("event") == "exit_limits_submitted"
                ),
                None,
            )
            mode["force_exit_started_at"] = next(
                (
                    event.get("recorded_at")
                    for event in reversed(market_events)
                    if event.get("event") == "force_exit_started"
                ),
                None,
            )
            if last_mark is not None:
                for key in (
                    "initial_capital_twd",
                    "total_equity_twd",
                    "cumulative_realized_net_pnl_twd",
                    "cumulative_nontrade_settlement_net_pnl_twd",
                    "open_net_liquidation_pnl_twd",
                    "open_position_count",
                    "stale_position_count",
                    "indicative_valuation_position_count",
                ):
                    mode[key] = last_mark.get(key)
                mode["return_fraction"] = last_mark.get("return_fraction")
                mode["return_pct"] = last_mark.get("return_pct")
                mode["last_mark_at"] = last_mark.get("minute") or last_mark.get(
                    "recorded_at"
                )
                mode["valuation_stale"] = bool(
                    last_mark.get("valuation_stale")
                    or last_mark.get("stale_position_count")
                )
                for key in (
                    "cumulative_carry_cost_twd", "cumulative_corporate_action_net_twd",
                    "corporate_action_receivable_twd", "corporate_action_payable_twd",
                    "margin_carry_contract", "odd_lot_execution_policy",
                ):
                    if key in last_mark:
                        mode[key] = last_mark[key]
            elif current_view:
                # Carry the real account forward, never yesterday's signal or
                # fill counters. Do not manufacture a current-session mark.
                mode["return_fraction"] = None
                mode["return_pct"] = None
                mode["last_mark_at"] = None
                mode["closing_auction_settled_at"] = None
            else:
                mode["total_equity_twd"] = None
                mode["cumulative_nontrade_settlement_net_pnl_twd"] = None
                mode["return_fraction"] = None
                mode["return_pct"] = None
                mode["open_position_count"] = 0
                mode["stale_position_count"] = 0
                mode["last_mark_at"] = None
                mode["closing_auction_settled_at"] = None
                mode["valuation_stale"] = False
            committed_mode = (state.get("modes") or {}).get(market, {})
            if (
                isinstance(committed_mode, Mapping)
                and str(committed_mode.get("session_date") or "") == selected_session_date
                and mode.get("signal_id")
                and committed_mode.get("signal_id") == mode["signal_id"]
            ):
                # A weekend view is historical by wall-clock date, but the
                # committed same-session state still owns later retry/sweep
                # fills. The opening registration is only its initial state.
                # Never apply a different session's or signal's execution facts.
                for key in (
                    "entry_completed_at", "entry_fill_count", "entry_fill_outcome",
                    "entry_requested_shares", "entry_filled_shares", "entry_unfilled_shares",
                    "entry_best_quote_fill_count", "entry_synthetic_fallback_fill_count",
                    "entry_0901_vwap_fill_count", "entry_0901_close_fill_count",
                    "entry_0901_minute_price_fill_count", "signal_counts",
                    "signal_reason_counts",
                    "entry_price_guard_contract", "configured_entry_price_guard_contract",
                    "entry_price_guard_rejection_counts", "entry_price_guard_skipped_shares",
                ):
                    if key in committed_mode:
                        mode[key] = committed_mode[key]
            if (signal_event or {}).get("event") == "signal_blocked":
                mode["engine_status"] = "historical_signal_blocked"
            elif (signal_event or {}).get("event") == "signal_registered":
                mode["engine_status"] = (
                    "historical_session_closed_with_residual"
                    if int(mode.get("open_position_count") or 0)
                    else "historical_session_complete"
                )
            elif current_view:
                if retained_inventory and isinstance(ledger_status, str) and (
                    ledger_status.startswith(("critical_", "blocked_"))
                    or ledger_status == "margin_carried_waiting_next_signal"
                ):
                    mode["engine_status"] = ledger_status
                else:
                    mode["engine_status"] = (
                        "waiting_open" if local_observed.time() < datetime_time(9) else "waiting_signal"
                    )
            else:
                mode["engine_status"] = "historical_session_missed"

        latest_benchmark_marks = {
            str(row.get("benchmark_id") or ""): row
            for row in benchmark_marks
            if row.get("benchmark_id")
        }
        for benchmark in benchmarks:
            historical = latest_benchmark_marks.get(
                str(benchmark.get("benchmark_id") or "")
            )
            if historical is not None:
                benchmark.update(historical)

    # A ledger can legitimately carry positions from an earlier trading day.
    # Today's valuation and the original execution are different facts.
    session_valuations = {}
    if discord_markets_field == "day_trade_markets":
        from stockagent.live.benchmark_history_projection import session_terminal_valuations
        from stockagent.live.carried_valuation_view import closed_mode_summaries

        terminal_marks = session_terminal_valuations(root, selected_session_date, local_observed)
        for index, benchmark in enumerate(benchmarks):
            terminal = terminal_marks.get(benchmark.get("benchmark_id"))
            if terminal is not None:
                # Replace one whole observation: do not retain a previous
                # contract's quote clock, reference close or roll warning.
                benchmarks[index] = terminal
        clock = dashboard_session_clock(local_observed, rollover_local_time=session_rollover_time)
        if clock.get("calendar_verified") and clock.get("display_session_date") == selected_session_date:
            session_valuations = closed_mode_summaries(
                root, selected_session_date, (state.get("modes") or {}).values(), observed=local_observed,
            )

    # Session-specific settlement warnings follow the selected position rows,
    # not a stale count left in the latest account after a day rollover.
    for mode in modes:
        selected_nontrade = [position for position in positions
            if str(position.get("market") or "") == str(mode.get("market") or "")
            and str(position.get("session_date") or "") == selected_session_date
            and position.get("nontrade_settlement_contract")]
        mode["nontrade_settlement_count"] = len(selected_nontrade)
        mode["nontrade_settlement_shares"] = sum(int(position.get("nontrade_settlement_shares") or 0)
                                                  for position in selected_nontrade)

    execution_records = _attach_execution_records(
        modes=modes,
        events=events,
        observed=selected_observed,
        session_date=selected_session_date,
    )
    published_models = {row["market"]: row for row in opening_signal_latency.get("modes", ())}
    for mode in modes:
        published = published_models.get(str(mode.get("market") or ""))
        if published is not None:
            mode["model_signal_ready_at"] = published.get("ready_at")
            mode["model_signal_status"] = (
                "engine_registered" if mode.get("signal_id") == published.get("signal_id")
                else "published_waiting_engine"
            )
    for mode in modes:
        committed_mode = (state.get("modes") or {}).get(mode["market"], {})
        same_session_state = bool(
            isinstance(committed_mode, Mapping)
            and str(committed_mode.get("session_date") or "") == selected_session_date
            and committed_mode.get("signal_id") == mode.get("signal_id")
        )
        carried_account_state = bool(
            current_view
            and isinstance(committed_mode, Mapping)
            and str(committed_mode.get("session_date") or "")
            and str(committed_mode["session_date"]) < selected_session_date
        )
        account_source = (
            committed_mode if carried_account_state else
            {**committed_mode, **mode} if same_session_state else mode
        )
        mode["account_performance"] = paper_account_performance(
            account_source,
            revision=state.get("state_revision")
            if same_session_state or carried_account_state else None,
        )
        mode["signal_product"] = "scheduled_execution"
        if mode["market"] in session_valuations:
            mode["session_valuation"] = session_valuations[mode["market"]]
            mode["ledger_session_date"] = committed_mode.get("session_date")
    measured_opening_markets = set(opening_signal_latency.get("observed_markets") or [])
    opening_signal_latency["replay_without_live_measurement"] = None if malformed_opening_attempt_rows else [
        str(mode["market"]) for mode in modes
        if mode.get("counterfactual_open_replay")
        and mode["market"] not in measured_opening_markets
    ]
    modes.sort(key=lambda row: str(row.get("market")))
    benchmarks.sort(key=lambda row: str(row.get("benchmark_id")))
    if include_position_rows:
        positions.sort(
            key=lambda row: (
                str(row.get("market")),
                0 if int(row.get("signed_shares") or 0) else 1,
                str(row.get("symbol")),
            )
        )
    # The default dashboard is an operational view.  Before today's first
    # signal the latest ledger session is still yesterday, but today's preopen
    # receipts must remain visible.  Only an explicitly selected historical
    # session should evaluate preopen state at that historical timestamp.
    operational_view = session_date is None or current_view
    preopen_observed = observed if operational_view else selected_observed
    preopen_session = (
        dashboard_session_clock(observed, rollover_local_time=session_rollover_time).get("display_session_date")
        if operational_view else selected_session_date
    )
    preopen = _preopen_progress(
        path=preopen_readiness_path,
        modes=modes,
        observed=preopen_observed,
        session_date=preopen_session,
    )
    simulation_preopen = _simulation_preopen_progress(
        path=root / "preopen_readiness.json",
        observed=preopen_observed,
        session_date=preopen_session,
    )
    preopen["simulation"] = simulation_preopen
    if operational_view and not simulation_preopen["ready"]:
        preopen["status"] = (
            "failed" if simulation_preopen["status"] == "failed" else "pending"
        )
    operational_issues = _operational_issues(
        modes=modes,
        preopen=preopen,
        observed=preopen_observed,
    )
    operational_issues.extend(_provisional_opening_cost_issues(root))
    if malformed_opening_attempt_rows:
        operational_issues.append({
            "severity": "warning",
            "scope": "opening_signal_telemetry",
            "market": None,
            "code": "opening_signal_telemetry_corrupt",
            "title": "開盤測速紀錄不完整",
            "detail": (
                f"最近 10,000 行中有 {malformed_opening_attempt_rows} 行無法解析；"
                "原始紀錄已保留，測速彙總不能用於完整性或達標驗收。"
                "訊號與持倉仍依各自已提交帳本顯示。"
            ),
            "count": malformed_opening_attempt_rows,
            "observed_at": observed.isoformat(timespec="seconds"),
        })
    if operational_view:
        try:
            raw_opening_gate = _object(DEFAULT_OPENING_GATE_PATH)
        except (OSError, ValueError, json.JSONDecodeError):
            # The opening gate is an optional operational receipt.  A missing or
            # partially replaced file must degrade the snapshot, not make the
            # read-only dashboard endpoint fail.
            raw_opening_gate = {}
    else:
        raw_opening_gate = {}
    opening_gate = (
        {
            key: raw_opening_gate.get(key)
            for key in (
                "schema_version",
                "status",
                "ready",
                "strict",
                "session_date",
                "observed_at_taipei",
                "deadline_taipei",
                "failures",
                "engine_runtime",
                "runtime_sync",
                "opening_execution",
            )
        }
        if str(raw_opening_gate.get("session_date") or "")
        == local_observed.date().isoformat()
        else {}
    )
    if opening_gate.get("status") == "failed":
        operational_issues.append(
            {
                "severity": "error",
                "scope": "opening_gate",
                "market": None,
                "code": "opening_acceptance_failed",
                "title": "09:00 啟動驗收失敗",
                "detail": "；".join(
                    str(value) for value in (opening_gate.get("failures") or ())
                )
                or "三個模式尚未完成同日訊號與 ledger 提交。",
                "count": 1,
                "observed_at": opening_gate.get("observed_at_taipei"),
            }
        )
    if health not in {"stale", "critical"} and any(
        issue.get("severity") in {"error", "warning"} for issue in operational_issues
    ):
        health = "degraded"
    progress_builder = (
        _overnight_session_progress
        if discord_markets_field == "overnight_markets"
        else _session_progress
    )
    session_progress = progress_builder(
        observed=selected_observed,
        mode_count=len(modes),
        modes=modes,
        marks=marks,
    )
    counter = _line_count if include_position_rows or include_order_fill_rows else _summary_line_count
    count_or_pending = (
        (lambda filename: counter(root / filename))
        if include_ledger_session_dates
        else (lambda _filename: None)
    )
    record_counts = {
        "signals": count_or_pending("signals.jsonl"),
        "orders": count_or_pending("orders.jsonl"),
        "fills": count_or_pending("fills.jsonl"),
        "marks": count_or_pending("marks.jsonl"),
        "benchmark_marks": count_or_pending("benchmark_marks.jsonl"),
        "benchmark_history_marks": (
            len(benchmark_history.marks) if include_ledger_session_dates else None
        ),
        "events": count_or_pending("events.jsonl"),
        "latency_samples": count_or_pending("latency.jsonl"),
        "opening_signal_latency_samples": count_or_pending(
            "opening_signal_latency.jsonl"
        ),
        "historical_positions": (
            _historical_position_count(root) if include_ledger_session_dates else None
        ),
    }

    # Compact transport is independent of complete per-session aggregates.
    marks = marks[-maximum_mark_rows:] if maximum_mark_rows > 0 else []
    benchmark_marks = (
        benchmark_marks[-maximum_mark_rows:] if maximum_mark_rows > 0 else []
    )
    events = events[-min(maximum_event_rows, 2_000):] if maximum_event_rows > 0 else []

    if require_committed_revision:
        latest_receipt = load_service_sync(root)
        latest_identity = _snapshot_commit_identity(latest_receipt)
        if captured:
            owner_valid = (latest_identity[0] == commit_identity[0]
                           and type(latest_identity[1]) is int and latest_identity[1] >= commit_identity[1]
                           and type(latest_identity[2]) is int and latest_identity[2] >= commit_identity[2]
                           and (latest_identity[1] > commit_identity[1] or latest_identity[2] == commit_identity[2]))
        else:
            owner_valid = latest_identity == commit_identity
        if (_snapshot_input_generations(checked_paths) != commit_generations or not owner_valid
                or (journal_generations is not None and current_journal_generations() != journal_generations)):
            raise DashboardSnapshotChanged("dashboard commit changed during snapshot projection")

    return {
        "schema_version": DASHBOARD_SCHEMA_VERSION,
        **({"_captured_commit_as_of": True} if captured else {}),
        "generated_at_utc": observed.isoformat(timespec="seconds"),
        "health": health,
        "source_updated_at": source_updated_at,
        "source_age_seconds": round(source_age, 3),
        "source_commit_updated_at": commit_updated_at,
        "source_commit_age_seconds": round(commit_age, 3),
        "service_sync": service_sync,
        "unattended_guardian": unattended_guardian,
        "ledger_integrity": status.get("ledger_integrity") or {},
        "simulation_only": True,
        "production_order_possible": False,
        "execution_evidence": "local_paper_not_shioaji_order_api",
        "session_date": selected_session_date,
        "available_session_dates": available_session_dates,
        "schedule": status.get("schedule") or {},
        "preopen": preopen,
        "opening_gate": opening_gate,
        "operational_issues": operational_issues,
        "execution_records": execution_records,
        "latency": latency,
        "today_latency": today_latency,
        "opening_signal_latency": opening_signal_latency,
        "current_trading_universe": current_trading_universe,
        "session_progress": session_progress,
        "modes": modes,
        "benchmarks": benchmarks,
        # The public compact status omits position rows for latency. An empty
        # positions array here is not evidence that the full lifecycle is empty.
        "position_rows_included": bool(include_position_rows),
        "positions": positions if include_position_rows else [],
        "signals": signals,
        "orders": orders,
        "fills": fills,
        "marks": marks,
        "benchmark_marks": benchmark_marks,
        "events": events,
        "record_counts": record_counts,
        "record_counts_ready": bool(include_ledger_session_dates and all(v is not None for v in record_counts.values())),
        "payload_window": {
            "positions": len(positions) if include_position_rows else 0,
            "signals": len(signals),
            "orders": len(orders),
            "fills": len(fills),
            "marks": len(marks),
            "benchmark_marks": len(benchmark_marks),
            "events": len(events),
            "latency_samples": len(latency_rows),
        },
        "source_contract": {
            "preopen": "artifacts/discord_bot/preopen_readiness.json; only same-day recorded stages are shown and missing intermediate states are not estimated",
            "execution_record": "today's append-only signal_registered or signal_blocked event per mode; stale prior-session timestamps never count",
            "missed_start": "between 09:00 and 13:20, Linux inotify wakes the executor when the atomic latest-signal pointer is published; a 0.1-second timeout remains only as a portable catch-up fallback and the public dashboard remains read-only",
            "signal": "Discord live target_weights.parquet after observed opening quote",
            "replay": "simulation_replay=true is recorded at 09:01: inference and whole-lot sizing use the official 09:00 session open, while execution uses the source-backed right-labelled 09:01 minute price (VWAP, otherwise that KBar's Close). It is explicitly counterfactual and is not a live quote or real order fill",
            "entry_fill": "local paper execution starts at 09:00: after the immutable signal pointer is published, buy/cover consumes the first strictly later best Ask and sell/short consumes the first strictly later best Bid. An uncommitted opening after the 09:00:15 durability deadline uses the source-backed 09:01 minute price; missing ticks alone do not block, but a missing minute bar is blocked without open-price fill, carried last-price, or adverse-tick substitution. This is not a Shioaji simulation order or StockDeal receipt",
            "latency": "opening telemetry separates 09:00 scheduler wake, local quote callback coverage, quote-service queue/provider/serialization, feature preparation, model lock/inference, atomic signal publication, consumer discovery, and ledger persistence; local callback receipt is not exchange matching time, order acknowledgement, or venue round-trip latency",
            "service_sync": "Discord, the paper engine, and the dashboard share one compact engine commit revision; Discord acknowledges that revision without reparsing the full ledger and the dashboard fetches heavy state only when the revision changes",
            "unattended_guardian": "the weekday guardian verifies the schedule clock, all 156 source events, exact-session eligibility, 08:30 acceptance, the three engine/Discord revisions, post-close flatness, public endpoints, and disk headroom; it re-arms existing systemd units but never invents data, signals, or fills",
            "mark": "best bid liquidates long; best ask covers short",
            "missing_mark": "carry only the same open position's last complete liquidation value and flag stale",
            "eligibility": "exact-session TWSE and TPEx official day-trade membership; missing venue/date blocks",
            "fees": "gross commission and sell tax are charged first; earned commission rebate is recorded separately in economic NAV",
            "pnl_split": "realized net PnL uses simulated executable exits plus any explicitly tagged 13:30 terminal ledger flatten, with allocated entry and exit costs; unrealized net liquidation PnL values remaining shares at executable bid or ask after remaining costs; total net PnL is their reconciled sum",
            "comparison": "strategies retain their own execution-capital returns; all three market benchmarks are separate gross cross-session Buy-and-Hold comparators. Their displayed daily return is current value divided by the preceding session close. TX holds one fully collateralized contract with cash equal to 100% of notional, so leverage never exceeds 1x",
            "benchmarks": "0050/2330 use a one-board-lot total-return Buy-and-Hold curve from the preceding official close; official ex-date factors are applied exactly once. TXFR1 chain-links one front-month TX contract, marks each day against the same physical contract's preceding close, and treats the price-level difference at a roll as an external cash top-up or withdrawal rather than return. Minute history uses receipt-backed observations and explicitly carries only a prior observation when a minute has no trade, without interpolation. Fees and tax are disclosed as estimated tracking costs but excluded from gross benchmark return",
            "benchmark_history": (
                "audited prior-close Buy-and-Hold benchmark history is merged read-only with later live marks"
                if benchmark_history.origins
                else benchmark_history.load_error
                or "live benchmark marks only; no historical origin file"
            ),
            "depth_limit": "live entry quantity is bounded by independently verified eligibility, whole lots, price limits, displayed level-one depth, and after 09:01 completed-minute participation. Missed-opening replay uses the official open only for sizing and the source-backed 09:01 minute price for execution; v3 caps quantity at 50 percent of observed minute volume and the session NAV risk budget. Historical prices remain proxies, never proof of queue priority, broker buying power, or a guaranteed exchange fill",
            "bracket_fill": "each mode moves TP and the local SL trigger one legal dated TW tick inward; this improves fill probability but does not guarantee a fill without a trigger and executable counterparty volume",
            "exit_schedule": "from 13:20 through 13:23 each unfilled exit is checked for a real cross and otherwise cancel-repriced once per new minute to the current passive best ask for a sell or best bid for a buy-to-cover; at 13:24 it is replaced by a marketable exit attempt",
            "terminal_flatten": "opt-in source_close_full_deliverable_residual_no_capacity_paper_only_v1 closes the deliverable residual at the evidenced same-session official close or non-trial closing-auction price without capacity limits; this is a user-authorized paper assumption, never a broker fill. Missing close, suspended or undelivered shares remain blocked. Other ledgers retain their recorded legacy close contract",
        },
    }


def _summarize_columnar_signals(
    signal_frame: Any,
    filtered_frame: Any,
    capitals: Mapping[str, float | None],
    *, latest_rows_proven: bool = False,
) -> tuple[dict[str, dict[str, float | int]], dict[str, dict[str, Any]]]:
    """Aggregate complete signal history without decoding every row to Python."""

    import polars as pl

    summary_fields = (
        "session_date", "market", "signal_id", "symbol", "target_weight",
        "filled_weight", "filled_shares", "inventory_weight_after",
        "sizing_capital_twd", "ask", "bid", "sizing_open_price",
        "execution_price", "requested_shares", "reason", "status",
        "__resolved_weight", "__absolute_weight",
    )
    rows = filtered_frame.select(name for name in summary_fields if name in filtered_frame.columns)
    # The canonical session shards have already selected the final decision. Only
    # skip the full-range grouping when that selection also uses the exact same
    # day grain as the summary; legacy timestamp-valued dates use the oracle.
    if not latest_rows_proven or not signal_frame.select(
        (pl.col("session_date").str.len_bytes() == 10).fill_null(False).all()
    ).item():
        signal_keys = signal_frame.select(
            "session_date", "market", "signal_id"
        ).with_columns(
            pl.col("session_date").fill_null("").str.slice(0, 10).alias("__session_day"),
            pl.col("market").fill_null("").alias("__market_key"),
        )
        current_ids = (
            signal_keys.filter(
                (pl.col("signal_id").fill_null("") != "")
                & (pl.col("__session_day") != "")
                & (pl.col("__market_key") != "")
            )
            .group_by("__session_day", "__market_key", maintain_order=True)
            .agg(pl.col("signal_id").last().alias("__current_signal_id"))
        )
        # Match the current signal on the three narrow identity fields first.
        # Joining every projected signal column across the complete history can
        # duplicate millions of wide rows and keep several GiB resident in the
        # public gateway even after this request finishes.
        matching_keys = filtered_frame.select(
            "session_date", "market", "signal_id"
        ).with_columns(
            pl.col("session_date").fill_null("").str.slice(0, 10).alias("__session_day"),
            pl.col("market").fill_null("").alias("__market_key"),
        ).join(
            current_ids,
            on=["__session_day", "__market_key"],
            how="left",
            maintain_order="left",
        ).select(
            pl.col("__current_signal_id").is_null()
            | (pl.col("signal_id").fill_null("") == pl.col("__current_signal_id"))
        ).to_series()
        rows = rows.filter(matching_keys)

    def finite(name: str) -> Any:
        if name not in rows.columns:
            return pl.lit(None, dtype=pl.Float64)
        value = pl.col(name).cast(pl.Float64, strict=False)
        return pl.when(value.is_finite()).then(value).otherwise(None)

    target = finite("target_weight").fill_null(0.0)
    capital_fallback = (
        pl.col("market").replace_strict(
            {market: value for market, value in capitals.items() if value is not None},
            default=None,
            return_dtype=pl.Float64,
        )
        if any(value is not None for value in capitals.values())
        else pl.lit(None, dtype=pl.Float64)
    )
    rows = rows.with_columns(
        target.alias("__target"),
        finite("sizing_capital_twd").fill_null(capital_fallback).alias("__capital"),
        finite("ask").alias("__ask"),
        finite("bid").alias("__bid"),
        finite("filled_weight").alias("__filled_weight"),
        finite("inventory_weight_after").alias("__inventory_weight"),
        finite("sizing_open_price").alias("__sizing_open"),
        finite("execution_price").alias("__execution_price"),
    )
    entry_price = pl.when(pl.col("__target") > 0).then(
        pl.col("__ask")
    ).otherwise(pl.col("__bid"))
    computed_actual = (
        pl.when(
            (pl.col("__capital").is_not_null())
            & (pl.col("__capital") != 0)
            & entry_price.is_not_null()
            & (entry_price != 0)
            & (pl.col("__target") != 0)
        )
        .then(
            pl.col("filled_shares").fill_null(0).cast(pl.Float64)
            * entry_price / pl.col("__capital")
            * pl.col("__target").sign()
        )
        .otherwise(0.0)
    )
    rows = rows.with_columns(
        pl.when(
            pl.col("inventory_weight_after").is_not_null()
            if "inventory_weight_after" in rows.columns else pl.lit(False)
        )
        .then(pl.col("__inventory_weight"))
        .when(pl.col("__filled_weight").is_not_null())
        .then(pl.col("__filled_weight"))
        .otherwise(computed_actual)
        .alias("__actual"),
    )
    direction_summary: dict[str, dict[str, float | int]] = {}
    for stage, value_name in (("target", "__target"), ("actual", "__actual")):
        value = pl.col(value_name)
        totals = rows.select(
            (value > 0).sum().alias("long_count"),
            (value < 0).sum().alias("short_count"),
            pl.when(value > 0).then(value).otherwise(0.0).sum().alias("long_gross"),
            pl.when(value < 0).then(-value).otherwise(0.0).sum().alias("short_gross"),
        ).row(0, named=True)
        direction_summary[stage] = {
            "long_count": int(totals["long_count"] or 0),
            "short_count": int(totals["short_count"] or 0),
            "long_gross": float(totals["long_gross"] or 0.0),
            "short_gross": float(totals["short_gross"] or 0.0),
        }

    nonzero = pl.col("__target") != 0
    covered_open = (pl.col("__sizing_open").is_not_null()) & (
        pl.col("__sizing_open") > 0
    )
    covered_execution = (pl.col("__execution_price").is_not_null()) & (
        pl.col("__execution_price") > 0
    )
    requested = pl.col("requested_shares").fill_null(0) > 0
    filled = pl.col("filled_shares").fill_null(0) > 0
    counts = rows.group_by("market").agg(
        pl.len().alias("model_signal_row_count"),
        (~nonzero).sum().alias("zero_target_row_count"),
        nonzero.sum().alias("nonzero_signal_count"),
        (nonzero & covered_open).sum().alias("opening_price_covered_count"),
        (nonzero & ~covered_open).sum().alias("opening_price_missing_count"),
        (nonzero & covered_execution).sum().alias("execution_price_covered_count"),
        (nonzero & requested).sum().alias("requested_signal_count"),
        (nonzero & filled).sum().alias("filled_signal_count"),
        (nonzero & ~filled).sum().alias("unfilled_signal_count"),
        (
            nonzero & ~filled & (pl.col("reason").fill_null("") == "below_one_board_lot")
        ).sum().alias("below_one_board_lot_count"),
    )
    audit: dict[str, dict[str, Any]] = {
        str(item["market"] or "unknown"): {
            **{key: int(value or 0) for key, value in item.items() if key != "market"},
            "missing_open_symbols": [],
            "unfilled_reason_counts": {},
        }
        for item in counts.to_dicts()
    }
    missing = (
        rows.filter(nonzero & ~covered_open)
        .sort(
            ["__absolute_weight", "session_date", "__resolved_weight", "market", "symbol"],
            descending=[True, True, True, False, False],
            nulls_last=True,
        )
        .group_by("market", maintain_order=True)
        .agg(pl.col("symbol").fill_null("").head(50).alias("symbols"))
    )
    for market, symbols in missing.iter_rows():
        audit[str(market or "unknown")]["missing_open_symbols"] = symbols
    failures = (
        rows.filter(nonzero & ~filled)
        .with_columns(
            pl.when(pl.col("reason").fill_null("") != "")
            .then(pl.col("reason"))
            .when(pl.col("status").fill_null("") != "")
            .then(pl.col("status"))
            .otherwise(pl.lit("unknown"))
            .alias("__failure_reason")
        )
        .group_by("market", "__failure_reason")
        .agg(pl.len().alias("count"))
    )
    for market, reason, count in failures.iter_rows():
        audit[str(market or "unknown")]["unfilled_reason_counts"][reason] = int(count)
    return direction_summary, audit


def _shared_query_lock(key: tuple[Any, ...]) -> Any:
    with _DETAIL_QUERY_LOCKS_GUARD:
        lock = _DETAIL_QUERY_LOCKS.get(key)
        if lock is None:
            # Recursive narrow-projection fallback shares the same query key.
            lock = threading.RLock()
            _DETAIL_QUERY_LOCKS[key] = lock
        return lock


def _detail_query_lock(name: str, arguments: Mapping[str, Any]) -> Any:
    return _shared_query_lock((name, Path(arguments["state_dir"]).resolve(), *(
        arguments.get(field, default) for field, default in (
            ("session_date", None), ("start_date", None), ("end_date", None),
            ("mode", ""), ("symbol", ""), ("status", "all"),
            ("hide_zero_targets", False),
            ("revision_scope", "all"),
            ("offset", 0), ("limit", 250), ("maximum_scan_rows", 100_000),
        )
    )))


def _singleflight_detail_page(builder):
    """Let identical cold queries reuse one build; other queries stay parallel."""
    @wraps(builder)
    def wrapped(**arguments):
        lock = _detail_query_lock(builder.__name__, arguments)
        started = time.perf_counter()
        with lock:
            timing = arguments.get("timing_ms")
            if isinstance(timing, dict):
                timing["query_singleflight_wait"] = round((time.perf_counter() - started) * 1000, 3)
            # Re-enter with current source/state and the builder's existing
            # cache validation, rather than return a stale shared payload.
            if builder.__name__ == "build_dashboard_signal_page":
                with ExitStack() as cleanup:
                    token = _SIGNAL_READ_SCRATCH.set((cleanup, {}))
                    try:
                        return builder(**arguments)
                    finally:
                        _SIGNAL_READ_SCRATCH.reset(token)
            return builder(**arguments)
    return wrapped


@lru_cache(maxsize=1)
def _latest_signal_narrow_decoder():
    return (_ProjectionDecoder(_projection_struct("_LatestSignalPageProjection",
        [(name, Any, _PROJECTION_UNSET) for name in _SIGNAL_PAGE_COLUMN_TYPES]))
        if _NATIVE_HISTORY_POINTS else None)


def _decode_committed_signal_batch(lines, needles, decoder):
    """One native call per bounded block; retain exact single-line fallback.

    A decoder accepting multiple documents on one line cannot weaken JSONL
    validation. Malformed/extensions/oversized blocks use the original reader,
    which may legitimately stop before an older irrelevant malformed record.
    """
    if decoder is None:
        return None
    selected = [(i, line) for i, line in enumerate(lines) if line.strip()
        and not (line.startswith(b"{") and line.endswith(b"}") and b'"signal_id"' in line
                 and b"\\" not in line and not any(value in line for value in needles))]
    if (len(selected) < 2 or any(len(line) > _MAX_LEDGER_LINE_BYTES for line in lines)
            or any(not line.startswith(b"{") or not line.rstrip().endswith(b"}") for _, line in selected)):
        return None
    try:
        values = decoder.decode_lines(b"\n".join(line for _, line in selected))
    except _ProjectionDecodeError:
        return None
    if len(values) != len(selected):
        return None
    return {i: value for (i, _), value in zip(selected, values, strict=True)}


def _decode_latest_signal_append(data, *, day, targets):
    """Narrow just one complete appended segment; preserve the journal order."""
    decoder = _latest_signal_narrow_decoder()
    needles = tuple(signal_id.encode() for signal_id, _ in targets.values())
    result = []
    cursor = 0
    while cursor < len(data):
        end = data.find(b"\n", min(cursor + (1 << 20), len(data) - 1)) + 1
        if end <= cursor:
            raise ValueError("appended signal segment has a partial row")
        lines = data[cursor:end-1].split(b"\n")
        cursor = end
        selected = [line for line in lines if line.strip()
                    and (b"\\" in line or b'"signal_id"' not in line
                         or any(needle in line for needle in needles))]
        if any(len(line) > _MAX_LEDGER_LINE_BYTES for line in lines):
            raise ValueError("appended signal line exceeds limit")
        batch = _decode_committed_signal_batch(selected, needles, decoder)
        for index, line in enumerate(selected):
            value = batch.get(index) if batch is not None else None
            if value is None:
                if decoder is not None:
                    try:
                        value = decoder.decode(line)
                    except _ProjectionDecodeError:
                        value = json.loads(line)
                else:
                    value = json.loads(line)
            if isinstance(value, _HistoryPointStorage):
                value = {name: field for name in _SIGNAL_PAGE_COLUMN_TYPES
                         if (field := getattr(value, name)) is not _PROJECTION_UNSET}
            if not isinstance(value, dict):
                raise ValueError("appended signal record is not an object")
            target = targets.get(value.get("market"))
            if target and value.get("session_date") == day and value.get("signal_id") == target[0]:
                result.append({key: item for key, item in value.items() if key in _SIGNAL_PAGE_COLUMN_TYPES})
    return result


def _managed_latest_signal_projection(path, day, targets, roster):
    if not _managed_journal(path):
        return None
    cache = _detail_session_projection_root(path, _SIGNAL_PAGE_COLUMN_TYPES)
    if cache is None:
        return None
    from stockagent.live.latest_signal_projection import LatestSignalProjection
    try:
        return LatestSignalProjection(path, cache, day=day, targets=targets,
            generation=metadata_signature(captured_paper_source_stat(path)), fields=_SIGNAL_PAGE_COLUMN_TYPES, roster=roster,
            schema=hashlib.sha256(json.dumps(sorted(_SIGNAL_PAGE_COLUMN_TYPES.items())).encode()).hexdigest())
    except (OSError, ValueError):
        return None  # Strict reader can revalidate after a concurrent append.


def _bounded_latest_signal_read_model(path, *, day, targets, rows=None, source_generation=None,
                                      source_readset=None):
    """Persist only a complete latest decision, fenced by the exact read-set.

    One replaceable derived slot per day/mode scope. Process-cold projection
    reads do not parse wide journal aux again; a source append, rewrite, axis
    count/ID or schema change still rejects it. This is never a ledger or an
    upstream-completeness receipt, and an invalid cache keeps the strict reader.
    """
    cache = _detail_session_projection_root(path, _SIGNAL_PAGE_COLUMN_TYPES)
    if cache is None:
        return None
    scope = sorted((market, signal_id, count) for market, (signal_id, count) in targets.items())
    slot = hashlib.sha256(json.dumps([day, sorted(targets)], separators=(",", ":")).encode()).hexdigest()
    target = cache / "bounded-latest-committed-v1" / f"{slot}.jsonl"
    observed = list(source_generation if source_generation is not None
                    else metadata_signature(captured_paper_source_stat(path)))
    expected = {"contract": "exact_source_fenced_latest_signal_projection_v1",
        "source": str(path.resolve()), "source_generation": observed, "day": day,
        "targets": [list(item) for item in scope],
        "schema": hashlib.sha256(json.dumps(sorted(_SIGNAL_PAGE_COLUMN_TYPES.items())).encode()).hexdigest(),
        "source_readset_contract": "complete_decision_tail_bytes_v1"}
    try:
        if target.is_symlink():
            return None
        if rows is None:
            before = _projected_file_signature(target)
            if before is None or not 0 < before[2] <= _DETAIL_SESSION_PROJECTION_MAX_BYTES:
                return None
            raw = target.read_bytes()
            if _projected_file_signature(target) != before:
                return None
            header, separator, body = raw.partition(b"\n")
            receipt = json.loads(header)
            if (not separator or not isinstance(receipt, dict)
                    or any(receipt.get(key) != value for key, value in expected.items())
                    or hashlib.sha256(body).hexdigest() != receipt.get("body_sha256")):
                return None
            if _NATIVE_HISTORY_POINTS:
                try:
                    value = _ProjectionDecoder().decode(body)
                except _ProjectionDecodeError:
                    value = json.loads(body)  # Retain canonical NaN/Infinity extensions.
            else:
                value = json.loads(body)
            if not isinstance(value, list) or len(value) != sum(count for _, _, count in scope):
                return None
            counts, identities = {market: 0 for market in targets}, set()
            for row in value:
                if not isinstance(row, dict) or not row.keys() <= _SIGNAL_PAGE_COLUMN_TYPES.keys():
                    return None
                market, symbol = row.get("market"), row.get("symbol")
                if (market not in targets or not isinstance(symbol, str) or not symbol
                        or row.get("signal_id") != targets[market][0] or row.get("session_date") != day
                        or (market, symbol) in identities):
                    return None
                identities.add((market, symbol))
                counts[market] += 1
            if (any(counts[market] != count for market, (_, count) in targets.items())
                    or metadata_signature(captured_paper_source_stat(path)) != tuple(observed)):
                return None
            readset_bytes = receipt.get("source_readset_bytes")
            if type(readset_bytes) is not int or not 0 < readset_bytes <= min(256 * 1024**2, observed[2]):
                return None
            copied = capture_committed_journal_tail(path, maximum_bytes=readset_bytes,
                required_markers=tuple(signal_id.encode() for signal_id, _ in targets.values()))
            if copied is not None:
                # A durable read model is NOT an append proof. Enlist its
                # original COMPLETE source range in the canonical captured
                # read-set, so later append remains coherent and any consumed
                # byte rewrite still rejects the response.
                if (metadata_signature(copied["info"]) != tuple(observed)
                        or len(copied["data"]) != readset_bytes
                        or hashlib.sha256(copied["data"]).hexdigest() != receipt.get("source_readset_sha256")):
                    return None
                accept_committed_journal_tail(path, copied)
            return value
        # Source is already completely decoded/validated by the strict reader.
        # Never write a partial tail or bless bytes from a different generation.
        if metadata_signature(captured_paper_source_stat(path)) != tuple(observed):
            return None
        if not isinstance(source_readset, bytes) or not 0 < len(source_readset) <= 256 * 1024**2:
            return None
        body = json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()
        header = json.dumps(expected | {"body_sha256": hashlib.sha256(body).hexdigest(),
            "source_readset_bytes":len(source_readset),
            "source_readset_sha256":hashlib.sha256(source_readset).hexdigest()},
                            ensure_ascii=False, separators=(",", ":")).encode()
        if len(header) + len(body) + 1 <= _DETAIL_SESSION_PROJECTION_MAX_BYTES:
            _atomic_private_bytes(target, header + b"\n" + body)
    except (OSError, ValueError, TypeError):
        return None
    return None


def _sealed_signal_tail_cannot_cover(path: Path, *, day: str, targets: Mapping[str, tuple[str, int]],
                                    maximum_scan_rows: int) -> bool:
    """Use an exact closed shard only to prove the bounded raw lookup cannot succeed.

    The last N rows *of this date* are a superset of that date's rows in
    the last N journal records. A missing target there cannot be found by
    the bounded reverse reader. Presence is not a raw coverage proof.
    """
    try:
        import polars as pl
    except ImportError:
        return False
    try:
        info = captured_paper_source_stat(path)
        generation = metadata_signature(info)
        if not info.st_size or sealed_projection_bytes(path) != info.st_size:
            return False
        index = _load_persistent_ledger_index(path, recorded_at_fallback=False, stat=info)
        if (index is None or index.scanned_offset != info.st_size
                or (index.device, index.inode, index.observed_size, index.modified_ns, index.changed_ns) != generation
                or index.journal_head != head_for_source_generation(path, generation)):
            return False
        verified = _validated_projected_ledger_session_file(path, index=index, session_date=day,
            projected_schema=_SIGNAL_PAGE_COLUMN_TYPES, load_body=False)
        if verified is None:
            return False
        tail = pl.scan_parquet(verified.path).select("session_date", "market", "signal_id", "symbol").tail(maximum_scan_rows)
        counts = {(market, signal_id): count for market, signal_id, count in (
            tail.filter(pl.col("session_date") == day).group_by("market", "signal_id")
            .agg(pl.col("symbol").n_unique().alias("symbol_count")).collect().iter_rows())}
        return (any(counts.get((market, signal_id), 0) < count for market, (signal_id, count) in targets.items())
                and _projected_file_signature(verified.path) == verified.signature
                and metadata_signature(path.stat()) == generation
                and head_for_source_generation(path, generation) == index.journal_head)
    except (OSError, TypeError, ValueError, pl.exceptions.PolarsError):
        return False  # Keep the original authority reader on an uncertain shortcut.


def _latest_committed_signal_rows(root: Path, state: Mapping[str, Any], *, day: str,
                                  mode: str, maximum_scan_rows: int, _batch_decode: bool = True,
                                  _narrow_projection: bool = False, _reuse_verified: bool = True,
                                  _hot_first: bool = True) -> list[dict[str, Any]] | None:
    """Read complete current decisions, not every superseded opening revision.

    Stop only after every selected committed mode's declared symbol count was
    found under its exact immutable signal ID. A bounded tail is NOT proof of
    completeness: missing/invalid identities or counts retain the full reader.
    The caller's ordinary committed-paper guard remains mandatory at the API.
    """
    from stockagent.live.tw_day_trade_service_sync import captured_paper_object

    targets = {}
    enabled = state.get("enabled_markets")
    modes = state.get("modes") or {}
    # This is the latest *committed decision* of each enabled strategy for
    # today, not a history query. The pinned engine state is authoritative
    # about when it advanced a strategy. Prior-session inventory is not an
    # instruction to search the entire signal ledger for another decision.
    current = datetime.now(TAIPEI).date().isoformat()
    committed_current_scope = (
        day == current and captured_paper_object(root / "state.json") is not None
        and isinstance(enabled, list) and bool(enabled)
        and set(enabled) <= modes.keys()
        and any(isinstance(modes[m], Mapping) and modes[m].get("session_date") == day for m in enabled)
    )
    selected_prior = False
    for market, item in modes.items():
        if (enabled is not None and market not in enabled) or (mode and mode != "all" and market != mode):
            continue
        if not isinstance(item, Mapping):
            return None
        mode_day = str(item.get("session_date") or "")
        if mode_day != day:
            if not (committed_current_scope and
                    re.fullmatch(r"\d{4}-\d{2}-\d{2}", mode_day) and mode_day < day):
                return None
            selected_prior = True
            continue
        signal_id, count = item.get("signal_id"), item.get("target_symbol_count")
        if not isinstance(signal_id, str) or not signal_id or type(count) is not int or count <= 0:
            return None
        targets[str(market)] = (signal_id, count)
    if not targets:
        return [] if selected_prior else None
    if sum(count for _, count in targets.values()) > maximum_scan_rows:
        return None
    try:
        target_needles = tuple(signal_id.encode("utf-8") for signal_id, _ in targets.values())
    except UnicodeEncodeError:
        return None  # The full reader retains unusual escaped-identity semantics.
    path = root / "signals.jsonl"
    projection = (
        _managed_latest_signal_projection(path, day, targets,
            (mode,) if mode and mode != "all" else enabled if enabled is not None else (state.get("modes") or {}))
        if _narrow_projection and _reuse_verified else None
    )
    if _narrow_projection and _reuse_verified:
        if projection is not None:
            delta_rows = projection.read(lambda suffix: _decode_latest_signal_append(suffix, day=day, targets=targets))
            if delta_rows is not None:
                return delta_rows
        cached_rows = _bounded_latest_signal_read_model(path, day=day, targets=targets)
        if cached_rows is not None:
            if projection is not None:
                projection.seed(cached_rows)
            return cached_rows
        if _sealed_signal_tail_cannot_cover(path, day=day, targets=targets, maximum_scan_rows=maximum_scan_rows):
            return None
    # Filtering a mode does not move its committed rows to the end of the
    # shared journal: every other model may have appended a complete grid
    # since then. Budget the whole enabled cohort, not only the selected mode.
    # Completeness, never this estimate, still decides admission.
    cohort_rows = sum(
        item["target_symbol_count"]
        for market, item in (state.get("modes") or {}).items()
        if (enabled is None or market in enabled) and isinstance(item, Mapping)
        and str(item.get("session_date") or "") == day
        and type(item.get("target_symbol_count")) is int
        and item["target_symbol_count"] > 0
    )
    copy_budget = min(256 * 1024**2, max(8 * 1024**2,
        cohort_rows * 8192))
    copied = capture_committed_journal_tail(path, maximum_bytes=copy_budget,
        reuse_verified=_reuse_verified, required_markers=target_needles)
    before = metadata_signature(copied["info"] if copied is not None else path.stat())
    rows: dict[tuple[str, str], dict[str, Any]] = {}
    counts = {market: 0 for market in targets}
    scanned = 0
    decoder = (_latest_signal_narrow_decoder() if _narrow_projection else
               _ProjectionDecoder() if _NATIVE_HISTORY_POINTS else None)
    # Managed history may be hundreds of GB. Opening the entire chain to
    # load one current decision is unnecessary. If this verified window is
    # insufficient, keep the canonical indexed/full-detail fallback below.
    lower = 0
    hot_boundary = False
    if copied is not None:
        reader = nullcontext(io.BytesIO(copied["data"]))
    elif _managed_journal(path):
        lower = max(0, before[2] - copy_budget)
        if _hot_first:
            sealed = sealed_projection_bytes(path)
            if lower < sealed < before[2]:
                # Sparse install/reseal accepts only an actual complete-record
                # boundary. New complete decisions usually fit in the C tail;
                # don't decompress old chunks to look for rows we already got.
                # A selected older mode (or short tail) still uses the exact
                # original bounded scan and then the existing indexed fallback.
                lower, hot_boundary = sealed, True
        reader = open_paper_journal_range(path, minimum_offset=lower)
    else:
        reader = open_paper_journal(path, "rb")
    with reader as handle:
        if copied is None and metadata_signature(os.fstat(handle.fileno())) != before:
            raise DashboardSnapshotChanged("signal journal changed before latest-decision read")
        cursor, remainder = len(copied["data"]) if copied is not None else before[2], b""
        handle.seek(max(lower, cursor - 1))
        if cursor and handle.read(1) != b"\n":
            return None
        while cursor > lower and scanned < maximum_scan_rows:
            size = min(1 << 20, cursor - lower)
            cursor -= size
            handle.seek(cursor)
            chunk = handle.read(size)
            if len(chunk) != size:
                raise DashboardSnapshotChanged("signal journal truncated during latest-decision read")
            lines = (chunk + remainder).split(b"\n")
            complete_start = (not cursor and (copied is None or copied["start"] == 0)
                              or hot_boundary and cursor == lower)
            remainder = b"" if complete_start else lines[0]
            if len(remainder) > _MAX_LEDGER_LINE_BYTES:
                raise ValueError("dashboard ledger line is too large")
            ordered = list(reversed(lines if complete_start else lines[1:]))
            batch = _decode_committed_signal_batch(ordered, target_needles, decoder) if _batch_decode else None
            for line_index, line in enumerate(ordered):
                if not line.strip():
                    continue
                if len(line) > _MAX_LEDGER_LINE_BYTES:
                    raise ValueError("dashboard ledger line is too large")
                scanned += 1
                # This is a complete-committed-decision query, not a journal
                # syntax audit. A different revision must not block it (or
                # allocate its wide feature object). Without any JSON escapes,
                # a selected string ID must occur literally in the bytes.
                # Escaped/unknown headers retain strict decoding; a selected
                # malformed row still raises, and missing counts still fall
                # back to the full reader. Source/commit quarantine is intact.
                if (line.startswith(b"{") and line.endswith(b"}")
                        and b'"signal_id"' in line and b"\\" not in line
                        and not any(needle in line for needle in target_needles)):
                    if scanned >= maximum_scan_rows:
                        break
                    continue
                if batch is not None:
                    row = batch.get(line_index)
                elif decoder is not None:
                    try:
                        row = decoder.decode(line)
                    except _ProjectionDecodeError:
                        # Preserve the canonical JSON extensions (for example
                        # NaN diagnostics) and ordinary corruption errors.
                        row = json.loads(line)
                else:
                    row = json.loads(line)
                if _narrow_projection:
                    if isinstance(row, _HistoryPointStorage):
                        row = {name: value for name in _SIGNAL_PAGE_COLUMN_TYPES
                               if (value := getattr(row, name)) is not _PROJECTION_UNSET}
                    elif isinstance(row, dict):
                        row = {key: value for key, value in row.items() if key in _SIGNAL_PAGE_COLUMN_TYPES}
                if isinstance(row, dict):
                    market = row.get("market")
                    target = targets.get(market)
                    if (target is not None and row.get("session_date") == day
                            and row.get("signal_id") == target[0]):
                        symbol = row.get("symbol")
                        if not isinstance(symbol, str) or not symbol:
                            return None
                        key = (market, symbol)
                        if key not in rows:
                            rows[key] = row
                            counts[market] += 1
                            if counts[market] > target[1]:
                                return None
                        if all(counts[m] == count for m, (_, count) in targets.items()):
                            if copied is not None:
                                accept_committed_journal_tail(path, copied, relative_start=cursor)
                            elif (metadata_signature(os.fstat(handle.fileno())) != before
                                    or metadata_signature(path.stat()) != before):
                                raise DashboardSnapshotChanged("signal journal changed during latest-decision read")
                            result = list(reversed(rows.values()))
                            if projection is not None:
                                # Full oracle only on first use, repair or
                                # incompatible publication; later descendants
                                # read their exact delta and keep other modes.
                                projection.seed(result)
                            elif _narrow_projection:
                                readset = copied["data"] if copied is not None else None
                                if copied is None and before[2] - cursor <= 256 * 1024**2:
                                    handle.seek(cursor)
                                    readset = handle.read(before[2] - cursor)
                                    if metadata_signature(path.stat()) != before:
                                        raise DashboardSnapshotChanged("signal source changed before read model publication")
                                _bounded_latest_signal_read_model(path, day=day, targets=targets,
                                    rows=result, source_generation=before, source_readset=readset)
                            return result
                if scanned >= maximum_scan_rows:
                    break
    if hot_boundary:
        return _latest_committed_signal_rows(root, state, day=day, mode=mode,
            maximum_scan_rows=maximum_scan_rows, _batch_decode=_batch_decode,
            _narrow_projection=_narrow_projection, _reuse_verified=_reuse_verified, _hot_first=False)
    if copied is not None and copied.get("reused"):
        return _latest_committed_signal_rows(root, state, day=day, mode=mode,
            maximum_scan_rows=maximum_scan_rows, _batch_decode=_batch_decode,
            _narrow_projection=_narrow_projection, _reuse_verified=False, _hot_first=_hot_first)
    return None


@_singleflight_detail_page
def build_dashboard_signal_page(
    *,
    state_dir: Path,
    session_date: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    mode: str = "",
    symbol: str = "",
    status: str = "all",
    hide_zero_targets: bool = False,
    revision_scope: str = "all",
    offset: int = 0,
    limit: int = 250,
    maximum_scan_rows: int = 100_000,
    timing_ms: dict[str, float] | None = None,
    _allow_narrow_projection: bool = True,
) -> dict[str, Any]:
    """Return a bounded, server-filtered page from the append-only signal ledger."""

    stage_started = time.perf_counter()

    def mark_stage(name: str) -> None:
        nonlocal stage_started
        if timing_ms is not None:
            completed = time.perf_counter()
            timing_ms[name] = round((completed - stage_started) * 1_000, 3)
            stage_started = completed

    if offset < 0:
        raise ValueError("offset must be non-negative")
    if not 1 <= limit <= 1_000:
        raise ValueError("limit must be between 1 and 1000")
    if revision_scope not in {"all", "latest"}:
        raise ValueError("revision_scope must be all or latest")
    root = Path(state_dir)
    state = _object(root / "state.json")
    superseded_signals = _committed_scoped_repair_superseded_signals(state)
    configured_markets = state.get("enabled_markets")
    enabled_markets = (
        frozenset(str(market) for market in configured_markets)
        if isinstance(configured_markets, list)
        else None
    )
    state_signal_signature = tuple(
        sorted(
            (
                str(market),
                str(raw_mode.get("session_date") or ""),
                str(raw_mode.get("initial_capital_twd") or ""),
                str(raw_mode.get("signal_source_path") or ""),
                str(raw_mode.get("signal_id") or ""),
                str(raw_mode.get("target_symbol_count") or ""),
            )
            for market, raw_mode in (state.get("modes") or {}).items()
            if isinstance(raw_mode, Mapping)
        )
    )
    current_state_dates = sorted(
        {
            str(raw_mode.get("session_date") or "")[:10]
            for raw_mode in (state.get("modes") or {}).values()
            if isinstance(raw_mode, Mapping) and raw_mode.get("session_date")
        }
    )
    latest_state_date = current_state_dates[-1] if current_state_dates else None
    requested_single_date = (
        str(start_date)
        if start_date and end_date and str(start_date) == str(end_date)
        else str(session_date)
        if session_date
        else None
    )
    use_latest_session_fast_path = bool(
        requested_single_date
        and latest_state_date
        and requested_single_date == latest_state_date
    )
    # Capture the acknowledged signal bytes before calendar/archive discovery,
    # overlays or catalog loading. Those independent operations can take
    # seconds on a cold filesystem; copying afterwards needlessly requires
    # the live journal to remain idle for all of that work.
    attempted_latest = (use_latest_session_fast_path and _allow_narrow_projection
                        and revision_scope == "latest" and not (root / OVERNIGHT_SIGNAL_HISTORY_FILENAME).is_file())
    early_latest_rows = (
        _latest_committed_signal_rows(root, state, day=latest_state_date,
            mode=str(mode or "").strip(), maximum_scan_rows=maximum_scan_rows,
            _narrow_projection=True)
        if attempted_latest
        else None
    )
    mark_stage("early_latest_signal_projection")
    observed = datetime.now(timezone.utc)
    requested_end = str(end_date or session_date or start_date or "").strip()
    try:
        requested_end_day = (
            datetime_date.fromisoformat(requested_end) if requested_end else None
        )
    except ValueError:
        # The range validator below owns the public error. Keep the usual
        # calendar path here rather than giving malformed input new behavior.
        requested_end_day = None
    available_session_dates = _available_session_dates(
        root=root,
        state=state,
        observed=observed,
        include_ledger_dates=not use_latest_session_fast_path,
        # Signal/position archives already enumerate execution sessions. The
        # benchmark curve must not be decoded just to populate a detail filter.
        include_benchmark_history_dates=False,
        include_preopen_session=bool(start_date or end_date or session_date)
        and (
            requested_end_day is None
            or requested_end_day >= observed.astimezone(TAIPEI).date()
        ),
        ledger_filenames=("signals.jsonl",),
    )
    selected_start_date, selected_end_date, selected_session_dates = (
        _select_session_range(
            start_date=start_date,
            end_date=end_date,
            session_date=session_date,
            available=available_session_dates,
        )
    )
    mark_stage("date_selection")
    normalized_mode = str(mode or "").strip()
    normalized_symbol = str(symbol or "").strip().casefold()
    normalized_status = str(status or "all").strip().casefold()
    signal_path = root / "signals.jsonl"
    signal_stat = captured_paper_source_stat(signal_path)
    formal_signal_path = root / OVERNIGHT_SIGNAL_HISTORY_FILENAME
    try:
        formal_signal_stat = formal_signal_path.stat()
        formal_signal_signature = metadata_signature(formal_signal_stat)
    except FileNotFoundError:
        formal_signal_signature = None
    formal_signal_record_count = 0
    overnight_history_path = root / OVERNIGHT_HISTORY_FILENAME
    if overnight_history_path.is_file():
        overnight_history = _object(overnight_history_path)
        if overnight_history.get("product") == "tw_overnight":
            formal_signal_record_count = int(overnight_history.get("signal_count") or 0)
    futures_catalog = load_stock_futures_catalog()
    cache_key = (
        root.resolve(),
        signal_stat.st_dev,
        signal_stat.st_ino,
        signal_stat.st_size,
        signal_stat.st_mtime_ns,
        signal_stat.st_ctime_ns,
        formal_signal_signature,
        tuple(selected_session_dates),
        # Equal trading-day sets do not imply equal response envelopes:
        # a holiday boundary must retain the user's exact selected dates.
        selected_start_date,
        selected_end_date,
        normalized_mode,
        normalized_symbol,
        normalized_status,
        hide_zero_targets,
        revision_scope,
        int(offset),
        int(limit),
        int(maximum_scan_rows),
        tuple(sorted(enabled_markets)) if enabled_markets is not None else None,
        state_signal_signature,
        tuple(sorted(superseded_signals)),
        # Quote-only revisions are handled by the exact position overlay below.
        # They must not rebuild the complete immutable signal-history query.
        futures_catalog.revision,
    )
    observed_monotonic = time.monotonic()
    with _SIGNAL_PAGE_CACHE_LOCK:
        cached_entry = _SIGNAL_PAGE_CACHE.get(cache_key)
    mark_stage("cache_lookup")
    if cached_entry is not None:
        current_position_overlays, overlay_signature = _signal_position_overlays(
            state, rows=list(cached_entry.source_rows))
        overlays_changed = overlay_signature != cached_entry.overlay_signature
        archives_changed = any(_signal_position_source_signature(Path(path)) != signature
                               for path, signature in cached_entry.position_sources)
        resolved_record_count = (
            _signal_page_record_count(signal_path)
            if cached_entry.payload.get("record_count_pending") else None
        )
        position_sources = cached_entry.position_sources
        if overlays_changed or archives_changed:
            overlays, position_sources = _signal_page_position_overlays(
                root, state, list(cached_entry.source_rows), current_position_overlays)
            rows = _overlay_signal_page_rows(cached_entry.source_rows, overlays, futures_catalog)
        else:
            rows = cached_entry.payload["rows"]
        # An independent completion can change positions without appending a
        # signal or incrementing the content revision. Reapply only the saved
        # page rows, never rescan the full canonical history for this update.
        check_features = bool(rows) and (
            overlays_changed
            or observed_monotonic - cached_entry.feature_checked_at
            >= _SIGNAL_FEATURE_PAGE_CHECK_INTERVAL_SECONDS
        )
        if not overlays_changed and not archives_changed and not check_features and resolved_record_count is None:
            mark_stage("cache_hit")
            return _overlay_broker_first_execution(dict(cached_entry.payload), state)
        refreshed_drivers = (
            _lookup_signal_feature_drivers(state_dir=root, state=state, rows=rows)
            if check_features else cached_entry.payload["feature_drivers_by_signal"]
        )
        updated_page = {
            **cached_entry.payload,
            "rows": rows,
            "feature_drivers_by_signal": refreshed_drivers,
        }
        if resolved_record_count is not None:
            updated_page["record_count"] = resolved_record_count + cached_entry.record_count_extra
            updated_page["record_count_pending"] = False
        updated_entry = _SignalPageCacheEntry(
            payload=updated_page,
            source_rows=cached_entry.source_rows,
            overlay_signature=overlay_signature,
            feature_checked_at=(
                observed_monotonic if check_features
                else cached_entry.feature_checked_at
            ),
            record_count_extra=cached_entry.record_count_extra,
            position_sources=position_sources,
        )
        with _SIGNAL_PAGE_CACHE_LOCK:
            if _SIGNAL_PAGE_CACHE.get(cache_key) is cached_entry:
                _SIGNAL_PAGE_CACHE[cache_key] = updated_entry
        mark_stage("cache_refresh")
        return _overlay_broker_first_execution(dict(updated_page), state)
    signal_frame: Any | None = None
    signal_projection_complete = False
    signal_source_paths: dict[str, Any] = {}
    polars_module: Any | None = None
    narrow_projection_paths: dict[
        str, tuple[Path, tuple[int, int, int, int, int]]
    ] = {}
    narrow_memory_frames: dict[str, Any] = {}
    narrow_full_schema: Any | None = None
    narrow_source_rows: int | None = None
    # Latest-day progressive signals can contain hundreds of full-universe
    # revisions. Date selection is cheap above, but a capped raw-row read here
    # both loses revisions and allocates huge Python objects for a tiny page.
    # Latest and historical dates share the same complete session projections.
    latest_rows = early_latest_rows if attempted_latest else (
        _latest_committed_signal_rows(root, state, day=latest_state_date,
            mode=normalized_mode, maximum_scan_rows=maximum_scan_rows, _narrow_projection=True)
        if _allow_narrow_projection and revision_scope == "latest" and latest_state_date in selected_session_dates
        and not formal_signal_path.is_file() else None)
    latest_session_only = latest_rows is not None and selected_session_dates == [latest_state_date]
    latest_already_selected = False
    if latest_session_only:
        rows_by_session = {latest_state_date: latest_rows}
        import polars as pl

        polars_module = pl
        signal_frame = pl.from_dicts(latest_rows, schema=_projected_ledger_schema(pl, _SIGNAL_PAGE_COLUMN_TYPES), strict=False)
        if signal_frame.height:
            signal_frame = signal_frame.drop(column for column, count in zip(
                signal_frame.columns, signal_frame.null_count().row(0), strict=True)
                if count == signal_frame.height)
        if not signal_frame.height or not _SIGNAL_PAGE_REQUIRED_COLUMNS.issubset(signal_frame.columns):
            # Legacy/incomplete rows keep the existing strict JSON semantics;
            # do not synthesize execution facts just to satisfy a vectorized
            # summary, and do not turn a verified latest decision into a 500.
            signal_frame = None
            polars_module = None
            if latest_rows:
                latest_rows = _latest_committed_signal_rows(root, state, day=latest_state_date,
                    mode=normalized_mode, maximum_scan_rows=maximum_scan_rows)
            if latest_rows is None:
                raise DashboardSnapshotChanged("complete latest decisions changed during compatibility read")
            rows_by_session = {latest_state_date: latest_rows}
        signal_projection_complete = True
    elif not selected_session_dates:
        rows_by_session = {}
    else:
        signal_index = _ledger_session_index(
            signal_path,
            recorded_at_fallback=False,
        )
        if latest_rows is not None and signal_index is not None and metadata_signature(signal_stat) != (
            signal_index.device, signal_index.inode, signal_index.observed_size,
            signal_index.modified_ns, signal_index.changed_ns,
        ):
            # The current decision and historical index must share one source
            # generation. Fall back to the ordinary fenced reader on a race.
            latest_rows = None
        selected_spans = (
            sorted(
                (start, end, session_date)
                for session_date in selected_session_dates
                for start, end in signal_index.spans.get(session_date, ())
            )
            if signal_index is not None
            else []
        )
        if (
            _allow_narrow_projection
            and signal_index is not None
            and not formal_signal_path.is_file()
            # Latest-decision projections are already reduced per session;
            # later pages must not fall back to the full revision archive.
            and (revision_scope == "latest" or offset + limit <= 1_000)
        ):
            projection_dates = (
                [day for day in selected_session_dates if day != latest_state_date]
                if latest_rows is not None else selected_session_dates
            )
            if len(projection_dates) == 1 and signal_index.journal_head:
                day = projection_dates[0]
                spans = signal_index.spans.get(day)
                folder = _detail_session_projection_root(signal_path, _SIGNAL_PAGE_COLUMN_TYPES) if spans else None
                if (folder is not None and not ((folder / f"{day}.json").exists() and
                                                (folder / f"{day}.parquet").exists())):
                    from scripts.maintain_public_signal_read_model import restore_one_signal_day, signal_read_tmpfs
                    destination = folder.parent
                    scratch = _SIGNAL_READ_SCRATCH.get()
                    if scratch is not None and signal_read_tmpfs(Path("/dev/shm")):
                        # Volatile public read-through: a source-backed read
                        # never needs permission to grow the Windows VHDX.
                        destination = Path(scratch[0].enter_context(tempfile.TemporaryDirectory(
                            prefix="closed-signal-day-", dir="/dev/shm")))
                    available = restore_one_signal_day(signal_path, destination, folder.name, day,
                        generation=(signal_index.device,signal_index.inode,signal_index.observed_size,
                                    signal_index.modified_ns,signal_index.changed_ns),
                        head=signal_index.journal_head, lineage=signal_index.lineage, spans=spans,
                        maximum_bytes=_DETAIL_SESSION_PROJECTION_MAX_BYTES)
                    if available and destination != folder.parent:
                        scratch[1][folder.name] = destination
            narrow = _narrow_signal_page_projection(
                signal_path,
                index=signal_index,
                selected_session_dates=projection_dates,
                mode=normalized_mode,
                revision_scope=revision_scope,
            )
            large_projection = any(
                sum(end - start for start, end in signal_index.spans.get(day, ()))
                > _COLUMNAR_LEDGER_MAX_BYTES for day in projection_dates
            )
            if narrow is None and (latest_rows is not None or large_projection):
                # After a cold restart or ledger replacement, only stale
                # shards need rebuilding. Bound their memory; when a verified
                # latest decision is available it needs no full-day shard.
                rebuilt = False
                for day in projection_dates:
                    if not signal_index.spans.get(day):
                        continue
                    if _validated_projected_ledger_session_file(
                        signal_path, index=signal_index, session_date=day,
                        projected_schema=_SIGNAL_PAGE_COLUMN_TYPES, load_body=False,
                    ) is None:
                        proof = {}
                        if not _materialize_projected_ledger_session_bounded(
                            signal_path, index=signal_index, session_date=day,
                            projected_schema=_SIGNAL_PAGE_COLUMN_TYPES, diagnostic=proof,
                        ):
                            if str(proof.get("reason") or "").startswith("source_generation_changed_"):
                                raise DashboardSnapshotChanged("signal source changed during bounded derivation")
                            break
                        rebuilt = True
                else:
                    if rebuilt:
                        narrow = _narrow_signal_page_projection(
                            signal_path, index=signal_index, selected_session_dates=projection_dates,
                            mode=normalized_mode, revision_scope=revision_scope,
                        )
                if narrow is None and large_projection:
                    # A failed bounded build must not immediately fall through
                    # to the unbounded full-width reader for a multi-GiB day.
                    # The gateway reports a retryable error, not partial data.
                    raise RuntimeError("complete historical signal projection is not ready")
            if narrow is not None:
                signal_frame, narrow_projection_paths, narrow_full_schema, narrow_source_rows = narrow
                import polars as pl

                polars_module = pl
                # Only this branch has verified per-session latest views. Their
                # session dates are disjoint. The separate in-memory current day
                # (if any) must receive the identical reduction before union.
                latest_already_selected = revision_scope == "latest" and _SIGNAL_PAGE_REQUIRED_COLUMNS.issubset(narrow_full_schema)
                if latest_rows is not None:
                    latest_frame = pl.from_dicts(
                        latest_rows, schema=_projected_ledger_schema(pl, _SIGNAL_PAGE_COLUMN_TYPES),
                        strict=False,
                    )
                    if latest_frame.height:
                        latest_frame = latest_frame.drop(column for column, count in zip(
                            latest_frame.columns, latest_frame.null_count().row(0), strict=True)
                            if count == latest_frame.height)
                    if not _SIGNAL_PAGE_REQUIRED_COLUMNS.issubset(latest_frame.columns):
                        # Sparse legacy records retain the full canonical path.
                        signal_frame = None
                        latest_rows = None
                        narrow_projection_paths = {}
                        narrow_full_schema = None
                        narrow_source_rows = None
                    else:
                        latest_frame = latest_frame.with_row_index("__projection_row")
                        narrow_memory_frames[latest_state_date] = latest_frame
                        merged_schema = dict(narrow_full_schema)
                        for column, dtype in latest_frame.schema.items():
                            merged_schema.setdefault(column, dtype)
                        narrow_full_schema = merged_schema
                        latest_narrow = latest_frame.select(
                            column for column in _SIGNAL_PAGE_NARROW_COLUMNS
                            if column in latest_frame.columns
                        )
                        if latest_already_selected:
                            latest_narrow = _select_latest_signal_symbols(latest_narrow, pl)
                        signal_frame = pl.concat([signal_frame, latest_narrow], how="diagonal_relaxed")
                        narrow_source_rows += latest_frame.height
                signal_projection_complete = signal_frame is not None
                latest_already_selected = latest_already_selected and signal_projection_complete
        # The recent-row cap is not a history contract. Exact per-session
        # projections let range queries include every canonical signal while
        # an append to one day invalidates only that day's derived shard.
        if (
            signal_frame is None
            and signal_index is not None
            and not formal_signal_path.is_file()
        ):
            import polars as pl

            projected_frames: list[tuple[int, Any]] = []
            for selected_date in selected_session_dates:
                spans = signal_index.spans.get(selected_date, ())
                if not spans:
                    continue
                # A historical account import can split the same session
                # into several append spans. The session reader preserves
                # their exact order. Signal selection/summary keys include
                # the date, so cross-date interleaving is irrelevant here
                # (unlike the equal-timestamp event stream below).
                frame = _projected_ledger_session_frame(
                    signal_path,
                    index=signal_index,
                    session_date=selected_date,
                    projected_schema=_SIGNAL_PAGE_COLUMN_TYPES,
                )
                if frame is None:
                    break
                if "signal_source_path" in frame.columns:
                    # A session can have thousands of signal rows but only a
                    # handful of source artifacts. Preserve exact page values
                    # without retaining the repeated full path string per row.
                    signal_source_paths[selected_date] = frame.get_column(
                        "signal_source_path"
                    ).cast(pl.Categorical)
                    frame = frame.drop("signal_source_path")
                projected_frames.append(
                    (spans[0][0], frame.with_row_index("__projection_row"))
                )
            else:
                if projected_frames:
                    polars_module = pl
                    signal_frame = pl.concat(
                        [frame for _, frame in sorted(projected_frames)],
                        how="diagonal_relaxed",
                        rechunk=False,
                    )
                    signal_projection_complete = True
        frame_cache_key = (
            signal_path.resolve(),
            (
                signal_index.device,
                signal_index.inode,
                signal_index.observed_size,
                signal_index.modified_ns,
                signal_index.changed_ns,
            )
            if signal_index is not None
            else None,
            tuple(selected_session_dates),
            int(maximum_scan_rows),
        )
        with _SIGNAL_LEDGER_FRAME_CACHE_LOCK:
            columnar = (
                _SIGNAL_LEDGER_FRAME_CACHE.get(frame_cache_key)
                if signal_frame is None else None
            )
        if columnar is None and signal_frame is None:
            columnar = _columnar_ledger_frame(
                signal_path,
                selected_spans=selected_spans,
                maximum_rows=maximum_scan_rows,
                projected_schema=_SIGNAL_PAGE_COLUMN_TYPES,
            )
            if columnar is not None and columnar[1].estimated_size() <= 64 << 20:
                final_signal_stat = captured_paper_source_stat(signal_path)
                if signal_index is not None and metadata_signature(final_signal_stat) == frame_cache_key[1]:
                    with _SIGNAL_LEDGER_FRAME_CACHE_LOCK:
                        if len(_SIGNAL_LEDGER_FRAME_CACHE) >= 2:
                            _SIGNAL_LEDGER_FRAME_CACHE.pop(
                                next(iter(_SIGNAL_LEDGER_FRAME_CACHE))
                            )
                        _SIGNAL_LEDGER_FRAME_CACHE[frame_cache_key] = columnar
        if columnar is not None:
            polars_module, candidate_frame = columnar
            if _SIGNAL_PAGE_REQUIRED_COLUMNS.issubset(candidate_frame.columns):
                signal_frame = candidate_frame
        if signal_frame is not None:
            if not _SIGNAL_PAGE_REQUIRED_COLUMNS.issubset(signal_frame.columns):
                signal_frame = None
                signal_projection_complete = False
        if signal_frame is None:
            rows_by_session = _rows_for_sessions(
                signal_path,
                selected_session_dates,
                maximum_scan_rows,
            )

    current_rows: list[dict[str, Any]] = []
    if signal_frame is None:
        current_rows = [
            row
            for selected_date in selected_session_dates
            for row in rows_by_session.get(selected_date, ())
        ]
    formal_rows, formal_signal_total, _ = _bounded_parquet_history_rows(
        formal_signal_path,
        session_dates=selected_session_dates,
        maximum_rows=maximum_scan_rows,
    )
    if formal_rows:
        if signal_frame is not None:
            current_rows = signal_frame.to_dicts()
            signal_frame = None
            polars_module = None
        # A current real-time row supersedes the counterfactual row for the
        # same signal identity.  Historical data never overwrite live proof.
        combined = formal_rows + current_rows
        deduplicated_rows: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in combined:
            identity = (
                str(row.get("session_date") or "")[:10],
                str(row.get("market") or ""),
                str(row.get("symbol") or ""),
            )
            deduplicated_rows[identity] = row
        current_rows = list(deduplicated_rows.values())
        if len(current_rows) > maximum_scan_rows:
            current_rows.sort(
                key=lambda row: (
                    str(row.get("session_date") or ""),
                    str(row.get("market") or ""),
                    str(row.get("symbol") or ""),
                )
            )
            current_rows = current_rows[-maximum_scan_rows:]
    if revision_scope == "latest" and not latest_session_only and not (
        latest_already_selected and signal_frame is not None and not formal_rows
    ):
        # Historical views still use the complete, source-verified projection;
        # choose revisions BEFORE symbol/status filters, so a filter cannot
        # resurrect an old target that disappeared in a newer decision.
        if signal_frame is not None:
            pl = polars_module
            signal_frame = _select_latest_signal_symbols(signal_frame, pl)
        else:
            ids = {(row.get("session_date"), row.get("market")): row.get("signal_id") for row in current_rows}
            current = {}
            for row in current_rows:
                if row.get("signal_id") == ids[(row.get("session_date"), row.get("market"))]:
                    current[(row.get("session_date"), row.get("market"), row.get("symbol"))] = row
            current_rows = list(current.values())
    mark_stage("source_projection")

    def included(row: Mapping[str, Any]) -> bool:
        if (str(row.get("session_date") or "")[:10], str(row.get("market") or ""),
                str(row.get("signal_id") or "")) in superseded_signals:
            return False
        if (
            enabled_markets is not None
            and str(row.get("market") or "") not in enabled_markets
        ):
            return False
        if normalized_mode and normalized_mode != "all":
            if str(row.get("market") or "") != normalized_mode:
                return False
        if normalized_symbol:
            haystack = f"{row.get('symbol') or ''} {row.get('name') or ''}".casefold()
            if normalized_symbol not in haystack:
                return False
        if normalized_status == "blocked":
            return str(row.get("status") or "") not in {
                "ready",
                "partial_depth",
                "hold",
            }
        return True

    def sort_key(row: Mapping[str, Any]) -> tuple[float, int, float, str, str]:
        weight = _finite_float(row.get("target_weight"))
        resolved = weight if weight is not None else 0.0
        return (
            -abs(resolved),
            -int(str(row.get("session_date") or "0000-00-00").replace("-", "")),
            -resolved,
            str(row.get("market") or ""),
            str(row.get("symbol") or ""),
        )

    filtered: list[dict[str, Any]] = []
    filtered_frame: Any | None = None
    if signal_frame is None:
        filtered = [row for row in current_rows if included(row)]
        filtered.sort(key=sort_key)
        source_rows_scanned = len(current_rows)
        filtered_total = len(filtered)
    else:
        pl = polars_module
        predicate = pl.lit(True)
        for repaired_day, repaired_market, original_id in sorted(superseded_signals):
            predicate &= ~(
                (pl.col("session_date").fill_null("") == repaired_day)
                & (pl.col("market").fill_null("") == repaired_market)
                & (pl.col("signal_id").fill_null("") == original_id)
            )
        if enabled_markets is not None:
            predicate &= pl.col("market").fill_null("").is_in(
                sorted(enabled_markets)
            )
        if normalized_mode and normalized_mode != "all":
            predicate &= pl.col("market").fill_null("") == normalized_mode
        if normalized_symbol:
            # Python casefold is the existing exact search contract (including
            # Unicode names). Apply it to just the two string columns instead
            # of decoding millions of wide signal dictionaries.
            name = (
                pl.col("name") if "name" in signal_frame.columns
                else pl.lit(None).alias("name")
            )
            predicate &= pl.struct(pl.col("symbol"), name).map_elements(
                lambda row: normalized_symbol in (
                    f"{row['symbol'] or ''} {row['name'] or ''}".casefold()
                ),
                return_dtype=pl.Boolean,
            )
        if normalized_status == "blocked":
            predicate &= ~pl.col("status").fill_null("").is_in(
                ["ready", "partial_depth", "hold"]
            )
        resolved_weight = (
            pl.col("target_weight").cast(pl.Float64, strict=False).fill_null(0.0)
        )
        filtered_frame = (
            signal_frame.filter(predicate)
            .with_columns(
                resolved_weight.alias("__resolved_weight"),
                resolved_weight.abs().alias("__absolute_weight"),
            )
        )
        source_rows_scanned = narrow_source_rows if narrow_source_rows is not None else signal_frame.height
        filtered_total = filtered_frame.height
    mark_stage("filter")
    capitals = {
        str(market): _finite_float(raw_mode.get("initial_capital_twd"))
        for market, raw_mode in (state.get("modes") or {}).items()
        if isinstance(raw_mode, Mapping)
    }
    current_signal_ids: dict[tuple[str, str], str] = {}
    if signal_frame is not None and filtered_frame is None:
        for row_date, market, signal_id in signal_frame.select(
            "session_date", "market", "signal_id"
        ).iter_rows():
            row_date = str(row_date or "")[:10]
            market = str(market or "")
            signal_id = str(signal_id or "")
            if row_date and market and signal_id:
                current_signal_ids[(row_date, market)] = signal_id
    elif signal_frame is None:
        for row in current_rows:
            row_date = str(row.get("session_date") or "")[:10]
            market = str(row.get("market") or "")
            signal_id = str(row.get("signal_id") or "")
            if row_date and market and signal_id:
                current_signal_ids[(row_date, market)] = signal_id
    direction_summary: dict[str, dict[str, float | int]] = {
        stage: {
            "long_count": 0,
            "short_count": 0,
            "long_gross": 0.0,
            "short_gross": 0.0,
        }
        for stage in ("target", "actual")
    }
    summary_columns = [
        "session_date",
        "market",
        "signal_id",
        "target_weight",
        "filled_weight",
        "filled_shares",
        "ask",
        "bid",
        "sizing_open_price",
        "execution_price",
        "requested_shares",
        "reason",
        "status",
        "symbol",
    ]
    if (
        filtered_frame is not None
        and "inventory_weight_after" in filtered_frame.columns
    ):
        summary_columns.append("inventory_weight_after")

    def summary_rows():
        if filtered_frame is not None:
            return
        candidates = (
            filtered_frame.select(summary_columns).iter_rows(named=True)
            if filtered_frame is not None
            else iter(filtered)
        )
        for row in candidates:
            identity = (
                str(row.get("session_date") or "")[:10],
                str(row.get("market") or ""),
            )
            current_signal_id = current_signal_ids.get(identity)
            if (
                not current_signal_id
                or str(row.get("signal_id") or "") == current_signal_id
            ):
                yield row

    opening_execution_audit: dict[str, dict[str, Any]] = {}
    if filtered_frame is not None and signal_frame is not None:
        # Only the selected range, filters, source revision, and fallback
        # capitals affect this complete-history aggregate. Page position and
        # limit affect neither it nor the current-signal-id selection.
        summary_key = (
            root.resolve(),
            signal_stat.st_dev,
            signal_stat.st_ino,
            signal_stat.st_size,
            signal_stat.st_mtime_ns,
            signal_stat.st_ctime_ns,
            formal_signal_signature,
            tuple(selected_session_dates),
            normalized_mode,
            normalized_symbol,
            normalized_status,
            int(maximum_scan_rows),
            tuple(sorted(enabled_markets)) if enabled_markets is not None else None,
            tuple(sorted(superseded_signals)),
            tuple(sorted(capitals.items())),
            revision_scope,
        )
        with _SIGNAL_RANGE_SUMMARY_CACHE_LOCK:
            cached_summary = _SIGNAL_RANGE_SUMMARY_CACHE.get(summary_key)
        if cached_summary is None:
            computed_summary = _summarize_columnar_signals(
                signal_frame, filtered_frame, capitals,
                latest_rows_proven=latest_already_selected and not formal_rows,
            )
            with _SIGNAL_RANGE_SUMMARY_CACHE_LOCK:
                if len(_SIGNAL_RANGE_SUMMARY_CACHE) >= _SIGNAL_RANGE_SUMMARY_CACHE_MAX_ENTRIES:
                    _SIGNAL_RANGE_SUMMARY_CACHE.pop(next(iter(_SIGNAL_RANGE_SUMMARY_CACHE)))
                _SIGNAL_RANGE_SUMMARY_CACHE[summary_key] = computed_summary
            cached_summary = computed_summary
        # The per-request audit below adds state-derived expected row counts;
        # never mutate the reusable source aggregate in place.
        direction_summary, opening_execution_audit = deepcopy(cached_summary)
    for row in summary_rows():
        target = _finite_float(row.get("target_weight")) or 0.0
        market = str(row.get("market") or "unknown")
        capital = _finite_float(row.get("sizing_capital_twd")) or capitals.get(market)
        entry_price = _finite_float(row.get("ask") if target > 0.0 else row.get("bid"))

        def executed_weight(explicit_key: str, shares_key: str) -> float:
            explicit = _finite_float(row.get(explicit_key))
            if explicit is not None:
                return explicit
            shares = _finite_float(row.get(shares_key)) or 0.0
            if not capital or not entry_price or target == 0.0:
                return 0.0
            return math.copysign(shares * entry_price / capital, target)

        values = {
            "target": target,
            "actual": (
                _finite_float(row.get("inventory_weight_after"))
                if row.get("inventory_weight_after") is not None
                else executed_weight("filled_weight", "filled_shares")
            ),
        }
        for stage, value in values.items():
            if value > 0.0:
                direction_summary[stage]["long_count"] += 1
                direction_summary[stage]["long_gross"] += value
            elif value < 0.0:
                direction_summary[stage]["short_count"] += 1
                direction_summary[stage]["short_gross"] += -value
        audit = opening_execution_audit.setdefault(
            market,
            {
                "model_signal_row_count": 0,
                "zero_target_row_count": 0,
                "nonzero_signal_count": 0,
                "opening_price_covered_count": 0,
                "opening_price_missing_count": 0,
                "execution_price_covered_count": 0,
                "requested_signal_count": 0,
                "filled_signal_count": 0,
                "unfilled_signal_count": 0,
                "below_one_board_lot_count": 0,
                "missing_open_symbols": [],
                "unfilled_reason_counts": {},
            },
        )
        audit["model_signal_row_count"] += 1
        if target == 0.0:
            audit["zero_target_row_count"] += 1
            continue
        audit["nonzero_signal_count"] += 1
        sizing_open = _finite_float(row.get("sizing_open_price"))
        if sizing_open is not None and sizing_open > 0.0:
            audit["opening_price_covered_count"] += 1
        else:
            audit["opening_price_missing_count"] += 1
            missing_symbols = audit["missing_open_symbols"]
            if len(missing_symbols) < 50:
                missing_symbols.append(str(row.get("symbol") or ""))
        execution_price = _finite_float(row.get("execution_price"))
        if execution_price is not None and execution_price > 0.0:
            audit["execution_price_covered_count"] += 1
        if int(row.get("requested_shares") or 0) > 0:
            audit["requested_signal_count"] += 1
        if int(row.get("filled_shares") or 0) > 0:
            audit["filled_signal_count"] += 1
        else:
            audit["unfilled_signal_count"] += 1
            reason = str(row.get("reason") or row.get("status") or "unknown")
            if reason == "below_one_board_lot":
                audit["below_one_board_lot_count"] += 1
            reason_counts = audit["unfilled_reason_counts"]
            reason_counts[reason] = int(reason_counts.get(reason, 0)) + 1

    single_selected_date = (
        selected_session_dates[0] if len(selected_session_dates) == 1 else None
    )
    for market, audit in opening_execution_audit.items():
        raw_mode = (state.get("modes") or {}).get(market)
        expected_rows = None
        if (
            single_selected_date
            and isinstance(raw_mode, Mapping)
            and str(raw_mode.get("session_date") or "") == single_selected_date
        ):
            expected_rows = int(raw_mode.get("target_symbol_count") or 0) or None
        audit["expected_model_signal_row_count"] = expected_rows
        audit["model_signal_rows_complete"] = (
            int(audit["model_signal_row_count"]) == expected_rows
            if expected_rows is not None
            else None
        )
        audit["unfilled_reason_counts"] = dict(
            sorted(
                audit["unfilled_reason_counts"].items(),
                key=lambda item: (-int(item[1]), str(item[0])),
            )
        )
    mark_stage("summary")

    # This is a display filter, not a change to the append-only signal ledger
    # or its complete-model audit. Apply it before pagination/counting and
    # after the audit; keep unknown weights and every nonzero target, including
    # targets too small for a board lot. Do not compare rounded percentages.
    if hide_zero_targets:
        if filtered_frame is not None:
            displayed_weight = pl.col("target_weight").cast(pl.Float64, strict=False)
            filtered_frame = filtered_frame.filter(
                (displayed_weight != 0.0).fill_null(True)
            )
            filtered_total = filtered_frame.height
        else:
            filtered = [
                row for row in filtered
                if _finite_float(row.get("target_weight")) != 0.0
            ]
            filtered_total = len(filtered)

    source_page = (
        [] if filtered_frame is not None and offset >= filtered_total else
        filtered_frame.top_k(
            min(offset + limit, filtered_total),
            by=[
                "__absolute_weight", "session_date", "__resolved_weight",
                "market", "symbol",
            ],
            reverse=[False, False, False, True, True],
        )
        .sort(
            [
                "__absolute_weight", "session_date", "__resolved_weight",
                "market", "symbol",
            ],
            descending=[True, True, True, False, False],
            nulls_last=True,
        )
        .slice(offset, limit)
        .drop("__resolved_weight", "__absolute_weight")
        .to_dicts()
        if filtered_frame is not None
        else filtered[offset : offset + limit]
    )
    if narrow_projection_paths:
        sealed_default_head = (
            signal_index.journal_head
            if offset == 0 and limit == 100 and revision_scope == "latest"
            and hide_zero_targets and not symbol and status == "all" and normalized_mode in {"", "all"}
            and selected_session_dates == [latest_state_date] and signal_index.journal_head
            and sealed_projection_bytes(signal_path) == signal_index.observed_size
            else None
        )
        complete_page = _rehydrate_narrow_signal_page(
            source_page, narrow_projection_paths, narrow_full_schema, narrow_memory_frames,
            sealed_default_head=sealed_default_head,
        )
        current_stat = captured_paper_source_stat(signal_path)
        if complete_page is None or metadata_signature(current_stat) != (
            signal_index.device, signal_index.inode,
            signal_index.observed_size, signal_index.modified_ns, signal_index.changed_ns,
        ):
            # A derived shard changed between validation and page assembly.
            # A bounded retry must not turn a source race into an unbounded
            # multi-GiB full-width read. The gateway can retry the committed
            # view; no mixed or partial page is returned.
            if large_projection or latest_rows is not None:
                raise DashboardSnapshotChanged("signal projection changed during page assembly")
            # Small legacy sources retain the original compatibility path.
            return build_dashboard_signal_page(
                state_dir=state_dir,
                session_date=session_date,
                start_date=start_date,
                end_date=end_date,
                revision_scope=revision_scope,
                mode=mode,
                symbol=symbol,
                status=status,
                hide_zero_targets=hide_zero_targets,
                offset=offset,
                limit=limit,
                maximum_scan_rows=maximum_scan_rows,
                timing_ms=timing_ms,
                _allow_narrow_projection=False,
            )
        source_page = complete_page
    base_rows: list[dict[str, Any]] = []
    for source_row in source_page:
        row = dict(source_row)
        projection_row = row.pop("__projection_row", None)
        if projection_row is not None:
            source_paths = signal_source_paths.get(
                str(row.get("session_date") or "")[:10]
            )
            if source_paths is not None and 0 <= int(projection_row) < len(source_paths):
                source_path = source_paths[int(projection_row)]
                if source_path is not None:
                    row["signal_source_path"] = source_path
        base_rows.append(row)
    current_position_overlays, overlay_signature = _signal_position_overlays(state, rows=base_rows)
    overlays, position_sources = _signal_page_position_overlays(root, state, base_rows, current_position_overlays)
    page = _overlay_signal_page_rows(base_rows, overlays, futures_catalog)
    feature_drivers_by_signal = _lookup_signal_feature_drivers(
        state_dir=root,
        state=state,
        rows=page,
    )
    mark_stage("page")
    signal_record_count = _signal_page_record_count(signal_path) if revision_scope == "all" else None
    record_count_extra = max(formal_signal_record_count, formal_signal_total)
    payload = {
        "schema_version": DASHBOARD_SCHEMA_VERSION,
        "simulation_only": True,
        "production_order_possible": False,
        "revision_scope": revision_scope,
        "session_date": selected_end_date,
        "start_date": selected_start_date,
        "end_date": selected_end_date,
        "session_dates": selected_session_dates,
        "available_session_dates": available_session_dates,
        "offset": offset,
        "limit": limit,
        "returned": len(page),
        "total": filtered_total,
        "has_more": offset + len(page) < filtered_total,
        "source_rows_scanned": source_rows_scanned,
        "scan_limit": maximum_scan_rows,
        "scan_limit_reached": (
            source_rows_scanned >= maximum_scan_rows and not signal_projection_complete
            or formal_signal_total > len(formal_rows)
        ),
        "record_count": (signal_record_count + record_count_extra
                         if signal_record_count is not None else None),
        "record_count_pending": signal_record_count is None and revision_scope == "all",
        "direction_summary_scope": "current_signal_id_per_mode",
        "direction_summary": direction_summary,
        "opening_execution_audit_scope": "bounded_recent_signal_rows_per_mode"
        if source_rows_scanned >= maximum_scan_rows and not signal_projection_complete
        else "complete_current_signal_rows_per_mode",
        "opening_execution_audit": opening_execution_audit,
        "feature_drivers_scope": "all_feature_drivers_if_available_else_top_feature_drivers",
        "feature_drivers_by_signal": feature_drivers_by_signal,
        "rows": page,
    }
    with _SIGNAL_PAGE_CACHE_LOCK:
        if len(_SIGNAL_PAGE_CACHE) >= 128:
            oldest_key = next(iter(_SIGNAL_PAGE_CACHE))
            _SIGNAL_PAGE_CACHE.pop(oldest_key)
        _SIGNAL_PAGE_CACHE[cache_key] = _SignalPageCacheEntry(
            payload=payload,
            source_rows=tuple(base_rows),
            overlay_signature=overlay_signature,
            feature_checked_at=time.monotonic(),
            record_count_extra=record_count_extra,
            position_sources=position_sources,
        )
    mark_stage("payload_cache")
    return _overlay_broker_first_execution(dict(payload), state)


def build_dashboard_position_page(
    *,
    state_dir: Path,
    session_date: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    mode: str = "",
    symbol: str = "",
    status: str = "all",
    offset: int = 0,
    limit: int = 250,
) -> dict[str, Any]:
    """Return bounded position snapshots for an inclusive session range."""

    if offset < 0:
        raise ValueError("offset must be non-negative")
    if not 1 <= limit <= 1_000:
        raise ValueError("limit must be between 1 and 1000")
    root = Path(state_dir)
    state = _object(root / "state.json")
    configured_markets = state.get("enabled_markets")
    enabled_markets = (
        frozenset(str(market) for market in configured_markets)
        if isinstance(configured_markets, list)
        else None
    )
    available_session_dates = _available_session_dates(
        root=root,
        state=state,
        observed=datetime.now(timezone.utc),
        include_ledger_dates=not bool(start_date or end_date or session_date),
        include_benchmark_history_dates=False,
        include_preopen_session=bool(start_date or end_date or session_date),
    )
    selected_start_date, selected_end_date, selected_session_dates = (
        _select_session_range(
            start_date=start_date,
            end_date=end_date,
            session_date=session_date,
            available=available_session_dates,
        )
    )
    selected_date_set = set(selected_session_dates)
    normalized_mode = str(mode or "").strip()
    # A latest-day query needs no older wide archive. Earlier dates retain the
    # global index: a later carry archive may supersede the same position ID.
    latest_only = (selected_session_dates[0] if len(selected_session_dates) == 1
                   and available_session_dates and selected_session_dates[0] == max(available_session_dates) else "")
    history_index = _position_history_index(root,
        market=normalized_mode if normalized_mode and normalized_mode != "all" else "",
        session_date=latest_only)
    deduplicated: dict[str, _PositionHistoryEntry | dict[str, Any]] = {
        entry.identity: entry
        for entry in history_index.entries
        if entry.session_date in selected_date_set
    }
    for raw_mode in (state.get("modes") or {}).values():
        if not isinstance(raw_mode, Mapping):
            continue
        for position in (raw_mode.get("positions") or {}).values():
            if not isinstance(position, Mapping):
                continue
            safe = _safe_position(position)
            if str(safe.get("session_date") or "")[:10] in selected_date_set:
                identity = str(
                    safe.get("position_id")
                    or f"{safe.get('session_date')}:{safe.get('market')}:{safe.get('symbol')}"
                )
                deduplicated[identity] = safe
    normalized_symbol = str(symbol or "").strip().casefold()
    normalized_status = str(status or "all").strip().casefold()

    def field(row: _PositionHistoryEntry | Mapping[str, Any], key: str) -> Any:
        return getattr(row, key) if isinstance(row, _PositionHistoryEntry) else row.get(key)

    def included(row: _PositionHistoryEntry | Mapping[str, Any]) -> bool:
        if (
            enabled_markets is not None
            and str(field(row, "market") or "") not in enabled_markets
        ):
            return False
        if normalized_mode and normalized_mode != "all":
            if str(field(row, "market") or "") != normalized_mode:
                return False
        if normalized_symbol:
            haystack = (
                f"{field(row, 'symbol') or ''} {field(row, 'name') or ''}".casefold()
            )
            if normalized_symbol not in haystack:
                return False
        signed_shares = int(field(row, "signed_shares") or 0)
        if normalized_status == "open":
            return signed_shares != 0
        if normalized_status == "closed":
            return signed_shares == 0
        if normalized_status == "blocked":
            return False
        return True

    def sort_key(row: _PositionHistoryEntry | Mapping[str, Any]) -> tuple[Any, ...]:
        return (
            -int(str(field(row, "session_date") or "0000-00-00").replace("-", "")),
            str(field(row, "market") or ""),
            -abs(_finite_float(field(row, "target_weight")) or 0.0),
            str(field(row, "symbol") or ""),
        )

    filtered = (row for row in deduplicated.values() if included(row))
    # Keep only the requested prefix. For the common first page this holds 100
    # compact locators instead of 45k wide position dictionaries.
    requested_prefix = heapq.nsmallest(offset + limit, filtered, key=sort_key)
    selected = requested_prefix[offset : offset + limit]
    selected_history = [
        row for row in selected if isinstance(row, _PositionHistoryEntry)
    ]
    hydrated = _rehydrate_position_entries(history_index, selected_history)
    page = [
        hydrated[row.identity] if isinstance(row, _PositionHistoryEntry) else row
        for row in selected
    ]
    filtered_total = sum(included(row) for row in deduplicated.values())
    return _overlay_broker_first_execution({
        "schema_version": DASHBOARD_SCHEMA_VERSION,
        "simulation_only": True,
        "production_order_possible": False,
        "session_date": selected_end_date,
        "start_date": selected_start_date,
        "end_date": selected_end_date,
        "session_dates": selected_session_dates,
        "available_session_dates": available_session_dates,
        "offset": offset,
        "limit": limit,
        "returned": len(page),
        "total": filtered_total,
        "has_more": offset + len(page) < filtered_total,
        "record_count": len(deduplicated),
        "rows": page,
    }, state)


@_singleflight_detail_page
def build_dashboard_event_page(
    *,
    state_dir: Path,
    session_date: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    mode: str = "",
    symbol: str = "",
    offset: int = 0,
    limit: int = 250,
    maximum_scan_rows: int = 100_000,
) -> dict[str, Any]:
    """Return a bounded page from the selected day's order and fill ledgers."""

    if offset < 0:
        raise ValueError("offset must be non-negative")
    if not 1 <= limit <= 1_000:
        raise ValueError("limit must be between 1 and 1000")
    root = Path(state_dir)
    state = _object(root / "state.json")
    from stockagent.live.paper_mode_commit import recognized_rows, recognized_event, RECOGNIZED
    recognition = recognized_rows(root, state=state)
    configured_markets = state.get("enabled_markets")
    enabled_markets = (
        frozenset(str(market) for market in configured_markets)
        if isinstance(configured_markets, list)
        else None
    )
    observed = datetime.now(timezone.utc)
    available_session_dates = _available_session_dates(
        root=root,
        state=state,
        observed=observed,
        include_preopen_session=bool(start_date or end_date or session_date),
        include_benchmark_history_dates=False,
        ledger_filenames=("orders.jsonl", "fills.jsonl"),
    )
    selected_start_date, selected_end_date, selected_session_dates = (
        _select_session_range(
            start_date=start_date,
            end_date=end_date,
            session_date=session_date,
            available=available_session_dates,
        )
    )
    normalized_mode = str(mode or "").strip()
    normalized_symbol = str(symbol or "").strip().casefold()

    def source_signature(filename: str) -> tuple[int, int, int, int, int] | None:
        try:
            stat = (root / filename).stat()
        except FileNotFoundError:
            return None
        return metadata_signature(stat)

    cache_key = (
        root.resolve(),
        tuple(available_session_dates),
        tuple(selected_session_dates),
        selected_start_date,
        selected_end_date,
        tuple(sorted(enabled_markets)) if enabled_markets is not None else None,
        normalized_mode,
        normalized_symbol,
        int(offset),
        int(limit),
        int(maximum_scan_rows),
        source_signature("orders.jsonl"),
        source_signature("fills.jsonl"),
        source_signature(OVERNIGHT_EVENT_HISTORY_FILENAME),
        source_signature(RECOGNIZED),
        tuple(sorted((name, tuple(sorted(values))) for name, values in recognition.items())),
    )
    with _EVENT_PAGE_CACHE_LOCK:
        cached_page = _EVENT_PAGE_CACHE.get(cache_key)
        if cached_page is not None:
            return dict(cached_page)

    allowed_fields = (
        "recorded_at",
        "fill_at",
        "quote_at",
        "session_date",
        "market",
        "symbol",
        "side",
        "purpose",
        "order_type",
        "price",
        "quantity",
        "requested_quantity",
        "remaining_quantity",
        "filled_quantity",
        "unfilled_quantity",
        "status",
        "price_limit_offset_ticks",
        "pricing_rule",
        "gross_pnl_twd",
        "net_pnl_twd",
        "fee_and_tax_twd",
        "gross_fee_and_tax_twd",
        "commission_rebate_accrued_twd",
        "simulation_only",
        "simulation_replay",
        "replay_basis",
        "fill_contract",
        "historical_open_fallback_fill",
        "recorded_at_basis",
        "replay_generated_at",
        "depth_assumption",
    )

    def safe_event(row: Mapping[str, Any], event_kind: str) -> dict[str, Any]:
        event = {key: row.get(key) for key in allowed_fields if key in row}
        event["event_kind"] = event_kind
        if event_kind == "fill":
            event["order_type"] = "FILL"
            event["status"] = "filled"
        return event

    def included(row: Mapping[str, Any]) -> bool:
        if (
            enabled_markets is not None
            and str(row.get("market") or "") not in enabled_markets
        ):
            return False
        if normalized_mode and normalized_mode != "all":
            if str(row.get("market") or "") != normalized_mode:
                return False
        if normalized_symbol:
            haystack = str(row.get("symbol") or "").casefold()
            if normalized_symbol not in haystack:
                return False
        return True

    requested_prefix_size = offset + limit
    retained: list[tuple[tuple[str, str, str, str], int, dict[str, Any]]] = []
    seen: set[tuple[str, ...]] = set()
    sequence = 0
    total_rows = 0
    order_total = 0
    fill_total = 0
    source_rows_scanned = {"orders": 0, "fills": 0}
    source_projection_complete = {"orders": False, "fills": False}

    def consider(event: dict[str, Any], event_kind: str, order_id: Any) -> None:
        nonlocal sequence, total_rows, order_total, fill_total
        if not included(event):
            return
        identity = (
            str(event.get("event_kind") or ""),
            # Different lots can fill at an identical clock, price and quantity.
            # Order identity remains private and is never copied to safe_event.
            str(order_id or ""),
            str(event.get("recorded_at") or ""),
            str(event.get("fill_at") or ""),
            str(event.get("market") or ""),
            str(event.get("symbol") or ""),
            str(event.get("purpose") or ""),
            str(event.get("status") or ""),
            str(event.get("quantity") or ""),
            str(event.get("price") or ""),
        )
        if identity in seen:
            return
        seen.add(identity)
        total_rows += 1
        if event_kind == "fill":
            fill_total += 1
        else:
            order_total += 1
        sort_key = (
            str(event.get("fill_at") or event.get("recorded_at") or ""),
            str(event.get("event_kind") or ""),
            str(event.get("market") or ""),
            str(event.get("symbol") or ""),
        )
        item = (sort_key, sequence, event)
        sequence += 1
        if len(retained) < requested_prefix_size:
            heapq.heappush(retained, item)
        elif requested_prefix_size and item[0] > retained[0][0]:
            heapq.heapreplace(retained, item)

    def consume(source_rows: Any, fixed_event_kind: str | None = None) -> None:
        for source in source_rows:
            event_kind = fixed_event_kind or str(source.get("event_kind") or "order")
            if not recognized_event(recognition.get("fills.jsonl" if event_kind == "fill" else "orders.jsonl", {}), source):
                continue
            consider(safe_event(source, event_kind), event_kind, source.get("order_id"))

    def consume_batches(batches: Any, event_kind: str) -> None:
        """Aggregate Arrow scalars and materialize only heap candidates."""

        nonlocal sequence, total_rows, order_total, fill_total
        identity_names = (
            "order_id",
            "recorded_at",
            "fill_at",
            "market",
            "symbol",
            "purpose",
            "status",
            "quantity",
            "price",
        )
        for batch in batches:
            source_rows_scanned["fills" if event_kind == "fill" else "orders"] += (
                batch.num_rows
            )
            available = set(batch.schema.names)
            # Convert each Arrow column once, then walk rows in its fixed
            # identity order; repeated per-row name lookups dominate a broad
            # 200k-event page without contributing to the dedup contract.
            identity_columns = [
                (
                    batch.column(batch.schema.get_field_index(name)).to_pylist()
                    if name in available
                    else [None] * batch.num_rows
                )
                for name in identity_names
            ]
            for row_index, values in enumerate(zip(*identity_columns)):
                (
                    order_id_value,
                    recorded_at_value,
                    fill_at_value,
                    market_value,
                    symbol_value,
                    purpose_value,
                    status_value,
                    quantity_value,
                    price_value,
                ) = values
                if not recognized_event(recognition.get("fills.jsonl" if event_kind == "fill" else "orders.jsonl", {}), {
                    "order_id": order_id_value, "recorded_at": recorded_at_value, "fill_at": fill_at_value,
                    "market": market_value, "symbol": symbol_value, "purpose": purpose_value,
                    "quantity": quantity_value, "price": price_value,
                }):
                    continue
                if (
                    enabled_markets is not None
                    and str(market_value or "") not in enabled_markets
                ):
                    continue
                if normalized_mode and normalized_mode != "all":
                    if str(market_value or "") != normalized_mode:
                        continue
                if normalized_symbol and normalized_symbol not in str(
                    symbol_value or ""
                ).casefold():
                    continue
                status_value = (
                    "filled"
                    if event_kind == "fill"
                    else status_value
                )
                identity = (
                    event_kind,
                    str(order_id_value or ""),
                    str(recorded_at_value or ""),
                    str(fill_at_value or ""),
                    str(market_value or ""),
                    str(symbol_value or ""),
                    str(purpose_value or ""),
                    str(status_value or ""),
                    str(quantity_value or ""),
                    str(price_value or ""),
                )
                if identity in seen:
                    continue
                seen.add(identity)
                total_rows += 1
                if event_kind == "fill":
                    fill_total += 1
                else:
                    order_total += 1
                sort_key = (
                    str(
                        fill_at_value
                        or recorded_at_value
                        or ""
                    ),
                    event_kind,
                    str(market_value or ""),
                    str(symbol_value or ""),
                )
                should_retain = len(retained) < requested_prefix_size or (
                    requested_prefix_size and sort_key > retained[0][0]
                )
                if should_retain:
                    source = {}
                    for column_index, name in enumerate(batch.schema.names):
                        value = batch.column(column_index)[row_index].as_py()
                        if value is not None:
                            source[name] = value
                    event = safe_event(source, event_kind)
                    item = (sort_key, sequence, event)
                    if len(retained) < requested_prefix_size:
                        heapq.heappush(retained, item)
                    else:
                        heapq.heapreplace(retained, item)
                sequence += 1

    def consume_projected_frames(frames: list[Any], event_kind: str) -> Any:
        """Count and select exact events in native columns, materializing one page.

        This path is used only without a formal overlay or Unicode substring
        search. Those retain the existing row-wise dedup/order contract.
        """

        nonlocal sequence, total_rows, order_total, fill_total
        import polars as pl

        source_key = "fills" if event_kind == "fill" else "orders"
        source_rows_scanned[source_key] += sum(frame.height for frame in frames)
        if not frames:
            return None
        frame = pl.concat(frames, how="diagonal_relaxed", rechunk=False).reverse()
        if "order_id" in frame.columns and "recorded_at" in frame.columns:
            accepted = recognition.get("fills.jsonl" if event_kind == "fill" else "orders.jsonl", {})
            for key, approved in accepted.items():
                duplicate = ((pl.col("order_id").fill_null("") == key)
                             & pl.col("recorded_at").fill_null("").is_in(approved["_duplicate_clocks"]))
                # The fast and row-wise paths must enforce the same economic
                # identity before treating a repeated clock as a duplicate.
                for row in frame.filter(duplicate).iter_rows(named=True):
                    recognized_event(accepted, row)
                frame = frame.filter(~duplicate)
        frame = frame.with_columns(
            pl.lit(None).cast(pl.String).alias(name)
            for name in ("market", "symbol") if name not in frame.columns
        )
        if event_kind == "fill":
            frame = frame.with_columns(pl.lit("filled").alias("status"))
        if enabled_markets is not None:
            frame = frame.filter(
                pl.col("market").fill_null("").is_in(sorted(enabled_markets))
            )
        if normalized_mode and normalized_mode != "all":
            frame = frame.filter(pl.col("market").fill_null("") == normalized_mode)
        if frame.is_empty():
            return None
        identity_names = (
            "order_id", "recorded_at", "fill_at", "market", "symbol", "purpose",
            "status", "quantity", "price",
        )
        identity_columns = []
        for name in identity_names:
            if name not in frame.columns:
                value = pl.lit("")
            elif name in {"quantity", "price"}:
                source = pl.col(name)
                value = pl.when(source.is_null() | (source == 0)).then(
                    pl.lit("")
                ).otherwise(source.cast(pl.String))
            else:
                value = pl.col(name).cast(pl.String).fill_null("")
            identity_columns.append(value.alias(f"__identity_{name}"))
        frame = frame.with_columns(identity_columns).unique(
            subset=[f"__identity_{name}" for name in identity_names],
            keep="first", maintain_order=True,
        ).with_row_index("__source_sequence")
        row_count = frame.height
        total_rows += row_count
        if event_kind == "fill":
            fill_total += row_count
        else:
            order_total += row_count
        first_sequence = sequence
        sequence += row_count
        event_time = (
            pl.when(pl.col("fill_at").fill_null("") != "")
            .then(pl.col("fill_at"))
            .otherwise(pl.col("recorded_at"))
            if "fill_at" in frame.columns and "recorded_at" in frame.columns
            else pl.col("fill_at") if "fill_at" in frame.columns
            else pl.col("recorded_at") if "recorded_at" in frame.columns
            else pl.lit("")
        )
        return frame.with_columns(
            event_time.fill_null("").alias("__event_time"),
            pl.lit(event_kind).alias("__event_kind"),
            pl.col("market").fill_null("").alias("__event_market"),
            pl.col("symbol").fill_null("").alias("__event_symbol"),
            (pl.col("__source_sequence") + first_sequence).alias("__global_sequence"),
        )

    physical_order_loaded = False

    def load_projection(path: Path, index: _LedgerSessionIndex | None) -> list[Any] | None:
        nonlocal physical_order_loaded
        if index is None:
            return None
        plan = [(day, index.spans[day]) for day in selected_session_dates if day in index.spans]
        # Check all metadata before opening one shard. A late backfill with
        # disjoint spans requires the physical-order fallback for tie breaks.
        if any(len(spans) != 1 for _, spans in plan):
            # A single small session is already an inexpensive bounded range
            # read. Reserve the annual physical-order projection for ranges.
            frames = _physical_event_frames(path,index,selected_session_dates) if len(plan) > 1 else None
            physical_order_loaded |= frames is not None
            return frames
        frames = []
        for day, _spans in sorted(plan, key=lambda item: item[1][0][0]):
            frame = _projected_ledger_session_frame(
                path, index=index, session_date=day, projected_schema=_EVENT_PAGE_COLUMN_TYPES,
            )
            if frame is None:
                return None
            frames.append(frame)
        return frames

    indexed_sources = []
    for filename, event_kind in (("orders.jsonl", "order"), ("fills.jsonl", "fill")):
        path = root / filename
        index = _ledger_session_index(path, recorded_at_fallback=False)
        indexed_sources.append((event_kind, path, index, load_projection(path, index)))
    # Only use vectorized paging when both authorities have complete shards.
    # The fallback reuses a valid source instead of rereading its projections.
    fast_projection = (not normalized_symbol
                       and not (root / OVERNIGHT_EVENT_HISTORY_FILENAME).is_file()
                       and all(frames is not None for _, _, _, frames in indexed_sources))
    vectorized_parts: list[Any] = []

    for event_kind, path, index, frames in indexed_sources:
        source_key = "fills" if event_kind == "fill" else "orders"
        if fast_projection:
            projected = consume_projected_frames(frames, event_kind)
            if projected is not None:
                vectorized_parts.append(projected)
            source_projection_complete[source_key] = True
            continue
        if frames is not None:
            for frame in reversed(frames):
                consume_batches(frame.reverse().to_arrow().to_batches(max_chunksize=8_192), event_kind)
            source_projection_complete[source_key] = True
            continue
        selected_spans = (
            sorted(
                (start, end, session_date)
                for session_date in selected_session_dates
                for start, end in index.spans.get(session_date, ())
            )
            if index is not None
            else []
        )
        with _projected_recent_ledger_batches(
            path,
            selected_spans=selected_spans,
            maximum_rows=maximum_scan_rows,
            projected_schema=_EVENT_PAGE_COLUMN_TYPES,
        ) as projected_batches:
            if projected_batches is not None:
                consume_batches(projected_batches, event_kind)
                continue
        rows_by_session = _rows_for_sessions(
            path,
            selected_session_dates,
            maximum_scan_rows,
            projected_schema=_EVENT_PAGE_COLUMN_TYPES,
        )
        source_rows_scanned["fills" if event_kind == "fill" else "orders"] += sum(
            len(rows) for rows in rows_by_session.values()
        )
        consume(
            (
                row
                for selected_date in reversed(selected_session_dates)
                for row in reversed(rows_by_session.get(selected_date, ()))
            ),
            event_kind,
        )
    formal_rows, formal_event_total, _ = _bounded_parquet_history_rows(
        root / OVERNIGHT_EVENT_HISTORY_FILENAME,
        session_dates=selected_session_dates,
        maximum_rows=maximum_scan_rows,
    )
    consume(reversed(formal_rows))
    if fast_projection:
        if vectorized_parts and physical_order_loaded:
            # The source heap replaces only on a STRICTLY larger sort key.
            # A simple top_k including sequence silently substitutes other
            # same-clock orders when a tie straddles the requested boundary.
            # Rows below the Kth key cannot win a place. Reapply the canonical
            # source traversal/heap only to the possible winners (including ALL ties).
            import polars as pl
            full = pl.concat(vectorized_parts, how="diagonal_relaxed", rechunk=False)
            keys = ["__event_time","__event_kind","__event_market","__event_symbol"]
            if full.height > requested_prefix_size:
                boundary = full.select(keys).top_k(requested_prefix_size, by=keys).sort(keys).row(0)
                allowed = pl.lit(True)
                for column, value in reversed(list(zip(keys,boundary))):
                    allowed = (pl.col(column) > value) | ((pl.col(column) == value) & allowed)
                full = full.filter(allowed)
            for row in full.sort("__global_sequence").iter_rows(named=True):
                key = tuple(row[name] for name in keys)
                if len(retained) < requested_prefix_size or key > retained[0][0]:
                    event = safe_event({k:v for k,v in row.items() if v is not None},row["__event_kind"])
                    item = (key,row["__global_sequence"],event)
                    if len(retained) < requested_prefix_size:
                        heapq.heappush(retained,item)
                    else:
                        heapq.heapreplace(retained,item)
            retained.sort(key=lambda item:(item[0],item[1]),reverse=True)
            page = [item[2] for item in retained[offset:offset+limit]]
        elif vectorized_parts:
            import polars as pl

            selected_events = (
                pl.concat(vectorized_parts, how="diagonal_relaxed", rechunk=False)
                .sort(
                    [
                        "__event_time", "__event_kind", "__event_market",
                        "__event_symbol", "__global_sequence",
                    ],
                    descending=True,
                )
                .slice(offset, limit)
            )
            page = [
                safe_event(
                    {key: value for key, value in row.items() if value is not None},
                    str(row["__event_kind"]),
                )
                for row in selected_events.to_dicts()
            ]
        else:
            page = []
    else:
        retained.sort(key=lambda item: (item[0], item[1]), reverse=True)
        page = [item[2] for item in retained[offset : offset + limit]]
    payload = {
        "schema_version": DASHBOARD_SCHEMA_VERSION,
        "simulation_only": True,
        "production_order_possible": False,
        "session_date": selected_end_date,
        "start_date": selected_start_date,
        "end_date": selected_end_date,
        "session_dates": selected_session_dates,
        "available_session_dates": available_session_dates,
        "offset": offset,
        "limit": limit,
        "returned": len(page),
        "total": total_rows,
        "order_total": order_total,
        "fill_total": fill_total,
        "has_more": offset + len(page) < total_rows,
        "source_rows_scanned": source_rows_scanned,
        "source_projection_complete": source_projection_complete,
        "scan_limit": maximum_scan_rows,
        "scan_limit_reached": (
            any(
                count >= maximum_scan_rows
                and not source_projection_complete[source]
                for source, count in source_rows_scanned.items()
            )
            or formal_event_total > len(formal_rows)
        ),
        "record_counts": {
            "orders": _line_count(root / "orders.jsonl")
            + sum(row.get("event_kind") == "order" for row in formal_rows),
            "fills": _line_count(root / "fills.jsonl")
            + sum(row.get("event_kind") == "fill" for row in formal_rows),
            "formal_selected_rows": formal_event_total,
        },
        "rows": page,
    }
    with _EVENT_PAGE_CACHE_LOCK:
        if len(_EVENT_PAGE_CACHE) >= 32:
            _EVENT_PAGE_CACHE.pop(next(iter(_EVENT_PAGE_CACHE)))
        _EVENT_PAGE_CACHE[cache_key] = payload
    return dict(payload)


def build_dashboard_summary(
    *,
    state_dir: Path,
    preopen_readiness_path: Path | None = None,
    session_date: str | None = None,
    now: datetime | None = None,
    max_source_age_seconds: float = DEFAULT_MAX_SOURCE_AGE_SECONDS,
    include_ledger_session_dates: bool = True,
) -> dict[str, Any]:
    """Return the frequently refreshed operational subset of the dashboard."""

    snapshot = build_dashboard_snapshot(
        state_dir=state_dir,
        preopen_readiness_path=preopen_readiness_path,
        session_date=session_date,
        now=now,
        max_source_age_seconds=max_source_age_seconds,
        maximum_signal_rows=0,
        maximum_event_rows=500,
        maximum_mark_rows=4_000,
        include_position_rows=False,
        include_order_fill_rows=False,
        include_ledger_session_dates=include_ledger_session_dates,
    )
    keys = (
        "schema_version",
        "generated_at_utc",
        "health",
        "source_updated_at",
        "source_age_seconds",
        "source_commit_updated_at",
        "source_commit_age_seconds",
        "service_sync",
        "unattended_guardian",
        "session_date",
        "available_session_dates",
        "preopen",
        "operational_issues",
        "execution_records",
        "latency",
        "today_latency",
        "opening_signal_latency",
        "current_trading_universe",
        "session_progress",
        "modes",
        "record_counts",
        "record_counts_ready",
    )
    return {key: snapshot.get(key) for key in keys}


def warm_dashboard_session_indexes(*, state_dir: Path) -> dict[str, int | None]:
    """Persist compact byte indexes for reboot-fast historical date reads."""

    root = Path(state_dir)
    # The accepted head already is the session/date catalog. Warming dates
    # must not eagerly retain every historical benchmark row when chart reads
    # already use verified per-session projections. Do not publish this empty
    # selection into the full-row cache: real reads still verify selected
    # shards, or use the unchanged canonical fallback when the head is stale.
    benchmark_catalog = load_benchmark_projection(
        state_dir=root,
        source_path=root / BENCHMARK_HISTORY_FILENAME,
        selected_sessions=(),
    )
    benchmark_session_count = (
        len(benchmark_catalog.session_entries)
        if benchmark_catalog is not None
        else len(_benchmark_history_index(root).marks_by_session)
    )
    sources = (
        ("signals.jsonl", False),
        ("orders.jsonl", False),
        ("fills.jsonl", False),
        ("marks.jsonl", False),
        ("marks.jsonl", True),
        ("benchmark_marks.jsonl", False),
        ("benchmark_marks.jsonl", True),
        ("events.jsonl", True),
        ("latency.jsonl", True),
    )
    indexed: dict[str, int | None] = {}
    indexed[BENCHMARK_HISTORY_FILENAME] = benchmark_session_count
    indexed["position_history"] = len(_position_history_index(root).entries)
    # Finish/persist cheap independent indexes before the largest cold source.
    # A restart during one huge signal scan must not discard useful work for
    # every other journal. No source or historical row is excluded.
    def source_size(item):
        try:
            return (root / item[0]).stat().st_size
        except FileNotFoundError:
            return 0
    for filename, recorded_at_fallback in sorted(sources, key=source_size):
        path = root / filename
        if (filename == "signals.jsonl" and path.is_file()
                and path.stat().st_size >= 64 * 1024 * 1024
                and not _managed_journal(path)):
            # A legacy multi-gigabyte append has no immutable parent proof.
            # Eagerly re-hashing its complete prefix on every service restart
            # competes with the executor and can starve the status/history
            # endpoints for minutes. Its date index remains an explicit
            # on-demand read; do not mislabel it as warm or complete.
            indexed[filename] = None
            continue
        index = _ledger_session_index(
            path,
            recorded_at_fallback=recorded_at_fallback,
        )
        if index is not None:
            suffix = ":recorded_at_fallback" if recorded_at_fallback else ""
            indexed[f"{filename}{suffix}"] = len(index.spans)
    for filename in {
        "signals.jsonl",
        "orders.jsonl",
        "fills.jsonl",
        "marks.jsonl",
        "benchmark_marks.jsonl",
        "events.jsonl",
        "latency.jsonl",
        "opening_signal_latency.jsonl",
    }:
        source = root / filename
        try:
            source_stat = source.stat()
        except FileNotFoundError:
            indexed[f"{filename}:line_count"] = 0
            continue
        # The session index pass already read the complete current generation.
        # A legacy index without a stored line count must not immediately
        # rescan a 140 GiB signal journal just to populate an optional startup
        # diagnostic. The public status API deliberately reports counts as
        # pending while any execution journal remains legacy.
        source_key = source.resolve()
        cached_count = next((index.line_count for fallback in (False, True)
            if (index := _LEDGER_SESSION_INDEX_CACHE.get((source_key, fallback))) is not None
            and index.line_count is not None
            and index.scanned_offset == index.observed_size
            and (index.device, index.inode, index.observed_size,
                 index.modified_ns, index.changed_ns) == metadata_signature(source_stat)), None)
        indexed[f"{filename}:line_count"] = (
            cached_count if cached_count is not None else
            None if source_stat.st_size >= 64 * 1024 * 1024 else _line_count(source)
        )
    indexed["historical_positions"] = _historical_position_count(root)
    return indexed


__all__ = [
    "build_dashboard_event_page",
    "build_dashboard_history_snapshot",
    "build_dashboard_position_page",
    "build_dashboard_revision",
    "build_dashboard_signal_page",
    "build_dashboard_snapshot",
    "build_dashboard_summary",
    "warm_dashboard_session_indexes",
]
