#!/usr/bin/env python3
"""Consume Discord live signals and maintain one-minute paper ledgers."""

from __future__ import annotations

import argparse
import ctypes
from dataclasses import replace
from datetime import date, datetime, time as datetime_time, timedelta
import faulthandler
import fcntl
import hashlib
import json
import os
from pathlib import Path
import select
import sqlite3
import sys
import threading
import time as time_module
from typing import Any, Callable, Mapping
import uuid
from zoneinfo import ZoneInfo

import numpy as np
import polars as pl

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.backtest.tw_execution import TaiwanFeeSchedule  # noqa: E402
from stockagent.config import load_config  # noqa: E402
from stockagent.data.tw_current_trading_universe import load_current_universe  # noqa: E402
from stockagent.live.market_config import (  # noqa: E402
    LiveMarketConfig,
    SIGNAL_UPDATE_ONCE,
    SIGNAL_UPDATE_PROGRESSIVE,
    load_market_config,
    load_market_configs,
    resolved_live_output_dir,
)
from stockagent.live.market_status import verified_tw_stock_session_day  # noqa: E402
from stockagent.live.minute_source_paths import DEFAULT_LOCAL_MINUTE_ROOTS  # noqa: E402
from stockagent.live.quote_provider import (  # noqa: E402
    _load_prepared_tw_price_limits,
    day_trade_quote_broker_request_dir,
    fetch_futures_snapshot_prefer_stream,
    fetch_shioaji_historical_stock_0901_vwaps,
    fetch_shioaji_stock_snapshots,
    fetch_shioaji_stock_live_quotes,
    load_local_stock_0901_vwaps,
    observed_0901_minute_volume_lots,
    prepare_tw_price_limit_snapshot,
    read_stock_open_capacity_references,
    SharedDayTradeQuoteBroker,
    StockQuoteWakeup,
    set_shioaji_stock_quote_wakeup,
    warm_shioaji_stock_quote_client,
)
from stockagent.live.service_notify import notify_systemd  # noqa: E402
from stockagent.live.signal_artifacts import read_execution_weight_rows  # noqa: E402
from stockagent.live.tw_day_trade_cash_valuation import append_waiting_execution_cash_marks  # noqa: E402
from stockagent.live.tw_day_trade_futures_preview import (  # noqa: E402
    SUBSCRIPTION_LAST_START as FUTURES_PREVIEW_LAST_START,
    SUBSCRIPTION_START as FUTURES_PREVIEW_START,
    capture_native_futures_opening,
    cash_lane_blockers_for_futures_preview,
)
from stockagent.live.fugle_futures_opening import fugle_requested_slots  # noqa: E402
from stockagent.live.tw_day_trade_simulation import (  # noqa: E402
    ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
    ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
    CLOSING_AUCTION_TIME,
    EXIT_LIMIT_TIME,
    FORCE_EXIT_TIME,
    LIVE_ENTRY_GATE,
    ModeSpec,
    REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
    STOCK_BENCHMARKS,
    STRICT_INTRADAY_CONTRACT,
    TX_CONTINUOUS_LOGICAL_CODE,
    TwDayTradeSimulationEngine,
    load_live_eligibility,
    load_symbol_metadata,
    quote_map_from_snapshot,
    realized_account_nav,
    resolve_day_trade_rule_data_dir,
    whole_lot_target_shares,
)


TAIPEI = ZoneInfo("Asia/Taipei")
PROMOTED_RESEARCH_ACCOUNTING_CAPABILITY = "promoted_research_paper_accounting_admission_v1"
_LATEST_SIGNAL_CACHE: dict[
    str, tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], dict[str, Any], list[dict[str, Any]]]
] = {}
# A pre-open pointer is not today's executable opening decision. Remember its
# stable file signature so the 09:00 poll does not repeatedly parse it or
# enqueue a full-universe quote/eligibility/ledger pass while waiting for the
# actual signal. This cache contains no financial state and changes to the
# atomic pointer (including same-size replacements) invalidate it.
_PREOPEN_POINTER_REJECTIONS: dict[str, tuple[tuple[int, ...], str]] = {}
_ELIGIBILITY_CACHE: dict[
    tuple[str, str, str], tuple[set[str], dict[str, Any], dict[str, Any]]
] = {}
_BENCHMARK_PREVIOUS_CLOSE_CACHE: dict[tuple[str, str, str], dict[str, Any]] = {}
_TX_BENCHMARK_PREVIOUS_CLOSE_CACHE: dict[tuple[str, str, str], dict[str, Any]] = {}
MISSED_OPENING_COMMIT_DEADLINE = datetime_time(9, 0, 15)
# The 15-second operational SLO is not the user's replay decision clock.
# An opening signal published strictly before 09:01 remains a live paper
# decision even if this consumer discovers it later.
MISSED_OPENING_SIGNAL_DEADLINE = datetime_time(9, 1)
OPENING_ENTRY_CLOCK_CONTRACT = "initial_pointer_publication_before_0901_v2"
MISSED_OPENING_REPLAY_AT = datetime_time(9, 1)
MISSED_OPENING_SOURCE_SETTLE_DEADLINE = datetime_time(9, 3)
REPLAY_OPEN_EVIDENCE_CONTRACT = "same_session_first_trade_by_0901_v1"
MISSED_OPENING_REPLAY_CONTRACT = (
    REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE
)
DEFAULT_MISSED_OPENING_MINUTE_ROOTS = (
    Path("artifacts/data_repair/tw_day_trade_minute_curve/maintenance/current/fetched_kbars"),
    Path("artifacts/data_repair/tw_day_trade_minute_curve/kbars"),
    Path("data_tw_minute/research_dataset"),
    Path("data_tw_minute/shioaji_1m"),
)


def _opening_batch_max_wait_seconds() -> float:
    return max(
        0.0,
        float(os.getenv("STOCKAGENT_OPENING_SIGNAL_BATCH_WAIT_SECONDS", "0.0") or 0.0),
    )


def _opening_batch_cutoff_seconds() -> float:
    # Preserve three seconds of the 09:00:15 acceptance window for one causal
    # quote request plus the durable per-mode ledger commits.
    return min(
        12.0,
        max(
            0.0,
            float(
                os.getenv("STOCKAGENT_OPENING_SIGNAL_BATCH_CUTOFF_SECONDS", "12.0")
                or 12.0
            ),
        ),
    )


def _pending_signal_retry_delay_seconds(result: str, observed: datetime) -> float:
    if result != "waiting_first_minute":
        return 0.5
    next_minute = observed.replace(second=0, microsecond=0) + timedelta(minutes=1)
    return max(0.5, (next_minute - observed).total_seconds() + 0.05)


def _repo_path(value: str | Path) -> Path:
    path = Path(value)
    return path if path.is_absolute() else REPO_ROOT / path


def _missed_opening_minute_roots() -> tuple[Path, ...]:
    configured = os.getenv("STOCKAGENT_TW_DAY_TRADE_MINUTE_ROOTS", "").strip()
    values = (
        tuple(Path(value) for value in configured.split(os.pathsep) if value)
        if configured
        else DEFAULT_MISSED_OPENING_MINUTE_ROOTS
    )
    return tuple(dict.fromkeys(_repo_path(value).resolve() for value in values))


def _executor_runtime_status(
    engine: TwDayTradeSimulationEngine,
    specs: list[ModeSpec],
    observed: datetime,
    *,
    session_errors: Mapping[str, str] | None = None,
) -> str:
    if not specs:
        return "TW day-trade executor idle; no enabled paper modes"
    session_date = observed.date().isoformat()
    modes = engine.state.get("modes", {})
    completed = 0
    open_positions = 0
    for spec in specs:
        mode = modes.get(spec.market, {})
        if (
            str(mode.get("session_date") or "") == session_date
            and bool(mode.get("entry_completed_at"))
        ):
            completed += 1
        open_positions += sum(
            bool(int(row.get("signed_shares") or 0))
            for row in mode.get("positions", {}).values()
        )
    if session_errors:
        gate = (
            "verified closed session"
            if _confirmed_closed_stock_session(session_errors)
            else "session gate not verified"
        )
        return (
            f"TW day-trade executor running; {gate}; "
            f"carried paper positions={open_positions}"
        )
    if completed:
        return (
            "TW day-trade executor ready; "
            f"today entries registered={completed}/{len(specs)}; "
            f"open positions={open_positions}; monitoring exits"
        )
    if observed.timetz().replace(tzinfo=None) < LIVE_ENTRY_GATE:
        return "TW day-trade executor ready; pre-open sources and signals armed"
    return (
        "TW day-trade executor ready; "
        f"waiting/recovering today's signals={completed}/{len(specs)}"
    )


def _signal_intake_window_open(observed: datetime) -> bool:
    """Only opening/intraday publications may affect this session's ledger.

    Post-close model/cache results can share the display pointer but are not
    execution instructions. Exit monitoring continues independently.
    """
    wall_time = observed.timetz().replace(tzinfo=None)
    return LIVE_ENTRY_GATE <= wall_time < EXIT_LIMIT_TIME


def _executor_reload_notification(
    engine: TwDayTradeSimulationEngine, specs: list[ModeSpec], observed: datetime,
    *, already_ready: bool, session_errors: Mapping[str, str] | None = None,
) -> str:
    # Reload and readiness intervals can coincide. Always publish the new
    # status on reload, even after READY, or systemd can display stale open
    # positions indefinitely while the actual ledger has already flattened.
    prefix = "" if already_ready else "READY=1\n"
    return prefix + "STATUS=" + _executor_runtime_status(
        engine, specs, observed, session_errors=session_errors,
    )


def _missed_opening_recovery_required(initial_published_at: datetime) -> bool:
    """Classify the initial publication, not the later consumer/SLO clock."""

    return initial_published_at.astimezone(TAIPEI).timetz().replace(tzinfo=None) >= (
        MISSED_OPENING_SIGNAL_DEADLINE
    )


def _initial_opening_signal_proof(
    spec: ModeSpec, summary: Mapping[str, Any], detected_at: datetime,
) -> tuple[dict[str, Any], Path | None, datetime, str] | None:
    """Find the initial immutable signal and an actual publication clock.

    A later progressive revision cannot decide whether the initial signal was
    late, nor may it be backdated into a 09:01 replay. A summary's artifact
    write time precedes publication of its atomic execution pointer, so it is
    not sufficient on its own. A direct read before the deadline is itself
    proof of visibility; otherwise require the writer's pointer clock.
    """

    signal_id = str(summary.get("signal_id") or "")
    revision = summary.get("opening_signal_revision") or {}
    if not signal_id or not isinstance(revision, Mapping):
        return None
    root_id = str(revision.get("root_signal_id") or signal_id)
    if (not root_id or Path(root_id).name != root_id
            or any(char in root_id for char in "\\*?[]")):
        return None
    if revision:
        index = revision.get("index")
        if (not isinstance(index, int) or isinstance(index, bool) or index < 0
                or ((index == 0) != (root_id == signal_id))):
            return None
    root_summary = dict(summary)
    root_path: Path | None = None
    if root_id != signal_id:
        try:
            base = Path(spec.live_output_dir).resolve(strict=True)
            candidates = list(base.glob(f"{detected_at.date().isoformat()}*/{root_id}/summary.json"))
            if len(candidates) != 1:
                return None
            root_path = candidates[0].resolve(strict=True)
            if not root_path.is_relative_to(base):
                return None
            before = root_path.stat()
            root_summary = json.loads(root_path.read_text(encoding="utf-8"))
            after = root_path.stat()
            if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns
            ):
                return None
        except (OSError, TypeError, ValueError, json.JSONDecodeError):
            return None
        if not isinstance(root_summary, dict):
            return None
        root_revision = root_summary.get("opening_signal_revision") or {}
        if (not isinstance(root_revision, Mapping) or root_revision.get("index") != 0
                or str(root_revision.get("root_signal_id") or "") != root_id):
            return None
    if (str(root_summary.get("signal_id") or "") != root_id
            or str(root_summary.get("market") or "") != str(spec.signal_market or spec.market)
            or str(root_summary.get("asof_date") or "")[:10] != detected_at.date().isoformat()):
        return None
    # Merely reading yesterday's or a pre-open warmup pointer after 09:00 is
    # not proof that the underlying opening decision was published after the
    # gate. In particular this also covers legacy summaries that do not carry
    # execution_pointer_written_at. The artifact clock is only a necessary
    # guard, not a substitute for the pointer-publication proof below.
    try:
        artifact_at = datetime.fromisoformat(
            str(root_summary.get("artifact_published_at") or "").replace("Z", "+00:00")
        )
        if artifact_at.utcoffset() is None:
            return None
        artifact_at = artifact_at.astimezone(TAIPEI)
        if (artifact_at.date() != detected_at.date()
                or artifact_at.timetz().replace(tzinfo=None) < LIVE_ENTRY_GATE):
            return None
    except (TypeError, ValueError):
        return None
    value = root_summary.get("execution_pointer_written_at")
    if value:
        try:
            published = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if published.tzinfo is None:
                return None
            published = published.astimezone(TAIPEI)
        except (TypeError, ValueError):
            return None
        if (published.date() != detected_at.date() or published > detected_at
                or published.timetz().replace(tzinfo=None) < LIVE_ENTRY_GATE):
            return None
        proof_kind = "execution_pointer_written_at"
    elif root_id == signal_id and not _missed_opening_recovery_required(detected_at):
        # The consumer just read this exact pointer before 09:01.
        published = detected_at
        proof_kind = "pointer_observed_by"
    else:
        return None
    return root_summary, root_path, published, proof_kind


def _read_initial_opening_rows(
    spec: ModeSpec, root_summary: Mapping[str, Any], root_path: Path,
) -> list[dict[str, Any]] | None:
    """Load only the original decision for a declared late-signal replay."""

    execution_path = root_path.parent / "execution_weights.json"
    parquet_path = root_path.parent / "target_weights.parquet"
    try:
        if execution_path.is_file():
            return read_execution_weight_rows(
                execution_path, market=str(spec.signal_market or spec.market),
                signal_id=str(root_summary.get("signal_id") or ""),
            )
        if parquet_path.is_file():
            return pl.read_parquet(parquet_path).to_dicts()
    except (OSError, TypeError, ValueError, json.JSONDecodeError, pl.exceptions.PolarsError):
        pass
    return None


def _missed_opening_receipt_path(state_dir: Path, observed: datetime) -> Path:
    return (
        Path(state_dir)
        / "missed_opening_0901_prices"
        / f"{observed.date().isoformat()}.json"
    )


def _load_missed_opening_prices(
    state_dir: Path,
    observed: datetime,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    path = _missed_opening_receipt_path(state_dir, observed)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return {}, {}
    if (
        not isinstance(payload, dict)
        or payload.get("session_date") != observed.date().isoformat()
    ):
        return {}, {}
    prices = payload.get("prices")
    receipt = payload.get("query_receipt")
    return (
        {
            str(symbol): dict(row)
            for symbol, row in prices.items()
            if isinstance(row, dict)
        }
        if isinstance(prices, dict)
        else {},
        dict(receipt) if isinstance(receipt, dict) else {},
    )


def _persist_missed_opening_prices(
    state_dir: Path,
    observed: datetime,
    *,
    prices: dict[str, dict[str, Any]],
    query_receipt: dict[str, Any],
) -> Path:
    path = _missed_opening_receipt_path(state_dir, observed)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "schema_version": 3,
        "query_contract": "bounded_incremental_per_mode_source_queries_v3",
        "session_date": observed.date().isoformat(),
        "simulation_only": True,
        "production_order_possible": False,
        "inference_price_contract": "official_session_open_at_09_00",
        "execution_price_contract": (
            "source_backed_right_labelled_09_01_minute_price_vwap_else_kbar_close"
        ),
        "missing_price_policy": (
            "missing_tick_uses_source_kbar_price; missing_09_01_bar_fails_closed_"
            "without_open_carried_last_best_quote_or_adverse_tick"
        ),
        "updated_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
        "prices": prices,
        "query_receipt": query_receipt,
    }
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            handle.write(
                json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
                + "\n"
            )
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        temporary.unlink(missing_ok=True)
    return path


def _resolve_missed_opening_prices(
    state_dir: Path,
    observed: datetime,
    symbols: set[str],
    *,
    max_remote_symbols: int | None = None,
    symbol_priority: tuple[str, ...] = (),
    on_progress: Callable[[dict[str, dict[str, Any]], dict[str, Any]], None] | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """Resume and durably receipt one quota-bounded 09:01 price query."""

    cached, prior_receipt = _load_missed_opening_prices(state_dir, observed)
    missing = sorted(set(symbols) - set(cached))
    wall_time = observed.timetz().replace(tzinfo=None)
    source_is_settling = wall_time < MISSED_OPENING_SOURCE_SETTLE_DEADLINE
    attempted = set(prior_receipt.get("attempted_symbols") or cached)
    retry_symbols = set(prior_receipt.get("retry_symbols") or ())
    if "retry_symbols" not in prior_receipt and (
        prior_receipt.get("error_counts")
        or prior_receipt.get("unqueried_symbols")
        or prior_receipt.get("stopped_for_traffic")
    ):
        # Incomplete legacy receipts marked even unqueried symbols attempted.
        retry_symbols.update(set(missing) & attempted)
    unseen = sorted(set(missing) - attempted)
    query_symbols = list(dict.fromkeys(
        unseen + sorted(set(missing) & retry_symbols)
        + (missing if source_is_settling else [])
    ))
    if query_symbols:
        local, local_receipt = load_local_stock_0901_vwaps(
            _missed_opening_minute_roots(),
            query_symbols,
            trading_date=observed.date(),
        )
        cached.update({symbol: dict(row) for symbol, row in local.items()})
        remote_symbols = sorted(set(query_symbols) - set(local))
        fetched: dict[str, dict[str, Any]] = {}
        priority = {symbol: index for index, symbol in enumerate(symbol_priority)}
        # A failed high-priority symbol must not monopolize every batch while
        # unrelated symbols have never been queried. Retain mode priority
        # within each group, and retry only after the fresh work has progressed.
        remote_symbols.sort(key=lambda symbol: (
            symbol in attempted, priority.get(symbol, len(priority)), symbol,
        ))
        if max_remote_symbols is not None:
            if max_remote_symbols < 1:
                raise ValueError("max_remote_symbols must be positive")
            remote_symbols = remote_symbols[:max_remote_symbols]
        def publish_partial():
            # Each resolved symbol is committed before another network wait.
            local_progress = {
                **prior_receipt,
                "source": "local_first_then_shioaji_0901_minute_price",
                "local": local_receipt,
                "remote": {"in_progress": True},
                "attempted_symbols": sorted(attempted),
                "retry_symbols": sorted(retry_symbols),
                "unqueried_symbols": len(set(symbols) - attempted - set(cached)),
                "requested_union_symbols": len(symbols),
                "resolved_union_symbols": len(set(symbols) & set(cached)),
                "unresolved_union_symbols": len(set(symbols) - set(cached)),
                "source_settling": bool(source_is_settling and set(symbols) - set(cached)),
            }
            _persist_missed_opening_prices(
                state_dir, observed, prices=cached, query_receipt=local_progress,
            )
            if on_progress is not None:
                on_progress(cached, local_progress)

        if local and remote_symbols:
            # Local evidence must not wait behind another mode's network I/O.
            attempted.update(local)
            retry_symbols.difference_update(local)
            publish_partial()

        def publish_remote(symbol, row):
            cached[symbol] = dict(row)
            attempted.add(symbol)
            retry_symbols.discard(symbol)
            publish_partial()
        if remote_symbols:
            fetched, remote_receipt = fetch_shioaji_historical_stock_0901_vwaps(
                remote_symbols,
                trading_date=observed.date(),
                max_traffic_fraction=0.90,
                progress_callback=lambda index, total, queried, resolved: notify_systemd(
                    "STATUS=missed-opening 09:01 recovery "
                    f"{index}/{total}; queried={queried}; resolved={resolved}"
                ),
                **({"nonblocking": True, "resolved_callback": publish_remote}
                   if max_remote_symbols is not None else {}),
            )
            cached.update({symbol: dict(row) for symbol, row in fetched.items()})
        else:
            remote_receipt = {
                "source": "not_required_local_0901_price_complete",
                "requested_symbols": 0,
                "queried_symbols": 0,
                "resolved_symbols": 0,
                "unqueried_symbols": 0,
                "error_counts": {},
                "stopped_for_traffic": False,
            }
        remote_attempted = set(remote_receipt.get("attempted_symbols") or ())
        remote_attempted.update(remote_receipt.get("contract_missing_symbol_codes") or ())
        if "attempted_symbols" not in remote_receipt:
            # Compatibility with a complete older provider receipt only.
            if not remote_receipt.get("error_counts") and not int(remote_receipt.get("unqueried_symbols") or 0):
                remote_attempted.update(remote_symbols)
        remote_attempted.update(fetched)
        completed = set(local) | remote_attempted
        attempted.update(completed)
        retry_symbols.difference_update(completed | set(cached))
        retry_symbols.update(remote_receipt.get("failed_symbols") or ())
        retry_symbols.update(remote_receipt.get("retry_symbols") or ())
        if remote_receipt.get("error_counts") and "failed_symbols" not in remote_receipt:
            retry_symbols.update(set(remote_symbols) - set(cached))
        receipt = {
            "source": "local_first_then_shioaji_0901_minute_price",
            "local": local_receipt,
            "remote": remote_receipt,
            "requested_symbols": len(query_symbols),
            "queried_symbols": int(remote_receipt.get("queried_symbols") or 0),
            "resolved_symbols": len(set(query_symbols) & set(cached)),
            "unqueried_symbols": len(set(symbols) - attempted - set(cached)),
            "error_counts": dict(remote_receipt.get("error_counts") or {}),
            "stopped_for_traffic": bool(remote_receipt.get("stopped_for_traffic")),
            "provider_policy_deferred": bool(remote_receipt.get("provider_policy_deferred")),
            "deferred_until_taipei": remote_receipt.get("deferred_until_taipei"),
            "attempted_symbols": sorted(attempted),
            "retry_symbols": sorted(retry_symbols),
            "batch_remote_symbols": len(remote_symbols),
            "requested_union_symbols": len(symbols),
            "resolved_union_symbols": len(set(symbols) & set(cached)),
            "unresolved_union_symbols": len(set(symbols) - set(cached)),
            "source_settling": bool(
                source_is_settling and set(symbols) - set(cached)
            ),
            "source_settle_deadline": datetime.combine(
                observed.date(),
                MISSED_OPENING_SOURCE_SETTLE_DEADLINE,
                tzinfo=TAIPEI,
            ).isoformat(timespec="seconds"),
        }
        _persist_missed_opening_prices(
            state_dir,
            observed,
            prices=cached,
            query_receipt=receipt,
        )
        return cached, receipt
    if prior_receipt.get("source_settling") and not source_is_settling:
        finalized_receipt = {
            **prior_receipt,
            "source_settling": False,
            "source_finalized_at": observed.isoformat(timespec="seconds"),
            "unresolved_union_symbols": len(set(symbols) - set(cached)),
        }
        _persist_missed_opening_prices(
            state_dir,
            observed,
            prices=cached,
            query_receipt=finalized_receipt,
        )
        return cached, finalized_receipt
    return cached, prior_receipt


def _missed_opening_query_pending(
    prices: Mapping[str, Any], receipt: Mapping[str, Any],
    symbols: set[str], observed: datetime,
) -> bool:
    """A mode waits for its own unresolved requests, never another mode's."""

    missing = symbols - set(prices)
    if not missing:
        return False
    if not receipt:
        return True
    if missing - set(receipt.get("attempted_symbols") or ()):
        return True
    if missing & set(receipt.get("retry_symbols") or ()):
        return True
    if "retry_symbols" not in receipt and receipt.get("error_counts"):
        return True
    return observed.timetz().replace(tzinfo=None) < MISSED_OPENING_SOURCE_SETTLE_DEADLINE


class _MissedOpeningPriceRecovery:
    """One bounded worker shares the existing quote client; only main writes NAV.

    Every completed batch is atomically receipted before the next batch. The
    event loop never waits on historical network I/O, and a restart resumes
    from the retained source prices rather than repeating the entire universe.
    """

    def __init__(self, state_dir: Path, *, batch_size: int = 8):
        self.state_dir = state_dir
        self.batch_size = batch_size
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._session_date = None
        self._prices: dict[str, dict[str, Any]] = {}
        self._receipt: dict[str, Any] = {}
        self._retry_after = 0.0

    def poll(self, observed: datetime, symbols: set[str], *, symbol_priority: tuple[str, ...] = ()):
        with self._lock:
            running = self._thread is not None and self._thread.is_alive()
            if self._session_date != observed.date():
                if running:
                    return {}, {}  # Never mix a previous session's prices.
                self._session_date = observed.date()
                self._prices, self._receipt = _load_missed_opening_prices(self.state_dir, observed)
                self._retry_after = 0.0
            prices, receipt = dict(self._prices), dict(self._receipt)
            settling_finalization = bool(
                receipt.get("source_settling")
                and observed.timetz().replace(tzinfo=None) >= MISSED_OPENING_SOURCE_SETTLE_DEADLINE
            )
            if (symbols and observed.timetz().replace(tzinfo=None) >= MISSED_OPENING_REPLAY_AT
                    and not running and time_module.monotonic() >= self._retry_after
                    and (_missed_opening_query_pending(prices, receipt, symbols, observed)
                         or settling_finalization)):
                self._thread = threading.Thread(
                    target=self._run, args=(observed, set(symbols), symbol_priority),
                    name="tw-missed-opening-prices", daemon=True,
                )
                self._thread.start()
            return prices, receipt

    def _run(self, observed: datetime, symbols: set[str], priority: tuple[str, ...]):
        try:
            prices, receipt = _resolve_missed_opening_prices(
                self.state_dir, observed, symbols,
                max_remote_symbols=self.batch_size, symbol_priority=priority,
                on_progress=self._publish_progress,
            )
        except Exception as exc:
            print(f"[tw-day-trade-sim] missed_opening_0901_price_error={type(exc).__name__}: {exc}", flush=True)
            with self._lock:
                self._retry_after = time_module.monotonic() + 5.0
            return
        with self._lock:
            self._prices, self._receipt = prices, receipt
            delay = 60.0 if receipt.get("stopped_for_traffic") else (
                30.0 if receipt.get("provider_policy_deferred") else
                5.0 if not receipt.get("unqueried_symbols") and (
                    receipt.get("retry_symbols") or receipt.get("source_settling")
                ) else 0.0
            )
            self._retry_after = time_module.monotonic() + delay


    def _publish_progress(self, prices, receipt):
        with self._lock:
            self._prices, self._receipt = dict(prices), dict(receipt)


def _build_research_terminal_source_contexts(*, observed, targets, limit_path, minute_roots):
    """Read retained source evidence only; no API, broker order or account write."""
    from scripts.rebuild_tw_day_trade_open_price_replay import _minute_bar_rows

    day = observed.date().isoformat()
    limit_path = Path(limit_path).resolve()
    before = limit_path.stat()
    with limit_path.open("rb") as stream:
        limit_sha = hashlib.file_digest(stream, "sha256").hexdigest()
    after = limit_path.stat()
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
        raise OSError("research terminal limit file changed during read")
    needed = {symbol for symbol, item in targets.items()
              if np.isclose(float(item["price"]), float(item["upper_limit"]), rtol=0, atol=1e-8)}
    bars, selected_files = {}, {}
    unresolved = set(needed)
    minute_key = f"{day}T13:30+08:00"
    # This live reader establishes only the terminal minute. Unlike a full-day
    # historical replay, it does not merge or infer the earlier intraday path.
    # A partial repair source must not hide a later root that actually retains
    # the terminal observation. Select one source per symbol and still require
    # the independent receipt/hash/volume audit before committing a paper fill.
    for root in minute_roots:
        if not unresolved:
            break
        candidate_bars, candidate_coverage = _minute_bar_rows(
            (Path(root).resolve(),), trading_date=observed.date(), symbols=unresolved,
            requested_minutes=frozenset({datetime_time(13, 30)}),
            include_explicit_terminal_zero=True)
        resolved = set()
        for symbol in sorted(unresolved):
            if minute_key not in candidate_bars.get(symbol, {}):
                continue
            sources = [row for row in candidate_coverage.get("source_files") or []
                       if symbol in (row.get("symbols") or [])]
            if len(sources) != 1:
                continue
            source = sources[0]
            key = source["path"]
            if key in selected_files and selected_files[key]["sha256"] != source["sha256"]:
                raise ValueError("research terminal minute source changed between roots")
            selected_files.setdefault(key, {**source, "symbols": []})["symbols"].append(symbol)
            bars[symbol] = candidate_bars[symbol]
            resolved.add(symbol)
        unresolved -= resolved
    for source in selected_files.values():
        source["symbols"].sort()
        source["symbol_count"] = len(source["symbols"])
    coverage = {"source_files": [selected_files[key] for key in sorted(selected_files)]}
    return _research_terminal_contexts_from_loaded(observed=observed, targets=targets,
        limit_path=limit_path, limit_sha=limit_sha, bars=bars, coverage=coverage)


def _research_terminal_contexts_from_loaded(*, observed, targets, limit_path, limit_sha, bars, coverage):
    """Share exactly the same source-envelope construction in live and replay."""
    day = observed.date().isoformat()
    needed = {symbol for symbol, item in targets.items()
              if np.isclose(float(item["price"]), float(item["upper_limit"]), rtol=0, atol=1e-8)}
    result = {}
    minute_key = f"{day}T13:30+08:00"
    for symbol, item in targets.items():
        proof = item["official_close_evidence"]
        sources = [row for row in coverage.get("source_files") or [] if symbol in (row.get("symbols") or [])]
        context = {"session_date": day, "price_limit_path": str(limit_path), "price_limit_sha256": limit_sha,
            "close": {"terminal_close_sources": [{"path": proof["source_path"], "sha256": proof["source_sha256"]}]},
            "intraday_replay": {"source_files": sources}}
        minute = (bars.get(symbol) or {}).get(minute_key)
        evidence = None
        if symbol in needed and minute is not None and len(sources) == 1:
            volume = minute.get("volume_shares")
            if (isinstance(volume, (int, float)) and not isinstance(volume, bool)
                    and np.isfinite(volume) and 0 <= volume < 2**53 and float(volume).is_integer()
                    and (volume > 0 or minute.get("explicit_zero_trade") is True)):
                evidence = {"contract": "source_backed_closing_minute_capacity_v1",
                    "session_date": day, "symbol": symbol, "minute": f"{day}T13:30:00+08:00",
                    "source_path": sources[0]["path"], "source_sha256": sources[0]["sha256"],
                    "volume_shares": int(volume)}
        result[symbol] = {"proof_sha256": proof["source_sha256"],
            "research_terminal_source_context": context,
            "research_closing_minute_evidence": evidence,
            "minute_required": symbol in needed}
    return result


class _ResearchTerminalSourceRecovery:
    """One asynchronous local-source reader; the financial loop never waits on IO."""

    def __init__(self, *, limit_root=Path("artifacts/live/tw_price_limits"),
                 minute_roots=None):
        self.limit_root = Path(limit_root)
        self.minute_roots = tuple(DEFAULT_LOCAL_MINUTE_ROOTS if minute_roots is None else minute_roots)
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._day = None
        self._signature = None
        self._source_generation = None
        self._results: dict[str, dict[str, Any]] = {}
        self._retry_after = 0.0

    def _source_generations(self, day, symbols):
        paths = [self.limit_root / f"{day}.parquet"]
        for root in self.minute_roots:
            root = Path(root)
            paths.append(root / f"trade_date={day}" / "data.parquet")
            paths.extend(root / "minute_chunks" / symbol for symbol in sorted(symbols))
        result = []
        for path in paths:
            try:
                stat = path.stat()
                generation = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
            except OSError:
                generation = None
            result.append((str(path), generation))
        return tuple(result)

    def poll(self, observed, targets):
        if observed.timetz().replace(tzinfo=None) < datetime_time(13, 30) or not targets:
            return {}
        signature = tuple(sorted((symbol, item["price"], item["upper_limit"],
                                  item["official_close_evidence"]["source_sha256"])
                                 for symbol, item in targets.items()))
        with self._lock:
            running = self._thread is not None and self._thread.is_alive()
            if self._day != observed.date():
                if running:
                    return {}  # Never publish a previous session's source result.
                self._day, self._signature, self._source_generation = observed.date(), None, None
                self._results, self._retry_after = {}, 0.0
            if signature != self._signature:
                self._signature, self._results, self._retry_after = signature, {}, 0.0
            generation = self._source_generations(observed.date().isoformat(), targets)
            if generation != self._source_generation:
                self._source_generation, self._results, self._retry_after = generation, {}, 0.0
            ready = {symbol: dict(row) for symbol, row in self._results.items()
                     if symbol in targets and row.get("proof_sha256")
                     == targets[symbol]["official_close_evidence"].get("source_sha256")}
            if not running and time_module.monotonic() >= self._retry_after:
                snapshot = {symbol: {**item, "official_close_evidence": dict(item["official_close_evidence"])}
                            for symbol, item in targets.items()}
                self._thread = threading.Thread(target=self._run, args=(observed, signature, generation, snapshot),
                    name="tw-research-terminal-sources", daemon=True)
                self._thread.start()
            return ready

    def _run(self, observed, signature, generation, targets):
        try:
            result = _build_research_terminal_source_contexts(observed=observed, targets=targets,
                limit_path=self.limit_root / f"{observed.date().isoformat()}.parquet",
                minute_roots=self.minute_roots)
        except Exception as exc:
            print(f"[tw-day-trade-sim] research_terminal_source_error={type(exc).__name__}: {exc}", flush=True)
            with self._lock:
                if self._source_generation == generation and self._signature == signature:
                    self._retry_after = time_module.monotonic() + 30.0
            return
        with self._lock:
            if self._day != observed.date() or self._signature != signature or self._source_generation != generation:
                return
            self._results = result
            # A source can be republished after a first read. Recheck while
            # inventory remains open; expensive work stays off the main loop.
            self._retry_after = time_module.monotonic() + 30.0


def _attach_research_terminal_source_context(quotes, *, engine, observed, recovery):
    """Submit eligible short residuals to the shared asynchronous local reader."""
    if observed.timetz().replace(tzinfo=None) < datetime_time(13, 30):
        return
    day, targets, conflicts = observed.date().isoformat(), {}, set()
    for mode in engine.state.get("modes", {}).values():
        if mode.get("session_date") != day or not mode.get("research_short_limit_up_close_penalty_rate"):
            continue
        for position in (mode.get("positions") or {}).values():
            if int(position.get("signed_shares") or 0) >= 0:
                continue
            symbol = str(position.get("symbol") or "")
            quote = quotes.get(symbol) or {}
            proof = quote.get("session_close_evidence") or {}
            try:
                price, upper = float(proof.get("price")), float(position.get("upper_limit"))
            except (TypeError, ValueError):
                continue
            if (not symbol or proof.get("session_date") != day or not np.isfinite(price) or price <= 0
                    or not np.isfinite(upper) or upper <= 0 or not proof.get("source_path")
                    or not proof.get("source_sha256")):
                continue
            item = {"price": price, "upper_limit": upper, "official_close_evidence": dict(proof)}
            if symbol in targets and targets[symbol] != item:
                conflicts.add(symbol)
            else:
                targets[symbol] = item
    for symbol in targets:
        quotes[symbol].pop("research_terminal_source_context", None)
        quotes[symbol].pop("research_closing_minute_evidence", None)
    for symbol in conflicts:
        targets.pop(symbol, None)
    if not targets:
        return
    for symbol, result in recovery.poll(observed, targets).items():
        if symbol not in targets or result.get("proof_sha256") != targets[symbol]["official_close_evidence"]["source_sha256"]:
            continue
        quotes[symbol]["research_terminal_source_context"] = result["research_terminal_source_context"]
        if result.get("research_closing_minute_evidence") is not None:
            quotes[symbol]["research_closing_minute_evidence"] = result["research_closing_minute_evidence"]


def _acquire_engine_lock(state_dir: Path):
    """Keep exactly one writer for the in-memory simulation state."""

    root = Path(state_dir)
    root.mkdir(parents=True, exist_ok=True)
    handle = (root / ".engine.lock").open("a+", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise RuntimeError(
            "simulation state already has a live writer; stop the running "
            "executor before using --rearm-flat-session"
        ) from None
    return handle


def _write_preopen_readiness(
    state_dir: Path,
    *,
    session_date: str,
    component: str,
    status: str,
    observed: datetime,
    elapsed_ms: float | None = None,
    details: dict[str, Any] | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """Atomically receipt the executor's independent pre-open dependencies."""

    path = Path(state_dir) / "preopen_readiness.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError):
        payload = {}
    if not isinstance(payload, dict) or payload.get("session_date") != session_date:
        payload = {
            "schema_version": 1,
            "session_date": session_date,
            "simulation_only": True,
            "production_order_possible": False,
            "components": {},
        }
    components = payload.get("components")
    if not isinstance(components, dict):
        components = {}
    components[component] = {
        "status": str(status),
        "checked_at": observed.isoformat(timespec="milliseconds"),
        "elapsed_ms": (
            round(max(0.0, float(elapsed_ms)), 3) if elapsed_ms is not None else None
        ),
        "details": dict(details or {}),
        "error": error,
    }
    payload["components"] = components
    component_statuses = {
        str((components.get(name) or {}).get("status") or "pending")
        for name in ("eligibility", "shioaji_quote")
    }
    payload["status"] = (
        "failed"
        if "failed" in component_statuses
        else "ready"
        if component_statuses == {"ready"}
        else "warming"
    )
    payload["updated_at"] = observed.isoformat(timespec="milliseconds")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    try:
        temporary.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return payload


def _fee_schedule(config: Any) -> TaiwanFeeSchedule:
    trading = config.trading
    return TaiwanFeeSchedule(
        commission_rate=float(trading.tw_commission_rate),
        commission_discount=float(trading.tw_commission_discount),
        commission_rebate_timing=str(trading.tw_commission_rebate_timing),
        stock_sell_tax=float(trading.tw_stock_sell_tax),
        etf_sell_tax=float(trading.tw_etf_sell_tax),
        day_trade_stock_sell_tax=float(trading.tw_day_trade_stock_sell_tax),
        day_trade_etf_sell_tax=float(trading.tw_day_trade_etf_sell_tax),
        minimum_commission=float(trading.tw_minimum_commission),
        commission_rounding=str(trading.tw_commission_rounding),
        tax_rounding=str(trading.tw_tax_rounding),
        settlement_lag_sessions=int(trading.tw_settlement_lag_sessions),
        cash_lot_size=int(trading.tw_cash_lot_size),
        day_trade_default_lot_size=int(trading.tw_day_trade_lot_size),
    )


def _require_supported_paper_accounting(experiment: Any, *, promoted_research: Mapping[str, Any] | None = None) -> None:
    """Admit nonzero research costs only from an independently promoted ledger.

    A nonzero value is a close-time expense on source-uncovered limit-up
    shorts, not a commission or a broker fill. Ignoring it would silently
    overstate paper NAV and make the selected model's results incomparable.
    """
    rate = float(experiment.trading.tw_day_trade_short_limit_up_penalty_rate)
    if rate != 0.0:
        if promoted_research is not None:
            from stockagent.live.day_trade_addition import verify_promoted_research_admission
            verify_promoted_research_admission(rate=rate, **promoted_research)
            return
        raise ValueError(
            "unsupported_paper_accounting: "
            "tw_day_trade_short_limit_up_penalty_rate requires an audited "
            "source-capacity-aware close expense and recovery contract"
        )


def _mode_specs(
    markets_dir: Path,
    *,
    include_disabled: bool = False,
    research_accounting_preflight_only: bool = False,
    isolated_provisional_research_replay: bool = False,
    preflight_market_config: Path | None = None,
    promoted_research_state_dir: Path | None = None,
) -> tuple[list[ModeSpec], dict[str, LiveMarketConfig], dict[str, str]]:
    if research_accounting_preflight_only and isolated_provisional_research_replay:
        raise ValueError("research source inspection and provisional replay are distinct")
    inspect_research = research_accounting_preflight_only or isolated_provisional_research_replay
    if promoted_research_state_dir is not None and inspect_research:
        raise ValueError("promoted runtime admission is separate from isolated research inspection")
    if inspect_research and not include_disabled:
        raise ValueError("research accounting inspection requires disabled candidates")
    if preflight_market_config is not None and not inspect_research:
        raise ValueError("single candidate configuration is limited to research inspection")
    if isolated_provisional_research_replay and preflight_market_config is None:
        raise ValueError("provisional replay requires an exact disabled candidate configuration")
    if preflight_market_config is None:
        configs = load_market_configs(markets_dir)
    else:
        selected_config = load_market_config(preflight_market_config)
        configs = {selected_config.market: selected_config}
    specs: list[ModeSpec] = []
    selected: dict[str, LiveMarketConfig] = {}
    errors: dict[str, str] = {}
    for market, live in configs.items():
        if (
            not live.enabled and not include_disabled
        ) or not live.day_trade_simulation_enabled:
            continue
        selected[market] = live
        try:
            experiment = load_config(_repo_path(live.config_path))
            if str(experiment.trading.execution_mode) != "tw_day_trade":
                raise ValueError(
                    "simulation consumer requires execution_mode=tw_day_trade"
                )
            # Disabled candidates may be inspected or sent to the explicitly
            # isolated provisional replay. Neither is production admission;
            # the live executor and normal replay keep the accounting guard.
            if not inspect_research or live.enabled:
                promoted_research = None
                if (promoted_research_state_dir is not None and live.enabled
                        and float(experiment.trading.tw_day_trade_short_limit_up_penalty_rate) != 0.0):
                    if not live.checkpoint_path:
                        raise ValueError("promoted research mode lacks its selected checkpoint")
                    promoted_research = {
                        "live": promoted_research_state_dir, "market": market,
                        "initial_capital": float(live.current_capital or live.initial_capital
                                                 or experiment.trading.volume_participation_equity),
                        "checkpoint": _repo_path(live.checkpoint_path), "config": _repo_path(live.config_path),
                    }
                _require_supported_paper_accounting(experiment, promoted_research=promoted_research)
            initial_capital = float(
                live.current_capital
                or live.initial_capital
                or experiment.trading.volume_participation_equity
            )
            checkpoint = (
                str(_repo_path(live.checkpoint_path)) if live.checkpoint_path else None
            )
            specs.append(
                ModeSpec(
                    market=market,
                    label=live.label,
                    initial_capital_twd=initial_capital,
                    config_path=str(_repo_path(live.config_path)),
                    checkpoint_path=checkpoint,
                    parquet_root=_repo_path(experiment.data.parquet_root),
                    live_output_dir=_repo_path(resolved_live_output_dir(live)),
                    fee_schedule=_fee_schedule(experiment),
                    lot_size=int(experiment.trading.tw_day_trade_lot_size),
                    price_limit_offset_ticks=1,
                    # Live paper execution is causal: after the 09:00 signal is
                    # atomically published, buy/cover uses the first later best
                    # Ask and sell/short uses the first later best Bid. The full
                    # model target is booked at that observed price without an
                    # exchange-depth or broker-fill claim. Replay tools replace
                    # this with the explicit 09:01 counterfactual policy.
                    entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
                    entry_price_offset_ticks=0,
                    residual_margin_conversion=live.day_trade_residual_margin_conversion,
                    terminal_liquidation_unlimited_capacity=(
                        live.day_trade_terminal_liquidation_unlimited_capacity
                    ),
                    strict_intraday=live.day_trade_strict_intraday,
                    research_short_limit_up_close_penalty_rate=float(
                        experiment.trading.tw_day_trade_short_limit_up_penalty_rate),
                    opening_reference_policy=live.day_trade_opening_reference_policy,
                    signal_update_policy=live.day_trade_signal_update_policy,
                    odd_lot_execution_policy=live.day_trade_odd_lot_execution_policy,
                    margin_corporate_action_reference_path=((_repo_path(live.day_trade_margin_action_data_dir)
                        if live.day_trade_margin_action_data_dir else resolve_day_trade_rule_data_dir(
                        live.day_trade_rule_data_dir,
                        parquet_root=_repo_path(experiment.data.parquet_root), repo_root=REPO_ROOT,
                    )) / "tw_corporate_action_reference.parquet"),
                    margin_financing_ratio=float(experiment.trading.tw_day_trade_margin_financing_ratio),
                    margin_financing_annual_rate=float(experiment.trading.tw_day_trade_margin_financing_annual_rate),
                    entry_sweep_funding_policy=(
                        "proportional_net_reservation_v1"
                        if experiment.trading.tw_day_trade_entry_remainder_policy == "frozen_target_until_1320"
                        else "legacy_sequential"
                    ),
                    margin_short_annual_borrow_rate=float(experiment.trading.tw_day_trade_margin_short_annual_borrow_rate),
                    margin_short_handling_fee_rate=float(experiment.trading.tw_day_trade_margin_short_handling_fee_rate),
                )
            )
        except Exception as exc:
            errors[market] = f"{type(exc).__name__}: {exc}"
    return specs, selected, errors


def _signal_file_signature(path: Path) -> tuple[int, ...]:
    st = path.stat()
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _latest_signal(
    spec: ModeSpec, now: datetime
) -> tuple[dict[str, Any], list[dict[str, Any]]] | None:
    """Read only a stable, identity-checked current execution pointer.

    The producer writes a summary and compact weights *before* committing the
    pointer. Directory scans can therefore expose an unpublished signal to
    the executor; an absent, stale, malformed or changing pointer must wait.
    """
    pointer_path = spec.live_output_dir / "latest_signal.json"
    try:
        signature = _signal_file_signature(pointer_path)
        cache_key = str(pointer_path.resolve())
        session_date = now.date().isoformat()
        if _PREOPEN_POINTER_REJECTIONS.get(cache_key) == (signature, session_date):
            return None
        cached = _LATEST_SIGNAL_CACHE.get(cache_key)
        if (cached and cached[0] == signature
                and _signal_file_signature(Path(cached[3]["summary_path"])) == cached[1]
                and _signal_file_signature(Path(cached[3]["execution_weights_path"])) == cached[2]
                and _signal_file_signature(pointer_path) == signature):
            summary, rows = cached[3], cached[4]
            if str(summary.get("asof_date") or "")[:10] == now.date().isoformat():
                return dict(summary), list(rows)
            return None
        if signature[2] > 64 * 1024:
            return None
        pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
        market = str(spec.signal_market or spec.market)
        signal_id = pointer.get("signal_id")
        if (pointer.get("schema_version") != 2 or pointer.get("market") != market
                or not isinstance(signal_id, str) or not signal_id
                or Path(signal_id).name != signal_id or "\\" in signal_id):
            return None
        for name in ("signal_ready_at", "artifact_published_at"):
            parsed = datetime.fromisoformat(str(pointer.get(name) or "").replace("Z", "+00:00"))
            if parsed.utcoffset() is None or parsed.astimezone(TAIPEI).date() != now.date():
                return None
        ready_at = datetime.fromisoformat(str(pointer["signal_ready_at"]).replace("Z", "+00:00"))
        published_at = datetime.fromisoformat(str(pointer["artifact_published_at"]).replace("Z", "+00:00"))
        if published_at < ready_at:
            return None
        if published_at.astimezone(TAIPEI).timetz().replace(tzinfo=None) < LIVE_ENTRY_GATE:
            # Keep a single observation in the service journal without
            # manufacturing a rejected ledger transaction or blocking the
            # opening owner on a durable write. Recheck the pointer before
            # caching the rejection to handle concurrent atomic publication.
            if _signal_file_signature(pointer_path) == signature:
                _PREOPEN_POINTER_REJECTIONS[cache_key] = (signature, session_date)
                print(
                    "[tw-day-trade-sim] opening_pointer=waiting_actual_opening_signal "
                    f"market={market} signal={signal_id} "
                    f"artifact_published_at={published_at.isoformat(timespec='microseconds')}",
                    flush=True,
                )
            return None
        summary_path = Path(str(pointer.get("summary_path") or ""))
        weights_path = Path(str(pointer.get("weights_path") or ""))
        execution_weights_path = Path(str(pointer.get("execution_weights_path") or ""))
        root = spec.live_output_dir.resolve()
        summary_path = summary_path.resolve(strict=True)
        execution_weights_path = execution_weights_path.resolve(strict=True)
        weights_path = weights_path.resolve()
        if (not summary_path.is_relative_to(root) or summary_path.name != "summary.json"
                or summary_path.parent.name != signal_id
                or execution_weights_path.parent != summary_path.parent
                or execution_weights_path.name != "execution_weights.json"
                or weights_path.parent != summary_path.parent
                or weights_path.name != "target_weights.parquet"):
            return None
        summary_signature = _signal_file_signature(summary_path)
        weights_signature = _signal_file_signature(execution_weights_path)
        if summary_signature[2] > 16 * 1024 * 1024 or weights_signature[2] > 16 * 1024 * 1024:
            return None
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        if (
            isinstance(summary, dict)
            and summary.get("market") == market
            and summary.get("signal_id") == signal_id
            and str(summary.get("asof_date") or "")[:10] == now.date().isoformat()
            and summary.get("execution_mode") == "tw_day_trade"
            and summary.get("signal_ready_at") == pointer.get("signal_ready_at")
            and summary.get("artifact_published_at") == pointer.get("artifact_published_at")
        ):
            rows = read_execution_weight_rows(execution_weights_path, market=market, signal_id=signal_id)
            if (not rows or len(rows) > 20_000
                    or _signal_file_signature(pointer_path) != signature
                    or _signal_file_signature(summary_path) != summary_signature
                    or _signal_file_signature(execution_weights_path) != weights_signature):
                return None
            summary = dict(summary)
            summary["summary_path"] = str(summary_path)
            summary["weights_path"] = str(weights_path)
            summary["execution_weights_path"] = str(execution_weights_path)
            _LATEST_SIGNAL_CACHE[cache_key] = (signature, summary_signature, weights_signature, summary, rows)
            return dict(summary), list(rows)
    except (OSError, TypeError, ValueError, AttributeError, json.JSONDecodeError):
        pass
    return None


def _entry_candidate_symbols(
    *,
    spec: ModeSpec,
    rows: list[dict[str, Any]],
    eligibility: dict[str, Any],
    filter_initial_capital_lots: bool = True,
) -> tuple[set[str], dict[str, float]]:
    """Quote only eligible names capable of producing a whole-lot order."""

    symbols: set[str] = set()
    fallback: dict[str, float] = {}
    for row in rows:
        weight = float(row.get("target_weight") or 0.0)
        if weight == 0.0 or not bool(row.get("tradable")):
            continue
        # Missing an opening price deliberately clears the provisional model
        # direction flags. This is a request for evidence, not a permanent
        # denial: match the executor's pending-price rule while retaining the
        # independent session eligibility and short-open checks below.
        pending_opening_price = bool(row.get("opening_price_wait_reason")) or (
            getattr(spec, "signal_update_policy", None) == SIGNAL_UPDATE_PROGRESSIVE
            and not (np.isfinite(float(row.get("open_price") or 0.0))
                     and float(row.get("open_price") or 0.0) > 0.0)
        )
        if weight > 0.0 and not bool(row.get("can_buy")) and not pending_opening_price:
            continue
        if weight < 0.0 and not bool(row.get("can_sell")) and not pending_opening_price:
            continue
        symbol = str(row.get("symbol") or "")
        evidence = eligibility.get(symbol)
        if (
            not symbol
            or evidence is None
            or not evidence.covered
            or not evidence.eligible
            or (weight < 0.0 and not evidence.short_open)
        ):
            continue
        sizing_price = float(row.get("open_price") or row.get("current_price") or 0.0)
        if np.isfinite(sizing_price) and sizing_price > 0.0:
            requested = int(
                abs(weight) * float(spec.initial_capital_twd) / sizing_price
            )
            if filter_initial_capital_lots and requested < int(spec.lot_size):
                continue
            fallback[symbol] = sizing_price
        else:
            fallback[symbol] = 1.0
        symbols.add(symbol)
    return symbols, fallback


def _entry_and_carry_quote_symbols(*, spec, rows, eligibility, mode):
    """Pricing scope includes held inventory even when its new target is zero."""
    symbols, fallback = _entry_candidate_symbols(
        spec=spec, rows=rows, eligibility=eligibility, filter_initial_capital_lots=False
    )
    # NAV compounds and is not the initial deposit. Quote discovery cannot
    # reject a future whole-lot order using yesterday's/initial funding proxy;
    # the canonical engine freezes actual opening NAV and sizes after pricing.
    for position in (mode.get("positions") or {}).values():
        symbol = str(position.get("symbol") or "")
        if symbol and int(position.get("signed_shares") or 0):
            symbols.add(symbol)
            fallback.setdefault(symbol, float(position.get("last_mark_price") or position.get("entry_price") or 1.0))
    return symbols, fallback


def _missed_opening_quote_symbols(*, spec, rows, eligibility, mode, observed, price_limits=None):
    """Exclude only provably zero replay orders, using the real account NAV.

    The lower daily price limit, rather than an unproven later opening value,
    gives a conservative upper bound on possible shares. Carried inventory,
    unsettled corporate-action accounting, missing limits or invalid NAV keep
    the broad discovery scope. Live execution does not use this optimization.
    """

    symbols, fallback = _entry_and_carry_quote_symbols(
        spec=spec, rows=rows, eligibility=eligibility, mode=mode
    )
    if (any(int(p.get("signed_shares") or 0) for p in (mode.get("positions") or {}).values())
            or mode.get("corporate_action_ledger")
            or mode.get("initial_capital_twd") is None):
        return symbols, fallback
    nav = (
        float(mode.get("session_sizing_nav_twd") or 0.0)
        if mode.get("sizing_session_date") == observed.date().isoformat()
        else realized_account_nav(mode)
    )
    if not np.isfinite(nav) or nav <= 0.0:
        return symbols, fallback
    if price_limits is None:
        price_limits, _ = _load_prepared_tw_price_limits(observed.date().isoformat())
    for row in rows:
        symbol = str(row.get("symbol") or "")
        limits = price_limits.get(symbol) or (None, None, None)
        try:
            upper, lower = float(limits[1] or 0.0), float(limits[2] or 0.0)
        except (TypeError, ValueError, IndexError):
            continue
        weight = float(row.get("target_weight") or 0.0)
        if (symbol in symbols and np.isfinite(lower) and lower > 0.0
                and np.isfinite(upper) and upper >= lower
                and np.isfinite(weight)
                and whole_lot_target_shares(weight, nav, lower, spec.lot_size) == 0):
            symbols.remove(symbol)
            fallback.pop(symbol, None)
    return symbols, fallback


def _replay_sizing_open_evidence(signal_open, quote, recovery=None, *, session_date=None, symbol=None):
    """Accept only a first-trade opening proven within the replay minute.

    A late signal or later live snapshot may contain a genuine session open,
    but that alone does not establish that the first trade existed by 09:01.
    The completed-minute source or a contemporaneous non-trial quote must
    supply the independent clock and trade evidence. Never use a model-only
    carried reference, the 09:01 execution price, or an unclocked open.
    """
    def positive(value):
        try:
            value = float(value)
            if np.isfinite(value) and value > 0:
                return value
        except (TypeError, ValueError):
            pass
        return None

    recovery = recovery if isinstance(recovery, Mapping) else {}
    source = str(recovery.get("session_open_price_source") or "")
    trusted_source = source in {
        "shioaji:historical_first_trade_session_open",
        "shioaji:historical_kbar_0901_open_first_trade",
    } or source.startswith("local_minute_parquet_0901_first_print_open:")
    try:
        start = datetime.fromisoformat(str(recovery.get("source_window_start")))
        end = datetime.fromisoformat(str(recovery.get("source_window_end")))
        valid_window = (
            session_date is not None and start.tzinfo is not None and end.tzinfo is not None
            and start.utcoffset() == timedelta(hours=8) and end.utcoffset() == timedelta(hours=8)
            and start.date() == session_date and end.date() == session_date
            and datetime_time(9, 0) <= start.time() <= datetime_time(9, 1)
            and datetime_time(9, 0) <= end.time() <= datetime_time(9, 1)
            and start <= end
        )
    except (TypeError, ValueError):
        valid_window = False
    if (trusted_source and valid_window and positive(recovery.get("tick_volume_units_0901"))
            and (symbol is None or str(recovery.get("symbol") or "") == symbol)
            and (value := positive(recovery.get("session_open_price_0900"))) is not None):
        return value, source
    # `open` is tied to the quote row, not a separate later auction callback.
    # Check both its local receipt and exchange clock; a same-day quote at
    # 09:19 is insufficient to backdate a simulated 09:01 opening.
    quote = quote if isinstance(quote, Mapping) else {}
    try:
        received = datetime.fromisoformat(str(quote.get("quote_at")))
        exchange = datetime.fromisoformat(str(quote.get("book_exchange_at") or quote.get("exchange_quote_at")))
        contemporaneous = (
            session_date is not None
            and received.tzinfo is not None and exchange.tzinfo is not None
            and received.utcoffset() == timedelta(hours=8)
            and exchange.utcoffset() == timedelta(hours=8)
            and received.date() == session_date and exchange.date() == session_date
            and datetime_time(9, 0) <= received.time() <= datetime_time(9, 1)
            and datetime_time(9, 0) <= exchange.time() <= datetime_time(9, 1)
        )
    except (TypeError, ValueError):
        contemporaneous = False
    if (contemporaneous and quote.get("simtrade") is False
            and positive(quote.get("cumulative_volume_lots"))
            and (symbol is None or str(quote.get("symbol") or "") == symbol)
            and (value := positive(quote.get("open"))) is not None):
        return value, str(quote.get("source") or "observed_session_open")
    return None, None


def _replay_rows_with_verified_opens(rows, sizing_opens):
    """Prevent the engine's normal row fallback from bypassing replay proof."""
    return [
        {**row, "open_price": sizing_opens.get(str(row.get("symbol") or ""))}
        for row in rows
    ]


def _replay_sizing_open_price(signal_open, quote, recovery=None, *, session_date=None, symbol=None):
    return _replay_sizing_open_evidence(
        signal_open, quote, recovery, session_date=session_date, symbol=symbol,
    )[0]


def _fetch_quotes(
    *,
    symbols: list[str],
    fallback_by_symbol: dict[str, float],
    parquet_root: Path,
    trading_date: datetime,
    use_stream: bool = False,
    priority_symbols: tuple[str, ...] = (),
    pending_symbols: tuple[str, ...] = (),
) -> dict[str, dict[str, Any]]:
    if not symbols:
        return {}
    if use_stream:
        return fetch_shioaji_stock_live_quotes(
            symbols, trading_date=trading_date.date(), priority_symbols=priority_symbols,
            **({"pending_symbols": pending_symbols} if pending_symbols else {}),
        )
    fallback = np.asarray(
        [float(fallback_by_symbol.get(symbol) or 1.0) for symbol in symbols],
        dtype=np.float64,
    )
    snapshot = fetch_shioaji_stock_snapshots(
        symbols,
        fallback,
        cache_ttl_seconds=0.0,
    )
    upper = (
        np.asarray(snapshot.upper_limit_prices, dtype=np.float64)
        if snapshot.upper_limit_prices is not None
        else np.full((len(symbols),), np.nan, dtype=np.float64)
    )
    lower = (
        np.asarray(snapshot.lower_limit_prices, dtype=np.float64)
        if snapshot.lower_limit_prices is not None
        else np.full((len(symbols),), np.nan, dtype=np.float64)
    )
    missing_limits = ~np.isfinite(upper) | ~np.isfinite(lower)
    if np.any(missing_limits):
        # Static daily limits are normally prepared before 09:00.  If an
        # unrelated pre-open refresh fails first, do not let otherwise valid
        # Shioaji Bid/Ask quotes collapse every paper order to flat.  Recover
        # the missing official reference/limits from TWSE/TPEx MIS once, then
        # reuse the process-cached Shioaji observations so the fallback never
        # substitutes MIS prices for the execution book.
        prepare_tw_price_limit_snapshot(
            symbols,
            fallback,
            parquet_root=parquet_root,
            trading_date=trading_date.date().isoformat(),
        )
        snapshot = fetch_shioaji_stock_snapshots(
            symbols,
            fallback,
            cache_ttl_seconds=60.0,
        )
    return quote_map_from_snapshot(
        symbols,
        snapshot,
        trading_date=trading_date.date(),
    )


def _attach_snapshot_valuation_quotes(quotes, *, engine, observed):
    """Refresh missing held-side marks after the session, not execution evidence.

    A fresh Snapshot read can value a paper position even when it does not
    expose simtrade. Such a mark is explicitly indicative. It must not supply
    bid/ask, last, minute volume or non-trial flags to the order/fill engine.
    During the session, do not poll broker Snapshots as an alternative to the
    live subscription. Missing observations remain explicitly missing/stale.
    """

    clock = observed.astimezone(TAIPEI).timetz().replace(tzinfo=None)
    if datetime_time(9, 0) <= clock < datetime_time(13, 35):
        return
    held: dict[str, set[str]] = {}
    fallback: dict[str, float] = {}
    for mode in engine.state.get("modes", {}).values():
        for position in (mode.get("positions") or {}).values():
            if not int(position.get("signed_shares") or 0):
                continue
            symbol = str(position["symbol"])
            held.setdefault(symbol, set()).add("bid" if position.get("side") == "long" else "ask")
            fallback[symbol] = float(position.get("last_mark_price") or position.get("entry_price") or 1.0)
    missing = sorted(
        symbol for symbol, sides in held.items()
        if any(not (np.isfinite(float((quotes.get(symbol) or {}).get(side) or 0.0))
                    and float((quotes.get(symbol) or {}).get(side) or 0.0) > 0.0)
               for side in sides)
    )
    if not missing:
        return
    snapshot = fetch_shioaji_stock_snapshots(
        missing, np.asarray([fallback[s] for s in missing], dtype=np.float64),
        cache_ttl_seconds=0.0,
    )
    rows = quote_map_from_snapshot(missing, snapshot, trading_date=observed.date())
    available = snapshot.available_mask
    for index, symbol in enumerate(missing):
        if available is None or not bool(available[index]):
            continue
        row = rows[symbol]
        # Prior-session books, explicit trial observations and carried fallback
        # prices cannot become fresh marks. Unknown simtrade stays unknown.
        if (row.get("simtrade") is True
                or (quotes.get(symbol) or {}).get("simtrade") is True
                or not str(row.get("exchange_quote_at") or "").startswith(observed.date().isoformat())):
            continue
        target = quotes.setdefault(symbol, {})
        target.update({
            "valuation_bid": row.get("bid"),
            "valuation_ask": row.get("ask"),
            "valuation_quote_at": row.get("quote_at"),
            "valuation_quote_source": row.get("source"),
            "valuation_simtrade": row.get("simtrade"),
            "valuation_evidence": "indicative_snapshot_book_only_not_execution_evidence_v1",
        })


def _attach_capacity_open_entry_references(quotes, *, symbols, observed, parquet_root):
    """Reuse the producer receipt only for pending, out-of-capacity entries."""
    if not datetime_time(9, 0) <= observed.time() < EXIT_LIMIT_TIME:
        return
    limited = {
        symbol for symbol in symbols
        if (row := quotes.get(symbol)) and row.get("stream_capacity_limited") is True
        and row.get("stream_subscribed") is False and row.get("capacity_proxy_excluded") is False
        and row.get("available") is not True
    }
    if not limited:
        return
    facts = read_stock_open_capacity_references(limited, observed=observed, parquet_root=parquet_root)
    if facts:
        limits, _ = _load_prepared_tw_price_limits(observed.date().isoformat())
        for symbol, proof in facts.items():
            if symbol in limits:
                _, upper, lower = limits[symbol]
                quotes[symbol]["capacity_open_entry_reference"] = {
                    **proof, "lower_limit": lower, "upper_limit": upper,
                }


def _attach_terminal_official_close_context(quotes, *, engine, specs, configs, observed):
    """Read canonical retained official reports; never request broker orders.

    This runs only for current-session, opt-in residuals after close and reuses
    the existing official-close reconciliation parser and source SHA receipts.
    The auction callback remains the low-latency path when already available.
    """
    from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT
    if observed.time() < datetime_time(13, 30):
        return
    from scripts.settle_tw_day_trade_official_close import official_closes
    by_root: dict[Path, set[str]] = {}
    for spec in specs:
        mode = engine.state.get("modes", {}).get(spec.market, {})
        if (mode.get("terminal_close_contract") != TERMINAL_CLOSE_UNLIMITED_CONTRACT
                or mode.get("session_date") != observed.date().isoformat()):
            continue
        symbols = {p["symbol"] for p in (mode.get("positions") or {}).values() if p.get("signed_shares")}
        if not symbols:
            continue
        root = resolve_day_trade_rule_data_dir(
            configs[spec.market].day_trade_rule_data_dir,
            parquet_root=spec.parquet_root, repo_root=REPO_ROOT,
        ) / "raw"
        by_root.setdefault(root, set()).update(symbols)
    for root, symbols in by_root.items():
        # Exchanges publish independently. A missing/invalid OTC report must
        # not withhold an already validated listed close (and vice versa).
        # Keep the strict date/status/SHA parser for each source; this is not a
        # fallback to yesterday's close or permission to fill unpriced rows.
        prices = {}
        for exchange in ("twse", "tpex"):
            try:
                source_prices, _ = official_closes(
                    root, observed.date(), exchanges=(exchange,), pin_sources=True
                )
            except FileNotFoundError:
                continue  # Publication may follow the actual auction.
            except (ValueError, OSError) as exc:
                print(
                    f"[tw-day-trade-sim] terminal_close_source_error "
                    f"exchange={exchange} error={type(exc).__name__}: {exc}",
                    flush=True,
                )
                continue
            # Cross-venue duplicate identities are not independent evidence.
            # Withhold just the conflicting key, not unrelated valid prices.
            for symbol, row in source_prices.items():
                if symbol in prices:
                    prices[symbol] = {}
                    print(
                        f"[tw-day-trade-sim] terminal_close_source_conflict symbol={symbol}",
                        flush=True,
                    )
                else:
                    prices[symbol] = row
        for symbol in symbols:
            row = prices.get(symbol) or {}
            raw_row = row.get("official_row") or {}
            raw_volume = next((raw_row[k] for k in ("成交股數", "成交量") if k in raw_row), None)
            try:
                volume = float(str(raw_volume).replace(",", ""))
                has_trade = np.isfinite(volume) and volume > 0 and volume.is_integer()
            except (ValueError, TypeError):
                has_trade = False
            if row.get("price") is None or not has_trade:
                continue  # A halted/no-trade carried close is not an execution price.
            quotes.setdefault(symbol, {})["session_close_evidence"] = {
                "session_date": row["official_date"], "symbol": symbol, "price": row["price"],
                "source": row["source"], "source_sha256": row["source_sha256"],
                "source_path": row["source_path"], "price_basis": row["price_basis"],
            }


def _attach_benchmark_previous_close_context(
    quotes: dict[str, dict[str, Any]],
    *,
    symbols: set[str],
    parquet_root: Path,
    trading_date: datetime,
) -> None:
    """Attach the last completed official close needed for live total return.

    The corporate-action archive is intentionally complete only through the
    preceding session before the open.  Pairing that boundary with today's
    official Shioaji/MIS reference price proves today's adjustment factor
    without waiting for an after-close archive rebuild or issuing another API
    request.
    """

    day = trading_date.date()
    root = Path(parquet_root).resolve()
    for symbol in sorted(symbols):
        quote = quotes.get(symbol)
        if not isinstance(quote, dict):
            continue
        key = (str(root), day.isoformat(), symbol)
        context = _BENCHMARK_PREVIOUS_CLOSE_CACHE.get(key)
        if context is None:
            path = root / f"{symbol}_features.parquet"
            if not path.is_file():
                continue
            try:
                lazy = pl.scan_parquet(path)
                schema = lazy.collect_schema()
                expressions: list[pl.Expr] = [
                    pl.col("date").cast(pl.Date),
                    pl.col("close").cast(pl.Float64),
                ]
                if "data_source" in schema.names():
                    expressions.append(pl.col("data_source").cast(pl.String))
                frame = (
                    lazy.filter(pl.col("date").cast(pl.Date) < day)
                    .select(expressions)
                    .sort("date")
                    .tail(1)
                    .collect()
                )
                if frame.height != 1:
                    continue
                source_row = frame.row(0, named=True)
                previous_close = float(source_row["close"])
                previous_date = source_row["date"]
                source = str(source_row.get("data_source") or "")
                if (
                    not np.isfinite(previous_close)
                    or previous_close <= 0.0
                    or not source.endswith("_official")
                ):
                    continue
                context = {
                    "previous_close": previous_close,
                    "previous_close_date": previous_date.isoformat(),
                    "previous_close_source": f"{source}:{path}",
                }
                _BENCHMARK_PREVIOUS_CLOSE_CACHE[key] = context
            except (OSError, TypeError, ValueError):
                continue
        quote.update(context)
        quote["reference_price_source"] = str(
            quote.get("source") or "official_shioaji_or_mis_reference"
        )


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _attach_tx_benchmark_previous_close_context(
    quote: dict[str, Any],
    *,
    current_contract_code: str,
    trading_date: datetime,
    day_session_path: Path = REPO_ROOT
    / "data_tw_index_futures/day_session_contracts.parquet",
    history_root: Path = REPO_ROOT
    / "data_tw_index_futures/shioaji_history/TXFR1",
) -> None:
    """Attach the latest receipt-backed close for the same physical TX month.

    A continuous code's reference/settlement value is not assumed to be the
    preceding closing trade. Prefer the canonical all-contract daily table;
    allow a newer retained TXFR1 tick only when its receipt proves that the
    query resolved to the exact current physical contract.
    """

    contract_code = str(current_contract_code or "").strip().upper()
    if not contract_code or not isinstance(quote, dict):
        return
    day = trading_date.date()
    cache_key = (str(Path(day_session_path).resolve()), day.isoformat(), contract_code)
    cached = _TX_BENCHMARK_PREVIOUS_CLOSE_CACHE.get(cache_key)
    if cached is not None:
        quote.update(cached)
        return

    candidates: list[tuple[datetime, dict[str, Any]]] = []
    delivery_month = str(quote.get("delivery_month") or "").strip()
    daily_path = Path(day_session_path)
    if daily_path.is_file() and delivery_month:
        try:
            frame = (
                pl.scan_parquet(daily_path)
                .filter(
                    (pl.col("product") == "TX")
                    & (pl.col("contract_month").cast(pl.String) == delivery_month)
                    & (pl.col("date").cast(pl.Date) < day)
                    & pl.col("close").cast(pl.Float64).is_finite()
                    & (pl.col("close").cast(pl.Float64) > 0.0)
                )
                .select("date", "close", "source_file", "source_sha256")
                .sort("date")
                .tail(1)
                .collect()
            )
            if frame.height == 1:
                row = frame.row(0, named=True)
                observed_day = row["date"]
                candidates.append(
                    (
                        datetime.combine(observed_day, datetime_time(13, 45)),
                        {
                            "previous_close": float(row["close"]),
                            "previous_close_date": observed_day.isoformat(),
                            "previous_close_source": (
                                f"official_taifex_all_contract_daily:{daily_path}:"
                                f"{row.get('source_file') or ''}:"
                                f"{row.get('source_sha256') or ''}"
                            ),
                        },
                    )
                )
        except (OSError, TypeError, ValueError, pl.exceptions.PolarsError):
            pass

    receipt_root = Path(history_root) / "receipts"
    for receipt_path in sorted(receipt_root.glob("trading_date=*.json"), reverse=True):
        try:
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            receipt_day = datetime.fromisoformat(str(receipt["trading_date"])).date()
            if receipt_day >= day:
                continue
            if (
                receipt.get("status") != "complete"
                or str(receipt.get("contract") or "").upper() != "TXFR1"
                or str(receipt.get("resolved_target_code_at_query") or "").upper()
                != contract_code
            ):
                continue
            raw_path = Path(str(receipt.get("path") or ""))
            data_path = raw_path if raw_path.is_absolute() else REPO_ROOT / raw_path
            if (
                not data_path.is_file()
                or data_path.stat().st_size != int(receipt.get("size") or -1)
                or _sha256_file(data_path) != str(receipt.get("sha256") or "")
            ):
                continue
            frame = (
                pl.scan_parquet(data_path)
                .filter(
                    pl.col("close").cast(pl.Float64).is_finite()
                    & (pl.col("close").cast(pl.Float64) > 0.0)
                )
                .select("event_ts", "close")
                .sort("event_ts")
                .tail(1)
                .collect()
            )
            if frame.height != 1:
                continue
            row = frame.row(0, named=True)
            candidates.append(
                (
                    datetime.combine(receipt_day, datetime_time(13, 45)),
                    {
                        "previous_close": float(row["close"]),
                        "previous_close_date": receipt_day.isoformat(),
                        "previous_close_source": (
                            "receipt_backed_shioaji_txfr1_last_day_trade:"
                            f"{receipt_path.resolve()}:{receipt.get('sha256')}"
                        ),
                    },
                )
            )
            break
        except (
            KeyError,
            OSError,
            TypeError,
            ValueError,
            json.JSONDecodeError,
            pl.exceptions.PolarsError,
        ):
            continue

    if not candidates:
        return
    context = max(candidates, key=lambda item: item[0])[1]
    _TX_BENCHMARK_PREVIOUS_CLOSE_CACHE[cache_key] = context
    quote.update(context)


def _rule_data_dir(live: LiveMarketConfig, spec: ModeSpec) -> Path:
    return resolve_day_trade_rule_data_dir(
        live.day_trade_rule_data_dir,
        parquet_root=spec.parquet_root,
        repo_root=REPO_ROOT,
    )


def _cached_live_eligibility(
    *,
    rule_data_dir: Path,
    parquet_root: Path,
    symbols: list[str],
    trading_date: datetime,
) -> tuple[dict[str, Any], dict[str, Any]]:
    requested = {symbol for symbol in symbols if symbol}
    key = (
        str(rule_data_dir.resolve()),
        str(parquet_root.resolve()),
        trading_date.date().isoformat(),
    )
    cached = _ELIGIBILITY_CACHE.get(key)
    if cached and requested.issubset(cached[0]):
        return ({symbol: cached[1][symbol] for symbol in requested}, dict(cached[2]))
    union = requested | (cached[0] if cached else set())
    resolved, coverage = load_live_eligibility(
        rule_data_dir=rule_data_dir,
        parquet_root=parquet_root,
        symbols=sorted(union),
        trading_date=trading_date.date(),
    )
    # Missing same-day files can legitimately appear during pre-open recovery;
    # do not freeze a fail-closed miss in the process cache.
    if all(bool(row.get("covered")) for row in coverage.values()):
        _ELIGIBILITY_CACHE[key] = (union, resolved, coverage)
    return ({symbol: resolved[symbol] for symbol in requested}, coverage)


def _current_eligibility_coverage(
    specs: list[ModeSpec],
    live_configs: dict[str, LiveMarketConfig],
    *,
    trading_date: datetime,
) -> dict[str, dict[str, Any]]:
    cache: dict[tuple[str, str], dict[str, Any]] = {}
    by_market: dict[str, dict[str, Any]] = {}
    for spec in specs:
        live = live_configs[spec.market]
        rule_data_dir = _rule_data_dir(live, spec)
        key = (str(rule_data_dir.resolve()), str(spec.parquet_root.resolve()))
        if key not in cache:
            _resolved, cache[key] = load_live_eligibility(
                rule_data_dir=rule_data_dir,
                parquet_root=spec.parquet_root,
                symbols=(),
                trading_date=trading_date.date(),
            )
        by_market[spec.market] = cache[key]
    return by_market


def _prewarm_live_eligibility(
    specs: list[ModeSpec],
    live_configs: dict[str, LiveMarketConfig],
    *,
    trading_date: datetime,
) -> dict[str, dict[str, Any]]:
    """Resolve the complete checkpoint universe before the opening event."""

    warmed: dict[str, dict[str, Any]] = {}
    grouped: dict[tuple[str, str], list[ModeSpec]] = {}
    for spec in specs:
        live = live_configs[spec.market]
        rule_data_dir = _rule_data_dir(live, spec)
        key = (str(rule_data_dir.resolve()), str(spec.parquet_root.resolve()))
        grouped.setdefault(key, []).append(spec)

    for (rule_dir_text, parquet_root_text), grouped_specs in grouped.items():
        rule_data_dir = Path(rule_dir_text)
        parquet_root = Path(parquet_root_text)
        symbols = sorted(load_symbol_metadata(parquet_root))
        started = time_module.perf_counter()
        resolved, coverage = _cached_live_eligibility(
            rule_data_dir=rule_data_dir,
            parquet_root=parquet_root,
            symbols=symbols,
            trading_date=trading_date,
        )
        missing = {
            venue: row
            for venue, row in coverage.items()
            if not bool(row.get("covered"))
        }
        if missing:
            raise RuntimeError(f"same-session eligibility not covered: {missing}")
        elapsed_ms = (time_module.perf_counter() - started) * 1000.0
        row = {
            "symbol_count": len(symbols),
            "resolved_count": len(resolved),
            "elapsed_ms": round(elapsed_ms, 3),
            "coverage": coverage,
        }
        for spec in grouped_specs:
            warmed[spec.market] = row
    return warmed


def _verified_stock_session(
    specs: list[ModeSpec],
    live_configs: dict[str, LiveMarketConfig],
    *,
    observed: datetime,
) -> tuple[bool, dict[str, str]]:
    """Fail closed before Shioaji access when any paper mode lacks a session."""

    decisions: dict[str, str] = {}
    for spec in specs:
        live = live_configs[spec.market]
        is_open, reason = verified_tw_stock_session_day(
            observed.date(),
            tuple(live.holidays or ()),
            parquet_root=_rule_data_dir(live, spec),
        )
        if not is_open:
            decisions[spec.market] = reason
    return bool(specs) and not decisions, decisions


def _active_symbols(
    engine: TwDayTradeSimulationEngine,
) -> tuple[list[str], dict[str, float]]:
    symbols: set[str] = set()
    fallback: dict[str, float] = {}
    for mode in engine.state.get("modes", {}).values():
        for symbol, order in (mode.get("pending_entry_orders") or {}).items():
            if order.get("status") == "waiting_source" and order.get("sizing_pending"):
                symbols.add(symbol)
                # Unknown sizing is not a made-up opening price. NaN is a
                # source-request fallback only and can never authorize a fill.
                fallback[symbol] = float("nan")
            if order.get("status") == "working" and order.get("remaining_shares", 0) > 0:
                symbols.add(symbol)
                fallback[symbol] = float(order["position"]["sizing_open_price"])
        for position in (mode.get("positions") or {}).values():
            if int(position.get("signed_shares") or 0) == 0:
                continue
            symbol = str(position.get("symbol") or "")
            if not symbol:
                continue
            symbols.add(symbol)
            fallback[symbol] = float(
                position.get("last_mark_price") or position.get("entry_price") or 1.0
            )
    return sorted(symbols), fallback


def _held_symbols(engine: TwDayTradeSimulationEngine) -> tuple[str, ...]:
    """Protect existing exposure before speculative entry/recovery streams."""
    return tuple(sorted({
        str(position.get("symbol"))
        for mode in engine.state.get("modes", {}).values()
        for position in (mode.get("positions") or {}).values()
        if int(position.get("signed_shares") or 0) and position.get("symbol")
    }))


def _start_native_futures_preview(*, engine, observed, allow_shioaji):
    """Isolate optional FOP I/O from the simulator's watchdog/main loop."""
    def run():
        try:
            capture_native_futures_opening(
                repo=REPO_ROOT, state_dir=engine.state_dir, session=observed.date(),
                allow_shioaji=allow_shioaji)
        except Exception as exc:
            print(f"[futures-preopen] session={observed.date()} status=failed "
                  f"error_type={type(exc).__name__}", flush=True)

    worker = threading.Thread(target=run, name="tw-futures-preopen-quote", daemon=True)
    worker.start()
    return worker


def _causal_pending_quote_work(modes: Mapping[str, Mapping[str, Any]]):
    """One cheap inventory of causal entries AND inventory reductions.

    Replay prices keep their own minute clock and never borrow native books.
    This is a notification subscription, not a fill permission or quote proof.
    A same-size new revision must re-arm fast observation even when the total
    outstanding quantity is unchanged. Source/metadata churn alone must not.
    """
    symbols, remaining, revisions = set(), 0, []
    for market, mode in sorted(modes.items()):
        if str(mode.get("entry_fill_policy") or mode.get("configured_entry_fill_policy") or "") != ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET:
            continue
        has_work = False
        for field in ("pending_entry_orders", "pending_reduction_orders"):
            for symbol, order in (mode.get(field) or {}).items():
                shares = int(order.get("remaining_shares") or 0)
                working = order.get("status") == "working" and shares > 0
                unsized = (field == "pending_entry_orders" and order.get("status") == "waiting_source"
                           and order.get("sizing_pending"))
                if not (working or unsized):
                    continue
                symbols.add(str(order.get("symbol") or symbol))
                remaining += shares if working else 0
                has_work = True
        if has_work:
            revisions.append((market, mode.get("session_date"), mode.get("signal_id")))
    return symbols, remaining, tuple(revisions)


def _causal_pending_quote_symbols(modes: Mapping[str, Mapping[str, Any]]) -> set[str]:
    return _causal_pending_quote_work(modes)[0]


def _stream_pending_priority(pending_symbols, held_symbols, wall_time):
    """After the entry cutoff, only existing exposure can preempt rotation."""
    pending = set(pending_symbols)
    if wall_time >= EXIT_LIMIT_TIME:
        pending.intersection_update(held_symbols)
    return tuple(sorted(pending))


def _missed_opening_live_registration_allowed(wall_time):
    """Never create backdated opening inventory after live exit priority starts.

    Sources may still be collected for an isolated, reconciled historical
    candidate; registration into the running ledger has a separate boundary.
    """
    return MISSED_OPENING_REPLAY_AT <= wall_time < EXIT_LIMIT_TIME


def _active_quote_due(
    active_symbols: list[str],
    *,
    observed: datetime,
    last_quote_minute: str | None,
    urgent: bool = False,
) -> bool:
    """Keep polling an open ledger through terminal flatten catch-up."""

    minute_key = observed.replace(second=0, microsecond=0).isoformat(timespec="minutes")
    wall_time = observed.timetz().replace(tzinfo=None)
    force_exit_retry = FORCE_EXIT_TIME <= wall_time < CLOSING_AUCTION_TIME
    return (
        bool(active_symbols)
        and wall_time >= datetime_time(9, 0)
        and (urgent or force_exit_retry or last_quote_minute != minute_key)
    )


def _flat_mark_markets_due(engine, *, observed: datetime, last_mark_minute: str | None) -> list[str]:
    """A flat cash account still owns every minute and a terminal NAV.

    Quote acquisition is not the clock for ledger publication. After close,
    catch up once through the same settlement engine without fetching quotes.
    """
    minute = observed.replace(second=0, microsecond=0)
    clock = minute.timetz().replace(tzinfo=None)
    session = observed.date().isoformat()
    enabled = engine.state.get("enabled_markets")
    due = []
    for market, mode in (engine.state.get("modes") or {}).items():
        if isinstance(enabled, list) and market not in enabled:
            continue
        if str(mode.get("session_date") or "") != session:
            continue
        if any(int(position.get("signed_shares") or 0) for position in (mode.get("positions") or {}).values()):
            continue
        terminal = mode.get("terminal_curve_mark") or []
        if clock >= datetime_time(13, 30):
            if not terminal or terminal[0] != session:
                due.append(market)
        elif datetime_time(9, 1) <= clock and last_mark_minute != minute.isoformat(timespec="minutes"):
            due.append(market)
    return due


def _stream_rotation_interval_seconds(reconciliation_pending: bool) -> float:
    # A 200-name subscription target takes up to eight 25-name batches.
    # At 1 Hz, replacement + 5 s dwell outlives the 10 s causal quote TTL.
    # Reconcile at 10 Hz only until the target is subscribed, then idle at 1 Hz.
    return 0.1 if reconciliation_pending else 1.0


def _opening_stream_watch_due(
    observed: datetime, *, has_execution_symbols: bool,
    monotonic_now: float, last_attempt_at: float, reconciliation_pending: bool,
) -> bool:
    """Prepare before open; never displace execution or rotate in its hot gate."""
    clock = observed.timetz().replace(tzinfo=None)
    window = (datetime_time(8, 55) <= clock < datetime_time(8, 59, 30)
              or MISSED_OPENING_COMMIT_DEADLINE <= clock < datetime_time(9, 10))
    return (window and not has_execution_symbols
            and monotonic_now - last_attempt_at >=
                _stream_rotation_interval_seconds(reconciliation_pending))


def _quote_client_prewarm_due(
    observed: datetime, *, client_warmed_session: str | None,
    contracts_warmed_session: str | None, monotonic_now: float, retry_after: float,
) -> bool:
    session = observed.date().isoformat()
    clock = observed.timetz().replace(tzinfo=None)
    prepare = datetime_time(8, 55) <= clock < datetime_time(8, 59, 30)
    cold_recovery = client_warmed_session != session and clock >= MISSED_OPENING_COMMIT_DEADLINE
    return contracts_warmed_session != session and (prepare or cold_recovery) and monotonic_now >= retry_after


def _prepare_opening_stream_watch(observed: datetime) -> dict[str, Any]:
    """Same current official source axis, not historical model/eligibility union.

    Subscription intent is receipted separately from received data. Standard
    Shioaji capacity is not represented as full-market stream entitlement.
    """
    scope = load_current_universe(observed.date().isoformat())
    symbols = sorted(r["symbol"] for r in scope["records"]
                     if r["trading_status"] == "listed_for_regular_trading")
    clock = observed.timetz().replace(tzinfo=None)
    # Finish reconciling the current target in the final ten preparation
    # seconds, then keep it untouched until the protected gate has passed.
    quotes = fetch_shioaji_stock_live_quotes(
        symbols, trading_date=observed.date(),
        allow_rotation=not (datetime_time(8, 59, 20) <= clock < MISSED_OPENING_COMMIT_DEADLINE),
    )
    pending = any(q.get("stream_reconciliation_pending") for q in quotes.values())
    return {
        "proof": "current_official_universe_subscription_intent_not_opening_prices",
        "official_universe_fingerprint": scope["fingerprint"],
        "official_trading_count": len(symbols),
        "subscribed_count": sum(bool(q.get("stream_subscribed")) for q in quotes.values()),
        "received_fresh_quote_count": sum(bool(q.get("available")) for q in quotes.values()),
        "stream_reconciliation_pending": pending,
        "full_market_stream_coverage": all(q.get("stream_subscribed") for q in quotes.values()) if symbols else False,
        "complete_market_source_policy": "parallel_shioaji_mis_finmind",
    }


def _warm_official_opening_quote_client(observed: datetime) -> dict[str, Any]:
    """Price transport is independent of downstream day-trade permission.

    A missing contract is not a failed login. Keep the proven client available
    to healthy sources while separately retrying incomplete contract coverage.
    """
    scope = load_current_universe(observed.date().isoformat())
    symbols = sorted(r["symbol"] for r in scope["records"]
                     if r["trading_status"] == "listed_for_regular_trading")
    result = warm_shioaji_stock_quote_client(symbols)
    return {**result, "authenticated_session_ready": True,
            "official_universe_fingerprint": scope["fingerprint"],
            "official_trading_count": len(symbols)}


class _SessionBrokerFirstOwner:
    """Date-bound simulation report owner; never creates a second login."""

    MARKETS = frozenset({
        "tw_day_trade_100m", "tw_day_trade_factorized_scale_separated_cash",
        "tw_day_trade_multi_basis", "tw_day_trade_multi_basis_22", "tw_day_trade_unit_mgda",
        "tw_day_trade_unit_mgda_2m_20261103", "tw_day_trade_unit_mgda_projection_l1",
        "tw_day_trade_v8_annual_log_cash",
    })

    def __init__(self, session_date, *, daily_from=None):
        if daily_from is not None and daily_from < date(2026, 12, 14):
            raise ValueError("recurring simulation is not authorized before 2026-12-14")
        self.single_date = session_date
        self.daily_from = daily_from
        self.session_date = session_date
        self.journal = self.session = None
        self.ready = False
        self.no_intraday_admission = False
        self.retry_after = 0.0

    def _select_day(self, day):
        """Select permission to *attempt* admission, not permission to send.

        Keep the single leased callback and its durable journal for late
        reports. Previous readiness/retry decisions never authorize a new day.
        """
        if day != self.single_date and (self.daily_from is None or day < self.daily_from):
            return False
        if self.session_date != day:
            if self.session_date is not None and day < self.session_date:
                return False
            self.session_date = day
            self.ready = False
            self.no_intraday_admission = False
            self.retry_after = 0.0
        return True

    def prepare(self, engine, *, specs, live_configs, observed, quote_owner_ready):
        from stockagent.live.tw_stock_simulation_execution import (
            BROKER_JOURNAL_NAME, BrokerFirstReconciliationError, ExecutionEvidenceError, ShioajiStockSimulationSession,
            StockSimulationJournal, existing_quote_simulation_stock_accounts,
        )

        clock = observed.time()
        preopen = datetime_time(8, 30) <= clock < datetime_time(8, 59)
        intraday_resume = datetime_time(9, 1) <= clock < datetime_time(13, 30)
        if (not (preopen or intraday_resume) or not self._select_day(observed.date()) or self.ready
                or (intraday_resume and self.no_intraday_admission)
                or not quote_owner_ready or time_module.monotonic() < self.retry_after):
            return
        self.retry_after = time_module.monotonic() + 15.0
        started = time_module.perf_counter()
        stage = "mode_scope"
        try:
            if {spec.market for spec in specs} != self.MARKETS:
                raise ExecutionEvidenceError("exact eight-mode scope required")
            path = engine.state_dir / BROKER_JOURNAL_NAME
            stage = "existing_session_receipt"
            if not preopen and (
                (self.journal is not None and not self.journal.has_broker_first_session(self.session_date))
                or (self.journal is None and not path.is_file())
            ):
                # A failed preopen never becomes an intraday recovery. Keep
                # its cause and original clock instead of overwriting it
                # every 15 seconds with "session not admitted".
                self.no_intraday_admission = True
                return
            if self.session is None:
                stage = "signed_simulation_stock_account"
                (account,) = existing_quote_simulation_stock_accounts()
                stage = "account_journal"
                self.journal = StockSimulationJournal(path, account_key=account)
                try:
                    if not preopen and not self.journal.has_broker_first_session(self.session_date):
                        self.no_intraday_admission = True
                        return
                    stage = "shared_report_subscription"
                    self.session = ShioajiStockSimulationSession.from_existing_quote_owner(self.journal)
                finally:
                    if self.session is None:
                        self.journal.close()
                        self.journal = None
            stage = "broker_account_reconciliation"
            public_root = _rule_data_dir(live_configs[specs[0].market], specs[0])
            # Keep the attached callback alive even during a failed resume.
            # Existing native reports still reconcile; the native gate in the
            # public SDK wrapper refuses all fresh calls until re-attested.
            try:
                report = (self.session.attest_broker_first_flat_session(public_root=public_root) if preopen else
                          self.session.resume_broker_first_session(public_root=public_root))
            finally:
                if self.journal.has_broker_first_session(self.session_date):
                    engine.configure_broker_first_execution(journal=self.journal, session=self.session,
                                                            session_date=self.session_date)
            self.ready = True
        except (OSError, RuntimeError, ValueError, sqlite3.Error) as exc:
            status, report = "failed", {"error_type": type(exc).__name__, "stage": stage}
            if isinstance(exc, BrokerFirstReconciliationError):
                report.update(exc.diagnostics)
        else:
            status = "ready"
        _write_preopen_readiness(engine.state_dir, session_date=self.session_date.isoformat(),
            component="shioaji_broker_first" if preopen else "shioaji_broker_first_resume",
            status=status, observed=datetime.now(TAIPEI),
            elapsed_ms=(time_module.perf_counter() - started) * 1000, details=report)
        print(f"[tw-day-trade-sim] shioaji_broker_first={status} simulation_only=true "
              f"phase={'preopen' if preopen else 'resume'} "
              f"stage={report.get('stage', stage)} reason={report.get('reason_code', '-')} "
              f"report_cache={report.get('report_cache_state', '-')}", flush=True)


def _broker_first_startup_owner(*, pinned_native, once, rearm):
    """Opt-in per installation. No '*' and no new executable source or account."""
    def configured(name):
        text = os.environ.get(name)
        if text is None or not text:
            return None
        day = date.fromisoformat(text)
        if day.isoformat() != text:
            raise ValueError(f"{name} requires a canonical ISO date")
        return day
    single = configured("STOCKAGENT_TW_STOCK_BROKER_FIRST_DATE")
    daily = configured("STOCKAGENT_TW_STOCK_BROKER_FIRST_DAILY_FROM")
    if single is None and daily is None:
        return None
    if not pinned_native or once or rearm:
        raise ValueError("broker-first execution requires the pinned continuously running native engine")
    if daily and single and single >= daily:
        raise ValueError("single-day authorization must precede the recurring start")
    return _SessionBrokerFirstOwner(single, daily_from=daily) if daily else _SessionBrokerFirstOwner(single)


def _loop_sleep_seconds(
    observed: datetime,
    *,
    fast_seconds: float,
    has_pending_signal: bool,
    has_open_position: bool,
    has_pending_opening_stream: bool = False,
) -> float:
    """Use 10 Hz only around latency-critical state transitions."""

    wall_time = observed.timetz().replace(tzinfo=None)
    opening_hot_path = datetime_time(8, 59, 30) <= wall_time < datetime_time(9, 10)
    stream_prearm_hot = has_pending_opening_stream and datetime_time(8, 55) <= wall_time < datetime_time(8, 59, 30)
    exit_hot_path = datetime_time(13, 19, 30) <= wall_time < CLOSING_AUCTION_TIME
    force_exit_hot_path = (
        has_open_position and FORCE_EXIT_TIME <= wall_time < CLOSING_AUCTION_TIME
    )
    if has_pending_signal or stream_prearm_hot or opening_hot_path or exit_hot_path or force_exit_hot_path:
        return max(0.01, float(fast_seconds))
    if wall_time < datetime_time(8, 10) or wall_time >= datetime_time(14, 0):
        # Inotify still wakes immediately for a newly published signal.  Idle
        # overnight polling need not re-run calendar/readiness work each second.
        return max(5.0, float(fast_seconds))
    return max(1.0, float(fast_seconds))


def _closed_session_sleep_seconds(observed: datetime, *, poll_seconds: float) -> float:
    wall_time = observed.timetz().replace(tzinfo=None)
    if datetime_time(8, 10) <= wall_time < datetime_time(9, 10):
        # A session may become verified shortly before 09:00; do not delay
        # preopen readiness or the opening signal while that gate is closed.
        return max(1.0, float(poll_seconds))
    return max(5.0, float(poll_seconds))


def _confirmed_closed_stock_session(errors: Mapping[str, str]) -> bool:
    """Only a proven holiday/weekend may use the quiet-session cadence.

    Missing or contradictory source evidence stays on the fast readiness path
    so a newly accepted opening session is noticed without extra delay.
    """

    return bool(errors) and all(
        str(reason).endswith(" is a weekend")
        or str(reason).endswith(" is a configured market holiday")
        or str(reason).startswith("official TWSE schedule as-of ")
        for reason in errors.values()
    )


def _readiness_refresh_interval_seconds(
    observed: datetime, *, session_errors: Mapping[str, str] | None = None,
    has_enabled_modes: bool = True,
) -> float:
    if not has_enabled_modes:
        return 60.0
    wall_time = observed.timetz().replace(tzinfo=None)
    if wall_time < datetime_time(8, 10) or wall_time >= datetime_time(14, 0):
        return 60.0
    # Keep the preopen and opening transition fast even on a holiday: an
    # official schedule may be corrected shortly before 09:00.
    if (
        _confirmed_closed_stock_session(session_errors or {})
        and not datetime_time(8, 30) <= wall_time < datetime_time(9, 10)
    ):
        return 60.0
    return 10.0


def _spec_reload_interval_seconds(observed: datetime) -> float:
    wall_time = observed.timetz().replace(tzinfo=None)
    return 60.0 if wall_time < datetime_time(8, 10) or wall_time >= datetime_time(14, 0) else 30.0


def _spec_reload_due(monotonic_now: float, last_reload: float, interval: float) -> bool:
    """An empty enabled-mode list is still a loaded configuration."""

    return last_reload <= 0.0 or monotonic_now - last_reload >= interval


class _SignalPointerWatcher:
    """Wake immediately when an atomic latest_signal.json pointer is published.

    Linux inotify removes the 0-100 ms polling quantization from the opening
    path. The ordinary timeout remains a portable fail-safe and continues to
    drive quote/exit/readiness work when no signal file changes.
    """

    _WATCH_MASK = 0x00000008 | 0x00000080 | 0x00000100 | 0x00004000

    def __init__(self) -> None:
        self._fd: int | None = None
        self._watched_paths: set[str] = set()
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            init = libc.inotify_init1
            init.argtypes = [ctypes.c_int]
            init.restype = ctypes.c_int
            fd = int(init(os.O_NONBLOCK | os.O_CLOEXEC))
            if fd < 0:
                raise OSError(ctypes.get_errno(), "inotify_init1 failed")
            add_watch = libc.inotify_add_watch
            add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
            add_watch.restype = ctypes.c_int
            self._libc = libc
            self._add_watch = add_watch
            self._fd = fd
        except (AttributeError, OSError):
            self._libc = None
            self._add_watch = None

    @property
    def enabled(self) -> bool:
        return self._fd is not None and bool(self._watched_paths)

    def configure(self, directories: list[Path]) -> None:
        if self._fd is None or self._add_watch is None:
            return
        for directory in directories:
            try:
                resolved = str(Path(directory).resolve())
                if resolved in self._watched_paths or not Path(resolved).is_dir():
                    continue
                descriptor = int(
                    self._add_watch(
                        self._fd,
                        os.fsencode(resolved),
                        self._WATCH_MASK,
                    )
                )
                if descriptor < 0:
                    continue
                self._watched_paths.add(resolved)
            except OSError:
                continue

    def wait(self, timeout_seconds: float, *, additional_fd: int | None = None) -> bool:
        timeout = max(0.0, float(timeout_seconds))
        descriptors = ([self._fd] if self.enabled and self._fd is not None else [])
        if additional_fd is not None:
            descriptors.append(additional_fd)
        if not descriptors:
            time_module.sleep(timeout)
            return False
        try:
            ready, _writable, _errors = select.select(descriptors, [], [], timeout)
            if not ready:
                return False
            while self._fd in ready:
                try:
                    if not os.read(self._fd, 64 * 1024):
                        break
                except BlockingIOError:
                    break
            return True
        except (OSError, ValueError):
            time_module.sleep(timeout)
            return False

    def close(self) -> None:
        if self._fd is None:
            return
        try:
            os.close(self._fd)
        finally:
            self._fd = None
            self._watched_paths.clear()

    def __del__(self) -> None:
        self.close()


def _mode_needs_opening_signal(
    engine: TwDayTradeSimulationEngine,
    spec: ModeSpec,
    *,
    session_date: str,
) -> bool:
    mode = engine.state.get("modes", {}).get(spec.market, {})
    if str(mode.get("engine_status") or "") == "critical_ledger_state_divergence":
        return False
    return not (
        str(mode.get("session_date") or "") == session_date
        and bool(mode.get("entry_completed_at"))
    )


def _collect_opening_signal_batch(
    specs: list[ModeSpec],
    engine: TwDayTradeSimulationEngine,
    observed: datetime,
    *,
    signal_watcher: _SignalPointerWatcher,
    max_wait_seconds: float,
    cutoff_seconds: float,
    poll_seconds: float = 0.02,
    now_fn: Any | None = None,
    monotonic_fn: Any | None = None,
) -> tuple[
    dict[
        str,
        tuple[dict[str, Any], list[dict[str, Any]], datetime],
    ],
    dict[str, Any],
]:
    """Collect already-visible signals before requesting causal quotes.

    The default has no voluntary cross-model wait: a slow/failed model cannot
    hold a ready model. Explicit batch-wait opt-ins remain bounded. Waiting
    begins only after the first atomic signal pointer exists. It ends
    immediately when every uncommitted mode is visible and is capped before
    the 09:00:15 commit SLO.  If one model fails, already-ready modes continue
    after the bound rather than being held indefinitely.
    """

    clock_now = now_fn or (lambda: datetime.now(TAIPEI))
    monotonic = monotonic_fn or time_module.monotonic
    session_date = observed.date().isoformat()
    expected = [
        spec
        for spec in specs
        if _mode_needs_opening_signal(
            engine,
            spec,
            session_date=session_date,
        )
    ]
    found: dict[
        str,
        tuple[dict[str, Any], list[dict[str, Any]], datetime],
    ] = {}

    def scan(current: datetime) -> None:
        for spec in expected:
            if spec.market in found:
                continue
            latest = _latest_signal(spec, current)
            if latest is None:
                continue
            summary, rows = latest
            mode = engine.state.get("modes", {}).get(spec.market, {})
            signal_id = str(summary.get("signal_id") or "")
            if not signal_id or signal_id in set(
                mode.get("processed_signal_ids") or ()
            ):
                continue
            # Receipt detection is after the read, not the loop's earlier clock.
            found[spec.market] = (summary, rows, clock_now())

    scan(observed)
    started = monotonic()
    opening_gate = observed.replace(hour=9, minute=0, second=0, microsecond=0)
    cutoff_at = opening_gate + timedelta(seconds=max(0.0, float(cutoff_seconds)))
    wait_budget = min(
        max(0.0, float(max_wait_seconds)),
        max(0.0, (cutoff_at - observed).total_seconds()),
    )
    should_wait = (
        len(expected) > 1
        and 0 < len(found) < len(expected)
        and wait_budget > 0.0
        and LIVE_ENTRY_GATE
        <= observed.timetz().replace(tzinfo=None)
        < datetime_time(9, 0, 15)
    )
    deadline = started + wait_budget
    current = observed
    while should_wait and len(found) < len(expected):
        remaining = deadline - monotonic()
        if remaining <= 0.0:
            break
        signal_watcher.wait(min(max(0.005, float(poll_seconds)), remaining))
        current = clock_now()
        scan(current)

    completed = clock_now()
    wait_by_market_ms = {
        market: round(
            max(0.0, (completed - detected_at).total_seconds() * 1000.0),
            3,
        )
        for market, (_summary, _rows, detected_at) in found.items()
    }
    metadata = {
        "expected_markets": [spec.market for spec in expected],
        "observed_markets": list(found),
        "expected_mode_count": len(expected),
        "observed_mode_count": len(found),
        "complete": bool(expected) and len(found) == len(expected),
        "timed_out": bool(should_wait and len(found) < len(expected)),
        "wait_ms": round(max(0.0, (monotonic() - started) * 1000.0), 3),
        "wait_by_market_ms": wait_by_market_ms,
        "cutoff_seconds_after_open": max(0.0, float(cutoff_seconds)),
    }
    return found, metadata


def _await_controlled_flat_restart_admission(engine) -> bool:
    """Keep the loaded account stable until its qualified owner verifies it.

    Only the canonical qualified reload lease activates this startup handshake.
    Nonflat recovery requires its distinct, explicit preserving-recovery owner;
    the ordinary flat reloader cannot pause a nonflat account. A different
    maintenance task cannot pause trading. Kernel lease release resumes
    the normal loop; no ticket or stale JSON can leave execution disabled.
    """
    from stockagent.live.day_trade_maintenance import control_lease

    modes = engine.state.get("modes")
    if (not isinstance(modes, dict) or not modes or any(
            not isinstance(mode, dict) or not isinstance(mode.get("positions"), dict)
            or any(not isinstance(p, dict) or type(p.get("signed_shares")) is not int
                   for p in mode["positions"].values())
            for mode in modes.values())):
        return False
    nonflat = any(p["signed_shares"] for mode in modes.values() for p in mode["positions"].values())
    owners = {"qualified-paper-service-preserving-recovery"}
    if not nonflat:
        owners.add("qualified-paper-service-reload")
    waiting = False
    while True:
        with control_lease() as lease:
            held = (lease.get("active") is True and
                    (lease.get("holder") or {}).get("owner") in owners)
        if not held:
            return waiting
        observed = datetime.now(TAIPEI)
        if not waiting:
            engine._persist(observed)
            waiting = True
        else:
            engine.publish_liveness(observed)
        notify_systemd("READY=1\nWATCHDOG=1\nSTATUS=Recovery loaded; execution held for qualified inventory/ACK verification")
        time_module.sleep(.25)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--markets-dir", type=Path, default=Path("services/discord_bot/markets")
    )
    parser.add_argument(
        "--state-dir",
        type=Path,
        default=Path("artifacts/live/tw_day_trade_simulation"),
    )
    parser.add_argument("--poll-seconds", type=float, default=0.1)
    parser.add_argument("--once", action="store_true")
    parser.add_argument(
        "--rearm-flat-session",
        action="store_true",
        help="Rearm today's consumed signal only when that mode has no positions or fills.",
    )
    parser.add_argument(
        "--rearm-market",
        action="append",
        default=[],
        help="Market to rearm; repeat as needed. Defaults to every enabled paper mode.",
    )
    parser.add_argument(
        "--rearm-reason",
        default="manual_recovery_after_same_session_rule_refresh",
        help="Audit reason persisted with the rearm event.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    # systemd's watchdog sends SIGABRT. Retain the actual Python thread stacks
    # on that fatal signal, without another heartbeat thread or hot-loop I/O.
    if not faulthandler.is_enabled():
        faulthandler.enable(all_threads=True)
    if float(args.poll_seconds) <= 0.0:
        raise ValueError("poll-seconds must be positive")
    # A pinned native owner must prove its actual role/mounts BEFORE opening
    # the authoritative ledger. Legacy CLI/fixtures remain explicitly unpinned.
    pinned_native = bool(os.environ.get("STOCKAGENT_SERVICE_CODE_RELEASE"))
    capacity_open_entry_proxy = (pinned_native and not args.once and not args.rearm_flat_session
        and os.environ.get("STOCKAGENT_TW_CAPACITY_OPEN_ENTRY_PROXY") == "1")
    broker_owner = _broker_first_startup_owner(pinned_native=pinned_native, once=args.once, rearm=args.rearm_flat_session)
    if pinned_native:
        from stockagent.live.service_code_release import verify_startup_namespace
        verify_startup_namespace(REPO_ROOT, role="engine")
    markets_dir = _repo_path(args.markets_dir)
    state_dir = _repo_path(args.state_dir)
    engine_lock = _acquire_engine_lock(state_dir)
    # This is representation-only recovery under the SAME engine lease, not
    # another executor. It cannot write a missing fill or acknowledge state.
    # Unknown/partial writes still fail before the ordinary restore audits.
    from stockagent.live.paper_journal import recover_pending_journal_heads
    recovered_heads = recover_pending_journal_heads(state_dir)
    if recovered_heads:
        from downloader.artifact_io import atomic_write_json
        atomic_write_json(state_dir / "journal_recovery.json", {
            "contract": "native_engine_expected_append_head_recovery_v1",
            "recorded_at": datetime.now(TAIPEI).isoformat(timespec="microseconds"),
            "recovered": recovered_heads, "financial_commit_acknowledged": False,
            "state_ledger_audit_pending": True,
        }, durable=True)
        print(f"[tw-day-trade-sim] immutable_journal_heads_recovered={len(recovered_heads)} financial_audit=pending", flush=True)
    # Financial repair is restricted to the native owner holding engine_lock;
    # audit/readback constructors keep the default (no missing-row writes).
    engine = TwDayTradeSimulationEngine(state_dir, publication_clock=lambda: datetime.now(TAIPEI),
                                        allow_research_commit_repair=True,
                                        allow_capacity_open_entry_proxy=capacity_open_entry_proxy,
                                        publish_recent_events_projection=(pinned_native and not args.once
                                                                          and not args.rearm_flat_session),
                                        on_durable_progress=lambda phase: notify_systemd(
                                            f"WATCHDOG=1\nSTATUS=Paper financial commit durable phase: {phase}"))
    engine.recover_mode_financial_commit()
    _await_controlled_flat_restart_admission(engine)
    # Resume completed callback evidence from disk before this process owns a
    # live provider session. An unknown/missing broker order cannot be resent
    # just because the paper engine restarted. Legacy modes have no such book.
    if not args.rearm_flat_session:
        try:
            recovered_broker_outcomes = engine.recover_retained_broker_first_receipts(now=datetime.now(TAIPEI))
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
            # Missing evidence cannot prove a flat account or permit replacing
            # the original. An interrupted canonical commit still fails closed.
            if any(mode.get("ledger_state_divergence") for mode in (engine.state.get("modes") or {}).values()):
                raise
            print(f"[tw-day-trade-sim] broker_first_restart_reconciliation=blocked error_type={type(exc).__name__}", flush=True)
        else:
            if recovered_broker_outcomes:
                print(f"[tw-day-trade-sim] broker_first_outcomes_recovered={recovered_broker_outcomes} new_orders=0", flush=True)
    if args.rearm_flat_session:
        specs, _live_configs, errors = _mode_specs(
            markets_dir, promoted_research_state_dir=state_dir if pinned_native else None)
        if errors:
            raise RuntimeError(f"cannot resolve paper modes for rearm: {errors}")
        enabled = {spec.market for spec in specs}
        selected = list(dict.fromkeys(args.rearm_market or sorted(enabled)))
        unknown = sorted(set(selected) - enabled)
        if unknown:
            raise ValueError(f"unknown or disabled rearm markets: {unknown}")
        observed = datetime.now(TAIPEI)
        results = {
            market: engine.rearm_flat_session(
                market,
                now=observed,
                reason=args.rearm_reason,
            )
            for market in selected
        }
        print(
            json.dumps(
                {
                    "simulation_only": True,
                    "production_order_possible": False,
                    "observed_at": observed.isoformat(timespec="seconds"),
                    "results": results,
                },
                ensure_ascii=False,
                sort_keys=True,
            ),
            flush=True,
        )
        return 0
    specs: list[ModeSpec] = []
    live_configs: dict[str, LiveMarketConfig] = {}
    quote_broker = SharedDayTradeQuoteBroker(
        engine.state_dir, autonomous=True, opening_deadline=MISSED_OPENING_COMMIT_DEADLINE,
    )
    last_reload = 0.0
    last_readiness = 0.0
    last_liveness = 0.0
    last_quote_minute: str | None = None
    last_causal_pending_quote_at = 0.0
    last_stream_rotation_at = 0.0
    stream_reconciliation_pending = False
    last_stream_coverage_minute: str | None = None
    last_pending_intent_shares: int | None = None
    last_pending_revision_key: tuple = ()
    entry_fast_until = 0.0
    last_benchmark_minute: str | None = None
    last_ledger_mark_minute: str | None = None
    last_cash_mark_probe_minute: datetime | None = None
    pending_retry_after: dict[str, float] = {}
    signal_first_detected_at: dict[tuple[str, str], datetime] = {}
    quote_client_warmed_session: str | None = None
    quote_contracts_warmed_session: str | None = None
    quote_client_prewarm_retry_after = 0.0
    last_opening_stream_attempt_at = 0.0
    opening_stream_reconciliation_pending = False
    opening_stream_readiness_identity = None
    eligibility_prewarmed_session: str | None = None
    signal_watcher = _SignalPointerWatcher()
    stock_quote_wakeup = StockQuoteWakeup()
    set_shioaji_stock_quote_wakeup(stock_quote_wakeup)
    missed_opening_prices = _MissedOpeningPriceRecovery(engine.state_dir)
    research_terminal_sources = _ResearchTerminalSourceRecovery()
    last_session_gate_log: tuple[str, tuple[tuple[str, str], ...]] | None = None
    non_session_invalidation_attempts: set[tuple[str, str]] = set()
    ready_notified = False
    previous_loop_work_ms = 0.0
    futures_preview_enabled = not args.once and os.getenv(
        "STOCKAGENT_TW_FUTURES_PREVIEW", "1").lower() not in {"0", "false", "off", "no"}
    independent_futures_feed = bool(futures_preview_enabled and fugle_requested_slots())
    futures_preview_next_attempt = 0.0
    futures_preview_worker = None
    futures_denial = None
    print(
        f"[tw-day-trade-sim] state_dir={engine.state_dir} simulation_only=true",
        flush=True,
    )
    while True:
        loop_started = time_module.perf_counter()
        reload_elapsed_ms = 0.0
        session_gate_elapsed_ms = 0.0
        readiness_elapsed_ms = 0.0
        notify_systemd("WATCHDOG=1")
        monotonic_now = time_module.monotonic()
        observed = datetime.now(TAIPEI)
        if _spec_reload_due(
            monotonic_now, last_reload, _spec_reload_interval_seconds(observed)
        ):
            reload_started = time_module.perf_counter()
            specs, live_configs, errors = _mode_specs(
                markets_dir, promoted_research_state_dir=state_dir if pinned_native else None)
            signal_watcher.configure(
                [spec.live_output_dir for spec in specs]
                + [day_trade_quote_broker_request_dir(state_dir)]
            )
            session_open, session_errors = _verified_stock_session(
                specs,
                live_configs,
                observed=observed,
            )
            quote_broker.authorize(observed.date().isoformat() if session_open else None)
            current_coverage = (
                _current_eligibility_coverage(
                    specs,
                    live_configs,
                    trading_date=observed,
                )
                if session_open
                else {}
            )
            session_date_text = observed.date().isoformat()
            eligibility_prewarm_due = observed.timetz().replace(
                tzinfo=None
            ) >= datetime_time(8, 30)
            if (
                session_open
                and eligibility_prewarm_due
                and eligibility_prewarmed_session != session_date_text
            ):
                try:
                    eligibility_warm = _prewarm_live_eligibility(
                        specs,
                        live_configs,
                        trading_date=observed,
                    )
                    if eligibility_warm:
                        slowest = max(
                            eligibility_warm.values(),
                            key=lambda row: float(row.get("elapsed_ms") or 0.0),
                        )
                        print(
                            "[tw-day-trade-sim] eligibility_prewarm=ready "
                            f"symbols={slowest.get('symbol_count')} "
                            f"elapsed_ms={slowest.get('elapsed_ms')}",
                            flush=True,
                        )
                        _write_preopen_readiness(
                            engine.state_dir,
                            session_date=session_date_text,
                            component="eligibility",
                            status="ready",
                            observed=datetime.now(TAIPEI),
                            elapsed_ms=float(slowest.get("elapsed_ms") or 0.0),
                            details={
                                "proof": "exact_session_twse_tpex_coverage",
                                "symbol_count": int(slowest.get("symbol_count") or 0),
                                "markets": {
                                    market: dict(row)
                                    for market, row in eligibility_warm.items()
                                },
                            },
                        )
                    eligibility_prewarmed_session = session_date_text
                except Exception as exc:
                    _write_preopen_readiness(
                        engine.state_dir,
                        session_date=session_date_text,
                        component="eligibility",
                        status="failed",
                        observed=datetime.now(TAIPEI),
                        error=f"{type(exc).__name__}: {exc}",
                    )
                    errors = {
                        **errors,
                        **{
                            spec.market: (
                                "eligibility_prewarm_failed: "
                                f"{type(exc).__name__}: {exc}"
                            )
                            for spec in specs
                        },
                    }
            engine.update_readiness(
                specs,
                now=observed,
                configured_markets=list(live_configs),
                errors={
                    **errors,
                    **{
                        market: f"market_session_blocked: {reason}"
                        for market, reason in session_errors.items()
                    },
                },
                current_eligibility_coverage=current_coverage,
            )
            reload_elapsed_ms = (time_module.perf_counter() - reload_started) * 1000.0
            last_reload = monotonic_now
            last_readiness = monotonic_now
            last_liveness = monotonic_now
            notify_systemd(_executor_reload_notification(
                engine, specs, observed, already_ready=ready_notified,
                session_errors=session_errors,
            ))
            ready_notified = True
        session_gate_started = time_module.perf_counter()
        session_open, session_errors = _verified_stock_session(
            specs,
            live_configs,
            observed=observed,
        )
        quote_broker.authorize(observed.date().isoformat() if session_open else None)
        session_gate_elapsed_ms = (
            time_module.perf_counter() - session_gate_started
        ) * 1000.0
        if not session_open:
            for market, reason in session_errors.items():
                invalidation_key = (observed.date().isoformat(), market)
                if invalidation_key in non_session_invalidation_attempts:
                    continue
                try:
                    result = engine.invalidate_non_session_flat_signal(
                        market,
                        now=observed,
                        reason=reason,
                    )
                    if result == "invalidated":
                        print(
                            "[tw-day-trade-sim] non_session_signal=invalidated "
                            f"market={market} date={observed.date().isoformat()} "
                            f"reason={reason}",
                            flush=True,
                        )
                except Exception as exc:
                    print(
                        "[tw-day-trade-sim] non_session_signal=blocked "
                        f"market={market} error={type(exc).__name__}: {exc}",
                        flush=True,
                    )
                non_session_invalidation_attempts.add(invalidation_key)
            readiness_interval = _readiness_refresh_interval_seconds(
                observed, session_errors=session_errors,
                has_enabled_modes=bool(specs),
            )
            if monotonic_now - last_readiness >= readiness_interval:
                engine.update_readiness(
                    specs,
                    now=observed,
                    configured_markets=list(live_configs),
                    errors={
                        **errors,
                        **{
                            market: f"market_session_blocked: {reason}"
                            for market, reason in session_errors.items()
                        },
                    },
                )
                last_readiness = monotonic_now
                last_liveness = monotonic_now
            elif readiness_interval > 10.0 and monotonic_now - last_liveness >= 10.0:
                engine.publish_liveness(observed)
                last_liveness = monotonic_now
            gate_key = (
                observed.date().isoformat(),
                tuple(sorted(session_errors.items())),
            )
            if gate_key != last_session_gate_log:
                notify_systemd(
                    f"STATUS={_executor_runtime_status(engine, specs, observed, session_errors=session_errors)}"
                )
                print(
                    "[tw-day-trade-sim] market_session=blocked "
                    f"date={observed.date().isoformat()} reasons={session_errors}",
                    flush=True,
                )
                last_session_gate_log = gate_key
            if args.once:
                return 0
            time_module.sleep(
                _closed_session_sleep_seconds(
                    observed, poll_seconds=float(args.poll_seconds)
                )
            )
            continue
        last_session_gate_log = None
        if (futures_preview_enabled and monotonic_now >= futures_preview_next_attempt
                and FUTURES_PREVIEW_START <= observed.time() < FUTURES_PREVIEW_LAST_START
                and (futures_preview_worker is None or not futures_preview_worker.is_alive())):
            modes = engine.state.get("modes", {})
            futures_cash_blockers = cash_lane_blockers_for_futures_preview(modes, observed.date())
            allow_shioaji = not futures_cash_blockers
            if allow_shioaji or independent_futures_feed:
                # A healthy capture stays alive through 08:45:08. Only a
                # bounded, early failure can re-arm the preopen worker.
                futures_preview_next_attempt = monotonic_now + 15.0
                futures_preview_worker = _start_native_futures_preview(
                    engine=engine, observed=observed, allow_shioaji=allow_shioaji)
            elif futures_denial != (observed.date(), futures_cash_blockers):
                futures_denial = observed.date(), futures_cash_blockers
                print(f"[futures-preopen] session={observed.date()} status=stock_lane_deferred "
                      f"reasons={futures_cash_blockers}", flush=True)
        readiness_interval = _readiness_refresh_interval_seconds(observed)
        if monotonic_now - last_readiness >= readiness_interval:
            readiness_started = time_module.perf_counter()
            engine.update_readiness(specs, now=observed, configured_markets=list(live_configs),
                                    errors=errors)
            notify_systemd(
                f"STATUS={_executor_runtime_status(engine, specs, observed)}"
            )
            readiness_elapsed_ms = (
                time_module.perf_counter() - readiness_started
            ) * 1000.0
            last_readiness = monotonic_now
            last_liveness = monotonic_now

        broker_wall_time = observed.timetz().replace(tzinfo=None)
        broker_protected_open = (
            datetime_time(8, 59, 30)
            <= broker_wall_time
            < MISSED_OPENING_COMMIT_DEADLINE
        )
        # During the protected opening window, serve only the model's opening
        # observation. This reuses the already-authenticated 08:55 session and
        # cannot be displaced by an interactive/full-history request. Outside
        # the window the broker retains its ordinary bounded FIFO behavior.
        broker_started = time_module.perf_counter()
        broker_prelude_ms = (broker_started - loop_started) * 1000.0
        broker_results = quote_broker.poll(
            allowed_purposes=(
                {"opening_signal"} if broker_protected_open else None
            ),
        )
        for broker_result in broker_results:
            notify_systemd("WATCHDOG=1")
            print(
                "[tw-day-trade-sim] shared_quote_request "
                f"id={broker_result.get('request_id')} "
                f"purpose={broker_result.get('purpose')} "
                f"available={broker_result.get('available_count', 0)}/"
                f"{broker_result.get('requested_count', 0)} "
                f"previous_loop_work_ms={previous_loop_work_ms:.3f} "
                f"loop_prelude_ms={broker_prelude_ms:.3f} "
                f"reload_ms={reload_elapsed_ms:.3f} "
                f"session_gate_ms={session_gate_elapsed_ms:.3f} "
                f"readiness_ms={readiness_elapsed_ms:.3f} "
                f"error={broker_result.get('error')}",
                flush=True,
            )

        prewarm_session = observed.date().isoformat()
        if _quote_client_prewarm_due(
            observed, client_warmed_session=quote_client_warmed_session,
            contracts_warmed_session=quote_contracts_warmed_session,
            monotonic_now=monotonic_now, retry_after=quote_client_prewarm_retry_after,
        ):
            prewarm_started = time_module.perf_counter()
            try:
                quote_warm = _warm_official_opening_quote_client(observed)
                prewarm_elapsed_ms = (
                    time_module.perf_counter() - prewarm_started
                ) * 1000.0
                quote_client_warmed_session = prewarm_session
                contracts_ready = bool(quote_warm.get("ready"))
                if contracts_ready:
                    quote_contracts_warmed_session = prewarm_session
                else:
                    quote_client_prewarm_retry_after = time_module.monotonic() + 5.0
                _write_preopen_readiness(
                    engine.state_dir,
                    session_date=prewarm_session,
                    component="shioaji_quote",
                    status="ready" if contracts_ready else "warming",
                    observed=datetime.now(TAIPEI),
                    elapsed_ms=prewarm_elapsed_ms,
                    details={
                        "proof": "simulation_client_usage_probe",
                        "candidate_contract_probe": True,
                        "fresh_login_required_on_new_client": True,
                        **quote_warm,
                    },
                )
                print(
                    f"[tw-day-trade-sim] shioaji_prewarm={'ready' if contracts_ready else 'warming'} "
                    f"contracts={quote_warm.get('resolved_count')}/"
                    f"{quote_warm.get('requested_count')} "
                    f"elapsed_ms={prewarm_elapsed_ms:.3f}",
                    flush=True,
                )
            except Exception as exc:
                quote_client_prewarm_retry_after = time_module.monotonic() + 5.0
                _write_preopen_readiness(
                    engine.state_dir,
                    session_date=prewarm_session,
                    component="shioaji_quote",
                    status="failed",
                    observed=datetime.now(TAIPEI),
                    elapsed_ms=(time_module.perf_counter() - prewarm_started) * 1000.0,
                    details={
                        "proof": "simulation_client_usage_probe",
                        "candidate_contract_probe": True,
                        "retry_after_seconds": 5.0,
                    },
                    error=f"{type(exc).__name__}: {exc}",
                )
                print(
                    f"[tw-day-trade-sim] shioaji_prewarm=failed "
                    f"error={type(exc).__name__}: {exc}",
                    flush=True,
                )

        if (quote_client_warmed_session == prewarm_session
                and _opening_stream_watch_due(
                    observed, has_execution_symbols=False,
                    monotonic_now=monotonic_now, last_attempt_at=last_opening_stream_attempt_at,
                    reconciliation_pending=opening_stream_reconciliation_pending,
                ) and not _active_symbols(engine)[0]):
            last_opening_stream_attempt_at = monotonic_now
            stream_started = time_module.perf_counter()
            try:
                details = _prepare_opening_stream_watch(observed)
                opening_stream_reconciliation_pending = details["stream_reconciliation_pending"]
                identity = (prewarm_session, details["official_universe_fingerprint"],
                            details["subscribed_count"], opening_stream_reconciliation_pending)
                if identity != opening_stream_readiness_identity:
                    _write_preopen_readiness(
                        engine.state_dir, session_date=prewarm_session,
                        component="shioaji_opening_stream",
                        status="warming" if opening_stream_reconciliation_pending else "armed",
                        observed=datetime.now(TAIPEI),
                        elapsed_ms=(time_module.perf_counter() - stream_started) * 1000.0,
                        details=details,
                    )
                    opening_stream_readiness_identity = identity
            except Exception as exc:
                # Registry/quote failures are local to pre-arm, not a reason to
                # restart login, remove accepted prices or delay other sources.
                last_opening_stream_attempt_at = time_module.monotonic() + 4.0
                opening_stream_readiness_identity = None
                _write_preopen_readiness(
                    engine.state_dir, session_date=prewarm_session,
                    component="shioaji_opening_stream", status="failed",
                    observed=datetime.now(TAIPEI),
                    elapsed_ms=(time_module.perf_counter() - stream_started) * 1000.0,
                    details={"retry_after_seconds": 5.0}, error=type(exc).__name__,
                )

        opening_wall_time = observed.timetz().replace(tzinfo=None)
        opening_batch_active = (
            LIVE_ENTRY_GATE <= opening_wall_time < datetime_time(9, 0, 15)
        )
        opening_signals: dict[
            str,
            tuple[dict[str, Any], list[dict[str, Any]], datetime],
        ] = {}
        opening_batch: dict[str, Any] = {
            "expected_mode_count": 0,
            "observed_mode_count": 0,
            "complete": False,
            "timed_out": False,
            "wait_ms": 0.0,
            "wait_by_market_ms": {},
        }
        if opening_batch_active:
            opening_signals, opening_batch = _collect_opening_signal_batch(
                specs,
                engine,
                observed,
                signal_watcher=signal_watcher,
                max_wait_seconds=_opening_batch_max_wait_seconds(),
                cutoff_seconds=_opening_batch_cutoff_seconds(),
                poll_seconds=min(0.02, float(args.poll_seconds)),
            )
            if opening_signals:
                observed = datetime.now(TAIPEI)
                monotonic_now = time_module.monotonic()
                print(
                    "[tw-day-trade-sim] opening_signal_batch "
                    f"observed={opening_batch.get('observed_mode_count')}/"
                    f"{opening_batch.get('expected_mode_count')} "
                    f"wait_ms={opening_batch.get('wait_ms')} "
                    f"complete={opening_batch.get('complete')}",
                    flush=True,
                )

        pending: list[
            tuple[
                ModeSpec,
                LiveMarketConfig,
                dict[str, Any],
                list[dict[str, Any]],
                dict[str, Any],
                dict[str, Any],
                float,
                datetime,
                float,
                int,
                int,
                bool,
                bool,
            ]
        ] = []
        pending_symbols: set[str] = set()
        recovery_symbols: set[str] = set()
        recovery_groups: list[set[str]] = []
        pending_fallback: dict[str, float] = {}
        minute_key = observed.replace(second=0, microsecond=0).isoformat(
            timespec="minutes"
        )
        for spec in specs:
            if not _signal_intake_window_open(observed):
                # After the 13:20 entry cutoff, the shared display pointer may
                # contain a close cache, not a current execution instruction.
                # Exit processing below must still run independently.
                continue
            mode = engine.state.get("modes", {}).get(spec.market, {})
            if str(mode.get("engine_status") or "") == (
                "critical_ledger_state_divergence"
            ):
                continue
            session_already_entered = str(
                mode.get("session_date") or ""
            ) == observed.date().isoformat() and bool(mode.get("entry_completed_at"))
            if session_already_entered and spec.signal_update_policy != SIGNAL_UPDATE_PROGRESSIVE:
                continue
            if opening_batch_active and not session_already_entered:
                batched = opening_signals.get(spec.market)
                if batched is None:
                    continue
                summary, rows, detected_at = batched
            else:
                latest = _latest_signal(spec, observed)
                if latest is None:
                    continue
                summary, rows = latest
                detected_at = datetime.now(TAIPEI)
            if monotonic_now < pending_retry_after.get(spec.market, 0.0):
                continue
            missed_opening_recovery = False
            if not session_already_entered:
                proof = _initial_opening_signal_proof(spec, summary, detected_at)
                if proof is None:
                    # Do not guess from the model decision clock or an
                    # artifact written before the execution pointer.
                    pending_retry_after[spec.market] = time_module.monotonic() + 0.5
                    print(
                        f"[tw-day-trade-sim] market={spec.market} "
                        "opening_signal_identity=waiting_initial_publication_proof",
                        flush=True,
                    )
                    continue
                initial_summary, initial_path, publication_proof_at, proof_kind = proof
                missed_opening_recovery = _missed_opening_recovery_required(publication_proof_at)
                if missed_opening_recovery and initial_path is not None:
                    initial_rows = _read_initial_opening_rows(spec, initial_summary, initial_path)
                    if initial_rows is None:
                        pending_retry_after[spec.market] = time_module.monotonic() + 0.5
                        print(
                            f"[tw-day-trade-sim] market={spec.market} "
                            "opening_signal_identity=waiting_initial_weights",
                            flush=True,
                        )
                        continue
                    # Replaying a later progressive revision at 09:01 would
                    # backdate inputs that were not in the original decision.
                    summary, rows = initial_summary, initial_rows
                summary = {
                    **summary,
                    "opening_entry_clock_contract": OPENING_ENTRY_CLOCK_CONTRACT,
                    "initial_opening_signal_id": initial_summary.get("signal_id"),
                    "initial_opening_publication_proof": {
                        "kind": proof_kind,
                        "at": publication_proof_at.isoformat(timespec="microseconds"),
                    },
                }
            signal_id = str(summary.get("signal_id") or "")
            signal_first_detected_at.setdefault((spec.market, signal_id), detected_at)
            if signal_id in set(mode.get("processed_signal_ids") or ()):
                continue
            live = live_configs[spec.market]
            eligibility_started = time_module.perf_counter()
            row_symbols = [str(row.get("symbol") or "") for row in rows]
            try:
                eligibility, coverage = _cached_live_eligibility(
                    rule_data_dir=_rule_data_dir(live, spec),
                    parquet_root=spec.parquet_root,
                    symbols=row_symbols,
                    trading_date=observed,
                )
            except Exception as exc:
                print(
                    f"[tw-day-trade-sim] market={spec.market} "
                    f"eligibility_error={type(exc).__name__}: {exc}",
                    flush=True,
                )
                pending_retry_after[spec.market] = time_module.monotonic() + 0.5
                continue
            # A genuine intraday revision executes now at later causal books;
            # it must never be backdated into the late-opening 09:01 replay.
            candidate_symbols, candidate_fallback = (
                _missed_opening_quote_symbols(
                    spec=spec, rows=rows, eligibility=eligibility, mode=mode, observed=observed
                ) if missed_opening_recovery else _entry_and_carry_quote_symbols(
                spec=spec,
                rows=rows,
                eligibility=eligibility,
                mode=mode,
                )
            )
            eligibility_ms = (time_module.perf_counter() - eligibility_started) * 1000.0
            pending.append(
                (
                    spec,
                    live,
                    summary,
                    rows,
                    eligibility,
                    coverage,
                    eligibility_ms,
                    detected_at,
                    float(
                        (opening_batch.get("wait_by_market_ms") or {}).get(
                            spec.market,
                            0.0,
                        )
                    ),
                    int(opening_batch.get("observed_mode_count") or 1),
                    int(opening_batch.get("expected_mode_count") or 1),
                    bool(opening_batch.get("complete", True)),
                    missed_opening_recovery,
                )
            )
            if missed_opening_recovery:
                recovery_symbols.update(candidate_symbols)
                recovery_groups.append(candidate_symbols)
            else:
                pending_symbols.update(candidate_symbols)
            pending_fallback.update(candidate_fallback)

        active_symbols, active_fallback = _active_symbols(engine)
        held_symbols = _held_symbols(engine)
        use_execution_stream = any(
            spec.strict_intraday
            or spec.entry_fill_policy == ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET
            for spec in specs
        )
        wall_time = observed.timetz().replace(tzinfo=None)
        strict_urgent_execution = any(
            (
                mode.get("configured_intraday_contract") == STRICT_INTRADAY_CONTRACT and (
                    any(p.get("signed_shares") for p in (mode.get("positions") or {}).values())
                    or any(o.get("status") == "working" for o in (mode.get("pending_entry_orders") or {}).values())
                    or datetime_time(13, 30) <= wall_time < datetime_time(13, 35)
                )
            ) for mode in engine.state.get("modes", {}).values()
        ) and datetime_time(9, 0) <= wall_time < datetime_time(13, 35)
        pending_quote_symbols, pending_intent_shares, pending_revision_key = _causal_pending_quote_work(
            engine.state.get("modes", {}))
        stream_pending_priority = _stream_pending_priority(
            pending_quote_symbols, held_symbols, wall_time,
        )
        causal_pending_work = bool(pending_quote_symbols)
        if causal_pending_work and (pending_intent_shares != last_pending_intent_shares
                or pending_revision_key != last_pending_revision_key):
            entry_fast_until = monotonic_now + 20.0
        last_pending_intent_shares = pending_intent_shares
        last_pending_revision_key = pending_revision_key
        stock_quote_wakeup.arm(pending_quote_symbols)
        pushed_entry_quote_due = stock_quote_wakeup.consume()
        # A fresh signal/fill briefly checks the pushed Quote feed each second.
        # Unchanged intents back off to 30 seconds: they may be illiquid or
        # unfunded, and must not rewrite the full paper ledger indefinitely.
        causal_pending_interval = 1.0 if monotonic_now < entry_fast_until else 30.0
        causal_pending_quote_due = bool(
            causal_pending_work
            and datetime_time(9, 0) <= wall_time < EXIT_LIMIT_TIME
            and (pushed_entry_quote_due
                 or monotonic_now - last_causal_pending_quote_at >= causal_pending_interval)
        )
        same_minute_force_exit_retry = (
            bool(active_symbols)
            and (
                strict_urgent_execution
                or causal_pending_quote_due
                or FORCE_EXIT_TIME <= wall_time < CLOSING_AUCTION_TIME
            )
            and last_quote_minute == minute_key
        )
        # Keep observing only while a paper position remains.  In particular,
        # do not make terminal flatten depend on the process being alive during
        # the exact 13:30 minute: a late start/restart must catch up immediately
        # and the symbol set naturally becomes empty once the ledger is flat.
        quote_due = _active_quote_due(
            active_symbols,
            observed=observed,
            last_quote_minute=last_quote_minute,
            urgent=(strict_urgent_execution or causal_pending_quote_due),
        )
        benchmark_due = (
            observed.weekday() < 5
            and datetime_time(9, 0) <= wall_time < datetime_time(13, 31)
            and last_benchmark_minute != minute_key
        )
        benchmark_symbols = (
            {symbol for _benchmark_id, symbol, _label, _type in STOCK_BENCHMARKS}
            if benchmark_due
            else set()
        )
        all_symbols = sorted(
            pending_symbols
            | recovery_symbols
            | pending_quote_symbols
            | (set(active_symbols) if quote_due else set())
            | benchmark_symbols
        )
        # Other work must not evict held positions merely because this loop is
        # not the minute-mark loop. Avoid a new fetch on an otherwise idle loop.
        if all_symbols and use_execution_stream:
            all_symbols = sorted(set(all_symbols) | set(held_symbols))
        quotes: dict[str, dict[str, Any]] = {}
        quote_fetch_ms = 0.0
        if all_symbols and specs:
            fallback = {
                **engine.benchmark_fallback_prices(),
                **active_fallback,
                **pending_fallback,
            }
            if quote_due:
                # One mark/exit decision per wall-clock minute, even when the
                # quote request fails.  A failed observation is processed as
                # missing evidence rather than retried every two seconds.
                last_quote_minute = minute_key
                if causal_pending_quote_due:
                    last_causal_pending_quote_at = monotonic_now
            try:
                quote_started = time_module.perf_counter()
                quotes = _fetch_quotes(
                    symbols=all_symbols,
                    fallback_by_symbol=fallback,
                    parquet_root=specs[0].parquet_root,
                    trading_date=observed,
                    use_stream=use_execution_stream,
                    priority_symbols=held_symbols,
                    pending_symbols=stream_pending_priority,
                )
                if use_execution_stream:
                    last_stream_rotation_at = monotonic_now
                    stream_reconciliation_pending = any(
                        q.get("stream_reconciliation_pending") for q in quotes.values()
                    )
                if benchmark_due:
                    _attach_benchmark_previous_close_context(
                        quotes,
                        symbols=benchmark_symbols,
                        parquet_root=specs[0].parquet_root,
                        trading_date=observed,
                    )
                if capacity_open_entry_proxy and use_execution_stream:
                    _attach_capacity_open_entry_references(
                        quotes, symbols=pending_quote_symbols | pending_symbols,
                        observed=datetime.now(TAIPEI), parquet_root=specs[0].parquet_root,
                    )
                quotes = engine.prepare_minute_quotes(quotes, now=observed)
                quote_fetch_ms = (time_module.perf_counter() - quote_started) * 1000.0
                if (use_execution_stream and quote_due
                        and last_stream_coverage_minute != minute_key):
                    last_stream_coverage_minute = minute_key
                    active_quotes = [quotes.get(symbol) or {} for symbol in active_symbols]
                    print(
                        "[tw-day-trade-sim] stock_stream_coverage "
                        f"minute={minute_key} requested={len(active_quotes)} "
                        f"subscribed={sum(q.get('stream_subscribed') is True for q in active_quotes)} "
                        f"available={sum(q.get('available') is True for q in active_quotes)} "
                        f"capacity_limited={sum(q.get('stream_capacity_limited') is True for q in active_quotes)} "
                        f"quote_fetch_ms={quote_fetch_ms:.3f}",
                        flush=True,
                    )
            except Exception as exc:
                print(
                    f"[tw-day-trade-sim] quote_error={type(exc).__name__}: {exc}",
                    flush=True,
                )

        if quote_due:
            if wall_time > MISSED_OPENING_COMMIT_DEADLINE:
                try:
                    _attach_snapshot_valuation_quotes(quotes, engine=engine, observed=observed)
                except Exception as exc:
                    print(f"[tw-day-trade-sim] snapshot_valuation_error={type(exc).__name__}: {exc}", flush=True)
            _attach_terminal_official_close_context(
                quotes, engine=engine, specs=specs, configs=live_configs, observed=observed
            )
            _attach_research_terminal_source_context(
                quotes, engine=engine, observed=observed, recovery=research_terminal_sources)

        if (use_execution_stream and active_symbols and not quote_due
                and datetime_time(9, 0) <= wall_time < datetime_time(13, 35)
                and monotonic_now - last_stream_rotation_at >=
                    _stream_rotation_interval_seconds(stream_reconciliation_pending)):
            # Subscription rotation is not a ledger valuation. Keep the
            # >200-symbol universe subscribed over time without re-marking or
            # fsyncing the 9 MB paper state every second.
            last_stream_rotation_at = monotonic_now
            try:
                stream_quotes = fetch_shioaji_stock_live_quotes(
                    sorted(set(active_symbols) | pending_quote_symbols),
                    trading_date=observed.date(), priority_symbols=held_symbols,
                    pending_symbols=stream_pending_priority,
                )
                stream_reconciliation_pending = any(
                    q.get("stream_reconciliation_pending") for q in stream_quotes.values()
                )
            except Exception as exc:
                print(
                    f"[tw-day-trade-sim] stock_stream_rotation_error="
                    f"{type(exc).__name__}: {exc}", flush=True,
                )
                last_stream_rotation_at = monotonic_now + 4.0

        recovery_prices: dict[str, dict[str, Any]] = {}
        recovery_price_receipt: dict[str, Any] = {}
        if recovery_symbols and wall_time >= MISSED_OPENING_REPLAY_AT:
            try:
                recovery_prices, recovery_price_receipt = (
                    missed_opening_prices.poll(
                        observed, recovery_symbols,
                        symbol_priority=tuple(dict.fromkeys(
                            symbol for group in sorted(recovery_groups, key=len)
                            for symbol in sorted(group)
                        )),
                    )
                )
            except Exception as exc:
                print(
                    "[tw-day-trade-sim] missed_opening_0901_price_error="
                    f"{type(exc).__name__}: {exc}",
                    flush=True,
                )

        future_snapshot: dict[str, Any] = {}
        if benchmark_due and specs:
            last_benchmark_minute = minute_key
            previous_contract = engine.benchmark_tx_contract()
            try:
                future_snapshot = fetch_futures_snapshot_prefer_stream(
                    TX_CONTINUOUS_LOGICAL_CODE,
                    additional_contract_codes=(previous_contract,)
                    if previous_contract
                    else (),
                    decision_time=observed,
                )
            except Exception as exc:
                print(
                    f"[tw-day-trade-sim] benchmark_future_quote_error="
                    f"{type(exc).__name__}: {exc}",
                    flush=True,
                )

        for (
            spec,
            _live,
            summary,
            rows,
            eligibility,
            coverage,
            eligibility_ms,
            detected_at,
            opening_batch_wait_ms,
            opening_batch_mode_count,
            opening_batch_expected_mode_count,
            opening_batch_complete,
            missed_opening_recovery,
        ) in pending:
            try:
                mode = engine.state.get("modes", {}).get(spec.market, {})
                row_symbols = sorted({str(row.get("symbol") or "") for row in rows}
                                     | {str(p.get("symbol") or "") for p in (mode.get("positions") or {}).values()
                                        if int(p.get("signed_shares") or 0)})
                if missed_opening_recovery and wall_time < MISSED_OPENING_REPLAY_AT:
                    pending_retry_after[spec.market] = (
                        time_module.monotonic()
                        + max(
                            0.1,
                            (
                                observed.replace(
                                    hour=9,
                                    minute=1,
                                    second=0,
                                    microsecond=0,
                                )
                                - observed
                            ).total_seconds(),
                        )
                    )
                    continue
                ledger_started = time_module.perf_counter()
                register_spec = spec
                register_summary = {
                    **summary,
                    # The producer's ready/artifact clocks precede the atomic
                    # pointer. A book seen before this consumer observed the
                    # pointer cannot causally execute the published signal.
                    "execution_pointer_observed_at": signal_first_detected_at[
                        (spec.market, str(summary.get("signal_id") or ""))
                    ].isoformat(timespec="microseconds"),
                }
                register_quotes = quotes
                register_rows = rows
                register_observed = datetime.now(TAIPEI)
                counterfactual_open_replay = False
                if missed_opening_recovery:
                    if not _missed_opening_live_registration_allowed(
                        register_observed.timetz().replace(tzinfo=None)
                    ):
                        # Backdating a newly created position after the exit
                        # window would leave unmonitored inventory in the
                        # running ledger. Keep source repair separate from a
                        # flat, independently reconciled replay candidate.
                        pending_retry_after[spec.market] = time_module.monotonic() + 60.0
                        print(
                            f"[tw-day-trade-sim] market={spec.market} "
                            "missed_opening_recovery=offline_candidate_required_after_exit_cutoff",
                            flush=True,
                        )
                        continue
                    candidate_symbols, _candidate_fallback = _missed_opening_quote_symbols(
                        spec=spec,
                        rows=rows,
                        eligibility=eligibility,
                        mode=mode,
                        observed=observed,
                    )
                    missing_recovery = candidate_symbols - set(recovery_prices)
                    if _missed_opening_query_pending(
                        recovery_prices, recovery_price_receipt, candidate_symbols, observed
                    ):
                        pending_retry_after[spec.market] = (
                            time_module.monotonic() + 5.0
                        )
                        print(
                            "[tw-day-trade-sim] market="
                            f"{spec.market} missed_opening_recovery=waiting_0901_price "
                            f"missing={len(missing_recovery)}",
                            flush=True,
                        )
                        continue
                    missing_limits = {
                        symbol
                        for symbol in candidate_symbols & set(recovery_prices)
                        if not (
                            np.isfinite(
                                float(
                                    (quotes.get(symbol) or {}).get("upper_limit")
                                    or 0.0
                                )
                            )
                            and float(
                                (quotes.get(symbol) or {}).get("upper_limit") or 0.0
                            )
                            > 0.0
                            and np.isfinite(
                                float(
                                    (quotes.get(symbol) or {}).get("lower_limit")
                                    or 0.0
                                )
                            )
                            and float(
                                (quotes.get(symbol) or {}).get("lower_limit") or 0.0
                            )
                            > 0.0
                        )
                    }
                    if missing_limits:
                        pending_retry_after[spec.market] = (
                            time_module.monotonic() + 0.5
                        )
                        print(
                            "[tw-day-trade-sim] market="
                            f"{spec.market} missed_opening_recovery=waiting_price_limits "
                            f"missing={len(missing_limits)}",
                            flush=True,
                        )
                        continue
                    replay_at = observed.replace(
                        hour=9,
                        minute=1,
                        second=0,
                        microsecond=0,
                    )
                    register_spec = replace(
                        spec,
                        entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
                        entry_price_offset_ticks=0,
                        signal_update_policy=SIGNAL_UPDATE_ONCE,
                    )
                    register_summary = {
                        **summary,
                        # A late opening remains an explicit 09:01 replay,
                        # while later revisions keep their own real clocks.
                        "missed_opening_original_signal_revision": summary.get("opening_signal_revision"),
                        **({"missed_opening_original_signal_update_policy": SIGNAL_UPDATE_PROGRESSIVE,
                            "missed_opening_original_policy_fingerprint": summary.get("day_trade_signal_update_policy_fingerprint")}
                           if spec.signal_update_policy == SIGNAL_UPDATE_PROGRESSIVE else {}),
                        "opening_signal_revision": None,
                        "day_trade_signal_update_policy": SIGNAL_UPDATE_ONCE,
                        "simulation_replay": True,
                        "replay_basis": (
                            "official_09_00_open_inference_to_observed_09_01_minute_price"
                        ),
                        "replay_source": (
                            "immutable_live_signal_official_open_and_shioaji_historical_ticks"
                        ),
                        "entry_fill_contract": MISSED_OPENING_REPLAY_CONTRACT,
                        "replay_open_evidence_contract": REPLAY_OPEN_EVIDENCE_CONTRACT,
                        "entry_liquidity_assumption": (
                            "50pct_observed_09_01_minute_volume_capped_paper_quantity_"
                            "without_exchange_fill_or_queue_claim"
                        ),
                        "replay_effective_signal_at": replay_at.isoformat(
                            timespec="seconds"
                        ),
                        "missed_opening_recovery": True,
                        "missed_opening_detected_at": detected_at.isoformat(
                            timespec="seconds"
                        ),
                    }
                    register_quotes = {}
                    replay_sizing_opens = {}
                    open_by_symbol = {
                        str(row.get("symbol") or ""): float(
                            row.get("open_price") or 0.0
                        )
                        for row in rows
                    }
                    for symbol in row_symbols:
                        base_quote = dict(quotes.get(symbol) or {})
                        price_row = recovery_prices.get(symbol) or {}
                        sizing_open, sizing_open_source = _replay_sizing_open_evidence(
                            open_by_symbol.get(symbol), base_quote, price_row,
                            session_date=observed.date(), symbol=symbol,
                        )
                        replay_sizing_opens[symbol] = sizing_open
                        price = float(
                            price_row.get("execution_price_0901") or 0.0
                        )
                        valid_price = price if np.isfinite(price) and price > 0.0 else None
                        register_quotes[symbol] = {
                            **base_quote,
                            "open": sizing_open,
                            "sizing_open_price_source": sizing_open_source,
                            "last": valid_price,
                            "bid": None,
                            "ask": None,
                            "execution_price_0901": valid_price,
                            "minute_volume_lots": observed_0901_minute_volume_lots(
                                price_row, lot_size=spec.lot_size
                            ),
                            "execution_price_0901_method": price_row.get(
                                "execution_price_0901_method"
                            ),
                            "quote_at": replay_at.isoformat(timespec="seconds"),
                            "historical_source_quote_at": price_row.get(
                                "source_window_end"
                            ),
                            "source": price_row.get("source")
                            or "missing_observed_09_01_minute_price",
                            "entry_price_source": price_row.get("source"),
                        }
                    register_rows = _replay_rows_with_verified_opens(rows, replay_sizing_opens)
                    register_observed = replay_at
                    counterfactual_open_replay = True
                if (counterfactual_open_replay and not _missed_opening_live_registration_allowed(
                    datetime.now(TAIPEI).timetz().replace(tzinfo=None)
                )):
                    pending_retry_after[spec.market] = time_module.monotonic() + 60.0
                    continue
                result = engine.register_signal(
                    spec=register_spec,
                    summary=register_summary,
                    signal_rows=register_rows,
                    quotes=register_quotes,
                    eligibility=eligibility,
                    eligibility_coverage=coverage,
                    now=register_observed,
                    counterfactual_open_replay=counterfactual_open_replay,
                )
                ledger_ms = (time_module.perf_counter() - ledger_started) * 1000.0
                persisted_at = datetime.now(TAIPEI)
                if result == "waiting_replay_lineage":
                    pending_retry_after[spec.market] = time_module.monotonic() + 60.0
                elif result in {"waiting_quote", "waiting_first_minute"}:
                    pending_retry_after[spec.market] = (
                        time_module.monotonic()
                        + _pending_signal_retry_delay_seconds(result, persisted_at)
                    )
                else:
                    pending_retry_after.pop(spec.market, None)
                    engine.record_latency_sample(
                        market=spec.market,
                        signal_id=str(summary.get("signal_id") or ""),
                        result=result,
                        summary=summary,
                        consumer_detected_at=signal_first_detected_at[(spec.market, str(summary.get("signal_id") or ""))],
                        signal_commit_attempt_at=detected_at,
                        source_recovery_wait_reason=(
                            "missed_opening_0901_source" if missed_opening_recovery
                            else "quote_or_eligibility_retry"
                        ),
                        ledger_persisted_at=persisted_at,
                        executor_quote_fetch_ms=quote_fetch_ms,
                        eligibility_load_ms=eligibility_ms,
                        ledger_compute_persist_ms=ledger_ms,
                        opening_signal_batch_wait_ms=opening_batch_wait_ms,
                        opening_signal_batch_mode_count=opening_batch_mode_count,
                        opening_signal_batch_expected_mode_count=(
                            opening_batch_expected_mode_count
                        ),
                        opening_signal_batch_complete=opening_batch_complete,
                        state_publication=(
                            engine.last_persist_metrics if result == "registered" else None
                        ),
                    )
                if result == "registered":
                    # register_signal already persisted this minute's complete
                    # liquidation mark from the causally later fill quote.
                    last_quote_minute = minute_key
                print(
                    f"[tw-day-trade-sim] market={spec.market} "
                    f"signal={summary.get('signal_id')} result={result}",
                    flush=True,
                )
            except Exception as exc:
                print(
                    f"[tw-day-trade-sim] market={spec.market} "
                    f"signal_error={type(exc).__name__}: {exc}",
                    flush=True,
                )
                current_mode = engine.state.get("modes", {}).get(spec.market, {})
                if str(current_mode.get("engine_status") or "") == (
                    "critical_ledger_state_divergence"
                ):
                    raise

        mark_observed = datetime.now(TAIPEI)
        mark_probe_minute = mark_observed.replace(second=0, microsecond=0)
        cash_mark_count = 0
        if mark_probe_minute != last_cash_mark_probe_minute:
            last_cash_mark_probe_minute = mark_probe_minute
            # This loop is below verified stock-session admission. A mode that
            # did not consume a signal can still have a proven cash NAV; no
            # mode execution clock is advanced by observing that NAV.
            cash_mark_count = append_waiting_execution_cash_marks(
                engine, observed=mark_observed, verified_session=observed.date())
        if quote_due:
            engine.process_quotes(
                quotes=quotes,
                now=mark_observed,
                append_mark_history=not same_minute_force_exit_retry,
            )
            last_ledger_mark_minute = mark_probe_minute.isoformat(timespec="minutes")
        else:
            flat_markets = _flat_mark_markets_due(engine, observed=mark_observed, last_mark_minute=last_ledger_mark_minute)
            if flat_markets:
                engine.process_quotes(quotes={}, now=mark_observed, markets=flat_markets)
                last_ledger_mark_minute = mark_probe_minute.isoformat(timespec="minutes")
            elif cash_mark_count:
                engine._persist(mark_observed)
        if broker_owner is not None:
            broker_observed = datetime.now(TAIPEI)
            broker_owner.prepare(engine, specs=specs, live_configs=live_configs, observed=broker_observed,
                quote_owner_ready=(quote_client_warmed_session == broker_observed.date().isoformat()
                                   or broker_observed.time() >= datetime_time(9, 1)))
            engine.drive_broker_first_execution(now=broker_observed, quotes=quotes)
        if benchmark_due and specs:
            current_contract = str(future_snapshot.get("current_contract_code") or "")
            future_quotes = future_snapshot.get("quotes") or {}
            current_future_quote = future_quotes.get(current_contract) or {}
            if isinstance(current_future_quote, dict):
                _attach_tx_benchmark_previous_close_context(
                    current_future_quote,
                    current_contract_code=current_contract,
                    trading_date=datetime.now(TAIPEI),
                )
            previous_contract = engine.benchmark_tx_contract()
            engine.process_benchmarks(
                stock_quotes=quotes,
                stock_fee_schedule=specs[0].fee_schedule,
                current_future_contract_code=current_contract or None,
                current_future_quote=current_future_quote,
                previous_future_quote=future_quotes.get(previous_contract) or {},
                # Buy-and-hold benchmarks need the independently accepted
                # same-day action master, not yesterday's model-input cut from
                # whichever paper mode happens to be first in the roster.
                corporate_action_reference_path=REPO_ROOT / "data_tw_public/execution_actions/tw_corporate_action_reference.parquet",
                now=datetime.now(TAIPEI),
            )

        if readiness_interval > 10.0 and monotonic_now - last_liveness >= 10.0:
            engine.publish_liveness(datetime.now(TAIPEI))
            last_liveness = monotonic_now
        if args.once:
            return 0
        previous_loop_work_ms = (time_module.perf_counter() - loop_started) * 1000.0
        signal_watcher.wait(
            _loop_sleep_seconds(
                datetime.now(TAIPEI),
                fast_seconds=float(args.poll_seconds),
                has_pending_signal=stream_reconciliation_pending or bool(pending) or (
                    causal_pending_work and time_module.monotonic() < entry_fast_until
                ),
                has_open_position=bool(active_symbols),
                has_pending_opening_stream=opening_stream_reconciliation_pending,
            ),
            additional_fd=stock_quote_wakeup.fd,
        )


if __name__ == "__main__":
    raise SystemExit(main())
