from __future__ import annotations

import asyncio
import copy
import csv
import fcntl
import importlib.metadata
import json
import math
import os
import re
import secrets
import signal as signal_module
import subprocess
import sys
import threading
import time
import traceback
from contextlib import ExitStack, contextmanager
from concurrent.futures import ThreadPoolExecutor, wait as wait_futures
from contextvars import copy_context
from dataclasses import dataclass, replace
from datetime import date, datetime, time as datetime_time, timedelta
from functools import lru_cache
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
FORMAL_HISTORY_SCOPE_CONTRACT = "tw_current_year_formal_history_v1"
FORMAL_HISTORY_OUTPUT_CONTRACT = "model_bound_isolated_formal_history_v1"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _load_env_file(path: Path) -> None:
    if not path.exists():
        return
    # One non-secret, release-bound, expiring request may have been supplied
    # by the native supervisor. A second dotenv read in this process must not
    # undo it. Leave every credential and ordinary config precedence unchanged.
    pin = os.environ.get("STOCKAGENT_SERVICE_CODE_RELEASE", "")
    expiry = os.environ.get("STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL", "")
    scoped = (pin.startswith("/") and pin.endswith("/release.json")
              and os.environ.get("STOCKAGENT_SCOPED_WARMUP_RELEASE") == pin
              and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:[+-]\d\d:\d\d|Z)", expiry))
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            os.environ[key] = value
    if scoped and os.environ.get("STOCKAGENT_SERVICE_CODE_RELEASE") == pin and os.environ.get("STOCKAGENT_SCOPED_WARMUP_RELEASE") == pin:
        os.environ["STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL"] = expiry


_load_env_file(Path(__file__).resolve().with_name(".env"))

try:
    import discord
    from discord import app_commands
    from discord.ext import tasks
except ImportError as exc:  # pragma: no cover - runtime dependency guard
    raise SystemExit("discord.py is required. Install with: pip install discord.py>=2.4") from exc

if (discord.version_info.major, discord.version_info.minor) < (2, 4):
    raise SystemExit(
        f"discord.py>=2.4 is required for User Install commands; found {discord.__version__}"
    )

from stockagent.live.completed_inference_cache import (
    identity_digest as _completed_identity_digest, loaded_implementation_identity,
    file_identity as _completed_file_identity,
)

# Admit one stable tree before config/data/model modules enter sys.modules.
# Later edits require the existing qualified owner reload, not hot-importing
# only some modules or labelling resident old outputs with new disk hashes.
_LIVE_IMPLEMENTATION_ADMISSION = {
    "contract": "live_implementation_process_admission_v1",
    "code_sha256": _completed_identity_digest({"code": loaded_implementation_identity()}),
    "entrypoint_sha256": _completed_file_identity(__file__)["sha256"],
    "requires_fresh_process_on_change": True,
}

from downloader.status import command_asset, command_option, first_download_failure
from stockagent.live.market_config import (
    LiveMarketConfig,
    OPENING_PROVISIONAL_REFERENCE_POLICY,
    load_market_configs,
    resolved_live_output_dir,
)
from stockagent.live.market_status import (
    MarketRuntimeStatus,
    is_trading_day,
    runtime_status,
    verified_tw_stock_session_day,
)
from stockagent.live.tw_day_trade_simulation import (
    EXIT_LIMIT_TIME,
    _atomic_json as _write_durable_json,
    require_exact_session_eligibility,
    resolve_day_trade_rule_data_dir,
)
from stockagent.live.tw_day_trade_service_sync import (
    DISCORD_SERVICE_STATUS_FILENAME,
    load_service_sync,
    mode_from_service_sync,
)
from stockagent.live.tw_day_trade_daily_references import (
    REFERENCE_HEADS, TAIPEI as REFERENCE_TZ, PreparedReferenceInputPending, PreparedReferencePending,
    ReferenceGeneration, generation_digest, preopen_window,
    publish_reference, read_committed_reference,
)
from stockagent.live.paper_mode_snapshot import read_paper_state
from stockagent.live.opening_repair_journal import append_attempt as _append_opening_repair_attempt
from stockagent.live.opening_execution_latency import ModelInferenceAdmission
from stockagent.live.model_deployment import (
    ModelDeployment,
    attempt_model_deployment,
    load_deployment,
)
from stockagent.config import load_config, load_config_cached
from stockagent.live.capital import positive_float_or_none
from stockagent.live.quote_provider import (
    load_symbol_name_map,
    prepare_tw_price_limit_snapshot,
    repair_tw_opening_snapshot_receipt,
    tw_mis_opening_receipt_status,
    warm_tw_mis_quote_client,
)
from stockagent.live.portfolio_history import PortfolioHistoryResult, load_portfolio_history
from stockagent.live.report_formatter import (
    INVESTMENT_WARNING,
    MIN_DISPLAY_ABS_WEIGHT,
    format_signal_message,
    is_display_position_row,
)
from stockagent.live.signal_engine import (
    LiveSignalProjection,
    LiveSignalResult,
    PreparedLiveInputCapsule,
    TWOpeningInputCoveragePending,
    clear_live_panel_memory_cache,
    completed_panel_source_fingerprint,
    generate_live_signal,
    live_cuda_allocator_observation,
    live_panel_cache_epoch,
    finalize_live_signal_artifacts,
    prefetch_live_signal_prices,
    refresh_provisional_opening_prefetch,
    release_idle_live_cuda_cache,
    write_live_weights_history,
)
from stockagent.live.service_notify import notify_systemd
from stockagent.live.tw_public_source_guard import (
    TWPublicSourceUpdatePending,
    live_tw_public_source_read_guard,
    read_maintenance_pending_from_child,
)
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
from stockagent.data.tw_current_trading_universe import TWTradingUniversePending
from stockagent.live.stock_history import StockHistoryResult, load_stock_history
from stockagent.live.time_display import DEFAULT_DISPLAY_TIMEZONE, display_timezone_label, format_display_time
from services.discord_bot.source_watchdog import SourceOperationRegistry
from services.discord_bot.opening_source_retry import DeviceRetry, lane as _opening_retry_lane, source_epoch as _native_opening_source_epoch, writer_active as _opening_writer_active
from stockagent.service_layout import service_path


MIN_DISCORD_ROWS = 10
STATE_PATH = service_path("state.json", area="discord_bot", root=ROOT)
ERROR_LOG_PATH = service_path("errors.log", area="discord_bot", root=ROOT)
AUDIT_LOG_PATH = service_path("audit_events.jsonl", area="discord_bot", root=ROOT)
ARTIFACT_BACKFILL_STATUS_PATH = (
    service_path("artifact_backfill_status.json", area="discord_bot", root=ROOT)
)
STARTUP_INFERENCE_WARMUP_STATUS_PATH = (
    ROOT / "artifacts" / "discord_bot" / "startup_inference_warmup.json"
)
POSTCLOSE_FAST_CACHE_STATUS_PATH = (
    ROOT / "artifacts" / "discord_bot" / "postclose_fast_cache.json"
)
PYTHON_EXECUTABLE_SENTINEL = "{python}"
_REVISION_MODEL_LOCAL = threading.local()
_REVISION_MODEL_WORKER = ThreadPoolExecutor(max_workers=1, thread_name_prefix="revision-model")


class _ModelAdmission(ModelInferenceAdmission):
    """The revision worker borrows the caller's FIFO ticket. It cannot queue for a second one."""

    def acquire(self, blocking=True, timeout=-1, *, priority=1, owner=None):
        if blocking and getattr(_REVISION_MODEL_LOCAL, "active", False):
            raise RuntimeError("nested revision model admission")
        return super().acquire(blocking, timeout, priority=priority, owner=owner)


_MODEL_INFERENCE_LOCK = _ModelAdmission()
_SIGNAL_MODE_LOCKS: dict[str, threading.Lock] = {}
_SIGNAL_CPU_PROJECTIONS = ThreadPoolExecutor(max_workers=1, thread_name_prefix="opening-projection")
_OPENING_SIGNAL_LATENCY_LOCK = threading.Lock()
_PRE_SIGNAL_SUCCESS_LOCK = threading.Lock()
_PRE_SIGNAL_RUN_LOCKS_LOCK = threading.Lock()
_PREWARM_RUN_LOCKS_LOCK = threading.Lock()
_PREOPEN_BACKGROUND_CONTEXT = threading.local()
_PREOPEN_READINESS_LOCK = threading.Lock()
_SERVICE_STATUS_LOCK = threading.Lock()
_ARTIFACT_BACKFILL_STATUS_LOCK = threading.Lock()
_STARTUP_INFERENCE_WARMUP_STATUS_LOCK = threading.Lock()
_POSTCLOSE_FAST_CACHE_STATUS_LOCK = threading.Lock()
_ERROR_LOG_LOCK = threading.Lock()
_LATEST_SIGNAL_CACHE_LOCK = threading.Lock()
_ARTIFACT_ROWS_CACHE_LOCK = threading.Lock()
_PRE_SIGNAL_SUCCESS_AT: dict[tuple[str, ...], float] = {}
_PRE_SIGNAL_FAILURE_AT: dict[tuple[str, ...], tuple[float, str]] = {}
_PRE_SIGNAL_SOURCE_EPOCH: dict[tuple[str, ...], tuple] = {}
_SAMPLE_OPENING_EPOCH = object()
_NATIVE_CUDA_RETRY = DeviceRetry()
_PRE_SIGNAL_RUN_LOCKS: dict[tuple[str, ...], threading.Lock] = {}
_PRE_SIGNAL_SOURCE_OPERATIONS = SourceOperationRegistry()
_PREWARM_RUN_LOCKS: dict[tuple[str, str], threading.Lock] = {}
_PREWARM_RESULTS: dict[tuple[str, str], LiveSignalResult] = {}
_LATEST_SIGNAL_CACHE: dict[
    str,
    tuple[
        tuple[str, int, int],
        Path,
        tuple[str, int, int],
        dict[str, Any],
    ],
] = {}
_ARTIFACT_ROWS_CACHE: dict[
    str,
    tuple[tuple[str, int, int], list[dict[str, Any]]],
] = {}
_BOT_RUN_STARTED_AT = datetime.now().astimezone().isoformat(timespec="seconds")
_BOT_RUN_ID = f"{os.getpid()}-{time.time_ns()}"


def _day_trade_state_dir() -> Path:
    configured = _env(
        "TW_DAY_TRADE_STATE_DIR",
        "artifacts/live/tw_day_trade_simulation",
    )
    return _resolve_repo_path(configured) or Path(str(configured))


def _opening_signal_latency_path() -> Path:
    return _day_trade_state_dir() / "opening_signal_latency.jsonl"


def _recover_opening_first_observations(session_date: str) -> dict[str, datetime]:
    """Recover measured session clocks once at startup, never invent a wake.

    The append-only attempt log is already the owner of these observations.
    Malformed, other-session and future-clock records cannot become evidence.
    No scan or filesystem I/O is added to the hot scheduled-signal loop.
    """
    recovered: dict[str, datetime] = {}
    zone = ZoneInfo("Asia/Taipei")
    now = datetime.now(zone)
    try:
        with _opening_signal_latency_path().open(encoding="utf-8") as handle:
            for line in handle:
                if session_date not in line:
                    continue
                try:
                    row = json.loads(line)
                    if row.get("session_date") != session_date:
                        continue
                    key = row["schedule_key"]
                    if key != f"{session_date}:{row['market']}":
                        continue
                    text = row.get("first_scheduler_observed_at") or row.get("scheduler_observed_at")
                    first = datetime.fromisoformat(text)
                    gate = datetime.fromisoformat(row["gate_at"])
                    if first.tzinfo is None or gate.tzinfo is None:
                        continue
                    first, gate = first.astimezone(zone), gate.astimezone(zone)
                    if first.date().isoformat() != session_date or not gate <= first <= now:
                        continue
                    if key not in recovered or first < recovered[key]:
                        recovered[key] = first
                except (ValueError, TypeError, KeyError, AttributeError):
                    continue
    except (OSError, UnicodeError):
        # Missing evidence remains a new owner's observation, not an inferred
        # original wake time. Startup and the execution owner keep running.
        pass
    return recovered


def _opening_gate_at(cfg: LiveMarketConfig, session_date: str) -> datetime:
    zone = ZoneInfo(cfg.timezone or "Asia/Taipei")
    open_text = str(
        getattr(cfg, "open_time", None) or _market_schedule_time(cfg)
    ).strip()
    return datetime.fromisoformat(
        f"{session_date}T{open_text[:5]}:00"
    ).replace(tzinfo=zone)


def _timestamp_delta_ms(later: Any, earlier: Any) -> float | None:
    try:
        later_dt = datetime.fromisoformat(str(later).replace("Z", "+00:00"))
        earlier_dt = datetime.fromisoformat(str(earlier).replace("Z", "+00:00"))
        if later_dt.tzinfo is None or earlier_dt.tzinfo is None:
            return None
        return round((later_dt - earlier_dt).total_seconds() * 1000.0, 3)
    except (TypeError, ValueError):
        return None


def _opening_signal_latency_record(
    *,
    cfg: LiveMarketConfig,
    session_date: str,
    schedule_key: str,
    timing: dict[str, Any],
    result: LiveSignalResult | None,
    error: BaseException | None,
) -> dict[str, Any]:
    """Build one source-backed opening attempt without inferring missing clocks."""

    gate = _opening_gate_at(cfg, session_date)
    gate_text = gate.isoformat(timespec="microseconds")
    summary = result.summary if result is not None else timing.get("signal_summary") or {}
    live_latency = summary.get("live_latency") or {}
    if not isinstance(live_latency, dict):
        live_latency = {}
    receipt = summary.get("price_receipt_timing") or {}
    if not isinstance(receipt, dict):
        receipt = {}
    signal_started_at = summary.get("signal_started_at")
    signal_ready_at = summary.get("signal_ready_at")
    artifact_published_at = summary.get("execution_pointer_written_at") or summary.get("artifact_published_at")
    artifact_completed_at = summary.get("artifact_completed_at")
    source_ready_from_open_ms = receipt.get("coverage_receipt_from_open_ms")
    source_ready_to_signal_ms = receipt.get("coverage_to_signal_ready_ms")
    signal_stage_keys = (
        "pre_quote_prepare_ms",
        "quote_fetch_ms",
        "pre_inference_prepare_ms",
        "model_inference_ms",
        "post_inference_format_ms",
    )
    from stockagent.live.opening_execution_latency import residual_duration_ms
    signal_other_ms = residual_duration_ms(
        live_latency.get("compute_before_publish_ms"),
        *(live_latency.get(key) for key in signal_stage_keys),
    )
    stages = {
        "scheduler_wake_ms": timing.get("scheduler_wake_ms"),
        "mode_dispatch_queue_ms": timing.get("mode_dispatch_queue_ms"),
        "input_ready_from_open_ms": timing.get("input_ready_from_open_ms"),
        "input_ready_dispatch_wait_ms": timing.get("input_ready_dispatch_wait_ms"),
        "preopen_catch_up_ms": timing.get("preopen_catch_up_ms"),
        "realtime_prepare_ms": timing.get("realtime_prepare_ms"),
        "realtime_prepare_wait_ms": timing.get("realtime_prepare_wait_ms"),
        "quote_prefetch_outside_model_lock_ms": timing.get(
            "parallel_quote_prefetch_ms", timing.get("prefetch_quote_fetch_ms")
        ),
        "model_lock_queue_ms": timing.get("model_lock_queue_ms"),
        "signal_pre_quote_prepare_ms": live_latency.get("pre_quote_prepare_ms"),
        # Nested preparation spans, never added again to signal_total_ms.
        "checkpoint_contract_build_ms": live_latency.get("checkpoint_contract_build_ms"),
        "checkpoint_contract_validate_ms": live_latency.get("checkpoint_contract_validate_ms"),
        "quote_preparation_queue_ms": live_latency.get("quote_preparation_queue_ms"),
        "signal_quote_fetch_ms": live_latency.get("quote_fetch_ms"),
        "signal_pre_inference_prepare_ms": live_latency.get(
            "pre_inference_prepare_ms"
        ),
        "model_inference_ms": live_latency.get("model_inference_ms"),
        "aux_cpu_materialization_ms": live_latency.get("aux_cpu_materialization_ms"),
        "cpu_projection_queue_ms": live_latency.get("cpu_projection_queue_ms"),
        "signal_post_inference_format_ms": live_latency.get(
            "post_inference_format_ms"
        ),
        "signal_other_compute_ms": signal_other_ms,
        "artifact_publish_ms": live_latency.get("artifact_publish_ms"),
    }
    quote_transport = live_latency.get("quote_transport") or timing.get("prefetch_quote_transport")
    if isinstance(quote_transport, dict):
        for stage, transport_key in (
            ("quote_usage_before_ms", "snapshot_usage_before_ms"),
            ("quote_request_body_ms", "snapshot_request_body_ms"),
            ("quote_usage_after_ms", "snapshot_usage_after_ms"),
            ("quote_traffic_record_ms", "snapshot_ledger_record_ms"),
            ("quote_broker_queue_ms", "server_request_queue_ms"),
            ("quote_response_encode_ms", "server_snapshot_serialize_ms"),
            ("quote_lock_queue_ms", "snapshot_lock_queue_ms"),
            ("quote_contract_prepare_ms", "snapshot_contract_prepare_ms"),
            ("quote_submit_ms", "snapshot_submit_ms"),
            ("quote_callback_wait_ms", "snapshot_callback_wait_ms"),
            ("quote_callback_parse_ms", "snapshot_callback_parse_ms"),
            ("quote_output_assemble_ms", "snapshot_output_assemble_ms"),
            ("quote_limit_resolve_ms", "snapshot_limit_resolve_ms"),
        ):
            # Nested spans explain the quote total; they must not be summed
            # into it or invented for legacy receipts that lack the fields.
            if quote_transport.get(transport_key) is not None:
                stages[stage] = quote_transport[transport_key]
    return {
        "schema_version": 3,
        "recorded_at": datetime.now().astimezone().isoformat(
            timespec="microseconds"
        ),
        "run_id": _BOT_RUN_ID,
        "source": "discord_scheduled_signal",
        "measurement_boundary": "scheduled_open_gate_to_immutable_signal_ready",
        "goal_ms": 1_000.0,
        "status": "ready" if result is not None and error is None else "failed",
        "session_date": session_date,
        "market": str(cfg.market),
        "schedule_key": schedule_key,
        "gate_at": gate_text,
        "scheduler_observed_at": timing.get("scheduler_observed_at"),
        "attempt_started_at": timing.get("attempt_started_at"),
        "input_result_ready_at": timing.get("input_result_ready_at"),
        "input_dispatch_clock_contract": timing.get("input_dispatch_clock_contract"),
        "attempt_finished_at": timing.get("attempt_finished_at"),
        "attempt_elapsed_ms": timing.get("attempt_elapsed_ms"),
        "first_scheduler_observed_at": timing.get("first_scheduler_observed_at"),
        "first_scheduler_observation_recovered": timing.get("first_scheduler_observation_recovered", False),
        "first_scheduler_observation_contract": "session_first_observation_across_owner_restarts_v1",
        "attempt_from_open_ms": timing.get("attempt_from_open_ms"),
        "failure_stage": timing.get("signal_stage") if error is not None else None,
        "last_progress": timing.get("last_progress"),
        "model_lock_requested_at": timing.get("model_lock_requested_at"),
        "model_lock_acquired_at": timing.get("model_lock_acquired_at"),
        "gpu_output_materialized_at": live_latency.get("gpu_output_materialized_at"),
        "model_admission_at_request": timing.get("model_admission_at_request"),
        "model_admission_priority": timing.get("model_admission_priority"),
        "prefetch_age_at_model_admission_ms": timing.get("prefetch_age_at_model_admission_ms"),
        "prefetch_cache_only_refresh_ms": timing.get("prefetch_cache_only_refresh_ms"),
        "signal_started_at": signal_started_at,
        "signal_ready_at": signal_ready_at,
        "artifact_published_at": artifact_published_at,
        "artifact_completed_at": artifact_completed_at,
        "signal_id": summary.get("signal_id"),
        "price_source": summary.get("price_source"),
        "price_request_started_at": summary.get("price_request_started_at"),
        "price_response_received_at": summary.get(
            "price_response_received_at"
        ),
        "ready_from_open_ms": _timestamp_delta_ms(signal_ready_at, gate_text),
        "published_from_open_ms": _timestamp_delta_ms(
            artifact_published_at, gate_text
        ),
        "completed_from_open_ms": _timestamp_delta_ms(
            artifact_completed_at, gate_text
        ),
        "source_ready_from_open_ms": source_ready_from_open_ms,
        "source_ready_to_signal_ms": source_ready_to_signal_ms,
        "stages": stages,
        # Nested wall-time breakdown of signal_post_inference_format_ms;
        # absence in an older producer is unknown, not five zero-duration steps.
        "post_inference_format_steps_ms": live_latency.get("post_inference_format_steps_ms"),
        "post_inference_format_steps_contract": live_latency.get("post_inference_format_steps_contract"),
        # Preserve the producer's existing nested spans; do not re-run or
        # synchronize CUDA just to measure them. They explain host wall time,
        # not independent GPU kernel time or additive end-to-end latency.
        "pre_quote_local_prepare_steps_ms": live_latency.get("pre_quote_local_prepare_steps_ms"),
        "post_quote_prepare_steps_ms": live_latency.get("post_quote_prepare_steps_ms"),
        "factorized_input_transport": live_latency.get("factorized_input_transport"),
        "factorized_exact_forward_cache": live_latency.get("factorized_exact_forward_cache"),
        "artifact_write_spans": live_latency.get("artifact_write_spans"),
        "dense_input_transport": live_latency.get("dense_input_transport"),
        "cuda_forward_stages": live_latency.get("cuda_forward_stages"),
        "price_receipt_timing": receipt or None,
        "quote_transport": quote_transport,
        "input_preparation_stages_ms": timing.get("input_preparation_stages_ms"),
        "input_preparation_owner_thread_cpu_ms": timing.get("input_preparation_owner_thread_cpu_ms"),
        "input_preparation_cpu_clock_contract": timing.get("input_preparation_cpu_clock_contract"),
        "ensure_previous_signal": timing.get("ensure_previous_signal"),
        "previous_signal_backfill_limit": timing.get(
            "previous_signal_backfill_limit"
        ),
        "previous_signal_history_disabled": (
            timing.get("ensure_previous_signal") is False
            and int(timing.get("previous_signal_backfill_limit") or 0) == 0
        ),
        "simulation_only": True,
        "not_external_order_or_venue_rtt": True,
        "error_type": type(error).__name__ if error is not None else None,
        "error_code": getattr(error, "code", None) if error is not None else None,
        "error_message": _opening_error_message(error),
        "opening_input_coverage": summary.get("opening_input_coverage") or getattr(error, "coverage", None),
    }


def _opening_error_message(error: BaseException | None) -> str | None:
    if error is None:
        return None
    message = str(error)
    for key, value in os.environ.items():
        if value and len(value) >= 6 and any(part in key.upper() for part in ("SECRET", "PASSWORD", "TOKEN", "API_KEY", "CREDENTIAL")):
            message = message.replace(value, "[REDACTED]")
    return message[:2000]


def _record_opening_signal_latency(payload: dict[str, Any]) -> None:
    """Append after signal readiness so observability cannot delay publication."""

    try:
        path = _opening_signal_latency_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        with _OPENING_SIGNAL_LATENCY_LOCK:
            with path.open("a", encoding="utf-8") as handle:
                handle.write(line + "\n")
    except Exception as exc:
        _log_exception("opening_signal_latency", exc)


def _discord_service_status_path() -> Path:
    return ROOT / "artifacts" / "discord_bot" / DISCORD_SERVICE_STATUS_FILENAME


class BotUserError(RuntimeError):
    code = "bot_error"

    def __init__(self, message: str, *, code: str | None = None) -> None:
        if code is not None:
            self.code = code
        super().__init__(message)


class MarketUnsupportedError(BotUserError):
    code = "model_unsupported"

    def __init__(self, cfg: LiveMarketConfig) -> None:
        self.cfg = cfg
        super().__init__(_unsupported_message(cfg))


class MarketDisabledError(BotUserError):
    code = "market_disabled"

    def __init__(self, cfg: LiveMarketConfig) -> None:
        super().__init__(f"**{cfg.label}** 目前已停用。")


class DataStaleError(BotUserError):
    code = "data_stale"

    def __init__(self, cfg: LiveMarketConfig, status: MarketRuntimeStatus) -> None:
        detail = status.data.reason or "data freshness check failed"
        super().__init__(
            "資料過期，目前不建議使用。\n"
            f"**{cfg.label}** latest=`{_display_cfg_time(cfg, status.data.last_data_date or 'n/a')}` "
            f"expected=`{_display_cfg_time(cfg, status.data.expected_latest_date or 'n/a')}` "
            f"display_tz=`{_display_tz_text(cfg)}` reason=`{detail}`"
        )


class MarketClosedError(BotUserError):
    code = "market_closed"

    def __init__(self, cfg: LiveMarketConfig, status: MarketRuntimeStatus) -> None:
        super().__init__(f"**{cfg.label}** 目前休市或非交易時間：{status.market_open_reason or 'closed'}")


class PermissionDeniedError(BotUserError):
    code = "permission_denied"

    def __init__(self) -> None:
        super().__init__("權限不足：此指令需要 admin 或 trader role。")


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return value.strip()


def _env_int(name: str, default: int | None = None) -> int | None:
    raw = _env(name)
    if raw is None:
        return default
    return int(raw)


def _env_float(name: str, default: float) -> float:
    raw = _env(name)
    if raw is None:
        return default
    return float(raw)


def _env_bool(name: str, default: bool = False) -> bool:
    raw = _env(name)
    if raw is None:
        return bool(default)
    return raw.strip().lower() not in {"0", "false", "no", "off", "disabled"}


def _public_broadcasts_enabled() -> bool:
    return _env_bool("STOCKAGENT_PUBLIC_BROADCASTS", False)


def _state() -> dict[str, Any]:
    if not STATE_PATH.exists():
        return {"markets": {}, "users": {}}
    try:
        raw = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {"markets": {}, "users": {}}
    if not isinstance(raw, dict):
        return {"markets": {}, "users": {}}
    raw.setdefault("markets", {})
    raw.setdefault("users", {})
    return raw


def _write_state(state: dict[str, Any]) -> None:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    STATE_PATH.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")


def _market_state(market: str) -> dict[str, Any]:
    state = _state()
    markets = state.setdefault("markets", {})
    entry = markets.setdefault(str(market), {})
    return entry if isinstance(entry, dict) else {}


def _set_market_state(market: str, **values: Any) -> None:
    state = _state()
    markets = state.setdefault("markets", {})
    entry = markets.setdefault(str(market), {})
    if not isinstance(entry, dict):
        entry = {}
        markets[str(market)] = entry
    entry.update(values)
    _write_state(state)
    _clear_runtime_status_cache()


def _normalize_watch_symbol(symbol: Any) -> str:
    text = str(symbol or "").strip().strip("`").upper()
    for suffix in (".TW", ".TWO"):
        if text.endswith(suffix):
            text = text[: -len(suffix)]
    return text


def _user_state_key(user_id: Any) -> str:
    value = str(user_id or "").strip()
    return value if value else "anonymous"


def _user_watchlist(user_id: Any, market: str) -> list[str]:
    state = _state()
    users = state.setdefault("users", {})
    entry = users.get(_user_state_key(user_id))
    if not isinstance(entry, dict):
        return []
    watchlists = entry.get("watchlists")
    if not isinstance(watchlists, dict):
        return []
    items = watchlists.get(str(market), [])
    if not isinstance(items, list):
        return []
    seen: set[str] = set()
    symbols: list[str] = []
    for item in items:
        symbol = _normalize_watch_symbol(item)
        if symbol and symbol not in seen:
            symbols.append(symbol)
            seen.add(symbol)
    return symbols


def _set_user_watchlist(user_id: Any, market: str, symbols: list[str]) -> list[str]:
    state = _state()
    users = state.setdefault("users", {})
    user_key = _user_state_key(user_id)
    entry = users.setdefault(user_key, {})
    if not isinstance(entry, dict):
        entry = {}
        users[user_key] = entry
    watchlists = entry.setdefault("watchlists", {})
    if not isinstance(watchlists, dict):
        watchlists = {}
        entry["watchlists"] = watchlists
    seen: set[str] = set()
    normalized: list[str] = []
    for item in symbols:
        symbol = _normalize_watch_symbol(item)
        if symbol and symbol not in seen:
            normalized.append(symbol)
            seen.add(symbol)
    watchlists[str(market)] = normalized
    _write_state(state)
    return normalized


def _add_user_watch_symbol(user_id: Any, market: str, symbol: Any) -> list[str]:
    items = _user_watchlist(user_id, market)
    normalized = _normalize_watch_symbol(symbol)
    if normalized and normalized not in items:
        items.append(normalized)
    return _set_user_watchlist(user_id, market, items)


def _remove_user_watch_symbol(user_id: Any, market: str, symbol: Any) -> list[str]:
    normalized = _normalize_watch_symbol(symbol)
    items = [item for item in _user_watchlist(user_id, market) if item != normalized]
    return _set_user_watchlist(user_id, market, items)


def _replace_user_watch_symbol(user_id: Any, market: str, old_symbol: Any, new_symbol: Any) -> list[str]:
    old_normalized = _normalize_watch_symbol(old_symbol)
    new_normalized = _normalize_watch_symbol(new_symbol)
    if not old_normalized or not new_normalized:
        raise BotUserError("update 需要提供 symbol 舊代號與 new_symbol 新代號。")
    items = _user_watchlist(user_id, market)
    replaced = False
    out: list[str] = []
    for item in items:
        if item == old_normalized:
            if new_normalized not in out:
                out.append(new_normalized)
            replaced = True
        elif item not in out:
            out.append(item)
    if not replaced and new_normalized not in out:
        out.append(new_normalized)
    return _set_user_watchlist(user_id, market, out)


def _clear_user_watchlist(user_id: Any, market: str) -> list[str]:
    return _set_user_watchlist(user_id, market, [])


def _user_subscriptions(user_id: Any) -> dict[str, dict[str, Any]]:
    state = _state()
    users = state.setdefault("users", {})
    entry = users.get(_user_state_key(user_id))
    if not isinstance(entry, dict):
        return {}
    subscriptions = entry.get("subscriptions")
    if not isinstance(subscriptions, dict):
        return {}
    result: dict[str, dict[str, Any]] = {}
    for market, value in subscriptions.items():
        if isinstance(value, dict) and value.get("enabled", True):
            result[str(market)] = {
                "enabled": True,
                "watchlist_only": bool(value.get("watchlist_only", True)),
            }
    return result


def _set_user_subscription(user_id: Any, market: str, *, watchlist_only: bool = True) -> dict[str, dict[str, Any]]:
    state = _state()
    users = state.setdefault("users", {})
    user_key = _user_state_key(user_id)
    entry = users.setdefault(user_key, {})
    if not isinstance(entry, dict):
        entry = {}
        users[user_key] = entry
    subscriptions = entry.setdefault("subscriptions", {})
    if not isinstance(subscriptions, dict):
        subscriptions = {}
        entry["subscriptions"] = subscriptions
    subscriptions[str(market)] = {"enabled": True, "watchlist_only": bool(watchlist_only)}
    _write_state(state)
    return _user_subscriptions(user_id)


def _remove_user_subscription(user_id: Any, market: str) -> dict[str, dict[str, Any]]:
    state = _state()
    users = state.setdefault("users", {})
    user_key = _user_state_key(user_id)
    entry = users.get(user_key)
    if isinstance(entry, dict):
        subscriptions = entry.get("subscriptions")
        if isinstance(subscriptions, dict):
            subscriptions.pop(str(market), None)
            _write_state(state)
    return _user_subscriptions(user_id)


def _clear_user_subscriptions(user_id: Any) -> dict[str, dict[str, Any]]:
    state = _state()
    users = state.setdefault("users", {})
    user_key = _user_state_key(user_id)
    entry = users.get(user_key)
    if isinstance(entry, dict):
        entry["subscriptions"] = {}
        _write_state(state)
    return {}


def _subscribed_users_for_market(market: str) -> list[tuple[str, dict[str, Any]]]:
    state = _state()
    users = state.setdefault("users", {})
    result: list[tuple[str, dict[str, Any]]] = []
    if not isinstance(users, dict):
        return result
    for user_id, entry in users.items():
        if not isinstance(entry, dict):
            continue
        subscriptions = entry.get("subscriptions")
        if not isinstance(subscriptions, dict):
            continue
        subscription = subscriptions.get(str(market))
        if isinstance(subscription, dict) and subscription.get("enabled", True):
            result.append(
                (
                    str(user_id),
                    {
                        "enabled": True,
                        "watchlist_only": bool(subscription.get("watchlist_only", True)),
                    },
                )
            )
    return result


def _market_enabled(cfg: LiveMarketConfig) -> bool:
    entry = _market_state(cfg.market)
    if "enabled" in entry:
        return bool(entry["enabled"])
    return bool(cfg.enabled)


def _market_schedule_time(cfg: LiveMarketConfig) -> str:
    entry = _market_state(cfg.market)
    value = entry.get("schedule_time") or cfg.schedule_time or bot.signal_time
    return str(value)


def _market_schedule_interval_minutes(cfg: LiveMarketConfig) -> int | None:
    entry = _market_state(cfg.market)
    value = entry.get("schedule_interval_minutes") or cfg.schedule_interval_minutes
    try:
        number = int(value)
    except Exception:
        return None
    return number if number > 0 else None


def _market_schedule_delay_seconds(cfg: LiveMarketConfig) -> int:
    entry = _market_state(cfg.market)
    value = entry.get("schedule_delay_seconds") if "schedule_delay_seconds" in entry else cfg.schedule_delay_seconds
    try:
        return max(0, int(value))
    except Exception:
        return 0


def _market_summary_time(cfg: LiveMarketConfig) -> str | None:
    entry = _market_state(cfg.market)
    value = entry.get("summary_time") or cfg.summary_time
    return str(value) if value else None


def _market_artifact_backfill_time(cfg: LiveMarketConfig) -> str | None:
    entry = _market_state(cfg.market)
    value = (
        entry.get("artifact_backfill_time")
        or entry.get("backfill_time")
        or cfg.data_ready_time
        or cfg.close_time
        or cfg.summary_time
        or cfg.schedule_time
    )
    return str(value) if value else None


def _market_initial_capital(cfg: LiveMarketConfig) -> float | None:
    entry = _market_state(cfg.market)
    return positive_float_or_none(entry.get("initial_capital")) or positive_float_or_none(getattr(cfg, "initial_capital", None))


def _market_current_capital(cfg: LiveMarketConfig) -> float | None:
    entry = _market_state(cfg.market)
    return positive_float_or_none(entry.get("current_capital")) or positive_float_or_none(getattr(cfg, "current_capital", None))


def _validate_hhmm(value: str) -> str:
    text = str(value).strip()
    parts = text.split(":", 1)
    if len(parts) != 2:
        raise ValueError("time must be HH:MM")
    hour = int(parts[0])
    minute = int(parts[1])
    if hour < 0 or hour > 23 or minute < 0 or minute > 59:
        raise ValueError("time must be HH:MM")
    return f"{hour:02d}:{minute:02d}"


def _error_log_limits() -> tuple[int, int]:
    max_bytes = max(
        1024 * 1024,
        _env_int("STOCKAGENT_DISCORD_ERROR_LOG_MAX_BYTES", 4 * 1024 * 1024)
        or 4 * 1024 * 1024,
    )
    generations = max(
        1,
        _env_int("STOCKAGENT_DISCORD_ERROR_LOG_GENERATIONS", 3) or 3,
    )
    return max_bytes, generations


def _rotate_error_log_if_needed() -> bool:
    """Bound the current log and leave a fresh path for hot-artifact sync."""

    max_bytes, generations = _error_log_limits()
    with _ERROR_LOG_LOCK:
        ERROR_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        if not ERROR_LOG_PATH.is_file() or ERROR_LOG_PATH.stat().st_size < max_bytes:
            return False
        oldest = ERROR_LOG_PATH.with_name(f"{ERROR_LOG_PATH.name}.{generations}")
        oldest.unlink(missing_ok=True)
        for generation in range(generations - 1, 0, -1):
            source = ERROR_LOG_PATH.with_name(f"{ERROR_LOG_PATH.name}.{generation}")
            if source.exists():
                os.replace(
                    source,
                    ERROR_LOG_PATH.with_name(
                        f"{ERROR_LOG_PATH.name}.{generation + 1}"
                    ),
                )
        os.replace(
            ERROR_LOG_PATH,
            ERROR_LOG_PATH.with_name(f"{ERROR_LOG_PATH.name}.1"),
        )
        # A fresh local path makes the local-wins artifact bridge replace its
        # stale hard link instead of restoring the just-rotated transport copy.
        ERROR_LOG_PATH.touch()
    return True


def _log_exception(context: str, exc: Exception) -> None:
    _rotate_error_log_if_needed()
    payload = [
        f"[{datetime.now().astimezone().isoformat(timespec='seconds')}] {context}",
        "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)),
        "",
    ]
    with _ERROR_LOG_LOCK:
        ERROR_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with ERROR_LOG_PATH.open("a", encoding="utf-8") as handle:
            handle.write("\n".join(payload))


def _record_audit_event(signal_id: str, action: str, interaction: discord.Interaction, **extra: Any) -> None:
    try:
        AUDIT_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        event = {
            "timestamp": datetime.now().astimezone().isoformat(timespec="milliseconds"),
            "signal_id": signal_id,
            "action": action,
            "interaction_id": getattr(interaction, "id", None),
            "user_id": getattr(interaction.user, "id", None),
            "user": str(interaction.user),
            **extra,
        }
        with AUDIT_LOG_PATH.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event, ensure_ascii=False) + "\n")
    except Exception as exc:
        # Observability must never become a command-delivery dependency.
        _log_exception(f"audit_event:{action}:{signal_id}", exc)


def _markets_dir() -> Path:
    raw = _env("STOCKAGENT_MARKETS_DIR", "services/discord_bot/markets")
    path = Path(raw or "services/discord_bot/markets")
    return path if path.is_absolute() else ROOT / path


def _market_configs() -> dict[str, LiveMarketConfig]:
    configs = _market_configs_cached(str(_markets_dir()))
    if configs:
        return configs

    fold_raw = _env("STOCKAGENT_FOLD_ID")
    fallback = LiveMarketConfig(
        market=_env("STOCKAGENT_DEFAULT_MARKET", "default") or "default",
        label=_env("STOCKAGENT_MARKET_LABEL", _env("STOCKAGENT_DEFAULT_MARKET", "default") or "default") or "default",
        config_path=_env("STOCKAGENT_CONFIG", "configs/markets/tw.yaml") or "configs/markets/tw.yaml",
        output_dir=_env("STOCKAGENT_OUTPUT_DIR"),
        live_output_dir=_env("STOCKAGENT_LIVE_OUTPUT_DIR"),
        fold_id=int(fold_raw) if fold_raw else None,
        checkpoint_path=_env("STOCKAGENT_CHECKPOINT"),
        weights_path=_env("STOCKAGENT_WEIGHTS_PATH"),
        panel_date=_env("STOCKAGENT_PANEL_DATE", "latest") or "latest",
        price_source=_env("STOCKAGENT_PRICE_SOURCE", "panel") or "panel",
        prices_csv=_env("STOCKAGENT_PRICES_CSV"),
        device=_env("STOCKAGENT_DEVICE"),
        top_n=_env_int("STOCKAGENT_TOP_N", 20) or 20,
        min_abs_delta=_env_float("STOCKAGENT_MIN_ABS_DELTA", 0.001),
    )
    return {fallback.market: fallback}


@lru_cache(maxsize=8)
def _market_configs_cached(markets_dir: str) -> dict[str, LiveMarketConfig]:
    return load_market_configs(Path(markets_dir))


def _default_market() -> str:
    configured = _env("STOCKAGENT_DEFAULT_MARKET")
    configs = _market_configs()
    if configured and configured in configs:
        return configured
    if "tw" in configs:
        return "tw"
    return next(iter(configs))


def _resolve_market(market: str | None) -> LiveMarketConfig:
    configs = _market_configs()
    key = str(market or "").strip() or _default_market()
    if key not in configs:
        raise ValueError(f"unknown market={key!r}; available={', '.join(sorted(configs))}")
    return configs[key]


def _resolve_repo_path(value: str | None) -> Path | None:
    if value is None:
        return None
    path = Path(value)
    return path if path.is_absolute() else ROOT / path


def _latest_checkpoint(output_dir: str | None) -> Path | None:
    root = _resolve_repo_path(output_dir)
    if root is None or not root.exists():
        return None
    candidates: list[tuple[int, Path]] = []
    for path in root.glob("fold_*/checkpoint_best.pt"):
        try:
            fold_id = int(path.parent.name.removeprefix("fold_"))
        except ValueError:
            continue
        candidates.append((fold_id, path))
    if not candidates:
        return None
    return sorted(candidates, key=lambda item: item[0])[-1][1]


def _effective_market_config(cfg: LiveMarketConfig) -> LiveMarketConfig:
    effective = cfg
    if getattr(cfg, "model_auto_deploy", False):
        manifest_path = getattr(cfg, "model_deployment_manifest", None)
        deployment = load_deployment(manifest_path, root=ROOT) if manifest_path else None
        if deployment is not None:
            effective = replace(
                cfg,
                config_path=deployment.config_path,
                output_dir=deployment.output_dir,
                fold_id=deployment.fold_id,
                checkpoint_path=deployment.checkpoint_path,
                weights_path=deployment.weights_path,
            )
    if not getattr(effective, "model_scoped_live_output", False):
        return effective
    return replace(effective, live_output_dir=str(resolved_live_output_dir(effective)))


def _market_model_checkpoint(cfg: LiveMarketConfig) -> Path | None:
    cfg = _effective_market_config(cfg)
    explicit = _resolve_repo_path(getattr(cfg, "checkpoint_path", None))
    if explicit is not None:
        return explicit if explicit.exists() else None
    fold_id = getattr(cfg, "fold_id", None)
    output_dir = getattr(cfg, "output_dir", None)
    if fold_id is not None and output_dir:
        path = _resolve_repo_path(output_dir)
        if path is None:
            return None
        checkpoint = path / f"fold_{int(fold_id):02d}" / "checkpoint_best.pt"
        return checkpoint if checkpoint.exists() else None
    return _latest_checkpoint(output_dir)


def _market_fold_dir(cfg: LiveMarketConfig) -> Path:
    checkpoint = _market_model_checkpoint(cfg)
    if checkpoint is None:
        raise MarketUnsupportedError(cfg)
    target = _market_formal_history_target(cfg)
    if target is not None:
        from stockagent.live.formal_history_artifacts import completed_history_target
        if completed_history_target(*target):
            return target[0]
    return checkpoint.parent


def _market_formal_history_target(cfg: LiveMarketConfig):
    """Resolve reports separately from the selected immutable checkpoint."""
    if _market_execution_mode(cfg) != "tw_day_trade":
        return None
    from stockagent.live.completed_inference_cache import configuration_identity
    from stockagent.live.formal_history_artifacts import history_target
    from stockagent.service_layout import service_path

    checkpoint = _market_model_checkpoint(cfg)
    if checkpoint is None:
        raise MarketUnsupportedError(cfg)
    config_path = _resolve_repo_path(cfg.config_path) or Path(cfg.config_path)
    config = _load_experiment_config_cached(str(config_path))
    root = service_path("formal_history", area="discord_bot", root=ROOT)
    return history_target(root, market=cfg.market, checkpoint=checkpoint,
                          configuration_sha256=configuration_identity(config))


def _market_has_model(cfg: LiveMarketConfig) -> bool:
    return _market_model_checkpoint(cfg) is not None


def _unsupported_message(cfg: LiveMarketConfig) -> str:
    message = getattr(cfg, "unsupported_message", None)
    if message:
        return str(message)
    label = getattr(cfg, "label", None) or getattr(cfg, "market", "market")
    return f"**{label}** 目前不支援：尚未上線可用模型。之後模型上線後就會支援。"


def _runtime_status(cfg: LiveMarketConfig) -> MarketRuntimeStatus:
    effective = _effective_market_config(cfg)
    return runtime_status(effective, root=ROOT, enabled_override=_market_enabled(cfg))


_RUNTIME_STATUS_CACHE: dict[str, tuple[float, MarketRuntimeStatus]] = {}


def _clear_runtime_status_cache() -> None:
    _RUNTIME_STATUS_CACHE.clear()


def _runtime_status_for_display(cfg: LiveMarketConfig) -> MarketRuntimeStatus:
    ttl = _env_float("STOCKAGENT_STATUS_CACHE_SECONDS", 15.0)
    if ttl <= 0:
        return _runtime_status(cfg)
    key = str(cfg.market)
    now = time.monotonic()
    cached = _RUNTIME_STATUS_CACHE.get(key)
    if cached is not None and now - cached[0] <= ttl:
        return cached[1]
    status = _runtime_status(cfg)
    _RUNTIME_STATUS_CACHE[key] = (now, status)
    return status


def _ensure_signal_ready(cfg: LiveMarketConfig, *, scheduled: bool = False) -> MarketRuntimeStatus:
    del scheduled
    status = _runtime_status(cfg)
    if not status.enabled:
        raise MarketDisabledError(cfg)
    if status.checkpoint is None:
        raise MarketUnsupportedError(cfg)
    return status


def _ensure_signal_ready_cached(cfg: LiveMarketConfig) -> MarketRuntimeStatus:
    status = _runtime_status_for_display(cfg)
    if not status.enabled:
        raise MarketDisabledError(cfg)
    if status.checkpoint is None:
        raise MarketUnsupportedError(cfg)
    return status


def _data_freshness_notice(status: MarketRuntimeStatus) -> str | None:
    if status.data.fresh:
        return None
    latest = _display_cfg_time(status.cfg, status.data.last_data_date or status.data.panel_date or "n/a")
    expected = _display_cfg_time(status.cfg, status.data.expected_latest_date or "n/a")
    reason = status.data.reason or "data freshness check failed"
    return (
        f"資料提醒：latest=`{latest}` expected=`{expected}` reason=`{reason}`；"
        "仍會產生訊號，請確認資料來源後再交易。"
    )


def _require_fresh_data_for_artifact_generation(cfg: LiveMarketConfig, status: MarketRuntimeStatus) -> None:
    if status.data.fresh:
        return
    latest = _display_cfg_time(status.cfg, status.data.last_data_date or status.data.panel_date or "n/a")
    expected = _display_cfg_time(status.cfg, status.data.expected_latest_date or "n/a")
    reason = status.data.reason or "data freshness check failed"
    raise BotUserError(
        f"`{cfg.market}` data is stale after update; latest=`{latest}` expected=`{expected}` "
        f"reason=`{reason}`. 已停止生成訊號，避免用舊 panel。"
    )


def _market_notice(status: MarketRuntimeStatus) -> str | None:
    freshness_notice = _data_freshness_notice(status)
    if status.market_open:
        return freshness_notice
    data_date = _display_cfg_time(status.cfg, status.data.panel_date or status.data.last_data_date or "n/a")
    reason = status.market_open_reason or "market closed"
    if "not a trading day" in reason:
        notice = f"今天沒有開盤，使用最後可用資料 `{data_date}`（{_display_tz_text(status.cfg)}）產生訊號。"
    else:
        notice = f"目前非交易時間，使用最後可用資料 `{data_date}`（{_display_tz_text(status.cfg)}）產生訊號。"
    if freshness_notice:
        return f"{notice} {freshness_notice}"
    return notice


def _role_names_and_ids(interaction: discord.Interaction) -> tuple[set[str], set[int]]:
    roles = getattr(interaction.user, "roles", None) or []
    names = {str(getattr(role, "name", "")).strip().lower() for role in roles if str(getattr(role, "name", "")).strip()}
    ids = {int(getattr(role, "id")) for role in roles if getattr(role, "id", None) is not None}
    return names, ids


def _has_trader_permission(interaction: discord.Interaction, cfg: LiveMarketConfig | None = None) -> bool:
    permissions = getattr(interaction.user, "guild_permissions", None)
    if bool(getattr(permissions, "administrator", False)):
        return True
    names, ids = _role_names_and_ids(interaction)
    configured_names = {
        item.strip().lower()
        for item in (_env("STOCKAGENT_TRADER_ROLE_NAMES", "") or "").split(",")
        if item.strip()
    }
    configured_ids = {
        int(item)
        for item in (_env("STOCKAGENT_TRADER_ROLE_IDS", "") or "").split(",")
        if item.strip().isdigit()
    }
    if cfg is not None:
        configured_names |= {item.strip().lower() for item in cfg.trader_role_names if item.strip()}
        configured_ids |= {int(item) for item in cfg.trader_role_ids}
    configured_names |= {"trader", "traders", "交易員"}
    return bool(names & configured_names or ids & configured_ids)


def _require_trader_permission(interaction: discord.Interaction, cfg: LiveMarketConfig | None = None) -> None:
    if not _has_trader_permission(interaction, cfg):
        raise PermissionDeniedError()


def _scheduled_markets() -> list[str]:
    configs = _market_configs()
    raw = _env("STOCKAGENT_SCHEDULED_MARKETS")
    if raw:
        items = [item.strip() for item in raw.split(",") if item.strip()]
        if any(item.lower() in {"all", "*"} for item in items):
            items = sorted(configs)
        return [
            key
            for key in items
            if key in configs and _market_enabled(configs[key])
        ]
    return sorted(key for key, cfg in configs.items() if _market_enabled(cfg))


def _artifact_maintenance_markets() -> list[str]:
    """Prioritize user-facing paper modes ahead of generic history jobs."""

    return sorted(
        _scheduled_markets(),
        key=lambda market: (
            not bool(
                getattr(
                    _resolve_market(market),
                    "day_trade_simulation_enabled",
                    False,
                )
            ),
            market,
        ),
    )


def _tw_public_refresh_in_progress() -> bool:
    """Return true while a writer owns the canonical TW live-data revision."""

    configured = _env(
        "STOCKAGENT_TW_PUBLIC_REFRESH_LOCK",
        "/srv/stockagent-live/.locks/tw-public-refresh.lock",
    )
    lock_path = Path(str(configured))
    if not lock_path.is_absolute():
        lock_path = ROOT / lock_path
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as handle:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    return False


@lru_cache(maxsize=32)
def _scheduled_calendar_root(
    rule_data_dir: str,
    config_path: str,
) -> Path | None:
    if rule_data_dir:
        return _resolve_repo_path(rule_data_dir)
    if not config_path:
        return None
    try:
        experiment = load_config(_resolve_repo_path(config_path) or config_path)
    except Exception:
        return None
    return _resolve_repo_path(experiment.data.parquet_root)


@lru_cache(maxsize=256)
def _cached_tw_session_day(
    session_date: date,
    holidays: tuple[str, ...],
    calendar_root: Path | None,
    monotonic_second: int,
) -> tuple[bool, str]:
    """Share one off-hours calendar proof across 10 Hz scheduler callbacks.

    The time bucket bounds stale results to one second.  The protected opening
    path bypasses this cache entirely so newly accepted official evidence is
    visible immediately.
    """

    del monotonic_second
    return verified_tw_stock_session_day(
        session_date, holidays, parquet_root=calendar_root
    )


def _scheduled_market_session_day(
    cfg: LiveMarketConfig,
    now: datetime,
) -> tuple[bool, str]:
    """Resolve the scheduled market session before any data/API work."""

    market = str(getattr(cfg, "market", "") or "").lower()
    kind = str(getattr(cfg, "market_type", "") or "").lower()
    if not kind:
        kind = (
            "crypto"
            if "crypto" in market
            else "forex"
            if "forex" in market or market == "fx"
            else "us"
            if market.startswith("us")
            else "tw"
            if market.startswith("tw")
            else "generic"
        )
    holidays = tuple(getattr(cfg, "holidays", ()) or ())
    if kind in {"tw", "taiwan"}:
        calendar_root = _scheduled_calendar_root(
            str(getattr(cfg, "day_trade_rule_data_dir", "") or ""),
            str(getattr(cfg, "config_path", "") or ""),
        )
        wall_time = now.timetz().replace(tzinfo=None)
        if datetime_time(8, 10) <= wall_time < datetime_time(9, 10):
            return verified_tw_stock_session_day(
                now.date(), holidays, parquet_root=calendar_root
            )
        try:
            hash(holidays)
        except TypeError:
            return verified_tw_stock_session_day(
                now.date(), holidays, parquet_root=calendar_root
            )
        return _cached_tw_session_day(
            now.date(), holidays, calendar_root, int(time.monotonic())
        )
    is_open = is_trading_day(kind, now.date(), holidays)
    return (
        is_open,
        "calendar session"
        if is_open
        else f"{now.date().isoformat()} is not a {kind} trading day",
    )


def _scheduled_signal_key(cfg: LiveMarketConfig, now: datetime) -> str | None:
    session_open, _session_reason = _scheduled_market_session_day(cfg, now)
    if not session_open:
        return None
    interval = _market_schedule_interval_minutes(cfg)
    if interval is not None:
        ready_time = now - timedelta(seconds=_market_schedule_delay_seconds(cfg))
        total_minutes = ready_time.hour * 60 + ready_time.minute
        bucket_minutes = (total_minutes // interval) * interval
        bucket = ready_time.replace(
            hour=bucket_minutes // 60,
            minute=bucket_minutes % 60,
            second=0,
            microsecond=0,
        )
        return f"{bucket.isoformat(timespec='minutes')}:{cfg.market}"
    schedule_time = _market_schedule_time(cfg)
    if now.strftime("%H:%M") == schedule_time:
        return f"{now.strftime('%Y-%m-%d')}:{cfg.market}"
    day_trade = bool(getattr(cfg, "day_trade_simulation_enabled", False))
    overnight = bool(getattr(cfg, "overnight_simulation_enabled", False))
    if not day_trade and not overnight:
        return None
    schedule_minutes = _hhmm_minutes(schedule_time)
    now_minutes = now.hour * 60 + now.minute
    last_entry_minutes = (
        13 * 60 + 30
        if overnight
        else EXIT_LIMIT_TIME.hour * 60 + EXIT_LIMIT_TIME.minute
    )
    if (
        schedule_minutes is None
        or now_minutes < schedule_minutes
        or now_minutes >= last_entry_minutes
    ):
        return None
    # A machine or bot restart after the configured minute must not silently
    # omit a paper strategy for the whole session.  The daily key deduplicates
    # within one process; scheduled_signal also checks durable artifacts so a
    # second restart does not generate the same session again.
    return f"{now.strftime('%Y-%m-%d')}:{cfg.market}"


def _scheduled_signal_requires_preopen_catch_up(
    cfg: LiveMarketConfig, now: datetime
) -> bool:
    return (
        bool(
            getattr(cfg, "day_trade_simulation_enabled", False)
            or getattr(cfg, "overnight_simulation_enabled", False)
        )
        and now.strftime("%H:%M") != _market_schedule_time(cfg)
        and not _preopen_market_ready_for_session(cfg, now.date().isoformat())
    )


def _preopen_readiness_path() -> Path:
    configured = _env(
        "STOCKAGENT_PREOPEN_READINESS_PATH",
        "artifacts/discord_bot/preopen_readiness.json",
    )
    return _resolve_repo_path(configured) or Path(str(configured))


def _preopen_market_ready_for_session(
    cfg: LiveMarketConfig, session_date: str
) -> bool:
    try:
        payload = json.loads(
            _preopen_readiness_path().read_text(encoding="utf-8")
        )
    except (OSError, ValueError, TypeError):
        return False
    row = (payload.get("markets") or {}).get(str(cfg.market))
    if not isinstance(row, dict) or row.get("status") != "ready":
        return False
    if not _summary_date_matches(row.get("completed_at"), session_date):
        return False
    if bool(getattr(cfg, "overnight_simulation_enabled", False)):
        return bool(
            row.get("warm_contract") == "overnight_13_20_model_cache"
            and row.get("panel_date")
            and row.get("checkpoint_fingerprint")
            and int(row.get("symbol_count") or 0) > 0
        )
    limits = row.get("preopen_price_limits")
    eligibility = row.get("same_session_eligibility")
    venues = eligibility.get("venues") if isinstance(eligibility, dict) else None
    return bool(
        row.get("panel_date")
        and row.get("checkpoint_fingerprint")
        and int(row.get("symbol_count") or 0) > 0
        and isinstance(limits, dict)
        and str(limits.get("trading_date") or "") == session_date
        and int(limits.get("prepared_count") or 0) > 0
        and isinstance(eligibility, dict)
        and str(eligibility.get("target_date") or "") == session_date
        and isinstance(venues, dict)
        and venues
        and all(
            isinstance(venue, dict) and bool(venue.get("covered"))
            for venue in venues.values()
        )
    )


def _preopen_market_final_armed_for_session(
    cfg: LiveMarketConfig, session_date: str
) -> bool:
    try:
        payload = json.loads(_preopen_readiness_path().read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return False
    row = (payload.get("markets") or {}).get(str(cfg.market))
    final_arm = row.get("final_arm") if isinstance(row, dict) else None
    if not isinstance(final_arm, dict):
        return False
    latency = final_arm.get("live_latency")
    latency = latency if isinstance(latency, dict) else {}
    opening_prewarm = final_arm.get("opening_source_prewarm")
    opening_prewarm = (
        opening_prewarm if isinstance(opening_prewarm, dict) else {}
    )
    common_ready = bool(
        final_arm.get("status") == "ready"
        and final_arm.get("run_id") == _BOT_RUN_ID
        and _summary_date_matches(final_arm.get("completed_at"), session_date)
        and type(final_arm.get("panel_cache_epoch")) is int
        and final_arm.get("panel_cache_epoch") == live_panel_cache_epoch()
        and latency.get("panel_cache_hit") is True
        and latency.get("checkpoint_cache_hit") is True
        and latency.get("model_cache_hit") is True
    )
    if bool(getattr(cfg, "overnight_simulation_enabled", False)):
        return bool(
            common_ready
            and final_arm.get("warm_contract") == "overnight_13_20_model_cache"
        )
    from stockagent.live.opening_readiness import opening_transport_proven

    return bool(
        common_ready
        and latency.get("alignment_cache_hit") is True
        and opening_transport_proven(opening_prewarm)
        and opening_prewarm.get("run_id") == _BOT_RUN_ID
    )


def _preopen_readiness_payload() -> dict[str, Any]:
    try:
        return json.loads(_preopen_readiness_path().read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return {}


def _preopen_market_symbol_count(
    cfg: LiveMarketConfig, *, readiness: dict[str, Any] | None = None,
) -> int:
    payload = _preopen_readiness_payload() if readiness is None else readiness
    row = (payload.get("markets") or {}).get(str(cfg.market))
    return int(row.get("symbol_count") or 0) if isinstance(row, dict) else 0


def _publish_preopen_quote_priority(cfg, result, *, parquet_root) -> dict[str, Any]:
    """The existing warmup supplies a private hint, never another inference."""
    observed = datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei"))
    if observed.hour >= 9:
        return {"status": "not_preopen", "measurement_boundary": "acquisition_hint_not_signal_or_fill"}
    rows = getattr(result, "_opening_priority_rows", None)
    if not rows:
        return {"status": "unavailable", "reason": "no_completed_close_preview"}
    from stockagent.live.opening_price_priority import model_identity_from_summary, publish_preopen_priority
    summary = result.summary
    try:
        return publish_preopen_priority(parquet_root=parquet_root,
            session_date=observed.date().isoformat(), market=cfg.market,
            feature_date=str(summary.get("feature_cutoff_date") or summary.get("panel_data_date") or ""),
            rows=rows, prepared_at=observed, model_identity=model_identity_from_summary(summary))
    except (OSError, ValueError, TypeError) as exc:
        # Advisory ordering must not hold up eligibility, warmup or fresh quotes.
        return {"status": "unavailable", "reason": type(exc).__name__}


def _day_trade_opening_quote_symbols(rows: list[dict[str, Any]]) -> list[str]:
    """Return the exact active universe whose opening prices can affect orders."""

    has_alive_contract = any("alive" in row for row in rows)
    selected: list[str] = []
    for row in rows:
        if has_alive_contract and row.get("alive") is not True:
            continue
        symbol = str(row.get("symbol") or "").strip()
        if symbol:
            selected.append(symbol)
    return list(dict.fromkeys(selected))


def _day_trade_opening_fallback_prices(
    rows: list[dict[str, Any]], symbols: list[str]
) -> np.ndarray:
    """Align fallback prices to the exact quote universe, never all weight rows."""

    prices_by_symbol: dict[str, float] = {}
    for row in rows:
        symbol = str(row.get("symbol") or "").strip()
        if not symbol or symbol in prices_by_symbol:
            continue
        price = _float_or_none(row.get("current_price"))
        if price is not None and price > 0.0:
            prices_by_symbol[symbol] = float(price)
    return np.asarray(
        [prices_by_symbol.get(str(symbol), 1.0) for symbol in symbols],
        dtype=np.float64,
    )


def _warm_or_reuse_tw_mis_opening_receipt(
    *,
    parquet_root: str | Path,
    session_date: str,
    force_probe: bool = False,
) -> dict[str, Any]:
    """Prove MIS now, or reuse only a receipt-proven same-session opening."""

    try:
        return {
            **dict(warm_tw_mis_quote_client(force=force_probe)),
            "source": "twse_tpex:mis",
        }
    except Exception:
        receipt = tw_mis_opening_receipt_status(
            parquet_root=parquet_root,
            session_date=session_date,
        )
        if not receipt.get("ready"):
            raise
        print(
            "[preopen] TWSE MIS unavailable; reuse receipt-backed same-session "
            f"opening rows={receipt['row_count']} path={receipt['path']}",
            flush=True,
        )
        return {
            "ready": True,
            "source": "twse_tpex:mis",
            "proof": "receipt_backed_same_session_opening",
            **receipt,
        }


def _warm_tw_opening_sources(*, parquet_root, session_date, force_probe=False):
    """Prove a responding source, not a price or executable book before 09:00."""
    from stockagent.live.opening_price_acquisition import OPENING_FAN_IN, configured_transport_probes
    from stockagent.data.tw_current_trading_universe import official_scope_required, load_preopen_universe
    universe = None
    if official_scope_required(parquet_root):
        # The calendar-aware collector owns HTTP and the writer lease. Never
        # serialize eight warmups behind an independent registry update.
        universe = load_preopen_universe(session_date, final_arm=force_probe)
    probes = configured_transport_probes(mis_probe=lambda: _warm_or_reuse_tw_mis_opening_receipt(parquet_root=parquet_root, session_date=session_date, force_probe=force_probe), force=force_probe)
    result = OPENING_FAN_IN.warm_transports(parquet_root=parquet_root, session_date=session_date, probes=probes, force=force_probe)
    if universe is not None:
        result["official_trading_universe"] = {k: universe[k] for k in ("contract", "fingerprint", "listed_count", "trading_count", "halted_count", "observed_at_taipei")}
    return result


def _preopen_prepare_key(cfg: LiveMarketConfig, now: datetime) -> str | None:
    if _market_schedule_interval_minutes(cfg) is not None:
        return None
    configured_prepare_time = getattr(cfg, "preopen_prepare_time", None)
    if not configured_prepare_time:
        return None
    prepare_minutes = _hhmm_minutes(configured_prepare_time)
    overnight = bool(getattr(cfg, "overnight_simulation_enabled", False))
    decision_minutes = _hhmm_minutes(
        _market_schedule_time(cfg)
        if overnight
        else (getattr(cfg, "open_time", None) or "09:00")
    )
    if prepare_minutes is None or decision_minutes is None:
        return None
    now_minutes = now.hour * 60 + now.minute
    session_open, _session_reason = _scheduled_market_session_day(cfg, now)
    if not session_open:
        return None
    session_date = now.date().isoformat()
    decision_complete = (
        _market_has_generated_signal_for_session(cfg, session_date)
        if overnight
        else _day_trade_schedule_state(cfg, session_date) != "retry"
    )
    if now_minutes >= decision_minutes and decision_complete:
        # After the engine has accepted today's signal, another bot restart
        # must not rebuild the panel/model or re-probe MIS for that market.
        return None
    if prepare_minutes <= now_minutes < decision_minutes:
        final_arm_lead = max(
            1,
            min(
                15,
                _env_int("STOCKAGENT_PREOPEN_FINAL_ARM_LEAD_MINUTES", 15) or 15,
            ),
        )
        base_ready = _preopen_market_ready_for_session(cfg, session_date)
        final_armed = _preopen_market_final_armed_for_session(cfg, session_date)
        if now_minutes >= decision_minutes - final_arm_lead and base_ready:
            late_lead = min(5, final_arm_lead)
            late_window = not overnight and now_minutes >= decision_minutes - late_lead
            arm_phase = ":late:preopen-final-arm" if late_window else ":preopen-final-arm"
            if not final_armed:
                # A successful arm from an older invalidation epoch must not
                # be suppressed by the scheduler's completed-key set.
                return (f"{session_date}:{cfg.market}:epoch-{live_panel_cache_epoch()}"
                        f"{arm_phase}")
            # A proof from 08:45 cannot establish that the final publication's
            # inputs are resident at 09:00. Re-run the exact shared input path
            # once in the last five minutes, not on every scheduler tick. This
            # remains a warmup, never permission to reuse a changed source.
            if late_window:
                try:
                    receipt = _preopen_readiness_payload()["markets"][str(cfg.market)]["final_arm"]
                    completed = datetime.fromisoformat(str(receipt.get("completed_at", "")))
                    recent = (completed.tzinfo is not None
                              and completed <= now
                              and completed.astimezone(now.tzinfo).date() == now.date()
                              and completed.astimezone(now.tzinfo).hour * 60
                                  + completed.astimezone(now.tzinfo).minute >= decision_minutes - late_lead)
                except (KeyError, TypeError, ValueError):
                    recent = False
                if not recent:
                    return (f"{session_date}:{cfg.market}:epoch-{live_panel_cache_epoch()}"
                            ":late:preopen-final-arm")
            # Both phases are complete. Re-running the base phase would replace
            # the market receipt and could erase its final-arm proof.
            return None
        return f"{session_date}:{cfg.market}:preopen"
    exit_limit_minutes = EXIT_LIMIT_TIME.hour * 60 + EXIT_LIMIT_TIME.minute
    if (
        bool(getattr(cfg, "day_trade_simulation_enabled", False))
        and decision_minutes <= now_minutes < exit_limit_minutes
        and not _preopen_market_ready_for_session(cfg, session_date)
    ):
        return f"{session_date}:{cfg.market}:preopen-catch-up"
    return None


def _artifact_backfill_key(cfg: LiveMarketConfig, now: datetime) -> str | None:
    if _market_schedule_interval_minutes(cfg) is not None:
        return None
    backfill_time = _market_artifact_backfill_time(cfg)
    if not backfill_time:
        return None
    session_open, _session_reason = _scheduled_market_session_day(cfg, now)
    if not session_open:
        # Daily market work follows a weekly exchange-session schedule.  In
        # particular, a Friday target must not turn into a Saturday/Sunday
        # retry loop merely because its date is older than the wall clock.
        return None
    target_date = now.date().isoformat()
    try:
        status = _runtime_status_for_display(cfg)
        if not bool(getattr(status.data, "fresh", False)):
            # The pre-signal hook activates an already accepted data release;
            # it is not a downloader.  Wait for the independent data monitor
            # and acceptance pipeline instead of retrying a validation command
            # that cannot make stale data current.
            return None
        target_date = (
            _date_key(status.data.expected_latest_date)
            or _date_key(status.data.last_data_date)
            or target_date
        )
    except Exception:
        # A status error must not disable the scheduler. Keep the wall-date
        # fallback so the task can surface and retry the underlying failure.
        pass
    ready_minutes = _hhmm_minutes(backfill_time)
    now_minutes = now.hour * 60 + now.minute
    if ready_minutes is None:
        return None
    if target_date >= now.date().isoformat() and now_minutes < ready_minutes:
        return None
    return f"{target_date}:{cfg.market}:artifact_backfill"


def _opening_critical_work_pending(observed: datetime | None = None) -> bool:
    """Keep non-opening history jobs off the critical preopen/signal path."""

    for cfg in _market_configs().values():
        if not bool(getattr(cfg, "day_trade_simulation_enabled", False)):
            continue
        tz = ZoneInfo(cfg.timezone or bot.tz.key)
        now = observed.astimezone(tz) if observed is not None else datetime.now(tz)
        session_open, _session_reason = _scheduled_market_session_day(cfg, now)
        if not session_open:
            continue
        prepare_minutes = _startup_gpu_prepare_minutes(cfg)
        open_minutes = _hhmm_minutes(getattr(cfg, "open_time", None) or "09:00")
        now_minutes = now.hour * 60 + now.minute
        if prepare_minutes is None or open_minutes is None:
            continue
        # Reserve the entire final preopen window and the first five minutes,
        # even if readiness completed early.  This preserves hot model/data
        # caches and prevents formal-history inference from racing 09:00.
        if prepare_minutes <= now_minutes < open_minutes + 5:
            return True
        exit_minutes = EXIT_LIMIT_TIME.hour * 60 + EXIT_LIMIT_TIME.minute
        if (
            open_minutes + 5 <= now_minutes < exit_minutes
            and _day_trade_schedule_state(cfg, now.date().isoformat()) == "retry"
        ):
            return True
    return False


def _scheduled_retry_delay_seconds() -> int:
    return max(1, _env_int("STOCKAGENT_SCHEDULED_RETRY_DELAY_SECONDS", 60) or 60)


def _day_trade_confirmation_delay_seconds() -> int:
    return max(
        1,
        _env_int("STOCKAGENT_DAY_TRADE_CONFIRMATION_DELAY_SECONDS", 2) or 2,
    )


def _day_trade_confirmation_timeout_seconds() -> float:
    return max(
        1.0,
        _env_float("STOCKAGENT_DAY_TRADE_CONFIRMATION_TIMEOUT_SECONDS", 5.0),
    )


def _mark_signal_retry(
    retry_after: dict[str, float],
    failure_counts: dict[str, int],
    key: str,
    *,
    day_trade: bool,
) -> float:
    """Use bounded exponential retries without inheriting slow batch cadence."""

    attempts = int(failure_counts.get(key, 0)) + 1
    failure_counts[key] = attempts
    if day_trade:
        base = max(
            0.1,
            _env_float("STOCKAGENT_DAY_TRADE_RETRY_BASE_SECONDS", 0.25),
        )
        delay = min(5.0, base * (2 ** min(attempts - 1, 5)))
    else:
        delay = float(_scheduled_retry_delay_seconds())
    retry_after[key] = time.monotonic() + delay
    return delay


def _clear_signal_retry(
    retry_after: dict[str, float],
    failure_counts: dict[str, int],
    key: str,
) -> None:
    retry_after.pop(key, None)
    failure_counts.pop(key, None)


def _scheduled_retry_allowed(retry_after: dict[str, float], key: str) -> bool:
    return time.monotonic() >= float(retry_after.get(key, 0.0) or 0.0)


def _mark_scheduled_retry(retry_after: dict[str, float], key: str) -> None:
    retry_after[key] = time.monotonic() + float(_scheduled_retry_delay_seconds())


def _clear_scheduled_retry(retry_after: dict[str, float], key: str) -> None:
    retry_after.pop(key, None)


def _artifact_backfill_status_path() -> Path:
    configured = _env(
        "STOCKAGENT_ARTIFACT_BACKFILL_STATUS_PATH",
        str(ARTIFACT_BACKFILL_STATUS_PATH),
    )
    return _resolve_repo_path(configured) or Path(str(configured))


@contextmanager
def _artifact_backfill_status_guard() -> Any:
    """Serialize receipt read/modify/write across bot and maintenance workers."""

    path = _artifact_backfill_status_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_name(f"{path.name}.lock")
    with _ARTIFACT_BACKFILL_STATUS_LOCK:
        with lock_path.open("a+", encoding="utf-8") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _load_artifact_backfill_status() -> dict[str, Any]:
    path = _artifact_backfill_status_path()
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return {"schema_version": 1, "jobs": {}}
    if not isinstance(payload, dict):
        return {"schema_version": 1, "jobs": {}}
    if not isinstance(payload.get("jobs"), dict):
        payload["jobs"] = {}
    return payload


def _write_artifact_backfill_status(payload: dict[str, Any]) -> None:
    path = _artifact_backfill_status_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(
        f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}"
    )
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _record_artifact_maintenance_run(
    status: str,
    *,
    reason: str | None = None,
    attempted: int = 0,
    failures: int = 0,
    deferred: int = 0,
) -> dict[str, Any]:
    """Persist worker state without rewriting per-market success or failure."""

    observed = datetime.now().astimezone()
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        previous = payload.get("maintenance_run")
        previous = dict(previous) if isinstance(previous, dict) else {}
        row = {
            "status": str(status),
            "reason": str(reason) if reason else None,
            "attempted": int(attempted),
            "failures": int(failures),
            "deferred": int(deferred),
            "run_id": _BOT_RUN_ID,
            "updated_at": observed.isoformat(timespec="seconds"),
        }
        if status == "running":
            row["started_at"] = (
                previous["started_at"]
                if previous.get("run_id") == _BOT_RUN_ID
                and previous.get("started_at")
                else observed.isoformat(timespec="seconds")
            )
        elif previous.get("run_id") == _BOT_RUN_ID and previous.get("started_at"):
            row["started_at"] = previous["started_at"]
            row["completed_at"] = observed.isoformat(timespec="seconds")
        else:
            row["completed_at"] = observed.isoformat(timespec="seconds")
        payload["maintenance_run"] = row
        payload["schema_version"] = max(2, int(payload.get("schema_version") or 1))
        payload["updated_at"] = observed.isoformat(timespec="seconds")
        _write_artifact_backfill_status(payload)
    return dict(row)


def _artifact_backfill_retry_delay_seconds(attempt: int) -> float:
    base = max(
        60.0,
        _env_float("STOCKAGENT_ARTIFACT_BACKFILL_RETRY_BASE_SECONDS", 900.0),
    )
    maximum = max(
        base,
        _env_float("STOCKAGENT_ARTIFACT_BACKFILL_RETRY_MAX_SECONDS", 21600.0),
    )
    return min(maximum, base * (2 ** min(max(0, int(attempt) - 1), 8)))


def _artifact_backfill_retry_allowed(
    key: str,
    *,
    now: datetime | None = None,
) -> bool:
    observed = now or datetime.now().astimezone()
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        job = (payload.get("jobs") or {}).get(str(key))
    if not isinstance(job, dict):
        return True
    if job.get("status") == "ready":
        return False
    if job.get("status") == "running" and job.get("run_id") == _BOT_RUN_ID:
        return False
    raw_next_retry = job.get("next_retry_at")
    if not raw_next_retry:
        return True
    try:
        next_retry = datetime.fromisoformat(str(raw_next_retry).replace("Z", "+00:00"))
    except ValueError:
        return True
    if next_retry.tzinfo is None:
        next_retry = next_retry.replace(tzinfo=observed.tzinfo)
    return observed >= next_retry.astimezone(observed.tzinfo)


def _begin_artifact_backfill(key: str, market: str) -> dict[str, Any]:
    observed = datetime.now().astimezone()
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        jobs = payload.setdefault("jobs", {})
        previous = jobs.get(str(key))
        attempt = int(previous.get("attempt") or 0) + 1 if isinstance(previous, dict) else 1
        job = {
            "key": str(key),
            "market": str(market),
            "status": "running",
            "attempt": attempt,
            "run_id": _BOT_RUN_ID,
            "started_at": observed.isoformat(timespec="seconds"),
            "next_retry_at": None,
            "error_type": None,
            "error_message": None,
        }
        if isinstance(previous, dict):
            # Source waits are not failed inference attempts. Preserve real
            # failures across waits without exponentially penalizing them.
            job["failure_attempt"] = int(previous.get(
                "failure_attempt", previous.get("attempt", 0)
                if previous.get("status") == "failed" else 0,
            ) or 0)
            if isinstance(previous.get("last_failure"), dict):
                job["last_failure"] = copy.deepcopy(previous["last_failure"])
            elif previous.get("status") == "failed":
                job["last_failure"] = {
                    name: previous.get(name) for name in
                    ("error_type", "error_message", "completed_at")
                }
        if isinstance(previous, dict) and isinstance(previous.get("prior_ready_receipt"), dict):
            # Keep the disproven ready hint across begin/finish, not just for
            # the short interval between CAS invalidation and serial repair.
            for name in ("prior_ready_receipt", "ready_invalidated_at", "ready_invalidated_by_run_id"):
                if name in previous:
                    job[name] = copy.deepcopy(previous[name])
        jobs[str(key)] = job
        if len(jobs) > 64:
            for stale_key in list(jobs)[:-64]:
                jobs.pop(stale_key, None)
        payload["schema_version"] = max(2, int(payload.get("schema_version") or 1))
        payload["updated_at"] = observed.isoformat(timespec="seconds")
        _write_artifact_backfill_status(payload)
    return dict(job)


def _finish_artifact_backfill(
    key: str,
    market: str,
    *,
    status: str,
    exc: Exception | None = None,
) -> dict[str, Any]:
    observed = datetime.now().astimezone()
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        jobs = payload.setdefault("jobs", {})
        previous = jobs.get(str(key))
        job = dict(previous) if isinstance(previous, dict) else {}
        attempt = max(1, int(job.get("attempt") or 1))
        job.update(
            {
                "key": str(key),
                "market": str(market),
                "status": str(status),
                "attempt": attempt,
                "run_id": _BOT_RUN_ID,
                "completed_at": observed.isoformat(timespec="seconds"),
            }
        )
        if status == "ready":
            job.pop("retry_delay_seconds", None)
            job.pop("error_details", None)
            job["failure_attempt"] = 0
            job.update(
                {
                    "next_retry_at": None,
                    "error_type": None,
                    "error_message": None,
                }
            )
        else:
            if status == "waiting_source" and isinstance(exc, (TWPublicSourceUpdatePending, CapacityDeferred)):
                # The separate retry controller wakes once per minute. Keep a
                # bounded delay without treating writer contention as failure.
                delay = 60.0
                job["error_details"] = dict(exc.details)
            else:
                failures = max(0, int(job.get("failure_attempt") or 0)) + 1
                job["failure_attempt"] = failures
                delay = _artifact_backfill_retry_delay_seconds(failures)
                job.pop("error_details", None)
                job["last_failure"] = {
                    "error_type": type(exc).__name__ if exc is not None else "Error",
                    "error_message": str(exc)[:2000] if exc is not None else "unknown",
                    "completed_at": observed.isoformat(timespec="seconds"),
                }
            job.update(
                {
                    "next_retry_at": (
                        observed + timedelta(seconds=delay)
                    ).isoformat(timespec="seconds"),
                    "retry_delay_seconds": delay,
                    "error_type": type(exc).__name__ if exc is not None else "Error",
                    "error_message": str(exc)[:2000] if exc is not None else "unknown",
                }
            )
        jobs[str(key)] = job
        payload["schema_version"] = max(2, int(payload.get("schema_version") or 1))
        payload["updated_at"] = observed.isoformat(timespec="seconds")
        _write_artifact_backfill_status(payload)
    return dict(job)


def _artifact_backfill_health_summary() -> dict[str, Any]:
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
    jobs = payload.get("jobs") or {}
    latest_by_market: dict[str, dict[str, Any]] = {}
    for row in jobs.values():
        if not isinstance(row, dict):
            continue
        market = str(row.get("market") or "unknown")
        previous = latest_by_market.get(market)
        row_at = str(row.get("completed_at") or row.get("started_at") or "")
        previous_at = (
            str(previous.get("completed_at") or previous.get("started_at") or "")
            if isinstance(previous, dict)
            else ""
        )
        if previous is None or row_at >= previous_at:
            latest_by_market[market] = row
    current = list(latest_by_market.values())
    failures = [row for row in current if row.get("status") == "failed"]
    running = [row for row in current if row.get("status") == "running"]
    waiting = [row for row in current if row.get("status") == "waiting_source"]
    maintenance_run = payload.get("maintenance_run")
    maintenance_run = (
        dict(maintenance_run) if isinstance(maintenance_run, dict) else {}
    )
    worker_status = str(maintenance_run.get("status") or "")
    cache_run = payload.get("signal_cache_maintenance_run")
    cache_run = dict(cache_run) if isinstance(cache_run, dict) else {}
    cache_status = str(cache_run.get("status") or "")
    if failures or "degraded" in {worker_status, cache_status}:
        aggregate_status = "degraded"
    elif running or "running" in {worker_status, cache_status}:
        aggregate_status = "running"
    elif waiting or "waiting_source" in {worker_status, cache_status}:
        aggregate_status = "waiting_source"
    elif "deferred" in {worker_status, cache_status}:
        aggregate_status = "deferred"
    else:
        aggregate_status = "ready"
    return {
        "status": aggregate_status,
        "failed_count": len(failures),
        "failed_markets": sorted(str(row.get("market")) for row in failures),
        "running_count": len(running),
        "market_count": len(current),
        "updated_at": payload.get("updated_at"),
        "worker_status": maintenance_run.get("status"),
        "worker_reason": maintenance_run.get("reason"),
        "worker_updated_at": maintenance_run.get("updated_at"),
        "cache_worker_status": cache_run.get("status"),
        "cache_worker_reason": cache_run.get("reason"),
        "cache_worker_updated_at": cache_run.get("updated_at"),
    }


def _signal_now_job_retry_delay_seconds(attempt: int) -> float:
    base = max(
        15.0,
        _env_float("STOCKAGENT_SIGNAL_NOW_RETRY_BASE_SECONDS", 60.0),
    )
    maximum = max(
        base,
        _env_float("STOCKAGENT_SIGNAL_NOW_RETRY_MAX_SECONDS", 900.0),
    )
    return min(maximum, base * (2 ** min(max(0, int(attempt) - 1), 6)))


def _signal_now_job_data_dates(status: MarketRuntimeStatus) -> tuple[str | None, str | None]:
    data = getattr(status, "data", None)
    expected = _completed_session_target_date(status)
    actual = _date_key(
        getattr(data, "last_data_date", None)
        or getattr(data, "panel_date", None)
    )
    return expected, actual


def _register_signal_now_job(
    key: str,
    *,
    user_id: int,
    cfg: LiveMarketConfig,
    runtime_status: MarketRuntimeStatus,
    requested_price_source: str,
    top_n: int,
    min_abs_delta: float,
    debug: bool,
    force_refresh: bool,
    mode: str,
) -> dict[str, Any]:
    """Persist an interactive job before any background task can be lost."""

    observed = datetime.now().astimezone()
    expected, actual = _signal_now_job_data_dates(runtime_status)
    completed_session = _completed_session_signal_path(cfg, runtime_status)
    waiting_source = bool(
        (completed_session and not _completed_session_publication_ready(runtime_status))
        or (
            not completed_session
            and not bool(getattr(runtime_status.data, "fresh", False))
        )
    )
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        jobs = payload.setdefault("signal_now_jobs", {})
        previous = jobs.get(str(key))
        previous = dict(previous) if isinstance(previous, dict) else {}
        user_ids = {
            int(value)
            for value in previous.get("user_ids", [])
            if str(value).isdigit() and int(value) > 0
        }
        if int(user_id) > 0:
            user_ids.add(int(user_id))
        job = {
            **previous,
            "key": str(key),
            "market": str(cfg.market),
            "target_date": expected or actual,
            "actual_data_date": actual,
            "requested_price_source": str(requested_price_source or "auto"),
            "top_n": int(top_n),
            "min_abs_delta": float(min_abs_delta),
            "debug": bool(debug),
            "force_refresh": bool(force_refresh),
            "mode": _normalize_signal_now_mode(mode),
            "user_ids": sorted(user_ids),
            "status": "waiting_source" if waiting_source else "queued",
            "run_id": _BOT_RUN_ID,
            "updated_at": observed.isoformat(timespec="seconds"),
            "next_retry_at": None,
            "source_event_token": _signal_now_source_event_token(),
            "error_type": None,
            "error_message": None,
            "waiting_reason": (
                str(
                    getattr(runtime_status.data, "reason", None)
                    or (
                        "official_close_publication_pending"
                        if completed_session
                        else "source_not_fresh"
                    )
                )
                if waiting_source
                else None
            ),
        }
        job.setdefault("created_at", observed.isoformat(timespec="seconds"))
        job.setdefault("attempt", 0)
        jobs[str(key)] = job
        if len(jobs) > 64:
            ordered = sorted(
                jobs,
                key=lambda item: str(
                    (jobs.get(item) or {}).get("updated_at")
                    or (jobs.get(item) or {}).get("created_at")
                    or ""
                ),
            )
            for stale_key in ordered[: len(jobs) - 64]:
                jobs.pop(stale_key, None)
        payload["schema_version"] = max(2, int(payload.get("schema_version") or 1))
        payload["updated_at"] = observed.isoformat(timespec="seconds")
        _write_artifact_backfill_status(payload)
    return dict(job)


def _update_signal_now_job(
    key: str,
    *,
    status: str,
    runtime_status: MarketRuntimeStatus | None = None,
    exc: Exception | None = None,
    signal_id: str | None = None,
    delivered_user_ids: set[int] | None = None,
) -> dict[str, Any]:
    observed = datetime.now().astimezone()
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        jobs = payload.setdefault("signal_now_jobs", {})
        previous = jobs.get(str(key))
        job = dict(previous) if isinstance(previous, dict) else {"key": str(key)}
        attempt = int(job.get("attempt") or 0)
        if status == "running" or (
            status == "failed" and job.get("status") != "running"
        ):
            attempt += 1
        job.update(
            {
                "status": str(status),
                "attempt": attempt,
                "run_id": _BOT_RUN_ID,
                "updated_at": observed.isoformat(timespec="seconds"),
            }
        )
        if runtime_status is not None:
            expected, actual = _signal_now_job_data_dates(runtime_status)
            job.update(
                {
                    "target_date": expected or job.get("target_date"),
                    "actual_data_date": actual,
                }
            )
        if status == "waiting_source":
            delay = _signal_now_job_retry_delay_seconds(max(1, attempt))
            waiting_reason = (
                getattr(runtime_status.data, "reason", None)
                if runtime_status is not None
                else None
            )
            job.update(
                {
                    "next_retry_at": (
                        observed + timedelta(seconds=delay)
                    ).isoformat(timespec="seconds"),
                    "retry_delay_seconds": delay,
                    "source_event_token": _signal_now_source_event_token(),
                    "waiting_reason": str(
                        waiting_reason or exc or "source_not_fresh"
                    ),
                    "error_type": None,
                    "error_message": None,
                }
            )
        elif status in {"queued", "running"}:
            job.update(
                {
                    "next_retry_at": None,
                    "source_event_token": _signal_now_source_event_token(),
                    "waiting_reason": None,
                    "error_type": None,
                    "error_message": None,
                }
            )
        elif status == "failed":
            delay = _signal_now_job_retry_delay_seconds(max(1, attempt))
            job.update(
                {
                    "next_retry_at": (
                        observed + timedelta(seconds=delay)
                    ).isoformat(timespec="seconds"),
                    "retry_delay_seconds": delay,
                    "waiting_reason": None,
                    "error_type": type(exc).__name__ if exc is not None else "Error",
                    "error_message": str(exc)[:2000] if exc is not None else "unknown",
                }
            )
        elif status == "ready":
            job.update(
                {
                    "completed_at": observed.isoformat(timespec="seconds"),
                    "next_retry_at": None,
                    "waiting_reason": None,
                    "error_type": None,
                    "error_message": None,
                    "signal_id": signal_id,
                    "delivered_user_ids": sorted(delivered_user_ids or set()),
                }
            )
        jobs[str(key)] = job
        payload["schema_version"] = max(2, int(payload.get("schema_version") or 1))
        payload["updated_at"] = observed.isoformat(timespec="seconds")
        _write_artifact_backfill_status(payload)
    return dict(job)


def _signal_now_job_waiters(key: str) -> set[int]:
    waiters = set(bot._signal_now_background_waiters.get(str(key), set()))
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        row = (payload.get("signal_now_jobs") or {}).get(str(key))
    if isinstance(row, dict):
        waiters.update(
            int(value)
            for value in row.get("user_ids", [])
            if str(value).isdigit() and int(value) > 0
        )
    return waiters


def _signal_now_resumable_jobs(*, now: datetime | None = None) -> list[dict[str, Any]]:
    observed = now or datetime.now().astimezone()
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        rows = list((payload.get("signal_now_jobs") or {}).values())
    pending: list[dict[str, Any]] = []
    for raw in rows:
        if not isinstance(raw, dict):
            continue
        row = dict(raw)
        if row.get("status") not in {"queued", "waiting_source", "running", "failed"}:
            continue
        raw_retry = row.get("next_retry_at")
        if raw_retry:
            try:
                retry_at = datetime.fromisoformat(str(raw_retry).replace("Z", "+00:00"))
            except ValueError:
                retry_at = observed
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=observed.tzinfo)
            if observed < retry_at.astimezone(observed.tzinfo):
                source_changed = bool(
                    row.get("status") == "waiting_source"
                    and row.get("source_event_token")
                    != _signal_now_source_event_token()
                )
                if not source_changed:
                    continue
        pending.append(row)
    return sorted(
        pending,
        key=lambda row: str(row.get("created_at") or row.get("updated_at") or ""),
    )


def _signal_now_job_health_summary() -> dict[str, Any]:
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        rows = [
            row
            for row in (payload.get("signal_now_jobs") or {}).values()
            if isinstance(row, dict)
        ]
    active = [
        row
        for row in rows
        if row.get("status") in {"queued", "waiting_source", "running", "failed"}
    ]
    counts = {
        name: sum(row.get("status") == name for row in active)
        for name in ("queued", "waiting_source", "running", "failed")
    }
    state = (
        "degraded"
        if counts["failed"]
        else "running"
        if counts["running"] or counts["queued"]
        else "waiting_source"
        if counts["waiting_source"]
        else "ready"
    )
    return {
        "status": state,
        "active_count": len(active),
        **{f"{name}_count": count for name, count in counts.items()},
    }


def _interactive_signal_work_pending() -> bool:
    """Give persisted/manual signal work priority over historical maintenance."""

    if any(
        task is not None and not task.done()
        for task in bot._signal_now_background_tasks.values()
    ):
        return True
    return bool(_signal_now_resumable_jobs())


def _signal_now_source_is_pending(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus | None,
    exc: Exception,
) -> bool:
    if (
        status is not None
        and _completed_session_signal_path(cfg, status)
        and not _completed_session_publication_ready(status)
    ):
        return True
    if status is not None and not bool(getattr(status.data, "fresh", False)):
        return True
    text = str(exc).lower()
    if any(
        token in text
        for token in (
            "publication_pending",
            "publication pending",
            "exact-session day-trade eligibility unavailable",
            "publication watcher receipt is not current",
            "older than expected",
        )
    ):
        return True
    if not bool(getattr(cfg, "day_trade_simulation_enabled", False)):
        return False
    receipt_path = (
        ROOT
        / "artifacts"
        / "data_refresh"
        / "tw_public"
        / "opening_activation"
        / "latest.json"
    )
    try:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return False
    failures = receipt.get("failures")
    return bool(
        receipt.get("status") == "failed"
        and isinstance(failures, list)
        and any(
            str(item).startswith(("publication:", "eligibility:"))
            for item in failures
        )
    )


def _resolve_pre_signal_command(command: tuple[str, ...] | list[str]) -> list[str]:
    resolved = [str(item) for item in command]
    if resolved and resolved[0] == PYTHON_EXECUTABLE_SENTINEL:
        resolved[0] = sys.executable
    elif resolved:
        # Frozen code is deliberately read-only and some Python sources have
        # no execute bit. A repository Python entrypoint needs the running
        # interpreter, never chmod on a verified release or a PATH interpreter.
        script = Path(resolved[0])
        if script.suffix == ".py" and script.parts[:1] == ("scripts",) and ".." not in script.parts:
            resolved.insert(0, sys.executable)
    return resolved


def _mode_pre_signal_command(cfg):
    # Markets are live-mounted even in a frozen release. Bind the new CLI in
    # the same code generation as its implementation, not in a shared YAML
    # file that an older process would immediately consume.
    command = _resolve_pre_signal_command(getattr(cfg, "pre_signal_command", ()))
    if (getattr(cfg, "market", None) == "tw_day_trade_multi_basis_22" and "--market" not in command
            and "scripts/activate_tw_public_opening_data.py" in command):
        return [*command, "--market", cfg.market]
    return command


def _pre_signal_success_ttl_seconds() -> float:
    # A shared daily refresh can take longer than inference for one market.  Keep
    # the result long enough for every deployment using the same command to
    # reuse it instead of rebuilding the full TW panel once per market.
    return max(0.0, _env_float("STOCKAGENT_PRE_SIGNAL_SUCCESS_TTL_SECONDS", 3600.0))


def _pre_signal_failure_ttl_seconds() -> float:
    # Publication lag and other fail-closed data results are shared by all
    # deployments using the same command.  Retrying once per market only adds
    # load; retry the shared source at a bounded cadence instead.
    return max(0.0, _env_float("STOCKAGENT_PRE_SIGNAL_FAILURE_TTL_SECONDS", 900.0))


def _epoch_at_read(command, epoch):
    return _opening_source_epoch(ROOT, command) if epoch is _SAMPLE_OPENING_EPOCH else epoch


class _OpeningActivationRetry(BotUserError):
    """The activation failed; the negative cache can suspend redundant dispatch only."""
    def __init__(self, message, command):
        super().__init__(message)
        self.command = tuple(command)


def _updater_error(command, reason):
    return _OpeningActivationRetry(reason, command) if _opening_retry_lane(command) else BotUserError(reason)


_TW_OPEN_STOCK = ("scripts/activate_tw_public_opening_data.py", "--link", "data_tw_public")
_TW_OPEN_PRICE = _TW_OPEN_STOCK + ("--market", "tw_day_trade_multi_basis_22")
_TW_OPEN_PROJECTION = ("scripts/update_tw_day_trade_factorized_live.py", "--phase", "preopen")


def _opening_source_epoch(root, command):
    # The price-only activator accepts either of two 08:30 records. A new
    # latest gate must invalidate the negative cache even before its TTL.
    epoch = _native_opening_source_epoch(root, command)
    if epoch is not None and tuple(command[1:]) == _TW_OPEN_PRICE:
        return epoch + (_opening_parent_generation(root / "artifacts/data_refresh/tw_public/0830/latest.json"),)
    return epoch


@lru_cache(maxsize=16)
def _opening_capacity_blocked(args, day, files):
    """Memoize only a negative fact about specific local file generations."""
    receipts = []
    for path, generation in files:
        with path.open("rb") as handle:
            raw = handle.read(generation[2] + 1)
        if len(raw) != generation[2] or _opening_parent_generation(path) != generation:
            raise ValueError("changing opening source")
        receipts.append(json.loads(raw))
    record = receipts[0]
    if str(record.get("started_at_taipei") or "")[:10] != day:
        return False
    if args == _TW_OPEN_PROJECTION:
        # exact_opening_context requires status=ok, regardless of the
        # projection or company-action generation.
        return record.get("status") == "capacity_deferred"
    if record.get("phase") != "preopen_all" or record.get("status") != "failed":
        return False
    from stockagent.live.tw_opening_source_scope import PRICE_UNUSED
    for failure in record.get("failed_datasets") or ():
        dataset = failure.get("dataset")
        if (not isinstance(dataset, str) or not dataset
                or failure.get("message") != "provider_working_source_capacity_deferred"):
            continue
        if args == _TW_OPEN_STOCK:
            return True
        # A price model may omit a small collector set OR have an exact
        # full 08:30 receipt. Never assume the full lane has failed.
        if dataset not in PRICE_UNUSED and all(
                g.get("status") != "ok" or str(g.get("started_at_taipei") or "")[:10] != day
                for g in receipts[1:]):
            return True
    return False


def _opening_wait_for_capacity(command, key):
    """Suppress repeat child launches only while a mandatory input cannot pass.

    No result is accepted here. Observe new file identities on the next
    scheduler tick. Unknown commands and unreadable inputs use normal retries.
    """
    args = command[1:]
    if (not command or command[0] != sys.executable
            or args not in (_TW_OPEN_STOCK, _TW_OPEN_PRICE, _TW_OPEN_PROJECTION)
            or _pre_signal_failure_ttl_seconds() <= 0):
        return False
    day = datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()
    if not isinstance(key, str) or not key.startswith(day + ":"):
        return False
    root = ROOT / "artifacts/data_refresh/tw_public"
    paths = [root / ("completed_session/latest.json" if args == _TW_OPEN_PROJECTION
                     else "publications/preopen_all/latest.json")]
    if args == _TW_OPEN_PRICE:
        paths.extend((root / "0830/accepted.json", root / "0830/latest.json"))
    files = tuple((p, _opening_parent_generation(p)) for p in paths)
    if any(not g or not 0 < g[2] <= 4_000_000 for _, g in files):
        return False
    try:
        return _opening_capacity_blocked(args, day, files)
    except (OSError, ValueError, AttributeError, TypeError, RecursionError):
        return False


def _opening_activation_waiting(cfg, key):
    writer = bot._scheduled_writer_waits.get(cfg.market)
    if writer is not None:
        if writer[0] == key and _opening_writer_active(writer[1]) is True:
            return True
        bot._scheduled_writer_waits.pop(cfg.market, None)
        if writer[0] == key:
            _clear_signal_retry(bot._scheduled_retry_after, bot._scheduled_failure_counts, key)
    wait = bot._scheduled_activation_waits.get(cfg.market)
    if wait is None:
        return False
    command = tuple(_mode_pre_signal_command(cfg))
    if wait == (key, command) and (
            _opening_wait_for_capacity(command, key) or _recent_pre_signal_failure(command) is not None):
        return True
    bot._scheduled_activation_waits.pop(cfg.market, None)
    if wait[0] == key:
        _clear_signal_retry(bot._scheduled_retry_after, bot._scheduled_failure_counts, key)
    return False


def _recent_pre_signal_success(command: list[str], *, epoch=_SAMPLE_OPENING_EPOCH) -> bool:
    ttl = _pre_signal_success_ttl_seconds()
    if ttl <= 0:
        return False
    key = tuple(command)
    now = time.monotonic()
    epoch = _epoch_at_read(command, epoch)
    with _PRE_SIGNAL_SUCCESS_LOCK:
        completed_at = _PRE_SIGNAL_SUCCESS_AT.get(key)
        if completed_at is None or now - completed_at > ttl or _PRE_SIGNAL_SOURCE_EPOCH.get(key) != epoch:
            _PRE_SIGNAL_SUCCESS_AT.pop(key, None)
            return False
        return True


def _remember_pre_signal_success(command: list[str], *, epoch=_SAMPLE_OPENING_EPOCH) -> None:
    key = tuple(command)
    now = time.monotonic()
    epoch = _epoch_at_read(command, epoch)
    with _PRE_SIGNAL_SUCCESS_LOCK:
        if epoch is not None:
            _PRE_SIGNAL_SOURCE_EPOCH[key] = epoch
        _PRE_SIGNAL_SUCCESS_AT[key] = now
        _PRE_SIGNAL_FAILURE_AT.pop(key, None)
        stale_before = now - max(60.0, _pre_signal_success_ttl_seconds() * 4.0)
        for cached_key, completed_at in list(_PRE_SIGNAL_SUCCESS_AT.items()):
            if completed_at < stale_before:
                _PRE_SIGNAL_SUCCESS_AT.pop(cached_key, None)


def _recent_pre_signal_failure(command: list[str], *, epoch=_SAMPLE_OPENING_EPOCH) -> str | None:
    ttl = _pre_signal_failure_ttl_seconds()
    if ttl > 0 and _opening_retry_lane(command):
        # The general updater's five-second negative TTL predates native
        # generation wakeups. Only unchanged opening inputs wait a minute;
        # real source updates retry on the next existing scheduler tick.
        ttl = 60.0
    if ttl <= 0:
        return None
    key = tuple(command)
    now = time.monotonic()
    epoch = _epoch_at_read(command, epoch)
    with _PRE_SIGNAL_SUCCESS_LOCK:
        cached = _PRE_SIGNAL_FAILURE_AT.get(key)
        if cached is None:
            return None
        completed_at, message = cached
        if now - completed_at >= ttl or _PRE_SIGNAL_SOURCE_EPOCH.get(key) != epoch:
            _PRE_SIGNAL_FAILURE_AT.pop(key, None)
            return None
        return message


def _remember_pre_signal_failure(command: list[str], message: str, *, epoch=_SAMPLE_OPENING_EPOCH) -> None:
    key = tuple(command)
    now = time.monotonic()
    epoch = _epoch_at_read(command, epoch)
    with _PRE_SIGNAL_SUCCESS_LOCK:
        if epoch is not None:
            _PRE_SIGNAL_SOURCE_EPOCH[key] = epoch
        _PRE_SIGNAL_FAILURE_AT[key] = (now, str(message))
        _PRE_SIGNAL_SUCCESS_AT.pop(key, None)
        stale_before = now - max(60.0, _pre_signal_failure_ttl_seconds() * 4.0)
        for cached_key, (completed_at, _) in list(_PRE_SIGNAL_FAILURE_AT.items()):
            if completed_at < stale_before:
                _PRE_SIGNAL_FAILURE_AT.pop(cached_key, None)


def _recent_pre_signal_artifact_failure(
    cfg: LiveMarketConfig, command: list[str]
) -> str | None:
    failure = first_download_failure(
        command=command,
        market=cfg.market,
        market_type=getattr(cfg, "market_type", None),
        resolve_path=_resolve_repo_path,
    )
    if failure is None:
        return None
    path, reason = failure
    try:
        age_seconds = max(0.0, time.time() - path.stat().st_mtime)
    except OSError:
        age_seconds = 0.0
    if age_seconds > _pre_signal_failure_ttl_seconds():
        return None
    return (
        f"`{cfg.market}` recent shared data update is unusable ({reason}); "
        f"summary=`{_display_path(path)}`"
    )


def _tw_data_layer_lock_path(command: list[str]) -> Path | None:
    command_names = {Path(str(item)).name for item in command}
    if command_names.intersection(
        {
            "activate_tw_public_opening_data.py",
            "finalize_tw_public_completed_session.py",
            "refresh_tw_public_live_snapshot.py",
        }
    ):
        configured = command_option(command, "--live-root")
        live_root = Path(configured or "/srv/stockagent-live/data_tw_public")
        if not live_root.is_absolute():
            live_root = ROOT / live_root
        return live_root.parent / ".locks" / "tw-public-refresh.lock"
    if "download_tw_official_data.py" not in command_names:
        return None
    configured = command_option(command, "--lock-file")
    path = Path(configured) if configured else Path("artifacts/data_locks/tw_official_data.lock")
    return path if path.is_absolute() else ROOT / path


def _wait_for_existing_tw_data_update(command: list[str], *, timeout_seconds: int,
                                      defer_opening_writer: bool = False) -> bool:
    """Wait for an actual source writer, not concurrent source readers.

    The canonical TW refresh lock uses shared leases for model reads and an
    exclusive lease for a producer. An exclusive probe mistakes our own
    warmup/prefetch readers for a writer and can make the signal scheduler
    wait on its own process. This is only a probe: it is released immediately
    and the command's normal receipt/source checks still apply afterward.
    """
    lock_path = _tw_data_layer_lock_path(command)
    if lock_path is None:
        return False
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+")
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            if defer_opening_writer:
                # The scheduler already owns a generation-aware writer wakeup.
                # Release the same-command mutex before another market queues.
                raise TWPublicSourceUpdatePending(
                    lock_path.parent.parent / "data_tw_public", lock_path
                ) from exc
            print(
                f"[pre-signal] existing TW data update owns lock={_display_path(lock_path)}; waiting",
                flush=True,
            )
        else:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            return False

        with _PRE_SIGNAL_SOURCE_OPERATIONS.watch_writer_lock(
            command, handle, timeout_seconds=max(1, int(timeout_seconds))
        ) as operation:
            while True:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
                except BlockingIOError:
                    _PRE_SIGNAL_SOURCE_OPERATIONS.observe_blocked(operation)
                    if time.monotonic() >= operation.deadline:
                        raise BotUserError(
                            f"TW data update is still running after {timeout_seconds}s; "
                            f"lock=`{_display_path(lock_path)}`"
                        )
                    time.sleep(1.0)
                    continue
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                if "activate_tw_public_opening_data.py" in {Path(str(x)).name for x in command}:
                    # Releasing a writer is not a scoped (or global) activation ACK.
                    return False
                print("[pre-signal] existing TW data update completed; reusing its outputs", flush=True)
                return True
    finally:
        handle.close()


def _pre_signal_run_lock(command: list[str]) -> threading.Lock:
    key = tuple(command)
    with _PRE_SIGNAL_RUN_LOCKS_LOCK:
        lock = _PRE_SIGNAL_RUN_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PRE_SIGNAL_RUN_LOCKS[key] = lock
        return lock


def _run_pre_signal_command(
    cfg: LiveMarketConfig,
    *,
    bypass_cache: bool = False,
) -> None:
    """Run one shared updater at a time and recheck its cache inside the lock."""

    if not cfg.pre_signal_command:
        return
    command = _mode_pre_signal_command(cfg)
    if getattr(cfg, "day_trade_simulation_enabled", False):
        lane = _opening_retry_lane(command)
        if lane == "projection":
            source = (ROOT / "data_tw_public").resolve()
            lease = source.parent / ".locks/tw-public-refresh.lock"
        elif lane == "stock":
            lease = _tw_data_layer_lock_path(command)
            source = lease.parent.parent / "data_tw_public" if lease is not None else None
        else:
            lease = None
        if lease is not None and _opening_writer_active(lease) is True:
            # Do not queue behind a sibling or start a 600-second child loop.
            # This observation only defers. Unlock always retries native gates.
            raise TWPublicSourceUpdatePending(source, lease)
    with _pre_signal_run_lock(command):
        _run_pre_signal_command_serialized(cfg, bypass_cache=bypass_cache)


def _run_pre_signal_command_serialized(
    cfg: LiveMarketConfig,
    *,
    bypass_cache: bool = False,
) -> None:
    if not cfg.pre_signal_command:
        return
    command = _mode_pre_signal_command(cfg)
    started = datetime.now().astimezone().isoformat(timespec="seconds")
    timeout_seconds = max(1, int(cfg.pre_signal_timeout_seconds))
    epoch = _opening_source_epoch(ROOT, command)
    sample = {"epoch": epoch} if epoch is not None else {}
    if not bypass_cache and _recent_pre_signal_success(command, **sample):
        print(
            f"[pre-signal:{cfg.market}] reuse recent shared data update "
            f"ttl={_pre_signal_success_ttl_seconds():.0f}s",
            flush=True,
        )
        return
    recent_failure = None if bypass_cache else _recent_pre_signal_failure(command, **sample)
    # Legacy download errors have no input-generation identity. A new opening
    # generation must run its native validator rather than reimport the old error.
    if recent_failure is None and not bypass_cache and epoch is None:
        recent_failure = _recent_pre_signal_artifact_failure(cfg, command)
        if recent_failure is not None:
            _remember_pre_signal_failure(command, recent_failure, **sample)
    if recent_failure is not None:
        print(
            f"[pre-signal:{cfg.market}] reuse recent shared data failure "
            f"ttl={_pre_signal_failure_ttl_seconds():.0f}s",
            flush=True,
        )
        raise _updater_error(command, recent_failure)
    immediate = bool(getattr(cfg, "day_trade_simulation_enabled", False)
                     and _opening_retry_lane(command) == "stock")
    if _wait_for_existing_tw_data_update(
        command, timeout_seconds=timeout_seconds,
        **({"defer_opening_writer": True} if immediate else {}),
    ):
        log_path = ROOT / "artifacts" / "discord_bot" / "pre_signal_commands.log"
        try:
            _validate_pre_signal_download_artifacts(cfg, command, log_path)
        except BotUserError as exc:
            _remember_pre_signal_failure(command, str(exc), **sample)
            raise _updater_error(command, str(exc)) from exc
        _remember_pre_signal_success(command, **sample)
        clear_live_panel_memory_cache()
        return
    env = os.environ.copy()
    env.setdefault("PYTHONUNBUFFERED", "1")
    stdout_tail_chunks: list[bytes] = []

    def remember_tail(chunk: bytes) -> None:
        stdout_tail_chunks.append(chunk)
        while sum(len(item) for item in stdout_tail_chunks) > 4000:
            stdout_tail_chunks.pop(0)

    print(f"[pre-signal:{cfg.market}] start command={' '.join(command)} timeout={timeout_seconds}s", flush=True)
    try:
        proc = subprocess.Popen(
            command, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, bufsize=0,
        )
    except (PermissionError, FileNotFoundError) as exc:
        # A deterministic failure to exec happens before the child monitor
        # exists. Share the same short negative cache as a nonzero child exit;
        # otherwise every dependent market retries the identical broken binary.
        message = f"shared pre-signal updater could not start: {type(exc).__name__} (errno={exc.errno})"
        _remember_pre_signal_failure(command, message, **sample)
        raise _updater_error(command, message) from exc

    def stream_output() -> None:
        assert proc.stdout is not None
        try:
            while True:
                chunk = proc.stdout.read(4096)
                if not chunk:
                    break
                remember_tail(chunk)
                sys.stdout.buffer.write(chunk)
                sys.stdout.buffer.flush()
        except Exception as exc:
            _log_exception(f"pre_signal_stream:{cfg.market}", exc)

    stream_thread = threading.Thread(target=stream_output, name=f"pre-signal-{cfg.market}", daemon=True)
    stream_thread.start()
    try:
        with _PRE_SIGNAL_SOURCE_OPERATIONS.watch_process(
            command, proc, timeout_seconds=timeout_seconds
        ):
            returncode = proc.wait(timeout=timeout_seconds)
    except subprocess.TimeoutExpired as exc:
        proc.kill()
        stream_thread.join(timeout=5)
        _log_exception(f"pre_signal_command:{cfg.market}", exc)
        message = (
            f"`{cfg.market}` pre-signal data update timed out after "
            f"{cfg.pre_signal_timeout_seconds}s"
        )
        _remember_pre_signal_failure(command, message, **sample)
        raise _updater_error(command, message)
    stream_thread.join(timeout=5)
    stdout_tail = b"".join(stdout_tail_chunks)[-4000:].decode("utf-8", errors="replace")
    log_path = ROOT / "artifacts" / "discord_bot" / "pre_signal_commands.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "timestamp": started,
                    "market": cfg.market,
                    "command": command,
                    "returncode": returncode,
                    "stdout_tail": stdout_tail,
                    "stderr_tail": "",
                },
                ensure_ascii=False,
            )
            + "\n"
        )
    print(f"[pre-signal:{cfg.market}] done returncode={returncode} log={_display_path(log_path)}", flush=True)
    if returncode != 0:
        detail = _pre_signal_failure_detail(cfg, command, stdout_tail)
        message = (
            f"`{cfg.market}` pre-signal data update failed rc={returncode}; "
            f"{detail} log=`{_display_path(log_path)}`"
        )
        _remember_pre_signal_failure(command, message, **sample)
        raise _updater_error(command, message)
    try:
        _validate_pre_signal_download_artifacts(cfg, command, log_path)
    except BotUserError as exc:
        _remember_pre_signal_failure(command, str(exc), **sample)
        raise _updater_error(command, str(exc)) from exc
    _remember_pre_signal_success(command, **sample)
    clear_live_panel_memory_cache()


def _is_tw_daily_signal_market(cfg: LiveMarketConfig) -> bool:
    if bool(getattr(cfg, "day_trade_simulation_enabled", False)):
        return True
    market_type = str(getattr(cfg, "market_type", "") or "").strip().lower()
    frequency = str(
        getattr(cfg, "history_frequency", "daily") or "daily"
    ).strip().lower()
    return market_type in {"tw", "taiwan"} and frequency in {"", "daily", "day", "1d"}


def _completed_session_signal_path(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
) -> bool:
    """Use official completed-session close data outside the live auction."""

    return bool(
        _is_tw_daily_signal_market(cfg)
        and not bool(getattr(status, "market_open", False))
    )


def _completed_session_target_date(status: MarketRuntimeStatus) -> str | None:
    """Resolve the close session independently from generic source-ready time.

    ``data_ready_time`` deliberately delays ordinary freshness until public
    files are expected to exist.  A manual command immediately after the cash
    close has a stricter contract: it must wait for *today's* accepted close,
    rather than treating yesterday's still-fresh panel as today's result.  On
    weekends/holidays the ordinary expected date remains authoritative.
    """

    data = getattr(status, "data", None)
    expected = _date_key(
        getattr(data, "expected_latest_date", None)
        or getattr(data, "last_data_date", None)
        or getattr(data, "panel_date", None)
    )
    cfg = getattr(status, "cfg", None)
    if not (
        cfg is not None
        and _is_tw_daily_signal_market(cfg)
        and not bool(getattr(status, "market_open", False))
    ):
        return expected
    try:
        now = datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei"))
        close_minutes = _hhmm_minutes(getattr(cfg, "close_time", None))
        is_session, _reason = _scheduled_market_session_day(cfg, now)
    except Exception:
        return expected
    if (
        is_session
        and close_minutes is not None
        and now.hour * 60 + now.minute >= close_minutes
    ):
        return now.date().isoformat()
    return expected


def _run_completed_session_command(
    cfg: LiveMarketConfig,
    *,
    bypass_cache: bool = False,
) -> None:
    command = tuple(getattr(cfg, "completed_session_command", ()) or ())
    if not command:
        return
    completed_cfg = replace(
        cfg,
        pre_signal_command=command,
        pre_signal_timeout_seconds=max(
            1,
            int(getattr(cfg, "completed_session_timeout_seconds", 900) or 900),
        ),
    )
    _run_pre_signal_command(completed_cfg, bypass_cache=bypass_cache)


def _pre_signal_failure_detail(cfg: LiveMarketConfig, command: list[str], stdout_tail: str) -> str:
    asset = command_asset(command)
    output_root = command_option(command, "--output-root")
    if asset and output_root:
        root = _resolve_repo_path(output_root) or Path(output_root)
        for name in ("download_report.csv", "repair_report.csv"):
            path = root / asset / name
            if not path.exists():
                continue
            try:
                with path.open("r", encoding="utf-8", newline="") as handle:
                    for row in csv.DictReader(handle):
                        status = str(row.get("status") or "").strip().lower()
                        message = str(row.get("message") or "").strip()
                        if status == "failed" and message:
                            return f"report=`{_display_path(path)}` reason=`{message[:220]}`;"
            except Exception:
                continue
    failure = first_download_failure(
        command=command,
        market=cfg.market,
        market_type=getattr(cfg, "market_type", None),
        resolve_path=_resolve_repo_path,
    )
    if failure is not None:
        path, reason = failure
        return f"summary=`{_display_path(path)}` reason=`{reason}`;"
    tail = " ".join(str(stdout_tail or "").split())[-220:]
    return f"tail=`{tail}`;" if tail else ""


def _validate_pre_signal_download_artifacts(cfg: LiveMarketConfig, command: list[str], log_path: Path) -> None:
    failure = first_download_failure(
        command=command,
        market=cfg.market,
        market_type=getattr(cfg, "market_type", None),
        resolve_path=_resolve_repo_path,
    )
    if failure is None:
        return
    path, reason = failure
    raise BotUserError(
        f"`{cfg.market}` data update did not produce usable data ({reason}); "
        f"summary=`{_display_path(path)}` log=`{_display_path(log_path)}`"
    )


def _date_key(value: Any) -> str | None:
    text = str(value or "").replace("T", " ").strip()
    if not text or text.lower() in {"none", "null", "nat", "n/a"}:
        return None
    return text[:10] if len(text) >= 10 else text


def _completed_session_receipt_paths() -> tuple[Path, Path]:
    receipt_path = Path(
        _env(
            "STOCKAGENT_TW_COMPLETED_SESSION_RECEIPT",
            "artifacts/data_refresh/tw_public/completed_session/latest.json",
        )
    )
    publication_root = Path(
        _env(
            "STOCKAGENT_TW_PUBLICATION_RECEIPT_ROOT",
            "artifacts/data_refresh/tw_public/publications",
        )
    )
    if not receipt_path.is_absolute():
        receipt_path = ROOT / receipt_path
    if not publication_root.is_absolute():
        publication_root = ROOT / publication_root
    return receipt_path, publication_root


def _signal_now_source_event_token() -> str:
    """Return a cheap token that changes when the canonical close pipeline advances."""

    receipt_path, publication_root = _completed_session_receipt_paths()
    paths = [receipt_path]
    paths.extend(
        publication_root / phase / "latest.json"
        for phase in (
            "close_final",
            "close_revision",
            "close_initial",
            "close_event",
        )
    )
    tokens: list[str] = []
    for path in paths:
        try:
            stat = path.stat()
        except OSError:
            tokens.append(f"{path}:missing")
            continue
        tokens.append(f"{path}:{stat.st_mtime_ns}:{stat.st_size}")
    return "|".join(tokens)


def _completed_session_publication_ready(status: MarketRuntimeStatus) -> bool:
    """Require the official close event before starting expensive derivation."""

    expected = _completed_session_target_date(status)
    if not expected:
        return False
    cfg = getattr(status, "cfg", None)
    rule_root = getattr(cfg, "day_trade_rule_data_dir", None)
    live_root = None
    if rule_root:
        live_root = _resolve_repo_path(rule_root) or Path(str(rule_root))
        try:
            import polars as pl
            from stockagent.data.polars_io import scan_parquet

            close_dates = {
                name: (
                    scan_parquet(live_root / f"{name}.parquet")
                    .select(pl.col("date").cast(pl.Date, strict=False).max())
                    .collect()
                    .item()
                )
                for name in ("twse_daily_ohlcv", "tpex_daily_ohlcv")
            }
        except Exception:
            return False
        if any(
            value is None or value.isoformat() != expected
            for value in close_dates.values()
        ):
            return False
    _receipt_path, publication_root = _completed_session_receipt_paths()
    for phase in ("close_final", "close_revision", "close_initial", "close_event"):
        try:
            publication = json.loads(
                (publication_root / phase / "latest.json").read_text(
                    encoding="utf-8"
                )
            )
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
        if not isinstance(publication, dict):
            continue
        summary = publication.get("download_summary")
        if (
            publication.get("status") == "ok"
            and str(publication.get("started_at_taipei") or "")[:10] == expected
            and isinstance(summary, dict)
            and str(summary.get("end_date") or "")[:10] == expected
            and summary.get("daily_close_ready") is True
            and int(summary.get("blocking_failed_count") or 0) == 0
            and int(summary.get("incomplete_count") or 0) == 0
        ):
            return True
    # A failed aggregate (for example TAIFEX) does not negate independently
    # accepted TWSE and TPEx stock closes. Never bypass the two source ACKs.
    from stockagent.live.tw_completed_session_source import qualified_stock_close_events
    return live_root is not None and qualified_stock_close_events(
        publication_root, expected_date=expected, live_root=live_root, dates_checked=True,
    ) is not None


def _completed_session_receipt_ready(status: MarketRuntimeStatus) -> bool:
    """Require derived close data to acknowledge the newest accepted close phase."""

    expected = _completed_session_target_date(status)
    if not expected:
        return False
    receipt_path, publication_root = _completed_session_receipt_paths()
    try:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return False
    if not isinstance(receipt, dict):
        return False
    newest_phase: str | None = None
    newest_completed_at: str | None = None
    for phase in ("close_final", "close_revision", "close_initial", "close_event"):
        try:
            publication = json.loads(
                (publication_root / phase / "latest.json").read_text(
                    encoding="utf-8"
                )
            )
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
        if not isinstance(publication, dict):
            continue
        summary = publication.get("download_summary")
        if (
            publication.get("status") == "ok"
            and str(publication.get("started_at_taipei") or "")[:10] == expected
            and isinstance(summary, dict)
            and str(summary.get("end_date") or "")[:10] == expected
            and summary.get("daily_close_ready") is True
            and int(summary.get("blocking_failed_count") or 0) == 0
        ):
            newest_phase = phase
            newest_completed_at = str(publication.get("completed_at_taipei") or "")
            break
    if newest_phase is None and receipt.get("source_publication_phase") == "close_event":
        from stockagent.live.tw_completed_session_source import qualified_stock_close_events

        rule_root = getattr(getattr(status, "cfg", None), "day_trade_rule_data_dir", None)
        declared = receipt.get("source_publication_evidence")
        if not rule_root or not isinstance(declared, dict) or not isinstance(receipt.get("live_root"), str):
            return False
        live_root = _resolve_repo_path(rule_root) or Path(str(rule_root))
        try:
            if not live_root.samefile(receipt["live_root"]):
                return False
        except (OSError, ValueError):
            return False
        current = qualified_stock_close_events(publication_root, expected_date=expected, live_root=live_root)
        if current is None or any(declared.get(key) != current[key] for key in (
                "contract", "source_event_receipt", "source_versions", "completed_at_taipei")):
            return False
        newest_phase = "close_event"
        newest_completed_at = current["completed_at_taipei"]
    after = receipt.get("after")
    dates = after.get("dates") if isinstance(after, dict) else None
    return bool(
        newest_phase
        and receipt.get("status") == "ok"
        and receipt.get("expected_date") == expected
        and receipt.get("source_publication_phase") == newest_phase
        and str(receipt.get("source_publication_completed_at_taipei") or "")
        == newest_completed_at
        and isinstance(after, dict)
        and after.get("current") is True
        and isinstance(dates, dict)
        and dates.get("stock_panel") == expected
        and dates.get("public_features") == expected
    )


def _parse_time(value: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value or "").replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=ZoneInfo("UTC"))


def _hhmm_minutes(value: Any) -> int | None:
    text = str(value or "").strip()
    match = re.match(r"^(\d{1,2}):(\d{2})", text)
    if not match:
        return None
    return int(match.group(1)) * 60 + int(match.group(2))


def _should_use_realtime_quote_after_open(cfg: LiveMarketConfig, status: MarketRuntimeStatus) -> bool:
    try:
        now = datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei"))
    except Exception:
        now = datetime.now()
    configured_open = _hhmm_minutes(getattr(cfg, "open_time", None))
    open_minutes = configured_open if configured_open is not None else (9 * 60)
    if now.hour * 60 + now.minute < open_minutes:
        return False
    data = getattr(status, "data", None)
    latest = _date_key(getattr(data, "last_data_date", None) or getattr(data, "panel_date", None))
    expected = _date_key(getattr(data, "expected_latest_date", None))
    today = now.date().isoformat()
    # Calendar-day lag is not session lag: a Friday close remains current on
    # Saturday/Sunday.  The freshness layer owns the exchange calendar, so a
    # post-open real-time fallback is valid only when today is its target.
    return bool(latest and expected == today and latest < expected)


def _realtime_price_source_for_market(cfg: LiveMarketConfig) -> str | None:
    market_type = str(getattr(cfg, "market_type", "") or "").strip().lower()
    if market_type in {"tw", "taiwan"}:
        return "shioaji"
    if market_type in {"us", "usa", "stock", "stocks", "equity", "equities"}:
        return "yahoo"
    return None


def _auto_signal_price_source(cfg: LiveMarketConfig, status: MarketRuntimeStatus, requested: str | None) -> str | None:
    text = str(requested or "").strip().lower()
    completed_tw_session = _completed_session_signal_path(cfg, status)
    if completed_tw_session and text not in {"", "auto", "panel"}:
        market = str(getattr(cfg, "market", None) or "tw")
        raise BotUserError(
            f"`{market}` 休市後只允許已驗收的官方收盤 panel；"
            f"不接受 price_source=`{text}` 的即時或盤中報價。"
        )
    if text and text != "auto":
        return text
    if completed_tw_session:
        return None
    market_type = str(getattr(cfg, "market_type", "") or "").strip().lower()
    frequency = str(getattr(cfg, "history_frequency", "daily") or "daily").strip().lower()
    if market_type in {"crypto", "forex", "fx"} or frequency in {"bar", "intraday", "1m", "15m"}:
        if not status.market_open:
            return None
        return "panel"
    if market_type in {"tw", "taiwan"}:
        if bool(
            getattr(cfg, "day_trade_simulation_enabled", False)
            or getattr(cfg, "overnight_simulation_enabled", False)
        ):
            # The model needs one official same-session opening observation,
            # not a full-universe executable book.  The ``tw`` provider owns a
            # receipt-backed single-flight MIS snapshot shared by all models.
            # The independent paper engine remains the sole Shioaji client on
            # the execution path and observes a causally later best Bid/Ask for
            # the union of actual order candidates.
            return "tw" if bool(getattr(status, "market_open", False)) else None
        return "shioaji" if (bool(getattr(status, "market_open", False)) or _should_use_realtime_quote_after_open(cfg, status)) else None
    realtime_source = _realtime_price_source_for_market(cfg)
    if realtime_source and _should_use_realtime_quote_after_open(cfg, status):
        return realtime_source
    if not status.market_open:
        return None
    return "yahoo"


def _prepare_realtime_signal_sync(
    cfg: LiveMarketConfig,
    *,
    requested_price_source: str | None = "auto",
    force_refresh: bool = False,
    completed_session: bool = False,
) -> tuple[str | None, MarketRuntimeStatus, bool]:
    # Reject an inadmissible resident process before source freshness scans,
    # refresh hooks or panel preparation. The inference owner checks again at
    # execution; this early check never blesses a changed model/cache version.
    loaded_implementation_identity()
    status = _ensure_signal_ready(cfg)
    should_refresh = bool(force_refresh or _market_schedule_interval_minutes(cfg) is not None)
    if should_refresh:
        if completed_session:
            _run_completed_session_command(cfg, bypass_cache=bool(force_refresh))
        else:
            _run_pre_signal_command(cfg)
        _clear_runtime_status_cache()
        status = _runtime_status(cfg)
        if not status.data.fresh:
            _require_fresh_data_for_artifact_generation(cfg, status)
    return _auto_signal_price_source(cfg, status, requested_price_source), status, should_refresh


async def market_autocomplete(
    interaction: discord.Interaction,
    current: str,
) -> list[app_commands.Choice[str]]:
    del interaction
    query = str(current or "").strip().lower()
    choices: list[app_commands.Choice[str]] = []
    for key, cfg in sorted(_market_configs().items()):
        # An enabled data/dashboard mode is not necessarily an executable
        # deployment.  Do not advertise a target that deterministically fails
        # with model_unsupported (for example, tw_cash before promotion).
        if not _market_enabled(cfg) or not _market_has_model(cfg):
            continue
        label = f"{key} - {cfg.label}"
        if query and query not in key.lower() and query not in cfg.label.lower():
            continue
        choices.append(app_commands.Choice(name=label[:100], value=key))
    return choices[:25]


async def signal_market_autocomplete(
    interaction: discord.Interaction,
    current: str,
) -> list[app_commands.Choice[str]]:
    """Expose only deployments maintained by the production signal schedule."""

    del interaction
    query = str(current or "").strip().lower()
    choices: list[app_commands.Choice[str]] = []
    configs = _market_configs()
    for key in _scheduled_markets():
        cfg = configs.get(key)
        if cfg is None or not _market_enabled(cfg) or not _market_has_model(cfg):
            continue
        label = f"{key} - {cfg.label}"
        if query and query not in key.lower() and query not in cfg.label.lower():
            continue
        choices.append(app_commands.Choice(name=label[:100], value=key))
    return choices[:25]


def _signal_kwargs(
    *,
    market: str | None = None,
    price_source: str | None = None,
    top_n: int | None = None,
    min_abs_delta: float | None = None,
    signal_id: str | None = None,
    scheduled: bool = False,
    progress_callback: Any | None = None,
    progress_label: str | None = None,
    include_unconstrained_raw_scores: bool = False,
    day_trade_model_observation: str | None = None,
    tw_latest_quote_cache_seconds: float | None = None,
    tw_latest_quote_force_refresh: bool | None = None,
    prepared_status: MarketRuntimeStatus | None = None,
    write: bool | None = None,
    publish_latest: bool | None = None,
) -> dict:
    cfg = _effective_market_config(_resolve_market(market))
    status = prepared_status or _ensure_signal_ready(cfg, scheduled=scheduled)
    is_day_trade = bool(getattr(cfg, "day_trade_simulation_enabled", False))
    is_overnight = bool(getattr(cfg, "overnight_simulation_enabled", False))
    if is_day_trade or is_overnight:
        # Both adapters start a new model cohort without inheriting the prior
        # signal artifact as a portfolio state.  Recursively producing older
        # signals cannot change this cohort and only delays its critical path.
        backfill_limit = 0
    else:
        configured_backfill = max(
            0,
            int(getattr(cfg, "previous_signal_backfill_limit", 32)),
        )
        backfill_limit = max(
            0,
            _env_int("STOCKAGENT_SIGNAL_BACKFILL_LIMIT", configured_backfill)
            or configured_backfill,
        )
    overrides = {
        "price_source": price_source if price_source and price_source != "auto" else None,
        "top_n": top_n,
        "min_abs_delta": min_abs_delta,
        "signal_id": signal_id,
        "market_notice": _market_notice(status),
        "ensure_previous_signal": not (is_day_trade or is_overnight),
        "previous_signal_backfill_limit": backfill_limit,
        "progress_callback": progress_callback,
        "progress_label": progress_label,
        "include_unconstrained_raw_scores": bool(include_unconstrained_raw_scores),
        "day_trade_model_observation": (
            day_trade_model_observation
            or ("latest_quote" if is_overnight else None)
        ),
        "tw_latest_quote_cache_seconds": tw_latest_quote_cache_seconds,
        "tw_latest_quote_force_refresh": tw_latest_quote_force_refresh,
        "write": write,
        "publish_latest": publish_latest,
    }
    kwargs = cfg.signal_kwargs(**overrides)
    kwargs["use_completed_session_cache"] = bool(
        not scheduled
        and is_day_trade
        and not bool(getattr(status, "market_open", False))
        and str(kwargs.get("price_source") or "").lower() == "panel"
        and bool(getattr(getattr(status, "data", None), "fresh", False))
        and _completed_session_receipt_ready(status)
        and "warm" not in str(progress_label or "")
        and "postclose-arm" not in str(progress_label or "")
    )
    return kwargs


async def _deliver_deferred_response(
    interaction: discord.Interaction,
    content: str,
    *,
    context: str,
    view: discord.ui.View | None = None,
) -> str:
    """Resolve a deferred interaction, with webhook and DM fallbacks.

    ``response.defer(thinking=True)`` creates the interaction's original
    response. Editing it is the shortest path to clear Discord's pending
    spinner. A standalone follow-up does not resolve that original response
    and, when it failed, used to leave /signal_now without a visible result or
    durable delivery evidence.
    """

    payload = str(content or "(empty)")
    failures: list[Exception] = []
    edit_original = getattr(interaction, "edit_original_response", None)
    if callable(edit_original):
        try:
            await edit_original(content=payload, view=view)
            return "original_response"
        except Exception as exc:
            failures.append(exc)
            _log_exception(f"{context}:edit_original_response", exc)

    followup = getattr(interaction, "followup", None)
    followup_send = getattr(followup, "send", None)
    if callable(followup_send):
        try:
            await followup_send(payload, view=view)
            return "followup"
        except Exception as exc:
            failures.append(exc)
            _log_exception(f"{context}:followup", exc)

    user = getattr(interaction, "user", None)
    user_send = getattr(user, "send", None)
    if callable(user_send):
        try:
            # Views carry interaction-token state and are intentionally omitted
            # from the final token-independent delivery path.
            await user_send(payload)
            return "dm_fallback"
        except Exception as exc:
            failures.append(exc)
            _log_exception(f"{context}:dm_fallback", exc)

    if failures:
        raise RuntimeError(
            f"Discord response delivery failed after {len(failures)} attempts"
        ) from failures[-1]
    raise RuntimeError("Discord interaction exposes no response delivery path")


async def _send_command_error(interaction: discord.Interaction, prefix: str, exc: Exception) -> None:
    _log_exception(prefix, exc)
    if isinstance(exc, BotUserError):
        content = str(exc)
    else:
        content = (
            f"{prefix} failed: `{type(exc).__name__}`。"
            f"詳細 traceback 已寫入 `{ERROR_LOG_PATH}`。"
        )
    try:
        await _deliver_deferred_response(
            interaction,
            content,
            context=f"{prefix}:error_response",
        )
    except Exception as send_exc:
        _log_exception(f"{prefix}:error_response_exhausted", send_exc)


class StockAgentBot(discord.Client):
    def __init__(self) -> None:
        intents = discord.Intents.default()
        super().__init__(intents=intents)
        self.tree = app_commands.CommandTree(
            self,
            allowed_installs=app_commands.AppInstallationType(guild=True, user=True),
            allowed_contexts=app_commands.AppCommandContext(
                guild=True,
                dm_channel=True,
                private_channel=True,
            ),
        )
        self.tz = ZoneInfo(_env("STOCKAGENT_TZ", "Asia/Taipei") or "Asia/Taipei")
        self.signal_time = _env("STOCKAGENT_SIGNAL_TIME", "13:15") or "13:15"
        self.channel_id = _env_int("DISCORD_CHANNEL_ID")
        self._last_scheduled_keys: set[str] = set()
        self._last_preopen_prepare_keys: set[str] = set()
        # A slow source/update for one mode must not stop the scheduler from
        # arming other modes. The underlying workers are still single-flight
        # per market, and the existing source/model locks remain authoritative.
        self._preopen_prepare_jobs: dict[str, asyncio.Task[None]] = {}
        self._last_daily_summary_keys: set[str] = set()
        self._last_artifact_backfill_keys: set[str] = set()
        self._scheduled_retry_after: dict[str, float] = {}
        self._scheduled_failure_counts: dict[str, int] = {}
        self._scheduled_activation_waits: dict[str, tuple[str, tuple[str, ...]]] = {}
        self._scheduled_writer_waits: dict[str, tuple[str, Path]] = {}
        self._opening_first_observed_at: dict[str, datetime] = {}
        self._opening_restored_clock_keys: set[str] = set()
        self._scheduled_error_notice_keys: set[str] = set()
        self._preopen_retry_after: dict[str, float] = {}
        self._preopen_failure_counts: dict[str, int] = {}
        self._daily_summary_retry_after: dict[str, float] = {}
        self._artifact_backfill_retry_after: dict[str, float] = {}
        self._model_deployment_last_check: dict[str, float] = {}
        self._signal_now_background_tasks: dict[str, asyncio.Task[None]] = {}
        self._signal_now_background_waiters: dict[str, set[int]] = {}
        self._opening_attempt_started_monotonic: float | None = None
        self._service_heartbeat_last_started: float | None = None
        self._service_heartbeat_timing: dict[str, Any] = {}
        self._opening_attempt_last_progress_monotonic: float | None = None
        self._opening_attempt_progress_message: str | None = None
        self._opening_attempt_market: str | None = None
        self._opening_attempt_hot = False
        self._opening_attempt_stage: str | None = None
        self._opening_attempt_source_operation_id: int | None = None
        self._opening_input_stages: dict[str, dict[str, Any]] = {}
        self._scheduled_input_jobs: dict[str, dict[str, Any]] = {}
        self._scheduled_delivery_task: asyncio.Task[None] | None = None
        self._startup_inference_warmup_complete = False
        self._startup_inference_warmup_terminal = False
        self._startup_inference_warmup_failure_count = 0
        self._startup_inference_warmup_retry_after = 0.0
        self._postclose_fast_arm_keys: set[str] = set()
        self._postclose_fast_completed_keys: set[str] = set()
        self._postclose_fast_cache: dict[str, Any] = {}
        self._postclose_fast_cache_inflight: dict[str, asyncio.Task[Any]] = {}
        self._postclose_fast_cache_batches = 0
        self._postclose_fast_quote_refresh_keys: set[str] = set()
        self._postclose_fast_retry_after: dict[str, float] = {}
        self._postclose_fast_state_date: str | None = None
        self._postclose_fast_market_order: tuple[str, ...] = ()
        self._postclose_fast_market_signature: tuple[str, ...] = ()
        self._intraday_signal_inflight: dict[str, asyncio.Task[Any]] = {}
        self._opening_source_repair_retry_at: dict[str, float] = {}
        self._opening_source_repair_attempts: dict[str, int] = {}
        self._opening_source_dispatch_plan: _OpeningSourceDispatchPlan | None = None
        self._opening_revision_jobs: dict[str, asyncio.Task[Any]] = {}
        self._opening_revision_seen: dict[str, tuple] = {}
        self._opening_revision_retry: dict[str, float] = {}
        self._opening_revision_waits: dict[str, tuple] = {}
        self._futures_preview_next_attempt = 0.0

    async def setup_hook(self) -> None:
        # Market-deadline work starts before Discord REST synchronization.
        # The close loop is a cheap no-op outside its window, so this ordering
        # also preserves the 09:00 scheduler while making an exact-13:30
        # restart choose cache preparation first.
        _rotate_error_log_if_needed()
        restored = await asyncio.to_thread(
            _recover_opening_first_observations,
            datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat(),
        )
        self._opening_first_observed_at.update(restored)
        self._opening_restored_clock_keys.update(restored)
        postclose_fast_arm.start()
        postclose_fast_cache.start()
        scheduled_signal.start()
        service_heartbeat.start()
        notify_systemd(
            "READY=1\nSTATUS=Discord scheduler ready; opening execution is independent of notifications"
        )
        try:
            synced = await asyncio.wait_for(
                self.tree.sync(),
                timeout=max(
                    2.0,
                    _env_float("STOCKAGENT_DISCORD_COMMAND_SYNC_TIMEOUT_SECONDS", 10.0),
                ),
            )
        except Exception as exc:
            # Global command registration is administrative I/O, not part of
            # signal generation. A slow Discord REST call must not prevent the
            # gateway or the already-started local scheduler from progressing.
            _log_exception("discord_command_sync", exc)
            print(
                "global app command sync deferred; local signal scheduler remains active "
                f"error={type(exc).__name__}",
                flush=True,
            )
        else:
            print(
                f"synced {len(synced)} global app commands "
                "installs=guild,user contexts=guild,dm,private_channel",
                flush=True,
            )
        startup_inference_warmup.start()
        offhours_gpu_cache_release.start()
        signal_now_job_resumer.start()
        preopen_prepare.start()
        preopen_reference_signal.start()
        intraday_research_preview.start()
        futures_preopen_reference_signal.start()
        opening_source_repair.start()
        progressive_opening_signal.start()
        daily_summary.start()
        # Full-history maintenance runs in a separate systemd oneshot/cgroup.
        # Keeping it out of this process protects Gateway heartbeats and
        # interactive commands from post-close CPU, memory, and OOM failures.
        model_auto_deployment.start()

    async def on_ready(self) -> None:
        print(f"logged in as {self.user} signal_time={self.signal_time} channel_id={self.channel_id}", flush=True)


bot = StockAgentBot()


@bot.tree.error
async def _on_app_command_error(
    interaction: discord.Interaction,
    error: app_commands.AppCommandError,
) -> None:
    """Make command-dispatch failures visible even before a callback runs."""

    original = getattr(error, "original", error)
    _log_exception("app_command_dispatch", original)
    _record_audit_event(
        f"interaction:{getattr(interaction, 'id', 'unknown')}",
        "dispatch_failed",
        interaction,
        command=str(getattr(getattr(interaction, "command", None), "name", "unknown")),
        error_type=type(original).__name__,
    )
    content = (
        f"Discord 指令處理失敗：`{type(original).__name__}`。"
        "服務已記錄錯誤，請直接重試一次。"
    )
    try:
        if interaction.response.is_done():
            await _deliver_deferred_response(
                interaction,
                content,
                context="app_command_dispatch:error_response",
            )
        else:
            await interaction.response.send_message(content, ephemeral=True)
    except Exception as send_exc:
        _log_exception("app_command_dispatch:error_response_exhausted", send_exc)


def _touch_opening_attempt_progress(message: str, *, market: str | None = None) -> None:
    """Refresh the no-progress watchdog without extending a genuinely idle task."""

    if market is not None:
        stage = bot._opening_input_stages.get(market)
        if stage is not None and stage.get("phase") == "cpu_projection":
            stage.update(last_progress=str(message or "progress"),
                         last_progress_monotonic=time.monotonic())
            return
        if bot._opening_attempt_market != market:
            return
    if bot._opening_attempt_started_monotonic is None:
        return
    bot._opening_attempt_last_progress_monotonic = time.monotonic()
    bot._opening_attempt_progress_message = str(message or "progress")


def _opening_attempt_timeout_seconds(*, hot: bool) -> float:
    """Return a watchdog deadline longer than any bounded opening I/O stage.

    A hot opening attempt can legitimately spend several explicitly bounded
    Shioaji Snapshot batches plus three 8-second MIS fallback waves between
    progress callbacks.  Killing the process inside that interval destroys the
    proven panel/model caches and turns a transient quote delay into a
    multi-minute cold restart.  The environment may lengthen this deadline,
    but it may not make it shorter than the causal work it supervises.
    """

    floor = 60.0 if hot else 180.0
    name = (
        "STOCKAGENT_OPENING_HOT_ATTEMPT_TIMEOUT_SECONDS"
        if hot
        else "STOCKAGENT_OPENING_COLD_ATTEMPT_TIMEOUT_SECONDS"
    )
    return max(floor, _env_float(name, floor))


def _oldest_opening_input_stage(*, now_monotonic: float | None = None) -> dict[str, Any] | None:
    """Read-only watchdog coverage while inputs wait outside the model owner."""
    stages = list(bot._opening_input_stages.values())
    if now_monotonic is not None:
        # A legitimate long source owner must not hide an unrelated stalled
        # quote job behind it. Inspect all overdue input jobs, not only oldest.
        stalled = [row for row in stages
                   if now_monotonic - row.get("last_progress_monotonic", row["started_monotonic"]) > _opening_attempt_timeout_seconds(hot=row["hot"])
                   and _opening_source_operation(now_monotonic, input_stage=row) is None]
        if stalled:
            stages = stalled
    return min(stages, key=lambda row: row.get("last_progress_monotonic", row["started_monotonic"])) if stages else None


def _record_opening_input_progress(stage, event):
    """Observe real input milestones; a waiting poll cannot renew this clock."""
    identity = (str(event.get("message") or ""), event.get("step"), event.get("total"))
    if identity != stage.get("progress_identity"):
        stage.update(progress_identity=identity, last_progress=identity[0],
                     last_progress_monotonic=time.monotonic())


def _record_preopen_catch_up_progress(cfg, event, *, session_date: str) -> None:
    """Attach real prewarm progress only to its matching scheduled input job."""
    market = str(cfg.market)
    stage = bot._opening_input_stages.get(market)
    job = bot._scheduled_input_jobs.get(market)
    if not stage or stage.get("phase") != "preopen_catch_up" or not job:
        return
    row = job.get("row")
    if (not row or row[0] != cfg or row[1] is None
            or row[1].date().isoformat() != session_date):
        return
    _record_opening_input_progress(stage, event)


def _opening_source_operation(now_monotonic: float, *, input_stage=None) -> dict[str, Any] | None:
    """Use actual source liveness only in this market's catch-up phase.

    Shared prewarm/run locks may be owned by another scheduler thread. Resolve
    the same command so its *existing* child's fixed timeout is respected; a
    missing/dead/expired owner does not excuse an idle attempt. Quote and model
    stages always retain their original hot/cold no-progress watchdog.
    """
    phase = input_stage.get("phase") if input_stage else bot._opening_attempt_stage
    market = input_stage.get("market") if input_stage else bot._opening_attempt_market
    started = input_stage.get("started_monotonic") if input_stage else bot._opening_attempt_started_monotonic
    if phase != "preopen_catch_up" or started is None or not market:
        return None
    if input_stage and "source_command" in input_stage:
        command = input_stage["source_command"]
    else:
        cfg = _resolve_market(market)
        command = _mode_pre_signal_command(cfg)
    return _PRE_SIGNAL_SOURCE_OPERATIONS.snapshot(command, now=now_monotonic)


class _ConsoleProgress:
    def __init__(
        self,
        *,
        prefix: str = "discord",
        event_callback: Any | None = None,
        market: str | None = None,
    ) -> None:
        self.prefix = str(prefix or "discord")
        self.started_at = time.perf_counter()
        self.event_callback = event_callback
        self.market = market

    def __call__(self, event: dict[str, Any]) -> None:
        label = str(event.get("label") or self.prefix)
        message = str(event.get("message") or "")
        _touch_opening_attempt_progress(f"{label}: {message}", market=self.market)
        try:
            step = int(event.get("step") or 0)
            total = max(1, int(event.get("total") or 1))
        except Exception:
            step = 0
            total = 1
        step = min(max(step, 0), total)
        width = 28
        filled = int(round(width * step / total))
        bar = "#" * filled + "-" * (width - filled)
        pct = 100.0 * step / total
        elapsed = time.perf_counter() - self.started_at
        print(
            f"[signal-progress] {label} [{bar}] {step:02d}/{total:02d} {pct:6.2f}% "
            f"{elapsed:7.1f}s {message}",
            flush=True,
        )
        if self.event_callback is not None:
            try:
                self.event_callback(dict(event))
            except Exception as exc:
                print(
                    f"[signal-progress-state] status=failed "
                    f"error={type(exc).__name__}: {exc}",
                    flush=True,
                )


def _run_market_signal_sync(**kwargs):
    # A later revision/interactive request for this mode cannot publish ahead
    # of its earlier CPU continuation. Other modes may own the GPU meanwhile.
    key = str(kwargs.get("market") or _default_market()).strip() or _default_market()
    owner = _SIGNAL_MODE_LOCKS.setdefault(key, threading.Lock())
    owner.acquire()
    transferred = False
    try:
        result = _run_market_signal_model_owned(**kwargs)
        if isinstance(result, LiveSignalProjection):
            result.retain_owner(owner.release)
            transferred = True
        return result
    finally:
        if not transferred:
            owner.release()


def _run_market_signal_model_owned(**kwargs):
    timing_sink = kwargs.pop("_timing_sink", None)
    defer_reports = bool(kwargs.pop("_defer_rich_artifacts", False))
    prefetch_prices = bool(kwargs.pop("_prefetch_prices", False))
    prefetched_quote = kwargs.pop("_prefetched_quote", None)
    defer_cpu_projection = bool(kwargs.pop("_defer_cpu_projection", False))
    worker_started = time.perf_counter()
    if _env_bool("STOCKAGENT_BOT_PROGRESS", True) and kwargs.get("progress_callback") is None:
        market = str(kwargs.get("market") or _default_market()).strip() or _default_market()
        label = str(kwargs.get("progress_label") or f"discord:{market}").strip()
        kwargs["progress_callback"] = _ConsoleProgress(prefix=label, market=market)
        kwargs["progress_label"] = label
    resolved_kwargs = _signal_kwargs(**kwargs)
    if defer_cpu_projection:
        resolved_kwargs["_defer_cpu_projection"] = True
    if defer_reports:
        resolved_kwargs["defer_rich_artifacts"] = True
    if isinstance(timing_sink, dict):
        resolved_kwargs["_timing_sink"] = timing_sink
    if prefetch_prices:
        prefetch_started = time.perf_counter()
        if isinstance(timing_sink, dict):
            timing_sink["signal_stage"] = "quote_prefetch_outside_model_lock"
        try:
            resolved_kwargs["_prefetched_quote"] = (
                prefetched_quote if prefetched_quote is not None
                else prefetch_live_signal_prices(**resolved_kwargs)
            )
            if isinstance(timing_sink, dict):
                snapshot = getattr(resolved_kwargs["_prefetched_quote"], "snapshot", None)
                timing_sink["prefetch_quote_transport"] = dict(getattr(snapshot, "transport_timing", None) or {})
        finally:
            if isinstance(timing_sink, dict):
                timing_sink["prefetch_quote_fetch_ms"] = round((time.perf_counter() - prefetch_started) * 1000, 3)
    if isinstance(timing_sink, dict):
        timing_sink["prepare_and_prefetch_ms"] = round((time.perf_counter() - worker_started) * 1000.0, 3)
        resolved_kwargs["_timing_sink"] = timing_sink
    if isinstance(timing_sink, dict):
        timing_sink["ensure_previous_signal"] = bool(
            resolved_kwargs.get("ensure_previous_signal", True)
        )
        timing_sink["previous_signal_backfill_limit"] = int(
            resolved_kwargs.get("previous_signal_backfill_limit", 0) or 0
        )
    lock_requested = time.perf_counter()
    if isinstance(timing_sink, dict):
        timing_sink["model_lock_requested_at"] = (
            datetime.now().astimezone().isoformat(timespec="microseconds")
        )
    with _MODEL_INFERENCE_LOCK.claim(
            owner=("scheduled:" if kwargs.get("scheduled") else "interactive:") + str(kwargs.get("market") or "default"),
            priority=0 if kwargs.get("scheduled") else 1, timing=timing_sink):
        lock_acquired = time.perf_counter()
        if isinstance(timing_sink, dict):
            timing_sink["model_lock_acquired_at"] = (
                datetime.now().astimezone().isoformat(timespec="microseconds")
            )
            timing_sink["model_lock_queue_ms"] = round(
                (lock_acquired - lock_requested) * 1000.0,
                3,
            )
        try:
            # Input preparation is concurrent but initial model dispatch is
            # serialized. Refresh accepted facts after queuing so an initial
            # publication does not immediately need obsolete-input reinference.
            # Provisional generation was already network-free; reuse the same
            # cache-only boundary as revisions, without claiming saved API I/O.
            # the generator still validates the entire current request key.
            quote = resolved_kwargs.get("_prefetched_quote")
            template = getattr(quote, "request_template", None)
            if (prefetch_prices and isinstance(template, dict)
                    and template.get("opening_model_reference_policy") == OPENING_PROVISIONAL_REFERENCE_POLICY):
                age = time.perf_counter() - quote.quote_finished
                if isinstance(timing_sink, dict):
                    timing_sink["prefetch_age_at_model_admission_ms"] = round(age * 1000, 3)
                if age > .05:
                    refreshed = refresh_provisional_opening_prefetch(quote)
                    resolved_kwargs["_prefetched_quote"] = refreshed
                    if isinstance(timing_sink, dict):
                        timing_sink["prefetch_cache_only_refresh_ms"] = refreshed.cache_only_refresh_ms
            return generate_live_signal(**resolved_kwargs)
        finally:
            if resolved_kwargs.get("use_completed_session_cache"):
                _release_completed_inference_cache_owned()
            if isinstance(timing_sink, dict):
                timing_sink["signal_worker_ms"] = round(
                    (time.perf_counter() - worker_started) * 1000.0,
                    3,
                )


async def _run_market_signal(**kwargs):
    return await asyncio.to_thread(_run_market_signal_sync, **kwargs)


def _write_preopen_readiness(
    cfg: LiveMarketConfig,
    *,
    status: str,
    started_at: str,
    elapsed_seconds: float,
    summary: dict[str, Any] | None = None,
    error: str | None = None,
    step: int | None = None,
    total: int | None = None,
    message: str | None = None,
) -> None:
    path = _preopen_readiness_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    with _PREOPEN_READINESS_LOCK:
        try:
            payload = (
                json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
            )
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        markets = payload.get("markets")
        if not isinstance(markets, dict):
            markets = {}
        if payload.get("run_id") != _BOT_RUN_ID:
            session_date = datetime.now(
                ZoneInfo(cfg.timezone or "Asia/Taipei")
            ).date().isoformat()
            markets = {
                str(market): row
                for market, row in markets.items()
                if isinstance(row, dict)
                and row.get("status") == "ready"
                and _summary_date_matches(
                    row.get("completed_at"), session_date
                )
            }
        terminal = str(status) in {"ready", "failed"}
        completed_at = (
            datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei")).isoformat(
                timespec="seconds"
            )
            if terminal
            else None
        )
        existing_row = markets.get(cfg.market)
        existing_row = dict(existing_row) if isinstance(existing_row, dict) else {}
        row = {
            "status": str(status),
            "started_at": started_at,
            "completed_at": completed_at,
            "elapsed_seconds": round(float(elapsed_seconds), 3),
            "step": int(step) if step is not None else None,
            "total": int(total) if total is not None else None,
            "message": message,
            "panel_date": (summary or {}).get("panel_date"),
            "fold_id": (summary or {}).get("fold_id"),
            "checkpoint_fingerprint": (summary or {}).get("checkpoint_fingerprint"),
            "symbol_count": (summary or {}).get("symbol_count"),
            "live_latency": (summary or {}).get("live_latency"),
            "warm_contract": (summary or {}).get("warm_contract"),
            "preopen_price_limits": (summary or {}).get("preopen_price_limits"),
            "opening_quote_priority": (summary or {}).get("opening_quote_priority"),
            "preopen_session_rule_preparation": (summary or {}).get("preopen_session_rule_preparation"),
            "same_session_eligibility": (summary or {}).get(
                "same_session_eligibility"
            ),
            "opening_source_prewarm": (summary or {}).get(
                "opening_source_prewarm"
            ),
            "tw_mis_fallback_prewarm": (summary or {}).get(
                "tw_mis_fallback_prewarm"
            ),
            "error": error,
        }
        existing_final_arm = existing_row.get("final_arm")
        if (
            isinstance(existing_final_arm, dict)
            and existing_final_arm.get("run_id") == _BOT_RUN_ID
        ):
            # A retry/race of the slower base preparation must never destroy a
            # completed current-process final-arm receipt.
            row["final_arm"] = existing_final_arm
        markets[cfg.market] = row
        payload = {
            "schema_version": 2,
            "run_id": _BOT_RUN_ID,
            "run_started_at": _BOT_RUN_STARTED_AT,
            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "markets": markets,
        }
        temporary = path.with_suffix(".json.tmp")
        temporary.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, path)


def _write_preopen_final_arm(
    cfg: LiveMarketConfig,
    *,
    status: str,
    started_at: str,
    elapsed_seconds: float,
    summary: dict[str, Any] | None = None,
    attempts: int = 1,
    error: str | None = None,
) -> None:
    path = _preopen_readiness_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    with _PREOPEN_READINESS_LOCK:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        markets = payload.get("markets")
        if not isinstance(markets, dict):
            markets = {}
        row = markets.get(cfg.market)
        row = dict(row) if isinstance(row, dict) else {}
        terminal = str(status) in {"ready", "failed"}
        completed_at = (
            datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei")).isoformat(
                timespec="seconds"
            )
            if terminal
            else None
        )
        row["final_arm"] = {
            "status": str(status),
            "run_id": _BOT_RUN_ID,
            "started_at": started_at,
            "completed_at": completed_at,
            "elapsed_seconds": round(float(elapsed_seconds), 3),
            "attempts": max(1, int(attempts)),
            "live_latency": (summary or {}).get("live_latency"),
            "warm_contract": (summary or {}).get("warm_contract"),
            "panel_cache_epoch": (summary or {}).get("panel_cache_epoch"),
            "opening_quote_priority": (summary or {}).get("opening_quote_priority"),
            "opening_source_prewarm": (summary or {}).get(
                "opening_source_prewarm"
            ),
            "tw_mis_fallback_prewarm": (summary or {}).get(
                "tw_mis_fallback_prewarm"
            ),
            "error": error,
        }
        markets[cfg.market] = row
        payload.update(
            {
                "schema_version": max(3, int(payload.get("schema_version") or 0)),
                "run_id": _BOT_RUN_ID,
                "run_started_at": _BOT_RUN_STARTED_AT,
                "updated_at": datetime.now().astimezone().isoformat(
                    timespec="seconds"
                ),
                "markets": markets,
            }
        )
        temporary = path.with_suffix(".json.tmp")
        temporary.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, path)


def _startup_inference_warmup_status_path() -> Path:
    configured = _env(
        "STOCKAGENT_STARTUP_INFERENCE_WARMUP_STATUS_PATH",
        str(STARTUP_INFERENCE_WARMUP_STATUS_PATH),
    )
    return _resolve_repo_path(configured) or Path(str(configured))


def _write_startup_inference_warmup_status(
    *,
    status: str,
    started_at: str,
    markets: list[dict[str, Any]],
    error: str | None = None,
    elapsed_seconds: float | None = None,
) -> dict[str, Any]:
    observed = datetime.now().astimezone()
    payload = {
        "schema_version": 1,
        "run_id": _BOT_RUN_ID,
        "run_started_at": _BOT_RUN_STARTED_AT,
        "status": str(status),
        "started_at": str(started_at),
        "updated_at": observed.isoformat(timespec="milliseconds"),
        "completed_at": (
            observed.isoformat(timespec="milliseconds")
            if status in {"ready", "degraded"}
            else None
        ),
        "market_count": len(markets),
        "ready_count": sum(row.get("status") == "ready" for row in markets),
        "elapsed_seconds": (
            round(float(elapsed_seconds), 3)
            if elapsed_seconds is not None
            else None
        ),
        "markets": markets,
        "error": error,
    }
    path = _startup_inference_warmup_status_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(
        f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}"
    )
    with _STARTUP_INFERENCE_WARMUP_STATUS_LOCK:
        temporary.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, path)
    return payload


def _load_startup_inference_warmup_status() -> dict[str, Any]:
    try:
        payload = json.loads(
            _startup_inference_warmup_status_path().read_text(encoding="utf-8")
        )
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        payload = None
    if not isinstance(payload, dict) or payload.get("run_id") != _BOT_RUN_ID:
        return {"status": "pending", "run_id": _BOT_RUN_ID, "markets": [],
                "reason": "no_warmup_receipt_from_current_process", "model_cache_resident_ready": False,
                "admission": "native_session_preparation_or_bounded_recovery_window"}
    return {**payload, "model_cache_resident_ready": bool(bot._startup_inference_warmup_complete)}


def _postclose_fast_cache_status_path() -> Path:
    configured = _env(
        "STOCKAGENT_POSTCLOSE_FAST_CACHE_STATUS_PATH",
        str(POSTCLOSE_FAST_CACHE_STATUS_PATH),
    )
    return _resolve_repo_path(configured) or Path(str(configured))


def _load_postclose_fast_cache_status() -> dict[str, Any]:
    try:
        payload = json.loads(
            _postclose_fast_cache_status_path().read_text(encoding="utf-8")
        )
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return {"status": "pending", "markets": {}}
    if not isinstance(payload, dict):
        return {"status": "pending", "markets": {}}
    if payload.get("run_id") != _BOT_RUN_ID:
        return {
            "status": "pending", "run_id": _BOT_RUN_ID, "markets": {},
            "previous_run_id": payload.get("run_id"),
            "reason": "postclose_cache_not_verified_by_current_owner",
        }
    return payload


def _write_postclose_fast_cache_status(
    cfg: LiveMarketConfig,
    *,
    session_date: str,
    phase: str,
    status: str,
    details: dict[str, Any] | None = None,
    error: BaseException | None = None,
) -> dict[str, Any]:
    """Atomically expose the 13:20 arm and 13:30 cache acceptance states."""

    path = _postclose_fast_cache_status_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    observed = datetime.now().astimezone().isoformat(timespec="milliseconds")
    with _POSTCLOSE_FAST_CACHE_STATUS_LOCK:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, TypeError, ValueError, json.JSONDecodeError):
            payload = {}
        if (
            not isinstance(payload, dict)
            or payload.get("session_date") != session_date
            or payload.get("run_id") != _BOT_RUN_ID
        ):
            payload = {
                "schema_version": 1,
                "run_id": _BOT_RUN_ID,
                "run_started_at": _BOT_RUN_STARTED_AT,
                "session_date": session_date,
                "markets": {},
            }
        markets = payload.setdefault("markets", {})
        row = markets.setdefault(str(cfg.market), {})
        phase_row = {
            "status": str(status),
            "updated_at": observed,
            **(dict(details) if isinstance(details, dict) else {}),
        }
        if error is not None:
            phase_row.update(
                {
                    "error_type": type(error).__name__,
                    "error": str(error)[:1000],
                }
            )
        row[str(phase)] = phase_row
        expected_markets = [
            market
            for market in _scheduled_markets()
            if bool(
                getattr(
                    _resolve_market(market),
                    "day_trade_simulation_enabled",
                    False,
                )
            )
        ]
        cache_ready = sum(
            1
            for market in expected_markets
            if str(
                ((markets.get(market) or {}).get("cache") or {}).get("status")
            )
            == "ready"
        )
        cache_failed = sum(
            1
            for market in expected_markets
            if str(
                ((markets.get(market) or {}).get("cache") or {}).get("status")
            )
            == "failed"
        )
        cache_waiting_source = sum(
            1
            for market in expected_markets
            if str(((markets.get(market) or {}).get("cache") or {}).get("status"))
            == "waiting_source"
        )
        payload.update(
            {
                "updated_at": observed,
                "market_count": len(expected_markets),
                "cache_ready_count": cache_ready,
                "cache_failed_count": cache_failed,
                "cache_waiting_source_count": cache_waiting_source,
                "status": (
                    "ready"
                    if expected_markets and cache_ready == len(expected_markets)
                    else "degraded"
                    if cache_failed
                    else "waiting_source"
                    if cache_waiting_source
                    else "warming"
                ),
            }
        )
        temporary = path.with_name(
            f".{path.name}.tmp.{os.getpid()}.{threading.get_ident()}"
        )
        try:
            temporary.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
                + "\n",
                encoding="utf-8",
            )
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
    return payload


def _write_postclose_fast_cache_status_best_effort(
    cfg: LiveMarketConfig,
    **kwargs: Any,
) -> None:
    try:
        _write_postclose_fast_cache_status(cfg, **kwargs)
    except Exception as exc:
        # The cache is the product; its telemetry must never stop retries.
        _log_exception(f"postclose_fast_status:{cfg.market}", exc)


def _deployment_warmup_window_open() -> bool:
    """A bounded deployment check, never an opening-path or publication bypass."""
    raw = _env("STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL")
    if not raw:
        return False
    try:
        deadline = datetime.fromisoformat(raw)
        if deadline.tzinfo is None:
            return False
        now = datetime.now(ZoneInfo("Asia/Taipei"))
        remaining = (deadline-now).total_seconds()
        minutes = now.hour * 60 + now.minute
        # A bounded, explicitly requested deployment check is also safe after
        # midnight. Keep the entire earliest supported prewarm/opening region
        # fenced; the ordinary session clock and active attempts retain priority.
        offhours = minutes < 7 * 60 or minutes >= 13 * 60 + 40
        return (0 < remaining <= 15*60 and offhours
                and bot._opening_attempt_started_monotonic is None)
    except (TypeError, ValueError):
        return False


def _startup_inference_warmup_must_defer() -> bool:
    """Warm just before preparation, or recover a cold owner after opening.

    Keep the protected opening window and active signal attempt first. After
    that window, a restart must not stay model-cold until tomorrow's preparation.
    Recovery uses the existing no-quote/no-publication warmup under its mutex.
    A committed signal does not make a restarted process's model cache hot.
    """

    warm_window_open = False
    for market in _scheduled_markets():
        cfg = _resolve_market(market)
        if not bool(getattr(cfg, "day_trade_simulation_enabled", False)):
            continue
        now = datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei"))
        session_open, _reason = _scheduled_market_session_day(cfg, now)
        if not session_open:
            continue
        prepare_minutes = _hhmm_minutes(
            getattr(cfg, "preopen_prepare_time", None) or "08:15"
        )
        open_minutes = _hhmm_minutes(
            getattr(cfg, "open_time", None) or _market_schedule_time(cfg)
        )
        if prepare_minutes is None or open_minutes is None:
            continue
        now_minutes = now.hour * 60 + now.minute
        warm_start = _startup_gpu_protection_start_minutes(cfg)
        exact_minutes = now_minutes + now.second / 60 + now.microsecond / 60_000_000
        if warm_start <= exact_minutes < prepare_minutes:
            warm_window_open = True
        if (
            prepare_minutes <= now_minutes <= open_minutes + 5
            and _day_trade_schedule_state(cfg, now.date().isoformat()) == "retry"
        ):
            return True
        if open_minutes + 5 < now_minutes < EXIT_LIMIT_TIME.hour * 60 + EXIT_LIMIT_TIME.minute:
            if bot._opening_attempt_started_monotonic is not None:
                return True
            warm_window_open = True
    return not (warm_window_open or _deployment_warmup_window_open())


def _startup_gpu_prepare_minutes(cfg: LiveMarketConfig) -> int | None:
    raw = str(getattr(cfg, "preopen_prepare_time", None) or "08:15")
    if re.fullmatch(r"(?:[01]?\d|2[0-3]):[0-5]\d", raw) is None:
        return None
    return _hhmm_minutes(raw)


def _startup_gpu_protection_start_minutes(cfg: LiveMarketConfig) -> float:
    """Use the same bounded lead for warmup and resident-model protection.

    The five-mode cold startup measured 15.338 s on penguin. Ten minutes before
    preparation retains the 60/120/240 s retry allowance without reserving GPU
    memory from 07:00. Other hosts can use the explicit, bounded override.
    An unknown preparation clock retains the earlier fail-closed protection.
    """
    prepare = _startup_gpu_prepare_minutes(cfg)
    if prepare is None:
        return 7 * 60
    try:
        lead_seconds = _env_float("STOCKAGENT_STARTUP_WARM_LEAD_SECONDS", 600.0)
    except (TypeError, ValueError):
        lead_seconds = 600.0
    if not math.isfinite(lead_seconds):
        lead_seconds = 600.0
    return prepare - min(75 * 60, max(60.0, lead_seconds)) / 60


def _offhours_gpu_cache_release_allowed() -> bool:
    """Protect prewarm/live work, not an arbitrary 17:00 wall-clock cutoff."""

    if bot._postclose_fast_cache_batches or any(
        not task.done() for task in tuple(bot._postclose_fast_cache_inflight.values())
    ):
        # A model mutex protects one forward, not the gaps between a closing
        # batch's modes. A timed-out caller can also leave its shielded producer
        # running. Protect actual work only, never the whole retry window.
        return False
    if _deployment_warmup_window_open():
        return False
    for market in _scheduled_markets():
        cfg = _resolve_market(market)
        if not bool(getattr(cfg, "day_trade_simulation_enabled", False)):
            # This is a shared model cache, not a TW-only cache. A cash close
            # cannot evict models needed by crypto or another active session.
            if _runtime_status_for_display(cfg).market_open:
                return False
            continue
        now = datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei"))
        session_open, reason = _scheduled_market_session_day(cfg, now)
        calendar_uncertain = any(
            marker in reason for marker in ("missing", "unverified", "conflicting")
        )
        close_minutes = _hhmm_minutes(getattr(cfg, "close_time", None))
        # Unknown schedules retain the former fail-closed boundary. Verified
        # TW cash sessions can release immediately after their close work.
        protected_until = close_minutes if close_minutes is not None else 17 * 60
        if (
            (session_open or calendar_uncertain)
            and _startup_gpu_protection_start_minutes(cfg)
            <= now.hour * 60 + now.minute + now.second / 60 + now.microsecond / 60_000_000
            < protected_until
        ):
            return False
    if _opening_critical_work_pending():
        return False
    return True


def _release_live_cuda_cache_owned() -> bool:
    """Reset the process-hot flag only after the serialized cache was cleared."""
    released = release_idle_live_cuda_cache()
    if released:
        # A completed warmup is historical evidence, not proof that evicted
        # models remain process-hot tomorrow. Permanent failure stays terminal.
        bot._startup_inference_warmup_complete = False
        bot._startup_inference_warmup_failure_count = 0
        bot._startup_inference_warmup_retry_after = 0.0
    return released


def _release_completed_inference_cache_owned() -> bool:
    """Caller holds the model mutex; release failures never hide its result."""
    try:
        if _offhours_gpu_cache_release_allowed():
            return _release_live_cuda_cache_owned()
    except Exception as exc:
        _log_exception("completed_inference_cache_release", exc)
    return False


def _release_offhours_gpu_cache_sync() -> bool:
    if not _offhours_gpu_cache_release_allowed():
        return False
    if not _MODEL_INFERENCE_LOCK.acquire(blocking=False):
        return False
    try:
        # A closing batch may have started after the first eligibility check.
        if not _offhours_gpu_cache_release_allowed():
            return False
        return _release_live_cuda_cache_owned()
    finally:
        _MODEL_INFERENCE_LOCK.release()


def _startup_warmup_failure_is_retryable(exc: BaseException) -> bool:
    """Separate transient runtime failures from immutable contract failures."""

    message = str(exc).casefold()
    permanent_markers = (
        "checkpoint semantic fingerprint mismatch",
        "checkpoint fold mismatch",
        "unsupported checkpoint manifest schema",
        "does not contain model_state_dict",
        "unknown checkpoint validation scope",
    )
    return not any(marker in message for marker in permanent_markers)


def _startup_warmup_retry_delay_seconds(failure_count: int) -> float:
    base = max(
        15.0,
        _env_float("STOCKAGENT_STARTUP_WARM_RETRY_BASE_SECONDS", 60.0),
    )
    maximum = max(
        base,
        _env_float("STOCKAGENT_STARTUP_WARM_RETRY_MAX_SECONDS", 900.0),
    )
    return min(
        maximum,
        base * (2 ** min(max(0, int(failure_count) - 1), 6)),
    )


def _startup_warmup_receipt_retry_delay_seconds(receipt: dict, failure_count: int) -> float:
    failures = [row for row in receipt.get("markets", [])
                if isinstance(row, dict) and row.get("status") == "failed"]
    # A short-lived producer lock is not an expensive failed model build.
    # Retry on the existing 15-second controller, never in a busy spin or by
    # relaxing the source lease. Other failures retain bounded backoff.
    if failures and all(row.get("error_type") == "TWPublicSourceUpdatePending"
                        and row.get("retryable") is True for row in failures):
        return 15.0
    return _startup_warmup_retry_delay_seconds(failure_count)


@contextmanager
def _startup_warmup_source_epochs():
    """One stable read epoch per actual source across the complete warm batch.

    Nested canonical panel readers share this lease's bounded scan results.
    It ends with the batch, not a directory-mtime or TTL cache. Separate source
    failures remain per-mode; an unrelated root can still warm successfully.
    """
    with ExitStack() as leases:
        accepted, failed = set(), {}

        def admit(config_path):
            config = _load_experiment_config_cached(str(_resolve_repo_path(config_path) or Path(config_path)))
            parquet_root = Path(config.data.parquet_root).resolve()
            root = str(parquet_root.parent)
            if root in failed:
                raise failed[root]
            if root in accepted:
                return True
            try:
                leases.enter_context(live_tw_public_source_read_guard(parquet_root, share_generation=True))
            except Exception as exc:
                failed[root] = exc
                raise
            accepted.add(root)
            return False

        yield admit


def _warm_startup_inference_sync() -> dict[str, Any]:
    """Warm panel, checkpoint, normalized input, and GPU model without I/O quotes."""

    started = time.perf_counter()
    started_at = datetime.now().astimezone().isoformat(timespec="milliseconds")
    rows: list[dict[str, Any]] = []
    markets = [
        market
        for market in _scheduled_markets()
        if bool(
            getattr(
                _resolve_market(market),
                "day_trade_simulation_enabled",
                False,
            )
        )
    ]
    markets.sort(
        key=lambda market: (
            -_preopen_market_symbol_count(_resolve_market(market)),
            market,
        )
    )
    _write_startup_inference_warmup_status(
        status="running",
        started_at=started_at,
        markets=rows,
    )
    with _startup_warmup_source_epochs() as admit_source:
        _warm_startup_markets(markets, rows, started_at, admit_source)
    ready = bool(rows) and all(row.get("status") == "ready" for row in rows)
    return _write_startup_inference_warmup_status(
        status="ready" if ready else "degraded",
        started_at=started_at,
        markets=rows,
        elapsed_seconds=time.perf_counter() - started,
        error=(
            None
            if ready
            else "one or more configured day-trade inference modes failed to warm"
        ),
    )


def _warm_startup_markets(markets, rows, started_at, admit_source) -> None:
    for market in markets:
        market_started = time.perf_counter()
        try:
            device = getattr(_resolve_market(market), "device", None)
            delayed = _NATIVE_CUDA_RETRY.waiting(device)
            if delayed:
                rows.append({"market": market, "status": "waiting_device", "model_executed": False,
                             "retryable": True, **delayed})
                continue
            kwargs = _signal_kwargs(
                market=market,
                price_source="panel",
                scheduled=True,
                progress_label=f"startup-warm:{market}",
            )
            kwargs.update(
                write=False,
                ensure_previous_signal=False,
                previous_signal_backfill_limit=0,
            )
            source_epoch_reused = admit_source(kwargs["config_path"])
            with _MODEL_INFERENCE_LOCK.claim(owner="startup-warm:" + market, priority=3):
                try:
                    result = generate_live_signal(**kwargs)
                except RuntimeError as exc:
                    _NATIVE_CUDA_RETRY.failed(device, exc, market)
                    raise
            latency = dict(result.summary.get("live_latency") or {})
            rows.append(
                {
                    "market": market,
                    "status": "ready",
                    "elapsed_seconds": round(
                        time.perf_counter() - market_started,
                        3,
                    ),
                    "panel_date": result.summary.get("panel_date"),
                    "fold_id": result.summary.get("fold_id"),
                    "checkpoint_fingerprint": result.summary.get(
                        "checkpoint_fingerprint"
                    ),
                    "symbol_count": result.summary.get("symbol_count"),
                    "live_latency": latency,
                    "source_epoch_reused": source_epoch_reused,
                }
            )
        except Exception as exc:
            _log_exception(f"startup_inference_warmup:{market}", exc)
            rows.append(
                {
                    "market": market,
                    "status": "failed",
                    "elapsed_seconds": round(
                        time.perf_counter() - market_started,
                        3,
                    ),
                    "error_type": type(exc).__name__,
                    "error": str(exc)[:2000],
                    "retryable": _startup_warmup_failure_is_retryable(exc),
                }
            )
        _write_startup_inference_warmup_status(
            status="running",
            started_at=started_at,
            markets=rows,
        )


class _PreopenBackgroundOpeningPriority(RuntimeError):
    """A background warmup must yield the model owner to the live opening."""


def _preopen_background_yields_to_open(cfg: LiveMarketConfig, now: datetime) -> bool:
    if not bool(getattr(cfg, "day_trade_simulation_enabled", False)):
        return False
    gate = _opening_gate_at(cfg, now.date().isoformat())
    # The scheduled opening path owns required catch-up in this window. This
    # is admission priority, not a CPU/GPU limit or a fabricated ready state.
    return gate <= now < gate + timedelta(minutes=5)


@contextmanager
def _preopen_model_lock(cfg: LiveMarketConfig):
    """Do not queue background warmups ahead of live opening inference."""
    if not getattr(_PREOPEN_BACKGROUND_CONTEXT, "active", False):
        with _MODEL_INFERENCE_LOCK.claim(owner="input-prewarm:" + cfg.market, priority=1):
            yield
        return
    zone = ZoneInfo(cfg.timezone or "Asia/Taipei")
    while True:
        if _preopen_background_yields_to_open(cfg, datetime.now(zone)):
            raise _PreopenBackgroundOpeningPriority("background preopen yielded to scheduled opening")
        if not _MODEL_INFERENCE_LOCK.acquire(timeout=0.1, owner="background-prewarm:" + cfg.market, priority=3):
            continue
        try:
            # The gate may have passed while acquiring an uncontended lock.
            if _preopen_background_yields_to_open(cfg, datetime.now(zone)):
                raise _PreopenBackgroundOpeningPriority("background preopen yielded to scheduled opening")
            yield
        finally:
            _MODEL_INFERENCE_LOCK.release()
        return


def _prewarm_market_signal_sync(cfg: LiveMarketConfig) -> LiveSignalResult:
    """Single-flight one market/session prewarm across scheduler task loops."""

    # A process with changed live dependencies cannot use the result anyway.
    # Do not launch an uncancellable source builder or return an old warm
    # result before checking that existing admission still describes it.
    loaded_implementation_identity()
    timezone_name = cfg.timezone or "Asia/Taipei"
    session_date = datetime.now(ZoneInfo(timezone_name)).date().isoformat()
    key = (str(cfg.market), session_date)
    with _PREWARM_RUN_LOCKS_LOCK:
        lock = _PREWARM_RUN_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PREWARM_RUN_LOCKS[key] = lock
    with lock:
        cached = _PREWARM_RESULTS.get(key)
        if cached is not None:
            return cached
        result = _prewarm_market_signal_serialized(cfg)
        _PREWARM_RESULTS[key] = result
        with _PREWARM_RUN_LOCKS_LOCK:
            for stale_key in list(_PREWARM_RUN_LOCKS):
                if stale_key[1] != session_date:
                    _PREWARM_RUN_LOCKS.pop(stale_key, None)
                    _PREWARM_RESULTS.pop(stale_key, None)
        return result


def _prewarm_market_signal_serialized(cfg: LiveMarketConfig) -> LiveSignalResult:
    started = time.perf_counter()
    started_at = datetime.now(
        ZoneInfo(cfg.timezone or "Asia/Taipei")
    ).isoformat(timespec="seconds")
    progress_total = 24

    def update_progress(step: int, message: str) -> None:
        _touch_opening_attempt_progress(f"preopen:{cfg.market}: {message}")
        _record_preopen_catch_up_progress(
            cfg, {"message": message, "step": step, "total": progress_total},
            session_date=started_at[:10],
        )
        _write_preopen_readiness(
            cfg,
            status="running",
            started_at=started_at,
            elapsed_seconds=time.perf_counter() - started,
            step=step,
            total=progress_total,
            message=message,
        )

    try:
        update_progress(1, "refresh public snapshot")
        _run_pre_signal_command(cfg)
        update_progress(2, "public snapshot ready")
        _clear_runtime_status_cache()
        status = _runtime_status(cfg)
        if not status.data.fresh:
            _require_fresh_data_for_artifact_generation(cfg, status)
        if bool(getattr(cfg, "overnight_simulation_enabled", False)):
            # The 13:20 adapter needs the completed panel, checkpoint, model,
            # and CUDA kernels hot.  Same-session day-trade eligibility and
            # the 09:00 MIS opening receipt are unrelated to a close-auction
            # decision and must not delay or falsely gate this product.
            update_progress(3, "overnight panel and checkpoint ready")

            def overnight_signal_progress(event: dict[str, Any]) -> None:
                raw_step = max(0, int(event.get("step") or 0))
                update_progress(
                    min(progress_total - 1, raw_step + 3),
                    str(event.get("message") or "overnight model warmup"),
                )

            kwargs = _signal_kwargs(
                market=cfg.market,
                price_source="panel",
                scheduled=True,
                write=False,
                progress_callback=_ConsoleProgress(
                    prefix=f"preclose:{cfg.market}",
                    event_callback=overnight_signal_progress,
                ),
                progress_label=f"preclose:{cfg.market}",
                # This pass is cache preparation only.  The immutable signal
                # still uses the latest-quote observation at 13:20.
                day_trade_model_observation="session_open",
            )
            kwargs.update(
                write=False,
                ensure_previous_signal=False,
                previous_signal_backfill_limit=0,
            )
            with _preopen_model_lock(cfg):
                result = generate_live_signal(**kwargs)
            result.summary["warm_contract"] = "overnight_13_20_model_cache"
            update_progress(progress_total, "overnight model cache ready")
            _write_preopen_readiness(
                cfg,
                status="ready",
                started_at=started_at,
                elapsed_seconds=time.perf_counter() - started,
                summary=result.summary,
                step=progress_total,
                total=progress_total,
                message="ready",
            )
            return result
        # Previous live-weight history is reporting state for tw_day_trade;
        # reconcile it before the opening gate, never on the 09:00 hot path.
        _sync_latest_live_weights_to_market_artifact(cfg)
        update_progress(3, "runtime data fresh")
        experiment = load_config(cfg.config_path)
        observed = datetime.now(
            ZoneInfo(getattr(cfg, "timezone", None) or "Asia/Taipei")
        )
        rule_data_dir = resolve_day_trade_rule_data_dir(
            cfg.day_trade_rule_data_dir,
            parquet_root=Path(experiment.data.parquet_root),
            repo_root=ROOT,
        )
        eligibility_coverage = require_exact_session_eligibility(
            rule_data_dir=rule_data_dir,
            parquet_root=Path(experiment.data.parquet_root),
            trading_date=observed.date(),
        )
        same_session_eligibility = {
            "target_date": observed.date().isoformat(),
            "rule_data_dir": str(rule_data_dir),
            "venues": eligibility_coverage,
        }
        update_progress(4, "same-session eligibility ready")
        # Prime the official whole-market opening source here. The independent
        # execution process separately owns and prewarms the sole Shioaji
        # session used for the later candidate-only best Bid/Ask observation.
        opening_source_prewarm = _warm_tw_opening_sources(
            parquet_root=experiment.data.parquet_root,
            session_date=observed.date().isoformat(),
        )
        opening_source_prewarm["run_id"] = _BOT_RUN_ID
        update_progress(5, "TW opening source checked")

        def signal_progress(event: dict[str, Any]) -> None:
            raw_step = max(0, int(event.get("step") or 0))
            update_progress(
                min(progress_total - 1, raw_step + 5),
                str(event.get("message") or "signal generation"),
            )

        kwargs = _signal_kwargs(
            market=cfg.market,
            price_source="panel",
            scheduled=True,
            write=False,
            progress_callback=_ConsoleProgress(
                prefix=f"preopen:{cfg.market}",
                event_callback=signal_progress,
            ),
            progress_label=f"preopen:{cfg.market}",
        )
        kwargs.update(
            write=False,
            ensure_previous_signal=False,
            previous_signal_backfill_limit=0,
            preopen_quote_priority=observed.hour < 9,
        )
        with _preopen_model_lock(cfg):
            result = generate_live_signal(**kwargs)
        symbols = _day_trade_opening_quote_symbols(result.weights_rows)
        result.summary["opening_quote_priority"] = _publish_preopen_quote_priority(
            cfg, result, parquet_root=experiment.data.parquet_root)
        result.summary["opening_source_prewarm"] = opening_source_prewarm
        # Compatibility alias for readers deployed before MIS became the
        # primary model-observation source.  It carries identical truthful
        # evidence and can be removed after all readers migrate.
        result.summary["tw_mis_fallback_prewarm"] = opening_source_prewarm
        update_progress(23, "opening source and model cache ready")
        fallback = _day_trade_opening_fallback_prices(
            result.weights_rows, symbols
        )
        result.summary["preopen_price_limits"] = prepare_tw_price_limit_snapshot(
            symbols,
            fallback,
            parquet_root=experiment.data.parquet_root,
            trading_date=datetime.now(
                ZoneInfo(cfg.timezone or "Asia/Taipei")
            ).date().isoformat(),
        )
        result.summary["same_session_eligibility"] = same_session_eligibility
        update_progress(progress_total, "price limits ready")
        _write_preopen_readiness(
            cfg,
            status="ready",
            started_at=started_at,
            elapsed_seconds=time.perf_counter() - started,
            summary=result.summary,
            step=progress_total,
            total=progress_total,
            message="ready",
        )
        return result
    except Exception as exc:
        _write_preopen_readiness(
            cfg,
            status="failed",
            started_at=started_at,
            elapsed_seconds=time.perf_counter() - started,
            error=f"{type(exc).__name__}: {exc}",
            step=progress_total,
            total=progress_total,
            message="failed",
        )
        raise


def _final_arm_market_signal_sync(cfg: LiveMarketConfig) -> LiveSignalResult:
    """Prove panel/checkpoint/GPU caches immediately before the decision."""

    timezone_name = cfg.timezone or "Asia/Taipei"
    observed = datetime.now(ZoneInfo(timezone_name))
    session_date = observed.date().isoformat()
    if not _preopen_market_ready_for_session(cfg, session_date):
        return _prewarm_market_signal_sync(cfg)
    started = time.perf_counter()
    started_at = observed.isoformat(timespec="seconds")
    attempts = 0
    try:
        experiment = load_config(cfg.config_path)
        overnight = bool(getattr(cfg, "overnight_simulation_enabled", False))
        opening_source_prewarm: dict[str, Any] = {}
        if not overnight:
            opening_source_prewarm = _warm_tw_opening_sources(
                parquet_root=experiment.data.parquet_root,
                session_date=session_date,
                force_probe=True,
            )
            opening_source_prewarm["run_id"] = _BOT_RUN_ID
            _sync_latest_live_weights_to_market_artifact(cfg)

        arm_cache_epoch = live_panel_cache_epoch()

        def run_once() -> LiveSignalResult:
            nonlocal attempts
            attempts += 1
            kwargs = _signal_kwargs(
                market=cfg.market,
                price_source="panel",
                scheduled=True,
                write=False,
                progress_label=f"final-arm:{cfg.market}",
                day_trade_model_observation=(
                    "session_open" if overnight else None
                ),
            )
            kwargs.update(
                write=False,
                ensure_previous_signal=False,
                previous_signal_backfill_limit=0,
                preopen_quote_priority=not overnight and observed.hour < 9,
            )
            with _preopen_model_lock(cfg):
                return generate_live_signal(**kwargs)

        result = run_once()
        latency = dict(result.summary.get("live_latency") or {})
        cache_keys = (
            "panel_cache_hit",
            "checkpoint_cache_hit",
            "model_cache_hit",
        ) + (() if overnight else ("alignment_cache_hit",))
        if not all(latency.get(key) is True for key in cache_keys):
            # A cold first pass is allowed before the deadline; the second pass
            # is the evidence that 09:00 will not pay that cost again.
            result = run_once()
            latency = dict(result.summary.get("live_latency") or {})
        missing = [key for key in cache_keys if latency.get(key) is not True]
        if missing:
            raise RuntimeError(f"preopen final arm cache proof failed: {missing}")
        if live_panel_cache_epoch() != arm_cache_epoch:
            raise RuntimeError("preopen final arm invalidated during cache proof")
        result.summary["panel_cache_epoch"] = arm_cache_epoch
        if overnight:
            result.summary["warm_contract"] = "overnight_13_20_model_cache"
        else:
            result.summary["opening_source_prewarm"] = opening_source_prewarm
            result.summary["tw_mis_fallback_prewarm"] = opening_source_prewarm
            result.summary["opening_quote_priority"] = _publish_preopen_quote_priority(
                cfg, result, parquet_root=experiment.data.parquet_root)
        _write_preopen_final_arm(
            cfg,
            status="ready",
            started_at=started_at,
            elapsed_seconds=time.perf_counter() - started,
            summary=result.summary,
            attempts=attempts,
        )
        return result
    except Exception as exc:
        _write_preopen_final_arm(
            cfg,
            status="failed",
            started_at=started_at,
            elapsed_seconds=time.perf_counter() - started,
            attempts=max(1, attempts),
            error=f"{type(exc).__name__}: {exc}",
        )
        raise


def _split_content_pages(content: str, *, max_chars: int = 1850) -> list[str]:
    text = str(content or "")
    if len(text) <= max_chars:
        return [text or "(empty)"]
    pages: list[str] = []
    current: list[str] = []
    current_len = 0
    for raw_line in text.splitlines():
        line = raw_line if len(raw_line) <= max_chars else raw_line[: max_chars - 3] + "..."
        extra = len(line) + (1 if current else 0)
        if current and current_len + extra > max_chars:
            pages.append("\n".join(current))
            current = []
            current_len = 0
        current.append(line)
        current_len += len(line) + (1 if current_len else 0)
    if current:
        pages.append("\n".join(current))
    return pages or ["(empty)"]


async def _send_long_response(interaction: discord.Interaction, content: str) -> None:
    await _send_paginated_response(interaction, _split_content_pages(content))


async def _send_signal_response(
    interaction: discord.Interaction,
    content: str,
    signal_id: str,
    market: str,
) -> str:
    view = SignalReviewView(signal_id=signal_id, market=market)
    return await _deliver_deferred_response(
        interaction,
        content if len(content) <= 1900 else content[:1900],
        context=f"signal_now:{market}:{signal_id}",
        view=view,
    )


def _symbol_label(row: dict) -> str:
    symbol = str(row.get("symbol", "") or "").strip()
    name = str(row.get("name", "") or "").strip()
    if name:
        return f"`{symbol}` {name}"
    return f"`{symbol}`"


def _position_status_label(row: dict[str, Any]) -> str:
    status = str(row.get("position_status") or "").strip().lower()
    if status == "locked_untradable":
        return "不可交易，已視為前一可交易日清算"
    if status == "untradable":
        return "不可交易"
    if status == "model_flattened_by_constraints":
        return "模型權重被交易限制歸零"
    constraint = str(row.get("constraint") or "").strip().lower()
    if constraint == "not_tradable":
        return "不可交易"
    if constraint == "buy_blocked":
        return "買進受限"
    if constraint == "sell_blocked":
        return "賣出受限"
    return ""


def _float_or_none(value: Any) -> float | None:
    try:
        number = float(value)
    except Exception:
        return None
    if not math.isfinite(number):
        return None
    return number


def _pct(value: Any, digits: int = 2) -> str:
    number = _float_or_none(value)
    if number is None:
        return "n/a"
    return f"{number * 100:.{digits}f}%"


def _signed_pct(value: Any, digits: int = 2) -> str:
    number = _float_or_none(value)
    if number is None:
        return "n/a"
    return f"{number * 100:+.{digits}f}%"


def _signed_pct_zero_plain(value: Any, digits: int = 2) -> str:
    number = _float_or_none(value)
    if number is None:
        return "n/a"
    if abs(number) < 0.5 * (10 ** (-(digits + 2))):
        return f"{0.0:.{digits}f}%"
    return f"{number * 100:+.{digits}f}%"


def _num(value: Any, digits: int = 3) -> str:
    number = _float_or_none(value)
    if number is None:
        return "n/a"
    return f"{number:.{digits}f}"


def _signed_num(value: Any, digits: int = 3) -> str:
    number = _float_or_none(value)
    if number is None:
        return "n/a"
    return f"{number:+.{digits}f}"


def _money(value: Any, digits: int = 0) -> str:
    number = _float_or_none(value)
    if number is None:
        return "n/a"
    return f"{number:,.{digits}f}"


def _signed_money(value: Any, digits: int = 0) -> str:
    number = _float_or_none(value)
    if number is None:
        return "n/a"
    return f"{number:+,.{digits}f}"


def _price(value: Any) -> str:
    number = _float_or_none(value)
    if number is None:
        return "n/a"
    return f"{number:.2f}"


def _page_size(
    value: int | None,
    *,
    min_rows: int = MIN_DISCORD_ROWS,
    default: int = 20,
    max_rows: int = 40,
) -> int:
    try:
        number = int(value or default)
    except Exception:
        number = default
    return max(int(min_rows), min(int(max_rows), number))


def _top_n(value: int | None) -> int:
    try:
        number = int(value or 20)
    except Exception:
        number = 20
    return max(MIN_DISCORD_ROWS, number)


def _append_investment_warning(lines: list[str]) -> list[str]:
    if INVESTMENT_WARNING not in lines:
        lines.extend(["", INVESTMENT_WARNING])
    return lines


def _limit_rows(rows: list[dict[str, Any]], limit: int | None) -> list[dict[str, Any]]:
    try:
        count = int(limit or 0)
    except Exception:
        count = 0
    if count <= 0:
        return rows
    return rows[:count]


def _row_abs(row: dict[str, Any], key: str) -> float:
    number = _float_or_none(row.get(key))
    return abs(number) if number is not None else 0.0


def _row_raw_score(row: dict[str, Any]) -> Any:
    raw_score = _float_or_none(row.get("raw_score"))
    return raw_score if raw_score is not None else row.get("score")


def _normalize_signal_now_mode(value: str | None) -> str:
    normalized = str(value or "signal").strip().lower().replace("-", "_")
    if normalized in {"signal", "trade", "trading", "交易訊號"}:
        return "signal"
    if normalized in {"raw", "raw_score", "raw_scores", "original", "原始分數"}:
        return "raw_scores"
    raise BotUserError("mode 必須是 signal 或 raw_scores。")


def _row_position_weight(row: dict[str, Any], keys: tuple[str, ...]) -> float | None:
    for key in keys:
        if key in row:
            value = _float_or_none(row.get(key))
            if value is not None:
                return value
    return None


def _position_adjusted_return(row: dict[str, Any], keys: tuple[str, ...]) -> float | None:
    precomputed = _float_or_none(row.get("stock_return"))
    if precomputed is not None:
        return precomputed
    raw_return = _float_or_none(row.get("price_return"))
    if raw_return is None:
        return None
    weight = _row_position_weight(row, keys)
    if weight is None:
        return None
    if abs(weight) < 1e-12:
        return 0.0
    return raw_return if weight > 0.0 else -raw_return


def _portfolio_return_contribution(row: dict[str, Any], keys: tuple[str, ...]) -> float | None:
    precomputed = _float_or_none(row.get("portfolio_contribution"))
    if precomputed is not None:
        return precomputed
    raw_return = _float_or_none(row.get("price_return"))
    if raw_return is None:
        return None
    weight = _row_position_weight(row, keys)
    if weight is None:
        return None
    return weight * raw_return


def _return_pnl_line(row: dict[str, Any], keys: tuple[str, ...]) -> str:
    return _kv_line(
        ("stock_ret", _signed_pct_zero_plain(_position_adjusted_return(row, keys))),
        ("pnl_contrib", _signed_pct_zero_plain(_portfolio_return_contribution(row, keys))),
    )


def _resolve_history_capital_args(
    cfg: LiveMarketConfig,
    *,
    initial_capital: float | None = None,
    current_capital: float | None = None,
) -> tuple[float | None, float | None]:
    current = positive_float_or_none(current_capital) or _market_current_capital(cfg)
    initial = positive_float_or_none(initial_capital) or _market_initial_capital(cfg)
    return initial, current


def _resolve_current_capital(
    cfg: LiveMarketConfig,
    *,
    current_capital: float | None = None,
) -> float | None:
    return positive_float_or_none(current_capital) or _market_current_capital(cfg) or _market_initial_capital(cfg)


def _performance_window_label(cfg: LiveMarketConfig, recent: dict[str, Any]) -> str:
    configured_window = getattr(cfg, "benchmark_window_days", 32)
    raw_window = recent.get("window_days") or configured_window
    try:
        window = int(raw_window)
    except Exception:
        window = int(configured_window)
    frequency = str(getattr(cfg, "history_frequency", "daily") or "").strip().lower()
    if frequency in {
        "bar", "bars", "intraday", "1m", "1min", "1minute", "1minutes",
        "15m", "15min", "15minute", "15minutes",
    }:
        try:
            market_cfg = _load_experiment_config_cached(str(_resolve_repo_path(cfg.config_path) or Path(cfg.config_path)))
            trading_frequency = str(getattr(market_cfg.trading, "frequency", "") or "").strip()
        except Exception:
            trading_frequency = ""
        suffix = f"根{trading_frequency}" if trading_frequency else "根K"
        return f"過去{window}{suffix}"
    return f"過去{window}天"


def _rewrite_signal_artifacts(result: Any) -> None:
    output_dir = result.output_dir or result.summary.get("output_dir")
    if not output_dir:
        return
    path = _resolve_repo_path(str(output_dir)) or Path(str(output_dir))
    if not path.exists():
        return
    payloads = {
        path / "summary.json": json.dumps(
            result.summary,
            indent=2,
            ensure_ascii=False,
        ),
        path / "discord_message.md": str(result.message),
    }
    for target, content in payloads.items():
        temporary = target.with_name(
            f".{target.name}.tmp.{os.getpid()}.{threading.get_ident()}"
        )
        try:
            temporary.write_text(content, encoding="utf-8")
            os.replace(temporary, target)
        finally:
            temporary.unlink(missing_ok=True)


def _enrich_signal_performance_for_discord(
    cfg: LiveMarketConfig,
    result: Any,
    *,
    max_rows: int,
    current_capital: float | None = None,
    debug: bool = False,
    persist_artifacts: bool = True,
) -> Any:
    enriched = _summary_with_capital_context(
        cfg,
        result.summary,
        current_capital=current_capital,
        reuse_current_performance_snapshot=True,
    )
    result.summary.clear()
    result.summary.update(enriched)
    result.message = format_signal_message(
        result.summary,
        max_rows=max_rows,
        debug=debug,
    )
    if persist_artifacts:
        try:
            _rewrite_signal_artifacts(result)
        except Exception as exc:
            _log_exception(f"rewrite_signal_artifacts:{cfg.market}", exc)
    return result


def _refresh_summary_recent_performance_from_history(
    cfg: LiveMarketConfig,
    summary: dict[str, Any],
    *,
    capital: float | None = None,
) -> bool:
    raw_recent = summary.get("recent_performance")
    if isinstance(raw_recent, dict):
        window = _float_or_none(raw_recent.get("window_days"))
    else:
        window = None
    if window is None:
        window = _float_or_none(getattr(cfg, "benchmark_window_days", None))
    try:
        days = int(window or 0)
    except Exception:
        days = 0
    if days <= 0:
        return False
    try:
        recent_fast = _recent_performance_from_returns(cfg, days, capital=capital)
    except MarketUnsupportedError:
        recent_fast = None
    except Exception as exc:
        _log_exception(f"recent_performance_history:{cfg.market}", exc)
        recent_fast = None
    if recent_fast is None:
        try:
            history = _load_portfolio_history_for_market(
                cfg,
                days,
                0,
                0.0,
                None,
                capital,
            )
        except MarketUnsupportedError:
            return False
        except Exception as exc:
            _log_exception(f"recent_performance_history_fallback:{cfg.market}", exc)
            return False
        recent_fast = {
            "window_days": int(history.days),
            "strategy_return": history.period_return,
            "benchmark_return": history.benchmark_return,
            "excess_return": (
                None
                if history.period_return is None or history.benchmark_return is None
                else float(history.period_return) - float(history.benchmark_return)
            ),
            "source": "portfolio_history_with_live_signals",
            "start_date": history.start_date,
            "end_date": history.end_date,
        }
        history_rows = sorted(
            list(getattr(history, "rows", []) or []),
            key=lambda row: _history_sort_dt(row.get("date")),
        )
        recent_fast.update(
            _risk_adjusted_metrics_from_simple_returns(
                [_float_or_none(row.get("portfolio_return")) for row in history_rows]
            )
        )
        if capital is not None:
            for source_key, target_key in (
                ("strategy_return", "strategy_pnl_value"),
                ("benchmark_return", "benchmark_pnl_value"),
                ("excess_return", "excess_pnl_value"),
            ):
                value = _float_or_none(recent_fast.get(source_key))
                if value is not None:
                    recent_fast[target_key] = value * float(capital)
    recent: dict[str, Any] = dict(raw_recent) if isinstance(raw_recent, dict) else {}
    recent.update(recent_fast)
    recent["status"] = "available"
    summary["recent_performance"] = recent
    return True


def _returns_artifact_path(fold_dir: Path) -> Path | None:
    from stockagent.live.performance_contract import resolve_return_artifact
    return resolve_return_artifact(fold_dir)


def _formal_returns_artifact_path(cfg: LiveMarketConfig) -> Path | None:
    """Resolve the returns table that is valid for this execution contract.

    The legacy integer-share day-trade oracle always closes within the session
    and therefore cannot represent the unlimited-margin conversion contract.
    In that mode the trainer deliberately omits new integer audit artifacts and
    writes the canonical recurrent-state tensor result to ``daily_*``.  A stale
    integer file left by an older run must never shadow that canonical table.
    """

    fold_dir = _market_fold_dir(cfg)
    try:
        config_path = _resolve_repo_path(cfg.config_path) or Path(cfg.config_path)
        train_config = _load_experiment_config_cached(str(config_path))
        incompatible_integer_oracle = bool(
            str(train_config.trading.execution_mode) == "tw_day_trade"
            and train_config.trading.tw_day_trade_unlimited_margin_conversion
        )
    except Exception:
        incompatible_integer_oracle = False
    from stockagent.live.performance_contract import resolve_return_artifact
    return resolve_return_artifact(fold_dir, prefer_integer=not incompatible_integer_oracle)


def _path_revision(path: Path | None) -> tuple[str, int, int] | None:
    """Return a cheap version for an atomically replaced artifact."""

    if path is None:
        return None
    try:
        stat = path.stat()
    except OSError:
        return None
    return (str(path.resolve()), int(stat.st_mtime_ns), int(stat.st_size))


def _discord_performance_revision(cfg: LiveMarketConfig) -> dict[str, Any]:
    """Fingerprint mutable inputs behind the cached performance block."""

    effective = _effective_market_config(cfg)
    live_root = _resolve_repo_path(getattr(effective, "live_output_dir", None))
    try:
        returns_path = _formal_returns_artifact_path(effective)
    except (MarketUnsupportedError, AttributeError, TypeError, ValueError):
        returns_path = None
    returns_revision = _path_revision(returns_path)
    pointer_revision = _path_revision(
        live_root / "latest_signal.json" if live_root is not None else None
    )
    return {
        "schema_version": 1,
        "returns": list(returns_revision) if returns_revision is not None else None,
        "latest_signal": list(pointer_revision) if pointer_revision is not None else None,
    }


def _has_current_discord_performance_snapshot(
    cfg: LiveMarketConfig,
    summary: dict[str, Any],
) -> bool:
    from stockagent.live.performance_contract import PERFORMANCE_SCHEMA_VERSION

    try:
        schema_version = int(summary.get("discord_presentation_schema_version") or 0)
    except (TypeError, ValueError):
        return False
    if schema_version != PERFORMANCE_SCHEMA_VERSION:
        return False
    if not isinstance(summary.get("recent_performance"), dict):
        return False
    if summary["recent_performance"].get("status") == "unavailable":
        return False
    stored = summary.get("discord_performance_revision")
    return isinstance(stored, dict) and stored == _discord_performance_revision(cfg)


def _history_sort_dt(value: Any) -> datetime:
    return _history_datetime(value) or datetime.min


def _compound_return_values(values: list[float | None]) -> float | None:
    """Compound simple consumer DTOs, never raw training log-return columns."""
    from stockagent.live.performance_contract import compound_simple_returns
    return compound_simple_returns(values)


def _risk_adjusted_metrics_from_simple_returns(
    values: list[float | None],
    *,
    annualization_periods: int = 252,
) -> dict[str, Any]:
    """Match the project's canonical log-return risk metric definitions."""
    simple = np.asarray(
        [number for value in values if (number := _float_or_none(value)) is not None],
        dtype=np.float64,
    )
    periods = max(1, int(annualization_periods))
    if simple.size == 0:
        return {}
    if not np.isfinite(simple).all() or (simple < -1.0).any():
        raise ValueError("Invalid simple returns for risk metrics")
    if (simple == -1.0).any():
        return {"sharpe": None, "sortino": None, "max_drawdown": -1.0,
                "annualized_return": -1.0, "calmar": -1.0, "ruined": True,
                "risk_observations": int(simple.size), "risk_annualization_periods": periods,
                "risk_return_basis": "net_log_return", "risk_status": "undefined_after_ruin"}
    log_returns = np.log1p(simple)
    average = float(log_returns.mean())
    volatility = float(log_returns.std(ddof=0))
    downside = np.minimum(log_returns, 0.0)
    downside_deviation = float(np.sqrt(np.mean(np.square(downside))))
    cumulative_log = np.cumsum(log_returns)
    cumulative_with_initial = np.concatenate((np.zeros(1, dtype=np.float64), cumulative_log))
    running_peak = np.maximum.accumulate(cumulative_with_initial)[1:]
    drawdowns = np.expm1(np.clip(cumulative_log - running_peak, -745.0, 0.0))
    max_drawdown = float(drawdowns.min(initial=0.0))
    annualized_return = float(np.expm1(np.clip(average * periods, -745.0, 709.0)))
    return {
        "sharpe": float(average / volatility * math.sqrt(periods)) if volatility > 0.0 else 0.0,
        "sortino": (
            float(average / downside_deviation * math.sqrt(periods))
            if downside_deviation > 0.0
            else 0.0
        ),
        "max_drawdown": max_drawdown,
        "calmar": annualized_return / abs(max_drawdown) if max_drawdown < 0.0 else 0.0,
        "annualized_return": annualized_return,
        "risk_observations": int(simple.size),
        "risk_annualization_periods": periods,
        "risk_return_basis": "net_log_return",
    }


def _recent_performance_from_returns(
    cfg: LiveMarketConfig,
    periods: int,
    *,
    capital: float | None = None,
) -> dict[str, Any] | None:
    import polars as pl
    from stockagent.live.performance_contract import simple_return_frame

    try:
        limit = max(1, int(periods))
    except Exception:
        limit = 32
    path = _formal_returns_artifact_path(cfg)
    rows: list[dict[str, Any]] = []
    source_paths: list[Path] = []
    if path is not None:
        source_paths.append(path)
        columns = ["date", "portfolio_return", "benchmark_return"]
        if path.suffix == ".parquet":
            scan = pl.scan_parquet(path)
            unit_columns = ["return_type"] if "return_type" in scan.collect_schema().names() else []
            frame = scan.select(columns + unit_columns).sort("date").tail(limit * 2).collect()
        else:
            frame = pl.read_csv(path, infer_schema_length=10000).sort("date").tail(limit * 2)
        frame = simple_return_frame(frame)
        for row in frame.select(columns).to_dicts():
            date_key = _date_key(row.get("date"))
            if not date_key:
                continue
            rows.append(
                {
                    "date": date_key,
                    "portfolio_return": _float_or_none(row.get("portfolio_return")),
                    "benchmark_return": _float_or_none(row.get("benchmark_return")),
                    "source": "returns_artifact",
                }
            )

    live_by_date: dict[str, tuple[Path, dict[str, Any]]] = {}
    # All day-trade signal artifacts are target previews; only the settled
    # account history owns returns. Scanning thousands of preview directories
    # cannot add a valid return and grows command latency with system uptime.
    live_metrics = (
        [] if bool(getattr(cfg, "day_trade_simulation_enabled", False))
        else _recent_market_signal_metrics(cfg, max_summaries=max(limit * 4, 64))
    )
    for summary_path, summary in live_metrics:
        if bool(summary.get("execution_preview_only")):
            continue
        date_key = _date_key(
            summary.get("panel_data_date")
            or summary.get("weights_date")
            or summary.get("panel_date")
            or summary.get("asof_date")
        )
        if not date_key:
            continue
        current = live_by_date.get(date_key)
        if current is None or summary_path.stat().st_mtime >= current[0].stat().st_mtime:
            live_by_date[date_key] = (summary_path, summary)

    settled_by_date = {str(row["date"]): row for row in rows}
    cursor = max(settled_by_date, default=None)
    for date_key, (summary_path, summary) in sorted(live_by_date.items()):
        if date_key in settled_by_date:
            continue
        previous_key = _date_key(
            summary.get("previous_weights_data_date")
            or summary.get("previous_weights_date")
            or summary.get("drift_base_data_date")
            or summary.get("drift_base_date")
        )
        if cursor is not None and previous_key != cursor:
            continue
        source_paths.append(summary_path)
        settled_by_date[date_key] = {
            "date": date_key,
            "portfolio_return": _float_or_none(summary.get("portfolio_simple_return")),
            "benchmark_return": _float_or_none(summary.get("benchmark_simple_return")),
            "source": "live_signal_summary",
        }
        cursor = date_key

    selected = sorted(
        settled_by_date.values(),
        key=lambda row: _history_sort_dt(row.get("date")),
    )[-limit:]
    if not selected:
        return None
    strategy = _compound_return_values([_float_or_none(row.get("portfolio_return")) for row in selected])
    benchmark = _compound_return_values([_float_or_none(row.get("benchmark_return")) for row in selected])
    excess = None if strategy is None or benchmark is None else strategy - benchmark
    out: dict[str, Any] = {
        "window_days": len(selected),
        "strategy_return": strategy,
        "benchmark_return": benchmark,
        "excess_return": excess,
        "source": "model_backtest_returns" if bool(getattr(cfg, "day_trade_simulation_enabled", False)) else "returns_artifact_with_live_signals",
        "return_type": "simple",
        "source_return_type": "log",
        "start_date": str(selected[0].get("date")),
        "end_date": str(selected[-1].get("date")),
    }
    out.update(
        _risk_adjusted_metrics_from_simple_returns(
            [_float_or_none(row.get("portfolio_return")) for row in selected]
        )
    )
    if source_paths:
        out["source_path"] = str(source_paths[0])
    if capital is not None:
        for source_key, target_key in (
            ("strategy_return", "strategy_pnl_value"),
            ("benchmark_return", "benchmark_pnl_value"),
            ("excess_return", "excess_pnl_value"),
        ):
            value = _float_or_none(out.get(source_key))
            if value is not None:
                out[target_key] = value * float(capital)
    return out


def _annotate_weight_rows_with_capital(rows: list[dict[str, Any]], capital: float | None) -> list[dict[str, Any]]:
    amount = positive_float_or_none(capital)
    if amount is None:
        return rows
    out: list[dict[str, Any]] = []
    for row in rows:
        enriched = dict(row)
        for source_key, target_key in (
            ("target_weight", "target_value"),
            ("current_weight", "current_value"),
            ("delta_weight", "delta_value"),
        ):
            number = _float_or_none(enriched.get(source_key))
            if number is not None:
                enriched[target_key] = number * amount
        out.append(enriched)
    return out


def _capital_context_text(*, capital: Any = None, initial_capital: Any = None, current_capital: Any = None) -> str:
    parts: list[str] = []
    amount = positive_float_or_none(capital)
    initial = positive_float_or_none(initial_capital)
    current = positive_float_or_none(current_capital)
    if amount is not None:
        parts.append(f"capital={_money(amount)}")
    if current is not None:
        parts.append(f"current={_money(current)}")
    if initial is not None:
        parts.append(f"initial={_money(initial)}")
    return " ".join(parts) if parts else "artifact capital"


def _summary_with_capital_context(
    cfg: LiveMarketConfig,
    summary: dict[str, Any],
    *,
    current_capital: float | None = None,
    reuse_current_performance_snapshot: bool = False,
) -> dict[str, Any]:
    from stockagent.live.performance_contract import PERFORMANCE_SCHEMA_VERSION, paper_account_performance

    out = dict(summary)
    capital = _resolve_current_capital(cfg, current_capital=current_capital)
    if capital is not None:
        out["display_capital"] = float(capital)
        portfolio_return = _float_or_none(out.get("portfolio_simple_return"))
        benchmark_return = _float_or_none(out.get("benchmark_simple_return"))
        if portfolio_return is not None:
            out["portfolio_pnl_value"] = portfolio_return * float(capital)
        if benchmark_return is not None:
            out["benchmark_pnl_value"] = benchmark_return * float(capital)
        if portfolio_return is not None and benchmark_return is not None:
            out["excess_pnl_value"] = (portfolio_return - benchmark_return) * float(capital)
    if not (
        reuse_current_performance_snapshot
        and _has_current_discord_performance_snapshot(cfg, out)
    ):
        refreshed = _refresh_summary_recent_performance_from_history(cfg, out, capital=capital)
        if refreshed is False:
            # Never stamp the new semantics version onto an old numeric block
            # when the source is missing/invalid. The next request may retry.
            out["recent_performance"] = {"status": "unavailable", "return_type": "simple",
                                         "window_days": getattr(cfg, "benchmark_window_days", 32)}
    recent = out.get("recent_performance")
    if isinstance(recent, dict):
        recent = dict(recent)
        recent["window_label"] = _performance_window_label(cfg, recent)
        if capital is not None:
            for source_key, target_key in (
                ("strategy_return", "strategy_pnl_value"),
                ("benchmark_return", "benchmark_pnl_value"),
                ("excess_return", "excess_pnl_value"),
            ):
                value = _float_or_none(recent.get(source_key))
                if value is not None:
                    recent[target_key] = value * float(capital)
        if bool(getattr(cfg, "day_trade_simulation_enabled", False)):
            recent["performance_kind"] = "model_backtest"
            recent["return_type"] = "simple"
            recent["signal_date"] = _date_key(out.get("asof_date") or out.get("panel_data_date"))
            recent["through_signal_date"] = bool(recent.get("end_date") and recent.get("signal_date") and str(recent["end_date"])[:10] >= str(recent["signal_date"])[:10])
        out["recent_performance"] = recent
    if bool(getattr(cfg, "day_trade_simulation_enabled", False)):
        # Read one atomic state, not the historical model table or a previous
        # Discord summary. This never scans ledgers or enters the model worker.
        root = _resolve_repo_path(getattr(cfg, "day_trade_simulation_state_dir", None)) or _day_trade_state_dir()
        try:
            state = read_paper_state(root / "state.json")
            modes = state.get("modes") or {}
            mode = modes.get(cfg.market) or {}
            enabled = state.get("enabled_markets")
            if isinstance(enabled, list) and cfg.market not in enabled:
                mode = {}
            out["account_performance"] = paper_account_performance(mode, revision=state.get("state_revision"))
        except (OSError, ValueError, TypeError, AttributeError):
            out["account_performance"] = paper_account_performance({})
        out["display_capital_basis"] = "sizing_reference_not_paper_account_equity"
    out["discord_presentation_schema_version"] = PERFORMANCE_SCHEMA_VERSION
    out["discord_performance_revision"] = _discord_performance_revision(cfg)
    return out


def _config_trading_limits(cfg: LiveMarketConfig) -> tuple[float | None, float | None]:
    try:
        market_cfg = _load_experiment_config_cached(str(_resolve_repo_path(cfg.config_path) or Path(cfg.config_path)))
    except Exception:
        return None, None
    # Canonical train/eval/live execution normalizes realised gross exposure to
    # 1.0. reporting_leverage is a separate plot-only scenario multiplier and
    # must not weaken live exposure sanity checks.
    gross = 1.0
    turnover = _float_or_none(getattr(market_cfg.trading, "max_turnover_ratio", None))
    # Canonical execution uses zero as the sentinel for "turnover cap disabled".
    # Do not reinterpret that sentinel as a literal 0% live-sanity ceiling.
    if turnover is not None and turnover <= 0.0:
        turnover = None
    return gross, turnover


def _signal_sanity_issues(cfg: LiveMarketConfig, summary: dict[str, Any]) -> list[tuple[str, str]]:
    issues: list[tuple[str, str]] = []

    def add(severity: str, text: str) -> None:
        issues.append((severity, text))

    for key, label in (
        ("asof_date", "signal time"),
        ("panel_date", "panel time"),
    ):
        if not str(summary.get(key) or "").strip():
            add("block", f"missing {label}")

    for key, label, warn_abs, block_abs in (
        ("portfolio_simple_return", "portfolio return", 0.20, 0.50),
        ("benchmark_simple_return", "baseline return", 0.20, 0.50),
    ):
        raw = summary.get(key)
        value = _float_or_none(raw)
        if raw is not None and value is None:
            add("block", f"{label} is not finite")
            continue
        if value is None:
            continue
        if abs(value) > block_abs:
            add("block", f"{label} {_signed_pct(value)} exceeds {_pct(block_abs)}")
        elif abs(value) > warn_abs:
            add("warn", f"{label} {_signed_pct(value)} is unusually large")

    recent = summary.get("recent_performance")
    if isinstance(recent, dict):
        for key, label in (
            ("strategy_return", "recent strategy return"),
            ("benchmark_return", "recent baseline return"),
        ):
            raw = recent.get(key)
            value = _float_or_none(raw)
            if raw is not None and value is None:
                add("block", f"{label} is not finite")
                continue
            if value is None:
                continue
            if abs(value) > 5.0:
                add("block", f"{label} {_signed_pct(value)} is implausible")
            elif abs(value) > 1.0:
                add("warn", f"{label} {_signed_pct(value)} is unusually large")

    gross_limit, turnover_limit = _config_trading_limits(cfg)
    risk = summary.get("target_risk") if isinstance(summary.get("target_risk"), dict) else {}
    gross = _float_or_none(risk.get("gross"))
    if gross is not None and gross_limit is not None:
        if gross > gross_limit * 1.25:
            add("block", f"gross exposure {_pct(gross)} exceeds configured limit {_pct(gross_limit)}")
        elif gross > gross_limit * 1.05:
            add("warn", f"gross exposure {_pct(gross)} is near configured limit {_pct(gross_limit)}")
    top_abs = _float_or_none(risk.get("top_abs_weight"))
    if top_abs is not None:
        if top_abs > 0.80:
            add("block", f"top position {_pct(top_abs)} is too concentrated")
        elif top_abs > 0.25:
            add("warn", f"top position {_pct(top_abs)} is concentrated")

    turnover = _float_or_none(summary.get("turnover"))
    if turnover is not None and turnover_limit is not None:
        if turnover > turnover_limit * 1.20:
            add("block", f"turnover {_pct(turnover)} exceeds configured limit {_pct(turnover_limit)}")
        elif turnover > turnover_limit * 0.80:
            add("warn", f"turnover {_pct(turnover)} is high")
    cost = _float_or_none(summary.get("estimated_trade_cost"))
    if cost is not None:
        if cost > 0.20:
            add("block", f"estimated fees {_pct(cost)} are implausibly high")
        elif cost > 0.05:
            add("warn", f"estimated fees {_pct(cost)} are high")

    for item in summary.get("risk_warnings", []) if isinstance(summary.get("risk_warnings"), list) else []:
        text = str(item or "").strip()
        if text:
            add("warn", text)
    return issues


def _signal_sanity_level(issues: list[tuple[str, str]]) -> str:
    if any(severity == "block" for severity, _ in issues):
        return "BLOCK"
    if issues:
        return "WARN"
    return "OK"


def _signal_sanity_line(issues: list[tuple[str, str]]) -> str:
    level = _signal_sanity_level(issues)
    if level == "OK":
        return "sanity=`OK`"
    shown = " | ".join(text for _, text in issues[:4])
    return f"sanity=`{level}` issues=`{shown}`"


def _signal_sanity_message(cfg: LiveMarketConfig, summary: dict[str, Any], issues: list[tuple[str, str]]) -> str:
    lines = [
        f"**signal sanity gate** {cfg.label}",
        _kv_line(
            ("market", summary.get("market", cfg.market)),
            ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
            ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
        ),
        _kv_line(("sanity", _signal_sanity_level(issues))),
        "訊號可能異常，但仍會提供完整訊號；請人工確認資料連續性、報酬與風險後再使用。",
        "issues:",
    ]
    lines.extend(f"- {severity}: {text}" for severity, text in issues)
    _append_investment_warning(lines)
    return "\n".join(lines)


def _prepend_sanity_notice(content: str, cfg: LiveMarketConfig, summary: dict[str, Any]) -> str:
    issues = _signal_sanity_issues(cfg, summary)
    if not issues:
        return content
    lines = [
        f"**sanity {_signal_sanity_level(issues)}**",
        _signal_sanity_line(issues),
        "notice: 訊號可能異常，但以下仍提供完整訊號；請人工確認資料連續性、報酬與風險。",
        "",
        content,
    ]
    return "\n".join(lines)


def _shorten(text: Any, max_chars: int = 220) -> str:
    value = str(text or "").strip()
    if len(value) <= max_chars:
        return value
    return value[: max(0, max_chars - 3)].rstrip() + "..."


def _kv_line(*pairs: tuple[str, Any]) -> str:
    return "  " + _kv_inline(*pairs)


def _kv_inline(*pairs: tuple[str, Any]) -> str:
    return "  ".join(f"`{key}={value}`" for key, value in pairs)


def _cfg_display_timezone(cfg: LiveMarketConfig) -> str:
    return str(getattr(cfg, "display_timezone", None) or DEFAULT_DISPLAY_TIMEZONE)


def _display_cfg_time(cfg: LiveMarketConfig, value: Any) -> str:
    return format_display_time(
        value,
        source_timezone=getattr(cfg, "timezone", None),
        display_timezone=_cfg_display_timezone(cfg),
    )


def _display_summary_time(summary: dict[str, Any], value: Any) -> str:
    return format_display_time(
        value,
        source_timezone=summary.get("data_timezone") or summary.get("timezone"),
        display_timezone=summary.get("display_timezone") or DEFAULT_DISPLAY_TIMEZONE,
    )


def _display_tz_text(cfg: LiveMarketConfig) -> str:
    return display_timezone_label(_cfg_display_timezone(cfg))


def _line_pages(
    *,
    title: str,
    rows: list[dict[str, Any]],
    formatter,
    page_size: int,
    header_lines: list[str] | None = None,
    min_page_size: int = MIN_DISCORD_ROWS,
    default_page_size: int = 20,
) -> list[str]:
    size = _page_size(page_size, min_rows=min_page_size, default=default_page_size)
    total = len(rows)
    if total == 0:
        return [f"**{title}**\n(no rows)\n\n{INVESTMENT_WARNING}"]
    max_chars = 1850
    blocks = [formatter(row) for row in rows]

    def render_page(page_index: int, page_count: int, start: int, chunk: list[str]) -> str:
        lines = [
            f"**{title}**",
            f"`page {page_index}/{page_count}`  `rows {start + 1}-{start + len(chunk)}/{total}`",
        ]
        if header_lines:
            lines.extend(header_lines)
        for block in chunk:
            lines.append("")
            lines.append(block)
        _append_investment_warning(lines)
        return "\n".join(lines)

    groups: list[tuple[int, list[str]]] = []
    start = 0
    current: list[str] = []
    for index, block in enumerate(blocks):
        candidate = current + [block]
        candidate_text = render_page(999, 999, start, candidate)
        if current and (len(candidate) > size or len(candidate_text) > max_chars):
            groups.append((start, current))
            start = index
            current = [block]
        else:
            current = candidate
    if current:
        groups.append((start, current))

    pages: list[str] = []
    page_count = len(groups)
    for page_index, (start, chunk) in enumerate(groups, start=1):
        pages.extend(_split_content_pages(render_page(page_index, page_count, start, chunk), max_chars=max_chars))
    return pages


def _discord_page_kwargs(page: str) -> dict[str, Any]:
    """Use an embed for a single logical page that exceeds message content limits."""

    content = str(page or "(empty)")
    if len(content) <= 1900:
        return {"content": content, "embed": None}
    if len(content) <= 4000:
        return {"content": None, "embed": discord.Embed(description=content)}
    raise RuntimeError(f"Discord page exceeds embed limit ({len(content)}>4000)")


async def _send_paginated_response(interaction: discord.Interaction, pages: list[str]) -> None:
    clean_pages = [page if page else "(empty)" for page in pages] or ["(empty)"]
    view = PagedTextView(clean_pages) if len(clean_pages) > 1 else None
    kwargs = _discord_page_kwargs(clean_pages[0])
    if view is not None:
        kwargs["view"] = view
    await interaction.followup.send(**kwargs)


async def _send_channel_pages(channel: Any, pages: list[str], *, timeout: float | None = 24 * 60 * 60) -> None:
    clean_pages = [page if page else "(empty)" for page in pages] or ["(empty)"]
    view = PagedTextView(clean_pages, timeout=timeout) if len(clean_pages) > 1 else None
    kwargs = _discord_page_kwargs(clean_pages[0])
    if view is not None:
        kwargs["view"] = view
    await channel.send(**kwargs)


def _active_position_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    sorted_rows = sorted(
        rows,
        key=lambda row: (
            max(_row_abs(row, "current_weight"), _row_abs(row, "target_weight"), _row_abs(row, "delta_weight")),
            _row_abs(row, "delta_weight"),
            _row_abs(row, "score"),
        ),
        reverse=True,
    )
    return [
        row
        for row in sorted_rows
        if _row_abs(row, "current_weight") >= MIN_DISPLAY_ABS_WEIGHT
        or _row_abs(row, "target_weight") >= MIN_DISPLAY_ABS_WEIGHT
        or _row_abs(row, "delta_weight") >= MIN_DISPLAY_ABS_WEIGHT
    ]


def _scheduled_detail_page_groups(
    cfg: LiveMarketConfig,
    result: Any,
    *,
    title_prefix: str = "scheduled",
    include_decisions: bool = False,
    positions_only: bool = False,
    max_rows: int | None = None,
    debug: bool = False,
) -> list[list[str]]:
    capital = _resolve_current_capital(cfg)
    summary = result.summary
    output_dir = summary.get("output_dir") or result.output_dir
    output_text = _display_path(Path(output_dir)) if output_dir else "n/a"
    header_pairs = [
        ("market", summary.get("market", cfg.market)),
        ("signal", summary.get("signal_id", "n/a")),
        ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
        ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
        ("price", summary.get("price_source", "n/a")),
    ]
    if summary.get("price_timestamp"):
        header_pairs.append(("price_time", _display_summary_time(summary, summary.get("price_timestamp"))))
    common_header = [
        _kv_line(*header_pairs),
        f"capital: `{_capital_context_text(capital=capital)}`",
        "欄位: `raw_score`=模型未置中原始分數；`score`=置中後排序分數。",
    ]
    if debug:
        common_header.extend(
            [
                _kv_line(
                    ("signal", summary.get("signal_id", "n/a")),
                    ("display_tz", summary.get("display_timezone_label") or _display_tz_text(cfg)),
                ),
                f"output: `{output_text}`",
            ]
        )

    position_rows = _annotate_weight_rows_with_capital(_active_position_rows(list(result.weights_rows)), capital)
    rebalance_rows = _annotate_weight_rows_with_capital(list(result.rebalance_rows), capital)
    decision_rows = _sort_decision_rows(
        _filter_decision_rows(
            list(getattr(result, "decision_rows", [])),
            action="actionable",
            actionable_only=True,
        ),
        "delta",
    )
    # /signal_now day-trade positions are the complete actionable portfolio.
    # Keep every active row and let PagedTextView expose later pages; top_n is
    # still respected by the non-day-trade/scheduled detail templates.
    position_rows = _limit_rows(position_rows, None if positions_only else max_rows)
    rebalance_rows = _limit_rows(rebalance_rows, max_rows)
    decision_rows = _limit_rows(decision_rows, max_rows)

    position_header = [
        *common_header,
        _kv_line(("rows", len(position_rows)), ("sort", "abs now/target/delta")),
    ]
    if debug:
        position_header.append(f"full: `{summary.get('positions_markdown_path', summary.get('weights_path', 'n/a'))}`")
    rebalance_header = [
        *common_header,
        _kv_line(("rows", len(rebalance_rows)), ("threshold", cfg.min_abs_delta), ("sort", "abs delta")),
    ]
    if debug:
        rebalance_header.append(f"full: `{summary.get('rebalance_markdown_path', summary.get('rebalance_path', 'n/a'))}`")
    decision_full_path = (
        summary.get("decision_report_path")
        or summary.get("decision_explanation_markdown_path")
        or summary.get("decision_explanation_path")
        or "n/a"
    )
    decision_header = [
        *common_header,
        _kv_line(("rows", len(decision_rows)), ("filter", "actionable"), ("sort", "abs delta")),
    ]
    if debug:
        decision_header.append(f"full: `{decision_full_path}`")

    groups = [
        _line_pages(
            title=f"{title_prefix} current / target positions",
            rows=position_rows,
            formatter=_position_line,
            page_size=20,
            header_lines=position_header,
        )
    ]
    if not positions_only:
        groups.append(
            _line_pages(
                title=f"{title_prefix} rebalance",
                rows=rebalance_rows,
                formatter=_rebalance_line,
                page_size=20,
                header_lines=rebalance_header,
            )
        )
    if include_decisions and not positions_only:
        groups.append(
            _line_pages(
                title=f"{title_prefix} decision explanations",
                rows=decision_rows,
                formatter=_decision_block,
                page_size=10,
                header_lines=decision_header,
            )
        )
    return groups


def _raw_score_line(row: dict[str, Any]) -> str:
    return "\n".join(
        [
            _symbol_label(row),
            _kv_line(
                ("raw_score", _num(_row_raw_score(row), 6)),
                ("abs_rank", row.get("abs_raw_score_rank", "n/a")),
                ("px", _price(row.get("current_price"))),
            ),
            _kv_line(
                ("alive", row.get("alive", "n/a")),
                ("tradable", row.get("tradable", "n/a")),
                ("can_buy", row.get("can_buy", "n/a")),
                ("can_sell", row.get("can_sell", "n/a")),
            ),
        ]
    )


def _raw_score_pages(
    cfg: LiveMarketConfig,
    result: Any,
    *,
    title_prefix: str = "signal_now",
    debug: bool = False,
) -> list[str]:
    summary = result.summary
    source_rows = [dict(row) for row in list(getattr(result, "weights_rows", []))]
    rows = sorted(
        source_rows,
        key=lambda row: (
            _row_abs(row, "raw_score"),
            str(row.get("symbol") or ""),
        ),
        reverse=True,
    )
    for index, row in enumerate(rows, start=1):
        row["abs_raw_score_rank"] = index
    contract = summary.get("score_contract") if isinstance(summary.get("score_contract"), dict) else {}
    header = [
        _kv_line(
            ("market", summary.get("market", cfg.market)),
            ("signal", summary.get("signal_id", "n/a")),
            ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
            ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
        ),
        _kv_line(
            ("rows", len(rows)),
            ("scope", contract.get("raw_score_scope", "n/a")),
            ("filter", "none"),
            ("sort", "abs(raw_score)"),
        ),
        "此模式對完整 checkpoint 股票 universe 使用全 True 模型 mask；交易資格、漲跌停與買賣限制只標示，不過濾也不改寫 raw_score。",
    ]
    if debug:
        header.append(
            f"full: `{summary.get('positions_markdown_path', summary.get('weights_path', 'n/a'))}`"
        )
    return _line_pages(
        title=f"{title_prefix} unconstrained raw scores",
        rows=rows,
        formatter=_raw_score_line,
        page_size=12,
        header_lines=header,
        min_page_size=1,
        default_page_size=12,
    )


def _signal_now_detail_page_groups(
    cfg: LiveMarketConfig,
    result: Any,
    *,
    mode: str,
    top_n: int | None = None,
    debug: bool = False,
) -> list[list[str]]:
    if _normalize_signal_now_mode(mode) == "raw_scores":
        return [_raw_score_pages(cfg, result, title_prefix="raw_score_now", debug=debug)]
    execution_mode = str(result.summary.get("execution_mode") or "").strip().lower()
    market_id = str(result.summary.get("market") or cfg.market or "").strip().lower()
    is_day_trade = execution_mode == "tw_day_trade" or market_id.startswith("tw_day_trade")
    return _scheduled_detail_page_groups(
        cfg,
        result,
        title_prefix="signal_now",
        include_decisions=not is_day_trade,
        positions_only=is_day_trade,
        max_rows=top_n,
        debug=debug,
    )


def _status_line(key: str, cfg: LiveMarketConfig, status: MarketRuntimeStatus) -> str:
    checkpoint = status.checkpoint
    fold = checkpoint.fold_id if checkpoint is not None and checkpoint.fold_id is not None else "none"
    mtime = checkpoint.mtime if checkpoint is not None else "none"
    test_years = ",".join(str(x) for x in checkpoint.test_years) if checkpoint is not None and checkpoint.test_years else "n/a"
    best_metric = checkpoint.best_metric if checkpoint is not None and checkpoint.best_metric else "n/a"
    enabled = "enabled" if status.enabled else "disabled"
    return (
        f"`{key}` {cfg.label} status=`{status.status}` {enabled} "
        f"data=`{_display_cfg_time(cfg, status.data.last_data_date or 'n/a')}` "
        f"panel=`{_display_cfg_time(cfg, status.data.panel_date or 'n/a')}` "
        f"benchmark=`{_display_cfg_time(cfg, status.data.benchmark_date or 'n/a')}` "
        f"expected=`{_display_cfg_time(cfg, status.data.expected_latest_date or 'n/a')}` "
        f"fold=`{fold}` ckpt_mtime=`{mtime}` test=`{test_years}` metric=`{best_metric}`"
    )


def _health_lines(market: str = "") -> list[str]:
    configs = _market_configs()
    if market:
        cfg = _resolve_market(market)
        status = _runtime_status_for_display(cfg)
        return [
            "**stockAgent bot health**",
            f"markets=`{', '.join(sorted(configs))}` default=`{_default_market()}`",
            _status_line(cfg.market, cfg, status),
            f"config=`{status.config_path}` config_hash=`{status.config_fingerprint or 'n/a'}`",
            f"output_dir=`{status.output_dir or 'config default'}` live_output_dir=`{cfg.live_output_dir or 'auto'}`",
            f"market_open=`{status.market_open}` reason=`{status.market_open_reason or 'ok'}`",
            f"schedule_time=`{_market_schedule_time(cfg)}` interval=`{_market_schedule_interval_minutes(cfg) or 'off'}` "
            f"delay_s=`{_market_schedule_delay_seconds(cfg)}` summary_time=`{_market_summary_time(cfg) or 'off'}` "
            f"data_tz=`{cfg.timezone}` display_tz=`{_display_tz_text(cfg)}`",
            f"capital initial=`{_money(_market_initial_capital(cfg))}` current=`{_money(_market_current_capital(cfg))}`",
        ]
    lines = [
        "**stockAgent bot health**",
        f"markets=`{', '.join(sorted(configs))}` default=`{_default_market()}`",
    ]
    for key, cfg in sorted(configs.items()):
        lines.append(_status_line(key, cfg, _runtime_status_for_display(cfg)))
    return lines


def _markets_lines() -> list[str]:
    lines = ["**stockAgent markets**"]
    for key, cfg in sorted(_market_configs().items()):
        fold = cfg.fold_id if cfg.fold_id is not None else "latest"
        runtime = _runtime_status_for_display(cfg)
        lines.append(
            f"`{key}` {cfg.label} status=`{runtime.status}` enabled=`{runtime.enabled}` "
            f"data=`{_display_cfg_time(cfg, runtime.data.last_data_date or 'n/a')}` schedule=`{_market_schedule_time(cfg)}` "
            f"interval=`{_market_schedule_interval_minutes(cfg) or 'off'}` "
            f"display_tz=`{_display_tz_text(cfg)}` config=`{cfg.config_path}` "
            f"output=`{cfg.output_dir or 'config default'}` fold=`{fold}`"
        )
    return lines


def _find_signal_summary(signal_id: str) -> tuple[Path, dict[str, Any]] | None:
    target = str(signal_id).strip()
    if not target:
        return None
    roots: list[Path] = []
    for cfg in _market_configs().values():
        cfg = _effective_market_config(cfg)
        if cfg.live_output_dir:
            roots.append(_resolve_repo_path(cfg.live_output_dir) or Path(cfg.live_output_dir))
    roots.append(ROOT / "artifacts" / "live_signals")
    seen: set[Path] = set()
    for root in roots:
        if root in seen or not root.exists():
            continue
        seen.add(root)
        for path in sorted(root.glob("**/summary.json"), key=lambda item: item.stat().st_mtime, reverse=True):
            quick_signal_id = path.parent.name if path.parent.name == target else _summary_signal_id_fast(path)
            if quick_signal_id != target:
                continue
            try:
                summary = json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                continue
            if isinstance(summary, dict):
                return path, summary
    return None


def _summary_signal_id_fast(path: Path) -> str | None:
    try:
        with path.open("r", encoding="utf-8") as handle:
            text = handle.read(64 * 1024)
    except Exception:
        return None
    value = _summary_scalar_from_text(text, "signal_id")
    return str(value) if value is not None else None


def _latest_market_signal(cfg: LiveMarketConfig) -> tuple[Path, dict[str, Any]] | None:
    cfg = _effective_market_config(cfg)
    root = _resolve_repo_path(cfg.live_output_dir)
    if root is None or not root.exists():
        return None
    pointer_path = root / "latest_signal.json"
    # Commands/postclose maintenance still need the latest calculation, while
    # the paper executor must only see the independent opening head. Compare
    # original publication clocks, never rich-report completion mtimes.
    if getattr(cfg, 'day_trade_simulation_enabled', False):
        candidates = []
        for name in ('latest_signal.json', 'latest_reference.json', REFERENCE_HEADS["close"]):
            path = root / name
            try:
                before = _path_revision(path)
                if path.stat().st_size > 64 * 1024:
                    continue
                pointer = json.loads(path.read_bytes())
                stamp = datetime.fromisoformat(str(pointer.get('artifact_published_at', '')).replace('Z','+00:00'))
                if (pointer.get('schema_version') == 2 and pointer.get('market') == cfg.market
                        and stamp.utcoffset() is not None and before == _path_revision(path)):
                    candidates.append((stamp, path))
            except (OSError, ValueError, TypeError):
                continue
        if candidates:
            pointer_path = max(candidates, key=lambda item:item[0])[1]
    pointer_revision = _path_revision(pointer_path)
    if pointer_revision is not None:
        with _LATEST_SIGNAL_CACHE_LOCK:
            cached = _LATEST_SIGNAL_CACHE.get(str(root))
        if cached is not None and cached[0] == pointer_revision:
            summary_path = cached[1]
            if _path_revision(summary_path) == cached[2]:
                return summary_path, dict(cached[3])
    try:
        pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
        if not isinstance(pointer, dict):
            raise ValueError("latest signal pointer is not an object")
        summary_path = _resolve_repo_path(pointer.get("summary_path"))
        execution_path = _resolve_repo_path(pointer.get("execution_weights_path"))
        if (
            (pointer.get("artifact_complete") is not False
             or (execution_path is not None and execution_path.is_file()))
            and summary_path is not None
            and summary_path.is_file()
        ):
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            if (isinstance(summary, dict)
                    and (not pointer.get("signal_id") or summary.get("signal_id") == pointer["signal_id"])
                    and (not summary.get("market") or summary["market"] == cfg.market)):
                summary_revision = _path_revision(summary_path)
                if pointer_revision is not None and summary_revision is not None:
                    with _LATEST_SIGNAL_CACHE_LOCK:
                        if len(_LATEST_SIGNAL_CACHE) >= 32:
                            _LATEST_SIGNAL_CACHE.pop(next(iter(_LATEST_SIGNAL_CACHE)))
                        _LATEST_SIGNAL_CACHE[str(root)] = (
                            pointer_revision,
                            summary_path,
                            summary_revision,
                            summary,
                        )
                return summary_path, summary
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        pass
    for path in sorted(root.glob("**/summary.json"), key=lambda item: item.stat().st_mtime, reverse=True):
        try:
            summary = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if isinstance(summary, dict):
            return path, summary
    return None


def _market_has_generated_signal_for_session(
    cfg: LiveMarketConfig, session_date: str
) -> bool:
    latest = _latest_market_signal(cfg)
    if latest is None:
        return False
    _summary_path, summary = latest
    return _summary_date_matches(summary.get("generated_at"), session_date)


def _is_scheduled_day_trade_opening_signal(
    cfg: LiveMarketConfig,
    summary: dict[str, Any],
    session_date: str,
) -> bool:
    """Reject same-day artifacts that were not produced by the 09:00 gate."""

    effective = summary.get("replay_effective_signal_at")
    if effective and not _summary_date_matches(effective, session_date):
        # Historical artifacts retain their real creation time. Creating a
        # yesterday replay today must never suppress today's opening signal.
        return False
    contract = summary.get("signal_price_contract") or {}
    if not isinstance(contract, dict):
        return False
    if not (
        _summary_date_matches(summary.get("generated_at"), session_date)
        and bool(summary.get("live_session_open_feature_applied"))
        and str(summary.get("day_trade_model_observation") or "").strip().lower()
        == "session_open"
        and str(contract.get("model_observation") or "").strip().lower()
        == "session_open"
        and contract.get("opening_execution_eligible") is True
    ):
        return False
    raw_started = str(
        summary.get("signal_started_at") or summary.get("generated_at") or ""
    ).strip()
    if not raw_started:
        return False
    try:
        started = datetime.fromisoformat(raw_started.replace("Z", "+00:00"))
        zone = ZoneInfo(getattr(cfg, "timezone", None) or "Asia/Taipei")
        if started.tzinfo is None:
            started = started.replace(tzinfo=zone)
        else:
            started = started.astimezone(zone)
        open_text = str(getattr(cfg, "open_time", None) or "09:00").strip()
        gate = datetime.fromisoformat(
            f"{session_date}T{open_text[:5]}:00"
        ).replace(tzinfo=zone)
    except (TypeError, ValueError):
        return False
    return started >= gate


def _day_trade_schedule_state(
    cfg: LiveMarketConfig, session_date: str
) -> str:
    """Reconcile the scheduler with the paper engine, not only artifacts."""

    receipt = load_service_sync(_day_trade_state_dir())
    raw_mode = mode_from_service_sync(receipt, str(cfg.market))
    if raw_mode is None:
        # Backward-compatible bootstrap while an older engine is being
        # replaced.  The normal hot path reads only the compact commit receipt.
        try:
            state = read_paper_state(_day_trade_state_dir() / "state.json")
        except (OSError, ValueError, TypeError):
            return "retry"
        raw_mode = (state.get("modes") or {}).get(str(cfg.market))
    if not isinstance(raw_mode, dict):
        return "retry"
    if raw_mode.get("ledger_state_divergence") or str(raw_mode.get("engine_status") or "").startswith("critical"):
        return "blocked_open_position"
    positions = raw_mode.get("positions") or {}
    legacy_open = isinstance(positions, dict) and any(
        int(position.get("signed_shares") or 0) != 0
        for position in positions.values()
        if isinstance(position, dict)
    )
    # Legacy state.json stored the complete position map.  An open position in
    # that authoritative map must never be hidden by entry_completed_at: the
    # scheduler has to stop and surface the unresolved day-trade inventory.
    # Compact service-sync receipts intentionally omit the map and report only
    # open_position_count; a current-session committed entry is allowed to keep
    # running because the independent paper engine, not Discord, owns its exits.
    if legacy_open:
        return "blocked_open_position"
    if (
        str(raw_mode.get("session_date") or "") == session_date
        and _summary_date_matches(raw_mode.get("entry_completed_at"), session_date)
    ):
        return "completed"
    if int(raw_mode.get("open_position_count") or 0) > 0:
        from stockagent.live.tw_day_trade_simulation import MARGIN_CARRY_CONTRACT
        previous_session = str(raw_mode.get("session_date") or "")
        accepted_carry = bool(
            getattr(cfg, "day_trade_residual_margin_conversion", False)
            and previous_session and previous_session < session_date
            and raw_mode.get("margin_carry_contract") == MARGIN_CARRY_CONTRACT
            and int(raw_mode.get("margin_carry_position_count") or 0)
                == int(raw_mode.get("open_position_count") or 0) > 0
            and _summary_date_matches(raw_mode.get("closing_auction_settled_at"), previous_session)
            and _summary_date_matches(raw_mode.get("residual_conversion_completed_at"), previous_session)
        )
        if not accepted_carry:
            return "blocked_open_position"
        # This permits inference, not a fill. The canonical engine still owns
        # corporate-action, source, capacity, and next-target-minus-stock gates.
    latest = _latest_market_signal(cfg)
    if latest is None:
        return "retry"
    _summary_path, summary = latest
    if not _is_scheduled_day_trade_opening_signal(cfg, summary, session_date):
        # A manual pre-open panel signal or an intraday ``latest_quote`` signal
        # is not the immutable scheduled opening artifact.  It must never make
        # the 09:00 scheduler wait forever for an engine acknowledgement that
        # is correctly blocked by the execution contract.
        return "retry"
    # A published opening signal is immutable for the session.  The paper
    # engine owns durable consumption and restart recovery; recomputing after a
    # short acknowledgement timeout changes the signal/price clock and can
    # create an unbounded stream of competing latest pointers.  Keep waiting
    # for the independent engine once today's complete artifact exists.
    return "pending_confirmation"


def _discord_gateway_heartbeat_observation(*, connected: bool, latency_seconds: Any) -> dict[str, Any]:
    """Report the library's last ACK round-trip without asserting freshness.

    discord.py does not expose an ACK timestamp with ``Client.latency``.
    A repeated value is therefore not evidence of a fresh heartbeat, network
    fault, interaction latency, or opening end-to-end latency.
    """

    observation: dict[str, Any] = {
        "status": "disconnected" if not connected else "unavailable",
        "heartbeat_ack_rtt_ms": None,
        "sample_contract": "last_library_ack_rtt_ack_timestamp_unavailable_v1",
    }
    if not connected:
        return observation
    try:
        value = float(latency_seconds)
    except (TypeError, ValueError, OverflowError):
        return observation
    value_ms = value * 1000
    if value >= 0 and math.isfinite(value_ms):
        observation.update(status="available", heartbeat_ack_rtt_ms=round(value_ms, 3))
    return observation


def _observe_service_heartbeat(previous: float | None, observed: float) -> dict[str, Any]:
    """Monotonic callback spacing, not a network RTT or a causal stall diagnosis."""
    interval = None if previous is None else (observed - previous) * 1000
    valid = interval is not None and math.isfinite(interval) and interval >= 0
    return {"sample_contract": "monotonic_service_heartbeat_callback_spacing_v1",
            "status": "available" if valid else "unavailable",
            "callback_interval_ms": round(interval, 3) if valid else None,
            "excess_over_period_ms": round(max(0., interval - 1000.), 3) if valid else None,
            "period_ms": 1000., "cause": "undetermined"}


def _write_discord_service_status() -> dict[str, Any]:
    """Publish the bot's acknowledgement of the engine commit revision."""

    configs = _market_configs()
    day_trade_markets = sorted(
        market
        for market, cfg in configs.items()
        if _market_enabled(cfg)
        and bool(getattr(cfg, "day_trade_simulation_enabled", False))
    )
    scheduled_day_trade_markets = sorted(
        set(day_trade_markets).intersection(_scheduled_markets())
    )
    overnight_configs = {
        market: cfg
        for market, cfg in configs.items()
        if _market_enabled(cfg)
        and bool(getattr(cfg, "overnight_simulation_enabled", False))
    }
    overnight_markets = sorted(overnight_configs)
    overnight_state_dirs = {
        str(getattr(cfg, "overnight_simulation_state_dir", "") or "").strip()
        for cfg in overnight_configs.values()
    }
    overnight_state_dirs.discard("")
    overnight_engine = (
        load_service_sync(
            _resolve_repo_path(next(iter(overnight_state_dirs)))
            or Path(next(iter(overnight_state_dirs)))
        )
        if len(overnight_state_dirs) == 1
        else {}
    ) or {}
    overnight_modes = overnight_engine.get("modes") or {}
    engine = load_service_sync(_day_trade_state_dir()) or {}
    modes = engine.get("modes") or {}
    discord_connected = bool(bot.is_ready())
    payload = {
        "schema_version": 1,
        "service": "stockagent-discord-bot",
        "run_id": _BOT_RUN_ID,
        "run_started_at": _BOT_RUN_STARTED_AT,
        "updated_at": datetime.now().astimezone().isoformat(timespec="milliseconds"),
        # Sampled process-local generation, for the independent preopen gate.
        # It is a heartbeat observation, not an LRU-residency guarantee.
        "live_panel_cache_epoch": live_panel_cache_epoch(),
        # Process-local allocator evidence, not total board usage; sampling
        # does not initialize CUDA or wait for the model-cache lock.
        "cuda_allocator": live_cuda_allocator_observation(),
        "discord_connected": discord_connected,
        "core_health": "ready" if discord_connected else "waiting",
        # Advisory last ACK RTT only: it is not an interaction or opening SLO.
        "discord_gateway": _discord_gateway_heartbeat_observation(
            connected=discord_connected, latency_seconds=getattr(bot, "latency", None)
        ),
        "service_heartbeat_timing": dict(getattr(bot, "_service_heartbeat_timing", {})),
        # This is the immutable startup admission, not a disk scan on every
        # heartbeat. A read-only observer compares it to its current code.
        "live_implementation_admission": dict(_LIVE_IMPLEMENTATION_ADMISSION),
        "opening_input_dispatch": {
            "revision_waits": {
                market: wait[1] for market, wait in bot._opening_revision_waits.copy().items()
            },
            "policy": "session_fenced_single_flight_bounded_poll_v1",
            "scheduler_interval_seconds": 0.1,
            "input_poll_timeout_seconds": 0.05,
            "inflight_mode_count": sum(not row["task"].done() for row in bot._scheduled_input_jobs.values()),
            "progress_contract": "real_input_milestones_not_poll_heartbeat_v1",
            "input_stages": {
                market: {"phase": row.get("phase"), "last_progress": row.get("last_progress"),
                         "elapsed_ms": round((time.monotonic() - row["started_monotonic"]) * 1000, 3),
                         "idle_ms": round((time.monotonic() - row.get("last_progress_monotonic", row["started_monotonic"])) * 1000, 3)}
                for market, row in bot._opening_input_stages.items()
            },
            "scheduled_delivery_pending": bool(bot._scheduled_delivery_task is not None
                                               and not bot._scheduled_delivery_task.done()),
        },
        "background_maintenance": _artifact_backfill_health_summary(),
        "interactive_signal_jobs": _signal_now_job_health_summary(),
        # Process-local CUDA/checkpoint caches are a performance domain, not a
        # Discord liveness gate. Keep their state visible without disconnecting
        # commands when a warmup retry is still pending.
        "startup_inference_warmup": _load_startup_inference_warmup_status(),
        "postclose_fast_cache": _load_postclose_fast_cache_status(),
        "day_trade_markets": day_trade_markets,
        "scheduled_day_trade_markets": scheduled_day_trade_markets,
        "overnight_markets": overnight_markets,
        "scheduled_overnight_markets": sorted(
            set(overnight_markets).intersection(_scheduled_markets())
        ),
        "engine_run_id": engine.get("engine_run_id"),
        "engine_state_revision": int(engine.get("state_revision") or 0),
        "engine_published_at": engine.get("published_at"),
        "mode_signal_ids": {
            market: (modes.get(market) or {}).get("signal_id")
            for market in day_trade_markets
            if isinstance(modes.get(market), dict)
        },
        "overnight_engine_run_id": overnight_engine.get("engine_run_id"),
        "overnight_engine_state_revision": int(
            overnight_engine.get("state_revision") or 0
        ),
        "overnight_engine_published_at": overnight_engine.get("published_at"),
        "overnight_mode_signal_ids": {
            market: (overnight_modes.get(market) or {}).get("signal_id")
            for market in overnight_markets
            if isinstance(overnight_modes.get(market), dict)
        },
        "simulation_only": True,
        "production_order_possible": False,
    }
    path = _discord_service_status_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(f".json.tmp.{os.getpid()}")
    with _SERVICE_STATUS_LOCK:
        temporary.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, path)
    return payload


def _summary_date_matches(left: str | None, right: str | None) -> bool:
    if not left or not right:
        return False
    return str(left).replace("T", " ").strip()[:10] == str(right).replace("T", " ").strip()[:10]


def _signal_now_open_cache_seconds() -> float:
    return max(0.0, _env_float("STOCKAGENT_SIGNAL_NOW_OPEN_CACHE_SECONDS", 60.0))


def _summary_age_seconds(summary: dict[str, Any], cfg: LiveMarketConfig) -> float | None:
    raw = summary.get("generated_at") or summary.get("asof_date")
    text = str(raw or "").strip().replace("Z", "+00:00")
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except Exception:
        parsed = None
    if parsed is not None and parsed.tzinfo is not None:
        return max(0.0, (datetime.now(parsed.tzinfo) - parsed).total_seconds())
    dt = _history_datetime(raw)
    if dt is None:
        return None
    try:
        now = datetime.now(ZoneInfo(cfg.display_timezone or cfg.timezone or "Asia/Taipei")).replace(tzinfo=None)
    except Exception:
        now = datetime.now()
    return max(0.0, (now - dt).total_seconds())


def _can_reuse_latest_signal_now(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
    summary: dict[str, Any],
    *,
    requested_price_source: str,
) -> tuple[bool, str | None]:
    deployment_ok, deployment_reason = _summary_matches_market_deployment(cfg, status, summary)
    if not deployment_ok:
        return False, deployment_reason
    requested = str(requested_price_source or "auto").strip().lower()
    summary_price = str(summary.get("price_source") or "").strip().lower()
    summary_date = _summary_data_date_key(summary)
    observation = str(
        (summary.get("signal_price_contract") or {}).get("model_observation") or ""
    ).strip().lower()
    if observation == "intraday_latest_quote":
        return False, "day_trade_signal_now_requires_fresh_quote"
    if (
        bool(getattr(status, "market_open", False))
        and str(summary.get("execution_mode") or "").strip().lower()
        == "tw_day_trade"
    ):
        # "now" is an observation boundary, not a 60-second presentation
        # cache.  Every interactive day-trade request must query a new price
        # set and rerun inference; the immutable opening signal remains owned
        # by the scheduled 09:00 path.
        return False, "day_trade_signal_now_requires_fresh_quote"
    if status.market_open:
        market_type = str(getattr(cfg, "market_type", "") or "").strip().lower()
        frequency = str(getattr(cfg, "history_frequency", "daily") or "daily").strip().lower()
        if market_type in {"crypto", "forex", "fx"} or frequency in {"bar", "intraday", "1m", "15m"}:
            if requested not in {"", "auto", "panel"}:
                return False, None
            latest_data_date = getattr(status.data, "last_data_date", None) or getattr(status.data, "panel_date", None)
            if not _summary_date_matches(summary_date, latest_data_date):
                return False, None
            if summary_price and not (summary_price.startswith("panel") or summary_price in {"close", "panel_close"}):
                return False, None
            ttl = _signal_now_open_cache_seconds()
            age = _summary_age_seconds(summary, cfg)
            if ttl <= 0 or age is None or age > ttl:
                return False, None
            return True, f"cached_open_panel_age={age:.0f}s"
        if market_type in {"tw", "taiwan"}:
            if requested not in {"", "auto", "tw", "twse", "tpex", "mis", "tw_mis"}:
                return False, None
            if not (summary_price.startswith("twse_tpex") or summary_price in {"tw", "tw_mis", "mis"}):
                return False, None
            if int(summary.get("price_available_count") or 0) <= 0:
                return False, None
            execution_mode = str(summary.get("execution_mode") or "").strip().lower()
            if execution_mode == "tw_day_trade":
                if not bool(summary.get("live_session_open_feature_applied")):
                    return False, "day_trade_live_open_feature_missing"
                if not _summary_date_matches(
                    summary.get("panel_date"),
                    summary.get("price_timestamp"),
                ):
                    return False, "day_trade_decision_price_date_mismatch"
            ttl = _signal_now_open_cache_seconds()
            age = _summary_age_seconds(summary, cfg)
            if ttl <= 0 or age is None or age > ttl:
                return False, None
            return True, f"cached_open_tw_mis_age={age:.0f}s"
        if requested not in {"", "auto", "yahoo"}:
            return False, None
        if not summary_price.startswith("yahoo"):
            return False, None
        ttl = _signal_now_open_cache_seconds()
        age = _summary_age_seconds(summary, cfg)
        if ttl <= 0 or age is None or age > ttl:
            return False, None
        return True, f"cached_open_yahoo_age={age:.0f}s"

    if bool(getattr(cfg, "day_trade_simulation_enabled", False)):
        # Closed-session day-trade results are official-close calculations.
        # Never reuse a recent MIS/Shioaji artifact as a completed close.
        if requested not in {"", "auto", "panel"}:
            return False, "closed_day_trade_requires_official_close"
        if not bool(getattr(status.data, "fresh", False)):
            return False, None
        latest_data_date = (
            getattr(status.data, "last_data_date", None)
            or getattr(status.data, "panel_date", None)
        )
        if not _summary_date_matches(summary_date, latest_data_date):
            return False, None
        if summary_price and not (
            summary_price.startswith("panel")
            or summary_price in {"close", "panel_close"}
        ):
            return False, "closed_day_trade_requires_official_close"
        contract = summary.get("signal_price_contract") or {}
        if (
            isinstance(contract, dict)
            and str(contract.get("model_observation") or "").strip().lower()
            not in {"", "completed_panel", "official_close"}
        ):
            return False, "closed_day_trade_contract_mismatch"
        source_identity = summary.get("completed_panel_source_fingerprint")
        if not source_identity:
            return False, "completed_source_identity_missing"
        config_path = _resolve_repo_path(cfg.config_path) or Path(cfg.config_path)
        if source_identity != completed_panel_source_fingerprint(
                config_path, rule_data_dir=getattr(cfg, "day_trade_rule_data_dir", None)):
            return False, "completed_source_generation_changed"
        return True, "cached_latest_official_close"

    realtime_source = _realtime_price_source_for_market(cfg)
    if realtime_source and _should_use_realtime_quote_after_open(cfg, status):
        allowed = {"", "auto", realtime_source}
        if realtime_source == "tw":
            allowed |= {"twse", "tpex", "mis", "tw_mis"}
        if requested not in allowed:
            return False, None
        if realtime_source == "tw":
            source_ok = summary_price.startswith("twse_tpex") or summary_price in {"tw", "tw_mis", "mis"}
        else:
            source_ok = summary_price.startswith(realtime_source)
        if not source_ok:
            return False, None
        if int(summary.get("price_available_count") or 0) <= 0:
            return False, None
        ttl = _signal_now_open_cache_seconds()
        age = _summary_age_seconds(summary, cfg)
        if ttl <= 0 or age is None or age > ttl:
            return False, None
        return True, f"cached_{realtime_source}_after_close_age={age:.0f}s"

    if requested not in {"", "auto", "panel"}:
        return False, None
    if not status.data.fresh:
        return False, None
    latest_data_date = getattr(status.data, "last_data_date", None) or getattr(status.data, "panel_date", None)
    if not _summary_date_matches(summary_date, latest_data_date):
        return False, None
    if summary_price and not (summary_price.startswith("panel") or summary_price in {"close", "panel_close"}):
        return False, None
    return True, "cached_latest_close"


def _summary_matches_market_deployment(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
    summary: dict[str, Any],
) -> tuple[bool, str | None]:
    cfg = _effective_market_config(cfg)
    expected_fold = getattr(cfg, "fold_id", None)
    if expected_fold is not None:
        try:
            if int(summary.get("fold_id")) != int(expected_fold):
                return False, "deployment_fold_changed"
        except (TypeError, ValueError):
            return False, "deployment_fold_missing"

    checkpoint = getattr(status, "checkpoint", None)
    expected_checkpoint = str(getattr(checkpoint, "fingerprint", "") or "").strip()
    if expected_checkpoint and str(summary.get("checkpoint_fingerprint") or "").strip() != expected_checkpoint:
        return False, "deployment_checkpoint_changed"

    expected_config = str(getattr(status, "config_fingerprint", "") or "").strip()
    if expected_config and str(summary.get("config_fingerprint") or "").strip() != expected_config:
        return False, "deployment_config_changed"
    return True, None


def _latest_signal_result_from_artifacts(
    cfg: LiveMarketConfig,
    summary_path: Path,
    summary: dict[str, Any],
    *,
    top_n: int,
    current_capital: float | None = None,
    debug: bool = False,
):
    enriched = _summary_with_capital_context(
        cfg,
        dict(summary),
        current_capital=current_capital,
        reuse_current_performance_snapshot=True,
    )
    message = _latest_signal_message(
        cfg,
        summary_path,
        enriched,
        top_n=top_n,
        current_capital=current_capital,
        debug=debug,
        summary_prepared=True,
    )
    return SimpleNamespace(
        summary=enriched,
        weights_rows=_latest_artifact_rows(enriched, summary_path, "weights_path", "top_positions"),
        rebalance_rows=_latest_artifact_rows(enriched, summary_path, "rebalance_path", "rebalance"),
        decision_rows=_latest_artifact_rows(enriched, summary_path, "decision_explanation_path", "decision_explanations"),
        message=message,
        output_dir=str(summary_path.parent),
    )


def _signal_now_cached_result(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
    *,
    requested_price_source: str,
    top_n: int,
    require_unconstrained_raw_scores: bool = False,
    debug: bool = False,
):
    latest = _latest_market_signal(cfg)
    if latest is None:
        return None
    summary_path, summary = latest
    if not _summary_has_raw_score_contract(
        summary,
        require_unconstrained=require_unconstrained_raw_scores,
    ):
        return None
    reusable, reason = _can_reuse_latest_signal_now(
        cfg,
        status,
        summary,
        requested_price_source=requested_price_source,
    )
    if not reusable:
        return None
    result = _latest_signal_result_from_artifacts(cfg, summary_path, summary, top_n=top_n, debug=debug)
    result.summary["signal_now_cache"] = reason
    return summary_path, result, reason


def _postclose_fast_window_minutes() -> float:
    return max(
        15.0,
        _env_float("STOCKAGENT_POSTCLOSE_FAST_WINDOW_MINUTES", 90.0),
    )


def _postclose_fast_arm_minutes() -> float:
    return max(
        1.0,
        _env_float("STOCKAGENT_POSTCLOSE_FAST_ARM_MINUTES", 10.0),
    )


def _postclose_fast_timeout_seconds() -> float:
    # Leave enough time to resolve and edit the original Discord response
    # before the one-minute product SLO expires.
    return min(
        55.0,
        max(
            5.0,
            _env_float("STOCKAGENT_POSTCLOSE_FAST_TIMEOUT_SECONDS", 50.0),
        ),
    )


def _postclose_fast_price_source(requested_price_source: str | None) -> str | None:
    source = str(requested_price_source or "auto").strip().lower() or "auto"
    if source in {"auto", "tw", "twse", "tpex", "mis", "tw_mis"}:
        # ``tw`` is the diversified source router: official MIS first, then
        # the already-running paper-engine Shioaji session, then direct
        # Shioaji for only the still-missing symbols.
        return "tw"
    if source in {"shioaji", "sj", "sinopac", "永豐"}:
        return "shioaji"
    return None


def _postclose_fast_signal_context(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
    *,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """Resolve the bounded 13:30 provisional-close product window.

    This gate deliberately does not use ``status.market_open``: that value is
    display-cached and can still say open during the first few seconds after
    13:30.  The exchange calendar plus the configured cash close own this
    deadline instead.
    """

    if not bool(getattr(cfg, "day_trade_simulation_enabled", False)):
        return None
    if not _is_tw_daily_signal_market(cfg):
        return None
    timezone_name = str(getattr(cfg, "timezone", None) or "Asia/Taipei")
    local_now = now or datetime.now(ZoneInfo(timezone_name))
    if local_now.tzinfo is None:
        local_now = local_now.replace(tzinfo=ZoneInfo(timezone_name))
    else:
        local_now = local_now.astimezone(ZoneInfo(timezone_name))
    close_minutes = _hhmm_minutes(getattr(cfg, "close_time", None))
    if close_minutes is None:
        return None
    close_at = local_now.replace(
        hour=close_minutes // 60,
        minute=close_minutes % 60,
        second=0,
        microsecond=0,
    )
    elapsed = (local_now - close_at).total_seconds()
    if elapsed < 0.0 or elapsed > _postclose_fast_window_minutes() * 60.0:
        return None
    session_open, _reason = _scheduled_market_session_day(cfg, local_now)
    if not session_open:
        return None
    session_date = local_now.date().isoformat()
    data = getattr(status, "data", None)
    latest = _date_key(
        getattr(data, "last_data_date", None)
        or getattr(data, "panel_date", None)
    )
    if latest and latest > session_date:
        return None
    # Do not gate on generic ``expected_latest_date`` here. Before the
    # configured official data-ready time (typically 13:40), that field is
    # intentionally still the prior session—the exact window this fast causal
    # product exists to bridge.
    if (
        not bool(getattr(status, "market_open", False))
        and _completed_session_receipt_ready(status)
    ):
        # Once the canonical panel has passed its receipt, the ordinary
        # official-close path is both fast and authoritative.
        return None
    return {
        "schema_version": 1,
        "session_date": session_date,
        "close_at": close_at.isoformat(timespec="seconds"),
        "elapsed_since_close_seconds": round(max(0.0, elapsed), 3),
        "deadline": (
            close_at + timedelta(minutes=_postclose_fast_window_minutes())
        ).isoformat(timespec="seconds"),
    }


def _postclose_fast_cache_key(
    cfg: LiveMarketConfig,
    context: dict[str, Any],
    *,
    price_source: str,
    top_n: int,
    min_abs_delta: float,
    include_unconstrained_raw_scores: bool,
) -> str:
    return (
        f"{context['session_date']}:{cfg.market}:{price_source}:"
        f"{int(top_n)}:{float(min_abs_delta):.8g}:"
        f"{int(bool(include_unconstrained_raw_scores))}"
    )


def _clone_live_signal_result(result: Any) -> Any:
    return SimpleNamespace(
        summary=copy.deepcopy(dict(result.summary)),
        weights_rows=copy.deepcopy(list(getattr(result, "weights_rows", []))),
        rebalance_rows=copy.deepcopy(list(getattr(result, "rebalance_rows", []))),
        decision_rows=copy.deepcopy(list(getattr(result, "decision_rows", []))),
        message=str(getattr(result, "message", "")),
        # A provisional result is intentionally memory-only and must never
        # cause the formal latest-signal pointer or portfolio history to move.
        output_dir=None,
    )


def _mark_postclose_fast_preview(
    cfg: LiveMarketConfig,
    result: Any,
    context: dict[str, Any],
    *,
    official_job_key: str | None = None,
) -> Any:
    summary = result.summary
    contract = summary.get("signal_price_contract")
    observation = (
        str(contract.get("model_observation") or "").strip().lower()
        if isinstance(contract, dict)
        else ""
    )
    if observation != "intraday_latest_quote":
        raise BotUserError(
            f"`{cfg.market}` 盤後快速版拒絕非即時行情模型輸入："
            f"model_observation=`{observation or 'missing'}`。"
        )
    source = str(summary.get("price_source") or "").strip().lower()
    if not source or source.startswith("panel"):
        raise BotUserError(
            f"`{cfg.market}` 盤後快速版沒有取得即時來源，拒絕沿用前收價。"
        )
    session_date = str(context["session_date"])
    if _date_key(summary.get("price_timestamp")) != session_date:
        raise BotUserError(
            f"`{cfg.market}` 盤後快速版行情不是同一交易日，拒絕產生訊號。"
        )
    close_at = datetime.fromisoformat(str(context["close_at"]))
    quote_received_at = _parse_time(summary.get("price_response_received_at"))
    if quote_received_at is None or quote_received_at < close_at:
        raise BotUserError(
            f"`{cfg.market}` 盤後快速版缺少收盤後行情接收證明，拒絕沿用盤前快取。"
        )
    feature_cutoff = _date_key(
        summary.get("feature_cutoff_date") or summary.get("panel_data_date")
    )
    if not feature_cutoff or feature_cutoff >= session_date:
        raise BotUserError(
            f"`{cfg.market}` 盤後快速版特徵截止日不符合前一個已驗收交易日："
            f"features_through=`{feature_cutoff or 'missing'}` session=`{session_date}`。"
        )
    coverage = _float_or_none(summary.get("opening_quote_active_coverage"))
    minimum_coverage = min(
        1.0,
        max(
            0.0,
            _env_float("STOCKAGENT_TW_OPENING_MIN_COVERAGE", 0.90),
        ),
    )
    if coverage is None or coverage < minimum_coverage:
        raise BotUserError(
            f"`{cfg.market}` 盤後快速版同日行情覆蓋不足："
            f"coverage=`{coverage if coverage is not None else 'missing'}` "
            f"required=`{minimum_coverage:.2f}`。"
        )
    prior_marker = summary.get("postclose_fast_preview")
    prior_marker = prior_marker if isinstance(prior_marker, dict) else {}
    ready_at = datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei"))
    marker = {
        "schema_version": 1,
        "provisional": True,
        "session_date": session_date,
        "cash_close_at": str(context["close_at"]),
        "cache_ready_at": prior_marker.get("cache_ready_at")
        or ready_at.isoformat(timespec="milliseconds"),
        "cash_close_to_cache_ms": prior_marker.get("cash_close_to_cache_ms")
        if prior_marker.get("cash_close_to_cache_ms") is not None
        else round(
            max(0.0, (ready_at - close_at).total_seconds()) * 1000.0,
            3,
        ),
        "basis": "same_session_last_quote_over_previous_accepted_daily_features",
        "quote_received_at": quote_received_at.isoformat(timespec="milliseconds"),
        "quote_coverage": float(coverage),
        "minimum_quote_coverage": float(minimum_coverage),
        "official_close_receipt_accepted": False,
        "opening_execution_eligible": False,
        "formal_history_eligible": False,
        "official_reconciliation_job": official_job_key,
    }
    summary["postclose_fast_preview"] = marker
    summary["execution_preview_only"] = True
    if isinstance(contract, dict):
        contract["opening_execution_eligible"] = False
        contract["intraday_prices_allowed_in_portfolio_history"] = False
    original_notice = str(summary.get("market_notice") or "").strip()
    summary["postclose_fast_source_notice"] = original_notice or None
    summary["market_notice"] = (
        "13:30 盤後快速暫定版：使用同交易日最後行情與前一個已驗收交易日特徵；"
        "不是官方收盤版、不可寫入正式歷史或視為成交。官方 close receipt 通過後會另行覆核。"
    )
    return result


async def _generate_postclose_fast_signal(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
    context: dict[str, Any],
    *,
    price_source: str,
    top_n: int,
    min_abs_delta: float,
    include_unconstrained_raw_scores: bool,
    debug: bool,
) -> Any:
    refresh_key = f"{context['session_date']}:tw-session-quote"
    force_quote_refresh = bool(
        price_source == "tw"
        and refresh_key not in bot._postclose_fast_quote_refresh_keys
    )
    if force_quote_refresh:
        # Reserve before the first await so simultaneous slash commands cannot
        # each launch a full-universe close sweep.
        bot._postclose_fast_quote_refresh_keys.add(refresh_key)
    try:
        result = await _run_market_signal(
            market=cfg.market,
            price_source=price_source,
            top_n=top_n,
            min_abs_delta=min_abs_delta,
            progress_label=f"postclose-fast:{cfg.market}",
            include_unconstrained_raw_scores=include_unconstrained_raw_scores,
            day_trade_model_observation="latest_quote",
            tw_latest_quote_cache_seconds=max(
                1.0,
                _env_float(
                    "STOCKAGENT_POSTCLOSE_FAST_QUOTE_CACHE_SECONDS",
                    120.0,
                ),
            ),
            tw_latest_quote_force_refresh=force_quote_refresh,
            prepared_status=status,
            write=False,
        )
    except Exception:
        if force_quote_refresh:
            bot._postclose_fast_quote_refresh_keys.discard(refresh_key)
        raise
    _mark_postclose_fast_preview(cfg, result, context)
    return await asyncio.to_thread(
        _enrich_signal_performance_for_discord,
        cfg,
        result,
        max_rows=0,
        debug=debug,
        persist_artifacts=False,
    )


async def _postclose_fast_result(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
    context: dict[str, Any],
    *,
    price_source: str,
    top_n: int,
    min_abs_delta: float,
    include_unconstrained_raw_scores: bool,
    debug: bool,
    official_job_key: str | None = None,
) -> tuple[Any, str]:
    _prune_postclose_fast_state(str(context["session_date"]))
    key = _postclose_fast_cache_key(
        cfg,
        context,
        price_source=price_source,
        top_n=top_n,
        min_abs_delta=min_abs_delta,
        include_unconstrained_raw_scores=include_unconstrained_raw_scores,
    )
    cached = bot._postclose_fast_cache.get(key)
    cache_state = "memory"
    if cached is None:
        cache_state = "generated"
        task = bot._postclose_fast_cache_inflight.get(key)
        if task is None or task.done():
            async def generate_and_cache() -> Any:
                value = await _generate_postclose_fast_signal(
                    cfg,
                    status,
                    context,
                    price_source=price_source,
                    top_n=top_n,
                    min_abs_delta=min_abs_delta,
                    include_unconstrained_raw_scores=include_unconstrained_raw_scores,
                    debug=debug,
                )
                # The producer owns publication: wait_for(shield(...)) may
                # outlive every caller. Do not discard that completed forward
                # and run it again on the next scheduler poll. Retain only CPU
                # result rows, and never repopulate a pruned prior session.
                if bot._postclose_fast_state_date == str(context["session_date"]):
                    bot._postclose_fast_cache[key] = _clone_live_signal_result(value)
                return value

            task = asyncio.create_task(generate_and_cache())
            bot._postclose_fast_cache_inflight[key] = task

            def clear_inflight(done: asyncio.Task[Any], *, cache_key: str = key) -> None:
                if bot._postclose_fast_cache_inflight.get(cache_key) is done:
                    bot._postclose_fast_cache_inflight.pop(cache_key, None)

            task.add_done_callback(clear_inflight)
        cached = await asyncio.wait_for(
            asyncio.shield(task),
            timeout=_postclose_fast_timeout_seconds(),
        )
    result = _clone_live_signal_result(cached)
    _mark_postclose_fast_preview(
        cfg,
        result,
        context,
        official_job_key=official_job_key,
    )
    result = await asyncio.to_thread(
        _enrich_signal_performance_for_discord,
        cfg,
        result,
        max_rows=0,
        debug=debug,
        persist_artifacts=False,
    )
    result.summary["signal_now_cache"] = f"postclose_fast_{cache_state}"
    return result, cache_state


def _summary_has_raw_score_contract(
    summary: dict[str, Any],
    *,
    require_unconstrained: bool = False,
) -> bool:
    contract = summary.get("score_contract")
    if not isinstance(contract, dict):
        return False
    try:
        valid = int(contract.get("schema_version", 0)) >= 1
    except (TypeError, ValueError):
        return False
    if not valid:
        return False
    if require_unconstrained:
        return (
            int(contract.get("schema_version", 0)) >= 2
            and str(contract.get("raw_score_scope") or "")
            == "all_checkpoint_symbols_unmasked"
        )
    return True


def _signal_now_should_refresh_data(status: MarketRuntimeStatus, *, refresh_data: bool) -> bool:
    return bool(refresh_data or not bool(getattr(status.data, "fresh", False)))


def _market_signals(cfg: LiveMarketConfig) -> list[tuple[Path, dict[str, Any]]]:
    cfg = _effective_market_config(cfg)
    root = _resolve_repo_path(cfg.live_output_dir)
    if root is None or not root.exists():
        return []
    signals: list[tuple[Path, dict[str, Any]]] = []
    for path in sorted(root.glob("**/summary.json"), key=lambda item: item.stat().st_mtime):
        try:
            summary = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if isinstance(summary, dict):
            signals.append((path, summary))
    return signals


def _recent_market_signals(cfg: LiveMarketConfig, *, max_summaries: int) -> list[tuple[Path, dict[str, Any]]]:
    cfg = _effective_market_config(cfg)
    root = _resolve_repo_path(cfg.live_output_dir)
    if root is None or not root.exists():
        return []
    try:
        limit = max(1, int(max_summaries))
    except Exception:
        limit = 128
    paths = sorted(root.glob("**/summary.json"), key=lambda item: item.stat().st_mtime, reverse=True)[:limit]
    signals: list[tuple[Path, dict[str, Any]]] = []
    for path in paths:
        try:
            summary = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if isinstance(summary, dict):
            signals.append((path, summary))
    return list(reversed(signals))


_SUMMARY_SCALAR_PATTERN_CACHE: dict[str, re.Pattern[str]] = {}


def _summary_scalar_from_text(text: str, key: str) -> Any:
    pattern = _SUMMARY_SCALAR_PATTERN_CACHE.get(key)
    if pattern is None:
        pattern = re.compile(rf'"{re.escape(key)}"\s*:\s*(".*?"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|null)')
        _SUMMARY_SCALAR_PATTERN_CACHE[key] = pattern
    match = pattern.search(text)
    if match is None:
        return None
    try:
        return json.loads(match.group(1))
    except Exception:
        return None


def _read_summary_metric_fields(path: Path) -> dict[str, Any]:
    try:
        with path.open("r", encoding="utf-8") as handle:
            text = handle.read(256 * 1024)
    except Exception:
        return {}
    keys = (
        "panel_data_date",
        "weights_date",
        "panel_date",
        "asof_date",
        "previous_weights_data_date",
        "previous_weights_date",
        "drift_base_data_date",
        "drift_base_date",
        "portfolio_simple_return",
        "benchmark_simple_return",
        "execution_preview_only",
        "price_source",
        "price_timestamp",
    )
    return {key: _summary_scalar_from_text(text, key) for key in keys}


def _recent_market_signal_metrics(cfg: LiveMarketConfig, *, max_summaries: int) -> list[tuple[Path, dict[str, Any]]]:
    cfg = _effective_market_config(cfg)
    root = _resolve_repo_path(cfg.live_output_dir)
    if root is None or not root.exists():
        return []
    try:
        limit = max(1, int(max_summaries))
    except Exception:
        limit = 128
    paths = sorted(root.glob("**/summary.json"), key=lambda item: item.stat().st_mtime, reverse=True)[:limit]
    return [(path, _read_summary_metric_fields(path)) for path in reversed(paths)]


def _sync_latest_live_weights_to_market_artifact(cfg: LiveMarketConfig) -> str | None:
    latest = _latest_market_signal(cfg)
    if latest is None:
        return None
    summary_path, summary = latest
    if bool(summary.get("execution_preview_only")):
        return None
    status = _runtime_status_for_display(cfg)
    deployment_ok, reason = _summary_matches_market_deployment(cfg, status, summary)
    if not deployment_ok:
        print(
            f"[live-weights:{cfg.market}] skip artifact from another deployment: {reason}",
            flush=True,
        )
        return None
    weights_path = _summary_artifact_path(summary, "weights_path", summary_path)
    if weights_path is None or not weights_path.exists():
        return None
    try:
        rows = _read_parquet_rows(weights_path)
        target = _market_formal_history_target(cfg)
        fold = target[0] if target is not None else _market_fold_dir(cfg)
        return write_live_weights_history(fold, summary, rows)
    except Exception as exc:
        _log_exception(f"sync_live_weights:{cfg.market}", exc)
        return None


def _summary_data_date_key(summary: dict[str, Any]) -> str | None:
    for key in ("weights_date", "panel_data_date", "panel_date", "asof_date"):
        raw = summary.get(key)
        if raw:
            text = str(raw).replace("T", " ").strip()
            return text[:10] if len(text) >= 10 else text
    return None


def _market_has_live_signal_for_date(cfg: LiveMarketConfig, date_text: str | None) -> bool:
    if not date_text:
        return False
    target = str(date_text).replace("T", " ").strip()[:10]
    if not target:
        return False
    for _, summary in _recent_market_signal_metrics(cfg, max_summaries=128):
        if _summary_data_date_key(summary) == target:
            return True
    return False


def _market_has_panel_close_signal_for_date(
    cfg: LiveMarketConfig,
    date_text: str | None,
) -> bool:
    if not date_text:
        return False
    target = str(date_text).replace("T", " ").strip()[:10]
    for _, summary in _recent_market_signal_metrics(cfg, max_summaries=128):
        source = str(summary.get("price_source") or "").strip().lower()
        if (
            _summary_data_date_key(summary) == target
            and (source == "panel" or source.startswith("panel_"))
        ):
            return True
    return False


def _formal_history_latest_date(cfg: LiveMarketConfig) -> str | None:
    path = _formal_returns_artifact_path(cfg)
    if path is None or not path.exists():
        return None
    try:
        import polars as pl

        frame = pl.scan_parquet(path) if path.suffix == ".parquet" else pl.scan_csv(path)
        value = frame.select(pl.col("date").max()).collect().item()
    except Exception:
        return None
    parsed = _history_datetime(value)
    return parsed.date().isoformat() if parsed is not None else None


def _formal_history_completed_date(cfg: LiveMarketConfig) -> str | None:
    """A returns table is not a completion receipt for the full fold workflow.

    Reports can fail after new returns have already been written, leaving an
    older ``fold_complete.json`` behind. Use the canonical, model-free path
    contract and matching receipt coverage before skipping expensive inference.
    This cheap scheduling gate does not replace full artifact conformance or
    checkpoint/source-semantic validation.
    """

    latest = _formal_history_latest_date(cfg)
    if latest is None:
        return None
    try:
        from stockagent.training.lifecycle import TrainingArtifactLayout

        fold_dir = _market_fold_dir(cfg)
        marker_path = fold_dir / "fold_complete.json"
        marker_stat = marker_path.stat()
        with marker_path.open("r", encoding="utf-8") as handle:
            marker = json.loads(handle.read(64 * 1024))
        if not isinstance(marker, dict):
            return None
        fold_id = int(marker["fold_id"])
        layout = TrainingArtifactLayout(fold_dir.parent)
        if (
            marker.get("status") != "complete"
            or int(marker.get("artifact_scope_version", 0)) < 2
            or marker.get("test_scope") != "full_horizon"
            or marker.get("deployment_scope") != "stitched_deployment"
            or marker.get("test_date_end") != latest
            or layout.fold_dir(fold_id) != fold_dir
            or (
                getattr(cfg, "fold_id", None) is not None
                and int(cfg.fold_id) != fold_id
            )
        ):
            return None
        for path in layout.required_fold_paths(fold_id):
            if not path.is_file() or path.stat().st_size <= 0:
                return None
        returns_path = _formal_returns_artifact_path(cfg)
        current_marker_stat = marker_path.stat()
        if (
            returns_path is None
            or returns_path.stat().st_mtime_ns > marker_stat.st_mtime_ns
            or (
                current_marker_stat.st_dev,
                current_marker_stat.st_ino,
                current_marker_stat.st_mtime_ns,
                current_marker_stat.st_size,
            ) != (
                marker_stat.st_dev,
                marker_stat.st_ino,
                marker_stat.st_mtime_ns,
                marker_stat.st_size,
            )
        ):
            return None
    except (OSError, ValueError, TypeError, OverflowError, KeyError, MarketUnsupportedError):
        return None
    return latest


def _previous_source_session_date(
    cfg: LiveMarketConfig,
    target_date: str | None,
) -> str | None:
    target_key = _date_key(target_date)
    if not target_key:
        return None
    try:
        train_config = load_config(_resolve_repo_path(cfg.config_path) or cfg.config_path)
        parquet_root = _resolve_repo_path(train_config.data.parquet_root)
        benchmark = str(train_config.data.benchmark_name or "").strip()
        if parquet_root is None or not benchmark:
            return None
        path = parquet_root / f"{benchmark}_features.parquet"
        if not path.is_file():
            return None

        import polars as pl

        dates = (
            pl.scan_parquet(path)
            .select(pl.col("date").cast(pl.Date, strict=False).alias("date"))
            .filter(pl.col("date") < pl.lit(target_key).str.to_date())
            .select(pl.col("date").max())
            .collect()
            .item()
        )
    except Exception:
        return None
    parsed = _history_datetime(dates)
    return parsed.date().isoformat() if parsed is not None else None


def _artifact_backfill_is_current(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
    execution_mode: str,
) -> bool:
    if not bool(getattr(status.data, "fresh", False)):
        return False
    target_date = (
        status.data.expected_latest_date
        or status.data.last_data_date
        or status.data.panel_date
    )
    target_key = _date_key(target_date)
    if not target_key:
        return False
    if execution_mode == "naive":
        required_formal = _previous_source_session_date(cfg, target_key)
        if not required_formal:
            return False
        formal_latest = _formal_history_completed_date(cfg)
        formal_ready = bool(
            required_formal
            and formal_latest
            and formal_latest >= required_formal
        )
        return formal_ready and _market_has_panel_close_signal_for_date(
            cfg,
            target_key,
        )
    if execution_mode == "tw_day_trade":
        formal_latest = _formal_history_completed_date(cfg)
        return bool(
            formal_latest
            and formal_latest >= target_key
            and _market_has_panel_close_signal_for_date(cfg, target_key)
        )
    return _market_has_live_signal_for_date(cfg, target_key)


def _formal_history_timeout_seconds(cfg: LiveMarketConfig) -> int:
    """Keep heavy fold inference independent from short activation commands."""

    configured = getattr(cfg, "formal_history_timeout_seconds", None)
    if configured is None:
        configured = max(
            900,
            int(getattr(cfg, "pre_signal_timeout_seconds", 900) or 900),
        )
    return max(60, int(configured))


def _preflight_formal_history_calendar(cfg: LiveMarketConfig) -> None:
    """Reject a proven partial factorized calendar before starting train.py.

    A live-tail projection is valid for its own consumer, not full-history
    inference. The configured benchmark supplies the canonical BASE calendar
    (panel.py may add official sessions). This is only an early rejection gate:
    member hashes, complete axes and source semantics remain with the trainer.
    Unknown/non-benchmark calendars still use that canonical validation.
    """

    config_path = _resolve_repo_path(cfg.config_path) or Path(cfg.config_path)
    if not config_path.is_file():
        return  # Let the canonical command diagnose absent/non-file configs.
    train_config = load_config(config_path)
    raw_manifest = getattr(train_config.data, "factorized_feature_manifest", "")
    if not raw_manifest:
        return
    manifest_path = _resolve_repo_path(raw_manifest) or Path(raw_manifest)
    try:
        with manifest_path.open("rb") as handle:
            payload = handle.read(16 * 1024 * 1024 + 1)
        if len(payload) > 16 * 1024 * 1024:
            raise ValueError("factorized manifest exceeds the bounded preflight reader")
        manifest = json.loads(payload)
        dates = manifest["dates"]
        if (
            not isinstance(dates, list) or not dates
            or not all(isinstance(day, str) and date.fromisoformat(day).isoformat() == day for day in dates)
            or dates != sorted(set(dates))
        ):
            raise ValueError("factorized dates must be nonempty unique ordered ISO dates")
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise BotUserError(f"`{cfg.market}` formal history input calendar is invalid: {exc}") from exc

    benchmark = str(getattr(train_config.data, "benchmark_name", "") or "")
    if not benchmark or Path(benchmark).name != benchmark:
        return
    parquet_root = _resolve_repo_path(train_config.data.parquet_root)
    if parquet_root is None:
        return
    benchmark_path = parquet_root / f"{benchmark}_features.parquet"
    if not benchmark_path.is_file():
        return

    import polars as pl

    calendar = pl.scan_parquet(benchmark_path).select(
        pl.col("date").cast(pl.Date, strict=False).alias("date")
    ).drop_nulls()
    start = getattr(train_config.data, "panel_start_date", None)
    if start:
        calendar = calendar.filter(pl.col("date") >= pl.lit(date.fromisoformat(start)))
    required = calendar.unique().sort("date").collect()["date"].to_list()
    available = set(dates)
    missing = [day.isoformat() for day in required if day.isoformat() not in available]
    if missing:
        raise BotUserError(
            f"`{cfg.market}` full formal history requires its complete factorized "
            f"calendar; configured projection covers {len(dates)} dates "
            f"({dates[0]}..{dates[-1]}) but omits {len(missing)} benchmark sessions "
            f"({missing[0]}..{missing[-1]}). Prepare the full source scope; "
            "refusing a shortened history or repeated model startup."
        )

    # The feature manifest is an upper bound on the panel calendar.  A live
    # projection may cover the requested output year but still omit the saved
    # checkpoint's validation year.  Reject that proven mismatch before the
    # trainer builds the wide panel and physical source cache; do not relabel
    # missing prior observations or silently substitute a different fold.
    if getattr(train_config, "walk_forward", None) is not None:
        checkpoint_path = _market_model_checkpoint(cfg)
        if checkpoint_path is not None:
            from stockagent.data.walkforward import (
                build_checkpoint_inference_fold,
                year_boundary_offset_sessions,
            )
            from stockagent.training.runtime import load_checkpoint

            try:
                checkpoint = load_checkpoint(checkpoint_path)
                filtered_dates = [day for day in dates if not start or day >= start]
                checkpoint_fold = build_checkpoint_inference_fold(
                    np.asarray(filtered_dates, dtype="datetime64[D]"),
                    checkpoint,
                    year_boundary_offset_sessions=year_boundary_offset_sessions(train_config),
                )
                requested_fold = getattr(cfg, "fold_id", None)
                if requested_fold is not None and checkpoint_fold.fold_id != int(requested_fold):
                    raise ValueError(
                        f"requested fold={int(requested_fold)} differs from "
                        f"checkpoint fold={checkpoint_fold.fold_id}"
                    )
            except (OSError, TypeError, ValueError, RuntimeError) as exc:
                raise BotUserError(
                    f"`{cfg.market}` formal history checkpoint/calendar preflight "
                    f"failed for {checkpoint_path}: {exc}. Preserve the original "
                    "checkpoint and provide its required validation/test input "
                    "history; prior context does not expand the requested replay output."
                ) from exc


def _formal_history_compile_cache_namespace() -> str:
    """Separate operational compiler caches at every relevant ABI boundary."""

    def distribution_version(name: str) -> str:
        try:
            return importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            return "missing"

    epoch = _env("STOCKAGENT_FORMAL_HISTORY_COMPILE_CACHE_EPOCH", "v1") or "v1"
    identity = (
        f"formal-history-{epoch}-py{sys.version_info.major}.{sys.version_info.minor}"
        f"-torch{distribution_version('torch')}"
        f"-triton{distribution_version('triton')}"
    )
    return re.sub(r"[^A-Za-z0-9._-]+", "-", identity).strip(".-")


def _formal_history_train_command() -> list[str]:
    """Never mix a frozen service's packages with an unpinned root trainer."""
    release = os.environ.get("STOCKAGENT_SERVICE_CODE_RELEASE")
    if not release:
        return [sys.executable, str(ROOT / "train.py")]
    from stockagent.live.service_code_release import verify_frozen_source

    try:
        proof = verify_frozen_source(Path(release), ROOT)
        manifest = json.loads(Path(proof["receipt"]).read_bytes())
        files = manifest["code"]["files"]
        required = {"train.py", "scripts/run_frozen_formal_history.py"}
        missing = sorted(required - set(files))
        if missing:
            raise ValueError(f"release lacks frozen formal-history code: {missing}")
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        raise BotUserError(
            f"formal history requires a verified same-version trainer: {exc}. "
            "Keep maintenance degraded until a compatible release is admitted."
        ) from exc
    return [sys.executable, str(ROOT / "scripts/run_frozen_formal_history.py"),
            "--release", proof["receipt"], "--"]


def _run_formal_history_backfill(cfg: LiveMarketConfig, status: MarketRuntimeStatus) -> bool:
    target_date = (
        getattr(status.data, "expected_latest_date", None)
        or status.data.last_data_date
        or status.data.panel_date
    )
    target_key = str(target_date or "").replace("T", " ")[:10]
    latest_key = _formal_history_completed_date(cfg)
    if target_key and latest_key and latest_key >= target_key:
        return False
    train_command = _formal_history_train_command()
    _preflight_formal_history_calendar(cfg)
    fold_id = cfg.fold_id
    if fold_id is None:
        checkpoint = _market_model_checkpoint(cfg)
        if checkpoint is not None:
            match = re.fullmatch(r"fold_(\d+)", checkpoint.parent.name)
            if match:
                fold_id = int(match.group(1))
    if fold_id is None:
        raise BotUserError(
            f"`{cfg.market}` formal history backfill cannot resolve fold_id "
            "from config or checkpoint path"
        )

    config_path = _resolve_repo_path(cfg.config_path) or Path(cfg.config_path)
    output_dir = _resolve_repo_path(cfg.output_dir) if cfg.output_dir else None
    target = _market_formal_history_target(cfg)
    if target is not None:
        _validate_formal_history_research_contract(cfg)
        from stockagent.live.formal_history_artifacts import prepare_history_target
        output_dir = prepare_history_target(*target, checkpoint=_market_model_checkpoint(cfg))
    command = [
        *train_command,
        "--config",
        str(config_path),
        "--mode",
        "infer",
        "--start-fold",
        str(int(fold_id)),
        "--max-folds",
        "1",
        "--multi-gpu-strategy",
        "none",
        "--no-explain-after-each-fold",
        "--no-postprocess-benchmark-after-fold",
    ]
    if output_dir is not None:
        command.extend(["--output-dir", str(output_dir)])
    if _market_execution_mode(cfg) == "tw_day_trade":
        # The isolated maintenance owner also reads this policy before source
        # preparation. Keep one bounded policy parser and one canonical CLI.
        from scripts.run_discord_artifact_maintenance import _current_history_year
        history_year = _current_history_year()
        if history_year is not None:
            command.extend(["--inference-year", str(history_year)])
    print(
        f"[formal-history] market={cfg.market} latest={latest_key or 'none'} "
        f"target={target_key or 'unknown'} "
        f"timeout_seconds={_formal_history_timeout_seconds(cfg)} "
        f"command={' '.join(command)}",
        flush=True,
    )
    timeout_seconds = _formal_history_timeout_seconds(cfg)
    read_fd = write_fd = None
    pending_token = secrets.token_hex(16)
    try:
        child_env = {
            **os.environ,
            "PYTHONUNBUFFERED": "1",
            "STOCKAGENT_COMPILE_CACHE_NAMESPACE": (
                _formal_history_compile_cache_namespace()
            ),
        }
        child_options: dict[str, Any] = {}
        if os.name == "posix":
            read_fd, write_fd = os.pipe()
            child_env["STOCKAGENT_TW_SOURCE_PENDING_PIPE"] = str(write_fd)
            child_env["STOCKAGENT_TW_SOURCE_PENDING_TOKEN"] = pending_token
            child_options["pass_fds"] = (write_fd,)
        completed = subprocess.run(
            command,
            cwd=ROOT,
            env=child_env,
            timeout=timeout_seconds,
            check=False,
            **child_options,
        )
        if completed.returncode != 0 and read_fd is not None:
            pending = read_maintenance_pending_from_child(read_fd, pending_token)
            if pending is not None:
                raise pending
    except subprocess.TimeoutExpired as exc:
        raise BotUserError(
            f"`{cfg.market}` formal history inference timed out after "
            f"{timeout_seconds}s"
        ) from exc
    finally:
        if write_fd is not None:
            os.close(write_fd)
        if read_fd is not None:
            os.close(read_fd)
    if completed.returncode != 0:
        raise BotUserError(
            f"`{cfg.market}` formal history inference failed rc={completed.returncode}"
        )
    refreshed = _formal_history_completed_date(cfg)
    execution_mode = _market_execution_mode(cfg)
    # Naive row t is evaluated with close[t] -> close[t+1], so a source panel
    # ending on target day normally yields canonical tables through the prior
    # trading row. The target day's close signal is generated immediately
    # afterwards and is the only live row allowed to extend formal history.
    if execution_mode == "naive" and refreshed is None:
        raise BotUserError(f"`{cfg.market}` formal history produced no dated rows")
    if (
        execution_mode != "naive"
        and target_key
        and (not refreshed or refreshed < target_key)
    ):
        raise BotUserError(
            f"`{cfg.market}` formal history remains stale after inference: "
            f"latest={refreshed or 'none'} target={target_key}"
        )
    print(f"[formal-history] completed market={cfg.market} latest={refreshed}", flush=True)
    return True


# Compatibility name for focused callers/tests that predate Naive formal backfill.
def _validate_formal_history_research_contract(cfg: LiveMarketConfig) -> None:
    """A reporting runner must implement the selected research-cost ABI too."""
    checkpoint = _market_model_checkpoint(cfg)
    if checkpoint is None:
        raise MarketUnsupportedError(cfg)
    source = checkpoint.parent / "mode_artifact_contract.json"
    if not source.is_file():
        return
    with source.open("rb") as stream:
        body = stream.read(64 * 1024 + 1)
    if len(body) > 64 * 1024:
        raise BotUserError("selected model contract exceeds the bounded reader")
    expected = (json.loads(body).get("mode_details") or {}).get("short_limit_up_close_penalty")
    if expected is None:
        return
    from stockagent.training.trainer import _mode_artifact_contract_for_config
    path = _resolve_repo_path(cfg.config_path) or Path(cfg.config_path)
    actual = _mode_artifact_contract_for_config(_load_experiment_config_cached(str(path)))
    if (actual.get("mode_details") or {}).get("short_limit_up_close_penalty") != expected:
        raise BotUserError("formal-history runner does not implement the selected research cost contract; original model preserved")


_run_day_trade_settlement_backfill = _run_formal_history_backfill


def _reference_root(cfg: LiveMarketConfig) -> Path:
    root = resolved_live_output_dir(cfg)
    return root if root.is_absolute() else ROOT / root


def _accepted_close_reference_generation(status: MarketRuntimeStatus) -> ReferenceGeneration | None:
    """Bind a close result to the actual accepted close publication, not today()."""
    if not _completed_session_receipt_ready(status) or not status.data.fresh:
        return None
    receipt_path, _ = _completed_session_receipt_paths()
    receipt = json.loads(receipt_path.read_bytes())
    day = _completed_session_target_date(status)
    if (receipt.get("status") != "ok" or receipt.get("expected_date") != day
            or receipt.get("price_anchor") != "official_session_close"
            or receipt.get("after", {}).get("current") is not True):
        return None
    phase = receipt["source_publication_phase"]
    published = receipt["source_publication_completed_at_taipei"]
    return ReferenceGeneration("close", day, day,
        generation_digest([day, phase, published]), published)


def _committed_reference(cfg: LiveMarketConfig, phase: str):
    try:
        return read_committed_reference(_reference_root(cfg), market=cfg.market, phase=phase)
    except (OSError, KeyError, TypeError, ValueError):
        return None


def _run_tw_close_reference_sync(cfg: LiveMarketConfig, status: MarketRuntimeStatus, *,
                                 reconcile_gateway_cache_status: bool) -> LiveSignalResult | None:
    experiment = load_config_cached(cfg.config_path)
    with live_tw_public_source_read_guard(experiment.data.parquet_root):
        generation = _accepted_close_reference_generation(status)
        if generation is None:
            return None
        prior = _committed_reference(cfg, "close")
        if prior is not None and prior[0] == generation:
            reusable, _ = _can_reuse_latest_signal_now(cfg, status, prior[3], requested_price_source="panel")
            if reusable:
                if reconcile_gateway_cache_status:
                    _record_official_postclose_cache_ready(cfg, prior[3], reused=True)
                return None
    label = f"postclose-cache:{cfg.market}"
    with _MODEL_INFERENCE_LOCK.claim(owner=label, priority=3):
        try:
            projection = generate_live_signal(
                **cfg.signal_kwargs(price_source="panel", panel_date=generation.price_date,
                    live_output_dir=_reference_root(cfg) / "daily_references" / "rolling_close",
                    market_notice=_market_notice(status), publish_latest=False,
                    progress_callback=_ConsoleProgress(prefix=label)
                        if _env_bool("STOCKAGENT_BOT_PROGRESS", True) else None,
                    progress_label=label, ensure_previous_signal=False,
                    previous_signal_backfill_limit=0, use_completed_session_cache=True,
                    defer_rich_artifacts=True),
                _defer_cpu_projection=True,
                _capture_close_reference=True,
            )
        finally:
            _release_completed_inference_cache_owned()
    result = projection.finish()
    finalize_live_signal_artifacts(result)
    with live_tw_public_source_read_guard(experiment.data.parquet_root):
        reusable, _ = _can_reuse_latest_signal_now(cfg, status, result.summary, requested_price_source="panel")
        if not reusable or _accepted_close_reference_generation(status) != generation:
            raise TWReferenceRevisionChanged("close source changed before reference publication")
        publish_reference(_reference_root(cfg), market=cfg.market, generation=generation,
                          summary_path=Path(result.output_dir) / "summary.json",
                          observed_at=datetime.now(REFERENCE_TZ),
                          after_commit=result.capture_committed_reference)
    if reconcile_gateway_cache_status:
        _record_official_postclose_cache_ready(cfg, result.summary, reused=False)
    return result


class TWReferenceRevisionChanged(RuntimeError):
    """An observation changed after admission; keep the previous reference."""


def _run_completed_session_signal_cache_sync(
    cfg: LiveMarketConfig,
    *,
    reconcile_gateway_cache_status: bool = False,
) -> LiveSignalResult | None:
    """Publish the cheap latest-close signal before full-history maintenance.

    The isolated artifact worker does not own the Gateway's process-local
    provisional-cache telemetry. Only a Gateway caller reconciles that domain.
    """

    cfg = _effective_market_config(cfg)
    status = _ensure_signal_ready(cfg)
    if not _completed_session_signal_path(cfg, status):
        return None
    if getattr(cfg, "day_trade_simulation_enabled", False):
        return _run_tw_close_reference_sync(cfg, status,
            reconcile_gateway_cache_status=reconcile_gateway_cache_status)
    if not _completed_session_receipt_ready(status) or not status.data.fresh:
        return None
    target_date = _date_key(
        status.data.expected_latest_date
        or status.data.last_data_date
        or status.data.panel_date
    )
    if not target_date:
        return None
    # Inspect the canonical pointer once, not 128 historical summaries every
    # minute. A date match alone cannot prove same-day source revision reuse.
    latest = _latest_market_signal(cfg)
    if latest is not None:
        summary_path, summary = latest
        weights_path = _summary_artifact_path(summary, "weights_path", summary_path)
        reusable, _reason = _can_reuse_latest_signal_now(
            cfg, status, summary, requested_price_source="panel")
        if (reusable and _summary_data_date_key(summary) == target_date
                and not summary.get("postclose_fast_preview")
                and weights_path is not None and weights_path.is_file()):
            if reconcile_gateway_cache_status:
                _record_official_postclose_cache_ready(cfg, summary, reused=True)
            return None
    progress_label = f"postclose-cache:{cfg.market}"
    progress_callback = (
        _ConsoleProgress(prefix=progress_label)
        if _env_bool("STOCKAGENT_BOT_PROGRESS", True)
        else None
    )
    with _MODEL_INFERENCE_LOCK.claim(owner="postclose-cache:" + cfg.market, priority=3):
        try:
            result = generate_live_signal(
                **cfg.signal_kwargs(
                    price_source="panel",
                    market_notice=_market_notice(status),
                    progress_callback=progress_callback,
                    progress_label=progress_label,
                    ensure_previous_signal=False if getattr(cfg, "day_trade_simulation_enabled", False) else None,
                    previous_signal_backfill_limit=0 if getattr(cfg, "day_trade_simulation_enabled", False) else None,
                    use_completed_session_cache=bool(
                        getattr(cfg, "day_trade_simulation_enabled", False)),
                )
            )
        finally:
            _release_completed_inference_cache_owned()
    result = _enrich_signal_performance_for_discord(
        cfg,
        result,
        max_rows=0,
    )
    _sync_latest_live_weights_to_market_artifact(cfg)
    if reconcile_gateway_cache_status:
        _record_official_postclose_cache_ready(cfg, result.summary, reused=False)
    return result


def _record_official_postclose_cache_ready(
    cfg: LiveMarketConfig,
    summary: dict[str, Any],
    *,
    reused: bool,
) -> None:
    """Reconcile today's telemetry from a verified official-close cache only."""

    session_date = _summary_data_date_key(summary)
    today = datetime.now(ZoneInfo(getattr(cfg, "timezone", None) or bot.tz.key)).date().isoformat()
    if not bool(getattr(cfg, "day_trade_simulation_enabled", False)) or session_date != today:
        return
    _write_postclose_fast_cache_status_best_effort(
        cfg,
        session_date=session_date,
        phase="cache",
        status="ready",
        details={
            "reason": "official_completed_session_cache_ready",
            "signal_id": summary.get("signal_id"),
            "panel_date": session_date,
            "reused_verified_cache": reused,
            "provisional_needed": False,
            "official_reconciliation": "completed",
            "formal_history_eligible": False,
        },
    )


def _run_artifact_backfill_sync(cfg: LiveMarketConfig) -> LiveSignalResult | None:
    cfg = _effective_market_config(cfg)
    status = _ensure_signal_ready(cfg)
    execution_mode = _market_execution_mode(cfg)
    if _artifact_backfill_is_current(cfg, status, execution_mode):
        _sync_latest_live_weights_to_market_artifact(cfg)
        return None
    if execution_mode in {"naive", "tw_day_trade"}:
        if not status.data.fresh:
            try:
                _run_pre_signal_command(cfg)
            except BotUserError:
                # Some auxiliary official datasets may be temporarily unavailable
                # even after the canonical stock OHLCV has already advanced.
                _clear_runtime_status_cache()
                refreshed_status = _runtime_status(cfg)
                if not refreshed_status.data.fresh:
                    raise
            _clear_runtime_status_cache()
            status = _runtime_status(cfg)
        _require_fresh_data_for_artifact_generation(cfg, status)
        target_date = (
            status.data.expected_latest_date
            or status.data.last_data_date
            or status.data.panel_date
        )
        if _artifact_backfill_is_current(cfg, status, execution_mode):
            _sync_latest_live_weights_to_market_artifact(cfg)
            return None
        _run_formal_history_backfill(cfg, status)
        if execution_mode in {"naive", "tw_day_trade"}:
            if _artifact_backfill_is_current(cfg, status, execution_mode):
                _sync_latest_live_weights_to_market_artifact(cfg)
                return None
            progress_label = f"backfill:{cfg.market}:panel-close"
            progress_callback = (
                _ConsoleProgress(prefix=progress_label)
                if _env_bool("STOCKAGENT_BOT_PROGRESS", True)
                else None
            )
            result = _run_market_signal_sync(
                market=cfg.market, price_source="panel", prepared_status=status,
                progress_callback=progress_callback, progress_label=progress_label,
            )
            _sync_latest_live_weights_to_market_artifact(cfg)
            return result
        return None
    resolved_price_source = _auto_signal_price_source(cfg, status, "auto")
    if resolved_price_source:
        target_date = datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei")).date().isoformat()
        if _market_has_live_signal_for_date(cfg, target_date):
            _sync_latest_live_weights_to_market_artifact(cfg)
            return None
        progress_label = f"backfill:{cfg.market}:close"
        progress_callback = _ConsoleProgress(prefix=progress_label) if _env_bool("STOCKAGENT_BOT_PROGRESS", True) else None
        result = generate_live_signal(
            **cfg.signal_kwargs(
                price_source=resolved_price_source,
                market_notice=_market_notice(status),
                progress_callback=progress_callback,
                progress_label=progress_label,
            )
        )
        _sync_latest_live_weights_to_market_artifact(cfg)
        return result

    if not status.data.fresh:
        _run_pre_signal_command(cfg)
        _clear_runtime_status_cache()
        status = _runtime_status(cfg)
    _require_fresh_data_for_artifact_generation(cfg, status)
    target_date = status.data.expected_latest_date or status.data.last_data_date or status.data.panel_date
    if _market_has_live_signal_for_date(cfg, target_date):
        _sync_latest_live_weights_to_market_artifact(cfg)
        return None
    progress_label = f"backfill:{cfg.market}"
    progress_callback = _ConsoleProgress(prefix=progress_label) if _env_bool("STOCKAGENT_BOT_PROGRESS", True) else None
    result = _run_market_signal_sync(
        market=cfg.market, price_source="panel", prepared_status=status,
        progress_callback=progress_callback, progress_label=progress_label,
    )
    _sync_latest_live_weights_to_market_artifact(cfg)
    return result


def _summary_artifact_path(summary: dict[str, Any], key: str, summary_path: Path | None = None) -> Path | None:
    raw = summary.get(key)
    if raw:
        path = _resolve_repo_path(str(raw))
        if path is not None:
            return path
    if summary_path is not None:
        fallback_names = {
            "decision_explanation_path": "decision_explanations.parquet",
            "weights_path": "target_weights.parquet",
            "rebalance_path": "rebalance.parquet",
            "decision_report_path": "decision_report.md",
            "decision_explanation_markdown_path": "decision_explanations.md",
        }
        name = fallback_names.get(key)
        if name:
            return summary_path.parent / name
    return None


def _reconcile_artifact_backfill_if_current(
    cfg: LiveMarketConfig,
    *,
    key: str,
    market: str,
) -> bool:
    """Clear a stale failure immediately when final artifacts already prove recovery."""

    try:
        effective = _effective_market_config(cfg)
        status = _ensure_signal_ready(effective)
        execution_mode = _market_execution_mode(effective)
        if not _artifact_backfill_is_current(effective, status, execution_mode):
            if bool(getattr(status.data, "fresh", False)):
                _invalidate_ready_artifact_backfill(key, market)
            return False
        _sync_latest_live_weights_to_market_artifact(effective)
    except Exception:
        return False
    bot._last_artifact_backfill_keys.add(key)
    _finish_artifact_backfill(key, market, status="ready")
    print(
        f"[artifact-backfill] market={market} status=reconciled_current_artifact",
        flush=True,
    )
    return True


def _invalidate_ready_artifact_backfill(key: str, market: str) -> bool:
    """CAS an obsolete ready hint back to retryable, preserving its receipt.

    The small controller treats durable ready keys as terminal. A failed
    current-proof readback must therefore invalidate that hint, not leave a
    repaired job permanently deferred. Never overwrite a concurrent running
    job or existing failure/backoff.
    """

    observed = datetime.now().astimezone().isoformat(timespec="seconds")
    with _artifact_backfill_status_guard():
        payload = _load_artifact_backfill_status()
        job = (payload.get("jobs") or {}).get(str(key))
        if not isinstance(job, dict) or job.get("status") != "ready" or job.get("market") != market:
            return False
        job["prior_ready_receipt"] = {
            name: job.get(name) for name in ("status", "attempt", "run_id", "completed_at")
        }
        job.update(
            status="failed", next_retry_at=observed, retry_delay_seconds=0,
            error_type="ArtifactCompletionProofError",
            error_message="Current canonical artifact completion proof is missing or stale",
            ready_invalidated_at=observed, ready_invalidated_by_run_id=_BOT_RUN_ID,
        )
        payload["updated_at"] = observed
        _write_artifact_backfill_status(payload)
    bot._last_artifact_backfill_keys.discard(key)
    return True


def _read_parquet_rows(path: Path) -> list[dict[str, Any]]:
    import polars as pl

    if not path.exists():
        raise FileNotFoundError(path)
    revision = _path_revision(path)
    if revision is not None:
        with _ARTIFACT_ROWS_CACHE_LOCK:
            cached = _ARTIFACT_ROWS_CACHE.get(str(path))
        if cached is not None and cached[0] == revision:
            return [dict(row) for row in cached[1]]
    rows = pl.read_parquet(path).to_dicts()
    if revision is not None:
        with _ARTIFACT_ROWS_CACHE_LOCK:
            if len(_ARTIFACT_ROWS_CACHE) >= 64:
                _ARTIFACT_ROWS_CACHE.pop(next(iter(_ARTIFACT_ROWS_CACHE)))
            _ARTIFACT_ROWS_CACHE[str(path)] = (revision, rows)
    return [dict(row) for row in rows]


def _latest_signal_or_raise(cfg: LiveMarketConfig) -> tuple[Path, dict[str, Any]]:
    latest = _latest_market_signal(cfg)
    if latest is None:
        raise BotUserError(f"`{cfg.market}` 尚無 live signal，請先跑 `/signal_now market:{cfg.market}`。")
    return latest


def _latest_artifact_rows(
    summary: dict[str, Any],
    summary_path: Path,
    key: str,
    fallback_key: str,
) -> list[dict[str, Any]]:
    path = _summary_artifact_path(summary, key, summary_path)
    if path is not None and path.exists():
        return _read_parquet_rows(path)
    fallback = summary.get(fallback_key)
    return list(fallback) if isinstance(fallback, list) else []


def _row_weight_value(row: dict[str, Any], *keys: str) -> float:
    for key in keys:
        value = _float_or_none(row.get(key))
        if value is not None:
            return value
    return 0.0


def _row_matches_watchlist(row: dict[str, Any], watchlist: list[str]) -> bool:
    if not watchlist:
        return True
    symbol = _normalize_watch_symbol(row.get("symbol"))
    name = str(row.get("name") or "").strip().lower()
    for item in watchlist:
        needle = _normalize_watch_symbol(item)
        if not needle:
            continue
        if needle == symbol or needle in symbol or symbol in needle:
            return True
        if needle.lower() and needle.lower() in name:
            return True
    return False


def _filter_watchlist_rows(rows: list[dict[str, Any]], watchlist: list[str]) -> list[dict[str, Any]]:
    if not watchlist:
        return rows
    return [row for row in rows if _row_matches_watchlist(row, watchlist)]


def _signal_action_mix(summary: dict[str, Any], rows: list[dict[str, Any]] | None = None) -> str:
    data = rows
    if data is None:
        raw = summary.get("rebalance")
        data = list(raw) if isinstance(raw, list) else []
    return _action_count_text(data)


def _latest_signal_message(
    cfg: LiveMarketConfig,
    summary_path: Path,
    summary: dict[str, Any],
    *,
    top_n: int = 8,
    current_capital: float | None = None,
    debug: bool = False,
    summary_prepared: bool = False,
) -> str:
    del summary_path
    enriched = (
        dict(summary)
        if summary_prepared
        else _summary_with_capital_context(
            cfg,
            summary,
            current_capital=current_capital,
        )
    )
    message = format_signal_message(enriched, max_rows=max(0, int(top_n)), debug=debug)
    return _prepend_sanity_notice(message, cfg, enriched)


def _latest_changes_pages(
    cfg: LiveMarketConfig,
    summary_path: Path,
    summary: dict[str, Any],
    *,
    action: str = "actionable",
    limit: int = 0,
    page_size: int = 20,
    current_capital: float | None = None,
    watchlist: list[str] | None = None,
    debug: bool = False,
) -> list[str]:
    rows = _latest_artifact_rows(summary, summary_path, "rebalance_path", "rebalance")
    rows = _filter_decision_rows(rows, action=action, actionable_only=str(action or "").lower() in {"", "actionable"})
    rows = _filter_watchlist_rows(rows, watchlist or [])
    rows = _sort_decision_rows(rows, "delta")
    rows = _limit_rows(rows, limit)
    capital = _resolve_current_capital(cfg, current_capital=current_capital)
    rows = _annotate_weight_rows_with_capital(rows, capital)
    issues = _signal_sanity_issues(cfg, summary)
    header = [
        _kv_line(
            ("market", summary.get("market", cfg.market)),
            ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
            ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
            ("rows", len(rows)),
        ),
        _kv_line(("action_mix", _signal_action_mix(summary, rows)), ("watch", ",".join(watchlist or []) or "off")),
        _kv_line(("sanity", _signal_sanity_level(issues))),
        f"capital: `{_capital_context_text(capital=capital)}`",
    ]
    if issues:
        header.append("issues: `" + " | ".join(text for _, text in issues[:3]) + "`")
    if debug:
        header.extend(
            [
                _kv_line(
                    ("signal", summary.get("signal_id", summary_path.parent.name)),
                    ("display_tz", summary.get("display_timezone_label") or _display_tz_text(cfg)),
                ),
                f"summary: `{_display_path(summary_path)}`",
            ]
        )
    return _line_pages(
        title=f"{cfg.label} latest changes",
        rows=rows,
        formatter=_rebalance_line,
        page_size=page_size,
        header_lines=header,
    )


def _performance_message(
    cfg: LiveMarketConfig,
    summary_path: Path,
    summary: dict[str, Any],
    *,
    days: int = 32,
    current_capital: float | None = None,
    debug: bool = False,
) -> str:
    del summary_path
    if bool(getattr(cfg, "day_trade_simulation_enabled", False)):
        prepared = dict(summary)
        if int(days or 0) > 0:
            prepared["recent_performance"] = {**(prepared.get("recent_performance") or {}), "window_days": int(days)}
        enriched = _summary_with_capital_context(cfg, prepared, current_capital=current_capital)
        return format_signal_message(enriched, max_rows=0, debug=debug)
    enriched = _summary_with_capital_context(cfg, summary, current_capital=current_capital)
    portfolio_return = _float_or_none(enriched.get("portfolio_simple_return"))
    benchmark_return = _float_or_none(enriched.get("benchmark_simple_return"))
    excess_return = None if portfolio_return is None or benchmark_return is None else portfolio_return - benchmark_return
    recent = enriched.get("recent_performance") if isinstance(enriched.get("recent_performance"), dict) else {}
    issues = _signal_sanity_issues(cfg, enriched)
    lines = [
        f"**performance** {cfg.label}",
        _kv_line(
            ("asof", _display_summary_time(enriched, enriched.get("asof_date", "n/a"))),
            ("panel", _display_summary_time(enriched, enriched.get("panel_date", "n/a"))),
            ("sanity", _signal_sanity_level(issues)),
        ),
        "",
        "**上個訊號到現在**",
        _kv_line(
            ("strategy", _signed_pct(portfolio_return)),
            ("baseline", _signed_pct(benchmark_return)),
            ("excess", _signed_pct(excess_return)),
            ("turnover", _pct(enriched.get("turnover"))),
        ),
    ]
    if _float_or_none(enriched.get("portfolio_pnl_value")) is not None:
        lines.append(
            _kv_line(
                ("capital", _money(enriched.get("display_capital"))),
                ("pnl", _signed_money(enriched.get("portfolio_pnl_value"))),
                ("baseline_pnl", _signed_money(enriched.get("benchmark_pnl_value"))),
                ("excess_pnl", _signed_money(enriched.get("excess_pnl_value"))),
            )
        )
    if recent:
        recent_label = recent.get("window_label") or f"過去{recent.get('window_days', 'n')}期"
        lines.extend(
            [
                "",
                f"**{recent_label}**",
                _kv_line(
                    ("strategy", _signed_pct(recent.get("strategy_return"))),
                    ("baseline", _signed_pct(recent.get("benchmark_return"))),
                    ("excess", _signed_pct(recent.get("excess_return"))),
                ),
            ]
        )
        if _float_or_none(recent.get("strategy_pnl_value")) is not None:
            lines.append(
                _kv_line(
                    ("pnl", _signed_money(recent.get("strategy_pnl_value"))),
                    ("baseline_pnl", _signed_money(recent.get("benchmark_pnl_value"))),
                    ("excess_pnl", _signed_money(recent.get("excess_pnl_value"))),
                )
            )
    try:
        window = _recent_performance_from_returns(
            cfg,
            int(days or 0),
            capital=_resolve_current_capital(cfg, current_capital=current_capital),
        ) if int(days or 0) > 0 else None
    except Exception as exc:
        window = None
        if debug:
            lines.append(f"history_load_error: `{type(exc).__name__}`")
    if window is not None:
        lines.extend(
            [
                "",
                f"**artifact history {window.get('window_days', 'n')} periods**",
                _kv_line(
                    ("period", f"{window.get('start_date')}..{window.get('end_date')}"),
                    ("strategy", _signed_pct(window.get("strategy_return"))),
                    ("baseline", _signed_pct(window.get("benchmark_return"))),
                    ("profit", _signed_money(window.get("strategy_pnl_value"))),
                ),
            ]
        )
    if issues:
        lines.extend(["", "sanity issues:"])
        lines.extend(f"- {severity}: {text}" for severity, text in issues[:6])
    _append_investment_warning(lines)
    return "\n".join(lines)


def _risk_message(
    cfg: LiveMarketConfig,
    summary_path: Path,
    summary: dict[str, Any],
    *,
    top_n: int = 10,
    debug: bool = False,
) -> str:
    risk = summary.get("target_risk") if isinstance(summary.get("target_risk"), dict) else {}
    issues = _signal_sanity_issues(cfg, summary)
    rows = _latest_artifact_rows(summary, summary_path, "weights_path", "top_positions")
    rows = sorted(rows, key=lambda row: abs(_row_weight_value(row, "target_weight", "weight")), reverse=True)
    rows = [
        row
        for row in rows
        if is_display_position_row(row)
    ]
    gross_limit, turnover_limit = _config_trading_limits(cfg)
    lines = [
        f"**risk** {cfg.label}",
        _kv_line(
            ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
            ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
            ("sanity", _signal_sanity_level(issues)),
        ),
        _kv_line(
            ("gross", _pct(risk.get("gross"))),
            ("limit", _pct(gross_limit)),
            ("long", _pct(risk.get("long_gross"))),
            ("short", _pct(risk.get("short_gross"))),
            ("net", _signed_pct(risk.get("net"))),
        ),
        _kv_line(
            ("top", _pct(risk.get("top_abs_weight"))),
            ("HHI", _num(risk.get("hhi"), 3)),
            ("turnover", _pct(summary.get("turnover"))),
            ("turnover_limit", _pct(turnover_limit)),
            ("fees", _pct(summary.get("estimated_trade_cost"), 3)),
        ),
    ]
    if issues:
        lines.extend(["", "**sanity issues**"])
        lines.extend(f"- {severity}: {text}" for severity, text in issues[:8])
    if rows:
        lines.extend(["", "**largest positions**"])
        for index, row in enumerate(rows[: max(1, int(top_n))], start=1):
            weight = _row_weight_value(row, "target_weight", "weight")
            lines.append(
                f"{index}. {_symbol_label(row)} "
                + _kv_inline(("weight", _signed_pct(weight)), ("px", _price(row.get("current_price"))))
            )
    if debug:
        lines.extend(["", f"summary: `{_display_path(summary_path)}`"])
    _append_investment_warning(lines)
    return "\n".join(lines)


def _guide_message() -> str:
    enabled_market_configs = {
        key: cfg
        for key, cfg in _market_configs().items()
        if _market_enabled(cfg)
    }
    markets = ", ".join(
        f"`{key}`"
        for key in sorted(enabled_market_configs)
    )
    lines = [
        "**stockAgent guide**",
        f"markets: {markets or '`n/a`'}",
        "",
        "**台股模式**",
        "`tw` 舊版 Naive 權重模式。",
        "`tw_cash` 現股/T+2 模式；需有相符 checkpoint 才能推論。",
        "`tw_day_trade_multi_basis` Multi-Basis 現股當沖（初始 1,000 萬）；使用 raw-feature lookback-32 fold 11。",
        "`tw_day_trade_100m` 現股當沖（初始 1 億）；使用獨立模型與資金基準。",
        "`tw_day_trade_multi_basis_22` 多基底22 現股當沖（初始 1,000 萬）；使用 22 組 effective-rank 時間基底與 Projection-L1 fold 11。",
        *(
            ["`tw_day_trade_multi_basis_projection_l1_gelu` Multi-Basis Projection-L1 LayerNorm v12 現股當沖（初始 1,000 萬）。"]
            if "tw_day_trade_multi_basis_projection_l1_gelu" in enabled_market_configs else []
        ),
        *(
            ["`tw_day_trade_attention_layernorm` Attention Full-Then-Last LayerNorm v12（獨立模擬 1,000 萬）。"]
            if "tw_day_trade_attention_layernorm" in enabled_market_configs else []
        ),
        *(
            ["`tw_day_trade_v8_annual_log_cash` V8 年度 Log Cash 現股當沖（初始 1,000 萬）。"]
            if "tw_day_trade_v8_annual_log_cash" in enabled_market_configs else []
        ),
        "",
        "**日常看盤**",
        "`/latest market:<市場>` 最新訊號，不重跑模型。",
        "`/changes market:<市場>` 今日/最新調倉。",
        "`/positions market:<市場>` 目前與目標持倉。",
        "`/performance market:<市場>` 策略 vs baseline 績效。",
        "`/risk market:<市場>` 曝險、集中度、換手與 sanity。",
        "",
        "**個人化提醒**",
        "`/watch action:add market:<市場> symbol:<代號>` 加入關注。",
        "`/watch action:list market:<市場>` 查看 watchlist。",
        "`/subscribe action:add market:<市場> watchlist_only:true` 排程時只 DM 你的 watchlist 調倉。",
        "`/changes market:<市場> watchlist_only:true` 手動查看 watchlist 調倉。",
        "",
        "**進階查詢**",
        "`/stock_history symbol:<代號> market:<市場>` 單一標的交易與調整紀錄。",
        "`/portfolio_history market:<市場>` 每期持倉變化與損益。",
        "`/explain_signal market:<市場> symbol:<代號>` 決策解釋。",
        "",
        "**管理/重算**",
        "`/signal_now market:<市場>` 立即更新資料並重新推論。",
        "`/raw_score_now market:<市場>` 顯示 checkpoint 全股票 raw_score；交易限制只標示、不過濾。",
        "`/set_capital`、`/set_schedule`、`/set_market_enabled` 需要 trader/admin 權限。",
    ]
    return "\n".join(lines)


def _subscription_summary_lines(user_id: Any) -> list[str]:
    subscriptions = _user_subscriptions(user_id)
    lines = ["**subscriptions**"]
    if not subscriptions:
        lines.append("(empty)")
        return lines
    for market, settings in sorted(subscriptions.items()):
        watch_mode = "watchlist_only" if settings.get("watchlist_only", True) else "all_changes"
        watchlist = ", ".join(_user_watchlist(user_id, market)) or "(empty watchlist)"
        lines.append(f"`{market}` mode=`{watch_mode}` watch=`{watchlist}`")
    return lines


def _subscription_alert_pages(
    cfg: LiveMarketConfig,
    summary: dict[str, Any],
    rows: list[dict[str, Any]],
    *,
    user_id: Any,
    settings: dict[str, Any],
) -> list[str]:
    watchlist_only = bool(settings.get("watchlist_only", True))
    watchlist = _user_watchlist(user_id, cfg.market) if watchlist_only else []
    if watchlist_only and not watchlist:
        return []
    filtered = _filter_decision_rows(rows, action="actionable", actionable_only=True)
    filtered = _filter_watchlist_rows(filtered, watchlist)
    filtered = _sort_decision_rows(filtered, "delta")
    filtered = _limit_rows(filtered, 20)
    if not filtered:
        return []
    issues = _signal_sanity_issues(cfg, summary)
    header = [
        _kv_line(
            ("market", summary.get("market", cfg.market)),
            ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
            ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
            ("rows", len(filtered)),
        ),
        _kv_line(
            ("mode", "watchlist_only" if watchlist_only else "all_changes"),
            ("watch", ",".join(watchlist) if watchlist else "off"),
            ("sanity", _signal_sanity_level(issues)),
        ),
    ]
    if issues:
        header.append("issues: `" + " | ".join(text for _, text in issues[:3]) + "`")
    return _line_pages(
        title=f"{cfg.label} personal alert",
        rows=filtered,
        formatter=_rebalance_line,
        page_size=10,
        header_lines=header,
    )


async def _send_subscription_notifications(cfg: LiveMarketConfig, result: Any) -> None:
    subscribers = _subscribed_users_for_market(cfg.market)
    if not subscribers:
        return
    rows = list(getattr(result, "rebalance_rows", []))
    for user_id, settings in subscribers:
        try:
            pages = _subscription_alert_pages(
                cfg,
                result.summary,
                rows,
                user_id=user_id,
                settings=settings,
            )
            if not pages:
                continue
            user = await bot.fetch_user(int(user_id))
            await _send_channel_pages(user, pages, timeout=24 * 60 * 60)
        except Exception as exc:
            _log_exception(f"subscription_notify:{cfg.market}:{user_id}", exc)


def _signal_now_background_key(
    cfg: LiveMarketConfig,
    *,
    target_date: str | None,
    requested_price_source: str,
    top_n: int,
    min_abs_delta: float,
    debug: bool,
    force_refresh: bool = False,
    mode: str = "signal",
) -> str:
    target = _date_key(target_date) or "latest"
    source = str(requested_price_source or "auto").strip().lower() or "auto"
    normalized_mode = _normalize_signal_now_mode(mode)
    return (
        f"{target}:{cfg.market}:{source}:{int(top_n)}:"
        f"{float(min_abs_delta):.8g}:{int(bool(debug))}:"
        f"{int(bool(force_refresh))}:{normalized_mode}"
    )


async def _send_signal_now_background_failure(user_ids: set[int], cfg: LiveMarketConfig, exc: Exception) -> None:
    _log_exception(f"signal_now_background:{cfg.market}", exc)
    detail = f"\n原因：{str(exc)[:1200]}" if isinstance(exc, BotUserError) else ""
    text = (
        f"`{cfg.market}` 背景訊號工作暫時失敗: `{type(exc).__name__}`；"
        "系統已保留工作並會自動退避重試。\n"
        f"詳細 traceback 已寫入 `{ERROR_LOG_PATH}`。{detail}"
    )
    for user_id in sorted(user_ids):
        try:
            user = await bot.fetch_user(int(user_id))
            await user.send(text)
        except Exception as send_exc:
            _log_exception(f"signal_now_background_failure_dm:{cfg.market}:{user_id}", send_exc)


async def _run_signal_now_background_refresh(
    key: str,
    *,
    market: str,
    requested_price_source: str,
    top_n: int,
    min_abs_delta: float,
    debug: bool,
    force_refresh: bool = False,
    mode: str = "signal",
) -> None:
    cfg = _resolve_market(market)
    normalized_mode = _normalize_signal_now_mode(mode)
    include_raw_universe = normalized_mode == "raw_scores"
    command_name = "raw_score_now" if include_raw_universe else "signal_now"
    running_job: dict[str, Any] = {}
    try:
        initial_status = await asyncio.to_thread(_ensure_signal_ready_cached, cfg)
        completed_session = _completed_session_signal_path(cfg, initial_status)
        source_pending = bool(
            (
                completed_session
                and not _completed_session_publication_ready(initial_status)
            )
            or (
                not completed_session
                and not bool(getattr(initial_status.data, "fresh", False))
            )
        )
        if source_pending:
            _update_signal_now_job(
                key,
                status="waiting_source",
                runtime_status=initial_status,
            )
            # The activation command can only validate/switch an accepted
            # release. It cannot make an unpublished official session exist.
            # Waiting here prevents stale inference and a guaranteed failure.
            return

        running_job = _update_signal_now_job(
            key,
            status="running",
            runtime_status=initial_status,
        )

        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        session_open, session_reason = await asyncio.to_thread(
            _scheduled_market_session_day,
            cfg,
            now,
        )
        if (
            _market_schedule_interval_minutes(cfg) is None
            and not session_open
            and not completed_session
        ):
            waiters = _signal_now_job_waiters(key)
            notice = (
                f"`{cfg.market}` 目前為休市時段，依週交易排程不啟動開盤資料更新或即時推論。\n"
                f"calendar=`{session_reason}`；工作保留到下一個有效交易日。"
            )
            for user_id in sorted(waiters):
                try:
                    user = await bot.fetch_user(int(user_id))
                    await user.send(notice[:1900])
                except Exception as send_exc:
                    _log_exception(
                        f"signal_now_closed_session_dm:{cfg.market}:{user_id}",
                        send_exc,
                    )
            _update_signal_now_job(
                key,
                status="waiting_source",
                runtime_status=initial_status,
                exc=BotUserError(str(session_reason)),
            )
            return

        cached = None
        if not force_refresh:
            cached = await asyncio.to_thread(
                _signal_now_cached_result,
                cfg,
                initial_status,
                requested_price_source=requested_price_source,
                top_n=top_n,
                require_unconstrained_raw_scores=include_raw_universe,
                debug=debug,
            )
        if cached is not None:
            _summary_path, result, _cache_reason = cached
            status = initial_status
            resolved_price_source = str(result.summary.get("price_source") or "artifact")
            auto_refreshed = False
        else:
            resolved_price_source, status, auto_refreshed = await asyncio.to_thread(
                _prepare_realtime_signal_sync,
                cfg,
                requested_price_source=requested_price_source,
                force_refresh=True,
                completed_session=completed_session,
            )
            await asyncio.to_thread(_sync_latest_live_weights_to_market_artifact, cfg)
            result = await _run_market_signal(
                market=cfg.market,
                price_source=resolved_price_source,
                top_n=top_n,
                min_abs_delta=min_abs_delta,
                progress_label=f"{command_name}:bg:{cfg.market}",
                include_unconstrained_raw_scores=include_raw_universe,
                day_trade_model_observation=(
                    "latest_quote"
                    if bool(getattr(initial_status, "market_open", False))
                    and bool(getattr(cfg, "day_trade_simulation_enabled", False))
                    and not completed_session
                    else None
                ),
            )
        result = _enrich_signal_performance_for_discord(cfg, result, max_rows=0, debug=debug)
        sanity_issues = _signal_sanity_issues(cfg, result.summary)
        if sanity_issues:
            result.message = _prepend_sanity_notice(result.message, cfg, result.summary)
        waiters = _signal_now_job_waiters(key)
        if not waiters:
            _update_signal_now_job(
                key,
                status="ready",
                runtime_status=status,
                signal_id=str(result.summary.get("signal_id") or ""),
            )
            return
        header = (
            f"`{cfg.market}` 背景更新完成，以下是最新 {command_name}。\n"
            f"auto_refreshed=`{bool(auto_refreshed)}` "
            f"price_source=`{resolved_price_source or 'config'}` "
            f"valuation=`{result.summary.get('signal_price_contract', {}).get('model_observation') or ('official_close' if completed_session else 'live')}`"
        )
        delivered: set[int] = set()
        for user_id in sorted(waiters):
            try:
                user = await bot.fetch_user(int(user_id))
                content = f"{header}\n\n{result.message}"
                await user.send(
                    content if len(content) <= 1900 else content[:1900],
                    view=SignalReviewView(
                        signal_id=str(result.summary.get("signal_id")),
                        market=str(result.summary.get("market") or cfg.market),
                    ),
                )
                for pages in _signal_now_detail_page_groups(
                    cfg,
                    result,
                    mode=normalized_mode,
                    top_n=top_n,
                    debug=debug,
                ):
                    await _send_channel_pages(user, pages, timeout=24 * 60 * 60)
                delivered.add(int(user_id))
            except Exception as send_exc:
                _log_exception(f"signal_now_background_dm:{cfg.market}:{user_id}", send_exc)
        if delivered != waiters:
            raise BotUserError(
                f"signal generated but Discord DM delivery remains pending for "
                f"{len(waiters - delivered)} user(s)"
            )
        _update_signal_now_job(
            key,
            status="ready",
            runtime_status=status,
            signal_id=str(result.summary.get("signal_id") or ""),
            delivered_user_ids=delivered,
        )
    except Exception as exc:
        refreshed_status = None
        try:
            _clear_runtime_status_cache()
            refreshed_status = await asyncio.to_thread(_ensure_signal_ready_cached, cfg)
        except Exception:
            refreshed_status = None
        source_pending = _signal_now_source_is_pending(
            cfg,
            refreshed_status,
            exc,
        )
        if source_pending:
            _update_signal_now_job(
                key,
                status="waiting_source",
                runtime_status=refreshed_status,
                exc=exc,
            )
        else:
            failed_job = _update_signal_now_job(
                key,
                status="failed",
                runtime_status=refreshed_status,
                exc=exc,
            )
            waiters = _signal_now_job_waiters(key)
            if int(failed_job.get("attempt") or running_job.get("attempt") or 1) <= 1:
                await _send_signal_now_background_failure(waiters, cfg, exc)
    finally:
        bot._signal_now_background_tasks.pop(key, None)
        bot._signal_now_background_waiters.pop(key, None)


def _enqueue_signal_now_background_refresh(
    *,
    user_id: int,
    cfg: LiveMarketConfig,
    runtime_status: MarketRuntimeStatus,
    requested_price_source: str,
    top_n: int,
    min_abs_delta: float,
    debug: bool,
    force_refresh: bool = False,
    mode: str = "signal",
) -> tuple[str, bool]:
    target_date, actual_date = _signal_now_job_data_dates(runtime_status)
    key = _signal_now_background_key(
        cfg,
        target_date=target_date or actual_date,
        requested_price_source=requested_price_source,
        top_n=top_n,
        min_abs_delta=min_abs_delta,
        debug=debug,
        force_refresh=force_refresh,
        mode=mode,
    )
    _register_signal_now_job(
        key,
        user_id=user_id,
        cfg=cfg,
        runtime_status=runtime_status,
        requested_price_source=requested_price_source,
        top_n=top_n,
        min_abs_delta=min_abs_delta,
        debug=debug,
        force_refresh=force_refresh,
        mode=mode,
    )
    bot._signal_now_background_waiters.setdefault(key, set()).add(int(user_id))
    task = bot._signal_now_background_tasks.get(key)
    if task is not None and not task.done():
        return key, False
    bot._signal_now_background_tasks[key] = asyncio.create_task(
        _run_signal_now_background_refresh(
            key,
            market=cfg.market,
            requested_price_source=requested_price_source,
            top_n=top_n,
            min_abs_delta=min_abs_delta,
            debug=debug,
            force_refresh=force_refresh,
            mode=mode,
        )
    )
    return key, True


async def _resume_signal_now_jobs_once() -> None:
    """Resume durable interactive jobs only after their canonical source is ready."""

    if _opening_critical_work_pending():
        return
    if any(
        task is not None and not task.done()
        for task in bot._signal_now_background_tasks.values()
    ):
        return
    for row in _signal_now_resumable_jobs():
        key = str(row.get("key") or "")
        market = str(row.get("market") or "")
        if not key or not market:
            continue
        try:
            cfg = _resolve_market(market)
            status = await asyncio.to_thread(_ensure_signal_ready_cached, cfg)
        except Exception as exc:
            failed_job = _update_signal_now_job(key, status="failed", exc=exc)
            if int(failed_job.get("attempt") or 0) <= 1:
                await _send_signal_now_background_failure(
                    _signal_now_job_waiters(key),
                    SimpleNamespace(market=market),
                    exc,
                )
            return
        completed_session = _completed_session_signal_path(cfg, status)
        source_pending = bool(
            (completed_session and not _completed_session_publication_ready(status))
            or (
                not completed_session
                and not bool(getattr(status.data, "fresh", False))
            )
        )
        if source_pending:
            _update_signal_now_job(
                key,
                status="waiting_source",
                runtime_status=status,
            )
            continue
        user_ids = {
            int(value)
            for value in row.get("user_ids", [])
            if str(value).isdigit() and int(value) > 0
        }
        bot._signal_now_background_waiters.setdefault(key, set()).update(user_ids)
        bot._signal_now_background_tasks[key] = asyncio.create_task(
            _run_signal_now_background_refresh(
                key,
                market=market,
                requested_price_source=str(row.get("requested_price_source") or "auto"),
                top_n=max(MIN_DISCORD_ROWS, int(row.get("top_n") or MIN_DISCORD_ROWS)),
                min_abs_delta=float(row.get("min_abs_delta") or 0.0),
                debug=bool(row.get("debug")),
                force_refresh=bool(row.get("force_refresh")),
                mode=str(row.get("mode") or "signal"),
            )
        )
        # Serialize interactive full-universe work. The next persisted job is
        # picked up on a later loop after this one releases the model lock.
        return


def _display_path(path: Path) -> str:
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def _market_symbol_names(cfg: LiveMarketConfig) -> dict[str, str]:
    try:
        parquet_root = _market_price_root(cfg)
        if parquet_root is None:
            return {}
        return _symbol_name_map_cached(str(parquet_root))
    except Exception:
        return {}


def _market_price_root(cfg: LiveMarketConfig) -> Path | None:
    try:
        config_path = _resolve_repo_path(cfg.config_path) or Path(cfg.config_path)
        config = _load_experiment_config_cached(str(config_path))
        parquet_root = Path(config.data.parquet_root)
        if not parquet_root.is_absolute():
            parquet_root = ROOT / parquet_root
        return parquet_root
    except Exception:
        return None


def _market_execution_mode(cfg: LiveMarketConfig) -> str:
    try:
        config_path = _resolve_repo_path(cfg.config_path) or Path(cfg.config_path)
        return str(_load_experiment_config_cached(str(config_path)).trading.execution_mode)
    except Exception:
        return "naive"


def _load_experiment_config_cached(config_path: str):
    return load_config_cached(Path(config_path))


@lru_cache(maxsize=16)
def _symbol_name_map_cached(parquet_root: str) -> dict[str, str]:
    return load_symbol_name_map(Path(parquet_root))


def _annotate_history_rows_with_display_time(cfg: LiveMarketConfig, rows: list[dict[str, Any]]) -> None:
    execution_mode = _market_execution_mode(cfg)
    frequency = str(getattr(cfg, "history_frequency", "daily") or "daily").strip().lower()
    day_trade_open_records = execution_mode == "tw_day_trade" and frequency not in {
        "bar",
        "intraday",
        "1m",
        "1min",
        "15m",
        "15min",
        "interval",
    }
    open_time = str(getattr(cfg, "open_time", None) or "09:00").strip()
    if re.fullmatch(r"\d{1,2}:\d{2}", open_time):
        open_time += ":00"
    for row in rows:
        if isinstance(row, dict):
            if row.get("display_date"):
                continue
            value = row.get("date", "n/a")
            if day_trade_open_records:
                day = _date_key(value)
                if day:
                    value = f"{day} {open_time}"
            row["display_date"] = _display_cfg_time(cfg, value)


def _load_stock_history_for_market(
    cfg: LiveMarketConfig,
    symbol: str,
    limit: int,
    changes_only: bool,
    initial_capital: float | None,
    current_capital: float | None,
) -> StockHistoryResult:
    initial, current = _resolve_history_capital_args(
        cfg,
        initial_capital=initial_capital,
        current_capital=current_capital,
    )
    result = load_stock_history(
        _market_fold_dir(cfg),
        symbol,
        limit=limit,
        changes_only=changes_only,
        initial_capital=initial,
        current_capital=current,
        symbol_names=_market_symbol_names(cfg),
        frequency=cfg.history_frequency,
        price_root=_market_price_root(cfg),
        execution_mode=_market_execution_mode(cfg),
    )
    _annotate_history_rows_with_display_time(cfg, result.rows)
    return result


def _history_datetime(value: Any) -> datetime | None:
    text = str(value or "").strip().replace("T", " ")
    if not text or text.lower() in {"none", "null", "nat", "n/a"}:
        return None
    candidates = [text]
    if len(text) >= 19:
        candidates.append(text[:19])
    if len(text) >= 10:
        candidates.append(text[:10])
    for candidate in candidates:
        try:
            dt = datetime.fromisoformat(candidate)
        except Exception:
            continue
        if dt.tzinfo is not None:
            dt = dt.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)
        return dt
    return None


def _compound_history_return(rows: list[dict[str, Any]], key: str) -> float | None:
    total = 1.0
    seen = False
    for row in reversed(rows):
        value = _float_or_none(row.get(key))
        if value is None:
            continue
        total *= 1.0 + value
        seen = True
    return total - 1.0 if seen else None


def _refresh_portfolio_history_window(result: PortfolioHistoryResult) -> None:
    rows = list(result.rows)
    cumulative = 1.0
    for row in reversed(rows):
        value = _float_or_none(row.get("portfolio_return"))
        if value is None:
            row["cumulative_return"] = None
        else:
            cumulative *= 1.0 + value
            row["cumulative_return"] = cumulative - 1.0
    result.rows = rows
    result.days = len(rows)
    result.start_date = str(rows[-1].get("date")) if rows else None
    result.end_date = str(rows[0].get("date")) if rows else None
    result.period_return = _compound_history_return(rows, "portfolio_return")
    result.benchmark_return = _compound_history_return(rows, "benchmark_return")
    result.profit_value = sum(float(row.get("profit_value") or 0.0) for row in rows)


def _live_signal_change_row(
    row: dict[str, Any],
    *,
    capital: float | None,
    signal_target: bool = False,
    execution_mode: str = "naive",
) -> dict[str, Any]:
    current_weight = _float_or_none(row.get("current_weight")) or 0.0
    target_weight = _float_or_none(row.get("target_weight")) or 0.0
    delta_weight = _float_or_none(row.get("delta_weight"))
    if delta_weight is None:
        delta_weight = target_weight - current_weight
    current_value = current_weight * capital if capital is not None else None
    target_value = target_weight * capital if capital is not None else None
    delta_value = delta_weight * capital if capital is not None else None
    raw_price_return = None if signal_target else _float_or_none(row.get("price_return"))
    stock_return = _float_or_none(row.get("stock_return"))
    if stock_return is None:
        stock_return = _position_adjusted_return(
            {"current_weight": current_weight, "price_return": raw_price_return},
            ("current_weight",),
        )
    portfolio_contribution = _float_or_none(row.get("portfolio_contribution"))
    if portfolio_contribution is None:
        portfolio_contribution = _portfolio_return_contribution(
            {"current_weight": current_weight, "price_return": raw_price_return},
            ("current_weight",),
        )
    session_open_price = bool(
        signal_target or str(execution_mode).strip().lower() == "tw_day_trade"
    )
    price = (
        row.get("open_price")
        if session_open_price
        else row.get("trade_price", row.get("current_price"))
    )
    if signal_target:
        stock_return = None
        portfolio_contribution = None
    return {
        "symbol": str(row.get("symbol") or ""),
        "name": str(row.get("name") or ""),
        "action": str(row.get("action") or "HOLD"),
        "price": price,
        "entry_price": price if session_open_price else row.get("entry_price"),
        "entry_price_source": "saved_session_open" if session_open_price else None,
        "price_contract": "session_open_target" if session_open_price else "mark_to_mark",
        "intraday_price_included": False if session_open_price else None,
        "price_return": raw_price_return,
        "stock_return": stock_return,
        "portfolio_contribution": portfolio_contribution,
        "market_value": target_value,
        "prev_market_value": current_value,
        "market_value_delta": delta_value,
        "current_weight": current_weight,
        "target_weight": target_weight,
        "holding_ratio": target_weight,
        "prev_holding_ratio": current_weight,
        "holding_ratio_delta": delta_weight,
        "is_live_signal": True,
        "position_source": "signal_target" if signal_target else "executed_history",
        "execution_mode": execution_mode,
    }


def _portfolio_history_accepts_live_signal(summary: dict[str, Any]) -> bool:
    execution_mode = str(summary.get("execution_mode") or "").strip().lower()
    contract = summary.get("signal_price_contract")
    if execution_mode == "tw_day_trade":
        # This applies to every historical/live day-trade artifact, not only
        # preview rows. Old artifacts without an explicit opening-auction
        # contract must never enter portfolio history.
        return (
            bool(summary.get("live_session_open_feature_applied"))
            and isinstance(contract, dict)
            and str(contract.get("model_observation") or "") == "session_open"
            and str(contract.get("history_effective_price") or "") == "session_open"
            and contract.get("intraday_prices_allowed_in_portfolio_history") is False
        )
    return not bool(summary.get("execution_preview_only"))


def _prepend_latest_signal_row_to_portfolio_history(
    result: PortfolioHistoryResult,
    *,
    summary_path: Path,
    summary: dict[str, Any],
    max_rows: int,
) -> bool:
    if not _portfolio_history_accepts_live_signal(summary):
        return False
    signal_target = bool(summary.get("execution_preview_only"))
    day_trade_signal = str(summary.get("execution_mode") or "").strip().lower() == "tw_day_trade"
    signal_date = str(
        summary.get("portfolio_history_effective_date")
        or summary.get("weights_date")
        or summary.get("panel_data_date")
        or summary.get("panel_date")
        or summary.get("asof_date")
        or ""
    ).strip()
    if not signal_date:
        return False
    signal_dt = _history_datetime(signal_date)
    end_dt = _history_datetime(result.end_date)
    if signal_dt is None or (
        end_dt is not None and signal_dt.date() <= end_dt.date()
    ):
        return False

    capital = _float_or_none(summary.get("display_capital"))
    result_capital = getattr(result, "capital", None)
    if capital is None and result_capital is not None:
        capital = _float_or_none(getattr(result_capital, "capital", None))
    portfolio_return = _float_or_none(summary.get("portfolio_simple_return"))
    benchmark_return = (
        None
        if signal_target
        else _float_or_none(summary.get("benchmark_simple_return"))
    )
    profit_value = _float_or_none(summary.get("portfolio_pnl_value"))
    if profit_value is None and capital is not None and portfolio_return is not None:
        profit_value = capital * portfolio_return

    rebalance_path = _summary_artifact_path(summary, "rebalance_path", summary_path)
    weights_path = _summary_artifact_path(summary, "weights_path", summary_path)
    rebalance_rows: list[dict[str, Any]] = []
    weight_rows: list[dict[str, Any]] = []
    if rebalance_path is not None and rebalance_path.exists():
        rebalance_rows = _read_parquet_rows(rebalance_path)
    if weights_path is not None and weights_path.exists():
        weight_rows = _read_parquet_rows(weights_path)

    min_abs_change = _float_or_none(getattr(result, "min_abs_change", None))
    if min_abs_change is None:
        min_abs_change = MIN_DISPLAY_ABS_WEIGHT
    min_abs_change = max(0.0, min_abs_change)
    complete_weight_rows = any(
        {"action", "current_weight", "target_weight"}.issubset(raw)
        and ("delta_weight" in raw or "abs_delta_weight" in raw)
        for raw in weight_rows
    )
    change_source_rows = weight_rows if complete_weight_rows else rebalance_rows
    change_counts: dict[str, int] = {}
    changes_all: list[dict[str, Any]] = []
    for raw in change_source_rows:
        action = str(raw.get("action") or "HOLD").upper()
        if action == "HOLD":
            continue
        delta_weight = _float_or_none(raw.get("delta_weight"))
        if delta_weight is None:
            current_weight = _float_or_none(raw.get("current_weight")) or 0.0
            target_weight = _float_or_none(raw.get("target_weight")) or 0.0
            delta_weight = target_weight - current_weight
        if abs(delta_weight) + 1e-12 < min_abs_change:
            continue
        change_counts[action] = change_counts.get(action, 0) + 1
        changes_all.append(
            _live_signal_change_row(
                raw,
                capital=capital,
                signal_target=signal_target,
                execution_mode=str(summary.get("execution_mode") or "naive"),
            )
        )
    changes_all.sort(key=lambda row: abs(float(row.get("holding_ratio_delta") or 0.0)), reverse=True)

    eps = 1e-9
    target_weights = [_float_or_none(row.get("target_weight")) or 0.0 for row in weight_rows]
    if target_weights:
        position_count = sum(1 for value in target_weights if abs(value) > eps)
        long_count = sum(1 for value in target_weights if value > eps)
        short_count = sum(1 for value in target_weights if value < -eps)
    else:
        top_positions = summary.get("top_positions") if isinstance(summary.get("top_positions"), list) else []
        position_count = len(top_positions)
        long_count = sum(1 for row in top_positions if (_float_or_none(row.get("weight")) or 0.0) > eps)
        short_count = sum(1 for row in top_positions if (_float_or_none(row.get("weight")) or 0.0) < -eps)

    target_risk = summary.get("target_risk") if isinstance(summary.get("target_risk"), dict) else {}
    gross = _float_or_none(target_risk.get("gross"))
    if gross is None:
        gross = _float_or_none(summary.get("target_gross"))
    long_gross = _float_or_none(target_risk.get("long_gross"))
    short_gross = _float_or_none(target_risk.get("short_gross"))
    net = _float_or_none(target_risk.get("net"))
    row = {
        "date": signal_date,
        "display_date": _display_summary_time(
            summary,
            summary.get("portfolio_history_effective_date")
            or summary.get("panel_date")
            or summary.get("asof_date")
            or signal_date,
        ),
        "portfolio_return": portfolio_return,
        "benchmark_return": benchmark_return,
        "turnover": _float_or_none(summary.get("turnover")),
        "profit_value": profit_value,
        "nav": capital,
        "open_nav": capital if signal_target else None,
        "close_nav": None,
        "gross_ratio": gross,
        "net_ratio": net,
        "cash_ratio": max(0.0, 1.0 - gross) if gross is not None else None,
        "long_ratio": long_gross,
        "short_ratio": short_gross,
        "position_count": position_count,
        "long_count": long_count,
        "short_count": short_count,
        "changes": changes_all[: max(0, int(result.top_changes))],
        "change_counts": change_counts,
        "change_count": sum(change_counts.values()),
        "source": "live_signal_open_target" if signal_target else "latest_live_signal",
        "position_source": "signal_target" if signal_target else "executed_history",
        "execution_constraints_complete": summary.get("execution_constraints_complete"),
        "execution_constraints_notice": summary.get("execution_constraints_notice"),
        "price_source": summary.get("price_source"),
        "price_timestamp": summary.get("price_timestamp"),
        "signal_generated_at": summary.get("asof_date"),
        "execution_mode": str(getattr(result, "execution_mode", "naive")),
        "price_contract": "session_open_target" if day_trade_signal else "mark_to_mark",
        "intraday_price_included": False if day_trade_signal else None,
    }

    rows = [row, *result.rows]
    try:
        limit = int(max_rows)
    except Exception:
        limit = int(result.days or 0)
    if limit > 0:
        rows = rows[:limit]
    result.rows = rows
    source_paths = list(result.source_paths)
    for path in (summary_path, weights_path, rebalance_path):
        if path is not None and path.exists() and path not in source_paths:
            source_paths.append(path)
    result.source_paths = tuple(source_paths)
    _refresh_portfolio_history_window(result)
    return True


def _include_live_signals_in_portfolio_history(
    cfg: LiveMarketConfig,
    result: PortfolioHistoryResult,
    *,
    max_rows: int,
) -> None:
    def signal_date_key(summary: dict[str, Any]) -> str:
        return str(
            summary.get("weights_date")
            or summary.get("panel_data_date")
            or summary.get("panel_date")
            or summary.get("asof_date")
            or ""
        ).strip()

    def signal_day_key(summary: dict[str, Any]) -> str:
        return _date_key(signal_date_key(summary)) or ""

    def previous_day_key(summary: dict[str, Any]) -> str:
        return (
            _date_key(
                summary.get("previous_weights_data_date")
                or summary.get("previous_weights_date")
                or summary.get("drift_base_data_date")
                or summary.get("drift_base_date")
            )
            or ""
        )

    def signal_sort_key(item: tuple[Path, dict[str, Any]]) -> tuple[datetime, str]:
        path, summary = item
        dt = _history_datetime(signal_date_key(summary))
        return dt or datetime.min, str(path)

    def should_replace_selected(
        current: tuple[Path, dict[str, Any]],
        candidate: tuple[Path, dict[str, Any]],
    ) -> bool:
        current_path, current_summary = current
        candidate_path, candidate_summary = candidate
        current_preview = bool(current_summary.get("execution_preview_only"))
        candidate_preview = bool(candidate_summary.get("execution_preview_only"))
        if current_preview != candidate_preview:
            return not candidate_preview
        if not candidate_preview:
            return candidate_path.stat().st_mtime >= current_path.stat().st_mtime
        current_coverage = int(current_summary.get("opening_price_available_count") or 0)
        candidate_coverage = int(candidate_summary.get("opening_price_available_count") or 0)
        if candidate_coverage != current_coverage:
            return candidate_coverage > current_coverage
        current_time = _history_datetime(current_summary.get("asof_date")) or datetime.max
        candidate_time = _history_datetime(candidate_summary.get("asof_date")) or datetime.max
        return candidate_time < current_time

    latest_by_date: dict[str, tuple[Path, dict[str, Any]]] = {}
    history_ceiling: str | None = None
    try:
        import polars as pl

        live_weights_path = _market_fold_dir(cfg) / "live_signal_weights.parquet"
        if live_weights_path.exists():
            latest_weight_date = (
                pl.scan_parquet(live_weights_path)
                .select(pl.col("date").max())
                .collect()
                .item()
            )
            history_ceiling = _date_key(latest_weight_date)
    except Exception:
        history_ceiling = None
    scan_limit = max(max_rows * 4, max_rows + 16, 64)
    recent_signals = _recent_market_signals(cfg, max_summaries=scan_limit)
    if not recent_signals:
        recent_signals = _market_signals(cfg)
    def collect(signals: list[tuple[Path, dict[str, Any]]]) -> None:
        for summary_path, summary in signals:
            if not _portfolio_history_accepts_live_signal(summary):
                continue
            key = signal_day_key(summary)
            if not key:
                continue
            if (
                history_ceiling is not None
                and key > history_ceiling
            ):
                continue
            current = latest_by_date.get(key)
            candidate = (summary_path, summary)
            if current is None or should_replace_selected(current, candidate):
                latest_by_date[key] = (summary_path, summary)

    collect(recent_signals)
    if not latest_by_date:
        collect(_market_signals(cfg))

    cursor = _date_key(result.end_date)
    for summary_path, summary in sorted(latest_by_date.values(), key=signal_sort_key):
        signal_day = signal_day_key(summary)
        if cursor is not None and previous_day_key(summary) != cursor:
            continue
        history_summary = dict(summary)
        if bool(summary.get("execution_preview_only")):
            open_time = str(getattr(cfg, "open_time", None) or "09:00").strip()
            if len(open_time.split(":")) == 2:
                open_time += ":00"
            history_summary["portfolio_history_effective_date"] = (
                f"{signal_day} {open_time}" if signal_day else signal_date_key(summary)
            )
        inserted = _prepend_latest_signal_row_to_portfolio_history(
            result,
            summary_path=summary_path,
            summary=history_summary,
            max_rows=max_rows,
        )
        if inserted:
            cursor = signal_day


def _include_latest_signal_in_portfolio_history(
    cfg: LiveMarketConfig,
    result: PortfolioHistoryResult,
    *,
    max_rows: int,
) -> None:
    _include_live_signals_in_portfolio_history(cfg, result, max_rows=max_rows)


def _load_portfolio_history_for_market(
    cfg: LiveMarketConfig,
    days: int,
    top_changes: int,
    min_abs_change: float,
    initial_capital: float | None,
    current_capital: float | None,
) -> PortfolioHistoryResult:
    initial, current = _resolve_history_capital_args(
        cfg,
        initial_capital=initial_capital,
        current_capital=current_capital,
    )
    result = load_portfolio_history(
        _market_fold_dir(cfg),
        days=days,
        top_changes=top_changes,
        min_abs_change=min_abs_change,
        initial_capital=initial,
        current_capital=current,
        symbol_names=_market_symbol_names(cfg),
        frequency=cfg.history_frequency,
        price_root=_market_price_root(cfg),
        execution_mode=_market_execution_mode(cfg),
    )
    _include_latest_signal_in_portfolio_history(cfg, result, max_rows=days)
    _annotate_history_rows_with_display_time(cfg, result.rows)
    _validate_day_trade_portfolio_history_result(cfg, result)
    return result


def _validate_day_trade_portfolio_history_result(
    cfg: LiveMarketConfig,
    result: PortfolioHistoryResult,
) -> None:
    """Fail closed before Discord renders an incorrect day-trade history page."""

    if _market_execution_mode(cfg) != "tw_day_trade":
        return
    open_time = str(getattr(cfg, "open_time", None) or "09:00").strip()
    if re.fullmatch(r"\d{1,2}:\d{2}", open_time):
        open_time += ":00"
    seen_days: set[str] = set()
    for row in result.rows:
        day = _date_key(row.get("date"))
        if not day:
            raise RuntimeError("day-trade portfolio history contains a row without a date")
        if day in seen_days:
            raise RuntimeError(f"day-trade portfolio history contains duplicate day {day}")
        seen_days.add(day)
        display_date = str(row.get("display_date") or "")
        if not display_date.startswith(day) or not display_date.endswith(open_time):
            raise RuntimeError(
                f"day-trade portfolio history {day} must render at session open {open_time}; "
                f"got {display_date!r}"
            )

        signal_target = row.get("position_source") == "signal_target"
        expected_contract = "session_open_target" if signal_target else "session_open_to_close"
        if row.get("price_contract") != expected_contract:
            raise RuntimeError(
                f"day-trade portfolio history {day} has invalid price contract "
                f"{row.get('price_contract')!r}"
            )
        if row.get("intraday_price_included") is not False:
            raise RuntimeError(f"day-trade portfolio history {day} includes an intraday price")
        if signal_target:
            if any(row.get(key) is not None for key in ("portfolio_return", "benchmark_return", "profit_value")):
                raise RuntimeError(
                    f"pending day-trade opening target {day} must not contain return/benchmark/PnL"
                )
        else:
            if row.get("source") != "integer_share_backtest":
                raise RuntimeError(
                    f"executed day-trade history {day} must use integer_share_backtest, "
                    f"got {row.get('source')!r}"
                )
            open_nav = _float_or_none(row.get("open_nav"))
            close_nav = _float_or_none(row.get("close_nav"))
            portfolio_return = _float_or_none(row.get("portfolio_return"))
            profit_value = _float_or_none(row.get("profit_value"))
            if open_nav is None or open_nav <= 0.0 or close_nav is None:
                raise RuntimeError(f"executed day-trade history {day} has invalid open/close NAV")
            if portfolio_return is not None:
                expected_close = open_nav * (1.0 + portfolio_return)
                expected_profit = open_nav * portfolio_return
                if not math.isclose(close_nav, expected_close, rel_tol=1e-10, abs_tol=0.02):
                    raise RuntimeError(f"executed day-trade history {day} close NAV does not match return")
                if profit_value is None or not math.isclose(
                    profit_value,
                    expected_profit,
                    rel_tol=1e-10,
                    abs_tol=0.02,
                ):
                    raise RuntimeError(f"executed day-trade history {day} PnL does not match return")

        changes = row.get("changes") if isinstance(row.get("changes"), list) else []
        for change in changes:
            if not isinstance(change, dict):
                raise RuntimeError(f"day-trade portfolio history {day} contains an invalid change row")
            if change.get("price_contract") != expected_contract:
                raise RuntimeError(
                    f"day-trade portfolio history {day} change {change.get('symbol')} has invalid price contract"
                )
            if change.get("intraday_price_included") is not False:
                raise RuntimeError(
                    f"day-trade portfolio history {day} change {change.get('symbol')} includes an intraday price"
                )
            entry_price = _float_or_none(change.get("entry_price", change.get("price")))
            if entry_price is None or entry_price <= 0.0:
                raise RuntimeError(
                    f"day-trade portfolio history {day} change {change.get('symbol')} has no opening price"
                )
            if not signal_target:
                exit_price = _float_or_none(change.get("exit_price"))
                if exit_price is None or exit_price <= 0.0:
                    raise RuntimeError(
                        f"executed day-trade history {day} change {change.get('symbol')} has no closing price"
                    )


def _stock_history_header_lines(cfg: LiveMarketConfig, result: StockHistoryResult, *, debug: bool = False) -> list[str]:
    label = result.symbol + (f" {result.name}" if result.name else "")
    mode_pairs: list[tuple[str, Any]] = [
        ("freq", cfg.history_frequency),
        ("changes_only", result.changes_only),
    ]
    if result.capital and result.capital.capital is not None:
        mode_pairs.append(("capital", _money(result.capital.capital)))
    header = [
        _kv_line(
            ("market", cfg.market),
            ("symbol", label),
            ("requested", result.requested_symbol),
            ("rows", len(result.rows)),
        ),
        _kv_line(*mode_pairs),
        "說明: stock_ret=個股方向報酬；pnl_contrib=對整體組合報酬貢獻。",
    ]
    if _market_execution_mode(cfg) == "tw_day_trade":
        header.append("當沖契約: 每列只記開盤部位；損益以同日 open->close 結算，收盤後持倉歸零。")
    if debug:
        source_text = _shorten(", ".join(_display_path(path) for path in result.source_paths), 700)
        header.extend(
            [
                _kv_line(
                    ("fold", _display_path(result.fold_dir)),
                    ("fallback_all_rows", result.fell_back_to_all_rows),
                    ("display_tz", _display_tz_text(cfg)),
                ),
                _kv_line(
                    ("capital_mode", result.capital.mode if result.capital else "artifact"),
                    ("capital", _money(result.capital.capital) if result.capital else "n/a"),
                    ("ref", _display_cfg_time(cfg, result.capital.reference_date) if result.capital else "n/a"),
                ),
                f"sources: `{source_text}`",
                "欄位: hold=實際持倉比例；actual=整數股回測權重；model=模型目標權重；Δ=相對上一筆交易日變化。",
            ]
        )
    return header


def _portfolio_history_header_lines(
    cfg: LiveMarketConfig,
    result: PortfolioHistoryResult,
    *,
    debug: bool = False,
) -> list[str]:
    start_display = (
        str(result.rows[-1].get("display_date") or result.rows[-1].get("date"))
        if result.rows
        else _display_cfg_time(cfg, result.start_date or "n/a")
    )
    end_display = (
        str(result.rows[0].get("display_date") or result.rows[0].get("date"))
        if result.rows
        else _display_cfg_time(cfg, result.end_date or "n/a")
    )
    profit_pairs: list[tuple[str, Any]] = [("profit", _signed_money(result.profit_value))]
    if result.capital.capital is not None:
        profit_pairs.append(("capital", _money(result.capital.capital)))
    header = [
        _kv_line(
            ("market", cfg.market),
            ("periods", result.days),
            ("freq", result.frequency),
            ("top_changes", result.top_changes),
        ),
        _kv_line(
            ("period", f"{start_display}..{end_display}"),
            ("ret", _signed_pct(result.period_return)),
            ("benchmark", _signed_pct(result.benchmark_return)),
        ),
        _kv_line(*profit_pairs),
        "說明: stock_ret=個股方向報酬；pnl_contrib=對整體組合報酬貢獻。",
    ]
    if str(getattr(result, "execution_mode", "naive")) == "tw_day_trade":
        header.append(
            "當沖契約: 每列記錄當日開盤成交；ret/pnl 依同日 open->close（含費用）結算。"
        )
    if any(row.get("position_source") == "signal_target" for row in result.rows):
        header.append(
            "今日 `source=signal_target` 是已觀察開盤價後的模型目標；尚未有整數成交與收盤損益，不計入期間報酬。"
        )
    if debug:
        source_text = _shorten(", ".join(_display_path(path) for path in result.source_paths), 700)
        header.extend(
            [
                _kv_line(("fold", _display_path(result.fold_dir)), ("display_tz", _display_tz_text(cfg))),
                _kv_line(
                    ("capital_mode", result.capital.mode),
                    ("capital", _money(result.capital.capital)),
                    ("ref", _display_cfg_time(cfg, result.capital.reference_date or "n/a")),
                ),
                f"sources: `{source_text}`",
                (
                    "欄位: pnl=當日開盤 NAV x 同日 open->close 報酬；"
                    "cum=本查詢期間累積報酬；top=開盤部位變動最大的標的。"
                    if str(getattr(result, "execution_mode", "naive")) == "tw_day_trade"
                    else "欄位: pnl≈前一期 NAV x 本期報酬估算；cum=本查詢期間累積報酬；"
                    "top=本期絕對持倉比例變動最大的標的。"
                ),
            ]
        )
    return header


def _position_line(row: dict[str, Any]) -> str:
    action = str(row.get("action") or "").strip().upper()
    label = _symbol_label(row)
    if action and action != "HOLD":
        label = f"{label} **{action}**"
    lines = [
        label,
        _kv_line(
            ("now", _pct(row.get("current_weight"))),
            ("target", _pct(row.get("target_weight"))),
            ("delta", _signed_pct(row.get("delta_weight"))),
        ),
    ]
    if _float_or_none(row.get("target_value")) is not None:
        lines.append(
            _kv_line(
                ("target_value", _money(row.get("target_value"))),
                ("current_value", _money(row.get("current_value"))),
                ("delta_value", _signed_money(row.get("delta_value"))),
            )
        )
    lines.append(
        _kv_line(
            ("px", _price(row.get("current_price"))),
            ("raw_score", _num(_row_raw_score(row), 4)),
        )
    )
    status = _position_status_label(row)
    if status:
        lines.append(f"狀態: `{status}`")
    lines.append(_return_pnl_line(row, ("current_weight", "holding_ratio", "target_weight")))
    return "\n".join(lines)


def _rebalance_line(row: dict[str, Any]) -> str:
    delta = _float_or_none(row.get("delta_weight")) or 0.0
    side = str(row.get("action") or ("BUY" if delta > 0 else "SELL"))
    lines = [
        f"{_symbol_label(row)} **{side}**",
        _kv_line(
            ("delta", _signed_pct(delta)),
            ("px", _price(row.get("trade_price", row.get("current_price")))),
        ),
        _kv_line(
            ("now", _pct(row.get("current_weight"))),
            ("target", _pct(row.get("target_weight"))),
            ("raw_score", _num(_row_raw_score(row), 4)),
        ),
        _return_pnl_line(row, ("current_weight", "holding_ratio", "target_weight")),
    ]
    status = _position_status_label(row)
    if status:
        lines.append(f"狀態: `{status}`")
    if _float_or_none(row.get("delta_value")) is not None:
        lines.append(
            _kv_line(
                ("delta_value", _signed_money(row.get("delta_value"))),
                ("current_value", _money(row.get("current_value"))),
                ("target_value", _money(row.get("target_value"))),
            )
        )
    return "\n".join(lines)


def _stock_history_block(row: dict[str, Any]) -> str:
    shares = int(_float_or_none(row.get("shares")) or 0)
    prev_shares = int(_float_or_none(row.get("prev_shares")) or 0)
    share_delta = int(_float_or_none(row.get("share_delta")) or 0)
    price_pairs: list[tuple[str, Any]] = []
    if str(row.get("execution_mode") or "").lower() == "tw_day_trade":
        price_pairs.extend(
            [
                ("open", _price(row.get("entry_price", row.get("price")))),
                ("close", _price(row.get("exit_price"))),
            ]
        )
    else:
        price_pairs.append(("px", _price(row.get("price"))))
    lines = [
            f"`{row.get('display_date', row.get('date', 'n/a'))}` **{row.get('action', 'HOLD')}**",
            _kv_line(
                ("shares", f"{prev_shares}->{shares}"),
                ("delta", f"{share_delta:+d}"),
                *price_pairs,
            ),
            _kv_line(
                ("hold", _pct(row.get("holding_ratio"))),
                ("delta", _signed_pct(row.get("holding_ratio_delta"))),
                ("actual", _pct(row.get("actual_weight"))),
            ),
            _kv_line(
                ("model", _pct(row.get("model_weight"))),
                ("model_delta", _signed_pct(row.get("model_weight_delta"))),
                ("mv", _money(row.get("market_value"))),
                ("delta_mv", _signed_money(row.get("market_value_delta"))),
            ),
            _kv_line(
                ("portfolio", _signed_pct(row.get("portfolio_return"))),
                ("benchmark", _signed_pct(row.get("benchmark_return"))),
                ("turnover", _pct(row.get("turnover"))),
            ),
            _return_pnl_line(row, ("prev_holding_ratio", "holding_ratio", "current_weight", "target_weight")),
        ]
    if row.get("position_source") == "signal_target":
        lines.insert(1, "`source=signal_target` 尚未有同日整數成交/持倉紀錄")
    return "\n".join(lines)


def _portfolio_change_counts(row: dict[str, Any]) -> str:
    counts = row.get("change_counts")
    if not isinstance(counts, dict) or not counts:
        return "none"
    parts = [f"{key}={counts[key]}" for key in sorted(counts)]
    return " ".join(parts)


def _portfolio_change_line(row: dict[str, Any]) -> str:
    label = _symbol_label(row)
    pnl_weight_keys = (
        ("current_weight", "holding_ratio", "target_weight")
        if row.get("is_live_signal")
        else ("prev_holding_ratio", "holding_ratio", "current_weight", "target_weight")
    )
    parts = [
        f"{label} {row.get('action', 'HOLD')}",
        f"Δhold={_signed_pct(row.get('holding_ratio_delta'))}",
        f"hold={_pct(row.get('holding_ratio'))}",
        f"stock_ret={_signed_pct_zero_plain(_position_adjusted_return(row, pnl_weight_keys))}",
        f"pnl_contrib={_signed_pct_zero_plain(_portfolio_return_contribution(row, pnl_weight_keys))}",
    ]
    if _float_or_none(row.get("market_value")) is not None:
        parts.append(f"value={_money(row.get('market_value'))}")
    if _float_or_none(row.get("market_value_delta")) is not None:
        parts.append(f"Δvalue={_signed_money(row.get('market_value_delta'))}")
    if row.get("shares") is not None or row.get("share_delta") is not None:
        parts.append(f"shares={int(_float_or_none(row.get('shares')) or 0)}")
        parts.append(f"Δsh={int(_float_or_none(row.get('share_delta')) or 0):+d}")
    if str(row.get("execution_mode") or "").lower() == "tw_day_trade":
        parts.append(f"open={_price(row.get('entry_price', row.get('price')))}")
        parts.append(f"close={_price(row.get('exit_price'))}")
    else:
        parts.append(f"px={_price(row.get('price'))}")
    return " ".join(parts)


def _portfolio_change_block(row: dict[str, Any], index: int) -> str:
    label = _symbol_label(row)
    action = str(row.get("action") or "HOLD").strip().upper() or "HOLD"
    pnl_weight_keys = (
        ("current_weight", "holding_ratio", "target_weight")
        if row.get("is_live_signal")
        else ("prev_holding_ratio", "holding_ratio", "current_weight", "target_weight")
    )
    day_trade = str(row.get("execution_mode") or "").lower() == "tw_day_trade"
    position_pairs: list[tuple[str, Any]] = []
    # A day-trade history row always starts flat. Its holding, value, and shares
    # therefore already equal their respective deltas; displaying both copies
    # wastes most of a one-day Discord page without adding information.
    if not day_trade:
        position_pairs.append(("Δhold", _signed_pct(row.get("holding_ratio_delta"))))
    position_pairs.extend(
        [
            ("hold", _pct(row.get("holding_ratio"))),
            ("stock_ret", _signed_pct_zero_plain(_position_adjusted_return(row, pnl_weight_keys))),
            ("pnl_contrib", _signed_pct_zero_plain(_portfolio_return_contribution(row, pnl_weight_keys))),
        ]
    )
    if day_trade:
        lines = [f"    {index}. {label} **{action}**  " + _kv_inline(*position_pairs)]
    else:
        lines = [
            f"    {index}. {label} **{action}**",
            "       " + _kv_inline(*position_pairs),
        ]
    value_pairs: list[tuple[str, Any]] = []
    if _float_or_none(row.get("market_value")) is not None:
        value_pairs.append(("value", _money(row.get("market_value"))))
    if not day_trade and _float_or_none(row.get("market_value_delta")) is not None:
        value_pairs.append(("Δvalue", _signed_money(row.get("market_value_delta"))))
    if row.get("shares") is not None or row.get("share_delta") is not None:
        value_pairs.append(("shares", int(_float_or_none(row.get("shares")) or 0)))
        if not day_trade:
            value_pairs.append(("Δsh", f"{int(_float_or_none(row.get('share_delta')) or 0):+d}"))
    if day_trade:
        value_pairs.append(("open", _price(row.get("entry_price", row.get("price")))))
        value_pairs.append(("close", _price(row.get("exit_price"))))
    else:
        value_pairs.append(("px", _price(row.get("price"))))
    lines.append("       " + _kv_inline(*value_pairs))
    return "\n".join(lines)


def _portfolio_history_block(row: dict[str, Any]) -> str:
    changes = row.get("changes")
    change_rows = changes if isinstance(changes, list) else []
    day_trade = str(row.get("execution_mode") or "").strip().lower() == "tw_day_trade"
    signal_target = row.get("position_source") == "signal_target"
    position_pairs: list[tuple[str, Any]] = [
        ("pos", row.get("position_count", "n/a")),
        ("long", row.get("long_count", "n/a")),
        ("short", row.get("short_count", "n/a")),
    ]
    if not day_trade:
        position_pairs.append(("changes", row.get("change_count", 0)))
    lines = [
        f"`{row.get('display_date', row.get('date', 'n/a'))}`",
        _kv_line(
            ("ret", _signed_pct(row.get("portfolio_return"))),
            ("bench", _signed_pct(row.get("benchmark_return"))),
            ("pnl", _signed_money(row.get("profit_value"))),
        ),
        (
            _kv_line(
                ("cum", _signed_pct(row.get("cumulative_return"))),
                ("target_turnover" if signal_target else "turnover", _pct(row.get("turnover"))),
                ("open_nav", _money(row.get("open_nav", row.get("nav")))),
                ("close_nav", _money(row.get("close_nav"))),
            )
            if day_trade
            else _kv_line(
                ("cum", _signed_pct(row.get("cumulative_return"))),
                ("turnover", _pct(row.get("turnover"))),
                ("nav", _money(row.get("nav"))),
            )
        ),
        _kv_line(
            (
                "target_gross" if signal_target else "open_gross" if day_trade else "gross",
                _pct(row.get("gross_ratio")),
            ),
            (
                "target_net" if signal_target else "open_net" if day_trade else "net",
                _signed_pct(row.get("net_ratio")),
            ),
            (
                "target_cash" if signal_target else "open_cash" if day_trade else "cash",
                _pct(row.get("cash_ratio")),
            ),
        ),
        _kv_line(*position_pairs),
        f"  change_mix: `{_portfolio_change_counts(row)}`",
    ]
    if signal_target:
        lines.insert(
            1,
            "`source=signal_target` 已觀察當日開盤價的模型目標；尚未有同日整數成交或收盤損益。",
        )
        if row.get("execution_constraints_complete") is False:
            notice = _shorten(row.get("execution_constraints_notice"), 260)
            lines.insert(2, f"  限制: `{notice or '同日官方當沖資格尚未完整套用'}`")
    requested_gross = _float_or_none(row.get("requested_gross_ratio"))
    if requested_gross is not None:
        executed_gross = _float_or_none(row.get("gross_ratio")) or 0.0
        lines.insert(
            4,
            _kv_line(
                ("model_gross", _pct(requested_gross)),
                ("open_executed", _pct(executed_gross)),
                ("fill", _pct(row.get("execution_fill_ratio"))),
                ("model_pos", row.get("requested_position_count", "n/a")),
            ),
        )
        if day_trade and requested_gross > 1e-12 and executed_gross <= 1e-12:
            lines.insert(
                5,
                "  未成交: 開盤目標受到前一交易日成交量、整張股數、交易遮罩與可用資金限制。",
            )
    displayed_changes = change_rows
    if displayed_changes:
        total_changes = int(row.get("change_count") or len(displayed_changes))
        lines.append(f"  top changes: `{len(displayed_changes)}/{total_changes}`")
        for index, item in enumerate(displayed_changes, start=1):
            if isinstance(item, dict):
                lines.append(_portfolio_change_block(item, index))
    else:
        lines.append("  top changes: none")
    return "\n".join(lines)


def _portfolio_history_pages(
    cfg: LiveMarketConfig,
    result: PortfolioHistoryResult,
    *,
    debug: bool = False,
) -> list[str]:
    """Render exactly one history period per Discord page without splitting it."""

    rows = list(result.rows)
    if not rows:
        return [f"**portfolio history**\n(no rows)\n\n{INVESTMENT_WARNING}"]
    _validate_day_trade_portfolio_history_result(cfg, result)
    max_chars = 4000
    page_count = len(rows)
    pages: list[str] = []
    for page_index, source_row in enumerate(rows, start=1):
        source_changes = (
            [dict(item) for item in source_row.get("changes", []) if isinstance(item, dict)]
            if isinstance(source_row.get("changes"), list)
            else []
        )

        row = dict(source_row)
        row["changes"] = source_changes
        lines = [
            f"**portfolio history · {cfg.market}**  `page={page_index}/{page_count}`",
            "",
            _portfolio_history_block(row),
        ]
        if debug:
            lines.append(
                _kv_line(
                    ("fold", _display_path(result.fold_dir)),
                    ("sources", len(result.source_paths)),
                    ("display_tz", _display_tz_text(cfg)),
                )
            )
        _append_investment_warning(lines)
        page = "\n".join(lines)
        if len(page) > max_chars:
            day = source_row.get("display_date", source_row.get("date", "n/a"))
            raise RuntimeError(
                f"portfolio history day {day} cannot fit all {len(source_changes)} top changes "
                f"in one Discord page ({len(page)}>{max_chars})"
            )
        pages.append(page)
    if len(pages) != len(rows):
        raise RuntimeError("portfolio history pagination must produce exactly one page per period")
    return pages


def _decision_line(row: dict[str, Any]) -> str:
    constraint = str(row.get("constraint") or "")
    constraint_text = f" constraint=`{constraint}`" if constraint else ""
    status = _position_status_label(row)
    status_text = f" status=`{status}`" if status else ""
    return (
        f"{_symbol_label(row)} **{row.get('action', 'HOLD')}** "
        f"delta=`{_signed_pct(row.get('delta_weight'))}` "
        f"target=`{_pct(row.get('target_weight'))}` "
        f"score=`{_num(row.get('score'), 3)}` "
        f"rank=`{row.get('abs_score_rank', 'n/a')}` "
        f"px=`{_price(row.get('trade_price', row.get('current_price')))}` "
        f"stock_ret=`{_signed_pct_zero_plain(_position_adjusted_return(row, ('current_weight', 'holding_ratio', 'target_weight')))}` "
        f"pnl_contrib=`{_signed_pct_zero_plain(_portfolio_return_contribution(row, ('current_weight', 'holding_ratio', 'target_weight')))}` "
        f"{constraint_text} "
        f"{status_text} "
        f"reason=`{_shorten(row.get('decision_reason', ''), 100)}`"
    )


def _decision_block(row: dict[str, Any]) -> str:
    constraint = str(row.get("constraint") or "").strip()
    constraint_text = constraint if constraint else "none"
    return "\n".join(
        [
            f"{_symbol_label(row)} **{row.get('action', 'HOLD')}**",
            _kv_line(
                ("now", _pct(row.get("current_weight"))),
                ("model", _pct(row.get("model_weight"))),
                ("target", _pct(row.get("target_weight"))),
                ("delta", _signed_pct(row.get("delta_weight"))),
            ),
            _kv_line(
                ("px", _price(row.get("trade_price", row.get("current_price")))),
                ("raw_score", _num(_row_raw_score(row), 4)),
                ("score", _num(row.get("score"), 4)),
                ("rank", row.get("abs_score_rank", "n/a")),
            ),
            _return_pnl_line(row, ("current_weight", "holding_ratio", "target_weight")),
            _kv_line(
                ("target_rank", row.get("abs_target_rank", "n/a")),
                ("gate", _num(row.get("stock_market_gate"), 3)),
                ("market_delta", _num(row.get("market_delta_norm"), 3)),
            ),
            _kv_line(
                ("tradable", row.get("tradable")),
                ("can_buy", row.get("can_buy")),
                ("can_sell", row.get("can_sell")),
                ("constraint", constraint_text),
            ),
            f"  status: `{_position_status_label(row) or '一般'}`",
            f"  reason: `{_shorten(row.get('decision_reason', ''), 220)}`",
        ]
    )


def _action_counts(rows: list[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in rows:
        action = str(row.get("action") or "UNKNOWN").upper()
        counts[action] = counts.get(action, 0) + 1
    return counts


def _action_count_text(rows: list[dict[str, Any]]) -> str:
    counts = _action_counts(rows)
    parts = [f"{action}={counts.get(action, 0)}" for action in ("BUY", "SELL", "REDUCE", "EXIT", "HOLD")]
    extra = sorted(key for key in counts if key not in {"BUY", "SELL", "REDUCE", "EXIT", "HOLD"})
    parts.extend(f"{key}={counts[key]}" for key in extra)
    return " ".join(parts)


def _filter_decision_rows(
    rows: list[dict[str, Any]],
    *,
    symbol: str = "",
    action: str = "actionable",
    actionable_only: bool = True,
) -> list[dict[str, Any]]:
    symbol_query = str(symbol or "").strip().lower()
    action_query = str(action or ("actionable" if actionable_only else "all")).strip().lower()
    if not action_query:
        action_query = "actionable" if actionable_only else "all"
    filtered = list(rows)
    if symbol_query:
        filtered = [
            row
            for row in filtered
            if symbol_query in str(row.get("symbol") or "").lower()
            or symbol_query in str(row.get("name") or "").lower()
        ]
    if action_query in {"actionable", "trade", "trades"}:
        filtered = [row for row in filtered if str(row.get("action") or "").upper() != "HOLD"]
    elif action_query not in {"all", "any", "*"}:
        wanted = action_query.upper()
        filtered = [row for row in filtered if str(row.get("action") or "").upper() == wanted]
    return filtered


def _sort_decision_rows(rows: list[dict[str, Any]], sort_by: str) -> list[dict[str, Any]]:
    key = str(sort_by or "delta").strip().lower()
    if key in {"score", "abs_score"}:
        sort_key = lambda row: (_row_abs(row, "score"), _row_abs(row, "delta_weight"), _row_abs(row, "target_weight"))
    elif key in {"target", "weight", "abs_target"}:
        sort_key = lambda row: (_row_abs(row, "target_weight"), _row_abs(row, "delta_weight"), _row_abs(row, "score"))
    elif key in {"return", "price_return", "ret"}:
        sort_key = lambda row: (_row_abs(row, "price_return"), _row_abs(row, "delta_weight"), _row_abs(row, "score"))
    elif key in {"rank", "score_rank"}:
        def sort_key(row: dict[str, Any]) -> tuple[float, float, float]:
            rank = _float_or_none(row.get("abs_score_rank"))
            rank_score = -rank if rank is not None else float("-inf")
            return (rank_score, _row_abs(row, "delta_weight"), _row_abs(row, "target_weight"))
    else:
        sort_key = lambda row: (_row_abs(row, "delta_weight"), _row_abs(row, "target_weight"), _row_abs(row, "score"))
    return sorted(rows, key=sort_key, reverse=True)


def _driver_line(row: dict[str, Any], *, feature: bool = False) -> str:
    if feature:
        return f"{row.get('feature')}: {_num(row.get('weighted_abs_value'), 4)}"
    label = str(row.get("symbol") or "")
    name = str(row.get("name") or "").strip()
    if name:
        label += f" {name}"
    return f"{label}: score={_num(row.get('score'), 4)} target={_pct(row.get('target_weight'))}"


def _decision_overview_page(
    *,
    summary: dict[str, Any],
    summary_path: Path,
    explain_path: Path,
    rows_all: list[dict[str, Any]],
    rows_filtered: list[dict[str, Any]],
    symbol: str,
    action: str,
    sort_by: str,
    debug: bool = False,
) -> str:
    explanation = summary.get("model_explanation") if isinstance(summary.get("model_explanation"), dict) else {}
    features = explanation.get("top_feature_drivers") if isinstance(explanation.get("top_feature_drivers"), list) else []
    scores = explanation.get("top_score_drivers") if isinstance(explanation.get("top_score_drivers"), list) else []
    report_path = summary.get("decision_report_path") or summary.get("decision_explanation_markdown_path") or str(explain_path)
    lines = [
        f"**decision explanation**",
        f"`{summary.get('signal_id', summary_path.parent.name)}`",
        _kv_line(
            ("market", summary.get("market", "n/a")),
            ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
            ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
        ),
        _kv_line(
            ("rows", f"{len(rows_filtered)}/{len(rows_all)}"),
            ("symbol", symbol or "all"),
            ("action", action or "actionable"),
            ("sort", sort_by or "delta"),
        ),
        "",
        "**action mix**",
        _kv_line(("all", _action_count_text(rows_all))),
        _kv_line(("filtered", _action_count_text(rows_filtered))),
        "",
        "**model context**",
        _kv_line(("confidence", _num(explanation.get("confidence_proxy_score_std"), 4))),
    ]
    if debug:
        lines.extend(
            [
                _kv_line(
                    ("fold", summary.get("fold_id", "n/a")),
                    ("display_tz", summary.get("display_timezone_label") or display_timezone_label(summary.get("display_timezone"))),
                ),
                _kv_line(("source", _shorten(explanation.get("source", "score/weight decision table"), 80))),
            ]
        )
    if features:
        lines.append("  feature drivers:")
        lines.extend(f"    {index}. {_driver_line(row, feature=True)}" for index, row in enumerate(features[:5], start=1) if isinstance(row, dict))
    if scores:
        lines.append("  score drivers:")
        lines.extend(f"    {index}. {_driver_line(row)}" for index, row in enumerate(scores[:5], start=1) if isinstance(row, dict))
    lines.extend(
        [
            "",
            "**欄位說明**",
            "score=模型排序分數；model=交易約束前權重；target=最終目標權重；delta=要調整的權重。",
            "gate/market_delta=Transformer 市場脈絡影響；constraint=買賣/交易限制。",
        ]
    )
    if debug:
        lines.extend(
            [
                "",
                "**files**",
                f"report: `{report_path}`",
                f"table: `{explain_path}`",
            ]
        )
    _append_investment_warning(lines)
    return "\n".join(lines)


def _daily_summary_message(cfg: LiveMarketConfig, *, debug: bool = False) -> str:
    status = _runtime_status_for_display(cfg)
    latest = _latest_market_signal(cfg)
    lines = [
        f"**daily summary** {cfg.label}",
        _kv_line(("status", status.status), ("generated", "yes" if latest else "no")),
        _kv_line(
            ("data", _display_cfg_time(cfg, status.data.last_data_date or "n/a")),
            ("panel", _display_cfg_time(cfg, status.data.panel_date or "n/a")),
            ("benchmark", _display_cfg_time(cfg, status.data.benchmark_date or "n/a")),
        ),
    ]
    if debug:
        lines.append(_kv_line(("display_tz", _display_tz_text(cfg))))
    if not status.data.fresh:
        lines.append(f"warning: 資料過期，目前不建議使用。 `{status.data.reason or 'stale'}`")
    notice = _market_notice(status)
    if notice:
        lines.append(f"notice: {notice}")
    if latest is not None:
        path, summary = latest
        summary = _summary_with_capital_context(cfg, summary)
        portfolio_return = _float_or_none(summary.get("portfolio_simple_return"))
        baseline_return = _float_or_none(summary.get("benchmark_simple_return"))
        excess_return = None if portfolio_return is None or baseline_return is None else portfolio_return - baseline_return
        lines.extend(
            [
                "",
                "**latest signal**",
                _kv_line(
                    ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
                    ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
                ),
                _kv_line(
                    ("portfolio", _signed_pct(portfolio_return)),
                    ("baseline", _signed_pct(baseline_return)),
                    ("excess", _signed_pct(excess_return)),
                    ("turnover", _pct(summary.get("turnover"))),
                ),
            ]
        )
        if debug:
            lines.extend(
                [
                    _kv_line(
                        ("signal", summary.get("signal_id", path.parent.name)),
                        ("fold", summary.get("fold_id", "n/a")),
                    ),
                    f"artifact: `{path}`",
                ]
            )
        if _float_or_none(summary.get("portfolio_pnl_value")) is not None:
            lines.append(
                _kv_line(
                    ("capital", _money(summary.get("display_capital"))),
                    ("pnl", _signed_money(summary.get("portfolio_pnl_value"))),
                    ("baseline_pnl", _signed_money(summary.get("benchmark_pnl_value"))),
                    ("excess_pnl", _signed_money(summary.get("excess_pnl_value"))),
                )
            )
        recent = summary.get("recent_performance") if isinstance(summary.get("recent_performance"), dict) else {}
        if recent:
            lines.append(
                _kv_line(
                    ("period", recent.get("window_label") or f"過去{recent.get('window_days', 'n')}期"),
                    ("strategy", _signed_pct(recent.get("strategy_return"))),
                    ("baseline", _signed_pct(recent.get("benchmark_return"))),
                    ("excess", _signed_pct(recent.get("excess_return"))),
                )
            )
            if _float_or_none(recent.get("strategy_pnl_value")) is not None:
                lines.append(
                    _kv_line(
                        ("pnl", _signed_money(recent.get("strategy_pnl_value"))),
                        ("baseline_pnl", _signed_money(recent.get("benchmark_pnl_value"))),
                        ("excess_pnl", _signed_money(recent.get("excess_pnl_value"))),
                    )
                )
        warnings = summary.get("risk_warnings") if isinstance(summary.get("risk_warnings"), list) else []
        if warnings:
            lines.append("risk warning: " + " | ".join(str(item) for item in warnings[:3]))
        top = summary.get("top_positions") if isinstance(summary.get("top_positions"), list) else []
        top = [
            row
            for row in top
            if isinstance(row, dict)
            and is_display_position_row(row)
        ]
        if top:
            lines.append("top positions:")
            lines.extend(
                f"  {index}. {_symbol_label(row)} `{_pct(row.get('weight'))}`"
                for index, row in enumerate(top[:5], start=1)
            )
    _append_investment_warning(lines)
    return "\n".join(lines)


class PagedTextView(discord.ui.View):
    def __init__(self, pages: list[str], *, timeout: float | None = 30 * 60) -> None:
        super().__init__(timeout=timeout)
        self.pages = pages
        self.index = 0
        self._sync_buttons()

    def _sync_buttons(self) -> None:
        last = len(self.pages) - 1
        for item in self.children:
            if not isinstance(item, discord.ui.Button):
                continue
            if item.custom_id in {"page_first", "page_prev"}:
                item.disabled = self.index <= 0
            elif item.custom_id in {"page_next", "page_last"}:
                item.disabled = self.index >= last

    async def _show(self, interaction: discord.Interaction) -> None:
        self._sync_buttons()
        try:
            await interaction.response.edit_message(
                **_discord_page_kwargs(self.pages[self.index]),
                view=self,
            )
        except discord.NotFound:
            return
        except discord.HTTPException as exc:
            if getattr(exc, "status", None) == 404:
                return
            raise

    @discord.ui.button(label="<<", style=discord.ButtonStyle.secondary, custom_id="page_first")
    async def first_page(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        del button
        self.index = 0
        await self._show(interaction)

    @discord.ui.button(label="Prev", style=discord.ButtonStyle.secondary, custom_id="page_prev")
    async def prev_page(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        del button
        self.index = max(0, self.index - 1)
        await self._show(interaction)

    @discord.ui.button(label="Next", style=discord.ButtonStyle.secondary, custom_id="page_next")
    async def next_page(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        del button
        self.index = min(len(self.pages) - 1, self.index + 1)
        await self._show(interaction)

    @discord.ui.button(label=">>", style=discord.ButtonStyle.secondary, custom_id="page_last")
    async def last_page(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        del button
        self.index = len(self.pages) - 1
        await self._show(interaction)


class SignalReviewView(discord.ui.View):
    def __init__(self, *, signal_id: str, market: str) -> None:
        super().__init__(timeout=24 * 60 * 60)
        self.signal_id = signal_id
        self.market = market

    async def _handle(self, interaction: discord.Interaction, action: str, *, restricted: bool = False) -> None:
        cfg = _resolve_market(self.market)
        try:
            if restricted:
                _require_trader_permission(interaction, cfg)
        except BotUserError as exc:
            await interaction.response.send_message(str(exc), ephemeral=True)
            return
        _record_audit_event(self.signal_id, action, interaction, market=self.market)
        await interaction.response.send_message(f"`{self.signal_id}` 已記錄 `{action}`。", ephemeral=True)

    @discord.ui.button(label="acknowledge", style=discord.ButtonStyle.primary)
    async def acknowledge(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        del button
        await self._handle(interaction, "acknowledge")

    @discord.ui.button(label="skip today", style=discord.ButtonStyle.secondary)
    async def skip_today(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        del button
        await self._handle(interaction, "skip_today", restricted=True)

    @discord.ui.button(label="mark reviewed", style=discord.ButtonStyle.success)
    async def mark_reviewed(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        del button
        await self._handle(interaction, "mark_reviewed")


@bot.tree.command(name="ask", description="詢問 Otto Suwen")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
@app_commands.describe(question="你的問題")
async def ask(interaction: discord.Interaction, question: str) -> None:
    await interaction.response.send_message(f"你的問題：{question}")


@bot.tree.command(name="guide", description="Show the investor-friendly stockAgent command guide.")
async def guide(interaction: discord.Interaction) -> None:
    await interaction.response.defer(thinking=True, ephemeral=True)
    await _send_long_response(interaction, _guide_message())


@bot.tree.command(name="subscribe", description="Manage personal scheduled signal alerts.")
@app_commands.describe(
    action="add/remove/list/clear",
    market="Market id. Omit with list, or with clear to clear all.",
    watchlist_only="Only DM changes that match your watchlist. Recommended.",
)
@app_commands.choices(
    action=[
        app_commands.Choice(name="add", value="add"),
        app_commands.Choice(name="remove", value="remove"),
        app_commands.Choice(name="list", value="list"),
        app_commands.Choice(name="clear", value="clear"),
    ]
)
@app_commands.autocomplete(market=market_autocomplete)
async def subscribe(
    interaction: discord.Interaction,
    action: str,
    market: str = "",
    watchlist_only: bool = True,
) -> None:
    user_id = getattr(interaction.user, "id", None)
    action_value = str(action or "").strip().lower()
    try:
        market_text = str(market or "").strip()
        if action_value == "add":
            cfg = _resolve_market(market_text)
            subscriptions = _set_user_subscription(user_id, cfg.market, watchlist_only=watchlist_only)
            verb = f"`{cfg.market}` subscribed"
        elif action_value in {"remove", "delete", "del"}:
            cfg = _resolve_market(market_text)
            subscriptions = _remove_user_subscription(user_id, cfg.market)
            verb = f"`{cfg.market}` unsubscribed"
        elif action_value == "clear":
            if market_text:
                cfg = _resolve_market(market_text)
                subscriptions = _remove_user_subscription(user_id, cfg.market)
                verb = f"`{cfg.market}` unsubscribed"
            else:
                subscriptions = _clear_user_subscriptions(user_id)
                verb = "all subscriptions cleared"
        elif action_value == "list":
            subscriptions = _user_subscriptions(user_id)
            verb = "current subscriptions"
        else:
            raise BotUserError("action 必須是 add/remove/list/clear。")
    except Exception as exc:
        await interaction.response.send_message(str(exc), ephemeral=True)
        return
    _record_audit_event(
        f"subscribe:{_user_state_key(user_id)}",
        f"subscribe_{action_value}",
        interaction,
        market=str(market or ""),
        watchlist_only=watchlist_only,
        subscriptions=subscriptions,
    )
    lines = [f"**subscribe** {verb}", *_subscription_summary_lines(user_id)]
    await interaction.response.send_message("\n".join(lines), ephemeral=True)


@bot.tree.command(name="latest", description="Show the latest saved signal without rerunning inference.")
@app_commands.describe(
    market="Market id",
    top_n="Rows to show in top positions and changes.",
    current_capital="Current account capital used to estimate PnL.",
    debug="Show signal ids, fingerprints, and artifact paths.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def latest(
    interaction: discord.Interaction,
    market: str = "",
    top_n: int = 8,
    current_capital: float = 0.0,
    debug: bool = False,
) -> None:
    await interaction.response.defer(thinking=True)
    try:
        cfg = _resolve_market(market)
        message = await asyncio.to_thread(
            lambda: _latest_signal_message(
                cfg,
                *_latest_signal_or_raise(cfg),
                top_n=max(0, int(top_n or 0)),
                current_capital=current_capital,
                debug=debug,
            )
        )
    except Exception as exc:
        await _send_command_error(interaction, "latest", exc)
        return
    await _send_long_response(interaction, message)


@bot.tree.command(name="changes", description="Show latest actionable rebalance changes.")
@app_commands.describe(
    market="Market id",
    action="actionable/all/BUY/SELL/REDUCE/EXIT/HOLD.",
    limit="Max rows to show. 0 means all matching rows.",
    page_size="Rows per page, clamped to 10-40.",
    watchlist_only="Only show symbols in your watchlist for this market.",
    current_capital="Current account capital used to estimate trade amounts.",
    debug="Show signal id, display timezone, and artifact path.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def changes(
    interaction: discord.Interaction,
    market: str = "",
    action: str = "actionable",
    limit: int = 0,
    page_size: int = 20,
    watchlist_only: bool = False,
    current_capital: float = 0.0,
    debug: bool = False,
) -> None:
    await interaction.response.defer(thinking=True)
    try:
        cfg = _resolve_market(market)
        watchlist = _user_watchlist(getattr(interaction.user, "id", None), cfg.market) if watchlist_only else []
        if watchlist_only and not watchlist:
            await interaction.followup.send(f"`{cfg.market}` 你的 watchlist 是空的，先用 `/watch action:add symbol:<代號>` 加入。")
            return
        pages = await asyncio.to_thread(
            lambda: _latest_changes_pages(
                cfg,
                *_latest_signal_or_raise(cfg),
                action=action,
                limit=limit,
                page_size=page_size,
                current_capital=current_capital,
                watchlist=watchlist,
                debug=debug,
            )
        )
    except Exception as exc:
        await _send_command_error(interaction, "changes", exc)
        return
    await _send_paginated_response(interaction, pages)


@bot.tree.command(name="performance", description="Show strategy performance versus baseline.")
@app_commands.describe(
    market="Market id",
    days="Artifact history window to compound. Default 32 periods.",
    current_capital="Current account capital used to estimate PnL.",
    debug="Show history load/debug details.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def performance(
    interaction: discord.Interaction,
    market: str = "",
    days: int = 32,
    current_capital: float = 0.0,
    debug: bool = False,
) -> None:
    await interaction.response.defer(thinking=True)
    try:
        cfg = _resolve_market(market)
        summary_path, summary = _latest_signal_or_raise(cfg)
        message = await asyncio.to_thread(
            _performance_message,
            cfg,
            summary_path,
            summary,
            days=days,
            current_capital=current_capital,
            debug=debug,
        )
    except Exception as exc:
        await _send_command_error(interaction, "performance", exc)
        return
    await _send_long_response(interaction, message)


@bot.tree.command(name="risk", description="Show latest portfolio risk and concentration.")
@app_commands.describe(
    market="Market id",
    top_n="Largest positions to show.",
    debug="Show artifact path.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def risk(
    interaction: discord.Interaction,
    market: str = "",
    top_n: int = 10,
    debug: bool = False,
) -> None:
    await interaction.response.defer(thinking=True)
    try:
        cfg = _resolve_market(market)
        summary_path, summary = _latest_signal_or_raise(cfg)
        message = await asyncio.to_thread(
            _risk_message,
            cfg,
            summary_path,
            summary,
            top_n=top_n,
            debug=debug,
        )
    except Exception as exc:
        await _send_command_error(interaction, "risk", exc)
        return
    await _send_long_response(interaction, message)


@bot.tree.command(name="watch", description="Manage your per-market symbol watchlist.")
@app_commands.describe(
    market="Market id",
    action="add/update/remove/delete/list/clear/enable/disable",
    symbol="Symbol to add, update, or remove. For update, this is the old symbol.",
    new_symbol="New symbol for action:update.",
    alerts="Enable personal watchlist DM alerts for this market.",
)
@app_commands.choices(
    action=[
        app_commands.Choice(name="add", value="add"),
        app_commands.Choice(name="update", value="update"),
        app_commands.Choice(name="remove", value="remove"),
        app_commands.Choice(name="delete", value="delete"),
        app_commands.Choice(name="list", value="list"),
        app_commands.Choice(name="clear", value="clear"),
        app_commands.Choice(name="enable alerts", value="enable"),
        app_commands.Choice(name="disable alerts", value="disable"),
    ]
)
@app_commands.autocomplete(market=market_autocomplete)
async def watchlist_command(
    interaction: discord.Interaction,
    action: str,
    market: str = "",
    symbol: str = "",
    new_symbol: str = "",
    alerts: bool = True,
) -> None:
    cfg = _resolve_market(market)
    user_id = getattr(interaction.user, "id", None)
    action_value = str(action).strip().lower()
    try:
        if action_value == "add":
            normalized = _normalize_watch_symbol(symbol)
            if not normalized:
                raise BotUserError("請提供要加入 watchlist 的 symbol。")
            items = _add_user_watch_symbol(user_id, cfg.market, normalized)
            if alerts:
                _set_user_subscription(user_id, cfg.market, watchlist_only=True)
            verb = "加入"
        elif action_value in {"update", "replace", "modify", "set"}:
            items = _replace_user_watch_symbol(user_id, cfg.market, symbol, new_symbol)
            if alerts:
                _set_user_subscription(user_id, cfg.market, watchlist_only=True)
            verb = "更新"
        elif action_value in {"remove", "delete", "del"}:
            normalized = _normalize_watch_symbol(symbol)
            if not normalized:
                raise BotUserError("請提供要移除的 symbol。")
            items = _remove_user_watch_symbol(user_id, cfg.market, normalized)
            verb = "移除"
        elif action_value == "clear":
            items = _clear_user_watchlist(user_id, cfg.market)
            verb = "清空"
        elif action_value == "list":
            items = _user_watchlist(user_id, cfg.market)
            verb = "目前"
        elif action_value in {"enable", "on", "subscribe"}:
            items = _user_watchlist(user_id, cfg.market)
            _set_user_subscription(user_id, cfg.market, watchlist_only=True)
            verb = "啟用提醒"
        elif action_value in {"disable", "off", "unsubscribe"}:
            items = _user_watchlist(user_id, cfg.market)
            _remove_user_subscription(user_id, cfg.market)
            verb = "停用提醒"
        else:
            raise BotUserError("action 必須是 add/update/remove/delete/list/clear/enable/disable。")
    except Exception as exc:
        await interaction.response.send_message(str(exc), ephemeral=True)
        return
    _record_audit_event(
        f"watch:{cfg.market}",
        f"watch_{action_value}",
        interaction,
        market=cfg.market,
        symbol=_normalize_watch_symbol(symbol),
        new_symbol=_normalize_watch_symbol(new_symbol),
        watchlist=items,
        alerts=cfg.market in _user_subscriptions(user_id),
    )
    content = ", ".join(f"`{item}`" for item in items) if items else "(empty)"
    alert_text = "on" if cfg.market in _user_subscriptions(user_id) else "off"
    await interaction.response.send_message(
        f"`{cfg.market}` watchlist 已{verb}: {content}\nalerts=`{alert_text}` mode=`watchlist_only`",
        ephemeral=True,
    )


def _intraday_waits_for_opening(now: datetime | None = None) -> bool:
    """Give the scheduled opening batch first use of quotes and inference."""
    observed = now or datetime.now(ZoneInfo("Asia/Taipei"))
    # The calendar/state reads are needed only for this 45-second boundary.
    gate = observed.replace(hour=9, minute=0, second=0, microsecond=0)
    if not -30.0 <= (observed - gate).total_seconds() < 15.0:
        return False
    for market in _scheduled_markets():
        cfg = _resolve_market(market)
        if not bool(getattr(cfg, "day_trade_simulation_enabled", False)):
            continue
        session_open, _reason = _scheduled_market_session_day(cfg, observed)
        if session_open and _day_trade_schedule_state(cfg, observed.date().isoformat()) == "retry":
            return True
    return bot._opening_attempt_started_monotonic is not None


async def _intraday_signal_now_result(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
    *,
    price_source: str | None,
    top_n: int,
    min_abs_delta: float,
    include_unconstrained_raw_scores: bool,
    debug: bool,
) -> Any:
    """Coalesce overlapping identical requests, with no completed-price TTL.

    Each new request after completion obtains a new price set. The durable
    per-signal artifact still backs review buttons, while only the scheduled
    execution path can replace its latest-signal pointer.
    """

    key = repr((
        cfg, getattr(status, "data", None), price_source, int(top_n),
        float(min_abs_delta), bool(include_unconstrained_raw_scores), bool(debug),
    ))
    task = bot._intraday_signal_inflight.get(key)
    joined = task is not None and not task.done()
    if not joined:
        async def generate() -> Any:
            timing: dict[str, Any] = {}
            barrier_started = time.perf_counter()
            while await asyncio.to_thread(_intraday_waits_for_opening):
                await asyncio.sleep(0.05)
            timing["opening_priority_wait_ms"] = round((time.perf_counter() - barrier_started) * 1000.0, 3)
            result = await _run_market_signal(
                market=cfg.market,
                price_source=price_source,
                top_n=top_n,
                min_abs_delta=min_abs_delta,
                include_unconstrained_raw_scores=include_unconstrained_raw_scores,
                day_trade_model_observation="latest_quote",
                progress_label=f"signal-now-intraday:{cfg.market}",
                prepared_status=status,
                publish_latest=False,
                _timing_sink=timing,
                _prefetch_prices=True,
            )
            result.summary["signal_worker_timing"] = timing
            return await asyncio.to_thread(
                _enrich_signal_performance_for_discord,
                cfg, result, max_rows=0, debug=debug,
            )

        task = asyncio.create_task(generate())
        bot._intraday_signal_inflight[key] = task

        def finished(done: asyncio.Task[Any]) -> None:
            if bot._intraday_signal_inflight.get(key) is done:
                bot._intraday_signal_inflight.pop(key, None)
            if not done.cancelled():
                done.exception()  # also observe a failure if every waiter left

        task.add_done_callback(finished)
    # One cancelled Discord interaction cannot cancel another user's result.
    generated = await asyncio.shield(task)
    result = copy.copy(generated)
    result.summary = copy.deepcopy(generated.summary)
    result.summary["signal_now_singleflight_joined"] = joined
    return result


async def _handle_signal_now_command(
    interaction: discord.Interaction,
    *,
    market: str,
    mode: str,
    price_source: str,
    top_n: int,
    min_abs_delta: float,
    refresh_data: bool,
    debug: bool,
) -> None:
    command_started = time.perf_counter()
    normalized_mode = _normalize_signal_now_mode(mode)
    include_raw_universe = normalized_mode == "raw_scores"
    command_name = "raw_score_now" if include_raw_universe else "signal_now"
    await interaction.response.defer(thinking=True)
    deferred_at = time.perf_counter()
    _record_audit_event(
        f"interaction:{getattr(interaction, 'id', 'unknown')}",
        "accepted",
        interaction,
        command=f"/{command_name}",
        requested_market=str(market or ""),
        requested_price_source=price_source,
        mode=normalized_mode,
        defer_ms=round((deferred_at - command_started) * 1000.0, 3),
    )
    try:
        shown_rows = _top_n(top_n)
        cfg = _resolve_market(market)
        if hasattr(cfg, "enabled") and not _market_enabled(cfg):
            raise BotUserError(f"`{cfg.market}` 已停用，不能再執行 /{command_name}。")
        status = await asyncio.to_thread(_ensure_signal_ready_cached, cfg)
        ready_checked_at = time.perf_counter()
        postclose_fast_source = (
            None if refresh_data else _postclose_fast_price_source(price_source)
        )
        postclose_fast_context = (
            _postclose_fast_signal_context(cfg, status)
            if postclose_fast_source is not None
            else None
        )
        if postclose_fast_context is not None:
            # The display-status cache can retain the 13:29 market_open bit for
            # a few seconds. Refresh once at this hard market deadline before
            # registering the official reconciliation job.
            status = await asyncio.to_thread(_ensure_signal_ready, cfg)
            postclose_fast_context = _postclose_fast_signal_context(cfg, status)
        completed_session = _completed_session_signal_path(cfg, status)
        completed_session_ready = bool(
            not completed_session or _completed_session_receipt_ready(status)
        )
        cached = None
        if (
            postclose_fast_context is None
            and not refresh_data
            and completed_session_ready
        ):
            cached = await asyncio.to_thread(
                _signal_now_cached_result,
                cfg,
                status,
                requested_price_source=price_source,
                top_n=shown_rows,
                require_unconstrained_raw_scores=include_raw_universe,
                debug=debug,
            )
        if cached is not None:
            summary_path, result, cache_reason = cached
            _record_audit_event(
                str(result.summary.get("signal_id")),
                "cached",
                interaction,
                market=str(result.summary.get("market") or market or _default_market()),
                output_dir=result.output_dir,
                market_open=bool(status.market_open),
                auto_refreshed=False,
                requested_price_source=price_source,
                resolved_price_source=str(result.summary.get("price_source") or "artifact"),
                cache=cache_reason,
                mode=normalized_mode,
                summary=str(summary_path),
                sanity=_signal_sanity_level(_signal_sanity_issues(cfg, result.summary)),
            )
            delivery = await _send_signal_response(
                interaction,
                result.message,
                str(result.summary.get("signal_id")),
                str(result.summary.get("market") or market or _default_market()),
            )
            _record_audit_event(
                str(result.summary.get("signal_id")),
                "delivered",
                interaction,
                market=str(result.summary.get("market") or market or _default_market()),
                command=f"/{command_name}",
                result="cached",
                delivery=delivery,
                command_total_ms=round((time.perf_counter() - command_started) * 1000.0, 3),
            )
            try:
                for pages in _signal_now_detail_page_groups(
                    cfg,
                    result,
                    mode=normalized_mode,
                    top_n=shown_rows,
                    debug=debug,
                ):
                    await _send_paginated_response(interaction, pages)
            except Exception as exc:
                _log_exception(f"{command_name}:{cfg.market}:detail_delivery", exc)
                _record_audit_event(
                    str(result.summary.get("signal_id")),
                    "detail_delivery_failed",
                    interaction,
                    market=cfg.market,
                    command=f"/{command_name}",
                    error_type=type(exc).__name__,
                )
            return
        postclose_cache_state: str | None = None
        official_job_key: str | None = None
        if postclose_fast_context is not None and postclose_fast_source is not None:
            user_id = int(getattr(interaction.user, "id", 0) or 0)
            official_status = status
            if bool(getattr(status, "market_open", False)):
                # ``market_is_open`` includes exactly 13:30:00. The
                # provisional deadline begins at that same instant, while its
                # reconciliation is semantically a completed-session job.
                try:
                    official_status = replace(
                        status,
                        market_open=False,
                        market_open_reason="cash close deadline reached",
                    )
                except TypeError:
                    official_status = copy.copy(status)
                    official_status.market_open = False
                    official_status.market_open_reason = (
                        "cash close deadline reached"
                    )
            official_job_key, _official_started = _enqueue_signal_now_background_refresh(
                user_id=user_id,
                cfg=cfg,
                runtime_status=official_status,
                # Reconciliation always uses the accepted official panel,
                # independent of the quote route selected for the fast view.
                requested_price_source="panel",
                top_n=shown_rows,
                min_abs_delta=min_abs_delta,
                debug=debug,
                force_refresh=False,
                mode=normalized_mode,
            )
            try:
                result, postclose_cache_state = await _postclose_fast_result(
                    cfg,
                    status,
                    postclose_fast_context,
                    price_source=postclose_fast_source,
                    top_n=shown_rows,
                    min_abs_delta=min_abs_delta,
                    include_unconstrained_raw_scores=include_raw_universe,
                    debug=debug,
                    official_job_key=official_job_key,
                )
            except asyncio.TimeoutError as exc:
                raise BotUserError(
                    f"`{cfg.market}` 13:30 快速快取未能在 "
                    f"{_postclose_fast_timeout_seconds():.0f} 秒內通過同日行情驗收；"
                    "系統拒絕用舊價湊訊號，快取仍在背景繼續，"
                    f"官方覆核 job=`{official_job_key}`。"
                ) from exc
            auto_refreshed = False
            resolved_price_source = postclose_fast_source
            should_refresh_data = False
        else:
            should_refresh_data = bool(
                _signal_now_should_refresh_data(status, refresh_data=refresh_data)
                or not completed_session_ready
            )
        if should_refresh_data:
            user_id = int(getattr(interaction.user, "id", 0) or 0)
            key, started = _enqueue_signal_now_background_refresh(
                user_id=user_id,
                cfg=cfg,
                runtime_status=status,
                requested_price_source=price_source,
                top_n=shown_rows,
                min_abs_delta=min_abs_delta,
                debug=debug,
                force_refresh=bool(refresh_data),
                mode=normalized_mode,
            )
            expected, actual = _signal_now_job_data_dates(status)
            if (
                not bool(getattr(status.data, "fresh", False))
                or (completed_session and not completed_session_ready)
            ):
                if completed_session:
                    verb = "已開始" if started else "已合併至既有"
                    status_message = (
                        f"`{cfg.market}` {verb}最新已完成交易日的官方收盤驗收、"
                        "衍生層原子重建與推論；不會要求下一交易日資格或 MIS 開盤行情。\n"
                        f"latest=`{actual or 'n/a'}` target_close=`{expected or 'n/a'}` "
                        "price_anchor=`official_close`；若官方 close receipt 尚未通過，"
                        "工作會保留為 `waiting_source`，通過後自動推論並 DM。\n"
                        f"command=`/{command_name}` job=`{key}`"
                    )
                else:
                    verb = "已登記" if started else "已合併至既有"
                    status_message = (
                        f"`{cfg.market}` 資料尚未通過 freshness gate，{verb}可恢復的來源等待工作；"
                        "不會重算舊資料，也不會把 activation 誤當下載。\n"
                        f"latest=`{actual or 'n/a'}` expected=`{expected or 'n/a'}` "
                        f"status=`waiting_source`；官方資料通過後會自動推論並 DM。\n"
                        f"command=`/{command_name}` job=`{key}`"
                    )
            else:
                verb = "已開始" if started else "已加入既有"
                status_message = (
                    f"`{cfg.market}` refresh_data=true，{verb}背景驗證與推論；完成後會 DM 結果。\n"
                    f"command=`/{command_name}` job=`{key}`"
                )
            delivery = await _deliver_deferred_response(
                interaction,
                status_message,
                context=f"{command_name}:{cfg.market}:queued",
            )
            _record_audit_event(
                key,
                "delivered",
                interaction,
                market=cfg.market,
                command=f"/{command_name}",
                result="queued",
                delivery=delivery,
            )
            return
        if postclose_fast_context is None:
            intraday = (
                bool(getattr(status, "market_open", False))
                and bool(getattr(cfg, "day_trade_simulation_enabled", False))
                and not completed_session
            )
            if intraday:
                # Freshness was already checked above. Day-trade accounts start
                # flat, so syncing yesterday's live weights cannot affect this
                # reference calculation and must not precede its quote request.
                resolved_price_source = _auto_signal_price_source(cfg, status, price_source)
                auto_refreshed = False
                result = await _intraday_signal_now_result(
                    cfg, status,
                    price_source=resolved_price_source,
                    top_n=shown_rows,
                    min_abs_delta=min_abs_delta,
                    include_unconstrained_raw_scores=include_raw_universe,
                    debug=debug,
                )
            else:
                resolved_price_source, status, auto_refreshed = await asyncio.to_thread(
                    _prepare_realtime_signal_sync,
                    cfg,
                    requested_price_source=price_source,
                    force_refresh=should_refresh_data,
                    completed_session=completed_session,
                )
                await asyncio.to_thread(_sync_latest_live_weights_to_market_artifact, cfg)
                result = await _run_market_signal(
                    market=market,
                    price_source=resolved_price_source,
                    top_n=shown_rows,
                    min_abs_delta=min_abs_delta,
                    progress_label=f"{command_name}:{cfg.market}",
                    include_unconstrained_raw_scores=include_raw_universe,
                    prepared_status=status,
                )
                result = await asyncio.to_thread(
                    _enrich_signal_performance_for_discord,
                    cfg, result, max_rows=0, debug=debug,
                )
    except Exception as exc:
        error_prefix = "raw score" if include_raw_universe else "live signal"
        await _send_command_error(interaction, error_prefix, exc)
        return
    sanity_issues = _signal_sanity_issues(cfg, result.summary)
    if sanity_issues:
        result.message = _prepend_sanity_notice(result.message, cfg, result.summary)
    _record_audit_event(
        str(result.summary.get("signal_id")),
        "generated",
        interaction,
        market=str(result.summary.get("market") or market or _default_market()),
        output_dir=result.output_dir,
        market_open=bool(status.market_open),
        auto_refreshed=bool(auto_refreshed),
        requested_price_source=price_source,
        resolved_price_source=resolved_price_source or "config",
        postclose_fast=bool(postclose_fast_context is not None),
        postclose_fast_cache=postclose_cache_state,
        official_reconciliation_job=official_job_key,
        mode=normalized_mode,
        sanity=_signal_sanity_level(sanity_issues),
        command_to_generated_ms=round((time.perf_counter() - command_started) * 1000.0, 3),
        readiness_ms=round((ready_checked_at - deferred_at) * 1000.0, 3),
        live_latency=result.summary.get("live_latency"),
        worker_timing=result.summary.get("signal_worker_timing"),
        singleflight_joined=result.summary.get("signal_now_singleflight_joined", False),
    )
    delivery_started = time.perf_counter()
    try:
        delivery = await _send_signal_response(
            interaction,
            result.message,
            str(result.summary.get("signal_id")),
            str(result.summary.get("market") or market or _default_market()),
        )
    except Exception as exc:
        await _send_command_error(interaction, f"{command_name} delivery", exc)
        return
    _record_audit_event(
        str(result.summary.get("signal_id")),
        "delivered",
        interaction,
        market=str(result.summary.get("market") or market or _default_market()),
        command=f"/{command_name}",
        result=(
            "postclose_fast_cached"
            if postclose_cache_state == "memory"
            else "postclose_fast_generated"
            if postclose_fast_context is not None
            else "generated"
        ),
        delivery=delivery,
        delivery_ms=round((time.perf_counter() - delivery_started) * 1000.0, 3),
        command_total_ms=round((time.perf_counter() - command_started) * 1000.0, 3),
    )
    try:
        for pages in _signal_now_detail_page_groups(
            cfg,
            result,
            mode=normalized_mode,
            top_n=shown_rows,
            debug=debug,
        ):
            await _send_paginated_response(interaction, pages)
    except Exception as exc:
        _log_exception(f"{command_name}:{cfg.market}:detail_delivery", exc)
        _record_audit_event(
            str(result.summary.get("signal_id")),
            "detail_delivery_failed",
            interaction,
            market=cfg.market,
            command=f"/{command_name}",
            error_type=type(exc).__name__,
        )


@bot.tree.command(name="signal_now", description="Run stockAgent live signal now.")
@app_commands.describe(
    market="Market id",
    price_source="auto/panel/csv/yahoo/tw/shioaji",
    top_n="Summary driver rows, minimum 10; day-trade positions show every active row with paging",
    min_abs_delta="Minimum absolute weight delta",
    refresh_data="Run the market pre-signal data updater before generating. Default false for fast query.",
    debug="Show signal ids, fingerprints, output folders, and artifact paths.",
)
@app_commands.autocomplete(market=signal_market_autocomplete)
async def signal_now(
    interaction: discord.Interaction,
    market: str = "",
    price_source: str = "auto",
    top_n: int = 20,
    min_abs_delta: float = 0.001,
    refresh_data: bool = False,
    debug: bool = False,
) -> None:
    await _handle_signal_now_command(
        interaction,
        market=market,
        mode="signal",
        price_source=price_source,
        top_n=top_n,
        min_abs_delta=min_abs_delta,
        refresh_data=refresh_data,
        debug=debug,
    )


@bot.tree.command(
    name="raw_score_now",
    description="Show unfiltered model raw scores for the complete checkpoint universe.",
)
@app_commands.describe(
    market="Market id",
    price_source="auto/panel/csv/yahoo/tw/shioaji",
    refresh_data="Run the market pre-signal data updater first. Default false for fast query.",
    debug="Show signal ids, fingerprints, output folders, and artifact paths.",
)
@app_commands.autocomplete(market=signal_market_autocomplete)
async def raw_score_now(
    interaction: discord.Interaction,
    market: str = "",
    price_source: str = "auto",
    refresh_data: bool = False,
    debug: bool = False,
) -> None:
    await _handle_signal_now_command(
        interaction,
        market=market,
        mode="raw_scores",
        price_source=price_source,
        top_n=20,
        min_abs_delta=0.001,
        refresh_data=refresh_data,
        debug=debug,
    )


@bot.tree.command(name="positions", description="Show target position weights.")
@app_commands.describe(
    market="Market id",
    limit="Max rows to show. 0 means all non-zero rows.",
    page_size="Rows per page, clamped to 10-40.",
    include_zero="Include zero-weight universe rows.",
    current_capital="Current account capital used to estimate position amounts.",
    debug="Show signal ids, display timezone, sort internals, and artifact paths.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def positions(
    interaction: discord.Interaction,
    market: str = "",
    limit: int = 0,
    page_size: int = 20,
    include_zero: bool = False,
    current_capital: float = 0.0,
    debug: bool = False,
) -> None:
    await interaction.response.defer(thinking=True)
    try:
        cfg = _resolve_market(market)
        summary_path, summary = _latest_signal_or_raise(cfg)
        rows = await asyncio.to_thread(
            _latest_artifact_rows,
            summary,
            summary_path,
            "weights_path",
            "top_positions",
        )
    except Exception as exc:
        await _send_command_error(interaction, "positions", exc)
        return
    rows = sorted(
        rows,
        key=lambda row: (_row_abs(row, "target_weight"), _row_abs(row, "delta_weight"), _row_abs(row, "score")),
        reverse=True,
    )
    if not include_zero:
        rows = [
            row
            for row in rows
            if is_display_position_row(row)
        ]
    rows = _limit_rows(rows, limit)
    capital = _resolve_current_capital(cfg, current_capital=current_capital)
    rows = _annotate_weight_rows_with_capital(rows, capital)
    header = [
        _kv_line(
            ("market", summary.get("market", cfg.market)),
            ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
            ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
            ("rows", len(rows)),
        ),
        f"capital: `{_capital_context_text(capital=capital)}`",
        "sort: absolute target weight, then delta and score",
    ]
    if debug:
        header.extend(
            [
                _kv_line(
                    ("signal", summary.get("signal_id", summary_path.parent.name)),
                    ("display_tz", summary.get("display_timezone_label") or _display_tz_text(cfg)),
                ),
                f"full: `{summary.get('positions_markdown_path', summary.get('weights_path', 'n/a'))}`",
            ]
        )
    await _send_paginated_response(
        interaction,
        _line_pages(
            title="target positions",
            rows=rows,
            formatter=_position_line,
            page_size=page_size,
            header_lines=header,
        ),
    )


@bot.tree.command(name="rebalance", description="Show rebalance deltas.")
@app_commands.describe(
    market="Market id",
    threshold="Minimum absolute weight delta",
    limit="Max rows to show. 0 means all rows above threshold.",
    page_size="Rows per page, clamped to 10-40.",
    current_capital="Current account capital used to estimate trade amounts.",
    debug="Show signal ids, display timezone, sort internals, and artifact paths.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def rebalance(
    interaction: discord.Interaction,
    market: str = "",
    threshold: float = 0.001,
    limit: int = 0,
    page_size: int = 20,
    current_capital: float = 0.0,
    debug: bool = False,
) -> None:
    await interaction.response.defer(thinking=True)
    try:
        cfg = _resolve_market(market)
        _require_trader_permission(interaction, cfg)
        summary_path, summary = _latest_signal_or_raise(cfg)
        rows = await asyncio.to_thread(
            _latest_artifact_rows,
            summary,
            summary_path,
            "rebalance_path",
            "rebalance",
        )
    except Exception as exc:
        await _send_command_error(interaction, "rebalance", exc)
        return
    rows = [row for row in rows if _row_abs(row, "delta_weight") >= max(0.0, float(threshold or 0.0))]
    rows = _sort_decision_rows(rows, "delta")
    rows = _limit_rows(rows, limit)
    capital = _resolve_current_capital(cfg, current_capital=current_capital)
    rows = _annotate_weight_rows_with_capital(rows, capital)
    header = [
        _kv_line(
            ("market", summary.get("market", cfg.market)),
            ("asof", _display_summary_time(summary, summary.get("asof_date", "n/a"))),
            ("panel", _display_summary_time(summary, summary.get("panel_date", "n/a"))),
            ("threshold", threshold),
            ("rows", len(rows)),
        ),
        f"capital: `{_capital_context_text(capital=capital)}`",
        "sort: absolute rebalance delta",
    ]
    if debug:
        header.extend(
            [
                _kv_line(
                    ("signal", summary.get("signal_id", summary_path.parent.name)),
                    ("display_tz", summary.get("display_timezone_label") or _display_tz_text(cfg)),
                ),
                f"full: `{summary.get('rebalance_markdown_path', summary.get('rebalance_path', 'n/a'))}`",
            ]
        )
    await _send_paginated_response(
        interaction,
        _line_pages(
            title="rebalance",
            rows=rows,
            formatter=_rebalance_line,
            page_size=page_size,
            header_lines=header,
        ),
    )


@bot.tree.command(name="health", description="Show bot configuration.")
@app_commands.describe(market="Market id")
@app_commands.autocomplete(market=market_autocomplete)
async def health(interaction: discord.Interaction, market: str = "") -> None:
    await interaction.response.defer(thinking=True)
    try:
        lines = await asyncio.to_thread(_health_lines, market)
    except Exception as exc:
        await _send_command_error(interaction, "health", exc)
        return
    await _send_long_response(interaction, "\n".join(lines))


@bot.tree.command(name="markets", description="List configured stockAgent markets.")
async def markets(interaction: discord.Interaction) -> None:
    await interaction.response.defer(thinking=True)
    try:
        lines = await asyncio.to_thread(_markets_lines)
    except Exception as exc:
        await _send_command_error(interaction, "markets", exc)
        return
    await _send_long_response(interaction, "\n".join(lines))


@bot.tree.command(name="signal", description="Show a saved live signal by signal_id.")
@app_commands.describe(
    signal_id="signal_id from /signal_now",
    debug="Show fingerprints and artifact paths.",
)
async def signal(interaction: discord.Interaction, signal_id: str, debug: bool = False) -> None:
    await interaction.response.defer(thinking=True)
    found = _find_signal_summary(signal_id)
    if found is None:
        await interaction.followup.send(f"找不到 signal_id=`{signal_id}`。")
        return
    path, summary = found
    risk = summary.get("target_risk", {}) if isinstance(summary.get("target_risk"), dict) else {}
    lines = [
        f"**signal** `{summary.get('signal_id', signal_id)}`",
        f"market=`{summary.get('market', 'n/a')}` "
        f"asof=`{_display_summary_time(summary, summary.get('asof_date', 'n/a'))}` "
        f"panel=`{_display_summary_time(summary, summary.get('panel_date', 'n/a'))}`",
        f"risk gross=`{_pct(risk.get('gross'))}` top=`{_pct(risk.get('top_abs_weight'))}` turnover=`{_pct(summary.get('turnover'))}`",
    ]
    if debug:
        lines.extend(
            [
                f"display_tz=`{summary.get('display_timezone_label') or display_timezone_label(summary.get('display_timezone'))}`",
                f"fold=`{summary.get('fold_id', 'n/a')}` checkpoint=`{summary.get('checkpoint_fingerprint', 'n/a')}` config=`{summary.get('config_fingerprint', 'n/a')}`",
                f"summary=`{path}`",
                f"weights=`{summary.get('weights_path', 'n/a')}`",
                f"rebalance=`{summary.get('rebalance_path', 'n/a')}`",
                f"explain=`{summary.get('decision_explanation_path', 'n/a')}`",
            ]
        )
    _append_investment_warning(lines)
    await _send_long_response(interaction, "\n".join(lines))


@bot.tree.command(name="explain_signal", description="Show paged daily decision explanations.")
@app_commands.describe(
    market="Market id. Used when signal_id is empty.",
    signal_id="Optional signal_id from /signal_now. Empty means latest market signal.",
    symbol="Optional symbol/code or name filter.",
    action="all/actionable/BUY/SELL/REDUCE/EXIT/HOLD.",
    sort_by="delta/score/target/return/rank.",
    detail="compact or full. full is easier to read.",
    limit="Max rows to show. 0 means all decision rows.",
    page_size="Rows per page, clamped to 10-40.",
    actionable_only="Hide HOLD rows.",
    attach_file="Upload the full markdown decision report.",
    debug="Show fold, source, display timezone, and artifact paths.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def explain_signal(
    interaction: discord.Interaction,
    market: str = "",
    signal_id: str = "",
    symbol: str = "",
    action: str = "actionable",
    sort_by: str = "delta",
    detail: str = "full",
    limit: int = 0,
    page_size: int = 10,
    actionable_only: bool = True,
    attach_file: bool = False,
    debug: bool = False,
) -> None:
    await interaction.response.defer(thinking=True)
    try:
        if str(signal_id or "").strip():
            found = _find_signal_summary(signal_id)
            if found is None:
                await interaction.followup.send(f"找不到 signal_id=`{signal_id}`。")
                return
            summary_path, summary = found
        else:
            cfg = _resolve_market(market)
            latest = _latest_market_signal(cfg)
            if latest is None:
                await interaction.followup.send(f"`{cfg.market}` 尚無 live signal，請先跑 `/signal_now market:{cfg.market}`。")
                return
            summary_path, summary = latest
        explain_path = _summary_artifact_path(summary, "decision_explanation_path", summary_path)
        if explain_path is None or not explain_path.exists():
            await interaction.followup.send(
                "這筆 signal 沒有逐檔決策解釋檔；請重新跑一次 `/signal_now` 產生新版 artifact。"
            )
            return
        rows = _read_parquet_rows(explain_path)
    except Exception as exc:
        await _send_command_error(interaction, "explain_signal", exc)
        return

    rows_all = _sort_decision_rows(rows, sort_by)
    rows_filtered = _filter_decision_rows(
        rows_all,
        symbol=symbol,
        action=action,
        actionable_only=actionable_only,
    )
    rows_filtered = _sort_decision_rows(rows_filtered, sort_by)
    rows_visible = _limit_rows(rows_filtered, limit)
    formatter = _decision_block if str(detail or "").strip().lower() not in {"compact", "line", "short"} else _decision_line
    overview = _decision_overview_page(
        summary=summary,
        summary_path=summary_path,
        explain_path=explain_path,
        rows_all=rows_all,
        rows_filtered=rows_filtered,
        symbol=symbol,
        action=action,
        sort_by=sort_by,
        debug=debug,
    )
    pages = [overview]
    pages.extend(
        _line_pages(
            title="decision rows",
            rows=rows_visible,
            formatter=formatter,
            page_size=page_size,
        )
    )
    await _send_paginated_response(
        interaction,
        pages,
    )
    if attach_file:
        report_path = _summary_artifact_path(summary, "decision_report_path", summary_path)
        if report_path is None or not report_path.exists():
            report_path = _summary_artifact_path(summary, "decision_explanation_markdown_path", summary_path)
        if report_path is not None and report_path.exists():
            await interaction.followup.send(file=discord.File(str(report_path), filename=report_path.name))


@bot.tree.command(name="stock_history", description="Show recent per-symbol trades and adjustments.")
@app_commands.describe(
    market="Market id.",
    symbol="Stock code/ticker, e.g. 2330 or 2330.TW.",
    limit="Max periods/bars to show. Default 32. 0 means all rows.",
    page_size="Rows per page, clamped to 10-40.",
    changes_only="Only show trade/adjustment rows. If false, show recent state rows.",
    initial_capital="Scale fold values from the first fold NAV.",
    current_capital="Scale fold values from the latest fold NAV. Overrides initial_capital.",
    debug="Show fold paths, source files, timezone, and capital-basis internals.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def stock_history_command(
    interaction: discord.Interaction,
    symbol: str,
    market: str = "",
    limit: int = 32,
    page_size: int = 10,
    changes_only: bool = True,
    initial_capital: float = 0.0,
    current_capital: float = 0.0,
    debug: bool = False,
) -> None:
    await interaction.response.defer(thinking=True)
    try:
        cfg = _resolve_market(market)
        result = await asyncio.to_thread(
            _load_stock_history_for_market,
            cfg,
            symbol,
            limit,
            changes_only,
            initial_capital,
            current_capital,
        )
    except Exception as exc:
        await _send_command_error(interaction, "stock_history", exc)
        return

    label = result.symbol + (f" {result.name}" if result.name else "")
    pages = _line_pages(
        title=f"stock history {label}",
        rows=result.rows,
        formatter=_stock_history_block,
        page_size=page_size,
        header_lines=_stock_history_header_lines(cfg, result, debug=debug),
    )
    await _send_paginated_response(interaction, pages)


@bot.tree.command(name="portfolio_history", description="Show recent PnL and holding changes.")
@app_commands.describe(
    market="Market id.",
    days="Periods to show. Daily markets use days; crypto uses 1m bars. Default 32. 0 means all.",
    top_changes="Top holding changes per period (0-20; all requested rows are shown).",
    min_abs_change="Hide weight-only changes below this absolute ratio.",
    initial_capital="Scale fold values from the first fold NAV.",
    current_capital="Scale fold values from the latest fold NAV. Overrides initial_capital.",
    debug="Show fold paths, source files, timezone, and capital-basis internals.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def portfolio_history_command(
    interaction: discord.Interaction,
    market: str = "",
    days: int = 32,
    top_changes: app_commands.Range[int, 0, 20] = 5,
    min_abs_change: float = MIN_DISPLAY_ABS_WEIGHT,
    initial_capital: float = 0.0,
    current_capital: float = 0.0,
    debug: bool = False,
) -> None:
    await interaction.response.defer(thinking=True)
    try:
        cfg = _resolve_market(market)
        result = await asyncio.to_thread(
            _load_portfolio_history_for_market,
            cfg,
            days,
            top_changes,
            min_abs_change,
            initial_capital,
            current_capital,
        )
    except Exception as exc:
        await _send_command_error(interaction, "portfolio_history", exc)
        return

    try:
        pages = _portfolio_history_pages(cfg, result, debug=debug)
        await _send_paginated_response(interaction, pages)
    except Exception as exc:
        await _send_command_error(interaction, "portfolio_history", exc)


@bot.tree.command(name="set_market_enabled", description="Enable or disable a market in the Discord bot.")
@app_commands.allowed_installs(guilds=True, users=False)
@app_commands.allowed_contexts(guilds=True, dms=False, private_channels=False)
@app_commands.describe(market="Market id", enabled="true/false")
@app_commands.autocomplete(market=market_autocomplete)
async def set_market_enabled(interaction: discord.Interaction, market: str, enabled: bool) -> None:
    cfg = _resolve_market(market)
    try:
        _require_trader_permission(interaction, cfg)
    except Exception as exc:
        await interaction.response.send_message(str(exc), ephemeral=True)
        return
    _set_market_state(cfg.market, enabled=bool(enabled))
    _record_audit_event(f"market:{cfg.market}", "set_market_enabled", interaction, market=cfg.market, enabled=bool(enabled))
    await interaction.response.send_message(f"`{cfg.market}` enabled=`{bool(enabled)}`")


@bot.tree.command(name="set_schedule", description="Set a market scheduled signal time.")
@app_commands.allowed_installs(guilds=True, users=False)
@app_commands.allowed_contexts(guilds=True, dms=False, private_channels=False)
@app_commands.describe(market="Market id", schedule_time="HH:MM in the market timezone")
@app_commands.autocomplete(market=market_autocomplete)
async def set_schedule(interaction: discord.Interaction, market: str, schedule_time: str) -> None:
    cfg = _resolve_market(market)
    try:
        _require_trader_permission(interaction, cfg)
        normalized = _validate_hhmm(schedule_time)
    except Exception as exc:
        await interaction.response.send_message(str(exc), ephemeral=True)
        return
    _set_market_state(cfg.market, schedule_time=normalized)
    _record_audit_event(f"market:{cfg.market}", "set_schedule", interaction, market=cfg.market, schedule_time=normalized)
    await interaction.response.send_message(f"`{cfg.market}` schedule_time=`{normalized}` tz=`{cfg.timezone}`")


@bot.tree.command(name="set_capital", description="Set default capital for market amount estimates.")
@app_commands.allowed_installs(guilds=True, users=False)
@app_commands.allowed_contexts(guilds=True, dms=False, private_channels=False)
@app_commands.describe(
    market="Market id",
    initial_capital="Fold initial capital. Use 0 to clear.",
    current_capital="Current account capital. Use 0 to clear. Overrides initial_capital.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def set_capital(
    interaction: discord.Interaction,
    market: str,
    initial_capital: float = 0.0,
    current_capital: float = 0.0,
) -> None:
    cfg = _resolve_market(market)
    try:
        _require_trader_permission(interaction, cfg)
    except Exception as exc:
        await interaction.response.send_message(str(exc), ephemeral=True)
        return
    initial = positive_float_or_none(initial_capital)
    current = positive_float_or_none(current_capital)
    _set_market_state(cfg.market, initial_capital=initial, current_capital=current)
    _record_audit_event(
        f"market:{cfg.market}",
        "set_capital",
        interaction,
        market=cfg.market,
        initial_capital=initial,
        current_capital=current,
    )
    await interaction.response.send_message(
        f"`{cfg.market}` capital initial=`{_money(initial)}` current=`{_money(current)}` "
        "current 會優先用於金額估算。"
    )


def _postclose_fast_clock_key(
    cfg: LiveMarketConfig,
    now: datetime,
    *,
    phase: str,
) -> str | None:
    if not bool(getattr(cfg, "day_trade_simulation_enabled", False)):
        return None
    close_minutes = _hhmm_minutes(getattr(cfg, "close_time", None))
    if close_minutes is None:
        return None
    close_at = now.replace(
        hour=close_minutes // 60,
        minute=close_minutes % 60,
        second=0,
        microsecond=0,
    )
    elapsed = (now - close_at).total_seconds()
    if phase == "arm":
        if not (-_postclose_fast_arm_minutes() * 60.0 <= elapsed < 0.0):
            return None
    elif phase == "cache":
        if not (0.0 <= elapsed <= _postclose_fast_window_minutes() * 60.0):
            return None
    else:
        raise ValueError(f"unknown postclose fast phase: {phase}")
    # A wall-clock close on a Sunday (or a suspended trading date) is not a
    # closed session. Do the calendar read only inside the short clock window;
    # keep Friday's receipt rather than replacing it with eight Sunday no-ops.
    session_open, _ = _scheduled_market_session_day(cfg, now)
    if not session_open:
        return None
    return f"{now.date().isoformat()}:{cfg.market}:postclose-fast-{phase}"


def _prune_postclose_fast_state(session_date: str) -> None:
    """Keep one session of large result rows in a long-lived bot process."""

    target = str(session_date)
    if bot._postclose_fast_state_date == target:
        return
    prefix = f"{target}:"
    bot._postclose_fast_cache = {
        key: value
        for key, value in bot._postclose_fast_cache.items()
        if key.startswith(prefix)
    }
    bot._postclose_fast_cache_inflight = {
        key: task
        for key, task in bot._postclose_fast_cache_inflight.items()
        if key.startswith(prefix) or not task.done()
    }
    bot._postclose_fast_arm_keys = {
        key for key in bot._postclose_fast_arm_keys if key.startswith(prefix)
    }
    bot._postclose_fast_completed_keys = {
        key for key in bot._postclose_fast_completed_keys if key.startswith(prefix)
    }
    bot._postclose_fast_quote_refresh_keys = {
        key
        for key in bot._postclose_fast_quote_refresh_keys
        if key.startswith(prefix)
    }
    bot._postclose_fast_retry_after = {
        key: value
        for key, value in bot._postclose_fast_retry_after.items()
        if key.startswith(prefix)
    }
    bot._postclose_fast_state_date = target


def _postclose_fast_markets() -> list[str]:
    markets = [
        market
        for market in _scheduled_markets()
        if bool(
            getattr(
                _resolve_market(market),
                "day_trade_simulation_enabled",
                False,
            )
        )
    ]
    signature = tuple(sorted(markets))
    if bot._postclose_fast_market_signature != signature:
        markets.sort(
            key=lambda market: (
                -_preopen_market_symbol_count(_resolve_market(market)),
                market,
            )
        )
        bot._postclose_fast_market_signature = signature
        bot._postclose_fast_market_order = tuple(markets)
    return list(bot._postclose_fast_market_order)


def _postclose_fast_priority_window_active() -> bool:
    for market in _postclose_fast_markets():
        cfg = _resolve_market(market)
        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        arm_key = _postclose_fast_clock_key(cfg, now, phase="arm")
        if arm_key is not None and arm_key not in bot._postclose_fast_arm_keys:
            return True
        cache_key = _postclose_fast_clock_key(cfg, now, phase="cache")
        if (
            cache_key is not None
            and cache_key not in bot._postclose_fast_completed_keys
        ):
            return True
    return False


def _postclose_fast_arm_market_sync(
    cfg: LiveMarketConfig,
    status: MarketRuntimeStatus,
) -> Any:
    """Materialize panel/checkpoint/model caches without network or writes."""

    return _run_market_signal_sync(
        market=cfg.market,
        price_source="panel",
        top_n=MIN_DISCORD_ROWS,
        min_abs_delta=float(cfg.min_abs_delta),
        progress_label=f"postclose-arm:{cfg.market}",
        prepared_status=status,
        write=False,
    )


@tasks.loop(seconds=1)
async def postclose_fast_arm() -> None:
    """Warm every cash-day-trade model ten minutes before the 13:30 deadline."""

    for market in _postclose_fast_markets():
        cfg = _resolve_market(market)
        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        key = _postclose_fast_clock_key(cfg, now, phase="arm")
        if key is None or key in bot._postclose_fast_arm_keys:
            continue
        if not _scheduled_retry_allowed(bot._postclose_fast_retry_after, key):
            continue
        session_open, _reason = await asyncio.to_thread(
            _scheduled_market_session_day,
            cfg,
            now,
        )
        if not session_open:
            bot._postclose_fast_arm_keys.add(key)
            continue
        try:
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=now.date().isoformat(),
                phase="arm",
                status="running",
            )
            status = await asyncio.to_thread(_ensure_signal_ready, cfg)
            result = await asyncio.to_thread(
                _postclose_fast_arm_market_sync,
                cfg,
                status,
            )
            bot._postclose_fast_arm_keys.add(key)
            bot._postclose_fast_retry_after.pop(key, None)
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=now.date().isoformat(),
                phase="arm",
                status="ready",
                details={
                    "panel_date": result.summary.get("panel_date"),
                    "live_latency": result.summary.get("live_latency"),
                },
            )
            print(
                f"[postclose-fast-arm] market={market} status=ready "
                f"panel={result.summary.get('panel_date')} "
                f"latency={result.summary.get('live_latency')}",
                flush=True,
            )
        except TWPublicSourceUpdatePending as exc:
            bot._postclose_fast_retry_after[key] = time.monotonic() + 5.0
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=now.date().isoformat(),
                phase="arm",
                status="waiting_source",
                details=exc.details,
            )
        except Exception as exc:
            _log_exception(f"postclose_fast_arm:{market}", exc)
            bot._postclose_fast_retry_after[key] = time.monotonic() + 2.0
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=now.date().isoformat(),
                phase="arm",
                status="failed",
                error=exc,
            )
            print(
                f"[postclose-fast-arm] market={market} status=failed "
                f"retry_seconds=2 error={type(exc).__name__}: {exc}",
                flush=True,
            )


def _set_scheduler_poll_seconds(loop: Any, seconds: float) -> None:
    """Change only the existing task's wake cadence, not its eligibility gates."""

    if loop.seconds != seconds:
        loop.change_interval(seconds=seconds)


def _postclose_scheduler_poll_seconds(markets: list[str]) -> float:
    for market in markets:
        cfg = _resolve_market(market)
        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        key = _postclose_fast_clock_key(cfg, now, phase="cache")
        if key is not None and key not in bot._postclose_fast_completed_keys:
            return 0.1
        close_minutes = _hhmm_minutes(cfg.close_time)
        if close_minutes is not None and 0 <= close_minutes < 1440:
            seconds_until_close = (
                close_minutes * 60 - now.hour * 3600 - now.minute * 60
                - now.second - now.microsecond / 1_000_000
            )
            if 0 <= seconds_until_close <= 30:
                return 0.1
    return 5.0


def _scheduler_poll_seconds(
    configs: list[LiveMarketConfig], *, pending: bool = False,
) -> float:
    """Idle polls are bounded to 5 s; enter 10 Hz before every known deadline.

    A 30 s guard is longer than the idle period. Unfinished keys/input jobs
    retain the original cadence, including broker-confirmation and retry waits.
    Calendar/price/source gates remain in the callback, not in this planner.
    """

    if pending:
        return 0.1
    for cfg in configs:
        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        interval = _market_schedule_interval_minutes(cfg)
        if interval is not None:
            ready = now - timedelta(seconds=_market_schedule_delay_seconds(cfg))
            seconds = ready.hour * 3600 + ready.minute * 60 + ready.second + ready.microsecond / 1_000_000
            # The canonical interval key contains the ready-date. Its midnight
            # rollover is a deadline even if the interval does not divide a day.
            remaining = min(interval * 60 - (seconds % (interval * 60)), 86400 - seconds)
        else:
            minutes = _hhmm_minutes(_market_schedule_time(cfg))
            if minutes is None or not 0 <= minutes < 1440:
                continue
            seconds = now.hour * 3600 + now.minute * 60 + now.second + now.microsecond / 1_000_000
            remaining = (minutes * 60 - seconds) % 86400
        if remaining <= 30:
            return 0.1
    return 5.0


@tasks.loop(seconds=0.1)
async def postclose_fast_cache() -> None:
    """At 13:30, build memory-only provisional caches ahead of Discord demand."""

    markets = _postclose_fast_markets()
    _set_scheduler_poll_seconds(postclose_fast_cache, _postclose_scheduler_poll_seconds(markets))
    bot._postclose_fast_cache_batches += 1
    try:
        await _populate_postclose_fast_caches(markets)
    finally:
        bot._postclose_fast_cache_batches -= 1


async def _populate_postclose_fast_caches(markets: list[str]) -> None:
    """One serial batch shares prearmed models; idle/retry gaps retain no lease."""
    for market in markets:
        cfg = _resolve_market(market)
        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        schedule_key = _postclose_fast_clock_key(cfg, now, phase="cache")
        if (
            schedule_key is None
            or schedule_key in bot._postclose_fast_completed_keys
            or not _scheduled_retry_allowed(
                bot._postclose_fast_retry_after,
                schedule_key,
            )
        ):
            continue
        # Match the slash-command default. Full day-trade position paging uses
        # ``weights_rows`` and therefore remains complete even though the
        # compact summary cache keeps only 20 driver rows.
        top_n = 20
        try:
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=now.date().isoformat(),
                phase="cache",
                status="running",
            )
            # Bypass the display TTL exactly at 13:30 so the deadline cannot
            # inherit a pre-close status snapshot.
            status = await asyncio.to_thread(_ensure_signal_ready, cfg)
            context = await asyncio.to_thread(
                _postclose_fast_signal_context,
                cfg,
                status,
                now=now,
            )
            if context is None:
                bot._postclose_fast_completed_keys.add(schedule_key)
                await asyncio.to_thread(
                    _write_postclose_fast_cache_status_best_effort,
                    cfg,
                    session_date=now.date().isoformat(),
                    phase="cache",
                    status="ready",
                    details={
                        "provisional_needed": False,
                        "reason": "official_close_ready_or_gate_not_applicable",
                    },
                )
                continue
            result, cache_state = await _postclose_fast_result(
                cfg,
                status,
                context,
                price_source="tw",
                top_n=top_n,
                min_abs_delta=float(cfg.min_abs_delta),
                include_unconstrained_raw_scores=False,
                debug=False,
            )
            bot._postclose_fast_completed_keys.add(schedule_key)
            bot._postclose_fast_retry_after.pop(schedule_key, None)
            marker = result.summary.get("postclose_fast_preview") or {}
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=now.date().isoformat(),
                phase="cache",
                status="ready",
                details={
                    "signal_id": result.summary.get("signal_id"),
                    "price_source": result.summary.get("price_source"),
                    "price_timestamp": result.summary.get("price_timestamp"),
                    "feature_cutoff_date": result.summary.get(
                        "feature_cutoff_date"
                    ),
                    "quote_coverage": marker.get("quote_coverage"),
                    "quote_received_at": marker.get("quote_received_at"),
                    "minimum_quote_coverage": marker.get(
                        "minimum_quote_coverage"
                    ),
                    "cash_close_to_cache_ms": marker.get(
                        "cash_close_to_cache_ms"
                    ),
                    "live_latency": result.summary.get("live_latency"),
                    "formal_history_eligible": False,
                    "official_reconciliation": "pending",
                },
            )
            print(
                f"[postclose-fast-cache] market={market} status=ready "
                f"cache={cache_state} signal={result.summary.get('signal_id')} "
                f"coverage={marker.get('quote_coverage')} "
                f"close_to_cache_ms={marker.get('cash_close_to_cache_ms')}",
                flush=True,
            )
        except TWPublicSourceUpdatePending as exc:
            # Do not rebuild four panels and generate four tracebacks each
            # second while one canonical source owner is still publishing.
            bot._postclose_fast_retry_after[schedule_key] = time.monotonic() + 5.0
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=now.date().isoformat(),
                phase="cache",
                status="waiting_source",
                details=exc.details,
            )
        except Exception as exc:
            _log_exception(f"postclose_fast_cache:{market}", exc)
            bot._postclose_fast_retry_after[schedule_key] = time.monotonic() + 1.0
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=now.date().isoformat(),
                phase="cache",
                status="failed",
                error=exc,
            )
            print(
                f"[postclose-fast-cache] market={market} status=failed "
                f"retry_seconds=1 error={type(exc).__name__}: {exc}",
                flush=True,
            )


@bot.tree.command(name="daily_summary", description="Show today's market summary.")
@app_commands.describe(
    market="Market id",
    debug="Show display timezone, signal id, fold, and artifact path.",
)
@app_commands.autocomplete(market=market_autocomplete)
async def daily_summary_command(interaction: discord.Interaction, market: str = "", debug: bool = False) -> None:
    await interaction.response.defer(thinking=True)
    try:
        cfg = _resolve_market(market)
        message = await asyncio.to_thread(_daily_summary_message, cfg, debug=debug)
    except Exception as exc:
        await _send_command_error(interaction, "daily_summary", exc)
        return
    await _send_long_response(interaction, message)


def _auto_deploy_smoke_test(
    cfg: LiveMarketConfig,
    deployment: ModelDeployment,
) -> dict[str, Any]:
    candidate_cfg = replace(
        cfg,
        config_path=deployment.config_path,
        output_dir=deployment.output_dir,
        fold_id=deployment.fold_id,
        checkpoint_path=deployment.checkpoint_path,
        weights_path=deployment.weights_path,
    )
    with _MODEL_INFERENCE_LOCK.claim(owner="model-fit:" + cfg.market, priority=3):
        result = generate_live_signal(
            **candidate_cfg.signal_kwargs(
                write=False,
                ensure_previous_signal=False,
                top_n=max(MIN_DISCORD_ROWS, min(int(candidate_cfg.top_n), 20)),
                progress_callback=_ConsoleProgress(prefix=f"model-fit:{cfg.market}"),
                progress_label=f"model-fit:{cfg.market}",
            )
        )
    if int(result.summary.get("fold_id", -1)) != deployment.fold_id:
        raise RuntimeError("smoke signal resolved a different fold")
    if Path(str(result.summary.get("checkpoint_path"))).resolve() != Path(
        deployment.checkpoint_path
    ).resolve():
        raise RuntimeError("smoke signal resolved a different checkpoint")
    return result.summary


def _run_model_auto_deploy_sync(cfg: LiveMarketConfig) -> tuple[str, ModelDeployment | None]:
    if not cfg.model_deployment_manifest:
        raise ValueError(f"{cfg.market} model auto-deploy requires model_deployment_manifest")
    return attempt_model_deployment(
        market=cfg.market,
        candidate_roots=cfg.model_candidate_output_dirs,
        candidate_configs=cfg.model_candidate_config_paths,
        manifest_path=cfg.model_deployment_manifest,
        root=ROOT,
        smoke_test=lambda deployment: _auto_deploy_smoke_test(cfg, deployment),
    )


@tasks.loop(seconds=10)
async def model_auto_deployment() -> None:
    if _postclose_fast_priority_window_active():
        return
    now = time.monotonic()
    for cfg in _market_configs().values():
        if not cfg.model_auto_deploy or not _market_enabled(cfg):
            continue
        interval = max(10, int(cfg.model_auto_deploy_interval_seconds))
        last_check = bot._model_deployment_last_check.get(cfg.market, 0.0)
        if now - last_check < interval:
            continue
        bot._model_deployment_last_check[cfg.market] = now
        try:
            status, deployment = await asyncio.to_thread(_run_model_auto_deploy_sync, cfg)
            if status == "promoted" and deployment is not None:
                _clear_runtime_status_cache()
                print(
                    f"[model-deploy] market={cfg.market} status=promoted "
                    f"root={deployment.output_dir} fold={deployment.fold_id} "
                    f"checkpoint={deployment.checkpoint_path}",
                    flush=True,
                )
            elif status not in {"already_active", "known_failed"}:
                print(f"[model-deploy] market={cfg.market} status={status}", flush=True)
        except Exception as exc:
            _log_exception(f"model_auto_deploy:{cfg.market}", exc)
            print(
                f"[model-deploy] market={cfg.market} status=failed "
                f"error={type(exc).__name__}: {exc}",
                flush=True,
            )


@tasks.loop(seconds=2)
async def signal_now_job_resumer() -> None:
    if _postclose_fast_priority_window_active():
        return
    await _resume_signal_now_jobs_once()


@tasks.loop(seconds=15)
async def startup_inference_warmup() -> None:
    """Retry background warmup until all active paper modes are process-hot."""

    if _postclose_fast_priority_window_active() or _interactive_signal_work_pending():
        return
    if (
        bot._startup_inference_warmup_complete
        or bot._startup_inference_warmup_terminal
        or time.monotonic() < bot._startup_inference_warmup_retry_after
    ):
        return
    if _startup_inference_warmup_must_defer():
        return
    try:
        receipt = await asyncio.to_thread(_warm_startup_inference_sync)
    except Exception as exc:
        _log_exception("startup_inference_warmup", exc)
        bot._startup_inference_warmup_failure_count += 1
        delay = _startup_warmup_retry_delay_seconds(
            bot._startup_inference_warmup_failure_count
        )
        bot._startup_inference_warmup_retry_after = time.monotonic() + delay
        return
    if receipt.get("status") == "ready":
        bot._startup_inference_warmup_complete = True
        bot._startup_inference_warmup_failure_count = 0
        bot._startup_inference_warmup_retry_after = 0.0
        print(
            "[startup-warm] status=ready "
            f"markets={receipt.get('ready_count')}/{receipt.get('market_count')} "
            f"elapsed={receipt.get('elapsed_seconds')}s",
            flush=True,
        )
    else:
        failures = [
            row
            for row in receipt.get("markets", [])
            if isinstance(row, dict) and row.get("status") == "failed"
        ]
        waiting_device = [r for r in receipt.get("markets", []) if isinstance(r, dict) and r.get("status") == "waiting_device"]
        if failures and not waiting_device and not any(bool(row.get("retryable")) for row in failures):
            bot._startup_inference_warmup_terminal = True
            print(
                "[startup-warm] status=degraded terminal=true "
                f"markets={receipt.get('ready_count')}/{receipt.get('market_count')}",
                flush=True,
            )
        else:
            bot._startup_inference_warmup_failure_count += 1
            delay = _startup_warmup_receipt_retry_delay_seconds(
                receipt, bot._startup_inference_warmup_failure_count
            )
            if waiting_device:
                delay = min(delay, max(float(r.get("retry_in_seconds") or 1.) for r in waiting_device))
            bot._startup_inference_warmup_retry_after = time.monotonic() + delay
            print(
                "[startup-warm] status=degraded "
                f"retrying_in={delay:.0f}s "
                f"markets={receipt.get('ready_count')}/{receipt.get('market_count')}",
                flush=True,
            )


@tasks.loop(seconds=30)
async def offhours_gpu_cache_release() -> None:
    """Return model VRAM to the shared Windows GPU when markets are closed."""

    try:
        released = await asyncio.to_thread(_release_offhours_gpu_cache_sync)
    except Exception as exc:
        _log_exception("offhours_gpu_cache_release", exc)
        return
    if released:
        print("[gpu-cache] offhours inference models released", flush=True)


@tasks.loop(seconds=1)
async def service_heartbeat() -> None:
    """Keep a compact, source-backed Discord/engine synchronization receipt."""

    observed = time.monotonic()
    bot._service_heartbeat_timing = _observe_service_heartbeat(
        bot._service_heartbeat_last_started, observed)
    bot._service_heartbeat_last_started = observed
    notify_systemd("WATCHDOG=1")
    attempt_started = bot._opening_attempt_started_monotonic
    input_stage = _oldest_opening_input_stage(now_monotonic=time.monotonic()) if attempt_started is None else None
    if input_stage is not None:
        attempt_started = input_stage["started_monotonic"]
    if attempt_started is not None:
        now_monotonic = time.monotonic()
        elapsed = max(0.0, now_monotonic - attempt_started)
        last_progress = (input_stage.get("last_progress_monotonic", attempt_started) if input_stage else
                         bot._opening_attempt_last_progress_monotonic or attempt_started)
        idle_elapsed = max(0.0, now_monotonic - last_progress)
        timeout_seconds = _opening_attempt_timeout_seconds(
            hot=input_stage["hot"] if input_stage else bot._opening_attempt_hot,
        )
        source_operation = (
            _opening_source_operation(now_monotonic, input_stage=input_stage)
            if idle_elapsed > timeout_seconds else None
        )
        if source_operation is not None:
            operation_id = source_operation["operation_id"]
            prior_operation_id = (input_stage.get("source_operation_id") if input_stage
                                  else bot._opening_attempt_source_operation_id)
            source_market = input_stage["market"] if input_stage else bot._opening_attempt_market
            if prior_operation_id != operation_id:
                if input_stage:
                    input_stage["source_operation_id"] = operation_id
                else:
                    bot._opening_attempt_source_operation_id = operation_id
                print(
                    f"[scheduled-watchdog] market={source_market} "
                    f"idle={idle_elapsed:.3f}s action=wait_bounded_source "
                    f"kind={source_operation['kind']} pid={source_operation['pid']} "
                    f"operation_id={operation_id} "
                    f"remaining={source_operation['remaining_seconds']:.3f}s "
                    "source_ready=false",
                    flush=True,
                )
            notify_systemd(
                f"STATUS=Opening source preparation still waiting "
                f"({source_market}, {source_operation['kind']}, "
                f"{source_operation['remaining_seconds']:.1f}s remaining); not source-ready"
            )
        elif idle_elapsed > timeout_seconds:
            market = input_stage["market"] if input_stage else bot._opening_attempt_market or "unknown"
            progress = (input_stage.get("last_progress", "parallel_readonly_inputs") if input_stage
                        else bot._opening_attempt_progress_message or "none")
            print(
                f"[scheduled-watchdog] market={market} elapsed={elapsed:.3f}s "
                f"idle={idle_elapsed:.3f}s last_progress={progress!r} "
                f"timeout={timeout_seconds:.3f}s action=exit_for_systemd_restart",
                flush=True,
            )
            notify_systemd(
                f"STATUS=Opening attempt stalled for {idle_elapsed:.1f}s "
                f"({market}, {progress}); restarting"
            )
            os._exit(70)
    try:
        payload = await asyncio.to_thread(_write_discord_service_status)
    except Exception as exc:
        _log_exception("service_heartbeat", exc)
        return
    if attempt_started is None:
        interactive = payload.get("interactive_signal_jobs") or {}
        maintenance = payload.get("background_maintenance") or {}
        notify_systemd(
            "STATUS=Discord Gateway "
            f"{payload.get('core_health', 'unknown')}; "
            f"interactive={interactive.get('status', 'unknown')}; "
            f"maintenance={maintenance.get('status', 'unknown')}; "
            f"engine_revision={payload.get('engine_state_revision', 0)}"
        )


def _run_background_preopen_sync(cfg: LiveMarketConfig, final_arm: bool) -> LiveSignalResult:
    previous = getattr(_PREOPEN_BACKGROUND_CONTEXT, "active", False)
    _PREOPEN_BACKGROUND_CONTEXT.active = True
    try:
        return (_final_arm_market_signal_sync if final_arm else _prewarm_market_signal_sync)(cfg)
    finally:
        _PREOPEN_BACKGROUND_CONTEXT.active = previous


async def _run_preopen_prepare_job(cfg: LiveMarketConfig, key: str) -> None:
    """Complete one mode independently without weakening its existing gates."""
    market = str(cfg.market)
    final_arm = key.endswith(":preopen-final-arm")
    owner = asyncio.current_task()
    # A task can be cancelled before its coroutine ever starts, in which case
    # the finally block below cannot run. The scheduler's done callback uses
    # this flag to distinguish that case from a detached live thread.
    if owner is not None:
        setattr(owner, "_stockagent_preopen_worker_started", True)
    worker = asyncio.create_task(asyncio.to_thread(_run_background_preopen_sync, cfg, final_arm))
    detached = False
    try:
        # Cancelling the async caller cannot cancel a running native/thread
        # worker. Keep its admission slot until that worker actually finishes.
        result = await asyncio.shield(worker)
        bot._last_preopen_prepare_keys.add(key)
        _clear_signal_retry(
            bot._preopen_retry_after, bot._preopen_failure_counts, key,
        )
        print(
            f"[preopen] market={market} "
            f"phase={'final_arm' if final_arm else 'prepare'} status=ready "
            f"panel={result.summary.get('panel_date')} "
            f"latency={result.summary.get('live_latency')}",
            flush=True,
        )
    except asyncio.CancelledError:
        detached = True

        def release_after_worker(done: asyncio.Task) -> None:
            try:
                done.result()
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                _log_exception(f"preopen_prepare:{market}:detached", exc)
            finally:
                if bot._preopen_prepare_jobs.get(market) is owner:
                    bot._preopen_prepare_jobs.pop(market, None)

        worker.add_done_callback(release_after_worker)
        raise
    except _PreopenBackgroundOpeningPriority:
        print(f"[preopen] market={market} status=deferred reason=scheduled_opening_priority", flush=True)
    except Exception as exc:
        _log_exception(f"preopen_prepare:{market}", exc)
        retry_delay = _mark_signal_retry(
            bot._preopen_retry_after,
            bot._preopen_failure_counts,
            key,
            day_trade=bool(
                getattr(cfg, "day_trade_simulation_enabled", False)
                or getattr(cfg, "overnight_simulation_enabled", False)
            ),
        )
        print(
            f"[preopen] market={market} status=failed "
            f"retry_seconds={retry_delay:.3f} "
            f"error={type(exc).__name__}: {exc}",
            flush=True,
        )
    finally:
        if not detached and bot._preopen_prepare_jobs.get(market) is owner:
            bot._preopen_prepare_jobs.pop(market, None)


@tasks.loop(seconds=1)
async def preopen_prepare() -> None:
    for market in _scheduled_markets():
        cfg = _resolve_market(market)
        # Check before re-reading per-market readiness/ledger state. A key can
        # change while its underlying non-cancellable worker is still active.
        if str(cfg.market) in bot._preopen_prepare_jobs:
            continue
        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        key = _preopen_prepare_key(cfg, now)
        if key is None or key in bot._last_preopen_prepare_keys:
            continue
        if _preopen_background_yields_to_open(cfg, now):
            continue
        if not _scheduled_retry_allowed(bot._preopen_retry_after, key):
            continue
        market_key = str(cfg.market)
        job = asyncio.create_task(
            _run_preopen_prepare_job(cfg, key),
            name=f"preopen:{cfg.market}",
        )
        bot._preopen_prepare_jobs[market_key] = job

        def release_unstarted(done: asyncio.Task, *, market: str = market_key) -> None:
            if (done.cancelled()
                    and not getattr(done, "_stockagent_preopen_worker_started", False)
                    and bot._preopen_prepare_jobs.get(market) is done):
                bot._preopen_prepare_jobs.pop(market, None)

        job.add_done_callback(release_unstarted)


def _preopen_reference_mode_generation(cfg: LiveMarketConfig, experiment, source: ReferenceGeneration):
    """Bind a same-day retry to the selected deployment as well as the gate."""
    checkpoint = _market_model_checkpoint(cfg)
    if checkpoint is None:
        raise PreparedReferencePending("selected checkpoint is unavailable")
    manifest = experiment.data.factorized_feature_manifest
    members = [_resolve_repo_path(cfg.config_path), checkpoint]
    if manifest:
        members.append(_resolve_repo_path(manifest))
    signatures = [_path_revision(path.resolve()) for path in members]
    if any(item is None for item in signatures):
        raise PreparedReferencePending("selected model inputs are unavailable")
    return replace(source, source_generation=generation_digest(
        [source.source_generation, cfg.fold_id, cfg.device, signatures]))


def _reference_session_pair(observed):
    from stockagent.live.market_status import tw_stock_preopen_session_pair

    pair = tw_stock_preopen_session_pair(observed, parquet_root=ROOT / "data_tw_public")
    return (pair[0].isoformat(), pair[1].isoformat()) if pair is not None else None


def _run_preopen_reference_signals_sync(*, futures_cut=None) -> float | None:
    """Publish ready modes first, then repair stale CPU inputs outside the GPU owner."""
    from scripts.run_tw_public_0830_check import accepted_preopen_reference
    from stockagent.live.completed_inference_cache import LoadedImplementationChanged
    from stockagent.live.signal_engine import prepare_preopen_reference_inputs
    from stockagent.live.tw_day_trade_futures_preview import FUTURES_PHASE, futures_preview_window
    from stockagent.live.tw_day_trade_daily_references import PREOPEN_LAST_START, clock, record_preopen_progress

    phase = "preopen" if futures_cut is None else FUTURES_PHASE
    within_window = preopen_window if futures_cut is None else futures_preview_window
    observed = datetime.now(REFERENCE_TZ)
    if not within_window(observed):
        return
    modes = {}
    queue_budget = 2.0  # per sweep, not per mode; never hold a data read lease while queued

    def note(market, state, **detail):
        if futures_cut is None:
            modes[market] = {"state": state, "at": datetime.now(REFERENCE_TZ).isoformat(), **detail}

    def save(stage):
        if futures_cut is None:
            record_preopen_progress(ROOT, started=observed, observed=datetime.now(REFERENCE_TZ),
                                    modes=modes, owner_run_id=_BOT_RUN_ID, stage=stage)

    # Preserve the planned roster even if one cold input or an implementation
    # change exhausts the window before a later mode starts. Do not conflate
    # those skipped attempts with an empty universe or zero-weight signal.
    configs = {}
    for market in _scheduled_markets():
        try:
            cfg = _effective_market_config(_resolve_market(market))
            if cfg.day_trade_simulation_enabled:
                configs[market] = cfg
                note(market, "not_attempted")
        except Exception as exc:
            note(market, "configuration_unavailable", error_type=type(exc).__name__)
            _log_exception(f"preopen_reference_config:{market}", exc)

    pair = _reference_session_pair(observed)
    if pair is None:
        if futures_cut is None:
            for market in configs:
                note(market, "calendar_unverified")
            save("waiting_for_verified_calendar")
            return 4.0
        return
    session, expected = pair
    if futures_cut is not None and (
            futures_cut.session.isoformat() != session or futures_cut.previous.isoformat() != expected):
        return

    def admission(parquet_root, cfg, experiment):
        accepted = accepted_preopen_reference(repo_root=ROOT, parquet_root=Path(parquet_root),
            session_date=session, expected_latest=expected, observed=datetime.now(REFERENCE_TZ))
        if accepted is None:
            from scripts.activate_tw_public_opening_data import mode_reference_source
            accepted = mode_reference_source(repo=ROOT, cfg=cfg, experiment=experiment, session=session,
                                             expected=expected, observed=datetime.now(REFERENCE_TZ))
        if accepted is None or futures_cut is None:
            return accepted
        return ReferenceGeneration(
            FUTURES_PHASE, session, expected, generation_digest(
                [accepted.source_generation, futures_cut.generation]),
            max(clock(accepted.source_ready_at), futures_cut.cut_at).isoformat(),
            futures_cut.generation,
        )

    source_cache = {}

    def try_publish(market, *, required_generation=None):
        nonlocal queue_budget
        cfg = configs[market]
        experiment = load_config_cached(cfg.config_path)
        parquet_root = experiment.data.parquet_root
        # Never let "no full-roster receipt" memoize failure for other models
        # on the same parquet root. The four factorized modes use one pointer.
        manifest = getattr(experiment.data, "factorized_feature_manifest", None)
        scope_key = (parquet_root, manifest or ("price_only" if market == "tw_day_trade_multi_basis_22" else "full"))
        with ExitStack() as leases:
            leases.enter_context(live_tw_public_source_read_guard(parquet_root, share_generation=True))
            if required_generation is not None or scope_key not in source_cache:
                source_cache[scope_key] = admission(parquet_root, cfg, experiment)
            source = source_cache[scope_key]
            if source is None:
                note(market, "source_not_accepted")
                return
            generation = _preopen_reference_mode_generation(cfg, experiment, source)
            if required_generation is not None and generation != required_generation:
                note(market, "source_or_model_changed")
                return
            prior = _committed_reference(cfg, phase)
            if prior is not None and prior[0] == generation:
                note(market, "already_committed", source_generation=generation.source_generation)
                return
            label = f"{phase}-reference:{market}"
            queued_at = time.perf_counter()
            waited = not _MODEL_INFERENCE_LOCK.acquire(blocking=False, owner=label, priority=3)
            if waited:
                note(market, "model_owner_busy")
                if futures_cut is not None or queue_budget <= 0:
                    return
                leases.close()  # let the source owner advance; bind it again after admission
                now = datetime.now(REFERENCE_TZ)
                remaining = (datetime.combine(observed.date(), PREOPEN_LAST_START, REFERENCE_TZ) - now).total_seconds()
                timeout = min(queue_budget, max(0., remaining))
                before_queue = time.monotonic()
                if timeout <= 0:
                    return
                acquired = _MODEL_INFERENCE_LOCK.acquire(timeout=timeout, owner=label, priority=3)
                queue_budget = max(0., queue_budget - (time.monotonic() - before_queue))
                if not acquired:
                    return
            started = time.perf_counter()
            try:
                if waited:
                    if not within_window(datetime.now(REFERENCE_TZ)):
                        note(market, "start_window_closed")
                        return
                    leases.enter_context(live_tw_public_source_read_guard(parquet_root, share_generation=True))
                    if (admission(parquet_root, cfg, experiment) != source or _preopen_reference_mode_generation(
                            cfg, load_config_cached(cfg.config_path), source) != generation):
                        source_cache.pop(scope_key, None)
                        note(market, "source_or_model_changed")
                        return
                kwargs = cfg.signal_kwargs(price_source="panel", panel_date=expected,
                    live_output_dir=_reference_root(cfg) / "daily_references" / phase,
                    publish_latest=False, ensure_previous_signal=False,
                    previous_signal_backfill_limit=0, defer_rich_artifacts=True)
                if futures_cut is not None:
                    kwargs["_futures_preopen_cut"] = futures_cut
                projection = generate_live_signal(
                    **kwargs, _prepared_preopen_reference=True, _defer_cpu_projection=True,
                )
                projected_at = time.perf_counter()
            except PreparedReferenceInputPending:
                note(market, "input_capsule_pending")
                if futures_cut is not None:
                    return  # No cold repair on the 08:45 final-arm runway.
                if required_generation is not None:
                    raise
                return (bool(getattr(experiment.data, "factorized_feature_manifest", None)),
                        market, cfg, parquet_root, source, generation, kwargs)
            finally:
                _MODEL_INFERENCE_LOCK.release()
            result = projection.finish()
            formatted_at = time.perf_counter()
            now = datetime.now(REFERENCE_TZ)
            if not within_window(now, admit=False):
                note(market, "publish_window_closed")
                return
            if (admission(parquet_root, cfg, experiment) != source
                    or _preopen_reference_mode_generation(cfg, experiment, source) != generation):
                source_cache.pop(scope_key, None)
                note(market, "source_or_model_changed")
                return
            if publish_reference(_reference_root(cfg), market=market, generation=generation,
                    summary_path=Path(result.output_dir) / "summary.json",
                    observed_at=datetime.now(REFERENCE_TZ),
                    after_commit=result.capture_committed_reference):
                committed_at = time.perf_counter()
                stages = {key: round((end - start) * 1000.0, 1) for key, start, end in (
                    ("owner_wait", queued_at, started),
                    ("owner_after_admission", started, projected_at),
                    ("cpu_finalize", projected_at, formatted_at),
                    ("source_fence_and_publish", formatted_at, committed_at),
                )}
                note(market, "published", source_generation=generation.source_generation, timing_ms=stages)
                print(f"[preopen-reference] phase={phase} market={market} session={session} price_date={expected} "
                      f"status=published elapsed_ms={(committed_at - started) * 1000:.1f} "
                      f"timing_ms={json.dumps(stages, separators=(',', ':'))}",
                      flush=True)
            else:
                note(market, "publication_superseded")

    repairs = []
    for market in configs:
        if not within_window(datetime.now(REFERENCE_TZ)):
            break
        try:
            repair = try_publish(market)
            if repair is not None:
                repairs.append(repair)
        except TWPublicSourceUpdatePending:
            note(market, "source_writer_busy")
        except PreparedReferencePending as exc:
            note(market, "model_inputs_pending", error_type=type(exc).__name__)
        except LoadedImplementationChanged as exc:
            note(market, "implementation_changed")
            save("implementation_blocked")
            _log_exception("preopen_reference_implementation", exc)
            return
        except Exception as exc:
            note(market, "producer_error", error_type=type(exc).__name__)
            _log_exception(f"preopen_reference:{market}", exc)

    # With the warm pass complete, a cold factorized attachment/forward has a
    # larger working set. It must not head-of-line block independent scalar
    # repairs. Keep registration order stable inside each class.
    for _, market, cfg, parquet_root, source, generation, kwargs in sorted(repairs, key=lambda item: item[0]):
        if not preopen_window(datetime.now(REFERENCE_TZ)):
            break
        try:
            # A mode can miss after the 08:30 updater legitimately invalidates
            # the early capsule. Only the accepted generation may request a
            # repair; let the canonical panel owner acquire its own read lease.
            with live_tw_public_source_read_guard(parquet_root, share_generation=True):
                if (admission(parquet_root, cfg, load_config_cached(cfg.config_path)) != source
                        or _preopen_reference_mode_generation(
                            cfg, load_config_cached(cfg.config_path), source) != generation):
                    note(market, "source_or_model_changed")
                    continue
            started = time.perf_counter()
            note(market, "rebuilding_input")
            save("rebuilding_input")
            prepare_preopen_reference_inputs(**kwargs)
            print(f"[preopen-reference] market={market} session={session} "
                  f"status=input_reprepared elapsed_ms={(time.perf_counter() - started) * 1000:.1f}",
                  flush=True)
            if preopen_window(datetime.now(REFERENCE_TZ)):
                try_publish(market, required_generation=generation)
            else:
                note(market, "start_window_closed")
        except (PreparedReferencePending, TWPublicSourceUpdatePending) as exc:
            note(market, "source_writer_busy" if isinstance(exc, TWPublicSourceUpdatePending)
                 else "input_capsule_pending", error_type=type(exc).__name__)
            print(f"[preopen-reference] market={market} session={session} status=input_pending "
                  f"reason={type(exc).__name__}: {exc}", flush=True)
        except LoadedImplementationChanged as exc:
            note(market, "implementation_changed")
            save("implementation_blocked")
            _log_exception("preopen_reference_implementation", exc)
            return
        except Exception as exc:
            note(market, "producer_error", error_type=type(exc).__name__)
            _log_exception(f"preopen_reference_input:{market}", exc)
    save("round_finished")
    states = {item["state"] for item in modes.values()}
    # A complete stable cut needs only the ordinary 20s check. A transient
    # writer, busy model or late acceptance should not miss the whole next turn.
    if states.intersection({"model_owner_busy", "source_writer_busy", "source_or_model_changed"}):
        return 1.0
    if "source_not_accepted" in states:
        return 4.0
    return None


@tasks.loop(seconds=60)
async def intraday_research_preview() -> None:
    """Separate actual-time model output; the trading scheduler and ledger never consume it."""
    import sys
    from stockagent.live.tw_intraday_research_preview import (
        dispatch_research_tasks, least_recent_first, registered_markets, run_with_source_retry,
    )
    now = datetime.now(ZoneInfo("Asia/Taipei"))
    if not datetime_time(9, 0, 30) <= now.time() < datetime_time(13, 20):
        return
    async def one(market):
        try:
            await asyncio.to_thread(run_with_source_retry, sys.modules[__name__], _resolve_market(market))
        except Exception as exc:
            _log_exception(f"non_executable_intraday_preview:{market}", exc)
    pending = getattr(bot, "_intraday_research_jobs", None)
    if pending is None:
        pending = bot._intraday_research_jobs = {}
    markets = registered_markets(_market_configs())
    dispatch_research_tasks(pending, least_recent_first(ROOT, now.date().isoformat(), markets),
                            lambda market: asyncio.create_task(one(market),name="nonexec:"+market))


@tasks.loop(seconds=20)
async def preopen_reference_signal() -> None:
    # The loop is relative to process startup. Arm its last pre-window tick
    # to the Taipei boundary instead of donating up to 20s of a short window.
    from stockagent.live.tw_day_trade_daily_references import PREOPEN_START
    now = datetime.now(REFERENCE_TZ)
    before_open = (datetime.combine(now.date(), PREOPEN_START, REFERENCE_TZ) - now).total_seconds()
    if 0 < before_open <= 20:
        await asyncio.sleep(before_open)
    while preopen_window(datetime.now(REFERENCE_TZ)):
        try:
            retry = await asyncio.to_thread(_run_preopen_reference_signals_sync)
        except Exception as exc:
            _log_exception("preopen_reference_scheduler", exc)
            return
        if retry is None:
            return
        await asyncio.sleep(retry)


@tasks.loop(seconds=2)
async def futures_preopen_reference_signal() -> None:
    """The native quote owner writes receipts; Discord is a read-only consumer."""
    from stockagent.live.tw_day_trade_futures_preview import (
        OBSERVATION_END, futures_preview_window, read_opening_cut,
    )

    observed = datetime.now(REFERENCE_TZ)
    if (observed.time() < OBSERVATION_END or not futures_preview_window(observed)
            or not _env_bool("STOCKAGENT_TW_FUTURES_PREVIEW", True)
            or time.monotonic() < bot._futures_preview_next_attempt):
        return
    try:
        # Recheck cheap generation metadata so a later, independently sealed
        # witness can extend the cut. Same revisions reuse parsed receipts.
        cut = await asyncio.to_thread(read_opening_cut, _day_trade_state_dir(), observed.date())
        if cut is not None and cut.prints:
            bot._futures_preview_next_attempt = time.monotonic() + 15
            await asyncio.to_thread(_run_preopen_reference_signals_sync, futures_cut=cut)
    except Exception as exc:
        bot._futures_preview_next_attempt = time.monotonic() + 15
        _log_exception("futures_preopen_reference_scheduler", exc)


async def _prepare_scheduled_signal(cfg: LiveMarketConfig) -> tuple[Any, Exception | None, float]:
    """Overlap independent freshness checks, without inference or quote I/O.

    Return failures as values so one failed preparation cannot cancel another
    due market. Each market's existing retry path owns its preparation error.
    """
    started = time.perf_counter()
    try:
        result = await asyncio.to_thread(
            _prepare_realtime_signal_sync, cfg,
            requested_price_source="auto", force_refresh=False,
        )
        return result, None, (time.perf_counter() - started) * 1000.0
    except Exception as exc:
        return None, exc, (time.perf_counter() - started) * 1000.0


async def _prepare_scheduled_inputs(cfg: LiveMarketConfig):
    """Overlap only read-only preparation and quote I/O, never model execution.

    Each result carries its own error/timing. An unavailable mode cannot cancel
    a ready mode, and the model owner still revalidates the complete quote key
    and age after acquiring its existing serialized runtime lock.
    """
    stage = bot._opening_input_stages.get(cfg.market)
    from stockagent.live.opening_execution_latency import OpeningPhaseTimer
    input_stages, input_cpu_stages = {}, {}
    input_timer = OpeningPhaseTimer(input_stages, input_cpu_stages)

    def progress(event):
        phase = str(event.get("message") or "")
        if phase == "input_finished":
            input_timer.finish()
        else:
            input_timer.transition(phase)
        # A completed old config/session job cannot keep its replacement alive.
        if stage is not None and bot._opening_input_stages.get(cfg.market) is stage:
            _record_opening_input_progress(stage, event)

    progress({"message": "realtime_freshness", "step": 0, "total": 1})
    prepared, error, prepare_ms = await _prepare_scheduled_signal(cfg)
    timing: dict[str, Any] = {}
    prefetched = None
    if error is None and bool(cfg.day_trade_simulation_enabled):
        started = time.perf_counter()
        timing["signal_stage"] = "quote_prefetch_outside_model_lock"
        try:
            price_source, status, _ = prepared
            kwargs = _signal_kwargs(
                market=cfg.market, scheduled=True,
                price_source=price_source, prepared_status=status,
            )
            kwargs["progress_callback"] = progress
            prefetched = await asyncio.to_thread(prefetch_live_signal_prices, **kwargs)
            timing["prefetch_quote_transport"] = dict(
                getattr(prefetched.snapshot, "transport_timing", None) or {}
            )
        except Exception as exc:
            error = exc
            if isinstance(exc, TWOpeningInputCoveragePending):
                timing["signal_stage"] = "opening_input_coverage"
                timing["signal_summary"] = dict(getattr(exc, "opening_prefetch_summary", {}))
            elif isinstance(exc, TWTradingUniversePending):
                timing["signal_stage"] = "official_trading_universe"
        finally:
            timing["parallel_quote_prefetch_ms"] = round(
                (time.perf_counter() - started) * 1000.0, 3
            )
    progress({"message": "input_finished", "step": 1, "total": 1})
    timing["input_preparation_stages_ms"] = {phase: round(ms, 3) for phase, ms in input_stages.items()}
    timing["input_preparation_owner_thread_cpu_ms"] = {
        phase: None if ms is None else round(ms, 3) for phase, ms in input_cpu_stages.items()}
    timing["input_preparation_cpu_clock_contract"] = "same_thread_cpu_or_unknown_v1"
    return prepared, error, prepare_ms, prefetched, timing


def _ready_opening_source_root(ready):
    """Share a source read transaction only across already-ready 09:00 work."""
    if len(ready) < 2:
        return None
    selected = set()
    for (cfg, observed, _key, catch_up), task in ready:
        if (observed is None or catch_up or not cfg.day_trade_simulation_enabled
                or task.cancelled() or task.exception() is not None):
            return None
        value = task.result()
        if not isinstance(value, tuple) or len(value) < 4 or value[1] is not None:
            return None
        quote = value[3]
        template = getattr(quote, "request_template", None)
        capsule = getattr(quote, "prepared_input", None)
        if (not isinstance(template, dict) or not isinstance(capsule, PreparedLiveInputCapsule)
                or template.get("opening_model_reference_policy") != OPENING_PROVISIONAL_REFERENCE_POLICY
                or template.get("require_official_tw_session_open") is not True
                or template.get("force_fresh") is not False):
            return None
        gate = _opening_gate_at(cfg, observed.date().isoformat())
        age = (datetime.now(gate.tzinfo) - gate).total_seconds()
        root = template.get("parquet_root")
        if not isinstance(root, (str, Path)) or not 0 <= age < 30.0:
            return None
        selected.add(Path(root).resolve())
    return next(iter(selected)) if len(selected) == 1 else None


async def _scheduled_inputs_ready_order(due, preparations, *, poll_timeout=None,
                                        cancel_pending=True):
    """Release each ready mode immediately; slow inputs have no head-of-line gate."""
    remaining = {preparations[row[0].market]: row for row in due
                 if row[0].market in preparations}
    try:
        while remaining:
            completed, _pending = await asyncio.wait(
                remaining, return_when=asyncio.FIRST_COMPLETED,
                timeout=poll_timeout,
            )
            if not completed:
                break
            # A yield can run one full model while additional inputs finish.
            # Do not then let later-ready modes jump an earlier completed
            # input merely because they appeared first in the original roster.
            # Unknown/legacy producer clocks retain the original order.
            def ready_key(item):
                index, row = item
                task = preparations.get(row[0].market)
                ready = None
                if task in completed and not task.cancelled() and task.exception() is None:
                    value = task.result()
                    if isinstance(value, tuple) and len(value) >= 5 and isinstance(value[4], dict):
                        ready = value[4].get("_input_result_ready_monotonic")
                valid = (isinstance(ready, (int, float)) and not isinstance(ready, bool)
                         and math.isfinite(ready) and ready >= 0.)
                return (ready if valid else float("-inf"), index)
            ready = [(row, task) for _index, row in sorted(enumerate(due), key=ready_key)
                     if (task := preparations.get(row[0].market)) in completed and task in remaining]
            with ExitStack() as ownership:
                root = _ready_opening_source_root(ready)
                expires = time.monotonic() + 2.0
                if root is not None:
                    try:
                        ownership.enter_context(live_tw_public_source_read_guard(root, share_generation=True))
                    except (TWPublicSourceUpdatePending, OSError, ValueError):
                        # Let the original per-mode gate produce its canonical
                        # failure/retry receipt; this reuse is optional.
                        pass
                for row, task in ready:
                    if time.monotonic() >= expires:
                        ownership.close()
                    del remaining[task]
                    bot._opening_input_stages.pop(row[0].market, None)
                    yield row, task.result()
        for row in due:
            if row[0].market not in preparations:
                yield row, None
    finally:
        if cancel_pending:
            for task, row in remaining.items():
                bot._opening_input_stages.pop(row[0].market, None)
                task.cancel()
            if remaining:
                await asyncio.gather(*remaining, return_exceptions=True)


def _stamp_scheduled_input_ready(timing):
    """Stamp the producer, not the later consumer of a completed input job."""
    return {
        **timing,
        "input_result_ready_at": datetime.now().astimezone().isoformat(timespec="microseconds"),
        "_input_result_ready_monotonic": time.monotonic(),
    }


def _scheduled_input_dispatch_timing(timing, *, gate, dispatched_at, dispatched_monotonic):
    """Separate input readiness from serial consumer wait without mixing clocks.

    The old mode_dispatch_queue_ms includes both input work and consumer wait.
    Only same-process monotonic observations measure the latter; a legacy or
    invalid observation remains unknown, never a fabricated zero queue.
    """
    from stockagent.live.opening_execution_latency import nonnegative_duration_ms

    ready_at = timing.get("input_result_ready_at")
    ready_from_open = nonnegative_duration_ms(_timestamp_delta_ms(ready_at, gate.isoformat()))
    ready_before_dispatch = nonnegative_duration_ms(
        _timestamp_delta_ms(dispatched_at.isoformat(), ready_at)
    )
    ready_mono = timing.get("_input_result_ready_monotonic")
    wait_ms = None
    if (isinstance(ready_mono, (int, float)) and not isinstance(ready_mono, bool)
            and math.isfinite(ready_mono) and math.isfinite(dispatched_monotonic)):
        wait_ms = nonnegative_duration_ms((dispatched_monotonic - ready_mono) * 1000.0)
    return {
        "input_result_ready_at": ready_at,
        "input_ready_from_open_ms": ready_from_open if ready_before_dispatch is not None else None,
        "input_ready_dispatch_wait_ms": None if wait_ms is None else round(wait_ms, 3),
        "input_dispatch_clock_contract": "same_process_monotonic_ready_to_dispatch_v1",
    }


async def _prepare_scheduled_attempt_inputs(row, stage):
    """A single owned input job; slow catch-up never holds the retry scheduler.

    Cancelling a to_thread await does not stop its source builder. Keep this
    job alive across scheduler polls, including config/session invalidation;
    discard its result only after the owned work really finishes.
    """
    cfg, _now, _key, catch_up = row
    catch_up_ms = 0.0
    if catch_up:
        started = time.perf_counter()
        stage["phase"] = "preopen_catch_up"
        try:
            await asyncio.to_thread(_prewarm_market_signal_sync, cfg)
        except Exception as exc:
            return None, exc, 0.0, None, _stamp_scheduled_input_ready({
                "signal_stage": "preopen_catch_up",
                "preopen_catch_up_ms": round((time.perf_counter() - started) * 1000, 3),
            })
        catch_up_ms = (time.perf_counter() - started) * 1000
    stage.update(phase="realtime_prepare", started_monotonic=time.monotonic())
    prepared, error, prepare_ms, quote, timing = await _prepare_scheduled_inputs(cfg)
    return prepared, error, prepare_ms, quote, _stamp_scheduled_input_ready({
        **timing, "preopen_catch_up_ms": round(catch_up_ms, 3),
        "input_owner_policy": "session_fenced_single_flight_bounded_poll_v1",
    })


def _scheduled_input_poll_jobs(due):
    """Reuse inflight inputs; never spawn duplicate uncancellable builders.

    A completed stale-config/session result is consumed but not dispatched.
    Existing inference revalidates the source/checkpoint and quote fingerprint.
    Only input I/O is concurrent; inference remains serialized by its owner.
    """
    wanted = {row[0].market: row for row in due}
    for market, job in list(bot._scheduled_input_jobs.items()):
        current = wanted.get(market)
        same = (current is not None and job["row"][2] == current[2]
                and job["row"][0] == current[0])
        if not same and job["task"].done():
            if not job["task"].cancelled():
                job["task"].exception()  # Retrieve errors, never infer from stale inputs.
            bot._scheduled_input_jobs.pop(market, None)
            bot._opening_input_stages.pop(market, None)
    rows, tasks_by_market = [], {}
    for row in due:
        cfg, now, key, catch_up = row
        if not (cfg.day_trade_simulation_enabled or cfg.overnight_simulation_enabled):
            rows.append(row)
            continue
        job = bot._scheduled_input_jobs.get(cfg.market)
        if job is None:
            stage = {"market": cfg.market, "started_monotonic": time.monotonic(),
                     "phase": "preopen_catch_up" if catch_up else "realtime_prepare",
                     "source_command": _mode_pre_signal_command(cfg),
                     "hot": _preopen_market_final_armed_for_session(cfg, now.date().isoformat())}
            if cfg.day_trade_simulation_enabled:
                bot._opening_first_observed_at.setdefault(key, now)
                bot._opening_input_stages[cfg.market] = stage
            job = {"row": row, "task": asyncio.create_task(
                _prepare_scheduled_attempt_inputs(row, stage))}
            bot._scheduled_input_jobs[cfg.market] = job
        if job["row"][2] == key and job["row"][0] == cfg:
            rows.append(job["row"])
            tasks_by_market[cfg.market] = job["task"]
    return rows, tasks_by_market


def _opening_source_repair_root(config_path: str, mtime_ns: int, size: int) -> str:
    del mtime_ns, size
    return str(Path(load_config_cached(config_path).data.parquet_root).resolve())


def _opening_source_repair_roots(configs) -> set[str]:
    """Resolve distinct configs in one worker, retaining per-file retries.

    All modes sharing a config use one result. A failed stat/load is not
    memoized, so a second occurrence or the next observer cycle can retry it.
    The fingerprinted config parser remains the single source of truth.
    """
    roots: set[str] = set()
    resolved_paths: set[Path] = set()
    for cfg in configs:
        path = _resolve_repo_path(cfg.config_path)
        if path is None or path in resolved_paths:
            continue
        try:
            info = path.stat()
            roots.add(_opening_source_repair_root(str(path), info.st_mtime_ns, info.st_size))
            resolved_paths.add(path)
        except Exception as exc:
            _log_exception("opening_source_repair:config", exc)
    return roots


@dataclass(frozen=True)
class _OpeningSourceDispatchPlan:
    session_date: str
    state_revision: tuple | None
    configs: tuple
    config_sources: dict[Path, tuple[int, ...]]
    root_aliases: tuple[tuple[Path, Path], ...]

    @property
    def roots(self) -> set[str]:
        return {str(canonical) for _alias, canonical in self.root_aliases}

    def usable(self, now: datetime) -> bool:
        from stockagent.config import _config_sources_unchanged

        if (self.session_date != now.date().isoformat()
                or self.state_revision != _path_revision(STATE_PATH)
                or not _config_sources_unchanged(self.config_sources)):
            return False
        try:
            if not all(alias.samefile(canonical) for alias, canonical in self.root_aliases):
                return False
        except OSError:
            return False
        # Calendar proof still happens at the gate (a correction may have
        # landed while transports warmed). Share only equivalent policies.
        calendars = {}
        for cfg in self.configs:
            venue = str(getattr(cfg, "market_type", "") or "").lower()
            rule_root = getattr(cfg, "day_trade_rule_data_dir", None)
            key = (venue or getattr(cfg, "market", ""), rule_root or cfg.config_path,
                   tuple(getattr(cfg, "holidays", ()) or ()))
            if key not in calendars:
                calendars[key] = _scheduled_market_session_day(cfg, now)[0]
            if not calendars[key]:
                return False
        return True


def _opening_source_dispatch_plan(configs, session_date, state_revision) -> _OpeningSourceDispatchPlan:
    from stockagent.config import _config_source_identity, _config_sources_unchanged

    signatures: dict[Path, tuple[int, ...]] = {}
    routes: dict[Path, Path] = {}
    seen = set()
    for cfg in configs:
        path = _resolve_repo_path(cfg.config_path)
        if path is None:
            raise ValueError("opening source route lacks a configuration")
        if path in seen:
            continue
        inputs: dict[Path, tuple[int, ...]] = {}
        before = _config_source_identity(path)
        experiment = load_config(path, source_signatures=inputs)
        if inputs.get(path, before) != before:
            raise ValueError("opening source config changed during route preparation")
        inputs[path] = before
        for member, identity in inputs.items():
            if member in signatures and signatures[member] != identity:
                raise ValueError("opening source configs selected different inherited versions")
        signatures.update(inputs)
        alias = Path(experiment.data.parquet_root)
        routes[alias] = alias.resolve(strict=True)
        seen.add(path)
    if not _config_sources_unchanged(signatures):
        raise ValueError("opening source route changed during preparation")
    return _OpeningSourceDispatchPlan(session_date, state_revision, tuple(configs),
                                      signatures, tuple(routes.items()))


def _opening_source_repair_sync(root: str, session_date: str, attempt: int,
                                dispatch_timing: dict[str, Any] | None = None,
                                dispatched_at: float | None = None) -> dict[str, Any]:
    started = time.perf_counter()
    try:
        result = repair_tw_opening_snapshot_receipt(parquet_root=root, session_date=session_date)
    except Exception as exc:
        result = {"status": "failed", "error_type": type(exc).__name__, "error": str(exc)}
        result["last_known_source_coverage"] = tw_mis_opening_receipt_status(parquet_root=root, session_date=session_date)
    result.update({
        "schema_version": 1, "run_id": _BOT_RUN_ID,
        "session_date": session_date, "parquet_root": root,
        "attempt": attempt, "elapsed_ms": round((time.perf_counter() - started) * 1000.0, 3),
        "observed_at": datetime.now(ZoneInfo("Asia/Taipei")).isoformat(timespec="milliseconds"),
        "simulation_only": True, "inference_performed": False, "orders_submitted": False,
        "observer_policy": "shared_provider_backoff_no_source_wait_starvation_v1",
        "observer_retry_policy": "earliest_shared_provider_deadline_v2",
        "observer_loop_interval_seconds": float(opening_source_repair.seconds),
        "observer_opening_wake_policy": "10hz_before_gate_through_first_11_seconds_v1",
        "minimum_observer_retry_delay_seconds": _opening_source_repair_delay(
            result, attempt, datetime.now(ZoneInfo("Asia/Taipei")),
        ),
    })
    if dispatch_timing is not None:
        result["observer_dispatch_timing"] = {
            **dispatch_timing,
            "thread_queue_ms": round((started - dispatched_at) * 1000.0, 3)
            if dispatched_at is not None else None,
            "boundary": "same_process_durations_and_wall_gate_offset_not_exchange_clock",
        }
    path = _day_trade_state_dir() / "opening_source_repair.json"
    _write_durable_json(path, result)
    # Retain each attempt, not just the latest successful timing.
    _append_opening_repair_attempt(path.with_name("opening_source_repair_latency.jsonl"), result)
    return result


def _opening_source_repair_must_defer(configs=()) -> bool:
    """Source recovery cannot depend on an inference which may await prices.

    Both strict and provisional models share the same fan-in, per-provider
    in-flight sets and source cooldowns. No second broker login or alternate
    collector is introduced by allowing the canonical observer to run.
    """
    return False


def _opening_source_transport_prewarm_sync(root: str, session_date: str) -> dict[str, Any]:
    """Renew idle connections before 09:00, without preparing a model/panel.

    Use the existing parallel transport and broker owners. Probes do not seed
    opening prices or replace the actual full-universe requests after the gate.
    They retain their own per-provider completion/failure journal.
    """
    from stockagent.live.opening_price_acquisition import OPENING_FAN_IN, configured_transport_probes
    return OPENING_FAN_IN.warm_transports(parquet_root=root, session_date=session_date,
        probes=configured_transport_probes(force=True), force=True, timeout_seconds=1.5)


def _opening_source_repair_delay(result: dict[str, Any], attempt: int, now: datetime) -> float:
    """Observer cadence only; the shared fan-in owns each provider's cooldown.

    An absent receipt is not a completed acquisition. Do not compound a live
    provider's monotonic retry deadline with an unrelated 30-second sleep.
    Explicit no-first-print evidence advances model inputs without making up a
    price, so it counts as progress alongside newly accepted opening prices.
    """
    if result.get("status") == "complete":
        return 60.0
    if result.get("status") == "not_started":
        return 1.0
    if (result.get("recovered_input_count", 0) > 0
            or result.get("recovered_count", 0) > 0
            or (now.hour == 9 and now.minute == 0)):
        return 0.5
    if result.get("status") == "awaiting_first_print":
        # No-print is a temporary observation, not a completed open. Retry the
        # missing scope during the session; each source still owns its own
        # admission/cadence, including rate-limit and permission backoff.
        return 1.0
    acquisition = result.get("opening_acquisition")
    providers = acquisition.get("opening_providers") if isinstance(acquisition, dict) else None
    if isinstance(providers, dict):
        deadlines = []
        for metric in providers.values():
            if not isinstance(metric, dict):
                continue
            if metric.get("state") == "running":
                return 0.5  # Observe accepted progress; do not duplicate inflight work.
            deadline = metric.get("retry_after_monotonic")
            if isinstance(deadline, (int, float)) and not isinstance(deadline, bool) and math.isfinite(deadline):
                deadlines.append(deadline)
        if deadlines:
            # The fan-in still admits requests and owns every quota/cooldown.
            # Wake for the earliest source, not the slowest failing peer. A
            # short expired-deadline retry is bounded by the existing 1s loop.
            return min(30.0, max(0.5, min(deadlines) - time.monotonic()))
    return min(30.0, 0.5 * (2 ** min(max(attempt - 1, 0), 6)))


@tasks.loop(seconds=0.1)
async def opening_source_repair() -> None:
    """Finish pending source rows even after every model has published.

    Signal retries own the protected input path. This background observer
    repairs only receipt gaps through the shared multi-source fan-in, off the
    event loop and completely separate from execution/ledger ownership.
    """
    cycle_started = time.perf_counter()
    now = datetime.now(ZoneInfo("Asia/Taipei"))
    # Wake independently of model/source readiness at the opening gate. The
    # shared source owner still deduplicates every request and owns backoff.
    # Outside this short critical interval retain the ordinary one-second poll.
    opening_clock = now.hour * 3600 + now.minute * 60 + now.second
    _set_scheduler_poll_seconds(opening_source_repair,
        .1 if 8 * 3600 + 59 * 60 + 30 <= opening_clock < 9 * 3600 + 11 else 1.)
    transport_warm_window = 8 * 3600 + 59 * 60 + 30 <= opening_clock < 8 * 3600 + 59 * 60 + 50
    if not transport_warm_window and (not (9 <= now.hour < 14) or (now.hour == 13 and now.minute >= 30)):
        return
    session = now.date().isoformat()
    plan = bot._opening_source_dispatch_plan
    # Renew transports once, without repeating config walks during the last
    # seconds before the bell. The fast path below still verifies the route.
    if transport_warm_window and plan is not None and plan.session_date == session:
        return
    inside_first_print_window = 9 * 3600 <= opening_clock < 9 * 3600 + 11
    use_plan = bool(inside_first_print_window and plan is not None and plan.usable(now))
    state_revision = _path_revision(STATE_PATH) if transport_warm_window else None
    configs = plan.configs if use_plan else [
        cfg for cfg in _market_configs().values()
        if getattr(cfg, "day_trade_simulation_enabled", False)
        and _market_enabled(cfg) and _scheduled_market_session_day(cfg, now)[0]]
    # A pending retry is exactly when source repair is needed. Deferring until
    # every signal succeeds creates a circular dependency and can starve the
    # repair owner for the whole session. Source construction and realtime
    # preparation can also wait minutes: do not let them starve acquisition.
    # The fan-in still deduplicates provider calls and enforces source backoff.
    if _opening_source_repair_must_defer(configs):
        return
    if not configs:
        return
    configs_ready = time.perf_counter()
    # Six serialized thread round trips delayed provider dispatch before the
    # first request. Resolve the unique version-fenced configs together off
    # the event loop; the shared fan-in still owns provider single-flight.
    if use_plan:
        roots = plan.roots
    elif transport_warm_window:
        try:
            plan = await asyncio.to_thread(_opening_source_dispatch_plan, configs, session, state_revision)
            if plan.usable(datetime.now(ZoneInfo("Asia/Taipei"))):
                bot._opening_source_dispatch_plan = plan
                roots = plan.roots
            else:
                return
        except (OSError, ValueError) as exc:
            _log_exception("opening_source_repair:prepare_dispatch", exc)
            return
    else:
        roots = await asyncio.to_thread(_opening_source_repair_roots, configs)
    roots_ready = time.perf_counter()
    for root in sorted(roots):
        key = session + ":" + root
        if transport_warm_window:
            warm_key = "transport:" + key
            if time.monotonic() < bot._opening_source_repair_retry_at.get(warm_key, 0.0):
                continue
            # At most once in this 20-second window; start early enough for an
            # 8-second MIS probe to drain before opening. Do not issue a late
            # 08:59:59 probe that could consume the opening worker window.
            bot._opening_source_repair_retry_at[warm_key] = time.monotonic() + 60.
            try:
                if datetime.now(ZoneInfo("Asia/Taipei")).time() < datetime_time(8, 59, 50):
                    await asyncio.to_thread(_opening_source_transport_prewarm_sync, root, session)
            except Exception as exc:
                _log_exception("opening_source_repair:transport_prewarm", exc)
            continue
        if time.monotonic() < bot._opening_source_repair_retry_at.get(key, 0.0):
            continue
        attempt = bot._opening_source_repair_attempts.get(key, 0) + 1
        bot._opening_source_repair_attempts[key] = attempt
        try:
            dispatched_at = time.perf_counter()
            gate = now.replace(hour=9, minute=0, second=0, microsecond=0)
            dispatch_timing = {
                "contract": "opening_source_observer_dispatch_timing_v1",
                "observer_observed_at": now.isoformat(timespec="microseconds"),
                "wall_offset_from_open_ms": round((now - gate).total_seconds() * 1000.0, 3),
                "cycle_to_configs_ms": round((configs_ready - cycle_started) * 1000.0, 3),
                "root_resolution_ms": round((roots_ready - configs_ready) * 1000.0, 3),
                "cycle_to_dispatch_ms": round((dispatched_at - cycle_started) * 1000.0, 3),
                "config_count": len(configs), "root_count": len(roots),
                "routing_basis": "prearmed_verified" if use_plan else "current_config_resolution",
            }
            result = await asyncio.to_thread(_opening_source_repair_sync, root, session,
                                             attempt, dispatch_timing, dispatched_at)
            # Recalculate after durable receipt I/O. Reusing its earlier delay
            # would add fsync time on top of an absolute provider deadline.
            delay = _opening_source_repair_delay(result, attempt, datetime.now(ZoneInfo("Asia/Taipei")))
            bot._opening_source_repair_retry_at[key] = time.monotonic() + delay
        except Exception as exc:
            bot._opening_source_repair_retry_at[key] = time.monotonic() + 5.0
            _log_exception("opening_source_repair:receipt", exc)


@dataclass(frozen=True)
class _OpeningParentWait:
    path: Path
    generation: tuple


def _opening_parent_generation(path):
    try:
        s = path.stat()
        return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns
    except OSError:
        return None


def _stale_opening_parent(cfg, session, committed):
    """Only defer a confirmed prior-session execution head. Never admit a signal."""
    if (not isinstance(committed, dict) or not isinstance(committed.get("session_date"), str)
            or not committed["session_date"] or not getattr(cfg, "day_trade_simulation_enabled", False)
            or committed["session_date"] >= session or getattr(cfg, "model_auto_deploy", False)):
        return None
    root = _resolve_repo_path(getattr(cfg, "live_output_dir", None))
    if root is None:
        return None
    head = root / "latest_signal.json"
    before = _opening_parent_generation(head)
    if before is None or before[2] > 65536:
        return None
    try:
        pointer = json.loads(head.read_bytes())
        if (not isinstance(pointer, dict) or pointer.get("schema_version") != 2
                or pointer.get("market") != cfg.market or not pointer.get("signal_id")
                or pointer.get("signal_id") != committed.get("signal_id")):
            return None
        stamp = datetime.fromisoformat(pointer["artifact_published_at"])
        if (stamp.utcoffset() is None
                or stamp.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat() != committed["session_date"]):
            return None
        if _opening_parent_generation(head) == before:
            return _OpeningParentWait(head, before)
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        pass
    return None


def _revision_projection(kwargs, timing):
    """Only the admitted revision moves to a stable thread. Never queue prefetch or publication."""
    if getattr(_REVISION_MODEL_LOCAL, "active", False):
        raise RuntimeError("nested revision model dispatch")
    if not _MODEL_INFERENCE_LOCK.locked():
        raise RuntimeError("revision model dispatch outside admission")
    context = copy_context()
    requested = time.perf_counter()

    def forward():
        _REVISION_MODEL_LOCAL.active = True
        try:
            timing["revision_model_dispatch_ms"] = round((time.perf_counter() - requested) * 1000, 3)
            timing["revision_model_tid"] = threading.get_native_id()
            started_cpu = time.thread_time()
            projection = generate_live_signal(**kwargs, _defer_cpu_projection=True)
            timing["revision_model_thread_cpu_ms"] = round((time.thread_time() - started_cpu) * 1000, 3)
            return projection
        finally:
            del _REVISION_MODEL_LOCAL.active

    future = _REVISION_MODEL_WORKER.submit(context.run, forward)
    try:
        return future.result()
    except BaseException:
        # An interrupted waiter cannot return the FIFO ticket while its model
        # is still running. Never retry a failed or interrupted forward.
        if not future.done():
            wait_futures([future])
        raise


def _refresh_opening_revision_sync(cfg: LiveMarketConfig) -> LiveSignalResult | _OpeningParentWait | None:
    """Latest facts, one model owner, canonical immutable execution pointer.

    The source observer keeps running while this computes. No network polling
    or alternative inference/ledger is introduced: provisional prefetch reads
    the accepted opening facts. Recheck the parent after the model lock so a
    queued obsolete revision cannot overwrite a newer decision.
    """
    from stockagent.live.market_config import SIGNAL_UPDATE_PROGRESSIVE
    from stockagent.live.opening_signal_revision import opening_input_fingerprint
    from stockagent.live.signal_artifacts import OpeningSignalParentChanged

    if getattr(_REVISION_MODEL_LOCAL, "active", False):
        raise RuntimeError("nested revision model refresh")
    worker_started = time.perf_counter()
    if cfg.day_trade_signal_update_policy != SIGNAL_UPDATE_PROGRESSIVE:
        return None
    cfg = _effective_market_config(cfg)
    now = datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei"))
    if not ("09:00" <= now.strftime("%H:%M") < "13:20") or not _scheduled_market_session_day(cfg, now)[0]:
        return None
    committed = mode_from_service_sync(load_service_sync(_day_trade_state_dir()), cfg.market)
    if (isinstance(committed, dict) and committed.get("session_date") == now.date().isoformat()
            and (committed.get("simulation_replay") or committed.get("ledger_state_divergence")
                 or str(committed.get("engine_status") or "").startswith("critical"))):
        return None
    stale = _stale_opening_parent(cfg, now.date().isoformat(), committed)
    if stale is not None:
        return stale
    kwargs = cfg.signal_kwargs(price_source="tw_mis", asof_date=now.isoformat(timespec="microseconds"),
        ensure_previous_signal=False, write=True, publish_latest=True, defer_rich_artifacts=True)
    # CPU-only preparation/source reads stay outside the serialized model lock.
    prefetched = prefetch_live_signal_prices(**kwargs)
    requested = time.perf_counter()
    admission_timing = {}
    with _MODEL_INFERENCE_LOCK.claim(owner="revision:" + cfg.market, priority=2, timing=admission_timing):
        acquired = time.perf_counter()
        latest = _latest_market_signal(cfg)
        if latest is None:
            return None
        previous = latest[1]
        if (str(previous.get("asof_date") or "")[:10] != now.date().isoformat()
                or previous.get("day_trade_signal_update_policy") != SIGNAL_UPDATE_PROGRESSIVE
                or previous.get("simulation_replay")):
            return None
        # Refresh facts after a long model queue, NOT the expensive preparation
        # already done outside the lock. The consumer revalidates the complete
        # current config/checkpoint/panel/universe request before using it.
        if time.perf_counter() - prefetched.quote_finished > .05:
            prefetched = refresh_provisional_opening_prefetch(prefetched)
        key = opening_input_fingerprint(prefetched.request_key, prefetched.snapshot,
                                        session_date=now.date().isoformat())
        if (previous.get("opening_signal_revision") or {}).get("input_fingerprint") == key:
            return None
        # The decision clock is NOW, never the old row's receipt clock.
        observed = datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei"))
        if observed.date() != now.date() or observed.strftime("%H:%M") >= "13:20":
            return None
        kwargs.update(asof_date=observed.isoformat(timespec="microseconds"),
            _prefetched_quote=prefetched, _previous_opening_signal=previous)
        projection = _revision_projection(kwargs, admission_timing)
        gpu_released = time.perf_counter()
    # Carry the accepted source generation to the publication boundary via
    # LiveSignalProjection, but no longer make other modes wait for formatting,
    # file fsync or the per-market head CAS. This worker stays single-flight.
    try:
        result = projection.finish()
    except OpeningSignalParentChanged:
        return None  # another qualified publisher went first; never rewind it
    finished = time.perf_counter()
    latency_record = {"event": "opening_signal_revision",
            "measurement_boundary": "revision_worker_to_immutable_signal_publication_not_fill_or_paint",
            "goal_ms": 1000.0,
            "market": cfg.market, "session_date": now.date().isoformat(),
            "signal_id": result.summary["signal_id"],
            "revision": result.summary.get("opening_signal_revision"),
            "worker_started_at": now.isoformat(timespec="microseconds"),
            "signal_ready_at": result.summary.get("signal_ready_at"),
            "artifact_published_at": (result.summary.get("execution_pointer_written_at")
                                     or result.summary.get("artifact_published_at")),
            "price_receipt_timing": result.summary.get("price_receipt_timing"),
            "price_response_received_at": result.summary.get("price_response_received_at"),
            "input_prepare_ms": round((requested - worker_started) * 1000, 3),
            "model_queue_ms": round((acquired - requested) * 1000, 3),
            **admission_timing,
            "timing_contract": "revision_gpu_lease_then_cpu_publication_v1",
            "locked_refresh_compute_ms": round((gpu_released - acquired) * 1000, 3),
            "cpu_projection_and_publish_ms": round((finished - gpu_released) * 1000, 3),
            "worker_to_publication_ms": round((finished - worker_started) * 1000, 3),
            "opening_input_coverage": {key: result.summary.get(key) for key in (
                "opening_price_active_symbol_count", "opening_price_active_count",
                "opening_no_print_active_count", "opening_provisional_reference_active_count",
                "opening_input_resolved_count", "opening_coverage_denominator_contract")},
            "live_latency": result.summary.get("live_latency"),
            "recorded_at": datetime.now(ZoneInfo(cfg.timezone or "Asia/Taipei")).isoformat(timespec="microseconds")}
    _record_opening_signal_latency(latency_record)
    return result


def _drain_opening_revision_jobs(now: datetime) -> None:
    """Finish reports after cutoff/source errors without starting more trading.

    The immutable pointer may already be durable when its worker returns at
    13:20. Draining only inside the acquisition window leaked that result and
    left its canonical deferred artifacts undelivered until the next session.
    """
    for market, job in list(bot._opening_revision_jobs.items()):
        if not job.done():
            continue
        bot._opening_revision_jobs.pop(market, None)
        if job.cancelled():
            bot._opening_revision_seen.pop(market, None)
            bot._opening_revision_retry[market] = time.monotonic() + 1.
            continue
        try:
            result = job.result()
        except TWPublicSourceUpdatePending as exc:
            # Remember only the contended source, never a result. All modes
            # share one cheap lock observation per wake; the real source lease
            # and current parent are still revalidated by the original worker.
            seen = bot._opening_revision_seen.pop(market, None)
            if seen is not None:
                bot._opening_revision_waits[market] = (seen[:2], "source_writer", exc.lock_path, None)
                print(f"[revision] market={market} status=waiting_source reason=writer", flush=True)
            continue
        except Exception as exc:
            bot._opening_revision_seen.pop(market, None)
            bot._opening_revision_retry[market] = time.monotonic() + 1.
            _log_exception(f"opening_signal_revision:{market}", exc)
        else:
            if isinstance(result, _OpeningParentWait):
                seen = bot._opening_revision_seen.pop(market, None)
                if seen is not None:
                    bot._opening_revision_waits[market] = (seen[:2], "prior_execution_head", result.path, result.generation)
                continue
            if result is not None:
                cfg = _resolve_market(market)
                session = str(result.summary.get("asof_date") or now.date().isoformat())[:10]
                _enqueue_scheduled_results([(cfg, result, f"{session}:{market}:revision")], [])


def _opening_revision_initial_work_pending() -> bool:
    """Prioritize runnable initial inference, not an unrelated source wait.

    The general interactive gate deliberately reserves the first 15 seconds.
    Reusing it here would freeze healthy progressive cohorts whenever ANY
    other mode was retrying. Only real initial inference or successfully
    prepared inputs awaiting dispatch should take precedence over revisions.
    """
    if (bot._opening_attempt_started_monotonic is not None
            and bot._opening_attempt_stage == "inference"):
        return True
    for job in bot._scheduled_input_jobs.values():
        task = job["task"]
        if not task.done() or task.cancelled():
            continue
        try:
            prepared = task.result()
        except Exception:
            continue  # Its ordinary scheduled owner still records/retries it.
        if prepared[1] is None:
            return True
    return False


@tasks.loop(seconds=0.05)
async def progressive_opening_signal() -> None:
    """Single flight per mode; coalesce arrivals instead of queuing 100 models.

    Source receipt stat is only a cheap wake hint. The actual model input key,
    full official universe, checkpoint/source and execution gates remain with
    the canonical owners. Initial signals get priority over follow-up work.
    """
    from stockagent.live.market_config import SIGNAL_UPDATE_PROGRESSIVE
    from stockagent.live.opening_signal_revision import opening_source_revision
    from stockagent.live.quote_provider import _tw_mis_opening_receipt_path

    now = datetime.now(ZoneInfo("Asia/Taipei"))
    _drain_opening_revision_jobs(now)
    if not "09:00" <= now.strftime("%H:%M") < "13:20":
        bot._opening_revision_waits.clear()
        return
    if _opening_revision_initial_work_pending():
        return
    # No calendar, receipt decoding or queueing on behalf of a worker that
    # cannot run. Never mark a skipped generation seen. On an unlock, changed
    # pointer, new configuration or uncertain observation, retry natively.
    configs = []
    observed_writers = {}
    session = now.date().isoformat()
    for market in _scheduled_markets():
        if (market in bot._opening_revision_jobs
                or time.monotonic() < bot._opening_revision_retry.get(market, 0.)):
            continue
        cfg = _resolve_market(market)
        if (not cfg.day_trade_simulation_enabled
                or cfg.day_trade_signal_update_policy != SIGNAL_UPDATE_PROGRESSIVE):
            continue
        wait = bot._opening_revision_waits.get(market)
        if wait is not None:
            key, reason, path, generation = wait
            if key == (session, repr(cfg)):
                if reason == "source_writer":
                    if path not in observed_writers:
                        observed_writers[path] = _opening_writer_active(path)
                    if observed_writers[path] is True:
                        continue
                elif _opening_parent_generation(path) == generation:
                    continue
            bot._opening_revision_waits.pop(market, None)
        if _scheduled_market_session_day(cfg, now)[0]:
            configs.append(cfg)
    if not configs:
        return
    try:
        source_signature = opening_source_revision(
            _tw_mis_opening_receipt_path(now.date().isoformat()), session_date=now.date().isoformat())
    except (OSError, ValueError, TypeError, OverflowError) as exc:
        # Do not mark this generation seen or replace a valid signal. A partial
        # independent repair/atomic source replacement remains retryable.
        _log_exception("opening_signal_revision:source_observation", exc)
        return
    for cfg in configs:
        market = cfg.market
        job = bot._opening_revision_jobs.get(market)
        if job is not None:
            continue
        signature = (now.date().isoformat(), repr(cfg), source_signature)
        if (bot._opening_revision_seen.get(market) == signature
                or time.monotonic() < bot._opening_revision_retry.get(market, 0.)):
            continue
        # At most one uncancellable thread per mode. A newer source generation
        # is seen on the next poll, including arrivals DURING a running model.
        bot._opening_revision_seen[market] = signature
        bot._opening_revision_jobs[market] = asyncio.create_task(asyncio.to_thread(_refresh_opening_revision_sync, cfg))


@tasks.loop(seconds=0.1)
async def scheduled_signal() -> None:
    # Compute and publish every due strategy before doing any Discord network
    # I/O.  The strategy ledger is the primary output; chat is an asynchronous
    # observer and must never serialize the three 09:00 models.
    deliveries: list[tuple[LiveMarketConfig, LiveSignalResult, str]] = []
    error_messages: list[str] = []
    due: list[tuple[LiveMarketConfig, datetime, str, bool]] = []
    projections = []
    scheduled_markets = list(_scheduled_markets())
    readiness = _preopen_readiness_payload() if scheduled_markets else {}
    scheduled_configs: list[LiveMarketConfig] = []
    pending = False
    scheduled_markets.sort(
        key=lambda market: (
            0
            if bool(
                getattr(_resolve_market(market), "day_trade_simulation_enabled", False)
                or getattr(_resolve_market(market), "overnight_simulation_enabled", False)
            )
            else 1,
            -_preopen_market_symbol_count(_resolve_market(market), readiness=readiness),
            market,
        )
    )
    for market in scheduled_markets:
        cfg = _resolve_market(market)
        scheduled_configs.append(cfg)
        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        session_open, _session_reason = _scheduled_market_session_day(cfg, now)
        if not session_open:
            # Defense in depth: no future change to schedule-key construction
            # may reach refresh, Snapshot, inference, or simulation on a
            # closed/unknown session.
            continue
        key = _scheduled_signal_key(cfg, now)
        if key is None:
            continue
        if key in bot._last_scheduled_keys:
            continue
        pending = True
        day_trade_simulation = bool(
            getattr(cfg, "day_trade_simulation_enabled", False)
        )
        overnight_simulation = bool(
            getattr(cfg, "overnight_simulation_enabled", False)
        )
        latency_critical_simulation = day_trade_simulation or overnight_simulation
        if day_trade_simulation:
            execution_state = _day_trade_schedule_state(
                cfg, now.date().isoformat()
            )
            if execution_state == "blocked_open_position":
                continue
            if execution_state == "pending_confirmation":
                continue
        else:
            execution_state = (
                "completed"
                if _market_has_generated_signal_for_session(
                    cfg, now.date().isoformat()
                )
                else "retry"
            )
        if execution_state == "completed":
            bot._last_scheduled_keys.add(key)
            bot._scheduled_activation_waits.pop(market, None)
            bot._scheduled_writer_waits.pop(market, None)
            _clear_signal_retry(
                bot._scheduled_retry_after,
                bot._scheduled_failure_counts,
                key,
            )
            bot._scheduled_error_notice_keys.discard(key)
            print(
                f"[scheduled] market={market} status=already_recorded_after_restart "
                f"session={now.date().isoformat()}",
                flush=True,
            )
            continue
        if day_trade_simulation and _opening_activation_waiting(cfg, key):
            continue
        if day_trade_simulation and _NATIVE_CUDA_RETRY.waiting(getattr(cfg, "device", None)):
            continue
        if not _scheduled_retry_allowed(bot._scheduled_retry_after, key):
            continue
        due.append((cfg, now, key, _scheduled_signal_requires_preopen_catch_up(cfg, now)))

    _set_scheduler_poll_seconds(
        scheduled_signal,
        _scheduler_poll_seconds(scheduled_configs, pending=pending or bool(bot._scheduled_input_jobs)),
    )
    poll_due, preparations = _scheduled_input_poll_jobs(due)
    async for (cfg, now, key, catch_up), prepared_inputs in _scheduled_inputs_ready_order(
            poll_due, preparations, poll_timeout=0.05, cancel_pending=False):
        bot._scheduled_input_jobs.pop(cfg.market, None)
        market = cfg.market
        day_trade_simulation = bool(cfg.day_trade_simulation_enabled)
        latency_critical_simulation = bool(day_trade_simulation or cfg.overnight_simulation_enabled)
        attempt_timing: dict[str, Any] = {}
        result: LiveSignalResult | None = None
        attempt_error: BaseException | None = None
        projection_pending = False
        if day_trade_simulation:
            attempt_started = time.monotonic()
            dispatched_at = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
            gate = _opening_gate_at(cfg, now.date().isoformat())
            first_observed = bot._opening_first_observed_at.setdefault(key, now)
            attempt_timing.update(
                {
                    "scheduler_observed_at": now.isoformat(
                        timespec="microseconds"
                    ),
                    "attempt_started_at": dispatched_at.isoformat(timespec="microseconds"),
                    "scheduler_wake_ms": round(
                        (first_observed - gate).total_seconds() * 1000.0,
                        3,
                    ),
                    "first_scheduler_observed_at": first_observed.isoformat(timespec="microseconds"),
                    "first_scheduler_observation_recovered": key in bot._opening_restored_clock_keys,
                    "attempt_from_open_ms": round((now - gate).total_seconds() * 1000.0, 3),
                    "preopen_catch_up_ms": 0.0,
                    "mode_dispatch_queue_ms": round(
                        (dispatched_at - now).total_seconds() * 1000.0,
                        3,
                    ),
                }
            )
            bot._opening_attempt_started_monotonic = attempt_started
            bot._opening_attempt_last_progress_monotonic = attempt_started
            bot._opening_attempt_progress_message = "scheduled attempt started"
            bot._opening_attempt_market = market
            bot._opening_attempt_stage = "started"
            bot._opening_attempt_source_operation_id = None
            bot._opening_attempt_hot = _preopen_market_final_armed_for_session(
                cfg, now.date().isoformat()
            )
            notify_systemd(f"STATUS=09:00 opening signal in progress: {market}")
        try:
            if catch_up and prepared_inputs is None:
                attempt_timing["signal_stage"] = "preopen_catch_up"
                if latency_critical_simulation:
                    bot._opening_attempt_stage = "preopen_catch_up"
                # A restart may have missed both the pre-open preparation and
                # the exact scheduled signal minute.  Reuse the complete
                # pre-open contract so same-session eligibility and price
                # limits exist before recording the strategy signal.
                catch_up_started = time.perf_counter()
                try:
                    await asyncio.to_thread(_prewarm_market_signal_sync, cfg)
                finally:
                    attempt_timing["preopen_catch_up_ms"] = round(
                        (time.perf_counter() - catch_up_started) * 1000.0,
                        3,
                    )
            attempt_timing["signal_stage"] = "realtime_prepare"
            if latency_critical_simulation:
                bot._opening_attempt_stage = "realtime_prepare"
            prepare_started = time.perf_counter()
            prefetched_quote = None
            if prepared_inputs is None:
                prepared, prepare_error, prepare_ms = await _prepare_scheduled_signal(cfg)
            else:
                prepared, prepare_error, prepare_ms, prefetched_quote, input_timing = prepared_inputs
                attempt_timing.update(input_timing)
                if day_trade_simulation:
                    attempt_timing.update(_scheduled_input_dispatch_timing(
                        input_timing, gate=gate, dispatched_at=dispatched_at,
                        dispatched_monotonic=attempt_started,
                    ))
            attempt_timing["realtime_prepare_ms"] = round(prepare_ms, 3)
            attempt_timing["realtime_prepare_wait_ms"] = round(
                (time.perf_counter() - prepare_started) * 1000.0, 3
            )
            if prepare_error is not None:
                raise prepare_error
            resolved_price_source, prepared_status, _ = prepared
            if latency_critical_simulation:
                bot._opening_attempt_stage = "inference"
            result = await _run_market_signal(
                market=market,
                scheduled=True,
                price_source=resolved_price_source,
                prepared_status=prepared_status,
                progress_label=f"scheduled:{market}",
                _timing_sink=attempt_timing,
                _defer_rich_artifacts=latency_critical_simulation,
                # Provider I/O is independent of model compute. Reuse the
                # canonical fingerprinted/age-checked prefetch boundary so a
                # slow source never holds the global inference mutex.
                _prefetch_prices=day_trade_simulation,
                _prefetched_quote=prefetched_quote,
                _defer_cpu_projection=day_trade_simulation,
            )
            if isinstance(result, LiveSignalProjection):
                stage = {"market": market, "phase": "cpu_projection",
                    "started_monotonic": attempt_started,
                    "last_progress_monotonic": time.monotonic(),
                    "last_progress": "GPU outputs materialized; CPU projection",
                    "hot": bot._opening_attempt_hot}
                bot._opening_input_stages[market] = stage
                task = asyncio.create_task(_finish_scheduled_cpu_projection(
                    cfg, now, key, result, attempt_timing, stage, error_messages))
                projections.append((cfg, key, task))
                projection_pending, result = True, None
        except (TWPublicSourceUpdatePending, TWOpeningInputCoveragePending, TWTradingUniversePending) as exc:
            attempt_error = exc
            if day_trade_simulation and isinstance(exc, TWPublicSourceUpdatePending):
                bot._scheduled_writer_waits[market] = (key, exc.lock_path)
            retry_delay = _mark_signal_retry(
                bot._scheduled_retry_after,
                bot._scheduled_failure_counts,
                key,
                day_trade=latency_critical_simulation,
            )
            # Preserve the failed attempt receipt and retry clock; expected
            # source waits are not a fatal traceback or a successful signal.
            print(
                f"[scheduled] market={market} status=waiting_source "
                f"delay_seconds={retry_delay:.3f} error={type(exc).__name__}",
                flush=True,
            )
            continue
        except BotUserError as exc:
            attempt_error = exc
            if not isinstance(exc, MarketClosedError):
                if day_trade_simulation and isinstance(exc, _OpeningActivationRetry):
                    bot._scheduled_activation_waits[market] = (key, exc.command)
                retry_delay = _mark_signal_retry(
                    bot._scheduled_retry_after,
                    bot._scheduled_failure_counts,
                    key,
                    day_trade=latency_critical_simulation,
                )
                if key not in bot._scheduled_error_notice_keys:
                    error_messages.append(str(exc))
                    bot._scheduled_error_notice_keys.add(key)
                print(
                    f"[scheduled] market={market} status=retry "
                    f"delay_seconds={retry_delay:.3f} error={type(exc).__name__}",
                    flush=True,
                )
            continue
        except Exception as exc:
            attempt_error = exc
            if day_trade_simulation:
                _NATIVE_CUDA_RETRY.failed(getattr(cfg, "device", None), exc, market)
            _log_exception(f"scheduled_signal:{market}", exc)
            retry_delay = _mark_signal_retry(
                bot._scheduled_retry_after,
                bot._scheduled_failure_counts,
                key,
                day_trade=latency_critical_simulation,
            )
            if key not in bot._scheduled_error_notice_keys:
                error_messages.append(
                    f"`{market}` scheduled signal failed: `{type(exc).__name__}`"
                )
                bot._scheduled_error_notice_keys.add(key)
            print(
                f"[scheduled] market={market} status=retry "
                f"delay_seconds={retry_delay:.3f} error={type(exc).__name__}",
                flush=True,
            )
            continue
        finally:
            if day_trade_simulation and not projection_pending:
                attempt_timing["attempt_finished_at"] = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key)).isoformat(timespec="microseconds")
                attempt_timing["attempt_elapsed_ms"] = round((time.monotonic() - attempt_started) * 1000.0, 3)
                attempt_timing["last_progress"] = bot._opening_attempt_progress_message
                _record_opening_signal_latency(
                    _opening_signal_latency_record(
                        cfg=cfg,
                        session_date=now.date().isoformat(),
                        schedule_key=key,
                        timing=attempt_timing,
                        result=result,
                        error=attempt_error,
                    )
                )
            if day_trade_simulation:
                bot._opening_attempt_started_monotonic = None
                bot._opening_attempt_last_progress_monotonic = None
                bot._opening_attempt_progress_message = None
                bot._opening_attempt_market = None
                bot._opening_attempt_hot = False
                bot._opening_attempt_stage = None
                bot._opening_attempt_source_operation_id = None
        if projection_pending:
            continue
        if result is None:
            # Both exception branches continue above.  Keep this assertion as
            # a fail-closed guard if that control flow is changed later.
            raise RuntimeError("scheduled signal returned no result")
        if day_trade_simulation:
            bot._scheduled_retry_after[key] = (
                time.monotonic() + _day_trade_confirmation_delay_seconds()
            )
            print(
                f"[scheduled] market={market} status=awaiting_engine_confirmation "
                f"session={now.date().isoformat()}",
                flush=True,
            )
        else:
            bot._last_scheduled_keys.add(key)
            _clear_signal_retry(
                bot._scheduled_retry_after,
                bot._scheduled_failure_counts,
                key,
            )
        bot._scheduled_error_notice_keys.discard(key)
        deliveries.append((cfg, result, key))

    # Futures start as soon as a forward leaves its single GPU owner. Await in
    # dispatch order for chat/error delivery only; each native signal pointer
    # is already durable independently. The next revision cannot overtake this
    # scheduled batch (including a slow/failed CPU projection).
    for cfg, key, task in projections:
        result = await asyncio.shield(task)
        if result is not None:
            deliveries.append((cfg, result, key))

    if not deliveries and not error_messages:
        return
    _enqueue_scheduled_results(deliveries, error_messages)


async def _finish_scheduled_cpu_projection(cfg, now, key, projection, timing, stage, error_messages):
    """Own this mode's CPU work/watchdog/receipt, not another mode's progress."""
    result, error = None, None
    try:
        result = await asyncio.shield(asyncio.wrap_future(_SIGNAL_CPU_PROJECTIONS.submit(projection.finish)))
        bot._scheduled_retry_after[key] = time.monotonic() + _day_trade_confirmation_delay_seconds()
        bot._scheduled_error_notice_keys.discard(key)
        return result
    except Exception as exc:
        error = exc
        _mark_signal_retry(bot._scheduled_retry_after, bot._scheduled_failure_counts,
                           key, day_trade=True)
        if key not in bot._scheduled_error_notice_keys:
            error_messages.append(f"`{cfg.market}` scheduled signal failed: `{type(exc).__name__}`")
            bot._scheduled_error_notice_keys.add(key)
        _log_exception(f"scheduled_signal:cpu_projection:{cfg.market}", exc)
        return None
    finally:
        timing["attempt_finished_at"] = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key)).isoformat(timespec="microseconds")
        timing["attempt_elapsed_ms"] = round((time.monotonic() - stage["started_monotonic"]) * 1000, 3)
        timing["last_progress"] = stage.get("last_progress")
        try:
            _record_opening_signal_latency(_opening_signal_latency_record(
                cfg=cfg, session_date=now.date().isoformat(), schedule_key=key,
                timing=timing, result=result, error=error))
        finally:
            if bot._opening_input_stages.get(cfg.market) is stage:
                bot._opening_input_stages.pop(cfg.market, None)


def _enqueue_scheduled_results(deliveries, error_messages):
    """Keep canonical reports/chat ordered without blocking opening retries."""
    previous = bot._scheduled_delivery_task

    async def deliver():
        if previous is not None:
            try:
                await asyncio.shield(previous)
            except Exception as exc:
                _log_exception("scheduled_signal:previous_delivery", exc)
        await _deliver_scheduled_results(deliveries, error_messages)

    task = asyncio.create_task(deliver())
    bot._scheduled_delivery_task = task

    def finished(done):
        if bot._scheduled_delivery_task is done:
            bot._scheduled_delivery_task = None
        if not done.cancelled() and done.exception() is not None:
            _log_exception("scheduled_signal:delivery_worker", done.exception())

    task.add_done_callback(finished)


async def _deliver_scheduled_results(deliveries, error_messages):
    # All due execution contracts are already atomically visible. Do not make
    # model N+1 wait for model N's Parquet/Markdown/explanation report writes.
    for cfg, result, _key in deliveries:
        try:
            await asyncio.to_thread(finalize_live_signal_artifacts, result)
        except Exception as exc:
            _log_exception(f"scheduled_signal:artifact_completion:{cfg.market}", exc)
    channel = await _scheduled_broadcast_channel()
    if channel is not None:
        for message in error_messages:
            try:
                await channel.send(message)
            except Exception as exc:
                _log_exception("scheduled_signal:error_notification", exc)
    for cfg, result, _key in deliveries:
        if int((result.summary.get("opening_signal_revision") or {}).get("index") or 0) > 0:
            # The website/engine consume every revision. Do not spam Discord
            # REST or let notifications become another market-data dependency.
            continue
        try:
            result = await asyncio.to_thread(
                _enrich_signal_performance_for_discord,
                cfg,
                result,
                max_rows=0,
            )
            if _signal_sanity_issues(cfg, result.summary):
                result.message = _prepend_sanity_notice(
                    result.message,
                    cfg,
                    result.summary,
                )
            if channel is not None:
                await channel.send(
                    result.message,
                    view=SignalReviewView(
                        signal_id=str(result.summary.get("signal_id")),
                        market=str(result.summary.get("market") or cfg.market),
                    ),
                )
            await _send_subscription_notifications(cfg, result)
            if channel is not None:
                for pages in _scheduled_detail_page_groups(cfg, result):
                    await _send_channel_pages(channel, pages)
        except Exception as exc:
            # Notification/rendering failures occur after the atomic execution
            # pointer was published and must never kill the scheduler task.
            _log_exception(f"scheduled_signal:post_publish:{cfg.market}", exc)


@tasks.loop(minutes=1)
async def daily_summary() -> None:
    if not _public_broadcasts_enabled() or bot.channel_id is None:
        return
    channel = bot.get_channel(bot.channel_id) or await bot.fetch_channel(bot.channel_id)
    for market in _scheduled_markets():
        cfg = _resolve_market(market)
        summary_time = _market_summary_time(cfg)
        if not summary_time:
            continue
        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        session_open, _session_reason = _scheduled_market_session_day(cfg, now)
        if not session_open:
            continue
        if now.strftime("%H:%M") != summary_time:
            continue
        today = now.strftime("%Y-%m-%d")
        key = f"{today}:{market}"
        if key in bot._last_daily_summary_keys:
            continue
        if not _scheduled_retry_allowed(bot._daily_summary_retry_after, key):
            continue
        try:
            message = await asyncio.to_thread(_daily_summary_message, cfg)
            await channel.send(message[:1900])
            bot._last_daily_summary_keys.add(key)
            _clear_scheduled_retry(bot._daily_summary_retry_after, key)
        except MarketUnsupportedError as exc:
            await channel.send(str(exc))
            _mark_scheduled_retry(bot._daily_summary_retry_after, key)
            continue
        except Exception as exc:
            _log_exception(f"daily_summary:{market}", exc)
            await channel.send(f"`{market}` daily summary failed: `{type(exc).__name__}`")
            _mark_scheduled_retry(bot._daily_summary_retry_after, key)


@tasks.loop(minutes=1)
async def artifact_backfill() -> None:
    if _opening_critical_work_pending():
        print(
            "[artifact-backfill] deferred: opening-critical day-trade work pending",
            flush=True,
        )
        return
    if _interactive_signal_work_pending():
        print(
            "[artifact-backfill] deferred: interactive signal work pending",
            flush=True,
        )
        return
    if await asyncio.to_thread(_tw_public_refresh_in_progress):
        print(
            "[artifact-backfill] deferred: canonical TW public refresh in progress",
            flush=True,
        )
        return
    markets = _artifact_maintenance_markets()
    # The user-facing latest-close cache is a separate, bounded product from
    # full fold history. Populate every paper mode first so one long historical
    # inference cannot keep the other Discord commands waiting.
    for market in markets:
        cfg = _resolve_market(market)
        if not bool(getattr(cfg, "day_trade_simulation_enabled", False)):
            continue
        if _interactive_signal_work_pending():
            return
        if await asyncio.to_thread(_tw_public_refresh_in_progress):
            return
        try:
            result = await asyncio.to_thread(
                _run_completed_session_signal_cache_sync,
                cfg,
                reconcile_gateway_cache_status=True,
            )
            if result is not None:
                print(
                    f"[postclose-cache] market={market} "
                    f"signal={result.summary.get('signal_id')} "
                    f"panel={result.summary.get('panel_date')}",
                    flush=True,
                )
        except TWPublicSourceUpdatePending as exc:
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=datetime.now(
                    ZoneInfo(cfg.timezone or bot.tz.key)
                ).date().isoformat(),
                phase="cache",
                status="waiting_source",
                details=exc.details,
            )
        except Exception as exc:
            await asyncio.to_thread(
                _write_postclose_fast_cache_status_best_effort,
                cfg,
                session_date=datetime.now(
                    ZoneInfo(cfg.timezone or bot.tz.key)
                ).date().isoformat(),
                phase="cache",
                status="failed",
                error=exc,
                details={"reason": "official_completed_session_cache_failed"},
            )
            _log_exception(f"postclose_signal_cache:{market}", exc)
            print(
                f"[postclose-cache] market={market} status=failed "
                f"error={type(exc).__name__}: {exc}",
                flush=True,
            )

    channel = None
    if bot.channel_id is not None and _public_broadcasts_enabled():
        try:
            channel = bot.get_channel(bot.channel_id) or await bot.fetch_channel(bot.channel_id)
        except Exception:
            channel = None
    for market in markets:
        cfg = _resolve_market(market)
        now = datetime.now(ZoneInfo(cfg.timezone or bot.tz.key))
        # Computing the key resolves runtime freshness, which may scan thousands
        # of parquet files.  Keep that blocking filesystem work off Discord's
        # event loop so Gateway heartbeats cannot be starved by maintenance.
        key = await asyncio.to_thread(_artifact_backfill_key, cfg, now)
        if key is None:
            continue
        if not _market_has_model(cfg):
            continue
        if key in bot._last_artifact_backfill_keys:
            continue
        if not _artifact_backfill_retry_allowed(key):
            await asyncio.to_thread(
                _reconcile_artifact_backfill_if_current,
                cfg,
                key=key,
                market=market,
            )
            continue
        job = _begin_artifact_backfill(key, market)
        try:
            result = await asyncio.to_thread(_run_artifact_backfill_sync, cfg)
            bot._last_artifact_backfill_keys.add(key)
            _finish_artifact_backfill(key, market, status="ready")
            if result is not None:
                print(
                    f"[artifact-backfill] {market} signal={result.summary.get('signal_id')} "
                    f"panel={result.summary.get('panel_date')} output={result.output_dir}",
                    flush=True,
                )
        except TWPublicSourceUpdatePending as exc:
            waiting_job = _finish_artifact_backfill(
                key, market, status="waiting_source", exc=exc,
            )
            print(
                f"[artifact-backfill] market={market} status=waiting_source "
                f"next_retry_at={waiting_job.get('next_retry_at')} "
                f"reason={exc.details.get('reason')}", flush=True,
            )
        except BotUserError as exc:
            failed_job = _finish_artifact_backfill(
                key,
                market,
                status="failed",
                exc=exc,
            )
            _log_exception(f"artifact_backfill:{market}", exc)
            if (
                channel is not None
                and not isinstance(exc, MarketClosedError)
                and int(job.get("attempt") or 1) == 1
            ):
                await channel.send(f"`{market}` artifact backfill failed: {exc}")
            print(
                f"[artifact-backfill] market={market} status=failed "
                f"attempt={failed_job.get('attempt')} "
                f"next_retry_at={failed_job.get('next_retry_at')} "
                f"error={type(exc).__name__}",
                flush=True,
            )
        except Exception as exc:
            failed_job = _finish_artifact_backfill(
                key,
                market,
                status="failed",
                exc=exc,
            )
            _log_exception(f"artifact_backfill:{market}", exc)
            if channel is not None and int(job.get("attempt") or 1) == 1:
                await channel.send(f"`{market}` artifact backfill failed: `{type(exc).__name__}`")
            print(
                f"[artifact-backfill] market={market} status=failed "
                f"attempt={failed_job.get('attempt')} "
                f"next_retry_at={failed_job.get('next_retry_at')} "
                f"error={type(exc).__name__}",
                flush=True,
            )


async def _scheduled_broadcast_channel() -> Any | None:
    if bot.channel_id is None or not _public_broadcasts_enabled():
        return None
    try:
        return bot.get_channel(bot.channel_id) or await bot.fetch_channel(bot.channel_id)
    except Exception as exc:
        # Discord delivery must not delay or cancel the strategy ledger.
        _log_exception("scheduled_signal:broadcast_channel", exc)
        return None


@preopen_prepare.before_loop
async def before_preopen_prepare() -> None:
    await bot.wait_until_ready()


@scheduled_signal.before_loop
async def before_scheduled_signal() -> None:
    # discord.ext tasks keep the phase established by their first iteration.
    # Align that phase to the wall-clock second so the 09:00 gate does not pay
    # an arbitrary 0-999 ms service-start offset.
    delay = 1.0 - (time.time() % 1.0)
    if delay < 0.999:
        await asyncio.sleep(delay)


@daily_summary.before_loop
async def before_daily_summary() -> None:
    await bot.wait_until_ready()


@artifact_backfill.before_loop
async def before_artifact_backfill() -> None:
    await bot.wait_until_ready()


@model_auto_deployment.before_loop
async def before_model_auto_deployment() -> None:
    await bot.wait_until_ready()


@signal_now_job_resumer.before_loop
async def before_signal_now_job_resumer() -> None:
    await bot.wait_until_ready()


RELOAD_CHILD_ENV = "STOCKAGENT_DISCORD_BOT_CHILD"
WATCH_ROOTS_DEFAULT = (
    "services/discord_bot",
    "stockagent/live",
    "stockagent/models",
    "stockagent/training/trainer.py",
    "configs/markets",
    "scripts/live_signal.py",
)
WATCH_EXTENSIONS = {".py", ".yaml", ".yml"}
WATCH_FILENAMES = {".env"}
WATCH_SKIP_DIRS = {"__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache", "node_modules"}


def _watch_delay_seconds() -> float:
    raw = _env("STOCKAGENT_BOT_RESTART_DELAY_SECONDS", "0") or "0"
    return max(0.0, float(raw))


def _watch_crash_delay_seconds() -> float:
    raw = _env("STOCKAGENT_BOT_CRASH_RESTART_DELAY_SECONDS", "10") or "10"
    return max(0.0, float(raw))


def _watch_poll_seconds() -> float:
    raw = _env("STOCKAGENT_BOT_RELOAD_POLL_SECONDS", "0.2") or "0.2"
    return max(0.05, float(raw))


def _watch_roots() -> list[Path]:
    raw = _env("STOCKAGENT_BOT_WATCH_PATHS")
    items = [item.strip() for item in raw.split(",") if item.strip()] if raw else list(WATCH_ROOTS_DEFAULT)
    roots: list[Path] = []
    for item in items:
        path = Path(item)
        roots.append(path if path.is_absolute() else ROOT / path)
    return roots


def _watch_file_included(path: Path) -> bool:
    return path.suffix in WATCH_EXTENSIONS or path.name in WATCH_FILENAMES


def _iter_watch_files() -> list[Path]:
    files: list[Path] = []
    seen: set[Path] = set()
    for root in _watch_roots():
        if root.is_file():
            candidates = [root]
        elif root.is_dir():
            candidates = []
            for path in root.rglob("*"):
                if any(part in WATCH_SKIP_DIRS for part in path.parts):
                    continue
                if path.is_file():
                    candidates.append(path)
        else:
            candidates = []
        for path in candidates:
            try:
                resolved = path.resolve()
            except Exception:
                resolved = path
            if resolved in seen or not _watch_file_included(path):
                continue
            seen.add(resolved)
            files.append(path)
    return sorted(files)


def _watch_snapshot() -> dict[str, tuple[int, int]]:
    snapshot: dict[str, tuple[int, int]] = {}
    for path in _iter_watch_files():
        try:
            stat = path.stat()
        except FileNotFoundError:
            continue
        snapshot[str(path)] = (int(stat.st_mtime_ns), int(stat.st_size))
    return snapshot


def _changed_watch_files(
    before: dict[str, tuple[int, int]],
    after: dict[str, tuple[int, int]],
) -> list[str]:
    changed: list[str] = []
    for path, state in after.items():
        if before.get(path) != state:
            changed.append(path)
    for path in before:
        if path not in after:
            changed.append(path)
    return sorted(changed)


def _start_bot_child() -> subprocess.Popen:
    env = os.environ.copy()
    env[RELOAD_CHILD_ENV] = "1"
    env.setdefault("PYTHONUNBUFFERED", "1")
    command = [sys.executable, str(Path(__file__).resolve())]
    print(f"[bot-reload] starting child: {' '.join(command)}", flush=True)
    return subprocess.Popen(command, cwd=str(ROOT), env=env)


def _stop_bot_child(process: subprocess.Popen, *, timeout: float = 15.0) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=timeout)
        return
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5.0)


def run_with_reloader() -> None:
    delay = _watch_delay_seconds()
    crash_delay = _watch_crash_delay_seconds()
    poll = _watch_poll_seconds()
    stop_requested = False
    child = _start_bot_child()
    snapshot = _watch_snapshot()
    pending_deadline: float | None = None
    pending_changes: set[str] = set()

    def request_stop(signum, frame) -> None:
        del signum, frame
        nonlocal stop_requested
        stop_requested = True

    previous_sigint = signal_module.getsignal(signal_module.SIGINT)
    previous_sigterm = signal_module.getsignal(signal_module.SIGTERM)
    signal_module.signal(signal_module.SIGINT, request_stop)
    signal_module.signal(signal_module.SIGTERM, request_stop)
    print(
        "[bot-reload] enabled "
        f"delay={delay:.2f}s crash_delay={crash_delay:.1f}s poll={poll:.2f}s "
        f"paths={', '.join(str(path) for path in _watch_roots())}",
        flush=True,
    )
    try:
        while not stop_requested:
            exit_code = child.poll()
            if exit_code is not None:
                print(f"[bot-reload] child exited code={exit_code}; restarting in {crash_delay:.1f}s", flush=True)
                time.sleep(crash_delay)
                if stop_requested:
                    break
                child = _start_bot_child()
                snapshot = _watch_snapshot()
                pending_deadline = None
                pending_changes.clear()
                continue

            new_snapshot = _watch_snapshot()
            changed = _changed_watch_files(snapshot, new_snapshot)
            if changed:
                snapshot = new_snapshot
                pending_changes.update(changed)
                pending_deadline = time.monotonic() + delay
                preview = ", ".join(Path(path).name for path in sorted(pending_changes)[:5])
                if len(pending_changes) > 5:
                    preview += f", +{len(pending_changes) - 5} more"
                if delay <= 0.0:
                    print(f"[bot-reload] file update detected: {preview}; restarting now", flush=True)
                else:
                    print(f"[bot-reload] file update detected: {preview}; restart in {delay:.2f}s", flush=True)

            if pending_deadline is not None and time.monotonic() >= pending_deadline:
                print("[bot-reload] restarting child after file updates", flush=True)
                _stop_bot_child(child)
                child = _start_bot_child()
                snapshot = _watch_snapshot()
                pending_deadline = None
                pending_changes.clear()

            time.sleep(poll)
    finally:
        _stop_bot_child(child)
        signal_module.signal(signal_module.SIGINT, previous_sigint)
        signal_module.signal(signal_module.SIGTERM, previous_sigterm)


def main() -> None:
    token = _env("DISCORD_BOT_TOKEN")
    if not token:
        raise SystemExit("DISCORD_BOT_TOKEN is required")
    bot.run(token)


if __name__ == "__main__":
    if _env_bool("STOCKAGENT_BOT_RELOAD", True) and os.environ.get(RELOAD_CHILD_ENV) != "1":
        run_with_reloader()
    else:
        main()
