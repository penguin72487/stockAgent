#!/usr/bin/env python3
"""Receipt the final 09:00 TW day-trade paper-simulation readiness gate."""

from __future__ import annotations

import argparse
from datetime import datetime, time as datetime_time, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.config import load_config  # noqa: E402
from downloader.download_tw_public_data import DEFAULT_DATASETS  # noqa: E402
from stockagent.data.tw_public_source_receipts import event_monitor_age_seconds, event_monitor_errors  # noqa: E402
from stockagent.live.market_config import load_market_configs  # noqa: E402
from stockagent.live.market_status import verified_tw_stock_session_day  # noqa: E402
from stockagent.live.opening_execution_latency import execution_quantities  # noqa: E402
from stockagent.live.opening_readiness import opening_transport_proven  # noqa: E402


TAIPEI = ZoneInfo("Asia/Taipei")
REQUIRED_SERVICES = (
    "stockagent-discord-bot.service",
    "stockagent-tw-day-trade-simulation.service",
)
EVENT_MONITOR_SERVICE = "stockagent-tw-public-source-events.service"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--public-receipt",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/0830/latest.json"),
    )
    parser.add_argument(
        "--model-receipt",
        type=Path,
        default=Path("artifacts/discord_bot/preopen_readiness.json"),
    )
    parser.add_argument(
        "--simulation-receipt",
        type=Path,
        default=Path("artifacts/live/tw_day_trade_simulation/preopen_readiness.json"),
    )
    parser.add_argument(
        "--event-receipt",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/events/latest.json"),
    )
    parser.add_argument(
        "--engine-status",
        type=Path,
        default=Path("artifacts/live/tw_day_trade_simulation/status.json"),
    )
    parser.add_argument(
        "--engine-sync",
        type=Path,
        default=Path("artifacts/live/tw_day_trade_simulation/service_sync.json"),
    )
    parser.add_argument(
        "--execution-latency",
        type=Path,
        help="Canonical latency.jsonl; defaults beside the engine-sync receipt.",
    )
    parser.add_argument(
        "--discord-status",
        type=Path,
        default=Path("artifacts/discord_bot/service_status.json"),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/preopen_gate/latest.json"),
    )
    parser.add_argument("--strict-after", default="08:57:00")
    parser.add_argument("--futures-preview-probe", type=Path, metavar="LATEST_JSON",
                        help="Independently receipt the optional 08:45 native producer and actual cut; no broker calls.")
    return parser.parse_args()


def _repo_path(path: Path) -> Path:
    return path if path.is_absolute() else REPO_ROOT / path


def _read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _same_session(value: object, session_date: str) -> bool:
    return str(value or "")[:10] == session_date


def _parse_time(value: object) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=TAIPEI)


def _execution_commit_times(
    rows: Sequence[Mapping[str, Any]], session_date: str,
) -> dict[tuple[str, str], datetime]:
    """Use actual successful ledger commits, never logical paper fill clocks."""
    commits: dict[tuple[str, str], datetime] = {}
    for row in rows:
        if (
            row.get("session_date") != session_date
            or row.get("result") != "registered"
            or row.get("simulation_only") is not True
            or row.get("measurement_boundary")
            != "signal_input_to_simulation_ledger_persisted"
        ):
            continue
        timestamp = _parse_time(row.get("ledger_persisted_at"))
        market = str(row.get("market") or "")
        signal_id = str(row.get("signal_id") or "")
        if (
            timestamp is None or not market or not signal_id
            or timestamp.astimezone(TAIPEI).date().isoformat() != session_date
        ):
            continue
        key = (market, signal_id)
        previous = commits.get(key)
        if previous is None or timestamp < previous:
            commits[key] = timestamp
    return commits


def _target_progress_commit(
    rows: Sequence[Mapping[str, Any]], *, session_date: str, market: str,
    signal_id: str, current: Mapping[str, Any], opening: datetime, observed: datetime,
) -> tuple[datetime | None, str | None]:
    """Use only the executor's fsynced, same-signal target-progress evidence.

    Registration timestamps and economic fill timestamps cannot establish when
    targets actually completed. A later signal revision must not borrow an
    earlier revision's progress, and a replay must not count as live paper.
    """
    candidates: list[tuple[datetime, str]] = []
    for row in rows:
        if (row.get("market") != market or row.get("session_date") != session_date
                or row.get("signal_id") != signal_id):
            continue
        revision = row.get("state_revision")
        try:
            timestamp = datetime.fromisoformat(str(row.get("recorded_at") or ""))
        except ValueError:
            timestamp = None
        if (row.get("contract") != "state_fsync_then_paper_target_progress_v1"
                or row.get("measurement_boundary") != "paper_target_quantities_after_state_commit_not_broker_fill"
                or row.get("clock_basis") != "engine_publication_clock_not_economic_event"
                or row.get("simulation_only") is not True
                or row.get("production_order_possible") is not False
                or row.get("live_execution_eligible") is not True
                or row.get("simulation_replay") is not False
                or not row.get("engine_run_id")
                or type(revision) is not int or revision <= 0
                or timestamp is None or timestamp.tzinfo is None
                or not opening <= timestamp <= observed):
            continue
        try:
            quantities = execution_quantities(row)
        except (KeyError, TypeError, ValueError):
            # An incomplete/corrupt journal row is not evidence of a fill;
            # keep checking other rows instead of crashing the whole gate.
            continue
        if (not quantities["quantity_contract_valid"]
                or quantities["ledger_state_divergence"]
                or not quantities["live_execution_eligible"]
                or quantities["simulation_replay"]
                or quantities["entry_requested_shares"] != current.get("entry_requested_shares")
                or quantities["entry_filled_shares"] != current.get("entry_filled_shares")
                or quantities["entry_unfilled_shares"] != current.get("entry_unfilled_shares")):
            continue
        if quantities["all_target_complete"]:
            candidates.append((timestamp, "all_targets_filled"))
        elif quantities["no_execution_required"]:
            candidates.append((timestamp, "no_execution_required"))
    return min(candidates, default=(None, None), key=lambda item: item[0])


def _service_states() -> dict[str, str]:
    states: dict[str, str] = {}
    for service in (*REQUIRED_SERVICES, EVENT_MONITOR_SERVICE):
        completed = subprocess.run(
            ("systemctl", "is-active", service),
            check=False,
            capture_output=True,
            text=True,
            timeout=3.0,
        )
        states[service] = (completed.stdout or completed.stderr).strip()
    return states


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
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


def _read_synchronized_runtime_receipts(
    engine_path: Path,
    discord_path: Path,
    *,
    timeout_seconds: float = 3.0,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Read one matching engine/Discord revision without racing heartbeats."""

    deadline = time.monotonic() + max(0.0, float(timeout_seconds))
    engine: dict[str, Any] = {}
    discord: dict[str, Any] = {}
    while True:
        engine = _read_json(engine_path)
        discord = _read_json(discord_path)
        if (
            engine.get("engine_run_id")
            and engine.get("engine_run_id") == discord.get("engine_run_id")
            and int(engine.get("state_revision") or 0)
            == int(discord.get("engine_state_revision") or -1)
        ):
            return engine, discord
        if time.monotonic() >= deadline:
            return engine, discord
        time.sleep(0.1)


def evaluate_readiness(
    *,
    observed: datetime,
    strict_after: datetime_time,
    market_names: tuple[str, ...],
    public_receipt: Mapping[str, Any],
    model_receipt: Mapping[str, Any],
    simulation_receipt: Mapping[str, Any],
    service_states: Mapping[str, str],
    event_receipt: Mapping[str, Any] | None = None,
    engine_status_receipt: Mapping[str, Any] | None = None,
    engine_sync_receipt: Mapping[str, Any] | None = None,
    discord_status_receipt: Mapping[str, Any] | None = None,
    model_cache_receipt: Mapping[str, Any] | None = None,
    execution_latency_rows: Sequence[Mapping[str, Any]] = (),
    execution_progress_rows: Sequence[Mapping[str, Any]] = (),
    opening_check_after: datetime_time = datetime_time(9, 0, 15),
    opening_commit_slo_seconds: float = 1.0,
) -> dict[str, Any]:
    session_date = observed.astimezone(TAIPEI).date().isoformat()
    failures: list[str] = []
    acceptance = public_receipt.get("acceptance")
    acceptance = dict(acceptance) if isinstance(acceptance, Mapping) else {}
    public_ready = bool(
        public_receipt.get("status") == "ok"
        and _same_session(public_receipt.get("started_at_taipei"), session_date)
        and acceptance.get("subprocess_ok") is True
        and acceptance.get("live_root_receipt_fresh") is True
        and acceptance.get("live_root_status_ok") is True
        and acceptance.get("live_root_verified") is True
        and acceptance.get("coverage_complete") is True
        and acceptance.get("same_session_eligibility") is True
        and acceptance.get("runtime_materialization_required") is False
        and acceptance.get("runtime_materialized_snapshot") is False
    )
    if not public_ready:
        failures.append("08:30 public-data acceptance receipt is not ready")

    event_monitor: dict[str, Any] | None = None
    if event_receipt is not None:
        event_receipt = event_receipt if isinstance(event_receipt, Mapping) else {}
        age_seconds = event_monitor_age_seconds(event_receipt, observed=observed)
        errors = event_monitor_errors(event_receipt, expected=DEFAULT_DATASETS, observed=observed,
                                      max_age_seconds=120)
        blocking_unapplied = (
            event_receipt.get("blocking_unapplied_event_count")
            if "blocking_unapplied_event_count" in event_receipt
            else event_receipt.get("unapplied_event_count")
        )
        event_ready = not errors
        event_monitor = {
            "ready": event_ready,
            "receipt_errors": errors,
            "status": event_receipt.get("status"),
            "coverage_complete": event_receipt.get("coverage_complete"),
            "registered_dataset_count": event_receipt.get(
                "registered_dataset_count"
            ),
            "observed_dataset_count": event_receipt.get("observed_dataset_count"),
            "failed_probe_count": event_receipt.get("failed_probe_count"),
            "unapplied_event_count": event_receipt.get("unapplied_event_count"),
            "blocking_unapplied_event_count": blocking_unapplied,
            "opening_apply_deferred": event_receipt.get(
                "opening_apply_deferred"
            ),
            "opening_apply_deferred_count": event_receipt.get(
                "opening_apply_deferred_count"
            ),
            "updated_at": event_receipt.get("updated_at_taipei"),
            "heartbeat_age_seconds": age_seconds,
        }
        if not event_ready:
            failures.append(
                f"{len(DEFAULT_DATASETS)}-dataset source-event monitor is not healthy"
            )

    model_rows = model_receipt.get("markets")
    model_rows = dict(model_rows) if isinstance(model_rows, Mapping) else {}
    model_run_id = str(model_receipt.get("run_id") or "")
    cache_receipt = dict(model_cache_receipt or {})
    cache_observed = _parse_time(cache_receipt.get("updated_at"))
    cache_age = ((observed.astimezone(TAIPEI) - cache_observed.astimezone(TAIPEI)).total_seconds()
                 if cache_observed is not None else None)
    cache_epoch = cache_receipt.get("live_panel_cache_epoch")
    cache_owner_observed = bool(
        model_run_id and cache_receipt.get("run_id") == model_run_id
        and type(cache_epoch) is int
        and cache_age is not None and -5.0 <= cache_age <= 10.0
    )
    model_results: dict[str, dict[str, Any]] = {}
    for market in market_names:
        row = model_rows.get(market)
        row = dict(row) if isinstance(row, Mapping) else {}
        final_arm = row.get("final_arm")
        final_arm = dict(final_arm) if isinstance(final_arm, Mapping) else {}
        latency = final_arm.get("live_latency")
        latency = dict(latency) if isinstance(latency, Mapping) else {}
        opening_prewarm = final_arm.get("opening_source_prewarm")
        opening_prewarm = (
            dict(opening_prewarm)
            if isinstance(opening_prewarm, Mapping)
            else {}
        )
        ready = bool(
            row.get("status") == "ready"
            and _same_session(row.get("completed_at"), session_date)
            and final_arm.get("status") == "ready"
            and model_run_id
            and final_arm.get("run_id") == model_run_id
            and _same_session(final_arm.get("completed_at"), session_date)
            and cache_owner_observed
            and type(final_arm.get("panel_cache_epoch")) is int
            and final_arm.get("panel_cache_epoch") == cache_epoch
            and latency.get("panel_cache_hit") is True
            and latency.get("checkpoint_cache_hit") is True
            and latency.get("model_cache_hit") is True
            and latency.get("alignment_cache_hit") is True
            and opening_transport_proven(opening_prewarm)
            and opening_prewarm.get("run_id") == model_run_id
        )
        model_results[market] = {
            "ready": ready,
            "status": row.get("status"),
            "completed_at": row.get("completed_at"),
            "final_arm_status": final_arm.get("status"),
            "run_id": model_run_id or None,
            "final_arm_run_id": final_arm.get("run_id"),
            "final_arm_completed_at": final_arm.get("completed_at"),
            "panel_cache_epoch": final_arm.get("panel_cache_epoch"),
            "observed_cache_epoch": cache_epoch,
            "cache_owner_observed": cache_owner_observed,
            "cache_owner_heartbeat_age_seconds": cache_age,
            "cache_proof": {
                key: latency.get(key)
                for key in (
                    "panel_cache_hit",
                    "checkpoint_cache_hit",
                    "model_cache_hit",
                    "alignment_cache_hit",
                )
            },
            "opening_source_prewarm": {
                "ready": opening_prewarm.get("ready"),
                "run_id": opening_prewarm.get("run_id"),
                "source": opening_prewarm.get("source"),
                "cache_hit": opening_prewarm.get("cache_hit"),
                "proof": opening_prewarm.get("proof"),
            },
            "tw_mis_fallback_prewarm": final_arm.get(
                "tw_mis_fallback_prewarm"
            ),
        }
        if not ready:
            failures.append(f"{market} model final-arm is not ready")

    components = simulation_receipt.get("components")
    components = dict(components) if isinstance(components, Mapping) else {}
    simulation_ready = bool(
        simulation_receipt.get("status") == "ready"
        and simulation_receipt.get("session_date") == session_date
        and all(
            isinstance(components.get(name), Mapping)
            and components[name].get("status") == "ready"
            and _same_session(components[name].get("checked_at"), session_date)
            for name in ("eligibility", "shioaji_quote")
        )
    )
    if not simulation_ready:
        failures.append("simulation eligibility/Shioaji usage probe is not ready")

    engine_runtime: dict[str, Any] | None = None
    if engine_status_receipt is not None:
        engine_status = dict(engine_status_receipt)
        updated_at = _parse_time(engine_status.get("updated_at"))
        age_seconds = (
            (observed.astimezone(TAIPEI) - updated_at.astimezone(TAIPEI)).total_seconds()
            if updated_at is not None
            else None
        )
        raw_modes = engine_status.get("modes")
        runtime_modes = dict(raw_modes) if isinstance(raw_modes, Mapping) else {}
        expected_markets = set(market_names)
        observed_markets = set(runtime_modes)
        mode_failures: dict[str, dict[str, Any]] = {}
        for market in market_names:
            raw_row = runtime_modes.get(market)
            row = dict(raw_row) if isinstance(raw_row, Mapping) else {}
            if (
                raw_row is None
                or row.get("checkpoint_ready") is not True
                or bool(row.get("readiness_error"))
                or str(row.get("engine_status") or "").startswith(
                    ("blocked", "critical")
                )
            ):
                mode_failures[market] = {
                    "engine_status": row.get("engine_status"),
                    "checkpoint_ready": row.get("checkpoint_ready"),
                    "readiness_error": row.get("readiness_error"),
                }
        ledger_integrity = engine_status.get("ledger_integrity")
        ledger_integrity = (
            dict(ledger_integrity) if isinstance(ledger_integrity, Mapping) else {}
        )
        runtime_ready = bool(
            engine_status.get("simulation_only") is True
            and engine_status.get("production_order_possible") is False
            and ledger_integrity.get("ready") is True
            and expected_markets == observed_markets
            and not mode_failures
            and age_seconds is not None
            and -5.0 <= age_seconds <= 30.0
        )
        engine_runtime = {
            "ready": runtime_ready,
            "health": engine_status.get("health"),
            "updated_at": engine_status.get("updated_at"),
            "heartbeat_age_seconds": age_seconds,
            "simulation_only": engine_status.get("simulation_only"),
            "production_order_possible": engine_status.get(
                "production_order_possible"
            ),
            "ledger_integrity": ledger_integrity,
            "expected_markets": sorted(expected_markets),
            "observed_markets": sorted(observed_markets),
            "mode_failures": mode_failures,
        }
        if not runtime_ready:
            failures.append("paper engine runtime/integrity receipt is not ready")

    runtime_sync: dict[str, Any] | None = None
    if engine_sync_receipt is not None or discord_status_receipt is not None:
        engine_sync = dict(engine_sync_receipt or {})
        discord_status = dict(discord_status_receipt or {})
        engine_updated = _parse_time(engine_sync.get("published_at"))
        discord_updated = _parse_time(discord_status.get("updated_at"))
        engine_age = (
            (observed.astimezone(TAIPEI) - engine_updated.astimezone(TAIPEI)).total_seconds()
            if engine_updated is not None
            else None
        )
        discord_age = (
            (observed.astimezone(TAIPEI) - discord_updated.astimezone(TAIPEI)).total_seconds()
            if discord_updated is not None
            else None
        )
        engine_revision = int(engine_sync.get("state_revision") or 0)
        discord_revision = int(discord_status.get("engine_state_revision") or -1)
        expected_markets = sorted(market_names)
        engine_markets = sorted(
            str(value) for value in (engine_sync.get("enabled_markets") or ())
        )
        discord_markets = sorted(
            str(value) for value in (discord_status.get("day_trade_markets") or ())
        )
        discord_scheduled_markets = sorted(
            str(value)
            for value in (
                discord_status.get("scheduled_day_trade_markets") or ()
            )
        )
        sync_ready = bool(
            engine_sync.get("simulation_only") is True
            and engine_sync.get("production_order_possible") is False
            and engine_sync.get("ledger_integrity_ready") is True
            and discord_status.get("simulation_only") is True
            and discord_status.get("production_order_possible") is False
            and discord_status.get("discord_connected") is True
            and engine_sync.get("engine_run_id")
            == discord_status.get("engine_run_id")
            and engine_revision > 0
            and engine_revision == discord_revision
            and engine_markets == expected_markets
            and discord_markets == expected_markets
            and discord_scheduled_markets == expected_markets
            and engine_age is not None
            and -5.0 <= engine_age <= 30.0
            and discord_age is not None
            and -5.0 <= discord_age <= 10.0
        )
        runtime_sync = {
            "ready": sync_ready,
            "engine_run_id": engine_sync.get("engine_run_id"),
            "discord_engine_run_id": discord_status.get("engine_run_id"),
            "engine_revision": engine_revision,
            "discord_revision": discord_revision,
            "revision_lag": max(0, engine_revision - discord_revision),
            "engine_age_seconds": engine_age,
            "discord_age_seconds": discord_age,
            "discord_connected": discord_status.get("discord_connected"),
            "engine_markets": engine_markets,
            "discord_markets": discord_markets,
            "discord_scheduled_markets": discord_scheduled_markets,
        }
        if not sync_ready:
            failures.append("paper engine/Discord revision is not synchronized")

    opening_execution: dict[str, Any] | None = None
    opening_check_due = (
        observed.astimezone(TAIPEI).timetz().replace(tzinfo=None)
        >= opening_check_after
    )
    if opening_check_due:
        execution_boundary = datetime.combine(
            observed.astimezone(TAIPEI).date(),
            datetime_time(9, 0),
            tzinfo=TAIPEI,
        )
        engine_sync = dict(engine_sync_receipt or {})
        raw_modes = engine_sync.get("modes")
        sync_modes = dict(raw_modes) if isinstance(raw_modes, Mapping) else {}
        commit_times = _execution_commit_times(execution_latency_rows, session_date)
        mode_results: dict[str, dict[str, Any]] = {}
        for market in market_names:
            raw_row = sync_modes.get(market)
            row = dict(raw_row) if isinstance(raw_row, Mapping) else {}
            entry_completed = _parse_time(row.get("entry_completed_at"))
            ledger_completed = commit_times.get((market, str(row.get("signal_id") or "")))
            entry_commit_delay_ms = (
                round(
                    (
                        ledger_completed.astimezone(TAIPEI) - execution_boundary
                    ).total_seconds()
                    * 1000.0,
                    3,
                )
                if ledger_completed is not None
                else None
            )
            slo_met = bool(
                entry_completed is not None
                and ledger_completed is not None
                and ledger_completed >= entry_completed
                and entry_commit_delay_ms is not None
                and 0.0 <= entry_commit_delay_ms <= opening_commit_slo_seconds * 1000.0
            )
            committed = bool(
                row.get("session_date") == session_date
                and row.get("signal_id")
                and _same_session(row.get("signal_at"), session_date)
                and _same_session(row.get("entry_completed_at"), session_date)
                and row.get("checkpoint_ready") is True
                and not str(row.get("engine_status") or "").startswith(
                    ("blocked", "critical", "waiting")
                )
            )
            resolved_entry_policy = str(
                row.get("configured_entry_fill_policy")
                or row.get("entry_fill_policy")
                or ""
            )
            accepted_policy = resolved_entry_policy in {
                "causal_best_quote",
                "causal_market_full_target_at_best_quote",
            }
            execution_counts_present = all(
                key in row
                for key in (
                    "entry_requested_shares",
                    "entry_filled_shares",
                    "entry_unfilled_shares",
                    "pending_entry_shares",
                )
            )
            requested_shares = int(row.get("entry_requested_shares") or 0)
            filled_shares = int(row.get("entry_filled_shares") or 0)
            unfilled_shares = int(row.get("entry_unfilled_shares") or 0)
            pending_shares = int(row.get("pending_entry_shares") or 0)
            reason_counts = row.get("signal_reason_counts")
            reason_counts = (
                dict(reason_counts) if isinstance(reason_counts, Mapping) else {}
            )
            unresolved_rebalance_count = int(
                reason_counts.get("inventory_reduction_incomplete") or 0
            )
            execution_complete = bool(
                execution_counts_present
                and pending_shares == 0
                and filled_shares + unfilled_shares == requested_shares
                and unresolved_rebalance_count == 0
            )
            # Terminal accounting can include rejected or unfilled shares. It
            # is not proof that every requested target actually filled. A
            # zero-order mode needs the independent no-order execution proof.
            full_targets_filled = bool(
                execution_complete and requested_shares > 0
                and filled_shares == requested_shares and unfilled_shares == 0
            )
            progress_at, progress_state = _target_progress_commit(
                execution_progress_rows, session_date=session_date, market=market,
                signal_id=str(row.get("signal_id") or ""), current=row,
                opening=execution_boundary, observed=observed,
            )
            target_delay_ms = (
                round((progress_at - execution_boundary).total_seconds() * 1000.0, 3)
                if progress_at is not None else None
            )
            target_slo_met = bool(
                target_delay_ms is not None
                and 0.0 <= target_delay_ms <= opening_commit_slo_seconds * 1000.0
            )
            accepted = bool(
                committed
                and accepted_policy
                and int(row.get("entry_price_offset_ticks") or 0) == 0
                and execution_complete
                and (full_targets_filled or progress_state == "no_execution_required")
                and slo_met
                and target_slo_met
            )
            mode_results[market] = {
                "ready": accepted,
                "same_session_commit_present": committed,
                "session_date": row.get("session_date"),
                "signal_id": row.get("signal_id"),
                "signal_at": row.get("signal_at"),
                "entry_completed_at": row.get("entry_completed_at"),
                "entry_ledger_persisted_at": ledger_completed.isoformat(timespec="microseconds")
                if ledger_completed is not None else None,
                "engine_status": row.get("engine_status"),
                "checkpoint_ready": row.get("checkpoint_ready"),
                "entry_fill_policy": row.get("entry_fill_policy"),
                "configured_entry_fill_policy": row.get(
                    "configured_entry_fill_policy"
                ),
                "entry_policy_accepted": accepted_policy,
                "entry_price_offset_ticks": row.get("entry_price_offset_ticks"),
                "entry_requested_shares": requested_shares,
                "entry_filled_shares": filled_shares,
                "entry_unfilled_shares": unfilled_shares,
                "pending_entry_shares": pending_shares,
                "unresolved_rebalance_count": unresolved_rebalance_count,
                "entry_execution_complete": execution_complete,
                "all_requested_shares_filled": full_targets_filled,
                "entry_commit_delay_ms": entry_commit_delay_ms,
                "commit_measurement_boundary": "09:00_gate_to_signal_registration_persisted_not_full_target",
                "commit_slo_seconds": opening_commit_slo_seconds,
                "commit_slo_met": slo_met,
                "target_progress_state": progress_state,
                "target_progress_committed_at": progress_at.isoformat(timespec="microseconds")
                if progress_at is not None else None,
                "target_progress_delay_ms": target_delay_ms,
                "target_progress_slo_met": target_slo_met,
            }
        opening_ready = bool(mode_results) and all(
            row["ready"] for row in mode_results.values()
        )
        opening_execution = {
            "ready": opening_ready,
            "operational_ready": bool(mode_results)
            and all(
                row["same_session_commit_present"]
                for row in mode_results.values()
            ),
            "checked_after": opening_check_after.isoformat(),
            "commit_slo_seconds": opening_commit_slo_seconds,
            "measurement_boundary": "09:00_to_paper_ledger_only_not_public_browser",
            "modes": mode_results,
        }
        if not opening_ready:
            failures.append(
                "09:00 live signals and full causal paper targets were not durably complete "
                f"for every mode within {opening_commit_slo_seconds:g} second(s)"
            )

    required_services = (
        (*REQUIRED_SERVICES, EVENT_MONITOR_SERVICE)
        if event_receipt is not None
        else REQUIRED_SERVICES
    )
    inactive = [
        service for service in required_services if service_states.get(service) != "active"
    ]
    failures.extend(f"required service is not active: {service}" for service in inactive)
    operational_ready = bool(
        public_ready
        and (event_monitor is None or event_monitor.get("ready") is True)
        and simulation_ready
        and (engine_runtime is None or engine_runtime.get("ready") is True)
        and (runtime_sync is None or runtime_sync.get("ready") is True)
        and (
            opening_execution is None
            or opening_execution.get("operational_ready") is True
        )
        and not inactive
    )
    strict = observed.astimezone(TAIPEI).timetz().replace(tzinfo=None) >= strict_after
    ready = not failures
    status = "ready" if ready else "failed" if strict else "warming"
    return {
        "schema_version": 1,
        "status": status,
        "ready": ready,
        # A missed opening deadline is immutable, while this field answers
        # whether the services, sources, and ledgers are healthy right now.
        "operational_ready": operational_ready,
        "opening_ledger_slo_met": (
            None
            if opening_execution is None
            else opening_execution.get("ready") is True
        ),
        # This gate has no per-mode browser paint receipt and must not equate
        # a paper-ledger commit to the requested public end-to-end SLO.
        "opening_slo_met": None,
        "opening_slo_state": "not_assessed_browser_paint_required",
        "strict": strict,
        "session_date": session_date,
        "observed_at_taipei": observed.astimezone(TAIPEI).isoformat(
            timespec="seconds"
        ),
        "deadline_taipei": (
            (datetime.combine(observed.astimezone(TAIPEI).date(), datetime_time(9, 0), tzinfo=TAIPEI)
             + timedelta(seconds=opening_commit_slo_seconds)).isoformat()
            if opening_check_due
            else f"{session_date}T09:00:00+08:00"
        ),
        "opening_evidence_checked_after": opening_check_after.isoformat(),
        "failures": failures,
        "public_data": {
            "ready": public_ready,
            "started_at": public_receipt.get("started_at_taipei"),
            "completed_at": public_receipt.get("completed_at_taipei"),
            "acceptance": acceptance,
        },
        "source_event_monitor": event_monitor,
        "model_final_arm": model_results,
        "simulation_executor": {
            "ready": simulation_ready,
            "status": simulation_receipt.get("status"),
            "updated_at": simulation_receipt.get("updated_at"),
            "components": components,
        },
        "engine_runtime": engine_runtime,
        "runtime_sync": runtime_sync,
        "opening_execution": opening_execution,
        "services": dict(service_states),
    }


def _session_contract(observed: datetime) -> tuple[str, str, tuple[str, ...]]:
    configs = load_market_configs(REPO_ROOT / "services/discord_bot/markets")
    selected = tuple(
        sorted(
            market
            for market, cfg in configs.items()
            if cfg.enabled and cfg.day_trade_simulation_enabled
        )
    )
    if not selected:
        return "unknown", "no enabled TW day-trade simulation markets", ()
    decisions: list[tuple[bool, str]] = []
    for market in selected:
        cfg = configs[market]
        experiment = load_config(_repo_path(Path(cfg.config_path)))
        parquet_root = _repo_path(Path(experiment.data.parquet_root))
        decisions.append(
            verified_tw_stock_session_day(
                observed.astimezone(TAIPEI).date(),
                tuple(cfg.holidays or ()),
                parquet_root=parquet_root,
            )
        )
    if all(opened for opened, _reason in decisions):
        return "open", "; ".join(reason for _opened, reason in decisions), selected
    if not any(opened for opened, _reason in decisions):
        reasons = [reason for _opened, reason in decisions]
        known_closed = all(
            "weekend" in reason
            or "configured market holiday" in reason
            or (
                "official TWSE schedule as-of" in reason
                and "ordinary weekday session" not in reason
            )
            for reason in reasons
        )
        return (
            "closed" if known_closed else "unknown",
            "; ".join(reasons),
            selected,
        )
    return "unknown", "market session decisions disagree: " + repr(decisions), selected


def _native_futures_hook(runtime_root: Path) -> str:
    """Inspect the running unit's source mount, not the editable checkout.

    This is a static capability proof only. It cannot establish a logged-in
    connection, subscription, receipt of a print, model use or a fill.
    """
    import ast

    try:
        def tree(relative):
            with (runtime_root / relative).open("rb") as stream:
                raw = stream.read(1024 * 1024 + 1)
            if len(raw) > 1024 * 1024:
                raise ValueError("source too large")
            return ast.parse(raw)

        impl = tree("stockagent/live/tw_day_trade_futures_preview.py")
        runner = tree("scripts/run_tw_day_trade_simulation.py")
    except FileNotFoundError:
        return "producer_source_absent"
    except (OSError, ValueError, SyntaxError, RecursionError):
        return "native_source_unverified"
    def declares(module, name):
        return any(isinstance(n, ast.FunctionDef) and n.name == name for n in module.body)
    def calls(module, owner, target):
        return any(isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == target
                   for fn in module.body if isinstance(fn, ast.FunctionDef) and fn.name == owner
                   for n in ast.walk(fn))
    linked = (declares(impl, "capture_native_futures_opening") and
              any(isinstance(n, ast.ImportFrom) and n.module == "stockagent.live.tw_day_trade_futures_preview"
                  and any(a.name == "capture_native_futures_opening" and a.asname in (None,a.name)
                          for a in n.names) for n in runner.body) and
              calls(runner, "main", "_start_native_futures_preview") and
              calls(runner, "_start_native_futures_preview", "capture_native_futures_opening"))
    return "producer_hook_present" if linked else "producer_hook_absent"


def _running_futures_hook() -> dict:
    try:
        def owner_pid():
            result = subprocess.run(["systemctl", "show", "stockagent-tw-day-trade-simulation.service",
                                     "-p", "MainPID", "--value"], timeout=3, capture_output=True, check=True)
            return int(result.stdout)
        pid = owner_pid()
        if pid < 2:
            raise ValueError("no engine pid")
        process = Path("/proc") / str(pid)
        def birth():
            # Linux proc(5), starttime is field 22; comm may contain spaces.
            return (process/"stat").read_text().rsplit(")",1)[1].split()[19]
        original = birth()
        hook = _native_futures_hook(process / "root" / REPO_ROOT.relative_to("/"))
        if birth() != original or owner_pid() != pid:
            raise ValueError("engine process changed")
        return {"state":hook,"pid":pid}
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        return {"state":"native_process_unverified","pid":None}


def _futures_preview_observation(*, observed, session_state, state_root, native, status, sync):
    from stockagent.live.tw_day_trade_futures_preview import (
        ATTEMPT_STARTED_NO_TERMINAL,
        OBSERVATION_END,
        opening_coverage_summary,
        read_native_futures_capture_attempt,
    )
    local = observed.astimezone(TAIPEI)
    out = {"contract":"tw_day_trade_futures_native_preflight_v1", "session_date":local.date().isoformat(),
           "observed_at":local.isoformat(), "native":native, "source_cut":None,
           "broker_calls":0, "ledger_writes":0, "executable":False}
    if session_state != "open":
        return {**out, "state":"not_a_session" if session_state == "closed" else "calendar_unverified",
                "ready":None if session_state == "closed" else False}
    def recent(value):
        try:
            stamp = datetime.fromisoformat(str(value).replace("Z","+00:00"))
            return stamp.utcoffset() is not None and 0 <= (local-stamp).total_seconds() <= 180
        except (ValueError, TypeError, OverflowError):
            return False
    paper = (all(item.get("simulation_only") is True and item.get("production_order_possible") is False
                 for item in (status, sync)) and bool(sync.get("engine_run_id"))
             and sync["engine_run_id"] == status.get("engine_run_id")
             and recent(sync.get("published_at")) and recent(status.get("updated_at")))
    out["current_paper_owner_verified"] = paper
    if local.time() >= OBSERVATION_END:
        out["source_cut"] = opening_coverage_summary(state_root, session=local.date(), observed=local)
        attempt = out["source_cut"].get("native_attempt")
    else:
        attempt = read_native_futures_capture_attempt(state_root, local.date(), local)
    if attempt is not None:
        out["native_attempt"] = attempt
    if not paper:
        state, ready = "current_paper_owner_unverified", False
    elif native["state"] != "producer_hook_present":
        state, ready = native["state"], False
    elif out["source_cut"] is None:
        state, ready = "producer_present_cut_not_due", None
    elif out["source_cut"]["state"] != "cut_observed":
        started_only = attempt is not None and attempt["state"] == ATTEMPT_STARTED_NO_TERMINAL
        state, ready = ("capture_started_cut_and_terminal_unverified" if started_only
                        else "regular_opening_cut_unverified"), False
    elif not out["source_cut"].get("model_basis_count"):
        state, ready = "cut_observed_no_verified_model_basis", False
    else:
        # At least one real eligible reference, NOT proof every symbol was
        # covered or a model actually published. Report source counts separately.
        state, ready = "eligible_source_cut_observed", True
    return {**out, "state":state, "ready":ready}


def main() -> int:
    args = parse_args()
    try:
        strict_after = datetime_time.fromisoformat(str(args.strict_after))
    except ValueError as exc:
        raise ValueError("--strict-after must be HH:MM[:SS]") from exc
    observed = datetime.now(TAIPEI)
    session_observed_date = observed.date()
    session_state, session_reason, markets = _session_contract(observed)
    if getattr(args, "futures_preview_probe", None):
        proof = _futures_preview_observation(observed=observed, session_state=session_state,
            state_root=_repo_path(args.engine_sync).parent, native=_running_futures_hook(),
            status=_read_json(_repo_path(args.engine_status)), sync=_read_json(_repo_path(args.engine_sync)))
        dest = _repo_path(args.futures_preview_probe)
        _atomic_json(dest.parent/"runs"/(observed.strftime("%Y%m%dT%H%M%S%f")+".json"), proof)
        _atomic_json(dest, proof)
        print(json.dumps(proof, ensure_ascii=False, sort_keys=True), flush=True)
        return 1 if proof["ready"] is False else 0
    output = _repo_path(args.output)
    if session_state == "closed":
        payload = {
            "schema_version": 1,
            "status": "skipped",
            "ready": False,
            "session_date": observed.date().isoformat(),
            "observed_at_taipei": observed.isoformat(timespec="seconds"),
            "session_reason": session_reason,
            "markets": list(markets),
        }
        _atomic_json(output, payload)
        print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)
        return 0

    if session_state != "open":
        payload = {
            "schema_version": 1,
            "status": "failed",
            "ready": False,
            "session_date": observed.date().isoformat(),
            "observed_at_taipei": observed.isoformat(timespec="seconds"),
            "session_reason": session_reason,
            "markets": list(markets),
            "failures": ["TWSE session calendar is not verified"],
        }
        _atomic_json(output, payload)
        print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)
        return 1

    # Sample the independent inputs first and the paired runtime receipts
    # last.  Evaluating them against the earlier session-check start can make
    # healthy heartbeats look several seconds into the future.
    public_receipt = _read_json(_repo_path(args.public_receipt))
    model_receipt = _read_json(_repo_path(args.model_receipt))
    simulation_receipt = _read_json(_repo_path(args.simulation_receipt))
    service_states = _service_states()
    event_receipt = _read_json(_repo_path(args.event_receipt))
    engine_status_receipt = _read_json(_repo_path(args.engine_status))
    engine_sync, discord_status = _read_synchronized_runtime_receipts(
        _repo_path(args.engine_sync), _repo_path(args.discord_status),
    )
    latency_path = _repo_path(args.execution_latency) if args.execution_latency else (
        _repo_path(args.engine_sync).with_name("latency.jsonl")
    )
    latency_rows: list[dict[str, Any]] = []
    progress_path = _repo_path(args.engine_sync).with_name("execution_latency.jsonl")
    progress_rows: list[dict[str, Any]] = []
    latency_read_error = None
    progress_read_error = None
    observed = datetime.now(TAIPEI)
    if observed.timetz().replace(tzinfo=None) >= datetime_time(9, 0, 15):
        # Reuse the bounded canonical reader; no history scan or extra provider
        # calls on the preopen path. Missing/partial evidence fails closed.
        from stockagent.live.tw_day_trade_dashboard import _tail
        try:
            latency_rows = _tail(latency_path, 2_000)
        except (OSError, TypeError, ValueError) as exc:
            latency_read_error = type(exc).__name__
        try:
            progress_rows = _tail(progress_path, 5_000)
        except (OSError, TypeError, ValueError) as exc:
            progress_read_error = type(exc).__name__
    # Use the time AFTER reading the evidence as the freshness boundary. A
    # receipt newer than this boundary remains invalid, rather than relaxing
    # the existing tolerance for genuinely future or stale heartbeats.
    observed = datetime.now(TAIPEI)
    if observed.date() != session_observed_date:
        payload = {
            "schema_version": 1, "status": "failed", "ready": False,
            "session_date": observed.date().isoformat(),
            "observed_at_taipei": observed.isoformat(timespec="seconds"),
            "session_reason": session_reason,
            "failures": ["session date changed while sampling readiness receipts"],
        }
        _atomic_json(output, payload)
        print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)
        return 1
    payload = evaluate_readiness(
        observed=observed,
        strict_after=strict_after,
        market_names=markets,
        public_receipt=public_receipt,
        model_receipt=model_receipt,
        simulation_receipt=simulation_receipt,
        service_states=service_states,
        event_receipt=event_receipt,
        engine_status_receipt=engine_status_receipt,
        engine_sync_receipt=engine_sync,
        discord_status_receipt=discord_status,
        model_cache_receipt=discord_status,
        execution_latency_rows=latency_rows,
        execution_progress_rows=progress_rows,
    )
    if latency_read_error is not None:
        payload["execution_latency_read_error"] = latency_read_error
    if progress_read_error is not None:
        payload["execution_progress_read_error"] = progress_read_error
    payload["session_reason"] = session_reason
    payload["sources"] = {
        "public_receipt": str(_repo_path(args.public_receipt)),
        "model_receipt": str(_repo_path(args.model_receipt)),
        "simulation_receipt": str(_repo_path(args.simulation_receipt)),
        "event_receipt": str(_repo_path(args.event_receipt)),
        "engine_status": str(_repo_path(args.engine_status)),
        "engine_sync": str(_repo_path(args.engine_sync)),
        "execution_latency": str(latency_path),
        "execution_progress": str(progress_path),
        "discord_status": str(_repo_path(args.discord_status)),
    }
    _atomic_json(output, payload)
    run_path = output.parent / "runs" / (
        observed.strftime("%Y%m%dT%H%M%S%f") + ".json"
    )
    _atomic_json(run_path, payload)
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)
    post_open = observed.astimezone(TAIPEI).timetz().replace(tzinfo=None) >= datetime_time(
        9, 5
    )
    return 0 if (
        payload["ready"]
        or not payload["strict"]
        or (post_open and payload.get("operational_ready") is True)
    ) else 1


if __name__ == "__main__":
    raise SystemExit(main())
