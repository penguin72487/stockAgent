#!/usr/bin/env python3
"""Persist and repair the unattended TW day-trade operational contract.

This guardian does not download data, infer a model, create a signal, or own a
broker connection.  It checks the receipts produced by those canonical
components and only re-arms their existing systemd units.  Active Shioaji and
Discord processes are never restarted by this script because their clients are
process-local and a restart would discard warm contracts and subscriptions.
"""

from __future__ import annotations

import argparse
from contextlib import ExitStack
from collections import Counter
from datetime import date, datetime, time as datetime_time
import fcntl
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time
from typing import Any
from urllib.request import urlopen
import uuid
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.download_tw_public_data import DEFAULT_DATASETS  # noqa: E402
from stockagent.data.tw_public_source_receipts import event_monitor_age_seconds, event_monitor_errors  # noqa: E402
from scripts.tw_day_trade_guardian_evidence import (dashboard_function_inventory, publication_source_diagnostics, public_readback,
                                                    scheduled_phase_evidence, scheduled_rollover_evidence)  # noqa: E402
from scripts.check_tw_day_trade_preopen_readiness import _session_contract  # noqa: E402
from stockagent.live.market_config import enabled_day_trade_markets  # noqa: E402
from stockagent.live.day_trade_maintenance import control_lease  # noqa: E402
from stockagent.live.tw_public_capacity_admission import read_capacity_deferral  # noqa: E402


TAIPEI = ZoneInfo("Asia/Taipei")
EXPECTED_MARKETS = enabled_day_trade_markets(
    REPO_ROOT / "services/discord_bot/markets"
)
REQUIRED_SERVICES = (
    "stockagent-tw-day-trade-simulation.service",
    "stockagent-discord-bot.service",
    "stockagent-tw-public-source-events.service",
    "stockagent-public-dashboards.service",
)
# A working loopback gateway is not a working public website. Observe an
# installed ingress owner too, without enabling Cloudflare on deployments
# that do not use it or overriding an explicitly disabled/masked owner.
CONFIGURED_INGRESS_SERVICES = ("stockagent-public-cloudflared.service",)
MINUTE_CURVE_SOURCE_TRIGGER = "stockagent-tw-day-trade-minute-curves.path"
REQUIRED_TIMERS = (
    "stockagent-time-sync-check.timer",
    "stockagent-tw-day-trade-eligibility.timer",
    "stockagent-tw-public-publication-sweep.timer",
    "stockagent-tw-public-calendar-refresh.timer",
    "stockagent-tw-trading-universe.timer",
    "stockagent-tw-public-0830-check.timer",
    "stockagent-tw-day-trade-preopen-gate.timer",
    "stockagent-tw-day-trade-preopen-gate@futures.timer",
    "stockagent-tw-opening-audit.timer",
    "stockagent-tw-opening-browser.timer",
    "stockagent-tw-signal-phase-rollover.timer",
    "stockagent-tw-signal-phase-preopen.timer",
    "stockagent-tw-signal-phase-futures_preopen.timer",
    "stockagent-tw-signal-phase-opening.timer",
    "stockagent-tw-signal-phase-close.timer",
    "stockagent-discord-artifact-maintenance.timer",
    "stockagent-tw-day-trade-unattended-guardian.timer",
    "stockagent-tw-day-trade-minute-curves.timer",
    "stockagent-public-nightly-acceptance.timer",
    "stockagent-tw-day-trade-margin-actions.timer",
)
BEST_EFFORT_MAINTENANCE_UNITS = {
    "stockagent-openbb-archive.service": (
        "stockagent-openbb-archive.timer"
    ),
    "stockagent-registered-data-backfill.service": (
        "stockagent-registered-data-backfill.timer"
    ),
    "stockagent-registered-data-daily.service": (
        "stockagent-registered-data-daily.timer"
    ),
    "stockagent-registered-data-intraday.service": (
        "stockagent-registered-data-intraday.timer"
    ),
}
BEST_EFFORT_MAINTENANCE_SERVICES = tuple(BEST_EFFORT_MAINTENANCE_UNITS)
# Operator-owned control, distinct from the guardian's repair journal.  Its
# writer takes the same control lease as this guardian before changing it.
ACQUISITION_PAUSE_PATH = Path("/var/lib/stockagent/acquisition-control/user-pause.json")
# A bulk acquisition pause NEVER applies to live day-trade source owners,
# eligibility, calendar, universe, publication or pre-open acceptance.
PAUSABLE_ACQUISITION_UNITS = frozenset(
    unit for pair in BEST_EFFORT_MAINTENANCE_UNITS.items() for unit in pair
)
OPENING_RESOURCE_GUARD_START = datetime_time(8, 20)
OPENING_RESOURCE_GUARD_END = datetime_time(9, 10)
CAUSAL_LIVE_ENTRY_FILL_POLICIES = frozenset(
    {
        "causal_best_quote",
        "causal_market_full_target_at_best_quote",
    }
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--state-root",
        type=Path,
        default=Path("artifacts/operations/tw_day_trade_guardian"),
    )
    parser.add_argument("--no-repair", action="store_true")
    parser.add_argument("--action-cooldown-seconds", type=float, default=300.0)
    parser.add_argument("--minimum-free-gib", type=float, default=5.0)
    parser.add_argument("--minimum-free-percent", type=float, default=5.0)
    parser.add_argument("--warning-free-percent", type=float, default=15.0)
    parser.add_argument("--observed-at", default=None)
    return parser.parse_args()


def _accepted_margin_residual(mode: dict[str, Any], session_date: str) -> bool:
    from stockagent.live.tw_day_trade_simulation import MARGIN_CARRY_CONTRACT, STRICT_INTRADAY_CONTRACT
    from stockagent.live.tw_share_replacement import ODD_LOT_BOARD_PRICE
    count = int(mode.get("open_position_count") or 0)
    if mode.get("configured_intraday_contract") == STRICT_INTRADAY_CONTRACT or mode.get("intraday_contract") == STRICT_INTRADAY_CONTRACT:
        # Exceptional risk is still degraded, never an unattended-health pass.
        return False
    receipt = mode.get("margin_corporate_action_receipt") or {}
    return bool(count > 0 and mode.get("session_date") == session_date
                and mode.get("margin_carry_contract") == MARGIN_CARRY_CONTRACT
                and mode.get("odd_lot_execution_policy") == ODD_LOT_BOARD_PRICE
                and int(mode.get("margin_carry_position_count") or 0) == count
                and mode.get("valuation_complete") is True
                and str(mode.get("closing_auction_settled_at") or "").startswith(session_date)
                and str(mode.get("residual_conversion_completed_at") or "").startswith(session_date)
                and receipt.get("status") != "blocked")


def _repo_path(path: Path) -> Path:
    return path if path.is_absolute() else REPO_ROOT / path


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        temporary.unlink(missing_ok=True)


def _prune_managed_runs(
    directory: Path, *, max_files: int = 4096, max_age_days: int = 90
) -> None:
    """Bound only guardian-generated observation receipts."""

    try:
        # Only names produced by this guardian are retention candidates.
        # A single directory walk + one lstat per candidate replaces three
        # independent stat walks of ~4,096 files on every incident tick.
        with os.scandir(directory) as entries:
            rows = []
            for entry in entries:
                if not re.fullmatch(r"[0-9]{8}T[0-9]{12}\.json", entry.name):
                    continue
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISREG(info.st_mode):
                    rows.append((info.st_mtime_ns, entry.name))
        rows.sort(reverse=True)
    except OSError:
        return
    cutoff = time.time() - max_age_days * 86400
    for index, (mtime_ns, name) in enumerate(rows):
        try:
            if index >= max_files or mtime_ns < cutoff * 1_000_000_000:
                (directory / name).unlink(missing_ok=True)
        except OSError:
            continue


def _json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _valuation_holds(record, day, missing, observed):
    try:
        stamp = datetime.fromisoformat(record.get("observed_at"))
    except (ValueError, TypeError):
        return {}
    if (stamp.utcoffset() is None or not 0 <= (observed - stamp).total_seconds() <= 10800
            or record.get("contract") != "automatic_tw_paper_postclose_recovery_v1"
            or record.get("session_date") != day or record.get("valuation_only") is not True
            or record.get("simulation_only") is not True or record.get("production_order_possible") is not False
            or type(record.get("broker_orders")) is not int or record["broker_orders"] != 0
            or not isinstance(record.get("modes"), dict)):
        return {}
    return {k: {"state":v, "observed_at":stamp.isoformat(), "session_date":day}
            for k,v in record["modes"].items() if k in missing and k in EXPECTED_MARKETS
            and v=="waiting_subscription_election_evidence"}


def _acquisition_pause(path: Path | None = None) -> dict[str, Any]:
    """Read a local explicit pause; unreadable or malformed controls fail closed.

    This only suppresses starts of the allowlisted acquisition units.  It does
    not imply that in-flight work has stopped or that source data is ready.
    """
    path = path or ACQUISITION_PAUSE_PATH
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0))
    except FileNotFoundError:
        return {"state": "absent", "paused": False}
    except OSError:
        return {"state": "invalid", "paused": True}
    try:
        with os.fdopen(fd, "rb") as handle:
            info = os.fstat(handle.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or info.st_nlink != 1 or info.st_mode & 0o022):
                raise ValueError("unsafe acquisition pause control")
            raw = handle.read(4097)
        if len(raw) > 4096:
            raise ValueError("acquisition pause control exceeds bound")

        def unique(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("duplicate acquisition pause key")
                result[key] = value
            return result

        value = json.loads(raw, object_pairs_hook=unique)
        if (not isinstance(value, dict) or set(value) != {"contract", "paused", "reason"}
                or value["contract"] != "stockagent.user_acquisition_pause.v1"
                or type(value["paused"]) is not bool
                or not isinstance(value["reason"], str)
                or not 0 < len(value["reason"]) <= 120):
            raise ValueError("invalid acquisition pause control")
        return {"state": "paused" if value["paused"] else "released",
                "paused": value["paused"], "reason": value["reason"]}
    except (OSError, UnicodeError, ValueError, TypeError):
        return {"state": "invalid", "paused": True}


def _parse_time(value: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=TAIPEI)


def _age_seconds(value: Any, observed: datetime) -> float | None:
    parsed = _parse_time(value)
    if parsed is None:
        return None
    return (observed - parsed.astimezone(TAIPEI)).total_seconds()


def _postclose_maintenance_proof(
    aggregate: dict[str, Any], *, receipt_path: Path, session_state: str,
    observed: datetime, expected: tuple[str, ...],
) -> dict[str, Any]:
    """A worker heartbeat is not evidence of today's per-mode history jobs."""
    clock = observed.astimezone(TAIPEI)
    day = clock.date().isoformat()
    assessed = session_state == "open" and clock.time() >= datetime_time(13, 40)
    worker_ready = aggregate.get("status") == "ready" and all(
        type(aggregate.get(field)) is int and aggregate[field] == 0
        for field in ("failed_count", "running_count")
    )
    snapshot = dict(aggregate)
    states: dict[str, str] = {}
    if assessed:
        jobs = _json(receipt_path).get("jobs")
        jobs = jobs if isinstance(jobs, dict) else {}
        for market in sorted(expected):
            key = f"{day}:{market}:artifact_backfill"
            row = jobs.get(key)
            if not isinstance(row, dict):
                state = "missing"
            elif row.get("key") != key or row.get("market") != market:
                state = "identity_unverified"
            elif row.get("status") == "ready":
                try:
                    start, end = (datetime.fromisoformat(row[k]) for k in ("started_at", "completed_at"))
                    valid = (start.tzinfo is not None and end.tzinfo is not None
                             and start.astimezone(TAIPEI).date() == clock.date()
                             and end.astimezone(TAIPEI).time() >= datetime_time(13, 30)
                             and start <= end <= clock)
                except (KeyError, TypeError, ValueError, OverflowError):
                    valid = False
                state = "ready" if valid else "clock_unverified"
            else:
                state = row.get("status") if row.get("status") in (
                    "running", "waiting_source", "failed", "deferred", "queued"
                ) else "unverified"
            states[market] = state
    unfinished = [m for m, state in states.items() if state != "ready"]
    if assessed:
        scope = "complete" if states and not unfinished else "incomplete"
    else:
        scope = {"open": "not_due", "closed": "not_applicable"}.get(session_state, "calendar_unknown")
    snapshot.update(
        ready=worker_ready and scope in {"not_due", "not_applicable", "complete"},
        session_jobs={"session_date": day, "state": scope, "ready": scope == "complete" if assessed else None,
                      "basis": "original_formal_job_receipts_not_latest_worker_revalidation",
                      "modes": states, "unfinished": unfinished},
        # An independently running refresh can defer without invalidating prior
        # completions. Conversely eight old completions cannot certify this run.
        worker_observation={"ready": worker_ready, "status": aggregate.get("status"),
                            "formal_history": aggregate.get("worker_status"),
                            "formal_history_reason": aggregate.get("worker_reason"),
                            "signal_cache": aggregate.get("cache_worker_status")},
    )
    if worker_ready and scope == "incomplete":
        snapshot["status"] = "current_session_jobs_unverified"
    return snapshot


def _classify_session_signals(
    modes: dict[str, Any], *, session_date: str
) -> tuple[list[str], list[str]]:
    """Separate a missing commit from a completed non-live recovery.

    A retrospective official-open/09:01 replay is a durable current-session
    signal, but it did not meet the causal 09:00 live-execution contract.  The
    guardian must preserve both facts instead of reporting the replay as if no
    signal had been committed at all.
    """

    missing_markets: list[str] = []
    noncausal_recovery_markets: list[str] = []
    for market in EXPECTED_MARKETS:
        row = modes.get(market)
        if (
            not isinstance(row, dict) or row.get("session_date") != session_date
            or not row.get("signal_id")
            or not row.get("entry_completed_at")
        ):
            missing_markets.append(market)
            continue
        if (
            row.get("entry_fill_policy") not in CAUSAL_LIVE_ENTRY_FILL_POLICIES
            or int(row.get("entry_price_offset_ticks") or 0) != 0
        ):
            noncausal_recovery_markets.append(market)
    return missing_markets, noncausal_recovery_markets


def _prior_inventory(modes, *, day):
    """Report the existing earlier-session blocker before tomorrow's opening, without acting on positions."""
    pending = {}
    for market in EXPECTED_MARKETS:
        row = modes.get(market)
        if not isinstance(row, dict):
            continue
        session, count = row.get("session_date"), row.get("open_position_count")
        if (isinstance(session,str) and session < day and type(count) is int and count > 0
                and not _accepted_margin_residual(row, session)):
            pending[market] = {"session_date":session,"open_positions":count}
    return pending


def _observe_prior_terminal_sources(pending, *, state_root: Path, raw_root: Path) -> dict[str, Any]:
    """Re-evaluate late sources for the ORIGINAL session; observation is not settlement.

    This owner does not write an order, pin/copy a raw object, or promote a
    ledger. Scope the work to unresolved cohorts and parse each venue/day once.
    """
    result = {"state": "not_due", "ledger_modified": False, "auto_apply": False, "modes": {}}
    if not pending:
        return result

    import numpy as np
    from scripts.settle_tw_day_trade_official_close import official_closes
    from stockagent.data.tw_price_rules import price_on_tick_grid_numpy
    from stockagent.data.tw_security import classify_tw_stock_or_etf
    from stockagent.live.tw_day_trade_service_sync import (
        CapturedPaperUnsupported, capture_committed_paper_inputs,
    )
    from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT

    try:
        stamp, state, _ = capture_committed_paper_inputs(state_root)
    except (OSError, ValueError, CapturedPaperUnsupported) as error:
        return {**result, "state": "waiting_committed_inventory", "error_type": type(error).__name__}
    result["state_revision"] = stamp["state_revision"]
    result["reference_only"] = True
    result["broker_terminal_reconciliation_verified"] = False
    reads: dict[str, tuple] = {}

    def load(day):
        prices, sources, errors = {}, [], {}
        for venue in ("twse", "tpex"):
            path = raw_root / f"{venue}_daily_ohlcv" / f"{day}.json"
            try:
                before = path.stat()
                rows, proofs = official_closes(raw_root, day, exchanges=(venue,), pin_sources=False)
                after = path.stat()
                def generation(info):
                    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns
                if generation(before) != generation(after):
                    errors[venue] = "source_generation_changed"
                    continue
            except (OSError, ValueError, TypeError) as error:
                errors[venue] = type(error).__name__
                continue
            sources.extend({"venue": venue, "sha256": proof["sha256"], "bytes": proof["bytes"]} for proof in proofs)
            for symbol, row in rows.items():
                prices[symbol] = None if symbol in prices else row  # conflicting venues are not a price
        return prices, sources, errors

    result["state"] = "source_evidence_pending"
    covered = 0
    for market, scope in pending.items():
        mode = (state.get("modes") or {}).get(market) or {}
        day = scope["session_date"]
        observed_count = scope["open_positions"]
        row = {"session_date": day, "positions": observed_count, "valid_close_price_rows": 0,
               "state": "inventory_scope_changed"}
        result["modes"][market] = row
        positions = [p for p in (mode.get("positions") or {}).values() if p.get("signed_shares")]
        if mode.get("session_date") != day or len(positions) != observed_count:
            continue
        reasons = Counter(str(p.get("closing_auction_order_status") or "unknown") for p in positions)
        row.update(close_submitted_at=mode.get("closing_auction_submitted_at"),
                   close_settled_at=mode.get("closing_auction_settled_at"),
                   residual_reasons=dict(sorted(reasons.items())),
                   accepted_margin_carry_count=int(mode.get("margin_carry_position_count") or 0))
        if mode.get("terminal_close_contract") != TERMINAL_CLOSE_UNLIMITED_CONTRACT:
            row["state"] = "retained_execution_contract_needs_review"
            continue
        try:
            close_day = date.fromisoformat(day)
        except ValueError:
            row["state"] = "invalid_session_scope"
            continue
        if day not in reads:
            reads[day] = load(close_day)
        prices, _, _ = reads[day]
        for p in positions:
            symbol = p.get("symbol")
            security = classify_tw_stock_or_etf(symbol) if isinstance(symbol, str) else None
            official = prices.get(symbol) or {}
            price = official.get("price")
            raw = official.get("official_row") or {}
            volume = next((raw[k] for k in ("成交股數", "成交量") if k in raw), None)
            try:
                shares = float(str(volume).replace(",", ""))
            except (TypeError, ValueError):
                shares = 0
            if (price is not None and price > 0 and math.isfinite(shares) and shares > 0 and shares.is_integer()
                    and security is not None and str(p.get("share_replacement_halted_until") or "") <= day
                    and bool(price_on_tick_grid_numpy(np.asarray([price]), np.asarray([close_day]),
                                                    security_types=security)[0])):
                row["valid_close_price_rows"] += 1
        row["state"] = ("price_evidence_available_reconciliation_unapplied"
                        if row["valid_close_price_rows"] == observed_count else "close_source_incomplete")
        covered += row["valid_close_price_rows"]
    total = sum(row["open_positions"] for row in pending.values())
    result.update(observed_positions=total, valid_close_price_rows=covered,
                  source_sessions={day: {"reports": data[1], "errors": data[2]} for day, data in reads.items()})
    if covered == total:
        result["state"] = "price_evidence_available_reconciliation_unapplied"
    return result


def _signal_observation(
    *, session_state: str, session_date: str, wall: datetime_time,
    modes: dict[str, Any], deadline_receipt: dict[str, Any],
) -> dict[str, Any]:
    """Keep registration, durable paper-fill latency and browser paint distinct."""
    is_session = session_state == "open"
    assessed = is_session and wall >= datetime_time(9, 0, 15)
    missing, noncausal = _classify_session_signals(modes, session_date=session_date) if is_session else ([], [])
    receipt_observed = _parse_time(deadline_receipt.get("observed_at"))
    if receipt_observed is not None:
        receipt_observed = receipt_observed.astimezone(TAIPEI)
    expected = deadline_receipt.get("expected_markets")
    receipt_ok = bool(
        is_session and deadline_receipt.get("contract") == "daily_opening_original_clock_deadline_v1"
        and deadline_receipt.get("session_date") == session_date
        and deadline_receipt.get("target_ms") == 1000
        and deadline_receipt.get("scope_matches_preopen") is True
        and deadline_receipt.get("evidence_errors") == []
        and isinstance(expected, list) and all(isinstance(name, str) for name in expected)
        and len(expected) == len(EXPECTED_MARKETS) and set(expected) == set(EXPECTED_MARKETS)
        and receipt_observed is not None and receipt_observed.date().isoformat() == session_date
        and datetime_time(9, 0, 1) <= receipt_observed.time().replace(tzinfo=None) <= wall
        and deadline_receipt.get("simulation_only") is True
        and deadline_receipt.get("broker_fill_claim") is False
        and type(deadline_receipt.get("passed")) is bool
        and deadline_receipt.get("state") in {"passed", "missed_or_unverified"}
        and (deadline_receipt.get("state") == "passed") == deadline_receipt["passed"]
    )
    deadline_state = deadline_receipt["state"] if receipt_ok else "unverified"
    return {
        "session_date": session_date,
        "state": ("not_applicable" if session_state == "closed" else
                  "calendar_unverified" if not is_session else
                  "waiting_for_open" if wall < datetime_time(9, 0) else
                  "observing" if not assessed else "assessed"),
        "ready": (not missing and not noncausal) if assessed else None,
        "committed": (not missing) if is_session else None,
        "registration_measurement_boundary": "signal_registration_not_full_fill_or_browser_paint",
        "live_sla_met": deadline_receipt["passed"] if receipt_ok else None,
        "live_sla_evidence": {
            "state": deadline_state,
            "target_ms": 1000,
            "measurement_boundary": "native_durable_signal_and_full_paper_targets_not_browser_paint_or_broker_fill",
        },
        "missing_markets": missing,
        "noncausal_recovery_markets": noncausal,
        "modes": modes,
    }


def _missed_opening_source_observation(receipt: dict[str, Any], *, session_date: str,
                                       observed: datetime) -> dict[str, Any]:
    """Classify the original history provider's handoff without authorizing a fill or retry."""
    from stockagent.backtest.tw_day_trade_contract import LIMIT_SUBMIT_MINUTE, session_time

    result = {"state": "not_observed", "session_date": session_date,
              "execution_proven": False, "broker_fill_proven": False}
    if not receipt:
        return result
    result["state"] = "receipt_unverified"
    if (observed.utcoffset() is None or receipt.get("session_date") != session_date
            or receipt.get("query_contract") != "bounded_incremental_per_mode_source_queries_v3"
            or receipt.get("simulation_only") is not True or receipt.get("production_order_possible") is not False):
        return result
    query, prices = receipt.get("query_receipt"), receipt.get("prices")
    if not isinstance(query, dict) or not isinstance(prices, dict):
        return result
    required, found, missing = (query.get(key) for key in (
        "requested_union_symbols", "resolved_union_symbols", "unresolved_union_symbols"))
    if (any(type(value) is not int or value < 0 for value in (required, found, missing))
            or required <= 0 or found + missing != required or found > len(prices)):
        return result
    local = observed.astimezone(TAIPEI)
    if local.date().isoformat() != session_date:
        return result
    cutoff = datetime.combine(local.date(), session_time(LIMIT_SUBMIT_MINUTE), tzinfo=TAIPEI)
    try:
        stamp = datetime.fromisoformat(receipt["updated_at"])
        if stamp.utcoffset() is None or stamp.astimezone(TAIPEI).date().isoformat() != session_date or stamp > local:
            return result
    except (KeyError, TypeError, ValueError, OverflowError):
        return result
    result.update(observed_at=stamp.isoformat(), required_symbols=required, observed_symbols=found,
                  missing_symbols=missing, live_entry_cutoff=cutoff.isoformat())
    if missing == 0:
        result["state"] = "source_covered_execution_unverified"
    elif query.get("provider_policy_deferred") is True:
        remote = query.get("remote")
        try:
            eligibility = datetime.fromisoformat(query["deferred_until_taipei"])
            if (eligibility.utcoffset() is None or eligibility.astimezone(TAIPEI).date().isoformat() != session_date
                    or not isinstance(remote, dict) or remote.get("trading_date") != session_date
                    or remote.get("deferred_until_taipei") != query["deferred_until_taipei"]):
                return result
        except (KeyError, TypeError, ValueError, OverflowError):
            return result
        result.update(state="provider_window_deferred" if local < eligibility else "awaiting_provider_refresh",
                      provider_eligible_at=eligibility.isoformat(), postclose_candidate_only=eligibility >= cutoff or local >= cutoff)
    else:
        result.update(state="source_prices_missing", postclose_candidate_only=local >= cutoff)
    return result


def _systemctl_show(unit: str) -> dict[str, str]:
    try:
        completed = subprocess.run(
            [
                "systemctl",
                "show",
                unit,
                "--property="
                "LoadState,ActiveState,SubState,UnitFileState,Result,NRestarts,"
                "MemoryCurrent,MemoryHigh,MemoryMax,TasksCurrent,TasksMax",
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (subprocess.TimeoutExpired, OSError) as exc:
        # An unknown systemd state is neither ready nor permission to start a
        # potentially running owner. Keep the rest of the receipt observable.
        return {"ActiveState": "unknown", "show_returncode": "-1",
                "show_error_type": type(exc).__name__}
    if completed.returncode != 0:
        return {"ActiveState": "unknown", "show_returncode": str(completed.returncode),
                "show_error_type": "SystemctlShowFailed"}
    rows: dict[str, str] = {}
    for line in completed.stdout.splitlines():
        key, separator, value = line.partition("=")
        if separator:
            rows[key] = value
    rows["show_returncode"] = str(completed.returncode)
    return rows


def _unit_resource_pressure(row: dict[str, str]) -> dict[str, Any]:
    def integer(name: str) -> int | None:
        try:
            return int(row.get(name, ""))
        except (TypeError, ValueError):
            return None

    memory_current = integer("MemoryCurrent")
    memory_high = integer("MemoryHigh")
    memory_max = integer("MemoryMax")
    tasks_current = integer("TasksCurrent")
    tasks_max = integer("TasksMax")
    memory_high_ratio = (
        memory_current / memory_high
        if memory_current is not None and memory_high not in {None, 0}
        else None
    )
    memory_max_ratio = (
        memory_current / memory_max
        if memory_current is not None and memory_max not in {None, 0}
        else None
    )
    tasks_ratio = (
        tasks_current / tasks_max
        if tasks_current is not None and tasks_max not in {None, 0}
        else None
    )
    return {
        "memory_current_bytes": memory_current,
        "memory_high_bytes": memory_high,
        "memory_max_bytes": memory_max,
        "memory_high_ratio": (
            round(memory_high_ratio, 4) if memory_high_ratio is not None else None
        ),
        "memory_max_ratio": (
            round(memory_max_ratio, 4) if memory_max_ratio is not None else None
        ),
        "tasks_current": tasks_current,
        "tasks_max": tasks_max,
        "tasks_ratio": round(tasks_ratio, 4) if tasks_ratio is not None else None,
        "warning": bool(
            (memory_high_ratio is not None and memory_high_ratio >= 0.8)
            or (memory_max_ratio is not None and memory_max_ratio >= 0.9)
            or (tasks_ratio is not None and tasks_ratio >= 0.8)
        ),
    }


def _run_systemctl(*arguments: str) -> dict[str, Any]:
    command = ["systemctl", *arguments]
    try:
        completed = subprocess.run(
            command,
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (subprocess.TimeoutExpired, OSError) as exc:
        # A timeout does not establish whether systemd accepted the request.
        # Report unknown, record cooldown, and re-observe on the next pass.
        return {"command": command, "returncode": None, "stdout": "", "stderr": "",
                "error_type": type(exc).__name__, "outcome": "unverified"}
    return {
        "command": command,
        "returncode": int(completed.returncode),
        "stdout": completed.stdout[-1000:],
        "stderr": completed.stderr[-1000:],
    }


def _required_unit_repair_needed(row: dict[str, str], *, timer: bool) -> bool:
    """Only a known stopped/failed unit, or a disabled active timer, is rearmed."""
    if row.get("show_returncode") not in {None, "0"} or row.get("LoadState") not in {None, "loaded"}:
        return False
    state = row.get("ActiveState")
    return (state in {"inactive", "failed"}
            or (timer and state == "active" and row.get("UnitFileState") == "disabled"))


def _required_service_observations() -> dict[str, dict[str, str]]:
    rows = {unit: _systemctl_show(unit) for unit in REQUIRED_SERVICES}
    for unit in CONFIGURED_INGRESS_SERVICES:
        row = _systemctl_show(unit)
        if row.get("LoadState") == "not-found":
            continue
        deliberately_disabled = row.get("UnitFileState") in {
            "disabled", "masked", "masked-runtime",
        }
        if deliberately_disabled and row.get("ActiveState") in {"inactive", "failed"}:
            continue
        # Unknown/transitional observations remain visible but the existing
        # repair predicate never treats them as proof that a start is needed.
        rows[unit] = row
    return rows


def _cooldown_ready(
    action_key: str,
    *,
    action_state: dict[str, Any],
    now_monotonic_wall: float,
    cooldown_seconds: float,
) -> bool:
    try:
        prior = float((action_state.get(action_key) or {}).get("attempted_at_epoch"))
    except (AttributeError, TypeError, ValueError):
        return True
    return now_monotonic_wall - prior >= cooldown_seconds


def _record_action(
    action_key: str,
    result: dict[str, Any],
    *,
    action_state: dict[str, Any],
    observed: datetime,
) -> None:
    action_state[action_key] = {
        "attempted_at_epoch": time.time(),
        "attempted_at_taipei": observed.isoformat(timespec="seconds"),
        "returncode": result.get("returncode"),
    }


def _repair_unit(
    unit: str,
    *,
    timer: bool,
    repair: bool,
    action_state: dict[str, Any],
    observed: datetime,
    cooldown_seconds: float,
    paused_units: frozenset[str] = frozenset(),
) -> list[dict[str, Any]]:
    if not repair or unit in paused_units:
        return []
    key = f"enable-start:{unit}"
    if not _cooldown_ready(
        key,
        action_state=action_state,
        now_monotonic_wall=time.time(),
        cooldown_seconds=cooldown_seconds,
    ):
        return []
    actions: list[dict[str, Any]] = []
    reset = _run_systemctl("reset-failed", unit)
    reset["action_key"] = key
    actions.append(reset)
    # A systemd start can legitimately take longer than this guardian's
    # ten-second command bound. Queue it, then independently observe readiness
    # on a later pass; acceptance of the request is not an active service.
    started = _run_systemctl("enable", "--now", "--no-block", unit)
    started["readiness"] = "unverified_until_next_observation"
    started["action_key"] = key
    actions.append(started)
    _record_action(key, started, action_state=action_state, observed=observed)
    return actions


def _trigger_oneshot(
    unit: str,
    *,
    repair: bool,
    action_state: dict[str, Any],
    observed: datetime,
    cooldown_seconds: float,
    paused_units: frozenset[str] = frozenset(),
) -> list[dict[str, Any]]:
    if not repair or unit in paused_units:
        return []
    key = f"start:{unit}"
    if not _cooldown_ready(
        key,
        action_state=action_state,
        now_monotonic_wall=time.time(),
        cooldown_seconds=cooldown_seconds,
    ):
        return []
    result = _run_systemctl("start", "--no-block", unit)
    result["action_key"] = key
    _record_action(key, result, action_state=action_state, observed=observed)
    return [result]


def _observe_minute_curve_trigger(*, repair, action_state, observed, cooldown_seconds):
    """An enabled path may lose its boot job before its source mounts are ready."""
    unit = MINUTE_CURVE_SOURCE_TRIGGER
    row = _systemctl_show(unit)
    configured = row.get("UnitFileState") in {"enabled", "enabled-runtime", "static"}
    verified = row.get("show_returncode") == "0" and row.get("LoadState") == "loaded"
    ready = verified and configured and row.get("ActiveState") == "active"
    actions = []
    if (verified and configured and not ready
            and _required_unit_repair_needed(row, timer=False)):
        # Do not enable a disabled unit or restart an active one. Starting the
        # path leaves source validation and ledger admission with its service.
        actions = _trigger_oneshot(unit, repair=repair, action_state=action_state,
                                   observed=observed, cooldown_seconds=cooldown_seconds)
    return {"unit": unit, "ready": ready, "systemd": row}, actions


def _clear_receipted_oneshot_failure(
    unit: str,
    *,
    repair: bool,
    action_state: dict[str, Any],
    observed: datetime,
    cooldown_seconds: float,
) -> list[dict[str, Any]]:
    """Clear only systemd's latch; the immutable incident receipt is retained."""

    if not repair:
        return []
    key = f"reset-receipted:{unit}"
    if not _cooldown_ready(
        key,
        action_state=action_state,
        now_monotonic_wall=time.time(),
        cooldown_seconds=cooldown_seconds,
    ):
        return []
    result = _run_systemctl("reset-failed", unit)
    result["action_key"] = key
    result["incident_receipt_retained"] = True
    _record_action(key, result, action_state=action_state, observed=observed)
    return [result]


def _protect_opening_resources(
    *,
    observed: datetime,
    repair: bool,
    action_state: dict[str, Any],
    action_path: Path | None = None,
    session_open: bool | None = None,
    paused_units: frozenset[str] = frozenset(),
) -> tuple[dict[str, Any], list[dict[str, Any]], list[str]]:
    """Pause only resumable bulk jobs across the opening critical path."""

    def persist_action_state() -> None:
        if action_path is not None:
            _atomic_json(action_path, action_state)

    def is_running(row: dict[str, Any]) -> bool:
        # Type=oneshot remains ``activating/start`` for its entire long run.
        # Looking only for ``active`` misses exactly the bulk jobs we need to
        # drain before the opening critical path.
        return row.get("ActiveState") in {"active", "activating", "reloading"}

    wall = observed.timetz().replace(tzinfo=None)
    protected = bool(
        (observed.weekday() < 5 if session_open is None else session_open)
        and OPENING_RESOURCE_GUARD_START <= wall < OPENING_RESOURCE_GUARD_END
    )
    session_date = observed.date().isoformat()
    actions: list[dict[str, Any]] = []
    failures: list[str] = []
    units: dict[str, Any] = {}
    for service_unit, timer_unit in BEST_EFFORT_MAINTENANCE_UNITS.items():
        service_row = _systemctl_show(service_unit)
        timer_row = _systemctl_show(timer_unit)
        key = f"opening-resource-pause:{service_unit}"
        pause = action_state.get(key)
        pause = dict(pause) if isinstance(pause, dict) else {}
        pending = bool(pause.get("resume_pending"))
        service_was_active = is_running(service_row)
        timer_was_active = is_running(timer_row)
        if protected and (service_was_active or timer_was_active) and not pending:
            if repair:
                targets = [
                    unit
                    for unit in (
                        timer_unit if timer_was_active else None,
                        service_unit if service_was_active else None,
                    )
                    if unit is not None
                ]
                # Write the recovery intent before mutating systemd.  If this
                # guardian is killed after stopping a timer, the next minute or
                # next boot can still resume exactly what used to be active.
                action_state[key] = {
                    "paused_at_taipei": observed.isoformat(timespec="seconds"),
                    "session_date": session_date,
                    "resume_pending": True,
                    "service_was_active": service_was_active,
                    "timer_was_active": timer_was_active,
                    "stop_requested_units": targets,
                    "stopped_units": [],
                }
                persist_action_state()
                requested: list[str] = []
                succeeded = True
                # Stop the controller first.  In particular, the intraday
                # timer otherwise starts its service again one minute later.
                for unit in targets:
                    result = _run_systemctl("stop", "--no-block", unit)
                    result.update(
                        {
                            "action_key": key,
                            "reason": "protect_0820_0910_tw_opening_resources",
                        }
                    )
                    actions.append(result)
                    requested.append(unit)
                    succeeded = succeeded and result.get("returncode") == 0
                action_state[key]["stopped_units"] = requested
                action_state[key]["stop_succeeded"] = succeeded
                persist_action_state()
                pending = True
                if not succeeded:
                    failures.append(
                        f"failed to pause opening competitor: {service_unit}"
                    )
        elif protected and pending and repair:
            # A no-block stop can still be draining at the next heartbeat.
            # Keep the controller down and retry the bounded stop instead of
            # assuming the first request completed.
            for unit, row in (
                (timer_unit, timer_row),
                (service_unit, service_row),
            ):
                if not is_running(row):
                    continue
                result = _run_systemctl("stop", "--no-block", unit)
                result.update(
                    {
                        "action_key": key,
                        "reason": "continue_opening_resource_pause",
                    }
                )
                actions.append(result)
                if result.get("returncode") != 0:
                    failures.append(
                        f"failed to keep opening competitor stopped: {unit}"
                    )
        elif not protected and pending:
            if repair:
                requested = []
                succeeded = True
                deferred_by_user = False
                # Resume the interrupted work before its scheduler.  Starting
                # the timer first can race OnUnitInactiveSec and double-trigger.
                for unit, was_active, row in (
                    (
                        service_unit,
                        bool(pause.get("service_was_active")),
                        service_row,
                    ),
                    (
                        timer_unit,
                        bool(pause.get("timer_was_active")),
                        timer_row,
                    ),
                ):
                    if not was_active:
                        continue
                    if unit in paused_units:
                        deferred_by_user = True
                        continue
                    if is_running(row):
                        continue
                    result = _run_systemctl("start", "--no-block", unit)
                    result.update(
                        {
                            "action_key": key,
                            "reason": "resume_after_tw_opening_resource_guard",
                        }
                    )
                    actions.append(result)
                    requested.append(unit)
                    succeeded = succeeded and result.get("returncode") == 0
                if succeeded and not deferred_by_user:
                    action_state[key] = {
                        **pause,
                        "resumed_at_taipei": observed.isoformat(timespec="seconds"),
                        "resume_pending": False,
                        "started_units": requested,
                    }
                    persist_action_state()
                    pending = False
                elif not succeeded:
                    persist_action_state()
                    failures.append(
                        f"failed to resume opening competitor: {service_unit}"
                    )
        units[service_unit] = {
            "active_state": service_row.get("ActiveState"),
            "sub_state": service_row.get("SubState"),
            "result": service_row.get("Result"),
            "restart_count": service_row.get("NRestarts"),
            "timer": timer_unit,
            "timer_active_state": timer_row.get("ActiveState"),
            "timer_sub_state": timer_row.get("SubState"),
            "resume_pending": pending,
            "resume_deferred_by_user": bool(
                pending and (service_unit in paused_units or timer_unit in paused_units)
            ),
        }
    return (
        {
            "protected": protected,
            "window": "08:20:00..09:10:00 Asia/Taipei",
            "policy": "pause_and_resume_only_resumable_best_effort_maintenance",
            "units": units,
        },
        actions,
        failures,
    )


def _run_time_check(*, repair: bool) -> dict[str, Any]:
    command = [
        sys.executable,
        str(REPO_ROOT / "scripts/check_stockagent_time_sync.py"),
    ]
    if repair:
        command.append("--repair")
    try:
        completed = subprocess.run(command, cwd=REPO_ROOT, check=False,
                                   capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.TimeoutExpired) as exc:
        # A failed clock probe is a clock incident, not permission to lose the
        # rest of the minute's observations or reuse an older clock success.
        return {"ready": False, "returncode": None, "receipt": {}, "error_type": type(exc).__name__}
    receipt = _json(REPO_ROOT / "artifacts/operations/time_sync/latest.json")
    return {
        "returncode": int(completed.returncode),
        "ready": completed.returncode == 0 and receipt.get("ready") is True,
        "receipt": receipt,
        "stderr": completed.stderr[-1000:],
    }


def _public_endpoint(path: str) -> dict[str, Any]:
    port = int(os.getenv("STOCKAGENT_PUBLIC_DASHBOARD_PORT", "8770"))
    url = f"http://127.0.0.1:{port}{path}"
    try:
        with urlopen(url, timeout=3) as response:  # noqa: S310 - localhost only
            value = json.loads(response.read())
        return {
            "ready": isinstance(value, dict),
            "status_code": 200,
            "url": url,
            "payload": value if isinstance(value, dict) else {},
        }
    except Exception as exc:
        return {
            "ready": False,
            "url": url,
            "error": f"{type(exc).__name__}: {exc}",
        }


def _runtime_sync_checks(
    engine: dict[str, Any], discord: dict[str, Any],
    *, engine_age: float | None, discord_age: float | None,
    acknowledgement: dict[str, Any],
) -> dict[str, bool]:
    """Keep link, runtime contract and ledger safety as separate facts."""

    return {
        "engine_contract": (
            engine.get("simulation_only") is True
            and engine.get("production_order_possible") is False
            and set(engine.get("enabled_markets") or ()) == set(EXPECTED_MARKETS)
        ),
        "discord_contract": (
            discord.get("simulation_only") is True
            and discord.get("production_order_possible") is False
            and discord.get("discord_connected") is True
            and set(discord.get("day_trade_markets") or ()) == set(EXPECTED_MARKETS)
            and set(discord.get("scheduled_day_trade_markets") or ()) == set(EXPECTED_MARKETS)
        ),
        "heartbeat_fresh": (
            engine_age is not None and 0 <= engine_age <= 20.0
            and discord_age is not None and 0 <= discord_age <= 20.0
        ),
        "revision_acknowledged": acknowledgement.get("matched") is True,
        "ledger_integrity": engine.get("ledger_integrity_ready") is True,
    }


def _public_surface_checks(
    status: dict[str, Any], revision: dict[str, Any],
) -> dict[str, bool]:
    payload = status.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    ledger = payload.get("ledger_integrity")
    ledger = ledger if isinstance(ledger, dict) else {}
    return {
        "endpoints_reachable": status.get("ready") is True and revision.get("ready") is True,
        "paper_contract": (
            payload.get("simulation_only") is True
            and payload.get("production_order_possible") is False
        ),
        "ledger_integrity": ledger.get("ready") is True,
    }


def _disk_health(
    path: Path,
    *,
    minimum_gib: float,
    minimum_percent: float,
    warning_percent: float,
) -> dict[str, Any]:
    try:
        usage = shutil.disk_usage(path)
    except OSError as exc:
        return {
            "path": str(path),
            "ready": False,
            "error": f"{type(exc).__name__}: {exc}",
            "policy": {
                "minimum_free_gib": minimum_gib,
                "minimum_free_percent": minimum_percent,
                "warning_free_percent": warning_percent,
                "automatic_deletion": False,
            },
        }
    free_gib = usage.free / (1024**3)
    free_percent = (usage.free / usage.total * 100.0) if usage.total else 0.0
    return {
        "path": str(path),
        "free_gib": round(free_gib, 3),
        "free_percent": round(free_percent, 3),
        "ready": free_gib >= minimum_gib and free_percent >= minimum_percent,
        "warning": free_percent < warning_percent,
        "policy": {
            "minimum_free_gib": minimum_gib,
            "minimum_free_percent": minimum_percent,
            "warning_free_percent": warning_percent,
            "automatic_deletion": False,
        },
    }


def main() -> int:
    args = parse_args()
    observed = (
        datetime.fromisoformat(args.observed_at).astimezone(TAIPEI)
        if args.observed_at
        else datetime.now(TAIPEI)
    )
    state_root = _repo_path(args.state_root)
    state_root.mkdir(parents=True, exist_ok=True)
    lock_path = state_root / "guardian.lock"
    now = (lambda: observed) if args.observed_at else (lambda: datetime.now(TAIPEI))
    with lock_path.open("a+", encoding="utf-8") as lock_handle, ExitStack() as leases:
        try:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0

        previous = _json(state_root / "latest.json")
        # Public DNS/TLS/HTTP and the calendar lookup must not occupy the
        # financial maintenance lease. A second guardian cannot overlap.
        display_day = None
        if args.observed_at:
            external = {"state": "not_a_live_clock", "ready": None}
        else:
            from stockagent.live.tw_day_trade_dashboard import dashboard_session_clock
            try:
                clock_info = dashboard_session_clock(observed)
                display_day = clock_info.get("display_session_date") if clock_info.get("calendar_verified") is True else None
                prior = ((previous.get("components") or {}).get("public_dashboard") or {}).get("external_readback")
                external = public_readback(display_day, now=observed, prior=prior if isinstance(prior, dict) else {},
                                           expected=EXPECTED_MARKETS, clock=now)
            except (OSError, ValueError, TypeError, RuntimeError) as exc:
                external = {"ready": False, "state": "public_check_unverified", "reason":type(exc).__name__}
        dashboard_status = _public_endpoint("/tw-day-trade/api/status")
        dashboard_revision = _public_endpoint("/tw-day-trade/api/revision")
        # Explain a missing curve with the native postclose owner's dated
        # observation. Never export raw provider errors or count it as a price.
        pending_elections = {}
        missing_views = (external.get("minute_grid") or {}).get("missing_by_mode") or {}
        if missing_views and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", str(display_day)):
            record = _json(REPO_ROOT / "artifacts/operations/tw_day_trade_minute_curves"
                           / "postclose_recovery" / display_day / "latest.json")
            pending_elections = _valuation_holds(record, display_day, missing_views, now())
        control = leases.enter_context(control_lease())
        repair = not bool(args.no_repair) and control["acquired"]
        action_path = state_root / "action_state.json"
        action_state = _json(action_path)
        original_actions = json.dumps(action_state, sort_keys=True, separators=(",",":"))
        actions: list[dict[str, Any]] = []
        failures: list[str] = []
        warnings: list[str] = []
        acquisition_pause = _acquisition_pause()
        paused_units = PAUSABLE_ACQUISITION_UNITS if acquisition_pause["paused"] else frozenset()
        if acquisition_pause["state"] == "invalid":
            warnings.append("bulk acquisition pause control is invalid; bulk resume is deferred")
        if not control["acquired"]:
            warnings.append("planned paper-service maintenance is active; unattended repair deferred")
        try:
            session_state, session_reason, session_markets = _session_contract(observed)
        except (OSError, RuntimeError, ValueError) as exc:
            session_state = "unknown"
            session_reason = (
                f"market session contract failed: {type(exc).__name__}: {exc}"
            )
            session_markets = ()
        session_open = session_state == "open"
        if session_state == "unknown":
            failures.append("TWSE session calendar is not verified: " + session_reason)

        time_health = _run_time_check(repair=repair)
        if not time_health["ready"]:
            failures.append("schedule clock is not verified")

        opening_resource_guard, resource_actions, resource_failures = (
            _protect_opening_resources(
                observed=observed,
                repair=repair,
                action_state=action_state,
                action_path=action_path,
                session_open=session_state != "closed",
                paused_units=paused_units,
            )
        )
        actions.extend(resource_actions)
        failures.extend(resource_failures)
        failed_maintenance = [
            unit
            for unit, row in opening_resource_guard["units"].items()
            if row.get("active_state") == "failed"
        ]
        if failed_maintenance:
            warnings.append(
                "best-effort data maintenance is failed but isolated from the "
                "opening path: " + ",".join(failed_maintenance)
            )

        services: dict[str, Any] = {}
        for unit, row in _required_service_observations().items():
            services[unit] = row
            if row.get("ActiveState") != "active":
                failures.append(f"required service is not active: {unit} (state={row.get('ActiveState') or 'unknown'})")
            if _required_unit_repair_needed(row, timer=False):
                actions.extend(
                    _repair_unit(
                        unit,
                        timer=False,
                        repair=repair,
                        action_state=action_state,
                        observed=observed,
                        cooldown_seconds=float(args.action_cooldown_seconds),
                        paused_units=paused_units,
                    )
                )

        restarted_services = [
            unit
            for unit, row in services.items()
            if str(row.get("NRestarts") or "0").isdigit()
            and int(row.get("NRestarts") or 0) > 0
        ]
        if restarted_services:
            warnings.append(
                "required services have auto-restarted in the current activation: "
                + ",".join(restarted_services)
            )
        service_resource_pressure = {
            unit: _unit_resource_pressure(row) for unit, row in services.items()
        }
        pressured_services = [
            unit
            for unit, row in service_resource_pressure.items()
            if row.get("warning")
        ]
        if pressured_services:
            warnings.append(
                "required services are approaching cgroup resource bounds: "
                + ",".join(pressured_services)
            )

        timers: dict[str, Any] = {}
        for unit in REQUIRED_TIMERS:
            row = _systemctl_show(unit)
            timers[unit] = row
            if row.get("ActiveState") != "active" or row.get("UnitFileState") not in {
                "enabled",
                "static",
            }:
                failures.append(f"required weekly timer is not armed: {unit}")
            if _required_unit_repair_needed(row, timer=True):
                actions.extend(
                    _repair_unit(
                        unit,
                        timer=True,
                        repair=repair,
                        action_state=action_state,
                        observed=observed,
                        cooldown_seconds=float(args.action_cooldown_seconds),
                        paused_units=paused_units,
                    )
                )

        minute_trigger, trigger_actions = _observe_minute_curve_trigger(
            repair=repair, action_state=action_state, observed=observed,
            cooldown_seconds=float(args.action_cooldown_seconds),
        )
        actions.extend(trigger_actions)
        if not minute_trigger["ready"]:
            warnings.append("minute-curve source receipt trigger is not armed; scheduled retries are independent")

        event_receipt = _json(
            REPO_ROOT / "artifacts/data_refresh/tw_public/events/latest.json"
        )
        event_as_of = now()
        event_age = event_monitor_age_seconds(event_receipt, observed=event_as_of)
        event_blocking = event_receipt.get("blocking_unapplied_event_count", event_receipt.get("unapplied_event_count"))
        event_errors = event_monitor_errors(event_receipt, expected=DEFAULT_DATASETS, observed=event_as_of)
        event_ready = not event_errors
        if not event_ready:
            warnings.append("TW public source-event receipt is stale or degraded")

        wall = observed.timetz().replace(tzinfo=None)
        session_date = observed.date().isoformat()
        eligibility = _json(
            REPO_ROOT / "artifacts/data_refresh/tw_day_trade_eligibility/latest.json"
        )
        eligibility_ready = bool(
            eligibility.get("status") == "ok"
            and eligibility.get("trading_date") == session_date
        )
        if session_open and datetime_time(5, 30) <= wall <= datetime_time(10, 0):
            if not eligibility_ready:
                warnings.append("same-session TWSE/TPEx eligibility is not accepted")
                actions.extend(
                    _trigger_oneshot(
                        "stockagent-tw-day-trade-eligibility.service",
                        repair=repair,
                        action_state=action_state,
                        observed=observed,
                        cooldown_seconds=float(args.action_cooldown_seconds),
                        paused_units=paused_units,
                    )
                )

        public_acceptance = _json(
            REPO_ROOT / "artifacts/data_refresh/tw_public/0830/latest.json"
        )
        publication_capacity = read_capacity_deferral(public_acceptance, observed=observed)
        public_started = str(public_acceptance.get("started_at_taipei") or "")[:10]
        public_ready = bool(
            public_acceptance.get("status") == "ok"
            and public_started == session_date
            and (public_acceptance.get("acceptance") or {}).get(
                "live_root_receipt_fresh"
            )
            is True
        )
        source_group = _json(REPO_ROOT / "artifacts/data_refresh/tw_public/publications/preopen_all/latest.json")
        # The native poller can complete after this guardian cycle starts.
        # Use the actual read clock for diagnostics; replays keep their supplied as-of.
        read_clock = observed if args.observed_at else datetime.now(TAIPEI)
        source_diagnostics = publication_source_diagnostics(
            source_group, event_receipt, known=DEFAULT_DATASETS, session_date=session_date, observed=read_clock)
        source_diagnostics["read_at"] = read_clock.isoformat()
        if session_open and datetime_time(7, 25) <= wall <= datetime_time(10, 0):
            if not public_ready:
                if publication_capacity:
                    free = publication_capacity["free_bytes"] / 1024**3
                    needed = publication_capacity["required_bytes"] / 1024**3
                    warnings.append(
                        f"08:30 TW publication capacity deferred: "
                        f"{publication_capacity['reason']} ({free:.2f}/{needed:.2f} GiB)"
                    )
                else:
                    warnings.append("08:30 TW public-data acceptance is not ready")
                actions.extend(
                    _trigger_oneshot(
                        "stockagent-tw-public-0830-check.service",
                        repair=repair,
                        action_state=action_state,
                        observed=observed,
                        cooldown_seconds=float(args.action_cooldown_seconds),
                        paused_units=paused_units,
                    )
                )

        # The gate intentionally exits nonzero when the 09:00 SLO was missed.
        # After its last catch-up point, retain that truth in the gate receipt
        # and dashboard but clear systemd's failed latch so boot-health checks
        # do not confuse a receipted historical incident with a dead daemon.
        preopen_unit = "stockagent-tw-day-trade-preopen-gate.service"
        preopen_systemd = _systemctl_show(preopen_unit)
        if wall >= datetime_time(10, 5) and preopen_systemd.get("ActiveState") == "failed":
            actions.extend(
                _clear_receipted_oneshot_failure(
                    preopen_unit,
                    repair=repair,
                    action_state=action_state,
                    observed=observed,
                    cooldown_seconds=float(args.action_cooldown_seconds),
                )
            )

        engine_sync_path = (
            REPO_ROOT / "artifacts/live/tw_day_trade_simulation/service_sync.json"
        )
        discord_path = REPO_ROOT / "artifacts/discord_bot/service_status.json"
        engine_sync: dict[str, Any] = {}
        discord_status: dict[str, Any] = {}
        revision_lag: int | None = None
        from stockagent.live.tw_day_trade_service_sync import read_service_ack_pair
        engine_sync, discord_status, ack_observation = read_service_ack_pair(
            engine_sync_path, discord_path, reader=_json,
        )
        revision_lag = ack_observation["revision_lag"]
        sync_observed = now()
        engine_age = _age_seconds(
            engine_sync.get("heartbeat_at") or engine_sync.get("published_at"),
            sync_observed,
        )
        discord_age = _age_seconds(discord_status.get("updated_at"), sync_observed)
        modes = engine_sync.get("modes")
        modes = dict(modes) if isinstance(modes, dict) else {}
        runtime_checks = _runtime_sync_checks(
            engine_sync, discord_status, engine_age=engine_age,
            discord_age=discord_age, acknowledgement=ack_observation,
        )
        runtime_ready = all(runtime_checks.values())
        if not runtime_checks["revision_acknowledged"]:
            failures.append("paper engine and Discord revisions are not synchronized")
        if not all(runtime_checks[key] for key in (
            "engine_contract", "discord_contract", "heartbeat_fresh",
        )):
            failures.append("paper engine or Discord runtime contract or heartbeat is not ready")
        if not runtime_checks["ledger_integrity"]:
            failures.append("paper ledger integrity is not verified")
        maintenance = discord_status.get("background_maintenance")
        maintenance = _postclose_maintenance_proof(
            maintenance if isinstance(maintenance, dict) else {},
            receipt_path=discord_path.with_name("artifact_backfill_status.json"),
            session_state=session_state, observed=observed,
            expected=tuple(EXPECTED_MARKETS),
        )
        maintenance_degraded = not maintenance["ready"]
        if maintenance_degraded:
            # Formal-history maintenance is intentionally a separate health
            # domain: make failure visible without declaring the Gateway or
            # the independent opening execution engine disconnected.
            warnings.append("post-close Discord artifact maintenance is not ready")

        deadline_receipt = _json(
            REPO_ROOT / "artifacts/live/tw_day_trade_simulation/opening_audits"
            / session_date / "first_assessment_1000ms.json"
        )
        signal_observation = _signal_observation(
            session_state=session_state, session_date=session_date, wall=wall,
            modes=modes, deadline_receipt=deadline_receipt,
        )
        missing_signals = signal_observation["missing_markets"]
        noncausal_recovery_markets = signal_observation["noncausal_recovery_markets"]
        if session_open and wall >= datetime_time(9, 1) and missing_signals:
            recovery_source = _json(engine_sync_path.parent / "missed_opening_0901_prices" / f"{session_date}.json")
            signal_observation["recovery_source"] = _missed_opening_source_observation(
                recovery_source, session_date=session_date, observed=now(),
            )
        prior_inventory = _prior_inventory(modes, day=session_date)
        # Never add an 8-MiB state decode to opening admission. Run the scoped
        # source proof in the existing guardian after the opening priority window.
        prior_sources = ({"state": "deferred_opening_priority", "ledger_modified": False, "auto_apply": False}
                         if prior_inventory and datetime_time(8, 20) <= wall < datetime_time(9, 10)
                         else _observe_prior_terminal_sources(prior_inventory,
                             state_root=engine_sync_path.parent, raw_root=REPO_ROOT / "data_tw_public/raw"))
        if prior_inventory:
            failures.append("unreconciled prior-session positions: " + ",".join(prior_inventory))
        if session_open and wall >= datetime_time(9, 0, 15):
            if missing_signals:
                failures.append(
                    "current-session signal commit missing: " + ",".join(missing_signals)
                )
            if noncausal_recovery_markets:
                failures.append(
                    "current-session signals recovered by non-live replay: "
                    + ",".join(noncausal_recovery_markets)
                )

        if session_open and wall >= datetime_time(13, 30):
            open_markets = [
                market
                for market in EXPECTED_MARKETS
                if int((modes.get(market) or {}).get("open_position_count") or 0) != 0
            ]
            accepted_carry_markets = [m for m in open_markets if _accepted_margin_residual(modes[m], session_date)]
            unaccepted_open_markets = [m for m in open_markets if m not in accepted_carry_markets]
            if unaccepted_open_markets:
                failures.append(
                    "post-close residuals violate the configured accounting contract: " + ",".join(unaccepted_open_markets)
                )
        else:
            open_markets = []
            accepted_carry_markets, unaccepted_open_markets = [], []

        public_checks = _public_surface_checks(dashboard_status, dashboard_revision)
        if not args.observed_at:
            public_checks["external_latest_views"] = external.get("ready") is True
            if not public_checks["external_latest_views"]:
                failed = [k for k, v in (external.get("routes") or {}).items() if v.get("ready") is not True]
                warnings.append("external TW dashboard readback not confirmed: " + (",".join(failed) or "calendar_or_transport"))
            grid = external.get("minute_grid") or {}
            if grid.get("missing_by_mode"):
                warnings.append("public regular-minute curves missing due points: " + ",".join(grid["missing_by_mode"]))
            if grid.get("missing_by_benchmark"):
                warnings.append("public benchmark curves missing due points: " + ",".join(grid["missing_by_benchmark"]))
            value_check = external.get("stock_benchmark_sanity") or {}
            if value_check.get("conflicting") or value_check.get("unverified"):
                warnings.append("constant stock benchmark needs source reconciliation: " +
                    ",".join(value_check.get("conflicting",[]) + value_check.get("unverified",[])))
        phase_inputs = dict(directory=REPO_ROOT / "artifacts/operations/tw_signal_phase_observer",
                            observed=observed, session_state=session_state, expected=EXPECTED_MARKETS)
        phases = scheduled_phase_evidence(**phase_inputs)
        rollover = scheduled_rollover_evidence(**phase_inputs)
        if rollover["ready"] is False:
            failures.append(f"08:00 public date and prior reference not confirmed: {rollover['state']}")
        for phase, check in phases.items():
            if check["ready"] is False:
                failures.append(f"scheduled public phase not confirmed: {phase} ({check['state']})")
            if (check.get("http_5xx") or 0)>0:
                failures.append(f"scheduled public phase had HTTP 5xx: {phase} ({check['http_5xx']})")
        public_surface_ready = all(public_checks.values())
        if not public_checks["endpoints_reachable"]:
            failures.append("read-only TW day-trade dashboard endpoint is unavailable")
        else:
            if not public_checks["paper_contract"]:
                failures.append("dashboard paper-only safety contract is not verified")
            if not public_checks["ledger_integrity"]:
                failures.append("dashboard reports unverified paper ledger integrity")

        disks = {
            "repository": _disk_health(
                REPO_ROOT,
                minimum_gib=float(args.minimum_free_gib),
                minimum_percent=float(args.minimum_free_percent),
                warning_percent=float(args.warning_free_percent),
            ),
            "tw_public_live": _disk_health(
                Path("/srv/stockagent-live/data_tw_public"),
                minimum_gib=float(args.minimum_free_gib),
                minimum_percent=float(args.minimum_free_percent),
                warning_percent=float(args.warning_free_percent),
            ),
        }
        if any(not row["ready"] for row in disks.values()):
            failures.append("disk free-space guard is below threshold; no data was deleted")
        elif any(row.get("warning") for row in disks.values()):
            warnings.append(
                "disk free space is inside the early-warning band; no data was deleted"
            )

        if not control["acquired"]:
            status = "planned_maintenance"
        elif actions:
            status = "repairing"
        elif failures:
            status = "failed"
        elif warnings:
            status = "degraded"
        else:
            status = "ready"
        payload = {
            "schema_version": 1,
            "status": status,
            "ready": not failures and not warnings,
            "repair_enabled": repair,
            "simulation_only": True,
            "production_order_possible": False,
            "observed_at_taipei": observed.isoformat(timespec="milliseconds"),
            "session_date": session_date,
            "session_state": session_state,
            "session_reason": session_reason,
            "session_markets": list(session_markets),
            "expected_markets": list(EXPECTED_MARKETS),
            "failures": failures,
            "warnings": warnings,
            "actions": actions,
            "components": {
                "planned_maintenance": control,
                "acquisition_pause": acquisition_pause,
                "time_sync": time_health,
                "opening_resource_guard": opening_resource_guard,
                "services": services,
                "service_resource_pressure": service_resource_pressure,
                "weekly_timers": timers,
                "minute_curve_source_trigger": minute_trigger,
                "source_events": {
                    "ready": event_ready,
                    "verification_errors": event_errors,
                    "expected_dataset_count": len(DEFAULT_DATASETS),
                    "age_seconds": event_age,
                    "blocking_unapplied_event_count": event_blocking,
                    "registered_dataset_count": event_receipt.get(
                        "registered_dataset_count"
                    ),
                    "observed_dataset_count": event_receipt.get(
                        "observed_dataset_count"
                    ),
                    "failed_probe_count": event_receipt.get("failed_probe_count"),
                },
                "eligibility": {
                    "ready": eligibility_ready,
                    "status": eligibility.get("status"),
                    "trading_date": eligibility.get("trading_date"),
                },
                "public_0830": {
                    "ready": public_ready,
                    "status": public_acceptance.get("status"),
                    "publication_capacity": publication_capacity,
                    "source_diagnostics": source_diagnostics,
                    "started_at_taipei": public_acceptance.get(
                        "started_at_taipei"
                    ),
                },
                "runtime_sync": {
                    "ready": runtime_ready,
                    "checks": runtime_checks,
                    "engine_age_seconds": engine_age,
                    "discord_age_seconds": discord_age,
                    "revision_lag": revision_lag,
                    "ack_observation": ack_observation,
                    "engine_run_id": engine_sync.get("engine_run_id"),
                    "enabled_markets": engine_sync.get("enabled_markets"),
                    "scheduled_day_trade_markets": discord_status.get(
                        "scheduled_day_trade_markets"
                    ),
                },
                "post_close_artifact_maintenance": maintenance,
                "session_signals": signal_observation,
                "prior_session_inventory": {"blocked_modes": prior_inventory,
                    "late_terminal_sources": prior_sources,
                    "action": "existing_accounting_owner_only_no_automatic_liquidation"},
                "scheduled_public_phases": phases,
                "scheduled_public_rollover": rollover,
                "post_close_flat": {
                    "ready": not open_markets,
                    "open_markets": open_markets,
                },
                "post_close_accounting": {
                    "ready": not unaccepted_open_markets,
                    "accepted_assumed_margin_markets": accepted_carry_markets,
                    "unaccepted_open_markets": unaccepted_open_markets,
                    "exchange_fill_or_margin_approval_proven": False,
                },
                "public_dashboard": {
                    "display_session_date": display_day,
                    "last_observed_valuation_holds": pending_elections,
                    "ready": public_surface_ready,
                    "checks": public_checks,
                    "external_readback": external,
                    "status_endpoint": {
                        key: value
                        for key, value in dashboard_status.items()
                        if key != "payload"
                    },
                    "revision_endpoint": {
                        key: value
                        for key, value in dashboard_revision.items()
                        if key != "payload"
                    },
                },
                "disks": disks,
            },
        }
        payload["function_inventory"] = dashboard_function_inventory(
            payload, discord_status=discord_status, expected=EXPECTED_MARKETS,
            observed=observed if args.observed_at else datetime.now(TAIPEI))
        if not action_path.is_file() or json.dumps(action_state,sort_keys=True,separators=(",",":")) != original_actions:
            _atomic_json(action_path, action_state)
        _atomic_json(state_root / "latest.json", payload)
        # A minute heartbeat belongs in ``latest``.  Preserve an immutable run
        # only on the hourly boundary or when it contains an incident/action.
        if observed.minute == 0 or status != "ready" or actions:
            run_id = observed.strftime("%Y%m%dT%H%M%S%f")
            runs_dir = state_root / "runs"
            _atomic_json(runs_dir / f"{run_id}.json", payload)
            _prune_managed_runs(runs_dir)
        print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
