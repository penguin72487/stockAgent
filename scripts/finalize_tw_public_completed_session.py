#!/usr/bin/env python3
"""Finalize the latest completed TW session without opening-market activation.

This path is intentionally separate from the 08:30/09:00 opening gate.  It
accepts an official TWSE/TPEx close publication, atomically rebuilds the
canonical per-symbol panel and public feature table in the mutable live root,
and receipts the exact completed session.  It never requires next-session
day-trade eligibility, MIS opening quotes, or a packed-data materialization.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime
import fcntl
import json
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Mapping
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.run_tw_public_0830_check import (  # noqa: E402
    _derived_data_commands,
    _derived_data_status,
    _receipt_dependency_errors,
)
from scripts.watch_tw_public_publication_group import (  # noqa: E402
    _latest_completed_taiex_session,
)
from stockagent.live.tw_completed_session_source import (  # noqa: E402
    STOCK_CLOSE_SOURCES, qualified_stock_close_events, stock_close_max_date,
)
from stockagent.data.working_parquet import (  # noqa: E402
    SourceWorkingCapacityDeferred, require_working_stream_headroom,
)


TAIPEI = ZoneInfo("Asia/Taipei")
CLOSE_PHASES = ("close_final", "close_revision", "close_initial", "close_event", "preopen_all")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--live-root",
        type=Path,
        default=Path("/srv/stockagent-live/data_tw_public"),
    )
    parser.add_argument(
        "--publication-root",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/publications"),
    )
    parser.add_argument(
        "--publication-phase",
        choices=CLOSE_PHASES,
        default=None,
        help="Require this exact close phase; otherwise use the newest accepted phase.",
    )
    parser.add_argument(
        "--receipt",
        type=Path,
        default=Path(
            "artifacts/data_refresh/tw_public/completed_session/latest.json"
        ),
    )
    parser.add_argument("--expected-date", default=None)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument(
        "--step-attempts",
        type=int,
        default=4,
        help="Retry each still-stale derived step before yielding to a later event.",
    )
    parser.add_argument(
        "--step-retry-base-seconds",
        type=float,
        default=1.0,
        help="Base delay for bounded exponential retries of one derived step.",
    )
    parser.add_argument(
        "--public-feature-incremental-days",
        type=int,
        default=14,
        help=(
            "Recompute this trailing calendar-day window and stream-copy the "
            "receipt-verified historical feature prefix. Set 0 for a full rebuild."
        ),
    )
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--accept-current-only", action="store_true",
        help="Publish a verified existing generation under a shared source lock; never rebuild or replace a receipt on failure.")
    return parser.parse_args()


def _repo_path(path: Path) -> Path:
    return path if path.is_absolute() else REPO_ROOT / path


def _json(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _file_generation(path: Path) -> tuple[int, ...] | None:
    try:
        info = path.stat()
    except OSError:
        return None
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _new_entitlement_failure(path: Path, before: tuple[int, ...] | None, expected_date: str) -> bool:
    after = _file_generation(path)
    if after is None or after == before:
        return False
    attempt = _json(path)
    return (attempt.get("coverage_end") == expected_date and attempt.get("coverage_complete") is False
            and type(attempt.get("failure_count")) is int and attempt["failure_count"] > 0
            and bool(attempt.get("raw_receipt_manifest")) and _file_generation(path) == after)


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    from downloader.artifact_io import atomic_write_json
    atomic_write_json(path, dict(payload), durable=True)


def _publish_current_receipt(path, result, *, admissible=None):
    """Serialize competing read-only validators as well as writers of the latest close pointer."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_name(path.name + ".publish.lock").open("a+") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        previous = _json(path)
        day = result["expected_date"]
        previous_day = str(previous.get("expected_date") or "")
        stale = previous_day > day or (admissible is not None and not admissible())
        # An unqualified phase probe is not new financial evidence. Preserve
        # the accepted same-day result while exposing the failed probe separately.
        unqualified = (result.get("status") == "waiting_source" and previous_day == day
                       and previous.get("status") == "ok")
        if stale or unqualified:
            _atomic_json(path.with_name(path.stem + ".last_unapplied.json"), {
                "expected_date":day, "reason":"newer_session_or_source" if stale else "unqualified_probe",
                "observed_at_taipei":datetime.now(TAIPEI).isoformat(),
                "retained_phase":previous.get("source_publication_phase"), "attempt":result})
            return False
        _atomic_json(path, result)
        return True


def _phase_errors(
    receipt: Mapping[str, Any],
    *,
    phase: str,
    expected_date: str,
) -> list[str]:
    errors: list[str] = []
    if receipt.get("status") != "ok":
        errors.append("status is not ok")
    if str(receipt.get("phase") or "") != phase:
        errors.append(f"phase is not {phase}")
    publication_day = str(receipt.get("started_at_taipei") or "")[:10]
    if phase == "preopen_all":
        # A full next-morning publication can establish yesterday's accepted
        # close after an interrupted post-close sweep. Keep its real receipt
        # clock; it is a late close acceptance, never a backdated close event.
        if publication_day <= expected_date:
            errors.append("preopen publication must follow the completed session")
        if str(receipt.get("download_end_date") or "")[:10] != expected_date:
            errors.append("preopen download end_date does not match completed session")
    elif publication_day != expected_date:
        errors.append("receipt is not from the completed session date")
    summary = receipt.get("download_summary")
    if not isinstance(summary, Mapping):
        return [*errors, "download_summary is missing"]
    if str(summary.get("end_date") or "")[:10] != expected_date:
        errors.append("download end_date does not match completed session")
    if summary.get("daily_close_ready") is not True:
        errors.append("daily_close_ready is not true")
    if int(summary.get("blocking_failed_count") or 0) != 0:
        errors.append("blocking_failed_count is nonzero")
    if int(summary.get("incomplete_count") or 0) != 0:
        errors.append("incomplete_count is nonzero")
    selected = set(receipt.get("selected_datasets") or ())
    required = {"twse_daily_ohlcv", "tpex_daily_ohlcv"}
    if not required <= selected:
        errors.append("TWSE/TPEx official close datasets are not both selected")
    return errors


def _accepted_close_publication(
    publication_root: Path,
    *,
    expected_date: str,
    required_phase: str | None = None,
    live_root: Path | None = None,
) -> tuple[str | None, dict[str, Any], dict[str, list[str]]]:
    phases = (required_phase,) if required_phase else CLOSE_PHASES
    failures: dict[str, list[str]] = {}
    close_errors: list[str] = []
    if live_root is not None:
        for dataset in STOCK_CLOSE_SOURCES:
            actual = _max_date(live_root / f"{dataset}.parquet")
            if actual != expected_date:
                close_errors.append(
                    f"{dataset}: effective date {actual!r} != {expected_date}"
                )
    for phase in phases:
        assert phase is not None
        receipt = _json(publication_root / phase / "latest.json")
        errors = _phase_errors(
            receipt,
            phase=phase,
            expected_date=expected_date,
        )
        errors.extend(close_errors)
        if not errors:
            return phase, receipt, failures
        failures[phase] = errors
    if live_root is not None and required_phase in (None, "close_event") and not close_errors:
        evidence = _qualified_stock_close_events(publication_root, expected_date=expected_date,
                                                 live_root=live_root, dates_checked=True)
        if evidence is not None:
            return "close_event", evidence, failures
    return None, {}, failures


def _qualified_stock_close_events(publication_root, *, expected_date, live_root, dates_checked=False,
                                  observed=None):
    """Authorize a late stock close with the two canonical downloader ACKs.

    This recovers an interrupted/unrelated phase without advancing any
    execution clock or claiming the aggregate (e.g. TAIFEX) phase succeeded.
    """
    return qualified_stock_close_events(publication_root, expected_date=expected_date,
                                        live_root=live_root, dates_checked=dates_checked,
                                        observed=observed, max_date=_max_date)


def _max_date(path: Path) -> str | None:
    return stock_close_max_date(path)


def _derived_state(
    live_root: Path,
    *,
    expected_date: str,
    session_date: str | None = None,
) -> dict[str, Any]:
    close_dates = {
        "twse_close": _max_date(live_root / "twse_daily_ohlcv.parquet"),
        "tpex_close": _max_date(live_root / "tpex_daily_ohlcv.parquet"),
    }
    errors: list[str] = [
        f"{name}: effective date {value!r} != {expected_date}"
        for name, value in close_dates.items()
        if value != expected_date
    ]
    derived = _derived_data_status(
        live_root,
        expected_latest=expected_date,
        session_date=session_date or datetime.now(TAIPEI).date().isoformat(),
    )
    for name, rows in (derived.get("errors") or {}).items():
        errors.extend(f"{name}: {row}" for row in rows)
    dates = {**close_dates, **dict(derived.get("dates") or {})}
    if dates.get("stock_panel") == expected_date:
        errors.extend(
            _receipt_dependency_errors(
                live_root / "stocks" / "official_symbol_build_summary.json",
                live_root=live_root,
                keys=(
                    "source_receipts",
                    "fallback_source_receipts",
                    "legacy_source_receipts",
                    "lifecycle_source_receipts",
                    "session_calendar_receipt",
                    "session_calendar_summary_receipt",
                ),
            )
        )
    if dates.get("public_features") == expected_date:
        errors.extend(
            _receipt_dependency_errors(
                live_root
                / "features"
                / "tw_public_stock_daily.summary.json",
                live_root=live_root,
                keys=("source_receipts",),
                model_feature_inputs_only=True,
            )
        )
    return {
        "dates": dates,
        "derived_errors": dict(derived.get("errors") or {}),
        "errors": errors,
        "current": not errors,
    }


def _build_commands(
    *,
    live_root: Path,
    expected_date: str,
    workers: int,
    public_feature_incremental_days: int = 14,
) -> list[list[str]]:
    commands = _derived_data_commands(
        live_root=live_root,
        expected_latest=expected_date,
        workers=workers,
        public_feature_incremental_days=public_feature_incremental_days,
    )
    return commands


def main() -> int:
    args = parse_args()
    accept_only=getattr(args,'accept_current_only',False)
    if accept_only and args.force:raise ValueError('read-only close acceptance cannot force a rebuild')
    if args.workers <= 0:
        raise ValueError("--workers must be positive")
    if args.step_attempts <= 0:
        raise ValueError("--step-attempts must be positive")
    if args.step_retry_base_seconds < 0:
        raise ValueError("--step-retry-base-seconds must be non-negative")
    if args.public_feature_incremental_days < 0:
        raise ValueError("--public-feature-incremental-days must be non-negative")
    started = datetime.now(TAIPEI)
    live_root = args.live_root.expanduser().resolve(strict=True)
    publication_root = _repo_path(args.publication_root).resolve(strict=False)
    receipt_path = _repo_path(args.receipt).resolve(strict=False)
    expected_date = str(
        args.expected_date
        or _latest_completed_taiex_session(live_root, observed=started)
    )
    phase, publication, phase_failures = _accepted_close_publication(
        publication_root,
        expected_date=expected_date,
        required_phase=args.publication_phase,
        live_root=live_root,
    )
    steps: list[dict[str, Any]] = []
    if phase is None:
        payload = {
            "schema_version": 1,
            "status": "waiting_source",
            "reason": "publication_pending",
            "expected_date": expected_date,
            "observed_at_taipei": started.isoformat(),
            "publication_failures": phase_failures,
            "live_root": str(live_root),
            "opening_activation_required": False,
            "next_session_eligibility_required": False,
        }
        if not accept_only:_publish_current_receipt(receipt_path, payload)
        print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        return 75

    lock_path = live_root.parent / ".locks" / "tw-public-refresh.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_started = time.perf_counter()
    source_lease_mode = "shared"
    derived_validation_count = 0
    capacity_deferred = None
    deferred_builder = None
    event_close = publication.get("contract") == "stock_close_from_downloader_events_v1"

    def newest_source():
        # The source lease and derived validator separately check both physical
        # stock closes. Inspect only the small authoritative phase receipts here.
        selected, current, failures = _accepted_close_publication(publication_root, expected_date=expected_date)
        if selected is None and event_close:
            current = _qualified_stock_close_events(publication_root, expected_date=expected_date, live_root=live_root)
            if current is not None:
                selected = "close_event"
        return selected, current, failures

    def same_source(selected, current):
        if selected != phase or not current:
            return False
        if event_close:
            return (current.get("contract") == publication.get("contract")
                    and current.get("source_versions") == publication.get("source_versions")
                    and current.get("completed_at_taipei") == publication.get("completed_at_taipei"))
        return current == publication  # includes the original publication clock and input receipt

    def still_qualified() -> bool:
        nonlocal phase, publication, phase_failures, event_close
        selected, current, failures = newest_source()
        if same_source(selected, current):
            return True
        if selected and args.publication_phase is None:
            # This is before derived validation, never relabel an older result.
            phase, publication, phase_failures = selected, current, failures
            event_close = publication.get("contract") == "stock_close_from_downloader_events_v1"
            return True
        payload = {"schema_version": 1, "status": "waiting_source", "expected_date": expected_date,
                   "reason": "stock_close_source_changed_before_derived_work", "requested_phase":phase,
                   "current_phase":selected,
                   "observed_at_taipei": datetime.now(TAIPEI).isoformat()}
        if not accept_only:_publish_current_receipt(receipt_path, payload)
        print(json.dumps(payload), flush=True)
        return False

    def derived_state() -> dict[str, Any]:
        nonlocal derived_validation_count
        derived_validation_count += 1
        return _derived_state(
            live_root,
            expected_date=expected_date,
            session_date=started.date().isoformat(),
        )

    def source_date_matches(snapshot: dict[str, Any]) -> bool:
        # Phase receipts are immutable, but the canonical stock closes can
        # advance while a worker waits for the writer lease. Reuse the dated
        # checks from derived_state; a previous day may no longer build assets
        # or monopolize the current opening source fence.
        dates = snapshot["dates"]
        actual = {name: dates.get(name) for name in ("twse_close", "tpex_close")}
        if any(value != expected_date for value in actual.values()):
            payload = {"schema_version": 1, "status": "waiting_source",
                       "reason": "official_stock_close_date_changed",
                       "expected_date": expected_date, "actual_close_dates": actual,
                       "observed_at_taipei": datetime.now(TAIPEI).isoformat(),
                       "derived_commands_started": 0}
            if not accept_only:
                _publish_current_receipt(receipt_path, payload)
            print(json.dumps(payload, ensure_ascii=False), flush=True)
            return False
        return True

    with lock_path.open("a+", encoding="utf-8") as lock_handle:
        # An already-current close is a read, not a source publication. Keep
        # the same writer fence while allowing live/cache consumers to share it.
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_SH)
        lock_wait_ms = (time.perf_counter() - lock_started) * 1000.0
        if not still_qualified():
            return 75
        before = derived_state()
        if not source_date_matches(before):
            return 75
        if accept_only and not before["current"]:
            print(json.dumps({"status":"waiting_source","reason":"existing_derived_generation_is_not_current",
                              "expected_date":expected_date,"derived_commands_started":0}),flush=True)
            return 75
        if args.force or not before["current"]:
            # POSIX lock conversion can yield to a writer. Never use the old
            # read state to authorize a build after acquiring the write lease.
            upgrade_started = time.perf_counter()
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
            lock_wait_ms += (time.perf_counter() - upgrade_started) * 1000.0
            source_lease_mode = "exclusive"
            if not still_qualified():
                return 75
            before = derived_state()
            if not source_date_matches(before):
                return 75
        if args.force or not before["current"]:
            try:
                # Admit the same canonical filesystem before calling any
                # derivative downloader. The individual writers still guard
                # their full growth and recheck immediately before publishing.
                require_working_stream_headroom(live_root)
            except SourceWorkingCapacityDeferred as error:
                capacity_deferred = error.admission
        if (args.force or not before["current"]) and capacity_deferred is None:
            for name, status_label, command in zip(
                (
                    "refresh_corporate_action_reference",
                    "build_official_symbol_panel",
                    "refresh_corporate_action_entitlements",
                    "build_public_feature_panel",
                ),
                (
                    "corporate_action_reference",
                    "stock_panel",
                    "corporate_action_entitlements",
                    "public_features",
                ),
                _build_commands(
                    live_root=live_root,
                    expected_date=expected_date,
                    workers=args.workers,
                    public_feature_incremental_days=(
                        args.public_feature_incremental_days
                    ),
                ),
                strict=True,
            ):
                current = derived_state()
                current_errors = current.get("derived_errors") or {}
                if not args.force and not current_errors.get(status_label):
                    continue
                step_started = time.perf_counter()
                attempts: list[dict[str, Any]] = []
                completed: subprocess.CompletedProcess[Any] | None = None
                entitlement_attempt = (live_root / "tw_corporate_action_entitlements.attempt.summary.json"
                                       if name == "refresh_corporate_action_entitlements" else None)
                for attempt in range(1, int(args.step_attempts) + 1):
                    attempt_started = time.perf_counter()
                    prior_attempt = _file_generation(entitlement_attempt) if entitlement_attempt else None
                    completed = subprocess.run(command, cwd=REPO_ROOT, check=False)
                    attempt_elapsed = time.perf_counter() - attempt_started
                    refreshed = derived_state()
                    remaining = list(
                        (refreshed.get("derived_errors") or {}).get(
                            status_label,
                            (),
                        )
                    )
                    attempts.append(
                        {
                            "attempt": attempt,
                            "return_code": int(completed.returncode),
                            "elapsed_seconds": round(attempt_elapsed, 3),
                            "remaining_errors": remaining,
                        }
                    )
                    if completed.returncode == 0 and not remaining:
                        break
                    if (entitlement_attempt and completed.returncode == 2
                            and _new_entitlement_failure(entitlement_attempt, prior_attempt, expected_date)):
                        # This child already spent its per-request retries and
                        # recorded the exact incomplete generation. Release the
                        # source lease; the existing durable source-event retry
                        # lane can reattempt without monopolizing the readers.
                        attempts[-1]["retry_deferred"] = "official_entitlements_incomplete"
                        break
                    if (name in {"build_official_symbol_panel", "build_public_feature_panel"}
                            and completed.returncode == 75):
                        # Only these builders reserve exit 75 for typed capacity
                        # deferral. Release the lease without promoting stale
                        # inputs or immediately starting this builder again.
                        attempts[-1]["retry_deferred"] = "capacity"
                        deferred_builder = name
                        break
                    if attempt < int(args.step_attempts):
                        delay = min(
                            30.0,
                            float(args.step_retry_base_seconds)
                            * (2 ** (attempt - 1)),
                        )
                        if delay > 0:
                            time.sleep(delay)
                assert completed is not None
                steps.append(
                    {
                        "step": name,
                        "return_code": int(completed.returncode),
                        "attempt_count": len(attempts),
                        "attempts": attempts,
                        "elapsed_seconds": round(
                            time.perf_counter() - step_started, 3
                        ),
                    }
                )
                if (
                    completed.returncode != 0
                    or attempts[-1]["remaining_errors"]
                ):
                    break
        # No writer can change a validated generation under either lease. If
        # we did not build anything, repeating all hashes/date scans adds no
        # new evidence. Stale/failed paths still require their final validation.
        after = before if capacity_deferred is not None or (before["current"] and not steps) else derived_state()

        # Publish the acceptance before relinquishing the source generation.
        status = "ok" if after["current"] and all(
            int(row["return_code"]) == 0 for row in steps
        ) else "failed"
        if capacity_deferred is not None or deferred_builder is not None:
            status = "capacity_deferred"
        payload = {
            "schema_version": 1,
            "status": status,
            "expected_date": expected_date,
            "started_at_taipei": started.isoformat(),
            "completed_at_taipei": datetime.now(TAIPEI).isoformat(),
            "source_publication_phase": phase,
            "source_publication_receipt": (publication["source_event_receipt"] if event_close
                                           else str(publication_root / phase / "latest.json")),
            "source_publication_completed_at_taipei": publication.get(
                "completed_at_taipei"
            ),
            "live_root": str(live_root),
            "lock_wait_ms": round(lock_wait_ms, 3),
            "derived_validation_contract": "completed_session_read_then_write_v2",
            "derived_validation_count": derived_validation_count,
            "source_lease_mode": source_lease_mode,
            "before": before,
            "after": after,
            "steps": steps,
            "reused": status == "ok" and not steps,
            "price_anchor": "official_session_close",
            "opening_activation_required": False,
            "next_session_eligibility_required": False,
            "packed_materialization_required": False,
        }
        if event_close:
            payload["source_publication_evidence"] = publication
            payload["aggregate_publication_failures"] = phase_failures
        if capacity_deferred is not None:
            payload.update(capacity_admission=capacity_deferred, derived_commands_started=0)
        elif deferred_builder is not None:
            # A worker may reach a second capacity fence after the parent's
            # admission passed. Publish that typed deferral through the same
            # receipt/exit-code pair consumed by the canonical retry owner.
            # The builder's journal owns the exact probe reason; a pending
            # measurement is not proof that physical space is exhausted.
            payload.update(
                capacity_admission={"state": "deferred", "reason": "builder_capacity_deferred",
                                    "step": deferred_builder},
                derived_commands_started=sum(row["attempt_count"] for row in steps),
            )
        if not _publish_current_receipt(receipt_path, payload, admissible=lambda: same_source(*newest_source()[:2])):
            print(json.dumps({"status":"superseded", "expected_date":expected_date,
                              "source_publication_phase":phase, "receipt_replaced":False}), flush=True)
            return 75
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
    return 0 if status == "ok" else 75 if status == "capacity_deferred" else 1


if __name__ == "__main__":
    raise SystemExit(main())
