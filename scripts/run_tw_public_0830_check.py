#!/usr/bin/env python3
"""Accept and receipt the mutable TW public live root by 08:30.

Opening inference reads the catalog-owned live root directly.  Downloaders and
builders atomically replace individual outputs in that tree; this gate must
never publish or materialize a packed release.  Packed publication is an
independent, post-open cold-backup workflow.
"""

from __future__ import annotations

import argparse
from datetime import datetime, time as wall_time, timedelta
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid
from typing import Any, Iterator, Mapping, TextIO
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.download_tw_public_data import DEFAULT_DATASETS  # noqa: E402
from scripts.check_tw_day_trade_preopen_readiness import _session_contract  # noqa: E402
from stockagent.data.tw_public_features import (  # noqa: E402
    _release_feature_content_receipt,
    _session_calendar_content_receipt,
)
from stockagent.data.parquet_lineage import ParquetLineage  # noqa: E402
from stockagent.data.tw_public_source_receipts import (  # noqa: E402
    DERIVED_INPUT_RECEIPTS,
    event_monitor_errors,
    feature_receipt_is_archive_only,
    matched_source_names as _matched_source_names,
    model_feature_receipt_exclusions,
)
from scripts.watch_tw_public_publication_group import (  # noqa: E402
    opening_retry_deferral,
    _latest_completed_taiex_session,
    _preopen_acceptance_errors,
)
from stockagent.live.tw_day_trade_simulation import (  # noqa: E402
    require_exact_session_eligibility,
)
from stockagent.live.tw_public_capacity_admission import publication_capacity_deferral  # noqa: E402
from stockagent.live.tw_public_opening_revision import (  # noqa: E402
    active_opening_revision_freeze,
    create_opening_revision_freeze,
    opening_revision_gate_path,
)


TAIPEI = ZoneInfo("Asia/Taipei")
AUDIT_CODE_DEPENDENCIES = (
    "scripts/audit_tw_public_data_layer.py",
    "scripts/build_tw_official_symbol_parquets.py",
    "scripts/build_tw_public_training_features.py",
    "stockagent/data/tw_public_incremental.py",
    "stockagent/data/tw_public_features.py",
    "stockagent/data/tw_public_source_receipts.py",
    "stockagent/data/panel.py",
    "stockagent/data/panel_cache.py",
    "stockagent/data/panel_chunks.py",
    "stockagent/data_sync/cache_capacity.py",
    "stockagent/data_sync/completed_forward_capacity.py",
    "stockagent/data_sync/materialized_cache.py",
    "stockagent/data_sync/immutable_cache_files.py",
    "stockagent/data_sync/windows_cold_io.py",
    "stockagent/data_sync/recovery_queue.py",
    "configs/training_rescue.json",
    "configs/data_sync/cache_capacity.json",
    "configs/data_sync/tw_day_trade_signal_storage.json",
)


def _downgrade_refresh_lock_for_audit(lock_handle: TextIO) -> None:
    """Fence completed writes while allowing concurrent live panel readers.

    The audit only reads canonical inputs and writes cache/report artifacts.
    A shared lease still excludes source writers. Lock conversion can yield to
    a waiting writer, so callers revalidate derived dependencies after it and
    retain the final shared revision/receipt fence before acceptance.
    """

    fcntl.flock(lock_handle.fileno(), fcntl.LOCK_SH)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config",
        type=Path,
        default=Path(
            "configs/deployments/"
            "tw_day_trade_multi_basis_projection_l1_gelu_fold11.yaml"
        ),
    )
    parser.add_argument(
        "--live-root", type=Path, default=Path("/srv/stockagent-live/data_tw_public")
    )
    parser.add_argument(
        "--publication-receipt",
        type=Path,
        default=Path(
            "artifacts/data_refresh/tw_public/publications/preopen_all/latest.json"
        ),
    )
    parser.add_argument(
        "--eligibility-receipt",
        type=Path,
        default=Path("artifacts/data_refresh/tw_day_trade_eligibility/latest.json"),
    )
    parser.add_argument(
        "--event-receipt",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/events/latest.json"),
    )
    parser.add_argument(
        "--receipt",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/0830/latest.json"),
    )
    parser.add_argument(
        "--audit-root",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/0830/audit"),
    )
    parser.add_argument(
        "--event-settle-seconds",
        type=float,
        default=70.0,
        help="wait for the source-event daemon to apply a just-observed revision",
    )
    parser.add_argument("--force", action="store_true")
    return parser.parse_args()


def _repo_path(path: Path) -> Path:
    return path if path.is_absolute() else REPO_ROOT / path


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _json(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def refresh_command(_config: Path, *, force: bool = False) -> list[str]:
    command = [
        sys.executable,
        str(REPO_ROOT / "scripts" / "watch_tw_public_publication_group.py"),
        "--phase",
        "preopen_all",
    ]
    if force:
        command.extend(["--auto-window-minutes", "1440"])
    return command


def _accepted_source_names() -> frozenset[str]:
    """Exact approved data roster, independent of order, model weights, or today's HTTP results."""
    return frozenset(DEFAULT_DATASETS)


def _publication_errors(
    receipt: Mapping[str, Any],
    *,
    session_date: str,
    expected_latest: str,
) -> list[str]:
    failures: list[str] = []
    if receipt.get("status") != "ok":
        failures.append("preopen publication status is not ok")
    if str(receipt.get("phase") or "") != "preopen_all":
        failures.append("preopen publication phase is not preopen_all")
    if str(receipt.get("started_at_taipei") or "")[:10] != session_date:
        failures.append("preopen publication is not from this Taipei session")
    required = _accepted_source_names()
    if (type(receipt.get("selected_dataset_count")) is not int
            or receipt["selected_dataset_count"] != len(required)
            or not _matched_source_names(receipt.get("selected_datasets"), required)):
        failures.append("preopen publication does not cover all registered datasets")
    failures.extend(
        _preopen_acceptance_errors(
            receipt.get("download_summary"),
            expected_end_date=expected_latest,
            expected_dataset_count=len(required),
        )
    )
    promoted = receipt.get("promoted_live_metadata")
    if not isinstance(promoted, list) or len(promoted) != 3:
        failures.append("accepted preopen metadata was not promoted to the live tree")
    return failures


def _pending_exact_eligibility_for_bulk(
    receipt: Mapping[str, Any], *, live_root: Path, observed: datetime,
) -> dict[str, Any] | None:
    """Let a freshly observed pair of rules use the existing write lease first."""
    if observed.utcoffset() is None:
        return None
    local = observed.astimezone(TAIPEI)
    day = local.date().isoformat()
    if (not wall_time(5, 30) <= local.time() < wall_time(9, 15)
            or receipt.get("status") != "waiting_source"
            or receipt.get("observed_rule_date") != day
            or receipt.get("minimum_acceptable_rule_date") != day
            or receipt.get("live_root") != str(live_root)):
        return None
    try:
        updated, both, twse, tpex = (datetime.fromisoformat(receipt[key]) for key in (
            "updated_at", "both_sources_observed_at", "first_twse_observed_at", "first_tpex_observed_at"))
        if (any(stamp.utcoffset() is None for stamp in (updated, both, twse, tpex))
                or not max(twse, tpex) <= both <= updated <= local
                or local - updated > timedelta(minutes=15)):
            return None
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    return {"reason": "exact_session_eligibility_writer_priority", "trading_date": day,
            "both_official_sources_observed_at": both.isoformat(), "receipt_updated_at": updated.isoformat(),
            "eligibility_written": False, "broad_refresh_attempted": False}


def _write_publication_deferral(receipt_path, *, started, expected_latest, session_state,
                               publication_failures, kind, evidence):
    finished = datetime.now(TAIPEI)
    payload = {
        "schema_version": 3,
        "status": f"waiting_{kind}",
        "started_at_taipei": started.isoformat(),
        "completed_at_taipei": finished.isoformat(),
        "elapsed_seconds": (finished - started).total_seconds(),
        "deadline_taipei": f"{started.date().isoformat()}T08:30:00+08:00",
        "expected_latest_date": expected_latest,
        "session_state": session_state,
        kind: evidence,
        "failures": [f"{kind}:{evidence['reason']}"],
        "publication_failures": publication_failures,
        "steps": [{"step": f"{kind}_admission", "status": "deferred"}],
        "acceptance": {
            "subprocess_ok": False,
            "same_session_eligibility": False,
            "strict_model_safety_audit": False,
            "live_root_receipt_fresh": False,
        },
    }
    _atomic_json(receipt_path.parent / "runs" / (started.strftime("%Y%m%dT%H%M%S%f") + ".json"), payload)
    _atomic_json(receipt_path, payload)
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))


def _event_monitor_errors(
    receipt: Mapping[str, Any], *, observed: datetime
) -> list[str]:
    return event_monitor_errors(receipt, expected=_accepted_source_names(), observed=observed)


def _wait_for_event_monitor(
    receipt_path: Path,
    *,
    timeout_seconds: float,
) -> tuple[dict[str, Any], list[str], float]:
    """Wait through the event daemon's bounded download-retry interval."""

    started = time.monotonic()
    deadline = started + max(0.0, float(timeout_seconds))
    while True:
        receipt = _json(receipt_path)
        errors = _event_monitor_errors(receipt, observed=datetime.now(TAIPEI))
        if not errors or time.monotonic() >= deadline:
            return receipt, errors, time.monotonic() - started
        time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))


def _event_settle_plan(publication, publication_failures, *, observed, configured):
    """A fixed failed publication cannot be rescued by polling a different receipt."""
    if publication_failures:
        defer = opening_retry_deferral(publication, observed=observed, selected=_accepted_source_names())
        if defer is not None:
            # Only when the same-session full group is already in the canonical
            # opening-reader cooldown. Preserve both event observations and the
            # final source lease; this changes neither evidence nor retry policy.
            return 0.0, {"step": "source_event_wait_policy", "status": "observe_without_wait",
                         "reason": defer["reason"], "not_before": defer["not_before"],
                         "failed_publication_completed_at": defer["prior_attempt_completed"],
                         "configured_seconds_per_check": configured}
    return configured, None


def _same_session_accepted(
    snapshot: Mapping[str, Any] | None, *, trading_date: str
) -> bool:
    if not snapshot:
        return False
    same_session = snapshot.get("same_session_eligibility")
    if not isinstance(same_session, Mapping):
        return False
    if str(same_session.get("trading_date") or "") != trading_date:
        return False
    venues = same_session.get("venues")
    if not isinstance(venues, Mapping) or set(venues) != {"twse", "tpex"}:
        return False
    return all(
        isinstance(row, Mapping)
        and row.get("covered") is True
        and str(row.get("target_date") or "") == trading_date
        for row in venues.values()
    )


def _derived_refresh_blockers(failures: list[str]) -> list[str]:
    """Eligibility gates activation, not completed-session derived warm-up."""

    return [
        failure
        for failure in failures
        if not str(failure).startswith("eligibility:")
    ]


def _defer_opening_bulk_step(step: str, observed: datetime, required: bool = False) -> bool:
    """Defer optional work, never a missing day-trade input or acceptance.

    Required source rebuilding and the strict audit remain coordinated by the
    existing exclusive-write/shared-read lease; hiding the work until 09:10
    cannot make an otherwise unready opening runnable.  Current artifacts
    and accepted audits are still reused before reaching these calls.
    """

    if required:
        return False

    if step not in {
        "refresh_corporate_action_reference",
        "build_official_symbol_panel",
        "build_public_feature_panel",
        "strict_model_safety_audit",
    }:
        return False
    local = observed.astimezone(TAIPEI)
    minute = local.hour * 60 + local.minute
    return 8 * 60 + 40 <= minute < 9 * 60 + 10


def _audit_command(
    *, config: Path, live_root: Path, output_dir: Path
) -> list[str]:
    return [
        sys.executable,
        str(REPO_ROOT / "scripts" / "audit_tw_public_data_layer.py"),
        "--config",
        str(config),
        "--parquet-root",
        str(live_root / "stocks"),
        "--public-dir",
        str(live_root),
        "--public-feature-path",
        str(live_root / "features" / "tw_public_stock_daily.parquet"),
        "--output-dir",
        str(output_dir),
        "--build-panel",
        "--allow-uncached-panel-on-capacity",
        "--strict",
        "--require-live-selected-features",
    ]


def _audit_live_dependencies(live_root: Path) -> tuple[Path, ...]:
    return (
        live_root / "download_summary.json",
        live_root / "tw_short_sale_download_report.json",
        live_root / "twse_taiex_ohlc.summary.json",
        live_root / "tw_corporate_action_reference.summary.json",
        live_root / "tw_corporate_action_entitlements.summary.json",
        live_root / "stocks" / "official_symbol_build_summary.json",
        live_root / "stocks" / "official_symbol_build_report.csv",
        live_root / "features" / "tw_public_stock_daily.summary.json",
    )


def _audit_dependency_state(*, config: Path, live_root: Path) -> dict[str, Any]:
    """Fingerprint small authoritative receipts that define one full audit."""

    paths = (config, *(REPO_ROOT / relative for relative in AUDIT_CODE_DEPENDENCIES),
             *_audit_live_dependencies(live_root))
    receipts: list[dict[str, Any]] = []
    for path in paths:
        stat = path.stat()
        receipts.append(
            {
                "path": str(path),
                "size": int(stat.st_size),
                "sha256": _sha256_file(path),
            }
        )
    encoded = json.dumps(
        receipts,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    return {
        "sha256": hashlib.sha256(encoded).hexdigest(),
        "receipts": receipts,
    }


def _reusable_audit(
    cache_path: Path,
    *,
    expected_latest: str,
    dependency_sha256: str,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    receipt = _json(cache_path)
    if (
        receipt.get("status") != "ok"
        or receipt.get("expected_latest_date") != expected_latest
        or receipt.get("dependency_sha256") != dependency_sha256
        or receipt.get("model_safe") is not True
    ):
        return None
    summary_path = Path(str(receipt.get("audit_summary_path") or ""))
    if not summary_path.is_absolute():
        summary_path = REPO_ROOT / summary_path
    try:
        if _sha256_file(summary_path) != receipt.get("audit_summary_sha256"):
            return None
    except OSError:
        return None
    summary = _json(summary_path)
    if summary.get("model_safe") is not True:
        return None
    return summary, receipt


def _write_audit_cache(
    cache_path: Path,
    *,
    expected_latest: str,
    dependency_state: Mapping[str, Any],
    summary_path: Path,
    audit: Mapping[str, Any],
) -> None:
    payload = {
        "schema_version": 1,
        "status": "ok",
        "accepted_at_taipei": datetime.now(TAIPEI).isoformat(),
        "expected_latest_date": expected_latest,
        "dependency_sha256": dependency_state.get("sha256"),
        "dependencies": dependency_state.get("receipts"),
        "audit_summary_path": str(summary_path),
        "audit_summary_sha256": _sha256_file(summary_path),
        "model_safe": audit.get("model_safe") is True,
    }
    _atomic_json(cache_path, payload)


def _audit_revision_errors(
    *,
    derived_status: Mapping[str, Any],
    audited_dependency_state: Mapping[str, Any],
    final_dependency_state: Mapping[str, Any],
) -> list[str]:
    errors: list[str] = []
    if derived_status.get("current") is not True:
        errors.append("derived data changed or became stale after audit")
    audited = str(audited_dependency_state.get("sha256") or "")
    current = str(final_dependency_state.get("sha256") or "")
    if not audited:
        errors.append("audit dependency revision was not observed; acceptance remains unverified")
    elif not current:
        errors.append("current live-root dependency revision is unavailable")
    elif audited != current:
        errors.append(
            "live-root dependency revision changed after audit; retry convergence"
        )
    return errors


def _event_applied_versions(receipt: Mapping[str, Any]) -> dict[str, str]:
    """Return the stable source revision, excluding probe/heartbeat metadata."""

    datasets = receipt.get("datasets")
    if not isinstance(datasets, Mapping):
        return {}
    versions: dict[str, str] = {}
    for name, row in datasets.items():
        version = row.get("applied_version") if isinstance(row, Mapping) else None
        if not isinstance(name, str) or not isinstance(version, str) or not version.strip():
            return {}
        versions[name] = version
    return versions


def _reusable_session_acceptance(
    candidate: Mapping[str, Any],
    *,
    session_date: str,
    expected_latest: str,
    event_receipt: Mapping[str, Any],
    dependency_sha256: str,
    observed: datetime | None = None,
) -> bool:
    """Prove a completed same-session acceptance still names this revision."""

    acceptance = candidate.get("acceptance")
    final_dependency = candidate.get("final_audit_dependency_state")
    accepted_event = candidate.get("event_monitor")
    if not all(
        (
            candidate.get("status") == "ok",
            str(candidate.get("started_at_taipei") or "")[:10] == session_date,
            candidate.get("expected_latest_date") == expected_latest,
            isinstance(acceptance, Mapping),
            isinstance(final_dependency, Mapping),
            isinstance(accepted_event, Mapping),
        )
    ):
        return False
    required = (
        "subprocess_ok",
        "live_root_receipt_fresh",
        "live_root_status_ok",
        "live_root_verified",
        "coverage_complete",
        "same_session_eligibility",
        "source_event_monitor",
        "strict_model_safety_audit",
    )
    current_versions = _event_applied_versions(event_receipt)
    roster_flags = [acceptance[name] for name in ("all_registered_sources", "all_156_sources")
                    if name in acceptance]
    return bool(
        all(acceptance.get(name) is True for name in required)
        # Legacy schema-3 consumers use the old field name. It is never the
        # roster proof: the actual named source generations must still match.
        and roster_flags and all(flag is True for flag in roster_flags)
        and acceptance.get("runtime_materialization_required") is False
        and acceptance.get("runtime_materialized_snapshot") is False
        and str(final_dependency.get("sha256") or "") == dependency_sha256
        and not _event_monitor_errors(
            event_receipt, observed=observed or datetime.now(TAIPEI)
        )
        and current_versions == _event_applied_versions(accepted_event)
        and set(current_versions) == _accepted_source_names()
        and all(current_versions.values())
    )


def _accepted_session_candidates(receipt_path: Path, session_date: str) -> Iterator[dict[str, Any]]:
    """Return newest receipts first, including a run hidden by a later retry."""

    yield _json(receipt_path)
    yield _json(receipt_path.with_name("accepted.json"))
    runs = receipt_path.parent / "runs"
    if runs.is_dir():
        # Each archived run's filename is its Taipei start. Older dates
        # cannot qualify for same-session reuse. Do not reopen months of
        # full audit receipts on the first morning attempt.
        prefix = datetime.fromisoformat(session_date).strftime("%Y%m%d")
        for path in sorted(runs.glob(f"{prefix}T*.json"), reverse=True):
            yield _json(path)


def _accepted_live_dependency_sha(gate: Mapping[str, Any], live_root: Path) -> str | None:
    """Recheck the data generation from a separately pinned consumer."""
    state = gate.get("final_audit_dependency_state") or {}
    members = state.get("receipts")
    if not isinstance(members, list) or not all(isinstance(row, dict) for row in members):
        return None
    paths = {row.get("path"): row for row in members}
    if len(paths) != len(members):
        return None
    actual = hashlib.sha256(json.dumps(members, ensure_ascii=False, sort_keys=True,
                                      separators=(",", ":")).encode()).hexdigest()
    if actual != state.get("sha256"):
        return None
    # The authority has verified its own code/config under the final lease.
    # Do not hash the Discord release's mounted copies in its place.
    for path in _audit_live_dependencies(live_root):
        row = paths.get(str(path))
        if not row or row.get("size") != path.stat().st_size or row.get("sha256") != _sha256_file(path):
            return None
    return actual


def accepted_preopen_reference(*, repo_root: Path, parquet_root: Path, session_date: str,
                               expected_latest: str, observed: datetime):
    """Check the exact 08:30 acceptance, not merely the presence of downloads.

    The caller holds the normal TW source read lease. Use the authority's
    audit receipt and recheck live dependencies, never substitute Discord's
    mounted code for the authority's implementation proof.
    """
    from stockagent.live.tw_day_trade_daily_references import (
        ReferenceGeneration,
        clock,
        generation_digest,
    )

    base = repo_root / "artifacts/data_refresh/tw_public"
    live_root = parquet_root.resolve().parent
    for name in ("accepted.json", "latest.json"):
        gate = _json(base / "0830" / name)
        if (gate.get("schema_version") == 3 and gate.get("status") == "ok"
                and str(gate.get("started_at_taipei") or "")[:10] == session_date
                and gate.get("expected_latest_date") == expected_latest):
            break
    else:
        return None
    runtime = gate.get("live_runtime") or {}
    if (runtime.get("authority") != "catalog_mutable_live_root"
            or Path(runtime.get("active_target") or ".").resolve() != live_root
            or (gate.get("derived_data_status_final") or {}).get("current") is not True
            or (gate.get("audit") or {}).get("model_safe") is not True):
        return None
    try:
        accepted_at = clock(gate.get("completed_at_taipei"))
        if accepted_at.date().isoformat() != session_date or accepted_at > observed:
            return None
        dependency_sha = _accepted_live_dependency_sha(gate, live_root)
        if not dependency_sha:
            return None
        event = _json(base / "events/latest.json")
        if not _reusable_session_acceptance(
            gate, session_date=session_date, expected_latest=expected_latest, event_receipt=event,
            dependency_sha256=dependency_sha, observed=observed,
        ):
            return None
        return ReferenceGeneration(
            "preopen", session_date, expected_latest,
            generation_digest({"audit": dependency_sha, "sources": _event_applied_versions(event)}),
            accepted_at.isoformat(),
        )
    except (OSError, TypeError, ValueError):
        return None


def _reuse_accepted_session(
    *,
    receipt_path: Path,
    started: datetime,
    session_date: str,
    expected_latest: str,
    event_receipt: Mapping[str, Any],
    dependency_sha256: str,
    live_root: Path | None = None,
) -> dict[str, Any] | None:
    """Refresh the accepted receipt without repeating a full panel audit."""

    for candidate in _accepted_session_candidates(receipt_path, session_date):
        if not _reusable_session_acceptance(
            candidate,
            session_date=session_date,
            expected_latest=expected_latest,
            event_receipt=event_receipt,
            dependency_sha256=dependency_sha256,
        ):
            continue
        payload = json.loads(json.dumps(candidate, ensure_ascii=False))
        verified_at = datetime.now(TAIPEI)
        # The caller passes live_root only with both the source read lock and
        # the opening publication gate held. An exact early acceptance can
        # be reused at 08:20 without silently skipping the stable handoff.
        if live_root is not None:
            freeze = active_opening_revision_freeze(live_root, observed=verified_at)
            if not freeze:
                freeze = create_opening_revision_freeze(
                    live_root, observed=verified_at,
                    owner={"service": "tw-public-0830-check", "pid": os.getpid()},
                )
            if freeze:
                payload["opening_revision_freeze"] = freeze
        payload["last_verified_at_taipei"] = verified_at.isoformat()
        payload["last_verification_elapsed_seconds"] = (
            verified_at - started
        ).total_seconds()
        payload["event_monitor"] = dict(event_receipt)
        payload["reuse"] = {
            "status": "ok",
            "reason": "same_session_source_and_dependency_revision_unchanged",
            "original_completed_at_taipei": candidate.get(
                "completed_at_taipei"
            ),
        }
        payload["steps"] = [
            {
                "step": "reuse_accepted_session_revision",
                "status": "ok",
                "dependency_sha256": dependency_sha256,
            }
        ]
        _atomic_json(receipt_path, payload)
        _atomic_json(receipt_path.with_name("accepted.json"), payload)
        run_path = receipt_path.parent / "runs" / (
            started.strftime("%Y%m%dT%H%M%S%f") + ".json"
        )
        _atomic_json(run_path, payload)
        return payload
    return None


def _try_reuse_accepted_preopen(*, config: Path, live_root: Path, event_path: Path,
                                receipt_path: Path, started: datetime, expected_latest: str):
    """Reuse a truly identical acceptance, without racing an official writer."""
    session_date = started.astimezone(TAIPEI).date().isoformat()
    gate = opening_revision_gate_path(live_root)
    gate.parent.mkdir(parents=True, exist_ok=True)
    source_lock = gate.with_name("tw-public-refresh.lock")
    try:
        # Same lock order as the source monitor and cold acceptance path.
        with gate.open("a+", encoding="utf-8") as publication_lease:
            fcntl.flock(publication_lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            with source_lock.open("a+", encoding="utf-8") as source_lease:
                fcntl.flock(source_lease.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
                current_event = _json(event_path)
                dependency_state = _audit_dependency_state(config=config, live_root=live_root)
                eligibility = require_exact_session_eligibility(
                    rule_data_dir=live_root, parquet_root=live_root / "stocks",
                    trading_date=started.astimezone(TAIPEI).date(),
                )
                if (not _same_session_accepted({"same_session_eligibility": {
                        "trading_date": session_date, "venues": eligibility,
                    }}, trading_date=session_date)
                    or (REPO_ROOT / "data_tw_public").resolve(strict=True) != live_root):
                    return None
                return _reuse_accepted_session(
                    receipt_path=receipt_path, started=started, session_date=session_date,
                    expected_latest=expected_latest, event_receipt=current_event,
                    dependency_sha256=str(dependency_state.get("sha256") or ""), live_root=live_root,
                )
    except (OSError, RuntimeError, ValueError):
        return None


def _derived_data_commands(
    *,
    live_root: Path,
    expected_latest: str,
    workers: int = 8,
    public_feature_incremental_days: int = 14,
) -> list[list[str]]:
    """Build every dated derived layer consumed by live model inference."""

    stock_root = live_root / "stocks"
    public_feature_path = live_root / "features" / "tw_public_stock_daily.parquet"
    commands = [
        [
            sys.executable,
            str(
                REPO_ROOT
                / "downloader"
                / "download_tw_corporate_action_reference.py"
            ),
            "--output-dir",
            str(live_root),
            "--mode",
            "daily",
            "--start-year",
            "2000",
            "--end-date",
            expected_latest,
            "--workers",
            str(max(1, int(workers))),
            "--timeout",
            "20",
            "--retries",
            "2",
        ],
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "build_tw_official_symbol_parquets.py"),
            "--input-dir",
            str(live_root),
            "--output-dir",
            str(stock_root),
            "--end-date",
            expected_latest,
            "--workers",
            str(max(1, int(workers))),
            "--allow-daily-publication-lag",
        ],
        [
            sys.executable,
            str(
                REPO_ROOT
                / "downloader"
                / "download_tw_corporate_action_entitlements.py"
            ),
            "--output-dir",
            str(live_root),
            "--reference",
            str(live_root / "tw_corporate_action_reference.parquet"),
            "--universe-report",
            str(stock_root / "official_symbol_build_report.csv"),
            "--start-date",
            "2014-01-01",
            "--end-date",
            expected_latest,
            "--mode",
            "daily",
            "--finlab-etf-corroboration-root",
            str(REPO_ROOT / "data_finlab"),
            "--same-session-receipt-dir",
            str(live_root / "execution_actions"),
            "--timeout",
            "20",
            "--retries",
            "5",
            "--workers",
            str(max(1, int(workers))),
            "--request-interval",
            "0.5",
        ],
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "build_tw_public_training_features.py"),
            "--input-dir",
            str(live_root),
            "--output-path",
            str(public_feature_path),
            "--symbols-root",
            str(stock_root),
            "--end-date",
            expected_latest,
            "--allow-daily-publication-lag",
        ],
    ]
    if int(public_feature_incremental_days) > 0:
        commands[-1].extend(
            [
                "--incremental-tail-days",
                str(int(public_feature_incremental_days)),
                "--incremental-auto",
            ]
        )
    return commands


def _run_derived_command(command: list[str], *, step_name: str, steps: list[dict[str, Any]]):
    """Optional parser-cache admission must not veto the canonical parser.

    The symbol builder reserves cache growth before writing it and reports
    CapacityDeferred as 75. Retry once with its existing full-parser option,
    not a smaller dataset or a lower reserve. Any required output reservation
    still applies and can defer this second attempt as well.
    """
    started = time.perf_counter()
    completed = subprocess.run(command, cwd=REPO_ROOT, check=False)
    if (completed.returncode != 75 or len(command) < 2
            or command[1] != str(REPO_ROOT / "scripts/build_tw_official_symbol_parquets.py")
            or "--no-source-cache" in command):
        return completed
    uncached = [argument for argument in command if argument != "--incremental-merge-cache"]
    uncached.append("--no-source-cache")
    steps.append({"step": "optional_symbol_source_cache_fallback",
        "owner_step": step_name, "status": "retry_without_optional_cache_write",
        "original_return_code": completed.returncode,
        "elapsed_seconds": round(time.perf_counter() - started, 3),
        "policy": "one_full_canonical_parser_retry_no_reserve_override_v1"})
    print("[tw-public-0830] symbol cache admission deferred; retry full canonical parser without cache writes", flush=True)
    return subprocess.run(uncached, cwd=REPO_ROOT, check=False)


def _derived_data_dates(live_root: Path) -> dict[str, str | None]:
    """Read effective dates without trusting file mtimes or old receipts."""

    try:
        import polars as pl
        from stockagent.data.polars_io import scan_parquet
    except ImportError:
        return {
            "corporate_action_reference": None,
            "corporate_action_entitlements": None,
            "stock_panel": None,
            "public_features": None,
        }

    reference_summary = _json(live_root / "tw_corporate_action_reference.summary.json")
    entitlement_summary = _json(
        live_root / "tw_corporate_action_entitlements.summary.json"
    )
    dates: dict[str, str | None] = {
        "corporate_action_reference": str(reference_summary.get("end_date") or "")
        or None,
        "corporate_action_entitlements": str(
            entitlement_summary.get("coverage_end") or ""
        )
        or None,
    }
    for label, path in (
        ("stock_panel", live_root / "stocks" / "2330_features.parquet"),
        (
            "public_features",
            live_root / "features" / "tw_public_stock_daily.parquet",
        ),
    ):
        try:
            value = (
                scan_parquet(path)
                .select(pl.col("date").cast(pl.Date, strict=False).max())
                .collect()
                .item()
            )
        except Exception:
            value = None
        dates[label] = value.isoformat() if value is not None else None
    return dates


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _receipt_dependency_errors(
    summary_path: Path,
    *,
    live_root: Path,
    keys: tuple[str, ...],
    model_feature_inputs_only: bool = False,
) -> list[str]:
    """Verify recorded inputs, including same-date upstream revisions."""

    summary = _json(summary_path)
    if not summary:
        return [f"missing summary: {summary_path}"]
    archive_only = model_feature_receipt_exclusions(summary) if model_feature_inputs_only else frozenset()
    errors: list[str] = []
    # Deduplicate only identical claims, not merely the path. Two references
    # to one file can carry different expected hashes, sizes, semantic bases,
    # or key scopes; silently skipping the later claim would certify a
    # contradictory or unauthorized receipt.
    checked: set[tuple[Path, str, str, str, str, str]] = set()
    for key in keys:
        payload = summary.get(key)
        if isinstance(payload, Mapping):
            receipts = [payload]
        elif isinstance(payload, list):
            receipts = [row for row in payload if isinstance(row, Mapping)]
        else:
            continue
        for receipt in receipts:
            if key == "source_receipts" and feature_receipt_is_archive_only(receipt, archive_only):
                continue
            raw_path = receipt.get("path") or receipt.get("name")
            expected_sha256 = str(receipt.get("sha256") or "")
            expected_size = receipt.get("size")
            basis = str(receipt.get("basis") or "")
            if basis == "explicit_parquet_byte_lineage_v1" and (
                    not raw_path or type(expected_size) is not int or expected_size < 0
                    or expected_sha256 or not isinstance(receipt.get("source"), Mapping)):
                errors.append(f"{key}: invalid partition lineage receipt")
                continue
            if not raw_path or (not expected_sha256 and expected_size is None):
                continue
            path = Path(str(raw_path)).expanduser()
            if not path.is_absolute():
                path = live_root / path
            path = path.resolve(strict=False)
            try:
                source_claim = (json.dumps(receipt.get("source"), sort_keys=True,
                                           separators=(",", ":"), allow_nan=False)
                                if basis == "explicit_parquet_byte_lineage_v1" else "")
            except (TypeError, ValueError):
                errors.append(f"{key}: invalid partition lineage receipt")
                continue
            claim = (path, key, basis, str(expected_size), expected_sha256, source_claim)
            if claim in checked:
                continue
            checked.add(claim)
            if basis == "explicit_parquet_byte_lineage_v1":
                # One canonical supplemental CBC source is an explicitly
                # nested feature dependency; arbitrary nested paths remain
                # outside this receipt contract.
                source_root = live_root.resolve(strict=False)
                permitted_nested = path == (
                    source_root / "supplemental"
                    / "cbc_overnight_official_pages.parquet"
                )
                from scripts.build_tw_official_symbol_parquets import LIFECYCLE_EVIDENCE_FILENAMES
                permitted = (
                    key == "source_receipts" and (path.parent == source_root or permitted_nested)
                    or key == "lifecycle_source_receipts"
                    and path.parent == source_root and path.name in LIFECYCLE_EVIDENCE_FILENAMES
                    or key == "session_calendar_receipt"
                    and path == source_root / "twse_taiex_ohlc.parquet"
                )
                if not permitted or path.suffix != ".parquet":
                    errors.append(f"{key}: unsupported receipt basis {basis}: {path.name}")
                    continue
                try:
                    with ParquetLineage(path) as lineage:
                        actual_source = lineage.identity
                    actual_size = sum(item["bytes"] for item in actual_source["files"])
                except Exception as exc:
                    errors.append(f"{key}: unreadable lineage dependency {path.name}: {type(exc).__name__}: {exc}")
                    continue
                if actual_source != receipt["source"]:
                    errors.append(f"{key}: lineage mismatch {path.name}")
                elif actual_size != expected_size:
                    errors.append(f"{key}: size mismatch {path.name}: receipt={expected_size} current={actual_size}")
                continue
            try:
                actual_size = path.stat().st_size
            except OSError:
                errors.append(f"{key}: missing dependency {path}")
                continue
            if basis:
                if key != "source_receipts" or path.parent != live_root.resolve(strict=False):
                    errors.append(f"{key}: unsupported receipt basis {basis}: {path.name}")
                    continue
                if basis == "feature_semantics_v1" and path.name in {
                        "dgbas_release_vintages.parquet",
                        "cbc_fx_reserve_release_vintages.parquet",
                        "cbc_money_release_vintages.parquet",
                    }:
                    semantic_receipt = _release_feature_content_receipt
                elif (basis == "actual_session_receipt_semantics_v1"
                      and path.name == "twse_taiex_ohlc.summary.json"):
                    semantic_receipt = _session_calendar_content_receipt
                else:
                    errors.append(f"{key}: unsupported receipt basis {basis}: {path.name}")
                    continue
                try:
                    actual_receipt = semantic_receipt(path)
                except Exception as exc:
                    errors.append(f"{key}: unreadable semantic dependency {path}: {exc}")
                    continue
                if actual_receipt.get("basis") != basis:
                    errors.append(f"{key}: semantic schema mismatch {path.name}")
                    continue
                actual_size = int(actual_receipt["size"])
                actual_sha256 = str(actual_receipt["sha256"])
            else:
                actual_sha256 = ""
            if expected_size is not None and actual_size != int(expected_size):
                errors.append(
                    f"{key}: size mismatch {path.name}: "
                    f"receipt={expected_size} current={actual_size}"
                )
                continue
            if expected_sha256:
                if not basis:
                    try:
                        actual_sha256 = _sha256_file(path)
                    except OSError as exc:
                        errors.append(f"{key}: unreadable dependency {path}: {exc}")
                        continue
                if actual_sha256 != expected_sha256:
                    errors.append(f"{key}: sha256 mismatch {path.name}")
    return errors


def _taipei_receipt_date(value: Any) -> str | None:
    try:
        timestamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=TAIPEI)
    return timestamp.astimezone(TAIPEI).date().isoformat()


def _derived_data_status(
    live_root: Path,
    *,
    expected_latest: str,
    session_date: str,
) -> dict[str, Any]:
    """Resolve derived readiness from dates plus immutable input receipts."""

    dates = _derived_data_dates(live_root)
    reference_summary_path = live_root / "tw_corporate_action_reference.summary.json"
    entitlement_summary_path = (
        live_root / "tw_corporate_action_entitlements.summary.json"
    )
    stock_summary_path = live_root / "stocks" / "official_symbol_build_summary.json"
    feature_summary_path = (
        live_root / "features" / "tw_public_stock_daily.summary.json"
    )
    reference_summary = _json(reference_summary_path)
    entitlement_summary = _json(entitlement_summary_path)
    feature_summary = _json(feature_summary_path)
    errors: dict[str, list[str]] = {
        "corporate_action_reference": [],
        "stock_panel": [],
        "corporate_action_entitlements": [],
        "public_features": [],
    }
    for label in errors:
        if dates.get(label) != expected_latest:
            errors[label].append(
                f"effective date {dates.get(label)!r} != {expected_latest}"
            )
    if (
        _taipei_receipt_date(reference_summary.get("generated_at_utc"))
        != session_date
    ):
        errors["corporate_action_reference"].append(
            "reference endpoint was not refreshed in this weekly session"
        )
    if reference_summary.get("coverage_complete") is not True or int(
        reference_summary.get("failure_count") or 0
    ):
        errors["corporate_action_reference"].append(
            "reference coverage receipt is incomplete"
        )
    errors["corporate_action_reference"].extend(
        _receipt_dependency_errors(
            reference_summary_path,
            live_root=live_root,
            keys=DERIVED_INPUT_RECEIPTS["corporate_action_reference"][1],
        )
    )
    errors["stock_panel"].extend(
        _receipt_dependency_errors(
            stock_summary_path,
            live_root=live_root,
            keys=DERIVED_INPUT_RECEIPTS["stock_panel"][1],
        )
    )
    # The complete entitlement ledger is a derived historical projection, not
    # an opening quote.  Requiring a new wall-clock timestamp on every session
    # forced thousands of mutable MOPS issuer pages to be re-downloaded while
    # holding the global TW public-data write lock, even when the exact
    # reference/universe bytes were unchanged.  That blocked the 08:15 warmup
    # and 09:00 signal path without adding information.
    #
    # Reuse is still fail-closed below: coverage must end on the latest
    # completed session, the prior build must be complete, and every recorded
    # reference, universe and raw-response manifest dependency must still match
    # by size/SHA-256.  Current-session carried-position actions are refreshed
    # and checked separately under ``execution_actions``; they are deliberately
    # not inferred from this model-feature projection.
    if entitlement_summary.get("coverage_complete") is not True or int(
        entitlement_summary.get("failure_count") or 0
    ):
        errors["corporate_action_entitlements"].append(
            "entitlement coverage receipt is incomplete"
        )
    errors["corporate_action_entitlements"].extend(
        _receipt_dependency_errors(
            entitlement_summary_path,
            live_root=live_root,
            keys=DERIVED_INPUT_RECEIPTS["corporate_action_entitlements"][1],
        )
    )
    errors["public_features"].extend(
        _receipt_dependency_errors(
            feature_summary_path,
            live_root=live_root,
            keys=DERIVED_INPUT_RECEIPTS["public_features"][1],
            model_feature_inputs_only=True,
        )
    )
    # The feature builder's symbol filter is an input even when every public
    # table receipt and the output's maximum date remain unchanged. A newly
    # listed symbol must invalidate yesterday's otherwise fresh projection.
    try:
        from stockagent.data.tw_public_features import _symbol_universe_receipt
        universe = _symbol_universe_receipt(live_root / "stocks")
        if feature_summary.get("symbol_universe_receipt") != universe:
            errors["public_features"].append("symbol universe receipt differs from current stock panel")
    except Exception as exc:
        errors["public_features"].append(
            f"symbol universe receipt unavailable: {type(exc).__name__}: {exc}")
    return {
        "dates": dates,
        "errors": errors,
        "current": all(not rows for rows in errors.values()),
    }


def _atomic_symlink(target: Path, link: Path) -> None:
    """Atomically select the accepted mutable root without unpacking data."""

    link.parent.mkdir(parents=True, exist_ok=True)
    if link.exists() and not link.is_symlink():
        raise RuntimeError(f"refusing to replace non-symlink runtime path: {link}")
    temporary = link.with_name(f".{link.name}.tmp.{uuid.uuid4().hex}")
    try:
        temporary.symlink_to(target)
        os.replace(temporary, link)
    finally:
        temporary.unlink(missing_ok=True)


def _live_runtime_errors(
    *,
    live_root: Path,
    active_link: Path,
    active_summary: Mapping[str, Any],
    expected_latest: str,
    derived_status: Mapping[str, Any],
    audit: Mapping[str, Any],
) -> list[str]:
    """Validate the exact mutable source consumed by opening inference."""

    errors = _preopen_acceptance_errors(
        active_summary,
        expected_end_date=expected_latest,
        expected_dataset_count=len(_accepted_source_names()),
    )
    try:
        active_target = active_link.resolve(strict=True)
    except OSError as exc:
        errors.append(f"runtime link is unreadable: {type(exc).__name__}: {exc}")
    else:
        if active_target != live_root:
            errors.append(
                f"runtime link targets {active_target}, expected mutable live root {live_root}"
            )
    if derived_status.get("current") is not True:
        errors.append("derived live-root data is not current")
    if audit.get("model_safe") is not True:
        errors.append("strict model-safety audit is not accepted")
    return errors


def main() -> int:
    args = parse_args()
    if args.event_settle_seconds < 0:
        raise ValueError("--event-settle-seconds must be non-negative")
    started = datetime.now(TAIPEI)
    session_date = started.date().isoformat()
    config = _repo_path(args.config).resolve(strict=True)
    live_root = args.live_root.expanduser().resolve(strict=True)
    receipt_path = _repo_path(args.receipt).resolve(strict=False)
    publication_path = _repo_path(args.publication_receipt).resolve(strict=False)
    eligibility_path = _repo_path(args.eligibility_receipt).resolve(strict=False)
    event_path = _repo_path(args.event_receipt).resolve(strict=False)
    audit_dir = _repo_path(args.audit_root) / started.strftime("%Y%m%dT%H%M%S%f")
    try:
        session_state, session_reason, markets = _session_contract(started)
    except (OSError, RuntimeError, ValueError) as exc:
        session_state = "unknown"
        session_reason = f"market session contract failed: {type(exc).__name__}: {exc}"
        markets = ()
    if session_state != "open":
        # A verified closure needs no exact-session eligibility or model audit.
        # Missing/conflicting calendar evidence is different: fail closed.
        completed_at = datetime.now(TAIPEI)
        closed = session_state == "closed"
        payload = {
            "schema_version": 3,
            "status": "skipped" if closed else "failed",
            "started_at_taipei": started.isoformat(),
            "completed_at_taipei": completed_at.isoformat(),
            "elapsed_seconds": (completed_at - started).total_seconds(),
            "deadline_taipei": f"{session_date}T08:30:00+08:00",
            "session_state": session_state,
            "session_reason": session_reason,
            "markets": list(markets),
            "failures": [] if closed else ["TWSE session calendar is not verified"],
            "steps": [],
            "acceptance": {
                "subprocess_ok": False,
                "same_session_eligibility": False,
                "strict_model_safety_audit": False,
            },
        }
        _atomic_json(receipt_path, payload)
        run_path = receipt_path.parent / "runs" / (
            started.strftime("%Y%m%dT%H%M%S%f") + ".json"
        )
        _atomic_json(run_path, payload)
        print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        return 0 if closed else 1
    expected_latest = _latest_completed_taiex_session(live_root, observed=started)
    steps: list[dict[str, Any]] = []
    deferred_opening_step: str | None = None

    # A later catch-up timer must not repeat the 50+ GiB strict panel audit
    # after this exact source and dependency revision has already passed.
    # Heartbeat timestamps may change, so compare canonical applied versions.
    if not args.force:
        reused = _try_reuse_accepted_preopen(
            config=config, live_root=live_root, event_path=event_path, receipt_path=receipt_path,
            started=started, expected_latest=expected_latest,
        )
        if reused is not None:
            print(json.dumps(reused, ensure_ascii=False, sort_keys=True))
            return 0

    publication = _json(publication_path)
    publication_failures = _publication_errors(
        publication,
        session_date=session_date,
        expected_latest=expected_latest,
    )
    if args.force or publication_failures:
        opening_wait = opening_retry_deferral(publication, observed=datetime.now(TAIPEI), selected=_accepted_source_names())
        if opening_wait is not None:
            _write_publication_deferral(
                receipt_path, started=started, expected_latest=expected_latest, session_state=session_state,
                publication_failures=publication_failures, kind="opening_reader_priority", evidence=opening_wait)
            return 0
        eligibility_wait = _pending_exact_eligibility_for_bulk(
            _json(eligibility_path), live_root=live_root, observed=datetime.now(TAIPEI),
        )
        if eligibility_wait is not None:
            _write_publication_deferral(
                receipt_path, started=started, expected_latest=expected_latest, session_state=session_state,
                publication_failures=publication_failures, kind="exact_session_eligibility", evidence=eligibility_wait,
            )
            return 0
        capacity = publication_capacity_deferral(live_root, observed=datetime.now(TAIPEI))
        if capacity is not None:
            # An existing morning timer/guardian will recheck this condition.
            # A nonzero exit here only restarts the same expensive job with
            # the same shortage. Keep the failed business gate in the receipt,
            # without touching the last accepted generation.
            _write_publication_deferral(
                receipt_path, started=started, expected_latest=expected_latest, session_state=session_state,
                publication_failures=publication_failures, kind="publication_capacity", evidence=capacity,
            )
            return 0
        command = refresh_command(config, force=bool(args.force))
        refresh_started = time.perf_counter()
        refresh_clock = datetime.now(TAIPEI)
        completed = subprocess.run(command, cwd=REPO_ROOT, check=False)
        steps.append(
            {
                "step": "preopen_full_refresh",
                "return_code": completed.returncode,
                "elapsed_seconds": round(time.perf_counter() - refresh_started, 3),
            }
        )
        if completed.returncode != 0:
            cause = _json(publication_path.with_name("latest_failure.json"))
            try:
                cause_clock = datetime.fromisoformat(str(cause["started_at_taipei"]))
                finished = datetime.fromisoformat(str(cause["failed_at_taipei"]))
                current = refresh_clock <= cause_clock <= finished <= datetime.now(TAIPEI)
            except (KeyError, TypeError, ValueError):
                current = False
            if (current and cause.get("phase") == "preopen_all" and cause.get("accepted") is False
                    and cause.get("stage") in {"before_download", "after_download"}):
                steps[-1]["source_failure"] = {k:cause.get(k) for k in ("dataset","stage","error_type","failed_at_taipei")}
        publication = _json(publication_path)
        publication_failures = _publication_errors(
            publication,
            session_date=session_date,
            expected_latest=expected_latest,
        )

    failures = [f"publication:{item}" for item in publication_failures]
    event_settle, settle_proof = _event_settle_plan(
        publication, publication_failures, observed=datetime.now(TAIPEI), configured=args.event_settle_seconds)
    if settle_proof is not None:
        steps.append(settle_proof)
    event_receipt, event_failures, event_wait_seconds = _wait_for_event_monitor(
        event_path,
        timeout_seconds=event_settle,
    )
    if event_wait_seconds >= 0.01:
        steps.append(
            {
                "step": "wait_for_source_event_apply",
                "elapsed_seconds": round(event_wait_seconds, 3),
            }
        )
    failures.extend(f"event_monitor:{item}" for item in event_failures)

    # Establish a race-free handoff from continuous ingestion to one stable
    # opening revision.  The source daemon takes this same gate before applying
    # an observed version.  Once acquired, all versions accepted before this
    # boundary are present; later observations remain visible but queued until
    # the bounded 09:05 lease expires.
    opening_gate_handle = None
    opening_revision_freeze: dict[str, Any] = {}
    if not failures:
        gate_path = opening_revision_gate_path(live_root)
        gate_path.parent.mkdir(parents=True, exist_ok=True)
        gate_started = time.perf_counter()
        opening_gate_handle = gate_path.open("a+", encoding="utf-8")
        fcntl.flock(opening_gate_handle.fileno(), fcntl.LOCK_EX)
        event_receipt = _json(event_path)
        gated_event_failures = _event_monitor_errors(
            event_receipt, observed=datetime.now(TAIPEI)
        )
        if gated_event_failures:
            failures.extend(
                f"event_monitor_handoff:{item}"
                for item in gated_event_failures
            )
            fcntl.flock(opening_gate_handle.fileno(), fcntl.LOCK_UN)
            opening_gate_handle.close()
            opening_gate_handle = None
        else:
            opening_revision_freeze = create_opening_revision_freeze(
                live_root,
                observed=datetime.now(TAIPEI),
                owner={"service": "tw-public-0830-check", "pid": os.getpid()},
            )
            steps.append(
                {
                    "step": "freeze_opening_source_revision",
                    "status": "ok" if opening_revision_freeze else "outside_freeze_window",
                    "lock_wait_seconds": round(
                        time.perf_counter() - gate_started, 3
                    ),
                    "frozen_at_taipei": opening_revision_freeze.get(
                        "frozen_at_taipei"
                    ),
                    "defer_apply_until_taipei": opening_revision_freeze.get(
                        "defer_apply_until_taipei"
                    ),
                }
            )
            # The lock protects only the atomic handoff.  The persisted lease
            # now prevents source application through the opening boundary;
            # retaining this fd across the multi-minute panel audit used to
            # block the source monitor without adding consistency.
            fcntl.flock(opening_gate_handle.fileno(), fcntl.LOCK_UN)
            opening_gate_handle.close()
            opening_gate_handle = None

    eligibility_receipt = _json(eligibility_path)
    try:
        coverage = require_exact_session_eligibility(
            rule_data_dir=live_root,
            parquet_root=live_root / "stocks",
            trading_date=started.date(),
        )
    except (OSError, RuntimeError, ValueError) as exc:
        coverage = {}
        failures.append(f"eligibility:{type(exc).__name__}: {exc}")
    eligibility = {
        "trading_date": session_date,
        "venues": coverage,
        "receipt": str(eligibility_path),
        "receipt_status": eligibility_receipt.get("status"),
        "receipt_trading_date": eligibility_receipt.get("trading_date"),
    }
    if not _same_session_accepted(
        {"same_session_eligibility": eligibility}, trading_date=session_date
    ):
        failures.append("eligibility:both exact-session venues are not covered")
    if (
        eligibility_receipt.get("status") != "ok"
        or eligibility_receipt.get("trading_date") != session_date
    ):
        failures.append("eligibility:publication watcher receipt is not current")

    audit: dict[str, Any] = {}
    audit_dependency_state: dict[str, Any] = {}
    audit_cache_receipt: dict[str, Any] = {}
    final_derived_data_status: dict[str, Any] = {}
    final_audit_dependency_state: dict[str, Any] = {}
    derived_status_before: dict[str, Any] = {}
    derived_status_after: dict[str, Any] = {}
    lock_path = live_root.parent / ".locks" / "tw-public-refresh.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    if _derived_refresh_blockers(failures):
        # A failed probe blocks activation, not read-only evidence of the last
        # accepted runtime. Otherwise an empty, skipped audit is misreported as
        # source drift and masks a perfectly valid cached audit of this revision.
        with lock_path.open("a+", encoding="utf-8") as lock_handle:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_SH)
            derived_status_before = _derived_data_status(
                live_root, expected_latest=expected_latest, session_date=session_date,
            )
            derived_status_after = derived_status_before
            if derived_status_after.get("current") is True:
                try:
                    observed_dependency = _audit_dependency_state(config=config, live_root=live_root)
                    reusable = _reusable_audit(
                        _repo_path(args.audit_root) / "latest.json",
                        expected_latest=expected_latest,
                        dependency_sha256=str(observed_dependency["sha256"]),
                    )
                except OSError as exc:
                    failures.append(f"runtime_evidence:{type(exc).__name__}: {exc}")
                else:
                    if reusable is not None:
                        audit, audit_cache_receipt = reusable
                        audit_dependency_state = observed_dependency
            steps.append({
                "step": "source_blocked_read_only_acceptance",
                "status": "cached_runtime_verified" if audit.get("model_safe") is True else "unverified",
                "mode": "shared", "source_failures_preserved": True,
            })
    else:
        with lock_path.open("a+", encoding="utf-8") as lock_handle:
            # Read-only acceptance must coexist with live inference. Escalate
            # only when a builder really needs to mutate canonical source data.
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_SH)
            write_lease = False
            derived_status_before = _derived_data_status(
                live_root,
                expected_latest=expected_latest,
                session_date=session_date,
            )
            current_status = derived_status_before
            step_names = (
                "refresh_corporate_action_reference",
                "build_official_symbol_panel",
                "refresh_corporate_action_entitlements",
                "build_public_feature_panel",
            )
            status_labels = (
                "corporate_action_reference",
                "stock_panel",
                "corporate_action_entitlements",
                "public_features",
            )
            commands = _derived_data_commands(
                live_root=live_root,
                expected_latest=expected_latest,
            )
            for step_name, status_label, command in zip(
                step_names, status_labels, commands, strict=True
            ):
                if not current_status["errors"][status_label]:
                    continue
                if _defer_opening_bulk_step(step_name, datetime.now(TAIPEI), required=True):
                    deferred_opening_step = step_name
                    steps.append(
                        {"step": step_name, "status": "deferred_opening_window"}
                    )
                    failures.append(f"derived_data:{step_name} deferred until 09:10")
                    break
                if not write_lease:
                    fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
                    write_lease = True
                    # flock conversion may yield to another producer. Recheck
                    # the actual dependencies, never a pre-upgrade snapshot.
                    current_status = _derived_data_status(
                        live_root,
                        expected_latest=expected_latest,
                        session_date=session_date,
                    )
                    if not current_status["errors"][status_label]:
                        continue
                derived_started = time.perf_counter()
                completed = _run_derived_command(command, step_name=step_name, steps=steps)
                steps.append(
                    {
                        "step": step_name,
                        "return_code": completed.returncode,
                        "elapsed_seconds": round(
                            time.perf_counter() - derived_started, 3
                        ),
                        "trigger_errors": current_status["errors"][status_label],
                    }
                )
                if completed.returncode != 0:
                    failures.append(
                        f"derived_data:{step_name} failed rc={completed.returncode}"
                    )
                    break
                # A successful command alone does not prove its new source
                # generation is valid. Refresh once after each real mutation;
                # unchanged layers reuse the same protected status instead of
                # rehashing every input four times.
                current_status = _derived_data_status(
                    live_root,
                    expected_latest=expected_latest,
                    session_date=session_date,
                )
            _downgrade_refresh_lock_for_audit(lock_handle)
            steps.append({"step": "source_read_lease", "status": "ok", "mode": "shared"})
            print("[tw-public-0830] source phase=read_only_audit lock=shared", flush=True)
            derived_status_after = _derived_data_status(
                live_root,
                expected_latest=expected_latest,
                session_date=session_date,
            )
            if not derived_status_after["current"]:
                failures.append(
                    "derived_data:effective dates or source receipts are stale: "
                    f"{derived_status_after['errors']}"
                )

            if not _derived_refresh_blockers(failures):
                audit_started = time.perf_counter()
                audit_dependency_state = _audit_dependency_state(
                    config=config,
                    live_root=live_root,
                )
                audit_cache_path = _repo_path(args.audit_root) / "latest.json"
                reusable = _reusable_audit(
                    audit_cache_path,
                    expected_latest=expected_latest,
                    dependency_sha256=str(audit_dependency_state["sha256"]),
                )
                # An early handoff can be a no-op (before 08:20). Even during
                # a freeze, the monitor may have lost health since preparation.
                # If the source is already known to block final acceptance,
                # do not hold its writer behind another multi-minute scan.
                cold_audit_event_errors = [] if reusable is not None else _event_monitor_errors(
                    _json(event_path), observed=datetime.now(TAIPEI))
                if reusable is not None:
                    audit, audit_cache_receipt = reusable
                    steps.append(
                        {
                            "step": "strict_model_safety_audit_reused",
                            "status": "ok",
                            "elapsed_seconds": round(
                                time.perf_counter() - audit_started, 3
                            ),
                            "summary": audit_cache_receipt.get(
                                "audit_summary_path"
                            ),
                            "dependency_sha256": audit_dependency_state["sha256"],
                        }
                    )
                elif cold_audit_event_errors:
                    steps.append({"step": "strict_model_safety_audit", "status": "waiting_source",
                                  "blocking_checks": cold_audit_event_errors})
                    failures.extend(f"event_monitor_before_cold_audit:{item}" for item in cold_audit_event_errors)
                elif _defer_opening_bulk_step(
                    "strict_model_safety_audit", datetime.now(TAIPEI), required=True
                ):
                    deferred_opening_step = "strict_model_safety_audit"
                    steps.append(
                        {
                            "step": "strict_model_safety_audit",
                            "status": "deferred_opening_window",
                        }
                    )
                    failures.append("audit:strict model-safety audit deferred until 09:10")
                else:
                    completed = subprocess.run(
                        _audit_command(
                            config=config,
                            live_root=live_root,
                            output_dir=audit_dir,
                        ),
                        cwd=REPO_ROOT,
                        check=False,
                    )
                    audit_summary_path = audit_dir / "summary.json"
                    audit = _json(audit_summary_path)
                    steps.append(
                        {
                            "step": "strict_model_safety_audit",
                            "return_code": completed.returncode,
                            "elapsed_seconds": round(
                                time.perf_counter() - audit_started, 3
                            ),
                            "summary": str(audit_summary_path),
                            "dependency_sha256": audit_dependency_state["sha256"],
                        }
                    )
                    if completed.returncode == 0 and audit.get("model_safe") is True:
                        _write_audit_cache(
                            audit_cache_path,
                            expected_latest=expected_latest,
                            dependency_state=audit_dependency_state,
                            summary_path=audit_summary_path,
                            audit=audit,
                        )
                        audit_cache_receipt = _json(audit_cache_path)
                    else:
                        failures.append(
                            "audit:strict model-safety audit did not pass"
                        )

            if not failures:
                _atomic_symlink(live_root, REPO_ROOT / "data_tw_public")
                steps.append(
                    {
                        "step": "activate_mutable_live_root",
                        "status": "ok",
                        "target": str(live_root),
                    }
                )

    active_target: str | None = None
    active_summary: dict[str, Any] = {}
    try:
        active_target = str((REPO_ROOT / "data_tw_public").resolve(strict=True))
        active_summary = _json(REPO_ROOT / "data_tw_public" / "download_summary.json")
    except OSError as exc:
        failures.append(f"active_link:{type(exc).__name__}: {exc}")
    runtime_failures = _live_runtime_errors(
        live_root=live_root,
        active_link=REPO_ROOT / "data_tw_public",
        active_summary=active_summary,
        expected_latest=expected_latest,
        derived_status=derived_status_after,
        audit=audit,
    )
    failures.extend(f"live_runtime:{item}" for item in runtime_failures)
    active_ready = not runtime_failures

    # Wait outside the refresh lease so the source owner can actually recover.
    # A healthy current heartbeat returns immediately, and neither an early
    # no-op nor a real (possibly expired) freeze can waive this final check.
    _, _, final_event_wait_seconds = _wait_for_event_monitor(
        event_path, timeout_seconds=event_settle,
    )
    if final_event_wait_seconds >= 0.01:
        steps.append(
            {
                "step": "wait_for_final_source_event_apply",
                "elapsed_seconds": round(final_event_wait_seconds, 3),
            }
        )
    # Freeze the accepted dependency revision through the final checks and
    # receipt commit. A shared lease excludes all source writers just as an
    # exclusive lease does, without blocking unrelated live inference readers.
    # Do not drop this second barrier: a queued writer can otherwise invalidate
    # the expensive audit in the gap before receipt publication.
    final_lock_started = time.perf_counter()
    final_lock_handle = lock_path.open("a+", encoding="utf-8")
    fcntl.flock(final_lock_handle.fileno(), fcntl.LOCK_SH)
    steps.append(
        {
            "step": "freeze_final_acceptance_revision",
            "mode": "shared",
            "lock_wait_seconds": round(
                time.perf_counter() - final_lock_started, 3
            ),
        }
    )
    event_receipt = _json(event_path)
    final_event_failures = _event_monitor_errors(
        event_receipt, observed=datetime.now(TAIPEI)
    )
    completed_at = datetime.now(TAIPEI)
    failures.extend(
        f"event_monitor_final:{item}" for item in final_event_failures
    )
    # An event can be observed while the exclusive audit lock is held and then
    # be applied immediately after release.  Never publish a stale ready receipt
    # for that race: the bounded service retry rebuilds the new revision.
    final_derived_data_status = _derived_data_status(
        live_root,
        expected_latest=expected_latest,
        session_date=session_date,
    )
    try:
        final_audit_dependency_state = _audit_dependency_state(
            config=config,
            live_root=live_root,
        )
    except OSError as exc:
        failures.append(f"audit_revision_final:{type(exc).__name__}: {exc}")
    else:
        failures.extend(
            f"audit_revision_final:{item}"
            for item in _audit_revision_errors(
                derived_status=final_derived_data_status,
                audited_dependency_state=audit_dependency_state,
                final_dependency_state=final_audit_dependency_state,
            )
        )
    final_runtime_failures = _live_runtime_errors(
        live_root=live_root,
        active_link=REPO_ROOT / "data_tw_public",
        active_summary=active_summary,
        expected_latest=expected_latest,
        derived_status=final_derived_data_status,
        audit=audit,
    )
    failures.extend(
        f"live_runtime_final:{item}" for item in final_runtime_failures
    )
    active_ready = active_ready and not final_runtime_failures and not any(
        item.startswith("audit_revision_final:") for item in failures
    )
    accepted = not failures
    live_runtime = {
        "status": "ok" if accepted else "deferred" if deferred_opening_step else "failed",
        "authority": "catalog_mutable_live_root",
        "expected_latest_date": expected_latest,
        "download_end_date": active_summary.get("end_date"),
        "coverage_complete": active_summary.get("coverage_complete"),
        "live_root": str(live_root),
        "active_link": str(REPO_ROOT / "data_tw_public"),
        "active_target": active_target,
        "atomic_file_replacement": True,
        "packed_release_required_for_opening": False,
        "materialization_required_for_opening": False,
        "same_session_eligibility": eligibility,
    }
    payload: dict[str, Any] = {
        "schema_version": 3,
        "status": "ok" if accepted else "deferred" if deferred_opening_step else "failed",
        "started_at_taipei": started.isoformat(),
        "completed_at_taipei": completed_at.isoformat(),
        "elapsed_seconds": (completed_at - started).total_seconds(),
        "deadline_taipei": f"{session_date}T08:30:00+08:00",
        "completed_before_deadline": completed_at.hour < 8
        or (completed_at.hour == 8 and completed_at.minute < 30),
        "expected_latest_date": expected_latest,
        "failures": failures,
        "steps": steps,
        "deferred_opening_step": deferred_opening_step,
        "publication": publication,
        "event_monitor": event_receipt,
        "opening_revision_freeze": opening_revision_freeze,
        "eligibility_receipt": eligibility_receipt,
        "audit": audit,
        "audit_dependency_state": audit_dependency_state,
        "final_audit_dependency_state": final_audit_dependency_state,
        "audit_cache_receipt": audit_cache_receipt,
        "derived_data_status_before": derived_status_before,
        "derived_data_status_after": derived_status_after,
        "derived_data_status_final": final_derived_data_status,
        "derived_data_dates": _derived_data_dates(live_root),
        "live_runtime": live_runtime,
        "cold_backup": {
            "opening_dependency": False,
            "status": "deferred_to_background_timer",
        },
        "acceptance": {
            "subprocess_ok": accepted,
            "live_root_receipt_fresh": accepted,
            "live_root_status_ok": accepted,
            "live_root_verified": active_ready,
            "coverage_complete": active_summary.get("coverage_complete") is True,
            "same_session_eligibility": _same_session_accepted(
                live_runtime, trading_date=session_date
            ),
            "all_registered_sources": not publication_failures,
            "all_156_sources": not publication_failures,  # frozen schema-3 consumers
            "source_event_monitor": not _event_monitor_errors(
                event_receipt, observed=completed_at
            ),
            "strict_model_safety_audit": audit.get("model_safe") is True,
            "runtime_materialization_required": False,
            "runtime_materialized_snapshot": False,
        },
    }
    _atomic_json(receipt_path, payload)
    if accepted:
        _atomic_json(receipt_path.with_name("accepted.json"), payload)
    run_path = receipt_path.parent / "runs" / (
        started.strftime("%Y%m%dT%H%M%S%f") + ".json"
    )
    _atomic_json(run_path, payload)
    fcntl.flock(final_lock_handle.fileno(), fcntl.LOCK_UN)
    final_lock_handle.close()
    if opening_gate_handle is not None:
        fcntl.flock(opening_gate_handle.fileno(), fcntl.LOCK_UN)
        opening_gate_handle.close()
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
    return 0 if accepted or deferred_opening_step else 1


if __name__ == "__main__":
    raise SystemExit(main())
