#!/usr/bin/env python3
"""Refresh official Taiwan public-data groups at their release boundaries.

This is the low-latency, mutable download layer.  The 07:50 full sweep commits
its metadata beside the live tree only after every registered source has zero failure,
zero publication lag, and complete historical coverage.  The independent
08:00 acceptance job then performs the strict model-safety audit and selects
this same live root directly; it never packs or materializes data on the
opening path.  For every run we hash the selected parquet files before and
after the refresh.  The receipt therefore
distinguishes a successful HTTP sweep from an actually observed content change
and builds empirical publication-time evidence for feeds whose publishers do
not promise an exact release time.
"""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
from dataclasses import dataclass
from datetime import datetime, time as datetime_time, timedelta
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid
from zoneinfo import ZoneInfo

import polars as pl


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.download_tw_public_data import (  # noqa: E402
    DEFAULT_DATASETS,
    _select_specs,
    _validated_taiex_session_dates,
)
from stockagent.data.partitioned_parquet import resolve_source, source_exists  # noqa: E402
from stockagent.data.polars_io import read_parquet_schema, scan_parquet  # noqa: E402
from stockagent.live.market_status import tw_stock_day_decision  # noqa: E402


TAIPEI = ZoneInfo("Asia/Taipei")
COMPLETED_SESSION_FINALIZE_PHASES = {
    "close_initial",
    "close_revision",
    "close_final",
}


@dataclass(frozen=True)
class PublicationPhase:
    name: str
    anchor: datetime_time
    selectors: tuple[str, ...]
    official_basis: str
    refresh_taiex_calendar: bool = False
    require_close_publication: bool = False


# These are probe boundaries, not invented publication timestamps for every
# selected endpoint.  Fixed times come from the named TWSE data products.  A
# phase may include related TPEx/TAIFEX feeds so their first observed change is
# measured under the same receipt.  Feeds without a fixed publisher SLA are
# swept in preopen_all and conclusively checked by the pre-08:30 strict job.
PUBLICATION_PHASES: dict[str, PublicationPhase] = {
    "preopen_all": PublicationPhase(
        name="preopen_all",
        anchor=datetime_time(7, 50),
        selectors=("all",),
        official_basis="TWSE financial key-data preopen boundary; full registered-source sweep",
    ),
    "close_initial": PublicationPhase(
        name="close_initial",
        anchor=datetime_time(14, 0),
        selectors=(
            "twse_daily_ohlcv",
            "tpex_daily_ohlcv",
            "twse_market_index",
            "twse_daily_valuation",
            "tpex_daily_valuation",
            "taifex_daily_futures",
            "taifex_daily_options",
        ),
        official_basis="TWSE daily closing-data initial boundary",
        refresh_taiex_calendar=True,
        require_close_publication=True,
    ),
    "institutional_initial": PublicationPhase(
        name="institutional_initial",
        anchor=datetime_time(14, 50),
        selectors=("institutional", "flow", "open_interest"),
        official_basis="TWSE institutional-statistics initial boundary",
    ),
    "close_revision": PublicationPhase(
        name="close_revision",
        anchor=datetime_time(15, 30),
        selectors=(
            "twse_daily_ohlcv",
            "tpex_daily_ohlcv",
            "twse_market_index",
            "twse_daily_valuation",
            "tpex_daily_valuation",
            "taifex_daily_futures",
            "taifex_daily_options",
        ),
        official_basis="TWSE daily closing-data revision boundary",
        refresh_taiex_calendar=True,
        require_close_publication=True,
    ),
    "close_final": PublicationPhase(
        name="close_final",
        anchor=datetime_time(17, 30),
        selectors=(
            "twse_daily_ohlcv",
            "tpex_daily_ohlcv",
            "twse_market_index",
            "twse_daily_valuation",
            "tpex_daily_valuation",
            "taifex_daily_futures",
            "taifex_daily_options",
        ),
        official_basis="TWSE daily closing-data final boundary",
        refresh_taiex_calendar=True,
        require_close_publication=True,
    ),
    "institutional_final": PublicationPhase(
        name="institutional_final",
        anchor=datetime_time(19, 40),
        selectors=("institutional", "flow", "open_interest"),
        official_basis="TWSE institutional-statistics final boundary",
    ),
    "margin": PublicationPhase(
        name="margin",
        anchor=datetime_time(21, 0),
        selectors=("margin", "shorting"),
        official_basis="TWSE margin-balance boundary",
    ),
    "security_master": PublicationPhase(
        name="security_master",
        anchor=datetime_time(22, 0),
        selectors=("universe", "lifecycle", "calendar", "index"),
        official_basis="TWSE next-session security-master boundary",
    ),
    "next_session_reference": PublicationPhase(
        name="next_session_reference",
        anchor=datetime_time(22, 32),
        selectors=("market_rule", "market_state", "calendar"),
        official_basis=(
            "post-22:30 next-session reference sweep; exact day-trade rules are "
            "handled by the dedicated two-second watcher"
        ),
    ),
    "corporate_actions": PublicationPhase(
        name="corporate_actions",
        anchor=datetime_time(23, 0),
        selectors=("corporate_action", "dividend", "event", "material"),
        official_basis="TWSE next-session listing/ex-right boundary",
    ),
    "price_limits": PublicationPhase(
        name="price_limits",
        anchor=datetime_time(23, 30),
        selectors=("market_rule", "market_state", "shorting", "calendar"),
        official_basis="TWSE next-session price-limit boundary",
    ),
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--phase",
        choices=("auto", *PUBLICATION_PHASES),
        default="auto",
    )
    parser.add_argument(
        "--live-root",
        type=Path,
        default=Path("/srv/stockagent-live/data_tw_public"),
    )
    parser.add_argument(
        "--receipt-root",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/publications"),
    )
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--date-workers", type=int, default=4)
    parser.add_argument("--timeout", type=int, default=20)
    parser.add_argument("--retries", type=int, default=2)
    parser.add_argument(
        "--auto-window-minutes",
        type=float,
        default=20.0,
        help="maximum elapsed minutes after a scheduled boundary when --phase=auto",
    )
    return parser.parse_args()


def _atomic_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _json(path: Path) -> dict[str, object]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _atomic_copy(source: Path, destination: Path) -> None:
    """Publish one downloader receipt without exposing a partial file."""

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(
        destination.suffix + f".tmp.{uuid.uuid4().hex}"
    )
    temporary.write_bytes(source.read_bytes())
    os.replace(temporary, destination)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _semantic_snapshot_sha256(path: Path) -> str:
    """Hash source content while excluding the downloader observation clock.

    Snapshot parquet serialization is not a stable content identity, and the
    audit-only ``_downloaded_at_utc`` field necessarily changes on every
    request.  Two independent 64-bit row hashes plus commutative aggregates
    make the fingerprint insensitive to row order while retaining duplicate
    multiplicity.  This fingerprint is compared only inside one process/run,
    so a future Polars hash-version change cannot create a false publication.
    """

    schema = read_parquet_schema(path)
    columns = [name for name in schema if name != "_downloaded_at_utc"]
    if not columns:
        return hashlib.sha256(b"empty-schema").hexdigest()
    hashes = scan_parquet(path).select(
        pl.struct(columns)
        .hash(seed=0, seed_1=1, seed_2=2, seed_3=3)
        .alias("h1"),
        pl.struct(columns)
        .hash(seed=4, seed_1=5, seed_2=6, seed_3=7)
        .alias("h2"),
    )
    aggregate = hashes.select(
        pl.len().alias("rows"),
        pl.col("h1").sum().alias("h1_sum"),
        pl.col("h1").min().alias("h1_min"),
        pl.col("h1").max().alias("h1_max"),
        pl.col("h2").sum().alias("h2_sum"),
        pl.col("h2").min().alias("h2_min"),
        pl.col("h2").max().alias("h2_max"),
    ).collect(engine="streaming")
    payload = {
        "schema": [(name, str(schema[name])) for name in columns],
        "aggregate": aggregate.row(0, named=True),
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _dataset_fingerprint(name: str, path: Path) -> str:
    spec = DEFAULT_DATASETS[name]
    if spec.kind in {"snapshot_url", "data_gov"}:
        return _semantic_snapshot_sha256(path)
    return _sha256(path)


def _file_hashes(live_root: Path, names: list[str]) -> dict[str, dict[str, object]]:
    paths = {
        name: resolve_source(live_root / f"{name}.parquet")
        for name in names
        if source_exists(live_root / f"{name}.parquet")
    }
    def digest(item):
        name, path = item
        try:
            return _dataset_fingerprint(name, path)
        except Exception as error:
            # Keep original error class/trace for callers; provider identities
            # are allowlisted dataset names, never raw payload or HTTP secrets.
            error.add_note(f"TW public dataset fingerprint: {name}")
            raise
    with ThreadPoolExecutor(max_workers=min(8, max(1, len(paths)))) as executor:
        hashes = dict(zip(paths, executor.map(digest, paths.items()), strict=True))
    return {
        name: {
            "sha256": hashes[name],
            "bytes": paths[name].stat().st_size,
            "fingerprint_kind": (
                "semantic_without_download_clock"
                if DEFAULT_DATASETS[name].kind in {"snapshot_url", "data_gov"}
                else "file_sha256"
            ),
        }
        for name in sorted(paths)
    }


def _observed_file_hashes(live_root, names, *, receipt_root, phase, started, stage):
    try:
        return _file_hashes(live_root,names)
    except Exception as error:
        prefix="TW public dataset fingerprint: "
        name=next((note[len(prefix):] for note in getattr(error,"__notes__",())
                   if isinstance(note,str) and note.startswith(prefix) and note[len(prefix):] in names),None)
        fail={"schema_version":1,"status":"failed","phase":phase.name,"stage":stage,"dataset":name,
              "error_type":type(error).__name__,"started_at_taipei":started.isoformat(),
              "failed_at_taipei":datetime.now(TAIPEI).isoformat(),"accepted":False}
        directory=receipt_root/phase.name
        try:
            _atomic_json(directory/"failed_attempts"/(started.strftime("%Y%m%dT%H%M%S%f")+".json"),fail)
            _atomic_json(directory/"latest_failure.json",fail)
        except OSError as secondary:
            error.add_note(f"could not persist source failure receipt: errno={secondary.errno}")
        raise  # never promote any source by reporting the failure


def resolve_phase(observed: datetime, *, window_minutes: float) -> PublicationPhase | None:
    """Select an elapsed release window, never the nearest future boundary.

    systemd can coalesce a timer while its previous invocation is still busy.
    A delayed invocation outside every retry window is not permission to query
    future releases or expand to all 159 sources. Persistent source-event
    monitoring and the scheduled preopen sweep keep their existing owners;
    an intentional full recovery can still use ``--phase=preopen_all``.
    """
    if not math.isfinite(window_minutes) or window_minutes <= 0:
        raise ValueError("--auto-window-minutes must be finite and positive")
    local = observed.astimezone(TAIPEI)
    elapsed = [
        ((local - datetime.combine(local.date(), phase.anchor, tzinfo=TAIPEI)).total_seconds() / 60.0, phase)
        for phase in PUBLICATION_PHASES.values()
    ]
    due = [(minutes, phase) for minutes, phase in elapsed if 0 <= minutes <= window_minutes]
    return min(due, key=lambda item: item[0])[1] if due else None


def _taiex_calendar_command(*, live_root: Path, args: argparse.Namespace) -> list[str]:
    return [
        sys.executable,
        str(REPO_ROOT / "downloader" / "download_tw_taiex_ohlc.py"),
        "--mode",
        "daily",
        "--output-dir",
        str(live_root),
        "--end-date",
        "today",
        "--workers",
        "2",
        "--timeout",
        str(args.timeout),
        "--retries",
        str(args.retries),
        "--daily-overlap-days",
        "2",
        "--skip-raw",
    ]


def _download_command(
    *,
    live_root: Path,
    metadata_dir: Path,
    phase: PublicationPhase,
    args: argparse.Namespace,
    end_date: str = "today",
) -> list[str]:
    command = [
        sys.executable,
        str(REPO_ROOT / "downloader" / "download_tw_public_data.py"),
        "--mode",
        "daily",
        "--datasets",
        *phase.selectors,
        "--end-date",
        end_date,
        "--output-dir",
        str(live_root),
        "--run-metadata-dir",
        str(metadata_dir),
        "--workers",
        str(args.workers),
        "--date-workers",
        str(args.date_workers),
        "--timeout",
        str(args.timeout),
        "--retries",
        str(args.retries),
        "--daily-overlap-days",
        "2",
        "--allow-daily-publication-lag",
        "--require-taiex-session-calendar",
        "--no-progress",
    ]
    if phase.require_close_publication:
        command.append("--require-daily-close-publication")
    return command


def _latest_completed_taiex_session(
    live_root: Path,
    *,
    observed: datetime,
) -> str:
    """Resolve the latest receipt-verified completed session for pre-open work."""

    summary_path = live_root / "twse_taiex_ohlc.summary.json"
    try:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        coverage_end = datetime.fromisoformat(
            str(summary["effective_end_date"])[:10]
        ).date()
    except (OSError, UnicodeError, json.JSONDecodeError, KeyError, ValueError) as exc:
        raise RuntimeError(
            "preopen sweep requires a readable receipt-verified TAIEX calendar"
        ) from exc
    validation_end = min(coverage_end, observed.date())
    validation_start = validation_end - timedelta(days=370)
    sessions, _ = _validated_taiex_session_dates(
        live_root,
        validation_start,
        validation_end,
    )
    if not sessions:
        raise RuntimeError("TAIEX calendar has no completed session in the last year")
    return max(sessions).isoformat()


def _download_evidence(metadata_dir: Path) -> dict[str, object]:
    """Load the child downloader evidence without trusting its exit code alone."""

    summary_path = metadata_dir / "download_summary.json"
    report_path = metadata_dir / "download_report.csv"
    try:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        summary = None
    failures: list[dict[str, object]] = []
    try:
        with report_path.open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                if str(row.get("status") or "") not in {
                    "failed",
                    "incomplete",
                    "unsupported",
                }:
                    continue
                failures.append(
                    {
                        key: row.get(key)
                        for key in (
                            "dataset",
                            "status",
                            "message",
                            "failed_dates",
                            "missing_dates_after",
                        )
                    }
                )
    except (OSError, UnicodeError, csv.Error):
        pass
    return {
        "download_metadata_dir": str(metadata_dir),
        "download_summary": summary,
        "failed_datasets": failures,
    }


def _download_data_status(summary: object) -> str:
    """Separate command success from official-data completeness."""

    if not isinstance(summary, dict):
        return "unknown"
    try:
        failed = int(summary.get("failed_count") or 0)
        publication_lag = int(summary.get("publication_lag_count") or 0)
        blocking = int(summary.get("blocking_failed_count") or 0)
    except (TypeError, ValueError):
        return "unknown"
    if summary.get("coverage_complete") is True and failed == 0:
        return "complete"
    if failed > 0 and failed == publication_lag and blocking == 0:
        return "waiting_publication"
    return "incomplete"


def _preopen_acceptance_errors(
    summary: object,
    *,
    expected_end_date: str,
    expected_dataset_count: int,
) -> list[str]:
    """Return every reason a full pre-open download cannot be promoted."""

    if not isinstance(summary, dict):
        return ["download_summary is missing or malformed"]
    expected = {
        "end_date": expected_end_date,
        "dataset_count": expected_dataset_count,
        "failed_count": 0,
        "blocking_failed_count": 0,
        "publication_lag_count": 0,
        "incomplete_count": 0,
        "missing_dates_after": 0,
    }
    failures = [
        f"{key}={summary.get(key)!r} expected={value!r}"
        for key, value in expected.items()
        if summary.get(key) != value
    ]
    if summary.get("coverage_complete") is not True:
        failures.append("coverage_complete is not true")
    if summary.get("daily_close_ready") is not True:
        failures.append("daily_close_ready is not true")
    return failures


def _promote_preopen_metadata(metadata_dir: Path, live_root: Path) -> list[str]:
    """Commit the accepted full-source receipt beside the exact source tree."""

    promoted: list[str] = []
    for name in ("dataset_manifest.json", "download_report.csv", "download_summary.json"):
        source = metadata_dir / name
        if not source.is_file():
            raise RuntimeError(f"preopen metadata is missing: {source}")
        _atomic_copy(source, live_root / name)
        promoted.append(str(live_root / name))
    return promoted


def _changed_files(
    before: dict[str, dict[str, object]],
    after: dict[str, dict[str, object]],
) -> list[dict[str, object]]:
    changed: list[dict[str, object]] = []
    for name in sorted(set(before) | set(after)):
        old = before.get(name)
        new = after.get(name)
        if (
            old is not None
            and new is not None
            and old.get("sha256") == new.get("sha256")
            and old.get("fingerprint_kind") == new.get("fingerprint_kind")
        ):
            continue
        changed.append(
            {
                "dataset": name,
                "previous_sha256": old.get("sha256") if old else None,
                "sha256": new.get("sha256") if new else None,
                "previous_bytes": old.get("bytes") if old else None,
                "bytes": new.get("bytes") if new else None,
            }
        )
    return changed


def _write_receipts(
    receipt_root: Path,
    payload: dict[str, object],
    *,
    phase: PublicationPhase | None,
    started: datetime,
) -> None:
    phase_root = receipt_root / (phase.name if phase is not None else "auto")
    _atomic_json(phase_root / "latest.json", payload)
    run_name = started.astimezone(TAIPEI).strftime("%Y%m%dT%H%M%S%f") + ".json"
    _atomic_json(phase_root / "runs" / run_name, payload)


def _completed_session_finalize_command(
    *,
    live_root: Path,
    receipt_root: Path,
    phase: PublicationPhase,
    expected_date: str,
) -> list[str]:
    return [
        sys.executable,
        str(REPO_ROOT / "scripts" / "finalize_tw_public_completed_session.py"),
        "--live-root",
        str(live_root),
        "--publication-root",
        str(receipt_root),
        "--publication-phase",
        phase.name,
        "--expected-date",
        expected_date,
    ]


def _confirmed_closed_stock_session(live_root: Path, observed: datetime) -> str | None:
    """Skip close-only work only with affirmative official closure evidence."""

    decision = tw_stock_day_decision(
        observed.astimezone(TAIPEI).date(), parquet_root=live_root, observed=observed,
    )
    return decision.reason if decision.status == "closed" else None


def opening_retry_deferral(previous, *, observed, selected):
    """A failed 161-source retry must not take the writer from opening readers.

    This is scheduling, not an acceptance override. Exact eligibility, targeted
    collectors and the continuously running event observer keep their owners.
    """
    local = observed.astimezone(TAIPEI)
    if not datetime_time(8, 25) <= local.time() < datetime_time(9, 10):
        return None
    if (not isinstance(previous, dict) or previous.get("status") != "failed"
            or previous.get("phase") != "preopen_all" or not previous.get("failed_datasets")
            or previous.get("selected_datasets") != sorted(selected)):
        return None
    try:
        finished = datetime.fromisoformat(previous["completed_at_taipei"])
        if (finished.utcoffset() is None or finished > local
                or finished.astimezone(TAIPEI).date() != local.date()):
            return None
    except (KeyError, TypeError, ValueError):
        return None
    return {"reason":"failed_bulk_retry_yields_to_opening_readers", "accepted":False,
            "not_before":local.replace(hour=9, minute=10, second=0, microsecond=0).isoformat(),
            "prior_attempt_completed":finished.isoformat(), "provider_requests":0}


def main() -> int:
    args = parse_args()
    if args.workers <= 0 or args.date_workers <= 0:
        raise ValueError("worker counts must be positive")
    if args.timeout <= 0 or args.retries < 0:
        raise ValueError("timeout must be positive and retries non-negative")
    if not math.isfinite(args.auto_window_minutes) or args.auto_window_minutes <= 0:
        raise ValueError("--auto-window-minutes must be finite and positive")

    started = datetime.now(TAIPEI)
    phase = (
        resolve_phase(started, window_minutes=float(args.auto_window_minutes))
        if args.phase == "auto"
        else PUBLICATION_PHASES[args.phase]
    )
    receipt_root = (
        args.receipt_root
        if args.receipt_root.is_absolute()
        else REPO_ROOT / args.receipt_root
    ).resolve(strict=False)
    if phase is None:
        payload: dict[str, object] = {
            "schema_version": 1,
            "phase_selection_contract": "elapsed_publication_window_v2",
            "status": "skipped_outside_publication_window",
            "data_status": "not_requested",
            "phase": "auto",
            "auto_window_minutes": args.auto_window_minutes,
            "started_at_taipei": started.isoformat(),
            "completed_at_taipei": datetime.now(TAIPEI).isoformat(),
            "selected_dataset_count": 0,
            "selected_datasets": [],
            "changed_dataset_count": 0,
            "changed_datasets": [],
            "content_change_observed": False,
            "commands": [],
            "return_codes": [],
        }
        _write_receipts(receipt_root, payload, phase=None, started=started)
        print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        return 0
    live_root = args.live_root.expanduser().resolve(strict=True)
    metadata_run_name = started.strftime("%Y%m%dT%H%M%S%f")
    metadata_dir = (
        receipt_root / phase.name / "download_runs" / metadata_run_name
    )
    download_end_date = (
        _latest_completed_taiex_session(live_root, observed=started)
        if phase.name == "preopen_all"
        else "today"
    )
    specs = _select_specs(list(phase.selectors))
    selected_names = sorted(spec.name for spec in specs)
    sources = dict(sorted(Counter(spec.source for spec in specs).items()))
    if phase.name in COMPLETED_SESSION_FINALIZE_PHASES:
        closed_reason = _confirmed_closed_stock_session(live_root, started)
        if closed_reason is not None:
            payload: dict[str, object] = {
                "schema_version": 1,
                "status": "skipped_verified_non_session",
                "data_status": "not_applicable",
                "phase": phase.name,
                "official_basis": phase.official_basis,
                "scheduled_boundary": phase.anchor.isoformat(),
                "started_at_taipei": started.isoformat(),
                "completed_at_taipei": datetime.now(TAIPEI).isoformat(),
                "session_date": started.date().isoformat(),
                "session_evidence": closed_reason,
                "selected_dataset_count": len(selected_names),
                "selected_datasets": selected_names,
                "source_counts": sources,
                "changed_dataset_count": 0,
                "changed_datasets": [],
                "content_change_observed": False,
                "commands": [],
                "return_codes": [],
                "live_root": str(live_root),
                "completed_session_finalize": "not_applicable",
            }
            _write_receipts(receipt_root, payload, phase=phase, started=started)
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
            return 0
    lock_path = live_root.parent / ".locks" / "tw-public-refresh.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_started = time.perf_counter()
    commands: list[list[str]] = []
    return_codes: list[int] = []
    def defer_bulk_retry():
        if phase.name != "preopen_all":
            return False
        reason = opening_retry_deferral(_json(receipt_root / phase.name / "latest.json"),
                                        observed=datetime.now(TAIPEI), selected=selected_names)
        if reason is None:
            return False
        # Do not replace the source owner's original failed attempt or an ACK.
        _atomic_json(receipt_root / phase.name / "opening_retry_wait.json",
                     {**reason, "observed_at":datetime.now(TAIPEI).isoformat()})
        print(json.dumps(reason, sort_keys=True))
        return True
    if defer_bulk_retry():
        return 75
    with lock_path.open("a+", encoding="utf-8") as lock_handle:
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
        if defer_bulk_retry():  # another writer can carry a queued retry across the boundary
            return 75
        lock_wait_ms = (time.perf_counter() - lock_started) * 1000.0
        lock_acquired = datetime.now(TAIPEI)
        before = _observed_file_hashes(live_root, selected_names, receipt_root=receipt_root,
                                      phase=phase, started=started, stage="before_download")
        if phase.refresh_taiex_calendar:
            commands.append(_taiex_calendar_command(live_root=live_root, args=args))
        commands.append(
            _download_command(
                live_root=live_root,
                metadata_dir=metadata_dir,
                phase=phase,
                args=args,
                end_date=download_end_date,
            )
        )
        for command in commands:
            completed = subprocess.run(command, cwd=REPO_ROOT, check=False)
            return_codes.append(int(completed.returncode))
            if completed.returncode != 0:
                break
        after = _observed_file_hashes(live_root, selected_names, receipt_root=receipt_root,
                                     phase=phase, started=started, stage="after_download")
        preopen_evidence = _download_evidence(metadata_dir)
        preopen_acceptance_errors: list[str] = []
        promoted_metadata: list[str] = []
        if phase.name == "preopen_all" and all(code == 0 for code in return_codes):
            preopen_acceptance_errors = _preopen_acceptance_errors(
                preopen_evidence.get("download_summary"),
                expected_end_date=download_end_date,
                expected_dataset_count=len(selected_names),
            )
            if not preopen_acceptance_errors:
                promoted_metadata = _promote_preopen_metadata(metadata_dir, live_root)

    completed_at = datetime.now(TAIPEI)
    changed = _changed_files(before, after)
    status = (
        "ok"
        if all(code == 0 for code in return_codes) and not preopen_acceptance_errors
        else "failed"
    )
    payload: dict[str, object] = {
        "schema_version": 1,
        "status": status,
        "data_status": _download_data_status(preopen_evidence.get("download_summary")),
        "phase": phase.name,
        "official_basis": phase.official_basis,
        "scheduled_boundary": phase.anchor.isoformat(),
        "download_end_date": download_end_date,
        "started_at_taipei": started.isoformat(),
        "lock_acquired_at_taipei": lock_acquired.isoformat(),
        "completed_at_taipei": completed_at.isoformat(),
        "lock_wait_ms": lock_wait_ms,
        "selected_dataset_count": len(selected_names),
        "selected_datasets": selected_names,
        "source_counts": sources,
        "changed_dataset_count": len(changed),
        "changed_datasets": changed,
        "content_change_observed": bool(changed),
        "commands": commands,
        "return_codes": return_codes,
        "live_root": str(live_root),
        "opening_live_acceptance_deferred_to_0800": True,
        "cold_packed_publication_deferred_to_2350": True,
        "opening_materialization_required": False,
        "preopen_acceptance_errors": preopen_acceptance_errors,
        "promoted_live_metadata": promoted_metadata,
    }
    payload.update(preopen_evidence)
    _write_receipts(receipt_root, payload, phase=phase, started=started)
    finalize_return_code: int | None = None
    if status == "ok" and phase.name in COMPLETED_SESSION_FINALIZE_PHASES:
        expected_date = str(
            (preopen_evidence.get("download_summary") or {}).get("end_date")
            or ""
        )[:10]
        completed_receipt = _json(
            receipt_root.parent / "completed_session" / "latest.json"
        )
        finalize_needed = bool(
            changed
            or completed_receipt.get("status") != "ok"
            or completed_receipt.get("expected_date") != expected_date
            or completed_receipt.get("source_publication_phase") != phase.name
            or completed_receipt.get("source_publication_completed_at_taipei")
            != payload.get("completed_at_taipei")
        )
        if expected_date and finalize_needed:
            finalize_started = time.perf_counter()
            finalize_command = _completed_session_finalize_command(
                live_root=live_root,
                receipt_root=receipt_root,
                phase=phase,
                expected_date=expected_date,
            )
            completed = subprocess.run(finalize_command, cwd=REPO_ROOT, check=False)
            finalize_return_code = int(completed.returncode)
            payload["completed_session_finalize"] = {
                "command": finalize_command,
                "return_code": finalize_return_code,
                "elapsed_seconds": round(time.perf_counter() - finalize_started, 3),
                "receipt": str(
                    receipt_root.parent / "completed_session" / "latest.json"
                ),
            }
            _write_receipts(receipt_root, payload, phase=phase, started=started)
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
    return 0 if status == "ok" and finalize_return_code in {None, 0} else 1


if __name__ == "__main__":
    raise SystemExit(main())
