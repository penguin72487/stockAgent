"""Read-only, credential-free projection for the FinMind download page."""

from __future__ import annotations

from collections import deque
from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import shutil
import sqlite3
from typing import Any, Mapping

from downloader.download_finmind_free import (
    CALENDAR_DATASET,
    MASTER_DATASET,
    SESSION_DATASETS,
)
from downloader.download_finmind_complement import (
    ALL_DATASETS as COMPLEMENT_DATASETS,
    SNAPSHOTS as COMPLEMENT_SNAPSHOTS,
    GLOBAL_EQUITY_HISTORY,
    GLOBAL_HISTORY,
    FIXED_ID_HISTORY,
    WIDE_INSTITUTIONAL,
    _capacity_probe_pending,
)
from downloader.download_finmind_sponsor import (
    SOURCES as SPONSOR_SOURCES, UNSCHEDULED as SPONSOR_UNSCHEDULED,
    _fixed_incremental_demand,
)
from downloader.finmind_account import backfill_budget
from downloader.finmind_scheduling import PRODUCT_HISTORY_STARTS, release_details, next_release_check, calendar_next_check
from downloader.finmind_updates import read_summary, queued_next_checks, CONTRACT_VERSION as UPDATE_CONTRACT_VERSION
from downloader.finmind_runtime import idle_heartbeat
from stockagent.live.finmind_eta_projection import public_completion_estimate
from downloader.finmind_history_order import HISTORY_STAGES, metadata as history_order_metadata


LABELS = {
    CALENDAR_DATASET: "台股交易日曆",
    SESSION_DATASETS[0]: "全市場委託與成交統計",
    SESSION_DATASETS[1]: "全市場盤中指標",
    MASTER_DATASET: "權證主檔全表快照",
}


def _read_json(path: Path) -> dict[str, Any]:
    from stockagent.live.dashboard_updates import read_json_snapshot
    value = read_json_snapshot(path)
    return value if isinstance(value, dict) else {}


def _stamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo else None


def _nonnegative_int(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


def _dispatch_snapshot(root: Path, now: datetime, limit: int, *,
                       receipt: Mapping[str, Any] | None = None) -> dict[str, Any] | None:
    """Allowlisted minute receipt; an expired decision is not current headroom."""
    path = root / 'dispatch_status.json'
    if not path.is_file():
        return None  # Compatibility with workers not yet running the sampler.
    value = receipt if receipt is not None else _read_json(path)
    stamp = _stamp(value.get('observed_at_utc'))
    raw = value.get('allocation')
    valid = (value.get('schema_version') in {1, 2} and stamp and 0 <= (now - stamp).total_seconds() <= 180
             and value.get('official_requests_per_hour') == limit and isinstance(raw, Mapping))
    if not valid:
        return {'basis': 'dispatch_snapshot_stale', 'allowed': False, 'snapshot_state': 'stale',
                'observed_at_utc': stamp.isoformat() if stamp else None}
    result = {key: _nonnegative_int(raw.get(key)) for key in (
        'remaining', 'reserve', 'ready_incremental_requests', 'used_estimate')}
    result.update({key: raw.get(key) is True for key in ('allowed', 'priority_wait', 'schedule_verified')})
    bases = {'provider_observation_plus_local_starts', 'provider_usage_unverified', 'provider_usage_stale',
             'local_traffic_unverified'}
    result.update(basis=raw.get('basis') if raw.get('basis') in bases else 'dispatch_snapshot_unverified',
                  observed_at_utc=stamp.isoformat(), snapshot_state='observed')
    return result


def _sampled_traffic(root: Path, now: datetime, limit: int, *,
                     receipt: Mapping[str, Any] | None = None) -> dict[str, Any] | None:
    """Minute samples keep active WAL access and 25-hour aggregation off the web path."""
    receipt = receipt if receipt is not None else _read_json(root / 'dispatch_status.json')
    if receipt.get('schema_version') != 2:
        return None  # Compatibility until the existing minute timer publishes v2.
    stamp = _stamp(receipt.get('observed_at_utc'))
    raw = receipt.get('traffic')
    valid = (stamp and 0 <= (now - stamp).total_seconds() <= 180
             and receipt.get('official_requests_per_hour') == limit and isinstance(raw, Mapping))
    if not valid:
        return {'state': 'stale', 'official_requests_per_hour': limit, 'observed_requests_60m': None,
                'worker_headroom_60m': None, 'history': [], 'tracking_started_at_utc': None,
                'observed_at_utc': stamp.isoformat() if stamp else None, 'snapshot_state': 'stale'}
    history = []
    for item in raw.get('history', [])[:4096] if isinstance(raw.get('history'), list) else []:
        at = _stamp(item.get('at_utc')) if isinstance(item, Mapping) else None
        count = _nonnegative_int(item.get('observed_requests_60m')) if isinstance(item, Mapping) else None
        if at and at <= stamp and count is not None:
            history.append({'at_utc': at.isoformat(), 'observed_requests_60m': count})
    states = {'complete_worker_window', 'partial_worker_window', 'not_started', 'unavailable'}
    return {'state': raw.get('state') if raw.get('state') in states else 'unavailable',
            'official_requests_per_hour': limit,
            'observed_requests_60m': _nonnegative_int(raw.get('observed_requests_60m')),
            'worker_headroom_60m': _nonnegative_int(raw.get('worker_headroom_60m')),
            'tracking_started_at_utc': raw.get('tracking_started_at_utc') if _stamp(raw.get('tracking_started_at_utc')) else None,
            'history': history, 'observed_at_utc': stamp.isoformat(), 'snapshot_state': 'observed',
            'basis': 'All local worker request starts; minute-sampled independently of provider account usage.'}


def _public_task(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, Mapping) or not isinstance(value.get('dataset'), str):
        return None
    return {key: value.get(key) for key in ('dataset', 'data_id', 'partition', 'date', 'status', 'rows',
                                           'error_code', 'observed_at_utc') if key in value}


def _worker_liveness(root: Path, status: dict[str, Any], now: datetime) -> dict[str, Any]:
    """Project active-cycle and idle heartbeats without refreshing data evidence."""
    result = idle_heartbeat(root, status, now)
    stamp = _stamp(status.get("observed_at_utc"))
    if (not result["alive"] and stamp is not None
            and -5 <= (now - stamp).total_seconds() <= 180
            and status.get("state") in {"running", "backfilling"}):
        result.update(state="running", alive=True, observed_at_utc=stamp.isoformat())
    return result


def _network_time_projection(pending: int | None, limit: int, *,
                             excluded: str | None = None) -> dict[str, Any]:
    """Preserve the old API key without treating storage partitions as calls.

    The optional projection is a counterfactual, not an ETA or either bound:
    batching can reduce calls, while retries, refreshes and discovery add work.
    Even a verified quota ceiling does not imply this job owns that capacity.
    """
    return {
        "minimum_network_seconds_remaining": None,
        "network_time_basis": excluded or "request_count_unknown_after_batching_and_historical_universe_discovery",
        "unbatched_task_projection": {
            "seconds": round(pending * 3600 / limit),
            "pending_partitions": pending,
            "quota_requests_per_hour": limit,
            "basis": "hypothetical_one_call_per_known_pending_partition_at_full_shared_quota",
            "is_eta": False, "is_lower_bound": False,
            "excludes": ["batching", "unknown_identifiers", "refreshes", "retries",
                         "inflight_work", "other_quota_consumers", "response_processing"],
        } if pending is not None and excluded is None else None,
    }


def _receipt_file_size(root: Path, receipt: Mapping[str, Any]) -> int | None:
    relative = receipt.get("parquet_path")
    expected = _nonnegative_int(receipt.get("parquet_size_bytes"))
    if not isinstance(relative, str) or expected is None:
        return None
    path = (root / relative).resolve()
    if not path.is_relative_to(root.resolve()):
        return None
    try:
        size = path.stat().st_size
    except OSError:
        return None
    return size if size == expected else None


def _traffic(root: Path, now: datetime, limit: int) -> dict[str, Any]:
    """All local workers' observed requests, not the provider account balance."""
    path = root / "request_traffic.sqlite3"
    if not path.is_file():
        return {"state": "not_started", "official_requests_per_hour": limit, "observed_requests_60m": None,
                "history": [], "tracking_started_at_utc": None}
    cutoff = now - timedelta(hours=25)
    try:
        with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=1.0)) as conn:
            first_row = conn.execute("SELECT MIN(started_at_utc) FROM requests").fetchone()
            raw = conn.execute(
                "SELECT started_at_utc FROM requests WHERE started_at_utc >= ? "
                "AND started_at_utc <= ? ORDER BY started_at_utc",
                (cutoff.isoformat(), now.isoformat()),
            ).fetchall()
    except (sqlite3.Error, OSError):
        return {"state": "unavailable", "official_requests_per_hour": limit, "observed_requests_60m": None,
                "history": [], "tracking_started_at_utc": None}
    first = _stamp(first_row[0]) if first_row else None
    events = [stamp for (value,) in raw if (stamp := _stamp(value)) is not None]
    recent_cutoff = now - timedelta(hours=1)
    used = sum(stamp > recent_cutoff for stamp in events)
    # The first hour after instrumentation is a measured lower bound, not a
    # complete account quota window. External applications remain unobserved.
    state = "complete_worker_window" if first and first <= recent_cutoff else "partial_worker_window"
    history: list[dict[str, Any]] = []
    if first:
        cursor = max(first, now - timedelta(hours=24)).replace(second=0, microsecond=0)
        end = now.replace(second=0, microsecond=0)
        window: deque[datetime] = deque()
        index = 0
        while cursor <= end:
            while index < len(events) and events[index] <= cursor:
                window.append(events[index])
                index += 1
            boundary = cursor - timedelta(hours=1)
            while window and window[0] <= boundary:
                window.popleft()
            history.append({"at_utc": cursor.isoformat(), "observed_requests_60m": len(window)})
            cursor += timedelta(minutes=1 if cursor >= now - timedelta(hours=3) else 10)
    return {
        "state": state,
        "official_requests_per_hour": limit,
        "observed_requests_60m": used,
        "worker_headroom_60m": max(0, limit - used) if state == "complete_worker_window" else None,
        "tracking_started_at_utc": first.isoformat() if first else None,
        "history": history,
        "basis": "Only requests started by StockAgent FinMind workers; official account samples are reported separately.",
    }


def build_finmind_public_status(repo_root: Path, *, now: datetime | None = None) -> dict[str, Any]:
    """Project local receipts without fetching FinMind or exposing raw rows."""
    observed = (now or datetime.now(UTC)).astimezone(UTC)
    root = Path(repo_root) / "data_finmind"
    status = _read_json(root / "status.json")
    status_time = _stamp(status.get("observed_at_utc"))
    age = max(0, (observed - status_time).total_seconds()) if status_time else None
    account = _read_json(root / "account_status.json")
    account_stamp = _stamp(account.get("observed_at_utc"))
    account_fresh = bool(account_stamp and observed - account_stamp <= timedelta(minutes=30))
    official_limit = account.get("official_requests_per_hour") if account_fresh else status.get("official_requests_per_hour")
    limit = official_limit if type(official_limit) is int and 1 <= official_limit <= 100_000 else 300
    minute_receipt = _read_json(root / 'dispatch_status.json')
    allocation = _dispatch_snapshot(root, observed, limit, receipt=minute_receipt)
    if account_fresh and allocation is None:
        try:
            allocation = backfill_budget(
                account, root,
                fixed_incremental_requests=_fixed_incremental_demand(root, observed),
                now=observed, prioritize_due=True,
            )
        except (OSError, ValueError):
            allocation = None
    series = status.get("series") if isinstance(status.get("series"), Mapping) else {}
    datasets: list[dict[str, Any]] = []
    for dataset in SESSION_DATASETS:
        item = series.get(dataset) if isinstance(series.get(dataset), Mapping) else {}
        total = _nonnegative_int(item.get("total"))
        complete = _nonnegative_int(item.get("complete"))
        pending = max(0, total - complete) if total is not None and complete is not None else None
        datasets.append({
            "id": dataset,
            "label": LABELS[dataset],
            "kind": "session_history",
            "state": "complete" if pending == 0 and total else "backfilling" if complete else "pending",
            "target_partitions": total,
            "complete_partitions": complete,
            "pending_partitions": pending,
            "deferred_partitions": _nonnegative_int(item.get("deferred")),
            "rows": _nonnegative_int(item.get("rows")),
            "local_bytes": _nonnegative_int(item.get("bytes")),
            "first_data_date": item.get("first_complete_date"),
            "last_data_date": item.get("last_complete_date"),
            "last_receipt_at_utc": item.get("last_receipt_at_utc"),
            "observed_grains": {
                key: value for key, value in (item.get("observed_grains") or {}).items()
                if key in {"1m", "15s", "10s", "5s"} and _nonnegative_int(value) is not None
            } if isinstance(item.get("observed_grains"), Mapping) else {},
            **_network_time_projection(pending, limit),
        })

    calendar = _read_json(root / "calendar.json")
    dates = calendar.get("dates") if isinstance(calendar.get("dates"), list) else []
    dates = [value for value in dates if isinstance(value, str) and len(value) == 10]
    calendar_complete = bool(dates and calendar.get("source_dataset") == CALENDAR_DATASET)
    try:
        calendar_size = (root / "calendar.json").stat().st_size if calendar_complete else None
    except OSError:
        calendar_size = None
        calendar_complete = False
    datasets.append({
        "id": CALENDAR_DATASET, "label": LABELS[CALENDAR_DATASET], "kind": "reference",
        "state": "complete" if calendar_complete else "pending",
        "target_partitions": 1, "complete_partitions": int(calendar_complete),
        "pending_partitions": int(not calendar_complete), "deferred_partitions": 0,
        "rows": len(dates) if calendar_complete else None, "local_bytes": calendar_size,
        "first_data_date": min(dates) if dates else None,
        "last_data_date": max(dates) if dates else None,
        "last_receipt_at_utc": calendar.get("observed_at_utc"),
        **_network_time_projection(int(not calendar_complete), limit),
    })

    master_receipts = sorted((root / "receipts" / MASTER_DATASET).glob("*.json"), reverse=True)
    master: dict[str, Any] = {}
    for path in master_receipts:
        candidate = _read_json(path)
        if candidate.get("status") == "complete" and candidate.get("query_scope") == "full_table_snapshot" and _receipt_file_size(root, candidate) is not None:
            master = candidate
            break
    master_complete = bool(master)
    datasets.append({
        "id": MASTER_DATASET, "label": LABELS[MASTER_DATASET], "kind": "snapshot",
        "state": "complete" if master_complete else "pending",
        "target_partitions": 1, "complete_partitions": int(master_complete),
        "pending_partitions": int(not master_complete), "deferred_partitions": 0,
        "rows": _nonnegative_int(master.get("rows")),
        "local_bytes": _receipt_file_size(root, master),
        "first_data_date": master.get("source_first_date"),
        "last_data_date": master.get("source_last_date"),
        "snapshot_date_taipei": master.get("snapshot_date_taipei"),
        "last_receipt_at_utc": master.get("fetched_at_utc"),
        **_network_time_projection(int(not master_complete), limit),
        "point_in_time_history_available": False,
    })

    complement = _read_json(root / "complement" / "status.json")
    complement_stamp = _stamp(complement.get("observed_at_utc"))
    complement_age = max(0, (observed - complement_stamp).total_seconds()) if complement_stamp else None
    summary_stamp = complement.get("source_status_observed_at_utc", complement.get("observed_at_utc"))
    summary_state = complement.get("status_aggregate_state", (
        "carried_previous_snapshot" if "source_status_observed_at_utc" in complement and summary_stamp else
        "full_snapshot" if summary_stamp else "unavailable"))
    companion_series = complement.get("series") if isinstance(complement.get("series"), Mapping) else {}
    delegated = set(complement.get("delegated_to_sponsor", [])) if isinstance(complement.get("delegated_to_sponsor"), list) else set()
    companion_total = companion_complete = companion_empty = companion_failed = companion_blocked = companion_invalid = companion_exhausted = 0
    for dataset in COMPLEMENT_DATASETS:
        item = companion_series.get(dataset) if isinstance(companion_series.get(dataset), Mapping) else {}
        total = _nonnegative_int(item.get("target")) or 0
        complete = _nonnegative_int(item.get("complete")) or 0
        empty = _nonnegative_int(item.get("observed_empty")) or 0
        failed = _nonnegative_int(item.get("failed")) or 0
        exhausted = _nonnegative_int(item.get('retry_exhausted')) or 0
        blocked = _nonnegative_int(item.get("not_entitled")) or 0
        invalid = _nonnegative_int(item.get("invalid_request")) or 0
        if dataset not in delegated:
            companion_total += total
            companion_complete += complete
            companion_empty += empty
            companion_failed += failed
            companion_blocked += blocked
            companion_invalid += invalid
            companion_exhausted += exhausted
        kind = ("derived" if dataset == 'TaiwanStockTradingDailyReportSecIdAgg' else
                "snapshot" if dataset in COMPLEMENT_SNAPSHOTS else
                "global_history" if dataset in GLOBAL_HISTORY or dataset in FIXED_ID_HISTORY or dataset == 'TaiwanStockNews' else
                "global_equity_history" if dataset in GLOBAL_EQUITY_HISTORY else
                "symbol_history")
        pending = max(0, total - complete - empty - blocked - invalid - exhausted) if total else None
        checked = complete + empty
        frontiers = complement.get('historical_frontiers', {})
        raw_frontier = frontiers.get(dataset, {}) if isinstance(frontiers, Mapping) else {}
        frontier = {key: _nonnegative_int(raw_frontier.get(key)) for key in (
            'known_identifiers','identifiers_with_unseeded_history','unseeded_partition_candidates',
            'materialized_working_set_limit','catalog_contract_version',
            'unseeded_history_candidates','unseeded_forward_candidates','frontier_estimate_contract_version',
            'raw_unseeded_calendar_candidates','excluded_calendar_candidates','already_materialized_candidates',
            'materialized_history_limit','materialized_forward_batch_limit','object_unseeded_candidates')
        } if isinstance(raw_frontier, Mapping) and raw_frontier else {}
        if isinstance(raw_frontier, Mapping) and raw_frontier.get('query_shape') == 'whole_market_storage_object_day':
            frontier['query_shape'] = 'whole_market_storage_object_day'
        unseeded = _nonnegative_int(frontier.get('unseeded_partition_candidates')) or 0
        if unseeded:
            pending = (pending or 0) + unseeded
            if dataset not in delegated:
                companion_total += unseeded
        state = ("delegated" if dataset in delegated else
                 "backfilling" if unseeded else
                 "pending" if not total else
                 "unavailable" if blocked + invalid == total else
                 "retry_exhausted" if exhausted and not pending else
                 "complete" if checked == total else
                 "backfilling" if complete or empty or failed or blocked else "pending")
        datasets.append({
            "id": dataset, "label": '全市場相關新聞' if dataset == 'TaiwanStockNews' else dataset, "kind": kind, "state": state,
            "summary_observed_at_utc": summary_stamp,
            "summary_state": summary_state,
            "target_partitions": total + unseeded or None,
            "materialized_partitions": total,
            "target_is_calendar_candidate_estimate": bool(unseeded),
            "complete_partitions": complete,
            "checked_partitions": checked,
            "unseeded_partition_candidates": unseeded,
            "historical_frontier": frontier,
            "all_history_complete_claim": False,
            "pending_partitions": pending,
            "deferred_partitions": failed,
            "retry_exhausted_partitions": exhausted,
            "retained_rows": _nonnegative_int(item.get('retained_rows')) or 0,
            "retained_bytes": _nonnegative_int(item.get('retained_bytes')) or 0,
            "observed_empty_partitions": empty,
            "not_entitled_partitions": blocked,
            "invalid_request_partitions": invalid,
            "rows": _nonnegative_int(item.get("rows")),
            "local_bytes": _nonnegative_int(item.get("bytes")),
            "first_data_date": item.get("first_data_date"),
            "last_data_date": item.get("last_data_date"),
            "last_receipt_at_utc": item.get("last_attempt_at_utc"),
            **_network_time_projection(pending, limit, excluded=(
                "delegated_owner_no_independent_request_estimate" if dataset in delegated else
                "local_derivation_parent_acquisition_excluded" if dataset in {WIDE_INSTITUTIONAL, 'TaiwanStockTradingDailyReportSecIdAgg'} else
                "source_request_unavailable" if blocked or invalid or exhausted else None)),
            "source_status": ("locally_derived_from_institutional_long"
                              if dataset == WIDE_INSTITUTIONAL else
                              "locally_derived_from_broker_detail_not_independent_provider_response"
                              if dataset == 'TaiwanStockTradingDailyReportSecIdAgg' else
                              "observed_response_only_not_provider_completeness"),
        })

    sponsor = _read_json(root / "sponsor" / "status.json")
    sponsor_stamp = _stamp(sponsor.get("observed_at_utc"))
    sponsor_standby = sponsor.get("state") == "not_entitled" and sponsor.get("tier") in {"Free", "Backer"}
    sponsor_age = max(0, (observed - sponsor_stamp).total_seconds()) if sponsor_stamp else None
    sponsor_series = sponsor.get("series") if isinstance(sponsor.get("series"), Mapping) else {}
    sponsor_total = sponsor_complete = sponsor_empty = sponsor_failed = sponsor_blocked = sponsor_exhausted = 0
    for spec in SPONSOR_SOURCES:
        item = sponsor_series.get(spec.dataset) if isinstance(sponsor_series.get(spec.dataset), Mapping) else {}
        total = _nonnegative_int(item.get("target")) or 0
        complete = _nonnegative_int(item.get("complete")) or 0
        empty = _nonnegative_int(item.get("observed_empty")) or 0
        failed = _nonnegative_int(item.get("failed")) or 0
        blocked = _nonnegative_int(item.get("blocked")) or 0
        exhausted = _nonnegative_int(item.get('retry_exhausted')) or 0
        # Stale pre-migration receipts remain visible on the legacy alias, but
        # must not inflate the current owner's acquisition denominator.
        if spec.dataset not in PRODUCT_HISTORY_STARTS:
            sponsor_total += total
            sponsor_complete += complete
            sponsor_empty += empty
            sponsor_failed += failed
            sponsor_blocked += blocked
            sponsor_exhausted += exhausted
        remaining = max(0, total - complete - empty - blocked - exhausted)
        datasets.append({
            "id": f"{spec.dataset}:all_market", "label": f"{spec.dataset}（Sponsor 全市場）",
            "kind": "sponsor_" + spec.grain,
            "state": "delegated" if spec.dataset in PRODUCT_HISTORY_STARTS else
                     "waiting_entitlement" if sponsor_standby else
                     "unavailable" if blocked and blocked == total else
                     "retry_exhausted" if exhausted and remaining == 0 else
                     "complete" if total and remaining == 0 else
                     "backfilling" if complete or empty or failed else "pending",
            "target_partitions": total or None,
            "complete_partitions": complete,
            "checked_partitions": complete + empty,
            "pending_partitions": remaining if total else None,
            "deferred_partitions": failed,
            "retry_exhausted_partitions": exhausted,
            "retained_rows": _nonnegative_int(item.get('retained_rows')) or 0,
            "retained_bytes": _nonnegative_int(item.get('retained_bytes')) or 0,
            "observed_empty_partitions": empty,
            "not_entitled_partitions": blocked,
            "rows": _nonnegative_int(item.get("rows")),
            "local_bytes": _nonnegative_int(item.get("bytes")),
            "first_data_date": item.get("first_data_date"),
            "last_data_date": item.get("last_data_date"),
            "last_receipt_at_utc": item.get("last_attempt_at_utc"),
            **_network_time_projection(remaining if total else None, limit, excluded=(
                "delegated_owner_no_independent_request_estimate" if spec.dataset in PRODUCT_HISTORY_STARTS else
                "local_derivation_parent_acquisition_excluded" if spec.dataset == WIDE_INSTITUTIONAL else
                "source_request_unavailable" if blocked or exhausted else None)),
            "source_status": ("delegated_to_complement_product_history"
                              if spec.dataset in PRODUCT_HISTORY_STARTS else
                              "observed_sponsor_market_response_not_provider_completeness"),
            "excluded_observation_dates": _nonnegative_int(item.get("not_observation_date")) or 0,
            "calendar_wait_partitions": _nonnegative_int(item.get("calendar_wait")) or 0,
        })
    files = sponsor.get('report_files')
    if isinstance(files,Mapping):
        counts=files.get('states') or {}
        total=_nonnegative_int(files.get('candidate_files'))
        complete=_nonnegative_int(counts.get('complete')) or 0
        missing=_nonnegative_int(counts.get('source_missing')) or 0
        remaining=_nonnegative_int(files.get('remaining_initial_lookup_requests'))
        datasets.append({'id':'TaiwanStockFinancialReportFile:all_market',
            'label':'財報與年報原檔（PDF／Word）','kind':'sponsor_report_binary',
            'state':'backfilling' if remaining else 'checked_with_source_gaps' if missing else 'pending',
            'target_partitions':total,'complete_partitions':complete,'checked_partitions':complete+missing,
            'pending_partitions':remaining,'observed_missing_files':missing,'rows':None,'local_bytes':None,
            'first_data_date':None,'last_data_date':None,'raw_source_publish':False,
            'source_status':'private_original_files; source_missing_is_not_a_complete_report',
            **_network_time_projection(remaining,limit)})
    for dataset, reason in SPONSOR_UNSCHEDULED.items():
        datasets.append({
            "id": f"{dataset}:sponsor_unallocated", "label": f"{dataset}（未排程）",
            "kind": "sponsor_unscheduled", "state": "unavailable",
            "target_partitions": None, "complete_partitions": 0,
            "checked_partitions": 0, "pending_partitions": None,
            "rows": None, "local_bytes": None,
            "first_data_date": None, "last_data_date": None,
            **_network_time_projection(None, limit, excluded="source_not_scheduled"),
            "source_status": reason,
        })

    session_total = _nonnegative_int(status.get("total_session_day_tasks"))
    update_sources = {name: read_summary(path) for name, path in (
        ('free', root), ('sponsor', root / 'sponsor'), ('complement', root / 'complement'))}
    next_checks = {name: queued_next_checks(root / name, observed) for name in ('sponsor', 'complement')}
    for row in datasets:
        dataset = row['id'].split(':')[0]
        owner = ('complement' if dataset in PRODUCT_HISTORY_STARTS else
                 'sponsor' if row['kind'].startswith('sponsor_') or dataset in delegated else
                 'free' if dataset in {*SESSION_DATASETS, CALENDAR_DATASET, MASTER_DATASET} else 'complement')
        derived = dataset == WIDE_INSTITUTIONAL or (row['kind'] == 'derived' and row['state'] != 'delegated')
        monitored_dataset = ('TaiwanStockInstitutionalInvestorsBuySell' if dataset == WIDE_INSTITUTIONAL else
                             'TaiwanStockTradingDailyReport' if derived else dataset)
        source = update_sources[owner]
        item = source['datasets'].get(monitored_dataset, {})
        due = next_checks.get(owner, {}).get(monitored_dataset)
        if dataset == CALENDAR_DATASET:
            due = calendar_next_check(root, observed).isoformat()
        if due is None:
            expected = next_release_check(monitored_dataset, observed)
            due = expected.isoformat() if expected else item.get('next_check_at_utc')
        row['update_monitor'] = {
            'contract_version': UPDATE_CONTRACT_VERSION,
            'state': 'observed' if item else source['state'] if source['state'] == 'unreadable' else 'not_observed',
            **item, 'next_check_at_utc': due, 'release': release_details(monitored_dataset),
            'owner': owner,
            'provider_published_at_utc': None,
        }
        if derived:
            row['update_monitor'].update(state='derived_local', derived_from=monitored_dataset,
                                         local_materialized_at_utc=row.get('last_receipt_at_utc'))
    session_complete = _nonnegative_int(status.get("complete_session_day_tasks"))
    pending = max(0, session_total - session_complete) if session_total is not None and session_complete is not None else None
    all_total = session_total + 2 + companion_total + sponsor_total if session_total is not None else None
    all_complete = session_complete + int(calendar_complete) + int(master_complete) + companion_complete + sponsor_complete if session_complete is not None else None
    all_checked = all_complete + companion_empty + sponsor_empty if all_complete is not None else None
    all_pending = max(0, all_total - all_complete - companion_empty - sponsor_empty - companion_blocked - companion_invalid - sponsor_blocked - companion_exhausted - sponsor_exhausted) if all_total is not None and all_complete is not None else None
    state = str(status.get("state") or "not_started")
    known_states = {"running", "backfilling", "current", "protected_opening", "waiting_retry",
                    "rate_limited", "not_entitled", "not_started"}
    if state not in known_states and not state.startswith("calendar_"):
        state = "unknown"
    workers = {name: _worker_liveness(path, value, observed) for name, path, value in (
        ('free', root, status), ('complement', root / 'complement', complement),
        ('sponsor', root / 'sponsor', sponsor))}
    fresh_base = (age is not None and age <= 180) or workers['free']['alive']
    fresh_complement = (complement_age is not None and complement_age <= 180) or workers['complement']['alive']
    fresh_sponsor = (sponsor_age is not None and sponsor_age <= 180) or workers['sponsor']['alive']
    def waiting_for_sample(worker):
        return worker.get("state") == "disk_guard" and _capacity_probe_pending(worker.get("capacity_admission") or {})
    health = (
        "unavailable" if age is None and complement_age is None and sponsor_age is None else
        "stale" if not fresh_base and not fresh_complement and not fresh_sponsor else
        "degraded" if (fresh_base and (state.startswith("calendar_") or state in {"not_entitled", "rate_limited"})) or
                      (fresh_complement and not waiting_for_sample(complement) and complement.get("state") in {"rate_limited", "disk_guard", "invalid_token", "ip_banned", "account_unverified"}) or
                      (fresh_sponsor and not sponsor_standby and not waiting_for_sample(sponsor) and sponsor.get("state") in {"rate_limited", "disk_guard", "invalid_token", "ip_banned", "account_unverified", "not_entitled"}) else
        "updating" if (fresh_base and state in {"running", "backfilling"}) or
                      (fresh_complement and complement.get("state") == "running") or
                      (fresh_sponsor and sponsor.get("state") == "running") else
        "waiting"
    )
    # Free only owns two session series; its "current" cannot stand for every
    # Sponsor/Complement history. Liveness, backlog and completeness are distinct.
    free_state = state
    if health == 'updating':
        state = 'running'
    elif health in {'stale', 'unavailable'}:
        state = health
    elif health == 'degraded':
        state = 'degraded'
    elif all_pending:
        state = 'waiting_retry' if companion_failed + sponsor_failed else 'backfilling'
    else:
        state = 'waiting'
    latest_results = []
    for name, worker_status in (('free', status), ('complement', complement), ('sponsor', sponsor)):
        task = _public_task(worker_status.get('last_task'))
        if task:
            stamp = _stamp(task.get('observed_at_utc')) or _stamp(worker_status.get('observed_at_utc'))
            if stamp and stamp <= observed + timedelta(seconds=60):
                latest_results.append((stamp, {**task, 'owner': name}))
    latest_result = max(latest_results, key=lambda item: item[0])[1] if latest_results else None
    candidate_tasks = sum(row.get('unseeded_partition_candidates', 0) for row in datasets
                          if row['state'] != 'delegated')
    traffic = _sampled_traffic(root, observed, limit, receipt=minute_receipt)
    if traffic is None:
        traffic = _traffic(root, observed, limit)
    local_bytes = sum(item["local_bytes"] or 0 for item in datasets)
    history_order = history_order_metadata()
    history_order['applied'] = (complement.get('dispatch_contract_version', 0) >= 3
                                and complement.get('history_order') == history_order_metadata())
    ranks = {stage.dataset: (rank, stage) for rank, stage in enumerate(HISTORY_STAGES, 1)}
    for row in datasets:
        if row['id'] in ranks:
            rank, stage = ranks[row['id']]
            row.update(history_rank=rank, history_stage_key=stage.key, label=stage.label)
    datasets.sort(key=lambda row: row.get('history_rank', len(HISTORY_STAGES) + 1))
    try:
        filesystem_free = shutil.disk_usage(root).free
    except OSError:
        filesystem_free = None
    return {
        "schema_version": 1,
        "generated_at_utc": observed.isoformat(),
        "read_only": True,
        "production_control_possible": False,
        "health": health,
        "status_age_seconds": round(min(value for value in (age, complement_age, sponsor_age) if value is not None))
            if age is not None or complement_age is not None or sponsor_age is not None else None,
        "acquisition": {
            "workers": workers,
            "sponsor_entitlement_wait": sponsor_standby,
            "capacity_probe_wait": [name for name, worker in (("complement", complement), ("sponsor", sponsor))
                                    if waiting_for_sample(worker)],
            "history_order": history_order,
            "calendar_wait_tasks": sum(row.get('calendar_wait_partitions', 0) for row in datasets),
            "completion_estimate": public_completion_estimate(root, observed),
            "state": state,
            "free_state": free_state,
            "latest_result": latest_result,
            "unseeded_candidate_tasks": candidate_tasks,
            "materialized_tasks": max(0, all_total - candidate_tasks) if all_total is not None else None,
            "materialized_pending_tasks": max(0, all_pending - candidate_tasks) if all_pending is not None else None,
            "target_is_calendar_candidate_estimate": candidate_tasks > 0,
            "observed_at_utc": status.get("observed_at_utc"),
            "total_session_day_tasks": session_total,
            "complete_session_day_tasks": session_complete,
            "pending_session_day_tasks": pending,
            "total_tasks": all_total,
            "complete_tasks": all_complete,
            "checked_tasks": all_checked,
            "pending_tasks": all_pending,
            "observed_empty_tasks": companion_empty + sponsor_empty,
            "failed_tasks": companion_failed + sponsor_failed,
            "retry_exhausted_tasks": companion_exhausted + sponsor_exhausted,
            "retained_rows": sum(row.get('retained_rows', 0) for row in datasets if row['state'] != 'delegated'),
            "not_entitled_tasks": companion_blocked + sponsor_blocked,
            "invalid_request_tasks": companion_invalid,
            "unknown_universe_datasets": sum(1 for row in datasets if row["target_partitions"] is None),
            "candidate_universe": {
                key: _nonnegative_int(complement.get("candidate_universe", {}).get(key))
                for key in ("finmind_current_master_stock_ids", "official_delisted_stock_ids",
                            "additional_official_delisted_ids")
            } if isinstance(complement.get("candidate_universe"), Mapping) else {},
            "complement_state": complement.get("state") if complement else "not_started",
            "sponsor_state": sponsor.get("state") if sponsor else "not_started",
            "sponsor_observed_at_utc": sponsor.get("observed_at_utc"),
            "sponsor_active_tasks": sponsor.get("active_tasks", [])[:8] if isinstance(sponsor.get("active_tasks"), list) else [],
            "sponsor_last_task": _public_task(sponsor.get("last_task")),
            "complement_observed_at_utc": complement.get("observed_at_utc"),
            "complement_status_age_seconds": round(complement_age) if complement_age is not None else None,
            "complement_summary_observed_at_utc": summary_stamp,
            "complement_summary_state": summary_state,
            "complement_active_task": {
                key: complement.get("active_task", {}).get(key)
                for key in ("dataset", "data_id", "partition")
            } if isinstance(complement.get("active_task"), Mapping) else None,
            "complement_next_task": {
                key: complement.get("next_task", {}).get(key)
                for key in ("dataset", "data_id", "partition")
            } if isinstance(complement.get("next_task"), Mapping) else None,
            "complement_last_task": _public_task(complement.get('last_task')),
            "retry_deferred_tasks": (_nonnegative_int(status.get("retry_deferred_tasks")) or 0) + companion_failed + sponsor_failed,
            **_network_time_projection(all_pending, limit, excluded=(
                "global_contracts_or_entitlements_unresolved" if companion_blocked or companion_invalid or sponsor_blocked else None)),
            "last_task": {key: status.get("last_task", {}).get(key) for key in ("dataset", "date", "status", "rows")}
                if isinstance(status.get("last_task"), Mapping) else None,
            "active_task": {key: status.get("active_task", {}).get(key) for key in ("dataset", "date", "started_at_utc")}
                if isinstance(status.get("active_task"), Mapping) else None,
            "queue_preview": [
                {key: row.get(key) for key in ("dataset", "date")}
                for row in status.get("queue_preview", [])[:12]
                if isinstance(row, Mapping)
            ] if isinstance(status.get("queue_preview"), list) else [],
            "news": "enabled_whole_market_calendar_day",
            "training": "raw_downloaded_not_pit_validated",
        },
        "quota": {**traffic,
                  "account_tier": account.get("tier") if account_fresh else None,
                  "provider_used_in_hour": _nonnegative_int(account.get("provider_used_in_hour")) if account_fresh else None,
                  "provider_observed_at_utc": account.get("observed_at_utc") if account_fresh else None,
                  "backfill_allocation": allocation},
        "storage": {"local_bytes": local_bytes, "filesystem_free_bytes": filesystem_free,
                    "unit": "receipt_backed_local_bytes", "estimated_total_bytes": None},
        "datasets": datasets,
        "update_monitor": {
            'contract_version': UPDATE_CONTRACT_VERSION,
            'workers': {name: value['state'] for name, value in update_sources.items()},
            'basis': 'validated_download_observations_not_exact_publication',
            'extra_provider_calls': 0,
        },
        "scope": {
            "scheduled_datasets": [*SESSION_DATASETS, CALENDAR_DATASET, MASTER_DATASET,
                                   *COMPLEMENT_DATASETS, *[f"{spec.dataset}:all_market" for spec in SPONSOR_SOURCES]],
            "excluded": [*SPONSOR_UNSCHEDULED],
            "public_raw_rows_exposed": False,
            "cold_published": False,
        },
    }
