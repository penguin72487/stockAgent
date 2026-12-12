"""Credential-free projection for the public FinLab data and quota page."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import hashlib
import json
import math
from pathlib import Path
import shutil
import sqlite3
import statistics
from typing import Any, Mapping
from stockagent.live.dashboard_updates import read_json_snapshot

from scripts.finlab_release_gate import catalog_readiness
from stockagent.data.finlab_acquisition_contract import (
    UPSTREAM_CHECK_MODES, safe_stem, WORKLOAD_CONTRACT_VERSION, intraday_progress, process_owner_alive,
)
from scripts.snapshot_finlab_quota import load_quota_history
from stockagent.data.finlab_progress import annotate_inventory
from stockagent.data.finlab_plan_access import account_plan_kind
from stockagent.data.finlab_tick_eta import estimate_tick_progress, load_batches
from stockagent.data.finlab_quota_policy import ACQUISITION_POLICY_VERSION, load_policy, quota_admission


STAGE_DATASET = "tw-public-research-finlab-2014-v4"


def _intraday_configuration(settings, kind: str) -> dict:
    """One acquisition identity for worker checks and both ETA projections."""
    if kind not in {"tw_minute", "tw_tick"}:
        raise ValueError("unsupported FinLab configuration family")
    prefix = "minute" if kind == "tw_minute" else "tick"
    workers = getattr(settings, f"{prefix}_workers")
    span = getattr(settings, f"{prefix}_range_calendar_days")
    depth = getattr(settings, f"{prefix}_queue_depth")
    threads = settings.minute_download_threads if kind == "tw_minute" else 1
    pipeline = workers > 1 or span > 1 or threads > 1 or depth > 1
    return {
        "acquisition_policy_version": ACQUISITION_POLICY_VERSION,
        "configuration_fingerprint": settings.fingerprint,
        "processing_engine": "rolling_range_process_pool" if pipeline and depth > 1 else
                             "bounded_range_process_pool" if pipeline else "single_stock_day",
        "pipeline_workers": workers, "range_calendar_days": span, "download_threads": threads,
        "queue_depth": depth,
        "authorization_slots": min(workers, getattr(settings, f"{prefix}_authorization_slots")),
        "http_keepalive": getattr(settings, f"{prefix}_http_keepalive") if pipeline else False,
    }


def _public_workload(root: Path, datasets: list[dict], now: datetime) -> dict:
    """Project only workload counters; no cache paths, raw frames or SDK calls."""
    raw = _read_json(root / "artifacts/live/finlab/workload_latest.json", {})
    if not isinstance(raw, Mapping) or raw.get("contract_version") not in {3, WORKLOAD_CONTRACT_VERSION}:
        return {"contract_version": WORKLOAD_CONTRACT_VERSION, "state": "unavailable"}

    def fields(value, names):
        if not isinstance(value, Mapping):
            return {}
        return {k: (None if isinstance(value[k], float) and not math.isfinite(value[k]) else value[k])
                for k in names.split() if k in value
                and (value[k] is None or isinstance(value[k], (str, int, float, bool)))}

    result = fields(raw, "contract_version state generated_at_utc catalog_sha256 catalog_observed_at_utc "
                    "catalog_keys scope cycle_started_at_utc refresh_days general_keys refresh_pending "
                    "unknown_transfer_keys unknown_record_keys stored_parquet_bytes eta_basis "
                    "all_data_finish_at_utc all_data_finish_reason daily_budget_bytes "
                    "quota_policy_version incremental_quota_policy incremental_daily_capacity_bytes "
                    "actionable_complete blocked_count "
                    "overhead_seconds_per_key_estimate overhead_samples expected_pending_payload_bytes")
    known = {row["key"] for row in datasets}
    result["blocked_keys"] = [key for key in raw.get("blocked_keys", []) if isinstance(key, str) and key in known]
    result["validation_waiting_keys"] = [key for key in raw.get("validation_waiting_keys", []) if isinstance(key, str) and key in known]
    result["transfer"] = fields(raw.get("transfer"), "completed_bytes remaining_bytes_estimate total_bytes_estimate local_source_bytes ratio basis")
    result["work_time"] = fields(raw.get("work_time"), "completed_seconds remaining_seconds_estimate total_seconds_estimate unknown_keys ratio")
    result["records"] = [fields(row, "unit label local_count completed_count remaining_estimate total_estimate ratio")
                         for row in raw.get("records", []) if isinstance(row, Mapping)
                         and row.get("unit") in {"wide_values", "event_rows", "metadata_values"}]
    result["tick"] = fields(raw.get("tick"), "observed_at_utc local_rows local_parquet_bytes candidate_partitions "
                             "receipted_partitions remaining_transfer_bytes finish_at_utc reason")
    result["scenarios"] = {name: fields(raw.get("scenarios", {}).get(name),
                                       "state finish_at_utc remaining_seconds processing_seconds quota_opening_wait_seconds "
                                       "queue_wait_seconds total_wait_seconds "
                                       "quota_resets quota_share duration_factor newly_due_checks simulated_checks") for name in ("fast", "reference", "slow")}
    result["stages"] = []
    for stage in raw.get("stages", []):
        if not isinstance(stage, Mapping) or stage.get("id") not in {
                "priority_updates", "history", "updates", "metadata", "source_issues", "tick"}:
            continue
        public = fields(stage, "id label state total_keys pending_keys blocked_keys completed_keys "
                        "remaining_bytes_estimate unknown_transfer_keys remaining_work_seconds_estimate "
                        "unknown_time_keys next_check_at_utc reason source_weight_total_bytes "
                        "source_weight_completed_bytes progress_ratio promoted_keys incremental_quota_exempt_keys")
        public.update(fields(stage, "next_retry_at_utc cooldown_keys measured_finish_at_utc measured_keys"))
        public["records"] = [fields(row, "unit count") for row in stage.get("records", [])
                             if isinstance(row, Mapping) and row.get("unit") in {
                                 "wide_values", "event_rows", "metadata_values"}]
        public["scenarios"] = {name: fields(stage.get("scenarios", {}).get(name),
                                            "state start_at_utc finish_at_utc")
                               for name in ("fast", "reference", "slow")}
        wave = stage.get("next_wave")
        if isinstance(wave, Mapping):
            public["next_wave"] = fields(wave, "check_at_utc keys transfer_bytes_estimate basis dispatch_interval_seconds")
            public["next_wave"]["scenarios"] = {name: fields(wave.get("scenarios", {}).get(name),
                                                       "state start_at_utc finish_at_utc")
                                                   for name in ("fast", "reference", "slow")}
        result["stages"].append(public)
    rows = raw.get("datasets", [])
    result["datasets"] = [fields(row, "key downloaded needs_refresh blocked_reason queue_role scheduled "
                                  "transfer_bytes transfer_basis fetch_seconds time_basis record_count record_unit "
                                  "stored_rows estimated_finish_at_utc next_source_check_at_utc expected_payload_bytes payload_basis "
                                  "incremental_quota_exempt retry_at_utc source_checked_at_utc")
                          for row in rows if isinstance(row, Mapping) and row.get("key") in known]
    age = _age_seconds(raw.get("generated_at_utc"), now)
    result["age_seconds"] = age
    capacity = raw.get("dispatch_capacity")
    if isinstance(capacity, Mapping) and capacity.get("state") == "deferred":
        capacity_at = _utc(capacity.get("observed_at_utc"))
        if capacity_at is not None and 0 <= (now - capacity_at).total_seconds() <= 180:
            result["dispatch_capacity"] = fields(capacity, "state reason available_bytes required_bytes "
                                                          "physical_free_bytes required_bytes_including_reserve observed_at_utc")
    expected = {key for key in known if not key.startswith(("tw_tick:", "tw_minute:", "tw_futures_minute:"))}
    visible = {row["key"] for row in result["datasets"]}
    # The scheduler can include paid-capture/priority keys outside the
    # public roster. Bind the projection to native discovery, then redact
    # those extra names without discarding the aggregate workload.
    exact_discovery = False
    if raw.get("discovery_keys_sha256"):
        discovery = _read_json(root / "data_finlab/catalog/discovery.json", {})
        keys = discovery.get("keys") if isinstance(discovery, Mapping) else None
        if isinstance(keys, list) and keys and all(isinstance(key, str) for key in keys):
            digest = hashlib.sha256(json.dumps(sorted(keys), ensure_ascii=False).encode()).hexdigest()
            exact_discovery = (digest == raw["discovery_keys_sha256"]
                               and expected.intersection(keys) <= visible)
    if age is None or age > 180 or _utc(raw.get("generated_at_utc")) > now:
        result["state"] = "stale"
    elif (not exact_discovery if raw.get("discovery_keys_sha256") else visible != expected) or len(result["datasets"]) != len(visible):
        result["state"] = "catalog_mismatch"
    if result["state"] in {"available", "catalog_unverified"} and exact_discovery:
        result["measured_queue"] = fields(raw.get("measured_queue"),
            "state scheduled_keys priced_keys timed_keys unknown_payload_keys sdk_sample_keys estimated_payload_bytes "
            "processing_seconds finish_at_utc quota_reset_at_utc basis")
    else:
        for stage in result["stages"]:
            stage.pop("measured_finish_at_utc", None)
            stage.pop("measured_keys", None)
    if result["state"] != "available":
        result["transfer"]["ratio"] = None
        result["work_time"]["ratio"] = None
        for measure in result["records"]:
            measure["ratio"] = None
        result["scenarios"] = {}
        for stage in result["stages"]:
            stage["scenarios"] = {}
            stage["state"] = "stale"
            stage["progress_ratio"] = None
            stage.pop("next_wave", None)
        for row in result["datasets"]:
            row["estimated_finish_at_utc"] = None
    return result


def _public_quota_series(history: list[dict], now: datetime) -> list[dict]:
    """Keep every recent sample, and bound older chart points by time buckets."""

    cutoff = now - timedelta(days=30)
    recent_cutoff = now - timedelta(days=1)
    older: dict[int, dict] = {}
    recent: list[dict] = []
    for row in history:
        timestamp = _utc(row.get("observed_at_utc"))
        used = row.get("used_mb")
        limit = row.get("limit_mb")
        if (timestamp is None or not cutoff <= timestamp <= now
                or not isinstance(used, (int, float))
                or not isinstance(limit, (int, float)) or limit <= 0):
            continue
        point = {"observed_at_utc": timestamp.isoformat(), "used_mb": used, "limit_mb": limit}
        if timestamp >= recent_cutoff:
            recent.append(point)
        else:
            older[int(timestamp.timestamp() // (20 * 60))] = point
    return sorted([*older.values(), *recent], key=lambda row: row["observed_at_utc"])


def _read_json(path: Path, default: Any) -> Any:
    return read_json_snapshot(path, default)


def _utc(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.astimezone(UTC) if parsed.tzinfo is not None else None
    except ValueError:
        return None


def _age_seconds(value: object, now: datetime) -> int | None:
    observed = _utc(value)
    return max(0, int((now - observed).total_seconds())) if observed else None


def _positive_seconds(value: object) -> float | None:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return None
    return float(value) if 0 < value < 86_400 else None


def _per_key_estimates(root: Path, datasets: list[dict[str, Any]],
                       now: datetime) -> None:
    """Use measured full SDK fetches, not count/time extrapolation or quota MB."""
    samples: dict[str, list[float]] = {}
    receipts: dict[str, Mapping[str, Any]] = {}
    for row in datasets:
        key = row["key"]
        receipt = _read_json(root / "data_finlab/receipts" / f"{safe_stem(key)}.json", {})
        if (not isinstance(receipt, Mapping) or receipt.get("dataset") != key
                or receipt.get("status") != "downloaded_unverified_for_pit"
                or row.get("state") != "downloaded"):
            continue
        receipts[key] = receipt
        seconds = _positive_seconds(receipt.get("last_fetch_elapsed_seconds"))
        if seconds is not None:
            samples.setdefault(str(row.get("category") or ""), []).append(seconds)
    active = _read_json(root / "data_finlab/runs/latest.json", {})
    owner = active.get("owner") if isinstance(active, Mapping) else None
    active = active if (isinstance(active, Mapping) and active.get("state") == "running"
                        and process_owner_alive(owner, started_at_utc=active.get("started_at_utc"), now=now)) else {}
    for row in datasets:
        key = row["key"]
        receipt = receipts.get(key, {})
        own = _positive_seconds(receipt.get("last_fetch_elapsed_seconds"))
        group = samples.get(str(row.get("category") or ""), [])
        # Three independent completed keys prevent a single unusually small
        # table from defining a family-wide forecast.
        if own is not None:
            low = high = own
            basis, sample_count = "same_key_previous_fetch", 1
        elif len(group) >= 3:
            ordered = sorted(group)
            low = statistics.median(ordered)
            high = ordered[(9 * len(ordered) - 1) // 10]
            basis, sample_count = "same_category_measured", len(group)
        else:
            low = high = None
            basis, sample_count = "insufficient_measured_samples", len(group)
        checked = _utc(receipt.get("source_checked_at_utc"))
        row["source_checked_at_utc"] = checked.isoformat() if checked else None
        warning = receipt.get("history_scope_regression")
        if isinstance(warning, Mapping):
            row["history_scope_warning"] = {
                field: warning[field] for field in (
                    "omitted_field_count_lower_bound", "non_null_count_decline",
                    "source_corruption_proven", "all_history_complete",
                ) if type(warning.get(field)) in (int, bool)
            }
        relative = Path(str(receipt.get("parquet_path") or ""))
        data_path = (root / "data_finlab" / relative).resolve()
        row["local_bytes"] = (
            data_path.stat().st_size if row.get("state") == "downloaded"
            and not relative.is_absolute() and relative.parts[:1] == ("datasets",)
            and data_path.is_relative_to((root / "data_finlab").resolve())
            and data_path.is_file() else None
        )
        if row.get("state") == "partial_windowed":
            row["local_bytes"] = row.get("partition_bytes")
        row["latest_check_within_24h"] = bool(
            receipt.get("source_check_mode") in UPSTREAM_CHECK_MODES
            and checked and timedelta(0) <= now - checked <= timedelta(hours=24)
        )
        row["observed_last_fetch_seconds"] = round(own, 1) if own is not None else None
        row["estimated_fetch_seconds_low"] = round(low, 1) if low is not None else None
        row["estimated_fetch_seconds_high"] = round(high, 1) if high is not None else None
        row["estimate_basis"] = basis
        row["estimate_samples"] = sample_count
        row["estimated_finish_at_utc"] = None
        row["estimated_remaining_seconds"] = None
        row["active"] = active.get("active_key") == key
        row["running_elapsed_seconds"] = None
        if row["active"]:
            started = _utc(active.get("active_started_at_utc"))
            if started and timedelta(0) <= now - started:
                row["running_elapsed_seconds"] = round((now - started).total_seconds())
                if high is not None and now - started < timedelta(seconds=high):
                    row["estimated_remaining_seconds"] = round(high - (now - started).total_seconds())
                    row["estimated_finish_at_utc"] = (started + timedelta(seconds=high)).isoformat()


def _volume_estimate(datasets: list[dict[str, Any]],
                     expected_catalog_keys: int | None) -> dict[str, Any]:
    """Estimate current Parquet bytes, separately from SDK traffic and completion.

    The catalogue does not publish per-key sizes.  Missing keys use the median
    of measured files in their category, then the global median if that category
    has no sample.  The p90 scenario is illustrative, never an upper bound.
    """
    groups: dict[str, list[int]] = {}
    measured = 0
    measured_files = 0
    for row in datasets:
        size = row.get("local_bytes")
        if row.get("state") == "downloaded" and isinstance(size, int) and size > 0:
            groups.setdefault(str(row.get("category") or ""), []).append(size)
            measured += size
            measured_files += 1
    samples = sorted(size for sizes in groups.values() for size in sizes)
    result: dict[str, Any] = {
        "unit": "local_parquet_bytes",
        "measured_bytes": measured,
        "measured_files": measured_files,
        "catalog_keys": len(datasets),
        "expected_catalog_keys": expected_catalog_keys,
        "catalog_verified": (
            type(expected_catalog_keys) is int
            and expected_catalog_keys > 0
            and expected_catalog_keys == len(datasets)
            and len({row["key"] for row in datasets}) == len(datasets)
        ),
        "unmeasured_keys": len(datasets) - measured_files,
        "same_category_estimated_keys": 0,
        "small_category_estimated_keys": 0,
        "global_estimated_keys": 0,
        "estimated_total_bytes": None,
        "estimated_remaining_bytes": None,
        "high_scenario_total_bytes": None,
        "estimated_coverage_ratio": None,
        "basis": "現有收據指向的本機 Parquet 檔案大小；未下載鍵依同類或全域已下載鍵大小中位數外推。",
    }
    if not samples or result["catalog_verified"] is False:
        return result
    ordered_groups = {category: sorted(sizes) for category, sizes in groups.items()}
    forecast = 0
    high_forecast = 0
    for row in datasets:
        size = row.get("local_bytes")
        if row.get("state") == "downloaded" and isinstance(size, int) and size > 0:
            continue
        category_samples = ordered_groups.get(str(row.get("category") or ""), [])
        if len(category_samples) >= 3:
            basis = "same_category_estimated_keys"
            selected = category_samples
        elif category_samples:
            basis = "small_category_estimated_keys"
            selected = category_samples
        else:
            basis = "global_estimated_keys"
            selected = samples
        result[basis] += 1
        forecast += round(statistics.median(selected))
        high_forecast += selected[(9 * len(selected) - 1) // 10]
    result["estimated_remaining_bytes"] = forecast
    result["estimated_total_bytes"] = measured + forecast
    result["high_scenario_total_bytes"] = measured + high_forecast
    result["estimated_coverage_ratio"] = (
        measured / (measured + forecast) if measured + forecast else None
    )
    return result


def _training_status(root: Path, staged_root: Path) -> dict[str, Any]:
    local_receipt = _read_json(
        root / "artifacts/research_features/tw_public_research_finlab_2014_v4.finlab_research.json",
        {},
    )
    staged_receipt = _read_json(
        staged_root / "release_receipt.json",
        {},
    )
    delivery = _read_json(root / "artifacts/live/finlab/training_delivery.json", {})
    if not isinstance(local_receipt, Mapping):
        local_receipt = {}
    if not isinstance(staged_receipt, Mapping):
        staged_receipt = {}
    if not isinstance(delivery, Mapping):
        delivery = {}
    staged = staged_receipt.get("status") == "complete" and staged_receipt.get("research_only") is True
    local_ready = local_receipt.get("research_only") is True and bool(local_receipt.get("output_sha256"))
    try:
        staged_receipt_hash = hashlib.sha256(
            (staged_root / "release_receipt.json").read_bytes()
        ).hexdigest()
    except OSError:
        staged_receipt_hash = None
    cold_verified = (
        staged
        and delivery.get("cold_objects_verified") is True
        and delivery.get("dataset") == STAGE_DATASET
        and delivery.get("feature_rows") == staged_receipt.get("feature_rows")
        and delivery.get("model_channels") == staged_receipt.get("model_channels")
        and delivery.get("base_feature_sha256") == staged_receipt.get("base_feature_sha256")
        and delivery.get("staged_receipt_sha256") == staged_receipt_hash
        and isinstance(delivery.get("snapshot_id"), str)
    )
    return {
        "state": "private_cold_verified" if cold_verified else "staged_for_private_cold" if staged else "local_research_table" if local_ready else "not_built",
        "research_only": True,
        "historical_point_in_time": False,
        "local_rows": local_receipt.get("rows") if local_ready else None,
        "local_finlab_channels": len(local_receipt.get("feature_columns") or ()) if local_ready else None,
        "local_source_keys": len(local_receipt.get("inputs", {}).get("sources") or ()) if local_ready else None,
        "staged_rows": staged_receipt.get("feature_rows") if staged else None,
        "staged_model_channels": staged_receipt.get("model_channels") if staged else None,
        "staged_end_date": staged_receipt.get("end_date") if staged else None,
        "cold_publication": "verified_exact_release" if cold_verified else "not_verified",
        "cold_snapshot_id": delivery.get("snapshot_id") if cold_verified else None,
        "cold_verified_at_utc": delivery.get("observed_at_utc") if cold_verified else None,
        "base_cold_feature_match": delivery.get("base_cold_feature_match") is True if cold_verified else False,
        "base_cold_snapshot_id": delivery.get("base_snapshot_id") if cold_verified else None,
        "remote_materialization": "not_verified",
        "basis": "本機研究表／分發區收據；遠端 READY 與實際訓練需另行核驗。",
    }


def build_finlab_public_status(
    repo_root: Path, *, now: datetime | None = None, staged_root: Path | None = None
) -> dict[str, Any]:
    """Read only sanitized receipts; never consult SDK or expose source frames."""

    root = Path(repo_root)
    observed = (now or datetime.now(UTC)).astimezone(UTC)
    monitor = _read_json(root / "artifacts/live/data_monitor/public_status.json", {})
    if not isinstance(monitor, Mapping):
        monitor = {}
    if monitor and (
        monitor.get("read_only") is not True
        or monitor.get("production_control_possible") is not False
    ):
        raise ValueError("untrusted data-monitor snapshot")
    acquisition = monitor.get("finlab_acquisition", {})
    acquisition = acquisition if isinstance(acquisition, Mapping) else {}
    monitor_age = _age_seconds(monitor.get("generated_at_utc"), observed)
    all_rows = monitor.get("sources") if isinstance(monitor.get("sources"), list) else []
    datasets: list[dict[str, Any]] = []
    public_states = {
        "downloaded", "pending", "deferred_resource", "deferred_windowed", "partial_windowed",
        "provider_error", "provider_empty", "resource_timeout", "vip_only",
        "authentication_failed", "quota_wait",
    }
    public_attempts = {
        "provider_error", "provider_empty", "timed_out", "vip_only",
        "authentication_failed", "quota_exhausted", "resource_deferred", "normalization_error",
    }
    public_deferred_reasons = {
        "oversized_metadata", "oversized_table", "oversized_wide_refresh", "requires_date_window",
    }
    for item in all_rows:
        if not isinstance(item, Mapping):
            continue
        row_id = str(item.get("id") or "")
        if not row_id.startswith("finlab:") or row_id == "finlab:catalog-acquisition":
            continue
        stats = item.get("record_stats") if isinstance(item.get("record_stats"), Mapping) else {}
        source_state = item.get("finlab_acquisition_state")
        deferred_reason = item.get("finlab_deferred_reason")
        attempt_status = item.get("finlab_attempt_status")
        attempted = _utc(item.get("finlab_last_attempt_at_utc"))
        retry = _utc(item.get("finlab_next_retry_at_utc"))
        provider_rows = item.get("finlab_provider_rows")
        provider_fields = item.get("finlab_provider_fields")
        datasets.append({
            "key": row_id.removeprefix("finlab:"),
            "category": item.get("category"),
            "state": source_state if isinstance(source_state, str) and source_state in public_states else "pending",
            "deferred_reason": (
                deferred_reason if isinstance(deferred_reason, str)
                and deferred_reason in public_deferred_reasons else None
            ),
            "attempt_status": (
                attempt_status if isinstance(attempt_status, str)
                and attempt_status in public_attempts else None
            ),
            "provider_rows": provider_rows if type(provider_rows) is int and 0 <= provider_rows <= 10**12 else None,
            "provider_fields": provider_fields if type(provider_fields) is int and 0 <= provider_fields <= 10**12 else None,
            "partition_receipts": (item.get("finlab_intraday_partitions") or {}).get("receipted_partitions"),
            "partition_total": (item.get("finlab_intraday_partitions") or {}).get("requested_weekday_partitions"),
            "partition_bytes": (item.get("finlab_intraday_partitions") or {}).get("parquet_bytes"),
            "partition_not_ready": (item.get("finlab_intraday_partitions") or {}).get("provider_not_ready_partitions"),
            "partition_other_failed": (item.get("finlab_intraday_partitions") or {}).get("other_failed_partitions"),
            "last_attempt_at_utc": attempted.isoformat() if attempted else None,
            "next_retry_at_utc": retry.isoformat() if retry else None,
            "rows": stats.get("count"),
            "first": stats.get("first"),
            "last": stats.get("last"),
            "fetched_at_utc": item.get("latest_at_utc"),
        })
    _per_key_estimates(root, datasets, observed)
    workload = _public_workload(root, datasets, observed)
    by_key = {row["key"]: row for row in datasets}
    for detail in workload.pop("datasets", []):
        target = by_key.get(detail["key"])
        if target is not None:
            target["workload"] = detail
    order = {
        "resource_timeout": 1, "provider_error": 1, "provider_empty": 1,
        "authentication_failed": 1,
        "vip_only": 1, "quota_wait": 1, "deferred_windowed": 2,
        "partial_windowed": 2,
        "deferred_resource": 2, "pending": 2, "downloaded": 4,
    }
    datasets.sort(key=lambda row: (
        0 if row["active"] else 3 if row["state"] == "downloaded" and not row["latest_check_within_24h"]
        else order.get(row["state"], 5), str(row.get("category") or ""), row["key"],
    ))
    readiness = catalog_readiness(root / "data_finlab", now=observed)
    raw_bytes = sum(row["local_bytes"] or 0 for row in datasets)
    raw_files = sum(row["local_bytes"] is not None for row in datasets)
    volume_estimate = _volume_estimate(datasets, acquisition.get("catalog_total"))
    overlay_path = root / "artifacts/research_features/tw_public_research_finlab_2014_v4.parquet"
    try:
        overlay_bytes = overlay_path.stat().st_size
    except OSError:
        overlay_bytes = None
    try:
        disk_free = shutil.disk_usage(root / "data_finlab").free
    except OSError:
        disk_free = None

    quota_root = root / "artifacts/live/finlab"
    quota = _read_json(quota_root / "quota_latest.json", {})
    if not isinstance(quota, Mapping) or quota.get("schema_version") != 1:
        quota = {}
    quota_age = _age_seconds(quota.get("observed_at_utc"), observed)
    # Raw minute observations remain local. The public 30-day chart keeps
    # every recent minute and one last observation per older 20-minute bucket.
    try:
        quota_history_raw = load_quota_history(quota_root, now=observed)
        series = _public_quota_series(quota_history_raw, observed)
        history_state = "available"
    except (OSError, sqlite3.DatabaseError):
        series = []
        quota_history_raw = []
        history_state = "unavailable"

    last_success_age = _age_seconds(acquisition.get("last_receipt_at_utc"), observed)
    if monitor_age is None or monitor_age > 180:
        health = "stale"
    elif quota_age is None or quota_age > 180 or history_state == "unavailable":
        health = "degraded"
    elif acquisition.get("service_active") and last_success_age is not None and last_success_age > 900:
        health = "waiting"
    elif acquisition.get("state") in {"service_failed", "catalog_unknown"}:
        health = "degraded"
    else:
        health = "active"
    safe_quota = {key: quota[key] for key in (
        "observed_at_utc", "used_mb", "limit_mb", "remaining_mb", "used_ratio", "reset_at_utc",
    ) if key in quota}
    safe_quota["plan_kind"] = account_plan_kind(quota, observed)
    safe_acquisition = {key: acquisition[key] for key in (
        "state", "catalog_total", "downloaded", "not_downloaded", "deferred_resource",
        "not_downloaded_by_reason", "failed_or_entitlement", "recent_downloaded_15m", "last_receipt_at_utc",
        "next_run_at_utc", "ratio", "service_active", "timer_active", "quota_reserve_mb",
    ) if key in acquisition}
    running_receipt = _read_json(root / "data_finlab/runs/latest.json", {})
    market_raw = _read_json(root / "data_finlab/intraday/market_status.json", {})
    core = _read_json(root / "data_finlab/core_acquisition_status.json", {})
    core_at = _utc(core.get("checked_at_utc")) if isinstance(core, Mapping) else None
    market_status = {}
    if isinstance(market_raw, Mapping) and market_raw.get("schema_version") in (1, 2, 3, 4):
        market_status = {key: market_raw.get(key) for key in (
            "observed_at_utc", "target_start_date", "target_end_date",
            "session_basis", "universe_basis", "universe_symbols",
            "ordinary_stock_symbols", "tdr_symbols",
            "current_symbols", "former_symbols", "missing_daily_bounds",
            "pre_horizon_former_symbols",
            "attempted_this_run", "successes_this_run", "state",
            "completion_eta", "completion_eta_reason", "acquisition_mode",
            "legacy_direct_minute_partitions",
            "acquisition_policy_version", "active_kind",
        )}
        priority = market_raw.get("minute_priority", {})
        market_status["minute_priority"] = {key: priority.get(key) for key in (
            "pending_known_window_partitions", "due_publication_rechecks", "tick_residual_allowed",
            "actionable_known_window_partitions", "blocked_known_window_partitions", "publication_recheck_seconds",
            "older_discovery_is_bounded", "next_source_check_at_utc", "basis")} if isinstance(priority, Mapping) else {}
        admission = market_raw.get("general_acquisition_admission", {})
        market_clock = _utc(market_raw.get("observed_at_utc"))
        if (core_at is not None and timedelta(0) <= observed - core_at <= timedelta(minutes=3)
                and core.get("priority_queue_contract") == "finlab_general_priority_counts_v1"
                and (market_clock is None or core_at > market_clock)):
            admission = core
        market_status["general_acquisition_admission"] = {key: admission.get(key) for key in (
            "supplemental_allowed", "minute_residual_allowed", "actionable_pending",
            "required_pending", "required_blocked", "scheduled_reserve_mb")} if isinstance(admission, Mapping) else {}
        market_status["by_kind"] = market_raw.get("by_kind", {})
        market_status["daily_price_coverage"] = market_raw.get("daily_price_coverage", {})
        market_status["progress_contract_version"] = market_raw.get("progress_contract_version")
        for phase_key in ("coverage_phases", "minute_coverage_phases"):
            market_status[phase_key] = [
                {key: row.get(key) for key in (
                    "id", "label", "start_date", "end_date", "candidate_partitions",
                    "receipted_partitions", "provider_not_ready_partitions", "other_failed_partitions",
                    "untested_candidate_partitions", "rows", "local_parquet_bytes",
                    "candidate_coverage_ratio", "candidate_check_ratio", "state",
                    "remaining_transfer_bytes_estimate", "finish_at_utc", "reason",
                )}
                for row in market_raw.get(phase_key, [])
                if isinstance(row, Mapping) and row.get("id") in {
                    "latest_session", "observed_history", "older_discovery"}
            ]
        market_status["symbols"] = [
            {key: row.get(key) for key in (
                "key", "market", "security_type", "current", "delisting_date",
                "first_local_daily_date", "last_local_daily_date",
                "target_partitions", "receipted_partitions",
                "provider_not_ready_partitions", "other_failed_partitions",
                "rows", "parquet_bytes", "first_data_date", "last_data_date",
                "finlab_daily_close_rows", "source_kind",
            )}
            for row in market_raw.get("symbols", [])
            if isinstance(row, Mapping) and isinstance(row.get("key"), str)
            and row["key"].startswith(("tw_minute:", "tw_tick:"))
        ]
    market_at = _utc(market_status.get("observed_at_utc"))
    market_current = bool(market_at and -5 <= (observed-market_at).total_seconds() <= 180)
    market_status["fresh"] = market_current
    # Catalogue exemplars must refer to the same all-market receipts as their
    # detailed rows, not an obsolete two-day sample in the generic monitor.
    # An old snapshot is still historical evidence, not fresh liveness. Retain
    # it with its clock instead of jumping back to the obsolete exemplar's two
    # dates whenever quota waiting makes the all-market snapshot older than 3m.
    if market_at and (observed-market_at).total_seconds() >= -5:
        market_by_key = {row["key"]: row for row in market_status.get("symbols", [])}
        for row in datasets:
            item = market_by_key.get(row["key"])
            if item is None:
                continue
            row.update(first=item.get("first_data_date"), last=item.get("last_data_date"),
                       rows=item.get("rows"), local_bytes=item.get("parquet_bytes"),
                       partition_receipts=item.get("receipted_partitions"),
                       partition_total=item.get("target_partitions"),
                       partition_not_ready=item.get("provider_not_ready_partitions"),
                       partition_other_failed=item.get("other_failed_partitions"),
                       source_kind=item.get("source_kind"),
                       partition_snapshot_fresh=market_current,
                       partition_observed_at_utc=market_at.isoformat(),
                       partition_basis="canonical_market_candidate_not_published_scope")
    history_inventory = annotate_inventory(datasets, workload_current=workload.get("state") == "available")
    current_fetch = {}
    general_owner = running_receipt.get("owner") if isinstance(running_receipt, Mapping) else None
    general_live = (isinstance(running_receipt, Mapping) and process_owner_alive(
        general_owner, started_at_utc=running_receipt.get("started_at_utc"), now=observed))
    if isinstance(running_receipt, Mapping) and running_receipt.get("state") == "running" and general_live:
        active_key = running_receipt.get("active_key")
        if isinstance(active_key, str) and any(row["key"] == active_key for row in datasets):
            current_fetch = {
                "key": active_key,
                "started_at_utc": running_receipt.get("active_started_at_utc"),
            }
    tick_worker = intraday_progress(root / "data_finlab", now=observed)
    public_worker = {k: (None if isinstance(tick_worker.get(k), float)
                        and not math.isfinite(tick_worker[k]) else tick_worker.get(k)) for k in (
        "run_started_at_utc", "observed_at_utc", "last_success_at_utc", "state", "owner_alive", "age_seconds",
        "active_key", "active_trade_date", "attempt_limit", "attempted", "successful",
        "scanned_candidates", "cached_skips", "quota_checks", "quota_cache_hits", "elapsed_seconds", "sample_count",
        "processing_engine", "pipeline_workers", "range_calendar_days", "http_keepalive", "sdk_calls", "window_requests",
        "data_processing_engine", "processing_threads",
        "fallback_calls", "inflight_partitions", "download_threads", "http_gets", "http_posts", "http_errors",
        "http_429s", "http_503s", "http_download_bytes", "http_peak_inflight_per_worker", "source_backoff_until_utc",
        "queue_depth", "queued_windows", "inflight_windows", "peak_inflight_windows",
        "http_get_seconds", "http_post_seconds",
        "authorization_slots", "http_conflicts", "http_conflict_retries", "http_post_queue_seconds",
        "http_manifests", "http_manifest_seconds", "http_signs", "http_sign_seconds",
        "sample_window_count", "completed_attempts", "eta_measurement_contract_version", "eta_measurement_basis",
        "seconds_per_attempt_estimate", "remaining_batch_seconds_estimate",
        "estimated_batch_finish_at_utc", "stop_by_at_utc", "estimate_scope", "batch_eta_state", "kind",
    ) if k in tick_worker and (tick_worker[k] is None or isinstance(tick_worker[k], (str, int, float, bool)))}
    try:
        quota_settings = load_policy(root / "configs/finlab_quota_policy.json")
        admission = market_status.get("general_acquisition_admission", {})
        admission = admission if isinstance(admission, Mapping) else {}
        intraday_quota_policy = {
            "state": "available", "contract_version": 1,
            "minute": quota_admission(kind="tw_minute", now=observed, policy=quota_settings),
            "tick": quota_admission(kind="tw_tick", now=observed, policy=quota_settings,
                scheduled_reserve_mb=admission.get("scheduled_reserve_mb", 0)),
            "quota_sample_interval_seconds": quota_settings.quota_sample_interval_seconds,
            "quota_sample_max_requests": quota_settings.quota_sample_max_requests,
            "minute_workers": quota_settings.minute_workers,
            "minute_range_calendar_days": quota_settings.minute_range_calendar_days,
            "minute_http_keepalive": quota_settings.minute_http_keepalive,
            "minute_download_threads": quota_settings.minute_download_threads,
            "minute_queue_depth": quota_settings.minute_queue_depth,
            "minute_authorization_slots": quota_settings.minute_authorization_slots,
            "worker_policy_current": isinstance(tick_worker.get("quota_policy"), Mapping)
                and tick_worker["quota_policy"].get("configuration_fingerprint") == quota_settings.fingerprint
                and tick_worker.get("kind") in {"tw_minute", "tw_tick"}
                and all(tick_worker.get(field, tick_worker.get("pipeline_workers") if field == "authorization_slots"
                                        else 1 if field in {"download_threads", "queue_depth"} else None) == expected
                        for field, expected in _intraday_configuration(quota_settings, tick_worker["kind"]).items()
                        if field not in {"acquisition_policy_version", "configuration_fingerprint", "processing_engine"})
                and tick_worker["quota_policy"].get("normal_reserve_mb") == quota_admission(
                    kind=tick_worker["kind"], now=observed, policy=quota_settings,
                    scheduled_reserve_mb=admission.get("scheduled_reserve_mb", 0))["normal_reserve_mb"],
        }
    except (OSError, ValueError):
        intraday_quota_policy = {"state": "unavailable", "contract_version": 1}
    tick_active = public_worker.get("owner_alive") is True and public_worker.get("state") == "running"
    if health == "waiting" and tick_active:
        tick_receipt_age = _age_seconds(public_worker.get("last_success_at_utc"), observed)
        # Upgrade during a rolling deployment only when this same short-lived
        # owner has successful receipt evidence; never use systemd liveness.
        if tick_receipt_age is None and public_worker.get("successful", 0) > 0:
            tick_receipt_age = _age_seconds(public_worker.get("run_started_at_utc"), observed)
        if tick_receipt_age is not None and tick_receipt_age <= 900:
            health = "active"
    if current_fetch:
        phase = "general"
    elif tick_active:
        phase = "minute" if public_worker.get("kind") == "tw_minute" or str(public_worker.get("active_key") or "").startswith("tw_minute:") else "tick"
        current_fetch = {"key": public_worker.get("active_key"),
                         "trade_date": public_worker.get("active_trade_date"),
                         "started_at_utc": public_worker.get("run_started_at_utc")}
    else:
        phase = "transition" if acquisition.get("service_active") else "idle"
    # Only bounded local batch/quantity receipts. The browser never causes an
    # SDK request or reads Tick rows/the acquisition writer's partition index.
    from stockagent.data.finlab_quota_policy import opening_workload_policy as _opening_policy
    batches = load_batches(root / "data_finlab")
    estimate_args = dict(batches=batches, quota=safe_quota,
        workload=workload, quota_history=quota_history_raw, now=observed,
        timer_active=acquisition.get("timer_active") is True,
        opening_policy=_opening_policy(root),
    )
    tick_configuration = (_intraday_configuration(quota_settings, "tw_tick")
                          if intraday_quota_policy.get("state") == "available" else {})
    tick_progress = estimate_tick_progress(market_status, measurement_configuration=tick_configuration,
        reserve_mb=intraday_quota_policy.get(
        "tick", {}).get("effective_reserve_mb", 500), **estimate_args)
    minute_configuration = (_intraday_configuration(quota_settings, "tw_minute")
        if intraday_quota_policy.get("state") == "available" else {})
    minute_progress = estimate_tick_progress(market_status, kind="tw_minute", measurement_configuration=minute_configuration,
        reserve_mb=intraday_quota_policy.get(
        "minute", {}).get("effective_reserve_mb", 50), **estimate_args)
    return {
        "schema_version": 1,
        "generated_at_utc": observed.isoformat(),
        "read_only": True,
        "production_control_possible": False,
        "intraday_quota_policy": intraday_quota_policy,
        "health": health,
        "monitor_age_seconds": monitor_age,
        "quota_age_seconds": quota_age,
        "quota": safe_quota,
        "quota_history": series,
        "quota_history_state": history_state,
        "quota_definition": {
            "unit": "MB as reported by FinLab SDK",
            "daily_limit_source": "account_get_data_status",
            "request_per_second_limit": None,
            "request_limit_basis": "FinLab public docs do not establish an account requests-per-second ceiling; do not infer 10 req/s.",
            "reset_basis": "Official CLI docs state 08:00 Asia/Taipei; reset timestamp is a schedule inference, not a provider response.",
        },
        "acquisition": safe_acquisition,
        "history_inventory": history_inventory,
        "tick_progress": tick_progress,
        "minute_progress": minute_progress,
        "volume_estimate": volume_estimate,
        "workload": workload,
        "current_fetch": current_fetch,
        "execution": {"phase": phase, "intraday": public_worker, "tick": public_worker,
                      "basis": "canonical_general_run_and_live_intraday_owner_not_systemd_active_alone"},
        "release_gate": readiness,
        "storage": {
            "raw_current_bytes": raw_bytes,
            "raw_current_files": raw_files,
            "research_table_bytes": overlay_bytes,
            "raw_filesystem_free_bytes": disk_free,
            "growth_bytes_per_day": None,
            "basis": "僅目前下載收據指向的本機 Parquet；不含舊版、SDK 快取或冷庫物件。日成長尚無容量快照樣本。",
        },
        "datasets": datasets,
        "intraday_market": market_status,
        "training": _training_status(
            root,
            staged_root or Path("/srv/stockagent-live/data_tw_public_research_finlab_2014_v4"),
        ),
    }
