#!/usr/bin/env python3
"""Retain real opening attempts and benchmark current models without publishing.

The optional inference probe is receipt-only and never writes a signal pointer,
ledger, or broker order. Its midday/hot-cache timing is NOT a 09:00 latency.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
import fcntl
import hashlib
import heapq
import json
import math
import os
from pathlib import Path
import stat
import sys
import time
import subprocess
from unittest.mock import patch
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from stockagent.live.opening_price_journal import (
    NO_FIRST_PRINT_PROOF_TTL_SECONDS, journal_absence_proof_ms, observation_values,
)

try:
    import msgspec
except ImportError:  # The canonical stdlib reader remains usable without it.
    _ATTEMPT_SESSION_DECODER = None
else:
    class _AttemptSessionProjection(msgspec.Struct):
        session_date: object = msgspec.UNSET

    _ATTEMPT_SESSION_DECODER = msgspec.json.Decoder(_AttemptSessionProjection)


def _atomic_json(path, payload):
    # The daily provider audit may contain thousands of retained job receipts.
    # Preserve every field and the atomic/fsync boundary without repeatedly
    # writing tens of megabytes of indentation to the shared storage path.
    atomic_write_json(path, payload, durable=True, compact=True)


def quote_session_phase(observed_at: datetime) -> str:
    """Taipei regular session; this is a clock label, not a trading-day proof."""
    if observed_at.tzinfo is None:
        raise ValueError("quote phase requires an aware clock")
    local = observed_at.astimezone(ZoneInfo("Asia/Taipei"))
    seconds = local.hour * 3600 + local.minute * 60 + local.second
    return ("preopen" if seconds < 9 * 3600 else "opening" if seconds < 9 * 3600 + 60
            else "intraday" if seconds < 13 * 3600 + 30 * 60 else "postclose")


def opening_session_context(configs, session_date: str, *, observed_at: datetime | None = None) -> dict:
    """Calendar applicability, separate from untouched source/fill diagnostics.

    A registry's membership is not proof that its market opened. In particular,
    annual schedules may miss an emergency closure already recorded in the
    canonical market configuration. Current configuration is NOT a historical
    owner attestation, nor does scheduled-open prove actual trading occurred.
    """
    from stockagent.live.market_status import tw_stock_day_decision

    day = date.fromisoformat(session_date)
    now = observed_at or datetime.now(ZoneInfo("Asia/Taipei"))
    if now.tzinfo is None:
        raise ValueError("opening session applicability requires an aware clock")
    configs = list(configs)
    if not configs or len({cfg.market for cfg in configs}) != len(configs):
        raise ValueError("opening session applicability requires a nonempty unique mode scope")
    decisions = {}
    for cfg in sorted(configs, key=lambda cfg: cfg.market):
        rule_root = Path(cfg.day_trade_rule_data_dir or "data_tw_public")
        holidays = tuple(cfg.holidays)
        decision = tw_stock_day_decision(day, holidays, parquet_root=rule_root, observed=now)
        projection = {"market": cfg.market, "rule_data_dir": str(rule_root), "holidays": list(holidays)}
        decisions[cfg.market] = {"status": decision.status, "reason": decision.reason,
            "configured_holiday": session_date in holidays,
            "configuration_projection": projection,
            "configuration_projection_sha256": hashlib.sha256(
                json.dumps(projection, sort_keys=True, separators=(",", ":")).encode()).hexdigest()}
    statuses = {row["status"] for row in decisions.values()}
    eligible = False if statuses == {"closed"} else True if statuses <= {"actual_open", "scheduled_open"} else None
    return {"contract": "opening_session_applicability_v1", "session_date": session_date,
        "evaluated_at_taipei": now.astimezone(ZoneInfo("Asia/Taipei")).isoformat(),
        "configuration_basis": "provided_current_configs_not_historical_loaded_owner_attestation",
        "state": "not_applicable_closed" if eligible is False else
            "scheduled_session" if eligible is True else "calendar_unverified_or_mixed",
        "native_opening_latency_sample_eligible": eligible, "market_decisions": decisions,
        "scheduled_session_is_actual_trading_proof": False,
        "source_counts_and_original_failures_retained": True,
        "broker_fill_claim": False}


def _source_failure_reasons(job):
    """Closed diagnostic labels, not a guess about a WAF/ISP/exchange outage."""
    transport = job.get("stage_timing", {}).get("transport_timing", {})
    failed_requests = transport.get("mis_failed_request_count")
    if (job["state"] not in {"failed", "degraded"}
            and not (type(failed_requests) is int and failed_requests > 0)):
        return []
    raw_statuses = transport.get("mis_http_error_statuses")
    statuses = {value for value in raw_statuses if type(value) is int} if isinstance(raw_statuses, list) else set()
    if type(job.get("http_status")) is int:
        statuses.add(job["http_status"])
    reasons = set()
    if statuses & {401, 402, 403} or job.get("error_type") == "PermissionError":
        reasons.add("permission_or_subscription")
    if 429 in statuses:
        reasons.add("provider_rate_limit")
    if any(500 <= value <= 599 for value in statuses):
        reasons.add("provider_http_5xx")
    phases = transport.get("mis_failure_phase_counts")
    phases = phases if isinstance(phases, dict) else {}
    phase = transport.get("http_failure_phase")
    prewarm = transport.get("mis_connection_prewarm")
    prewarm = prewarm if isinstance(prewarm, dict) else {}
    if (phase in {"connection_or_headers", "connect_tls_or_response_headers"}
            or any(phases.get(label, 0) for label in {"connection_or_headers", "connect_tls_or_response_headers"})
            or prewarm.get("ready") is False and prewarm.get("error_type") in {
                "ConnectionError", "ReadTimeout", "ConnectTimeout", "Timeout"}):
        reasons.add("connection_or_headers_no_http_response")
    response_phases = {"body", "body_read", "json_decode", "row_decode", "validation",
                       "schema_validation", "status_body_or_validation"}
    if phase in response_phases or any(phases.get(label, 0) for label in response_phases):
        reasons.add("response_body_or_validation")
    if not reasons:
        reasons.add("unclassified_failure_not_zero_latency")
    return sorted(reasons)


def _hex_identity(value, length):
    return (isinstance(value, str) and len(value) == length
            and all(char in "0123456789abcdef" for char in value))


def _cuda_allocator_observation(value):
    """Project existing native counters without importing Torch or probing GPU."""
    result = {"state": "unverified", "contract": "native_owner_cuda_allocator_observation_v1",
        "boundary": "owner_reported_allocator_not_physical_vram_peak_or_gpu_utilization"}
    if not isinstance(value, dict):
        return result
    if value.get("status") in ("available", "uninitialized", "unavailable"):
        result["status"] = value["status"]
    for key in ("allocated_bytes", "reserved_bytes", "device", "model_cache_entries"):
        if type(value.get(key)) is int and value[key] >= 0:
            result[key] = value[key]
    if result.get("status") == "available" and all(key in result for key in (
            "allocated_bytes", "reserved_bytes", "device", "model_cache_entries")):
        result["state"] = "observed"
    return result


_MIS_REQUEST_FACT_ENUMS = {
    "request_role": {"original", "soft_retry", "prewarm_probe", "connection_retry"},
    "http_session_origin": {"validated_prewarm_exclusive_handoff", "new_worker_connection", "thread_local_keepalive", "fresh_connection_rescue"},
    "fast_retry_reason": {"pre_response_peer_close", "transient_gateway_502"},
    "failure_phase": {"session_prepare", "connect_tls_or_response_headers", "http_status",
        "body_read", "json_decode", "schema_validation", "transport_prewarm"},
    "http_server_family": {"nginx", "cloudflare", "envoy", "apache", "microsoft-iis", "akamaighost", "awselb", "other"},
    "http_content_type": {"application/json", "text/html", "text/plain", "application/problem+json", "other"},
}


def _safe_mis_request_fact(key, value):
    """Closed, source-defined facts only; no exception text, URLs or headers."""
    if key in {"source_call_id", "original_source_call_id"}:
        return _hex_identity(value, 32)
    if key == "request_channel_sha256":
        return _hex_identity(value, 64)
    if key in _MIS_REQUEST_FACT_ENUMS:
        return isinstance(value, str) and value in _MIS_REQUEST_FACT_ENUMS[key]
    if key in {"failure_reused", "http_via_present", "http_expected_origin"}:
        return type(value) is bool
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def mis_http_request_summary(jobs):
    """Deduplicate retained client invocations, not jobs or packets on the wire.

    Shared-source followers can record the same request repeatedly. Old owners
    without identity/start evidence stay unverified; a cached refusal is not a
    new HTTP call. Conflicting identities never become successful requests.
    """
    unique, conflicts = {}, set()
    observed = reused = unidentified = 0
    for job in jobs:
        timing = job.get("stage_timing", {}).get("transport_timing", {})
        for row in timing.get("mis_requests", []):
            observed += 1
            if row.get("failure_reused") is True:
                reused += 1
                continue
            source_id = row.get("source_call_id", timing.get("mis_source_call_id"))
            index, role, started = (row.get(key) for key in (
                "request_index", "request_role", "http_started_offset_ms"))
            if (not _hex_identity(source_id, 32) or type(index) is not int or index < 0
                    or role not in ("original", "soft_retry", "connection_retry")
                    or type(started) not in (int, float) or not math.isfinite(started) or started < 0):
                unidentified += 1
                continue
            identity = (source_id, index, role)
            prior = unique.setdefault(identity, {})
            if any(key in prior and prior[key] != value for key, value in row.items()):
                conflicts.add(identity)
            prior.update(row)
    retained = [row for identity, row in unique.items() if identity not in conflicts]
    statuses, phases, origins = {}, {}, {}
    failed = complete = unresolved = 0
    for row in retained:
        status = row.get("http_status")
        if type(status) is int and 100 <= status <= 599:
            statuses[str(status)] = statuses.get(str(status), 0) + 1
        failure = row.get("failure_phase")
        if failure:
            phases[failure] = phases.get(failure, 0) + 1
        origin = row.get("http_session_origin")
        if origin:
            origins[origin] = origins.get(origin, 0) + 1
        if failure or (type(status) is int and status >= 400):
            failed += 1
        elif type(status) is int and 200 <= status < 300 and "decoded_rows_ready_offset_ms" in row:
            complete += 1
        else:
            unresolved += 1
    spans = {}
    for field in ("elapsed_ms", "worker_queue_ms", "session_prepare_ms", "http_headers_ms", "body_read_ms",
                  "json_decode_ms", "row_decode_ms", "request_to_decoded_rows_ms"):
        values = sorted(row[field] for row in retained if type(row.get(field)) in (int, float)
                        and math.isfinite(row[field]) and row[field] >= 0)
        spans[field] = {"samples": len(values), **{
            label: values[max(0, math.ceil(len(values) * fraction) - 1)] if values else None
            for label, fraction in (("p50", .5), ("p95", .95), ("max", 1.))}}
    return {"contract": "mis_unique_client_http_observations_v1",
        "state": "unverified" if not unique else "partial" if unidentified or conflicts or unresolved else "observed",
        "request_observations": observed, "unique_client_http_calls": len(unique),
        "conflicting_client_identities": len(conflicts), "cached_refusal_observations": reused,
        "unidentified_or_unstarted_observations": unidentified,
        "deduplicated_repeat_observations": observed - reused - unidentified - len(unique),
        "completed_calls": complete, "failed_calls": failed, "unresolved_calls": unresolved,
        "http_status_counts": statuses, "failure_phase_counts": phases,
        "connection_origin_counts": origins, "stage_percentiles_ms": spans,
        "boundary": "client_get_entry_not_packet_capture_or_exchange_publish_nested_spans_not_additive"}


def provider_phase_latency(events, symbols, session_start):
    """Per-request full-axis proof; never time a shrinking delta as a full sweep.

    Source monotonic spans and journal wall clocks are kept separate. Repeated
    prices need per-job coverage events, not deduplicated session observations.
    Old owners are explicitly unmeasured, not zero-latency successes.
    """
    requested_count = len(symbols)
    requested = set(symbols)
    scope_hash = hashlib.sha256("\n".join(sorted(symbols)).encode()).hexdigest()
    ordered_hash = hashlib.sha256("\n".join(symbols).encode()).hexdigest()
    jobs = {}
    for elapsed, row in sorted(events, key=lambda item: item[0]):
        if not row.get("job_id"):
            continue
        key = (row["provider"], row.get("owner_pid"), row["job_id"])
        job = jobs.setdefault(key, {"provider": key[0], "owner_pid": key[1], "job_id": key[2],
            "started_after_open_ms": None, "phase": "unverified", "state": "running",
            "full_scope_verified": False, "requested_count": None,
            "first_valid_open_ms": None, "first_observation_response_ms": None,
            "observation_response_coverage_ms": {}, "positive_coverage_ms": {}, "resolved_coverage_ms": {},
            "all_percent_completion_ms": None,
            "raw_payload_coverage": None,
            "source_total_ms": None, "source_and_persistence_ms": None,
            "coverage_evidence": "missing_per_job_coverage_not_zero"})
        if row["event"] == "started":
            job.update(started_after_open_ms=round(elapsed, 3),
                phase=quote_session_phase(session_start + timedelta(milliseconds=elapsed)),
                requested_count=row.get("requested_count"),
                worker_queue_ms=row.get("worker_queue_ms"),
                full_scope_verified=(row.get("requested_count") == requested_count and (
                    row.get("requested_scope_sha256") == scope_hash or
                    row.get("requested_symbols_sha256") == ordered_hash)))
            if job["full_scope_verified"]:
                job["all_percent_completion_ms"] = {field: {str(p): None for p in range(1, 101)}
                    for field in ("response", "positive_open", "resolved")}
        elif row["event"] == "coverage_progress":
            count = row.get("requested_count")
            positive, no_print, responses = (row.get(field) for field in (
                "valid_open_count", "observed_no_print_count", "response_count"))
            duration = row.get("elapsed_ms")
            if (not isinstance(count, int) or count != job["requested_count"]
                    or any(not isinstance(value, int) or not 0 <= value <= count
                           for value in (positive, no_print, responses))
                    or positive + no_print > responses
                    or not isinstance(duration, (int, float)) or not math.isfinite(duration) or duration < 0
                    or row.get("measurement_clock") != "provider_job_perf_counter_v1"):
                job["coverage_evidence"] = "invalid_per_job_coverage"
                continue
            job.update(coverage_evidence="per_job_validated_counts_monotonic_v1",
                valid_open_count=positive, observed_no_print_count=no_print,
                response_count=responses, unknown_count=count - positive - no_print)
            if positive and job["first_valid_open_ms"] is None:
                job["first_valid_open_ms"] = duration
            if responses and job["first_observation_response_ms"] is None:
                job["first_observation_response_ms"] = duration
            for fraction in (.5, .9, .95, .99, 1.):
                if responses >= math.ceil(count * fraction):
                    job["observation_response_coverage_ms"].setdefault(str(fraction), duration)
                if positive >= math.ceil(count * fraction):
                    job["positive_coverage_ms"].setdefault(str(fraction), duration)
                if positive + no_print >= math.ceil(count * fraction):
                    job["resolved_coverage_ms"].setdefault(str(fraction), duration)
            # Keep all-percent detail only for a proven complete official axis.
            # Thousands of shrinking model deltas must not balloon this audit
            # or be mistaken for full-market latency; their legacy spans stay.
            if job["all_percent_completion_ms"] is not None:
                for percent in range(1, 101):
                    threshold = math.ceil(count * percent / 100)
                    for field, covered in (("response", responses), ("positive_open", positive), ("resolved", positive + no_print)):
                        if covered >= threshold and job["all_percent_completion_ms"][field][str(percent)] is None:
                            job["all_percent_completion_ms"][field][str(percent)] = duration
        elif row["event"] == "provider_snapshot":
            coverage = row["coverage"]
            # The full raw response can contain every requested row while
            # most prices are still yesterday's. Keep original source receipt
            # clocks separate from per-job monotonic admission clocks.
            valid = requested.intersection(coverage["valid_open_symbols"])
            rejected = {reason: requested.intersection(values) - valid
                        for reason, values in coverage["rejected_symbols"].items()}
            returned = valid.union(*(values for values in rejected.values()))
            received = datetime.fromisoformat(coverage["received_at_taipei"])
            validated = datetime.fromisoformat(coverage["validated_at_taipei"])
            job["raw_payload_coverage"] = {
                "contract": "full_market_payload_requested_axis_not_admitted_prices_v1",
                "snapshot_id": coverage["snapshot_id"], "response_count": len(returned),
                "valid_open_count": len(valid), "absent_count": len(requested - returned),
                "rejected_counts": {reason: len(values) for reason, values in rejected.items()},
                "full_response_observed": len(returned) == requested_count,
                "received_after_open_ms": round((received - session_start).total_seconds() * 1000, 3),
                "validated_after_open_ms": round((validated - session_start).total_seconds() * 1000, 3),
                "clock": "original_provider_wall_clock_not_job_monotonic_or_fill"}
        elif row["event"] == "finished":
            job.update(state=row.get("state", "unverified"), source_total_ms=row.get("last_total_ms"),
                       source_and_persistence_ms=row.get("source_and_persistence_ms"),
                       error_type=row.get("error_type"), http_status=row.get("http_status"))
            for field in ("transport_recovery_probe", "transport_health_recovered"):
                if field in row:
                    job[field] = row[field]
            # A dispatch observation is not proof of a request already on the
            # wire. Keep the real provider invocation separately; older owners
            # without this clock remain unmeasured, not a fabricated 0 ms.
            if row.get("provider_invocation_at_taipei"):
                try:
                    invoked = datetime.fromisoformat(row["provider_invocation_at_taipei"])
                    if invoked.tzinfo is None:
                        raise ValueError("naive provider invocation")
                    job["provider_invocation_after_open_ms"] = round((invoked - session_start).total_seconds() * 1000, 3)
                    job["provider_invocation_boundary"] = "provider_function_entry_not_http_wire_or_exchange_publish"
                except (TypeError, ValueError):
                    job["provider_invocation_clock_state"] = "invalid"
            # Retain the canonical owner's safe stage facts alongside first /
            # full coverage. Parallel request spans are NOT additive to total
            # latency; absent legacy spans remain absent rather than 0 ms.
            job["stage_timing"] = {key: row[key] for key in (
                "provider_call_offset_ms", "dispatch_telemetry_wait_ms", "dispatch_telemetry_recorded",
                "last_diagnostics_ms", "last_cache_merge_ms", "last_validation_ms",
                "input_flush", "input_flush_policy", "transport_timing") if key in row and row[key] is not None
                and (key != "transport_timing" or row[key])}
            job["stage_timing_boundary"] = "nested_wall_spans_overlap_not_additive_v1"
            # Legacy counts are useful final observations, not first/full clocks.
            job.setdefault("valid_open_count", row.get("valid_open_count"))
    groups = {}
    for job in jobs.values():
        group = groups.setdefault(job["phase"], {}).setdefault(job["provider"], {
            "job_count": 0, "failed_or_degraded_jobs": 0, "full_scope_jobs": 0,
            "full_positive_observed_jobs": 0, "full_resolved_observed_jobs": 0,
            "full_raw_response_observed_jobs": 0, "failure_reason_counts": {},
            "source_duration_samples_ms": [], "jobs": []})
        group["job_count"] += 1
        group["failed_or_degraded_jobs"] += job["state"] in {"failed", "degraded"}
        group["full_scope_jobs"] += job["full_scope_verified"]
        group["full_positive_observed_jobs"] += job["full_scope_verified"] and "1.0" in job["positive_coverage_ms"]
        group["full_resolved_observed_jobs"] += job["full_scope_verified"] and "1.0" in job["resolved_coverage_ms"]
        group["full_raw_response_observed_jobs"] += (job["full_scope_verified"]
            and bool((job["raw_payload_coverage"] or {}).get("full_response_observed")))
        job["failure_reasons"] = _source_failure_reasons(job)
        for reason in job["failure_reasons"]:
            group["failure_reason_counts"][reason] = group["failure_reason_counts"].get(reason, 0) + 1
        duration = job["source_total_ms"]
        if isinstance(duration, (int, float)) and math.isfinite(duration) and duration >= 0:
            group["source_duration_samples_ms"].append(duration)  # include failures/timeouts
        group["jobs"].append(job)
    for providers in groups.values():
        for group in providers.values():
            durations = sorted(group.pop("source_duration_samples_ms"))
            group["source_duration_percentiles_ms"] = {str(p): durations[max(0, math.ceil(len(durations) * p) - 1)]
                if durations else None for p in (.5, .95, .99)}
            group["duration_sample_count_including_failures"] = len(durations)
            if any("mis_requests" in job.get("stage_timing", {}).get("transport_timing", {})
                   for job in group["jobs"]):
                group["physical_http_summary"] = mis_http_request_summary(group["jobs"])
    return {"contract": "quote_phase_full_scope_per_job_latency_v3", "requested_count": requested_count,
        "requested_scope_sha256": scope_hash, "phases": groups,
        "boundary": "validated_opening_fields_not_fresh_executable_book_or_broker_fill",
        "response_boundary": "raw_payload_response_and_validated_observation_coverage_are_not_positive_price_coverage",
        "full_positive_requires_every_symbol_to_have_a_genuine_open": True}


def _provider_latency_summary(events, requested, start):
    """First valid and full requested scope are different, source-local clocks.

    Old model-gap events are only lower bounds on a vendor's full response.
    Never credit another vendor's prices to FinMind or label missing rows as
    untraded. Retain failures and absent/old/trial/invalid-price reasons.
    """
    providers = {}
    for elapsed, row in sorted(events, key=lambda item: item[0]):
        name = row["provider"]
        p = providers.setdefault(name, {"valid": set(), "no_print": set(), "first_request_ms": None,
            "first_valid_open_ms": None, "first_full_validated_payload_ms": None,
            "first_retained_payload_received_ms": None, "first_retained_validated_open_ms": None,
            "response_job_count": 0, "request_job_count": 0, "failed_jobs": 0,
            "full_scope_snapshot_count": 0, "retained_http_request_count": 0,
            "snapshot_ids": set(),
            "coverage_milestones": [], "jobs_first_30s": [],
            "thresholds": {fraction: None for fraction in (.5, .9, .95, .99, 1.)}})
        event = row["event"]
        if event == "started":
            p["request_job_count"] += 1
            if p["first_request_ms"] is None:
                p["first_request_ms"] = round(elapsed, 3)
        elif event == "finished":
            p["response_job_count"] += 1
            p["failed_jobs"] += row.get("state") in {"failed", "degraded"}
            if (row.get("transport_timing", {}).get("http_request_to_failure_ms") is not None
                    and not row["transport_timing"].get("provider_failure_reused")):
                p["retained_http_request_count"] += 1
            if elapsed <= 30000:
                p["jobs_first_30s"].append({"finished_after_open_ms": round(elapsed, 3),
                    **{key: row.get(key) for key in ("job_id", "owner_pid", "requested_count",
                        "state", "valid_open_count", "worker_queue_ms", "last_total_ms")},
                    "transport_timing": row.get("transport_timing", {})})
        before = len(p["valid"])
        if event == "observations_delta":
            for obs in row.get("observations", []):
                symbol, state = obs["symbol"], obs["state"]
                if symbol not in requested:
                    continue
                if state == "valid_open":
                    p["valid"].add(symbol)
                    p["no_print"].discard(symbol)
                elif state == "observed_no_first_print" and symbol not in p["valid"]:
                    p["no_print"].add(symbol)
        elif event == "provider_snapshot":
            coverage = row["coverage"]
            if coverage.get("contract") != "finmind_unfiltered_market_snapshot_coverage_v1":
                continue
            if coverage["snapshot_id"] in p["snapshot_ids"]:
                continue
            p["snapshot_ids"].add(coverage["snapshot_id"])
            valid = requested.intersection(coverage["valid_open_symbols"])
            p["full_scope_snapshot_count"] += 1
            p["retained_http_request_count"] += 1
            received_ms = round((datetime.fromisoformat(coverage["received_at_taipei"]) - start).total_seconds() * 1000, 3)
            if p["first_retained_payload_received_ms"] is None:
                p["first_retained_payload_received_ms"] = received_ms
            p["valid"].update(valid)
            p["no_print"].difference_update(valid)
            rejected = {reason: sorted(requested.intersection(symbols) - valid)
                        for reason, symbols in coverage["rejected_symbols"].items()}
            returned = valid.union(*(set(symbols) for symbols in rejected.values()))
            rejected["absent_from_payload"] = sorted(requested - returned)
            p["latest_full_scope_snapshot"] = {
                "snapshot_id": coverage["snapshot_id"], "observed_after_open_ms": round(elapsed, 3),
                "received_at_taipei": coverage["received_at_taipei"],
                "validated_at_taipei": coverage["validated_at_taipei"],
                "valid_open_count": len(valid), "missing_count": len(requested - valid),
                "rejected_counts": {reason: len(symbols) for reason, symbols in rejected.items()},
                "missing_symbols_by_reason": rejected}
            # Retain the original provider parse clock separately from journal
            # observation/durability. A source clock is NOT a fill clock.
            validated = datetime.fromisoformat(coverage["validated_at_taipei"])
            if validated.tzinfo is not None and validated >= start:
                validated_ms = round((validated - start).total_seconds() * 1000, 3)
                if valid and p["first_retained_validated_open_ms"] is None:
                    p["first_retained_validated_open_ms"] = validated_ms
                if len(valid) == len(requested) and p["first_full_validated_payload_ms"] is None:
                    p["first_full_validated_payload_ms"] = validated_ms
        count = len(p["valid"])
        if count > before:
            p["coverage_milestones"].append({"observed_after_open_ms": round(elapsed, 3), "valid_open_count": count})
        if count and p["first_valid_open_ms"] is None:
            p["first_valid_open_ms"] = round(elapsed, 3)
        for fraction, at in p["thresholds"].items():
            if at is None and count >= math.ceil(len(requested) * fraction):
                p["thresholds"][fraction] = round(elapsed, 3)
    for p in providers.values():
        del p["snapshot_ids"]
        p["valid_open_count"] = len(p.pop("valid"))
        p["observed_no_print_count"] = len(p.pop("no_print"))
        p["unknown_count"] = len(requested) - p["valid_open_count"] - p["observed_no_print_count"]
        p["scope_evidence"] = "full_market_payload" if p["full_scope_snapshot_count"] else "consumer_deltas_only_lower_bound"
        p["first_full_positive_scope_observed_ms"] = p["thresholds"][1.]
        p["thresholds"] = [{"coverage_fraction": fraction, "required_count": math.ceil(len(requested) * fraction),
            "first_observed_ms": at} for fraction, at in p["thresholds"].items()]
    return {"contract": "source_local_opening_first_valid_and_full_scope_latency_v1",
        "requested_count": len(requested), "full_scope_requires_positive_same_session_opens": True,
        "boundary": "validated_source_observations_not_model_quorum_durable_publication_or_fills",
        "providers": providers}


def merged_session_completion(events, requested, *, gate_ms, complete_evidence):
    """First time each percentage was simultaneously supported by source facts.

    Each absence proof expires on its own original clock. First-print values
    remain fixed; a carried previous trade is only a candidate until the model
    verifies that trade separately. Journal wall clocks are not exchange clocks.
    """
    denominator = len(requested)
    fields = ("genuine_open", "open_or_fresh_no_first_print")
    milestones = {field: {str(percent): None for percent in range(101)} for field in fields}
    for values in milestones.values():
        values["0"] = 0.0
    next_percent = {field: 1 for field in fields}
    valid, no_first, expiry = set(), {}, []
    contributors = set()
    close_ms = 4.5 * 60 * 60 * 1000
    for elapsed, row in sorted(events, key=lambda item: item[0]):
        if elapsed < 0 or elapsed > close_ms or row.get("event") not in {"observations_delta", "provider_snapshot"}:
            continue
        while expiry and expiry[0][0] < elapsed:
            _until, symbol, proof = heapq.heappop(expiry)
            if no_first.get(symbol) == proof:
                del no_first[symbol]
        observations = (row.get("observations", []) if row["event"] == "observations_delta" else
            ({"symbol": symbol, "state": "valid_open"} for symbol in row["coverage"]["valid_open_symbols"]))
        for item in observations:
            symbol, state = item.get("symbol"), item.get("state")
            if symbol not in requested:
                continue
            if state == "valid_open":
                valid.add(symbol)
                no_first.pop(symbol, None)
                contributors.add(row["provider"])
            elif state == "observed_no_first_print" and symbol not in valid:
                proof = item.get("no_first_print_observed_timestamp_ms")
                if (type(proof) is int and gate_ms <= proof <= gate_ms + elapsed
                        and elapsed - (proof - gate_ms) <= NO_FIRST_PRINT_PROOF_TTL_SECONDS * 1000
                        and proof > no_first.get(symbol, 0)):
                    no_first[symbol] = proof
                    heapq.heappush(expiry, (proof - gate_ms + NO_FIRST_PRINT_PROOF_TTL_SECONDS * 1000, symbol, proof))
                    contributors.add(row["provider"])
        counts = {"genuine_open": len(valid), "open_or_fresh_no_first_print": len(valid) + len(no_first)}
        for field, count in counts.items():
            while next_percent[field] <= 100 and count >= math.ceil(denominator * next_percent[field] / 100):
                milestones[field][str(next_percent[field])] = round(elapsed, 3)
                next_percent[field] += 1
    return {"contract": "combined_provider_session_percent_first_passage_v1",
        "requested_count": denominator, "observation_end": "13:30:00 Asia/Taipei",
        "clock": "journal_validated_wall_time_not_exchange_or_monotonic",
        "scope": "posthoc_official_receipt_axis_not_proof_of_preopen_roster",
        "evidence_state": "complete_retained_symbol_events" if complete_evidence else "lower_bound_or_incomplete",
        "fields": milestones, "contributing_providers": sorted(contributors),
        "no_first_print_boundary": "fresh_source_proof_only_previous_real_trade_not_verified_not_executable_fill",
        "percent_time_boundary": "first_simultaneous_coverage_null_means_not_observed_not_zero"}


def opening_coverage_milestones(path: Path, session_date: str, symbols: list[str]) -> dict:
    """Audit retained validation events, not invented exchange/feed clocks.

    A latest receipt's axis is a labelled posthoc scope, not evidence that the
    same roster existed at 09:00. Retain unknowns and source failures. Native
    receipt clocks, durable quorum, model publication and fills are separate.
    """
    start = datetime.fromisoformat(session_date + "T09:00:00+08:00")
    gate_ms = int(start.timestamp() * 1000)
    requested = set(symbols)
    if not requested or len(requested) != len(symbols):
        raise ValueError("opening coverage audit requires a nonempty unique scope")
    cutoffs = (100, 250, 500, 1000, 2000, 5000, 10000, 11000, 20000, 30000)
    states = {cutoff: {} for cutoff in cutoffs}
    failures, malformed, known_providers, legacy_events, provider_events = {}, 0, set(), [], []
    if not path.exists():
        return {"state": "unavailable", "path": str(path), "requested_count": len(symbols)}
    before = path.stat()
    prefix_bytes, partial_tail = 0, False
    with path.open("rb") as handle:
        while prefix_bytes < before.st_size:
            line = handle.readline(before.st_size - prefix_bytes)
            if not line:
                break
            prefix_bytes += len(line)
            if not line.endswith(b"\n"):
                # A writer can be part-way through an append. A partial prefix
                # is neither a corrupt committed line nor a complete event.
                partial_tail = True
                break
            try:
                row = json.loads(line)
                if not isinstance(row, dict):
                    raise ValueError("invalid source event")
                if not isinstance(row.get("session_date"), str) or not row["session_date"]:
                    raise ValueError("invalid session date")
                if row.get("session_date") != session_date:
                    continue
                at = datetime.fromisoformat(row["observed_at_taipei"])
                if at.tzinfo is None:
                    raise ValueError("missing observation timezone")
                elapsed = (at - start).total_seconds() * 1000
                provider = row["provider"]
                if not isinstance(provider, str) or not provider:
                    raise ValueError("invalid provider")
                if provider == "merged" and row.get("event") in {"observations_delta", "provider_snapshot"}:
                    raise ValueError("merged consumer is not source observation evidence")
                if provider != "merged" and elapsed >= 0 and row.get("event") in {
                        "started", "finished", "observations_delta", "provider_snapshot", "coverage_progress"}:
                    compact = {key: row.get(key) for key in ("provider", "event", "job_id", "owner_pid",
                        "requested_count", "state", "valid_open_count", "worker_queue_ms", "last_total_ms",
                        "provider_invocation_at_taipei",
                        "requested_symbols_sha256", "requested_scope_sha256", "elapsed_ms", "measurement_clock",
                        "observed_no_print_count", "response_count", "source_and_persistence_ms", "error_type", "http_status")}
                    compact.update({key: row[key] for key in ("provider_call_offset_ms", "dispatch_telemetry_wait_ms",
                        "dispatch_telemetry_recorded", "last_diagnostics_ms", "last_cache_merge_ms",
                        "last_validation_ms", "input_flush", "input_flush_policy") if key in row})
                    if row["event"] == "observations_delta":
                        optional = ("no_first_print_observed_timestamp_ms", "source", "available",
                            "market_timestamp_ms", "received_timestamp_ms", "open_price", "simtrade")
                        compact["observations"] = [{"symbol": symbol, "state": state,
                            "no_first_print_observed_timestamp_ms": journal_absence_proof_ms(
                                state=state, proof=proof, source=source, available=available,
                                market=market, received=received, price=price, simtrade=simtrade,
                                gate_ms=gate_ms, elapsed=elapsed)}
                            for symbol, state, proof, source, available, market, received, price, simtrade in
                            observation_values(row, ("symbol", "state"), optional_fields=optional)]
                    elif row["event"] == "provider_snapshot":
                        coverage = row["coverage"]
                        if (not isinstance(coverage, dict)
                                or coverage.get("contract") != "finmind_unfiltered_market_snapshot_coverage_v1"
                                or not isinstance(coverage.get("valid_open_symbols"), list)
                                or not isinstance(coverage.get("rejected_symbols"), dict)):
                            raise ValueError("invalid full-market source coverage")
                        lists = [coverage["valid_open_symbols"], *coverage["rejected_symbols"].values()]
                        if (not isinstance(coverage.get("snapshot_id"), str) or not coverage["snapshot_id"]
                                or any(not isinstance(items, list) or any(not isinstance(symbol, str) for symbol in items)
                                       for items in lists)):
                            raise ValueError("invalid full-market source symbols/identity")
                        receipt_clocks = []
                        for field in ("received_at_taipei", "validated_at_taipei"):
                            stamp = datetime.fromisoformat(coverage[field])
                            if stamp.tzinfo is None or not start <= stamp <= at:
                                raise ValueError("invalid full-market source receipt clock")
                            receipt_clocks.append(stamp)
                        if receipt_clocks[0] > receipt_clocks[1]:
                            raise ValueError("full-market validation predates receipt")
                        compact["coverage"] = coverage
                    transport = row.get("transport_timing") or {}
                    if not isinstance(transport, dict):
                        raise ValueError("invalid provider transport timings")
                    compact["transport_timing"] = {key: value for key, value in transport.items()
                        if key.startswith(("http_", "json_", "full_market_", "provider_response_", "provider_owner_"))
                        or key in {"body_bytes", "provider_payload_rows", "mis_failed_request_count", "provider_failure_reused",
                            "mis_failure_phase_counts", "mis_dispatch_stopped", "mis_dispatch_stop_reason", "mis_dispatch_policy",
                            "mis_deferred_channel_count", "mis_request_count", "mis_http_workers",
                            "mis_cached_failure_count", "mis_cached_failure_phase_counts", "mis_http_retry_after_seconds",
                            "mis_http_error_statuses", "mis_error_chain_types", "mis_progress_batch_count",
                            "mis_request_timeout_seconds", "mis_soft_retry_seconds", "mis_soft_retry_requests",
                            "mis_connection_retry_requests", "mis_gateway_retry_requests", "mis_connection_retry_policy",
                            "mis_soft_retry_policy", "mis_soft_retry_clock",
                            "mis_span_policy", "mis_local_overlap_policy", "mis_source_prepare_ms", "mis_timing_boundary"}}
                    if _hex_identity(transport.get("mis_source_call_id"), 32):
                        compact["transport_timing"]["mis_source_call_id"] = transport["mis_source_call_id"]
                    identities = transport.get("mis_source_call_ids")
                    if isinstance(identities, list):
                        compact["transport_timing"]["mis_source_call_ids"] = [value for value in identities
                            if _hex_identity(value, 32)]
                    prewarm = transport.get("mis_connection_prewarm")
                    if isinstance(prewarm, dict):
                        compact["transport_timing"]["mis_connection_prewarm"] = {
                            key: value for key, value in prewarm.items()
                            if (key in {"performed", "ready"} and type(value) is bool)
                            or (key == "elapsed_ms" and type(value) in {int, float}
                                and math.isfinite(value) and value >= 0)
                            or (key == "error_type" and isinstance(value, str) and value in {
                                "ConnectionError", "ReadTimeout", "ConnectTimeout", "Timeout",
                                "HTTPError", "RuntimeError", "ValueError"})}
                    # Named finite numeric spans and a closed connection-origin
                    # enum only; never URLs, headers, tokens or arbitrary text.
                    for field, allowed in {
                        "mis_requests": {"channel_count", "response_row_count", "elapsed_ms", "headers_ms",
                            "http_status", "worker_queue_ms", "session_prepare_ms", "http_headers_ms", "http_session_origin",
                            "body_read_ms", "body_bytes", "json_decode_ms", "row_decode_ms",
                            "request_to_decoded_rows_ms", "request_index", "enqueued_offset_ms",
                            "request_started_offset_ms", "http_started_offset_ms", "headers_received_offset_ms", "body_received_offset_ms",
                            "decoded_rows_ready_offset_ms", "failed_offset_ms", "request_role", "request_family_index", "fast_retry_reason",
                            "source_call_id", "original_source_call_id", "request_channel_sha256", "failure_phase", "failure_reused",
                            "http_server_family", "http_content_type", "http_via_present", "http_expected_origin",
                            "http_protocol", "http_redirect_count", "http_retry_after_seconds", "request_target_bytes"},
                        "mis_progress_spans": {"row_count", "cohort_count", "snapshot_assembly_ms",
                            "callback_ms", "elapsed_since_source_start_ms"},
                    }.items():
                        values = transport.get(field)
                        if isinstance(values, list):
                            safe = [{key: value for key, value in item.items() if key in allowed
                                and _safe_mis_request_fact(key, value)}
                                for item in values if isinstance(item, dict)]
                            safe = [item for item in safe if item]
                            if safe:
                                compact["transport_timing"][field] = safe
                    provider_events.append((elapsed, compact))
                if provider != "merged" and row.get("event") in {"started", "finished", "observations_delta", "provider_snapshot"}:
                    known_providers.add(provider)
                if (row.get("event") == "first_batch" and 0 <= elapsed <= max(cutoffs)
                        and not isinstance(row.get("observation_quality"), dict)):
                    # Older owners logged counts, not IDs. Lack of the new
                    # delta schema is missing evidence, NOT zero quotes.
                    legacy_events.append({key: row.get(key) for key in (
                        "provider", "observed_at_taipei", "requested_count",
                        "response_count", "valid_open_count")})
                if row.get("event") == "finished" and row.get("state") in {"failed", "degraded"}:
                    failures[provider] = failures.get(provider, 0) + 1
                if row.get("event") not in {"observations_delta", "provider_snapshot"} or elapsed < 0:
                    continue
                observations = (compact["observations"] if row["event"] == "observations_delta" else
                    [{"symbol": symbol, "state": "valid_open"} for symbol in row["coverage"]["valid_open_symbols"]])
                for cutoff in cutoffs:
                    if elapsed > cutoff:
                        continue
                    source_states = states[cutoff].setdefault(provider, {"valid": set(), "no_print": set(),
                                                                       "latest_absence": {}})
                    for observation in observations:
                        symbol, state = observation["symbol"], observation["state"]
                        if symbol not in requested:
                            continue
                        if state == "valid_open":
                            source_states["valid"].add(symbol)
                            source_states["no_print"].discard(symbol)
                        elif state == "observed_no_first_print" and symbol not in source_states["valid"]:
                            source_states["no_print"].add(symbol)
                        previous = source_states["latest_absence"].get(symbol)
                        if previous is None or elapsed >= previous[0]:
                            source_states["latest_absence"][symbol] = (elapsed,
                                observation.get("no_first_print_observed_timestamp_ms")
                                if state == "observed_no_first_print" else None)
            except (KeyError, TypeError, ValueError):
                malformed += 1
    after = path.stat()
    stable_prefix = ((before.st_dev, before.st_ino) == (after.st_dev, after.st_ino)
                     and prefix_bytes == before.st_size and after.st_size >= before.st_size)
    milestones = []
    for cutoff, providers in states.items():
        for provider in sorted(known_providers):
            providers.setdefault(provider, {"valid": set(), "no_print": set()})
        valid = set().union(*(source["valid"] for source in providers.values()))
        no_print = set().union(*(source["no_print"] for source in providers.values())) - valid
        fresh_absence = set().union(*({symbol for symbol, (observed_ms, proof) in
            source.get("latest_absence", {}).items() if type(proof) is int
            and gate_ms <= proof <= gate_ms + observed_ms
            and 0 <= gate_ms + cutoff - proof <= NO_FIRST_PRINT_PROOF_TTL_SECONDS * 1000}
            for source in providers.values())) - valid
        milestones.append({"after_open_ms": cutoff, "valid_open_count": len(valid),
            "observed_no_print_count": len(no_print), "unknown_count": len(requested - valid - no_print),
            "last_trade_reference_standard": {
                "contract": "fresh_no_first_print_last_trade_candidates_v1",
                "fresh_no_first_print_candidate_count": len(fresh_absence),
                "resolved_reference_candidate_count": len(valid | fresh_absence),
                "unresolved_reference_candidate_count": len(requested - valid - fresh_absence),
                "previous_trade_prices_verified": False,
                "no_first_print_max_age_seconds": NO_FIRST_PRINT_PROOF_TTL_SECONDS,
                "boundary": "source_candidates_not_model_reference_inventory_or_execution"},
            "providers": {name: {"valid_open_count": len(source["valid"]),
                "observed_no_print_count": len(source["no_print"])} for name, source in providers.items()}})
    if legacy_events:
        for row in milestones:
            row["retained_symbol_event_lower_bounds"] = {key: row[key] for key in ("valid_open_count", "observed_no_print_count")}
            row.update(valid_open_count=None, observed_no_print_count=None, unknown_count=None,
                       provider_counts_are_lower_bounds=True)
            standard = row["last_trade_reference_standard"]
            standard["counts_are_lower_bounds"] = True
            standard["unresolved_reference_candidate_count"] = None
    return {"state": "degraded" if malformed or not stable_prefix else "incomplete_journal_prefix" if partial_tail else "insufficient_evidence" if legacy_events else "observed", "path": str(path), "session_date": session_date,
        "requested_count": len(symbols), "scope_basis": "canonical_receipt_posthoc_axis_not_backdated_registry",
        "measurement_boundary": "source_validation_event_clock_not_durable_quorum_or_broker_fill",
        "legacy_observation_counts_boundary": "ever_retained_source_state_not_fresh_model_input_readiness",
        "malformed_lines": malformed, "legacy_aggregate_events": legacy_events,
        "journal_prefix": {"bytes": prefix_bytes, "same_inode_after_read": stable_prefix,
                           "partial_or_interrupted_tail": partial_tail},
        "per_symbol_schema_usable": not legacy_events and not malformed and stable_prefix and not partial_tail,
        "failed_or_degraded_jobs": failures, "milestones": milestones,
        "combined_session_percent_completion": merged_session_completion(provider_events, requested,
            gate_ms=gate_ms, complete_evidence=not legacy_events and not malformed and stable_prefix and not partial_tail),
        "provider_latency": _provider_latency_summary(provider_events, requested, start),
        "provider_phase_latency": provider_phase_latency(provider_events, symbols, start)}


def opening_publication_slo(session_date: str, attempts: dict, expected_markets: list[str],
                            *, observed_at: datetime | None = None) -> dict:
    """Opening gate to ALL immutable execution pointers, not hot inference.

    Recompute from original timezone-aware clocks. A missing mode or an invalid
    clock cannot earn a stage, and repeat publication cannot move the first
    accepted pointer. The caller supplies a labelled mode roster, not a claim
    that today's config proves a historical deployment.
    """
    if not expected_markets or len(set(expected_markets)) != len(expected_markets):
        raise ValueError("opening publication SLO requires a nonempty unique mode roster")
    if observed_at is not None and observed_at.tzinfo is None:
        raise ValueError("publication observer clock requires timezone")
    gate = datetime.fromisoformat(session_date + "T09:00:00+08:00")
    modes = {}
    for market in expected_markets:
        stats = attempts.get(market, {})
        accepted, invalid, future = [], 0, 0
        for row in stats.get("ready", []):
            try:
                if (row.get("status") != "ready" or row.get("session_date") != session_date
                        or row.get("market") != market or not row.get("signal_id")):
                    raise ValueError("wrong publication identity")
                original_gate = datetime.fromisoformat(row["gate_at"])
                ready = datetime.fromisoformat(row["signal_ready_at"])
                published = datetime.fromisoformat(row["artifact_published_at"])
                if any(at.tzinfo is None for at in (original_gate, ready, published)):
                    raise ValueError("missing clock timezone")
                if original_gate != gate or not gate <= ready <= published:
                    raise ValueError("invalid publication clock order")
                if observed_at is not None and published > observed_at:
                    future += 1
                    continue
                accepted.append((published, row))
            except (KeyError, TypeError, ValueError):
                invalid += 1
        accepted.sort(key=lambda item: item[0])
        published, row = accepted[0] if accepted else (None, {})
        modes[market] = {
            "state": "published" if published else "unavailable",
            "attempt_count": stats.get("attempt_count", 0),
            "failed_count": stats.get("failed_count", 0),
            "invalid_ready_records": invalid,
            "publication_after_observation_count": future,
            "signal_id": row.get("signal_id"),
            "artifact_published_at": row.get("artifact_published_at"),
            "published_from_open_ms": round((published - gate).total_seconds() * 1000, 3) if published else None,
        }
    latencies = [row["published_from_open_ms"] for row in modes.values() if row["state"] == "published"]
    complete = len(latencies) == len(expected_markets)
    all_published_ms = max(latencies) if complete else None
    stages = [{"target_ms": target, "passed": complete and all_published_ms <= target,
               "state": "incomplete" if not complete else "passed" if all_published_ms <= target else "missed"}
              for target in (30000, 20000, 11000, 10000, 5000, 1000)]
    return {
        "contract": "all_enabled_mode_immutable_publication_stages_v1",
        "measurement_boundary": "09:00_gate_to_all_mode_durable_execution_pointers_not_broker_fills",
        "scope_basis": "caller_supplied_mode_roster_not_historical_deployment_proof",
        "state": "observed" if complete else "incomplete",
        "expected_mode_count": len(expected_markets), "published_mode_count": len(latencies),
        "first_mode_published_from_open_ms": min(latencies) if latencies else None,
        "all_modes_published_from_open_ms": all_published_ms,
        "stages": stages, "modes": modes,
    }


_DAY_JOURNALS = ("opening_signal_latency.jsonl", "execution_latency.jsonl")
_PREFIX_CONTRACT = "native_preopen_journal_prefix_v1"


def _journal_session(raw):
    # Parse the complete JSON. Fallback preserves stdlib-compatible extensions
    # (e.g. NaN); a date-looking fragment of damaged JSON is never evidence.
    session = None
    if _ATTEMPT_SESSION_DECODER is not None:
        try:
            session = _ATTEMPT_SESSION_DECODER.decode(raw).session_date
        except (TypeError, ValueError):
            pass
    if not isinstance(session, str):
        row = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
        session = row.get("session_date") if isinstance(row, dict) else None
    if not isinstance(session, str) or date.fromisoformat(session).isoformat() != session:
        raise ValueError("unattributed journal record")
    return session


def _stat_token(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _hash_remaining(handle, size):
    digest = hashlib.sha256()
    while size:
        block = handle.read(min(size, 2 * 1024 * 1024))
        if not block:
            raise ValueError("short_journal_read")
        digest.update(block)
        size -= len(block)
    return digest


def _verify_cut(path, handle, info, snapshot_hash):
    after = path.stat()
    if _stat_token(after) == _stat_token(info):
        return 0
    if (after.st_dev, after.st_ino) != (info.st_dev, info.st_ino) or after.st_size <= info.st_size:
        raise ValueError("journal_changed_during_read")
    # Concurrent appends need not invalidate our chosen endpoint. Check the
    # entire captured image independently exactly once, never chase its tail.
    handle.seek(0)
    checksum = _hash_remaining(handle, info.st_size).hexdigest()
    final = path.stat()
    if (checksum != snapshot_hash or (final.st_dev, final.st_ino) != (info.st_dev, info.st_ino)
            or final.st_size < after.st_size
            or (final.st_size == after.st_size and _stat_token(final) != _stat_token(after))):
        raise ValueError("journal_changed_during_read")
    return info.st_size


def _proof_checksum(cache_key, snapshot_hash, suffix_hash):
    return hashlib.sha256(json.dumps([cache_key, snapshot_hash, suffix_hash],
        separators=(",", ":")).encode()).hexdigest()


def _journal_cache_key(info, anchor):
    # ctime as well as mtime, inode, bytes and the entire original seal.
    # Reboot, replace, touch, truncate/regrow or append requires a byte check.
    try:
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        return None
    if not boot:
        return None
    return hashlib.sha256(json.dumps(["opening_prefix_stat_v1", boot, _stat_token(info), anchor],
        sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _last_journal_proofs(root, session_date):
    """Reuse only this observer's small completed readback, never a ledger hint."""
    try:
        with (root / "coverage_summary.json").open("rb") as handle:
            raw = handle.read(256 * 1024 + 1)
        if len(raw) <= 256 * 1024:
            previous = json.loads(raw)
            if (isinstance(previous, dict) and previous.get("contract") == "daily_opening_provider_coverage_summary_v1"
                    and previous.get("session_date") == session_date and isinstance(previous.get("journal_evidence"), dict)):
                return previous["journal_evidence"]
    except (OSError, ValueError):
        pass
    return {}


def _preopen_prefix(path, session_date):
    """Freeze facts physically present before open, including any already broken bytes."""
    result = {"contract": _PREFIX_CONTRACT, "journal": path.name, "session_date": session_date}
    opened = False
    try:
        with path.open("rb") as h:
            opened = True
            info = os.fstat(h.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("not_regular")
            digest = hashlib.sha256()
            left = info.st_size
            corrupt = current = 0
            while left:
                line = h.readline(left)
                if not line.endswith(b"\n"):
                    raise ValueError("partial_tail_or_short_read_at_arm")
                digest.update(line)
                left -= len(line)
                try:
                    day = _journal_session(line)
                    if day >= session_date:
                        current += 1
                except (TypeError, ValueError):
                    corrupt += 1
            recheck = _verify_cut(path, h, info, digest.hexdigest())
            result.update(state="sealed", device=info.st_dev, inode=info.st_ino,
                offset=info.st_size, prefix_sha256=digest.hexdigest(),
                preexisting_malformed_or_unattributable=corrupt, nonprior_session_rows_at_arm=current,
                race_recheck_bytes=recheck)
    except FileNotFoundError:
        if opened:
            result.update(state="unverified", reason="journal_disappeared_at_arm")
        else:
            result["state"] = "absent_at_arm"
    except (OSError, ValueError) as exc:
        result.update(state="unverified", reason=str(exc) if type(exc) is ValueError else type(exc).__name__)
    return result


def _daily_journal_lines(path, anchor, session_date, evidence, previous=None):
    """Consume one fixed endpoint. Fail closed if a certified prefix cannot be verified.

    Ordinary mutable JSONL has no immutable append ancestry. Verify the prior
    bytes in fast blocks *instead of* re-decoding their JSON. An inode or a
    matching tail alone cannot rule out truncate/regrow or an interior edit.
    """
    evidence.update(state="reading", prefix_verified_bytes=0, decoded_bytes=0, race_recheck_bytes=0)
    try:
        with path.open("rb") as h:
            info = os.fstat(h.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("not_regular")
            offset = 0
            basis = "full_journal_no_preopen_prefix"
            digest = hashlib.sha256()
            suffix_digest = None
            previous = previous if isinstance(previous, dict) else {}
            cache_key = None
            reused = False
            if anchor is not None:
                if (not isinstance(anchor, dict) or anchor.get("contract") != _PREFIX_CONTRACT
                    or anchor.get("journal") != path.name or anchor.get("session_date") != session_date):
                    raise ValueError("wrong_preopen_journal_scope")
                if anchor.get("state") == "sealed":
                    offset = anchor.get("offset")
                    if (type(offset) is not int or not 0 <= offset <= info.st_size
                            or (info.st_dev, info.st_ino) != (anchor.get("device"), anchor.get("inode"))):
                        raise ValueError("journal_replaced_or_truncated")
                    if type(anchor.get("nonprior_session_rows_at_arm")) is not int or anchor["nonprior_session_rows_at_arm"] != 0:
                        raise ValueError("nonprior_session_records_precede_open")
                    old_bad = anchor.get("preexisting_malformed_or_unattributable")
                    if type(old_bad) is not int or old_bad < 0:
                        raise ValueError("invalid_preopen_damage_count")
                    suffix_digest = hashlib.sha256()
                    cache_key = _journal_cache_key(info, anchor)
                    reused = bool(cache_key and previous.get("state") == "read" and
                        previous.get("verified_source_and_anchor") == cache_key and
                        _hex_identity(previous.get("snapshot_sha256"), 64) and
                        _hex_identity(previous.get("suffix_sha256"), 64) and
                        previous.get("verification_sha256") == _proof_checksum(
                            cache_key, previous["snapshot_sha256"], previous["suffix_sha256"]))
                    if reused:
                        h.seek(offset)
                    else:
                        digest = _hash_remaining(h, offset)
                        if digest.hexdigest() != anchor.get("prefix_sha256"):
                            raise ValueError("preopen_prefix_digest_changed")
                        evidence["prefix_verified_bytes"] = offset
                    evidence["reused_unchanged_prefix_proof"] = reused
                    evidence["preexisting_malformed_or_unattributable"] = old_bad
                    basis = "verified_preopen_suffix"
                elif anchor.get("state") != "absent_at_arm":
                    raise ValueError("unverified_preopen_prefix")
            evidence.update(read_basis=basis, start=offset, end_exclusive=info.st_size)
            left = info.st_size - offset
            while left:
                raw = h.readline(left)
                if not raw.endswith(b"\n"):
                    raise ValueError("partial_terminal_record_or_short_read")
                left -= len(raw)
                evidence["decoded_bytes"] += len(raw)
                if not reused:
                    digest.update(raw)
                if suffix_digest is not None:
                    suffix_digest.update(raw)
                yield raw
            if reused and suffix_digest.hexdigest() != previous["suffix_sha256"]:
                raise ValueError("same_generation_suffix_changed")
            snapshot_hash = previous["snapshot_sha256"] if reused else digest.hexdigest()
            evidence["race_recheck_bytes"] = _verify_cut(path, h, info, snapshot_hash)
            evidence["state"] = "read"
            evidence["snapshot_sha256"] = snapshot_hash
            if cache_key:
                suffix_hash = suffix_digest.hexdigest()
                evidence.update(verified_source_and_anchor=cache_key, suffix_sha256=suffix_hash,
                    verification_sha256=_proof_checksum(cache_key, snapshot_hash, suffix_hash))
    except (OSError, ValueError) as exc:
        evidence.update(state="unverified", reason=str(exc) if type(exc) is ValueError else type(exc).__name__)


def _attempt_rows(lines, session_date: str, revision_rows) -> tuple[dict, int]:
    attempts, malformed = {}, 0
    for line in lines:
        try:
            if _journal_session(line) != session_date:
                continue
            row = json.loads(line)
            market = row["market"]
            if not isinstance(market, str) or not market:
                raise ValueError("invalid market")
            if row.get("event") == "opening_signal_revision":
                if revision_rows is not None:
                    revision_rows.append(row)
                continue
            status = row["status"]
            stats = attempts.setdefault(market, {"attempt_count": 0, "failed_count": 0,
                "first": row, "last": row, "ready": []})
            stats["attempt_count"] += 1
            stats["failed_count"] += int(status == "failed")
            stats["last"] = row
            if status == "ready":
                stats["ready"].append(row)
        except (KeyError, TypeError, ValueError):
            malformed += 1
    return attempts, malformed


def read_attempts(path: Path, session_date: str, *, revision_rows: list | None = None) -> tuple[dict, int]:
    """An unscoped/historical caller cannot discard corruption from an unknown day."""
    try:
        with path.open("rb") as handle:
            return _attempt_rows(handle, session_date, revision_rows)
    except FileNotFoundError:
        return {}, 0


def native_opening_registration(session_date: str, publication: dict, current_modes: dict,
                                execution_samples: list, *, observed_at: datetime) -> dict:
    """Report independent native commits even if the producer failed after publishing.

    An engine pointer observation is an upper bound on publication time. It
    cannot replace the producer receipt or change the strict opening SLO.
    """
    gate = datetime.fromisoformat(session_date + "T09:00:00+08:00")
    if observed_at.utcoffset() is None:
        raise ValueError("native opening observation requires an aware clock")
    modes, bindings = {}, {}
    for market, producer in publication["modes"].items():
        modes[market] = {"state": "registration_unverified"}
        mode = current_modes.get(market, {})
        if (not isinstance(mode, dict) or mode.get("session_date") != session_date
                or mode.get("simulation_replay") is not False
                or mode.get("signal_registration_committed") is not True or mode.get("ledger_state_divergence")):
            continue
        proof = mode.get("initial_opening_publication_proof") or {}
        signal = mode.get("initial_opening_signal_id")
        try:
            bound = datetime.fromisoformat(proof["at"])
            if (not isinstance(signal, str) or not signal
                    or proof["kind"] not in {"pointer_observed_by", "execution_pointer_written_at"}
                    or bound.utcoffset() is None or not gate <= bound <= observed_at):
                continue
        except (KeyError, TypeError, ValueError):
            continue
        bindings[(market, signal)] = (bound, proof["kind"], producer.get("state") == "published"
                                      and producer.get("signal_id") == signal)
    first_commits, first_fills = {}, {}
    for sample in execution_samples:
        if not isinstance(sample, dict):
            continue
        market, signal = sample.get("market"), sample.get("signal_id")
        if not isinstance(market, str) or not isinstance(signal, str):
            continue
        identity = market, signal
        binding = bindings.get(identity)
        if (binding is None or sample.get("session_date") != session_date
                or sample.get("contract") != "state_fsync_then_paper_target_progress_v1"
                or sample.get("measurement_boundary") != "paper_target_quantities_after_state_commit_not_broker_fill"
                or sample.get("clock_basis") != "engine_publication_clock_not_economic_event"
                or sample.get("signal_registration_committed") is not True
                or sample.get("simulation_only") is not True or sample.get("production_order_possible") is not False
                or sample.get("simulation_replay") is not False or sample.get("ledger_state_divergence") is not False
                or not isinstance(sample.get("engine_run_id"), str) or not sample["engine_run_id"]
                or type(sample.get("state_revision")) is not int
                or sample["state_revision"] <= 0):
            continue
        try:
            at = datetime.fromisoformat(sample["recorded_at"])
            if at.utcoffset() is None or not binding[0] <= at <= observed_at:
                continue
        except (KeyError, TypeError, ValueError):
            continue
        first_commits[identity] = min(first_commits.get(identity, at), at)
        if (sample.get("first_fill_observed_this_commit") is True
                and sample.get("quantity_contract_valid") is True and sample.get("live_execution_eligible") is True
                and sample.get("first_fill_clock_unknown_after_restore") is False
                and type(sample.get("entry_filled_shares")) is int and sample["entry_filled_shares"] > 0):
            first_fills[identity] = min(first_fills.get(identity, at), at)
    for (market, signal), at in first_commits.items():
        bound, kind, producer_proven = bindings[(market, signal)]
        first = first_fills.get((market, signal))
        modes[market] = {"state": "registered", "signal_id": signal, "pointer_proof_kind": kind,
                         "publication_no_later_than": bound.isoformat(),
                         "registration_committed_at": at.isoformat(),
                         "first_paper_entry_committed_at": first.isoformat() if first else None,
                         "matching_producer_publication_reported": producer_proven}
    return {"contract": "native_initial_pointer_registration_independent_of_producer_v1",
            "registered_mode_count": len(first_commits), "first_paper_entry_mode_count": len(first_fills),
            "registered_without_matching_producer_count": sum(
                not bindings[identity][2] for identity in first_commits), "modes": modes,
            "boundary": "original_native_commit_not_exact_pointer_write_time_full_fill_or_broker_fill"}


def opening_revision_timings(session_date: str, rows: list, expected_markets: list[str],
                             *, observed_at: datetime) -> dict:
    """Original per-revision clocks; never replace the 09:00/fill/paint SLO.

    Model inputs resolved with prior trades are distinct from observed price
    coverage. Keep both denominators; a provisional 100% is not a fresh 100%.
    """
    if observed_at.tzinfo is None:
        raise ValueError("revision observer requires an aware clock")
    gate = datetime.fromisoformat(session_date + "T09:00:00+08:00")
    accepted, conflicts, invalid, excluded = {}, set(), 0, 0
    for row in rows:
        try:
            market, signal_id = row["market"], row["signal_id"]
            if market not in expected_markets:
                excluded += 1
                continue
            started = datetime.fromisoformat(row["worker_started_at"])
            published = datetime.fromisoformat(row["artifact_published_at"])
            if (row.get("session_date") != session_date or not isinstance(signal_id, str) or not signal_id
                    or any(at.tzinfo is None for at in (started, published))
                    or not gate <= started < gate + timedelta(hours=4, minutes=20)
                    or published < started):
                raise ValueError("invalid revision identity/clock")
            if published > observed_at:
                excluded += 1
                continue
            started = started.astimezone(ZoneInfo("Asia/Taipei"))
            published = published.astimezone(ZoneInfo("Asia/Taipei"))
            coverage = row["opening_input_coverage"]
            required = coverage["opening_price_active_symbol_count"]
            opened, no_print, provisional, resolved = (coverage[key] for key in (
                "opening_price_active_count", "opening_no_print_active_count",
                "opening_provisional_reference_active_count", "opening_input_resolved_count"))
            if (type(required) is not int or required <= 0
                    or any(type(n) is not int or not 0 <= n <= required
                           for n in (opened, no_print, provisional, resolved))
                    or opened + no_print + provisional != resolved
                    or not coverage.get("opening_coverage_denominator_contract")):
                raise ValueError("invalid revision coverage denominator")
            item = {"signal_id": signal_id, "worker_started_at": started.isoformat(),
                "artifact_published_at": published.isoformat(),
                "worker_to_publication_ms": round((published - started).total_seconds() * 1000., 3),
                "coverage": coverage, "observed_price_coverage_percent": (opened + no_print) * 100. / required,
                "model_input_resolved_percent": resolved * 100. / required}
            key = market, signal_id
            if key in conflicts:
                raise ValueError("conflicting immutable revision")
            if key in accepted and accepted[key] != item:
                conflicts.add(key)
                accepted.pop(key)
                raise ValueError("conflicting immutable revision")
            accepted[key] = item
        except (KeyError, TypeError, ValueError):
            invalid += 1
    modes = {}
    for market in expected_markets:
        items = sorted((item for (name, _), item in accepted.items() if name == market),
                       key=lambda item: item["artifact_published_at"])
        durations = sorted(item["worker_to_publication_ms"] for item in items)
        count = len(durations)
        modes[market] = {"revision_count": count,
            "min_ms": durations[0] if count else None,
            "median_ms": ((durations[(count - 1) // 2] + durations[count // 2]) / 2.) if count else None,
            "max_ms": durations[-1] if count else None,
            "within_1s_count": sum(ms <= 1000. for ms in durations),
            "latest": items[-1] if items else None,
            "coverage_milestones": [{"percent": percent, "first": next((item for item in items
                if item["observed_price_coverage_percent"] >= percent), None)} for percent in (0, 25, 50, 75, 100)]}
    return {"contract": "progressive_revision_original_publication_clock_v1",
        "measurement_boundary": "revision_worker_to_durable_signal_not_source_arrival_fill_or_browser_paint",
        "state": "degraded" if invalid else "observed" if accepted else "unobserved",
        "expected_mode_count": len(expected_markets), "revision_count": len(accepted),
        "invalid_rows": invalid, "excluded_rows": excluded, "modes": modes,
        "one_second_end_to_end_claim": False, "broker_fill_claim": False}


def _browser_clock_stability(events: list, gate_ms: float, end_ms: int) -> dict:
    """Bound same-host wall/monotonic discontinuities; not UTC accuracy."""
    points = []
    for event in events:
        if not isinstance(event, dict):
            continue
        raw = event if event.get("contract") == "observer_clock_anchor_v1" else event.get("observerClock")
        if not isinstance(raw, dict):
            continue
        try:
            wall = raw["wallUnixMs"]
            before, after = int(raw["monotonicBeforeNs"]), int(raw["monotonicAfterNs"])
            if type(wall) is not int or before <= 0 or after < before or after - before > 10_000_000:
                raise ValueError("invalid clock bracket")
            points.append((wall, before, after))
        except (KeyError, TypeError, ValueError):
            continue
    points.sort(key=lambda row: row[1])
    preceding = [index for index, row in enumerate(points) if row[0] <= gate_ms]
    following = [index for index, row in enumerate(points) if row[0] >= end_ms]
    if not preceding or not following or preceding[-1] >= following[-1]:
        return {"stable": False, "reason": "missing_bracketing_clock_samples"}
    start = preceding[-1]
    end = next((index for index in following if index > start), None)
    if end is None:
        return {"stable": False, "reason": "missing_post_paint_clock_sample"}
    selected = points[start:end + 1]
    gaps_ms = [(b[1] - a[2]) / 1_000_000 for a, b in zip(selected, selected[1:])]
    offsets_ms = [wall - (before + after) / 2_000_000 for wall, before, after in selected]
    drift = max(offsets_ms) - min(offsets_ms)
    maximum_gap = max(gaps_ms, default=0.0)
    stable = maximum_gap <= 2000.0 and drift <= 20.0 and all(gap >= 0 for gap in gaps_ms)
    return {"stable": stable, "sample_count": len(selected),
            "maximum_sample_gap_ms": round(maximum_gap, 3),
            "wall_monotonic_span_ms": round(drift, 3),
            "boundary": "local_wall_vs_monotonic_only_not_exchange_or_UTC_calibration"}


def opening_browser_end_to_end(session_date: str, publication: dict, execution_samples: list,
                               launch: dict, events: list, *, observed_at: datetime) -> dict:
    """Join first published signal, durable paper target and visible DOM.

    All identity, revision and quantity comparisons use original records. This
    is a conservative local public-browser upper bound, not a broker fill or
    an assertion that the host clock is synchronized with the exchange.
    """
    from stockagent.live.opening_execution_latency import execution_quantities
    from stockagent.live.public_dashboards import public_paper_signal_key
    from scripts.tw_public_observed_release import scheduled_opening_url

    if observed_at.tzinfo is None:
        raise ValueError("browser observer requires an aware clock")
    gate = datetime.fromisoformat(session_date + "T09:00:00+08:00")
    gate_ms = gate.timestamp() * 1000
    scheduled = launch.get("scheduled_observation") or {}
    scheduled = scheduled if isinstance(scheduled, dict) else {}
    try:
        started = datetime.fromisoformat(launch["started_at_utc"])
        finished = datetime.fromisoformat(launch["finished_at_utc"])
        armed = datetime.fromisoformat(scheduled["scheduled_at_taipei"])
        launch_valid = bool(
            launch.get("contract") == "owned_native_dashboard_browser_probe_v1"
            and launch.get("status") == "passed"
            and launch.get("url") == scheduled_opening_url(session_date)
            and launch.get("simulation_only") is True and launch.get("broker_orders") is False
            and launch.get("ledger_writes") is False
            and scheduled.get("state") == "armed" and scheduled.get("session_date") == session_date
            and all(value.tzinfo is not None for value in (started, finished, armed))
            and armed.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat() == session_date
            and armed.astimezone(ZoneInfo("Asia/Taipei")).hour == 8
            and armed.astimezone(ZoneInfo("Asia/Taipei")).minute >= 58
            and armed <= started < gate < finished <= observed_at
        )
    except (KeyError, TypeError, ValueError):
        started, finished, launch_valid = None, None, False

    progress_by_identity: dict[tuple[str, str], list] = {}
    for row in execution_samples:
        if not isinstance(row, dict) or row.get("session_date") != session_date:
            continue
        market, signal = row.get("market"), row.get("signal_id")
        if not isinstance(market, str) or not isinstance(signal, str) or not market or not signal:
            continue
        progress_by_identity.setdefault((market, signal), []).append(row)

    paints_by_market: dict[str, list] = {}
    for event in events:
        if not isinstance(event, dict):
            continue
        record = event.get("browserRecord")
        correlation = record.get("correlation") if isinstance(record, dict) else None
        if not isinstance(correlation, dict) or not isinstance(correlation.get("market"), str):
            continue
        paints_by_market.setdefault(correlation["market"], []).append(event)

    modes = {}
    for market, pointer in publication.get("modes", {}).items():
        if not isinstance(pointer, dict):
            modes[market] = {"state": "publication_unavailable"}
            continue
        signal = pointer.get("signal_id")
        key = public_paper_signal_key({"market": market, "session_date": session_date, "signal_id": signal})
        matches = []
        try:
            if pointer.get("state") != "published" or key is None:
                raise ValueError("missing publication identity")
            published = datetime.fromisoformat(pointer["artifact_published_at"])
            if published.tzinfo is None or not gate <= published <= observed_at:
                raise ValueError("invalid publication clock")
        except (KeyError, TypeError, ValueError):
            modes[market] = {"state": "publication_unavailable"}
            continue
        for progress in progress_by_identity.get((market, signal), ()):
            try:
                committed = datetime.fromisoformat(progress["recorded_at"])
                revision, run_id = progress.get("state_revision"), progress.get("engine_run_id")
                if (committed.tzinfo is None or not published <= committed <= observed_at
                        or progress.get("contract") != "state_fsync_then_paper_target_progress_v1"
                        or progress.get("measurement_boundary") != "paper_target_quantities_after_state_commit_not_broker_fill"
                        or progress.get("clock_basis") != "engine_publication_clock_not_economic_event"
                        or progress.get("simulation_only") is not True
                        or progress.get("production_order_possible") is not False
                        or progress.get("live_execution_eligible") is not True
                        or progress.get("simulation_replay") is not False
                        or type(revision) is not int or revision <= 0
                        or not isinstance(run_id, str) or not run_id):
                    raise ValueError("invalid durable progress")
                quantities = execution_quantities(progress)
                if (not quantities["quantity_contract_valid"] or quantities["ledger_state_divergence"]
                        or quantities["simulation_replay"] or not quantities["live_execution_eligible"]
                        or not (quantities["all_target_complete"] or quantities["no_execution_required"])):
                    continue
                generation = hashlib.sha256(("public_paper_engine_v1:" + run_id).encode()).hexdigest()[:32]
                for event in paints_by_market.get(market, ()):
                    record, received = event["browserRecord"], event.get("receivedAtUnixMs")
                    c = record["correlation"]
                    painted = record.get("observedAt")
                    clock = event.get("observerClock")
                    if (record.get("route") != "/tw-day-trade/" or record.get("kind") != "render"
                            or record.get("action") != "status_revision_paint"
                            or record.get("eventType") != "revision_applied"
                            or c.get("viewEvidence") != "status_mode_snapshot"
                            or c.get("clockBasis") != "browser_monotonic_foreground_double_raf_opportunity_not_physical_pixel"
                            or c.get("sessionDate") != session_date or c.get("signalKey") != key
                            or c.get("engineGeneration") != generation
                            or type(c.get("stateRevision")) is not int or c["stateRevision"] < revision
                            or c.get("entryCountsVisible") is not True
                            or any(type(c.get(name)) is not int or c[name] != quantities[source]
                                for name, source in (("entryRequestedShares", "entry_requested_shares"),
                                                     ("entryFilledShares", "entry_filled_shares"),
                                                     ("entryUnfilledShares", "entry_unfilled_shares")))
                            or type(received) is not int or type(painted) is not int
                            or not isinstance(clock, dict) or clock.get("wallUnixMs") != received
                            or not committed.timestamp() * 1000 <= painted <= received <= observed_at.timestamp() * 1000
                            or finished is None or received > finished.timestamp() * 1000):
                        continue
                    matches.append((received, committed, revision, quantities, c, painted))
            except (KeyError, TypeError, ValueError, OverflowError):
                continue
        if not matches:
            modes[market] = {"state": "no_matching_visible_full_target_evidence"}
            continue
        received, committed, revision, quantities, c, painted = min(matches, key=lambda value: value[0])
        modes[market] = {"state": "observed", "public_signal_key": key,
            "target_state": "filled" if quantities["all_target_complete"] else "no_execution_required",
            "target_committed_at": committed.isoformat(), "target_state_revision": revision,
            "displayed_state_revision": c["stateRevision"], "browser_received_at_unix_ms": received,
            "browser_received_from_open_ms": round(received - gate_ms, 3),
            "browser_painted_from_open_ms": round(painted - gate_ms, 3),
            "requested_shares": quantities["entry_requested_shares"],
            "filled_shares": quantities["entry_filled_shares"],
            "unfilled_shares": quantities["entry_unfilled_shares"]}
    expected_count = publication.get("expected_mode_count")
    complete = bool(modes and type(expected_count) is int and len(modes) == expected_count
                    and all(row["state"] == "observed" for row in modes.values()))
    latest = max((row["browser_received_at_unix_ms"] for row in modes.values()
                  if row["state"] == "observed"), default=None)
    clock = _browser_clock_stability(events, gate_ms, latest) if latest is not None else {
        "stable": False, "reason": "no_visible_full_target_evidence"}
    # Diagnose the opening clock independently of successful fills and paints.
    # Otherwise a missing execution/DOM match hides a clock discontinuity at
    # exactly the time at which publication timestamps must be compared. This
    # is only same-host wall-vs-monotonic evidence, never UTC/exchange accuracy.
    opening_minute_clock = _browser_clock_stability(events, gate_ms, gate_ms + 60_000)
    doc_rows = [r for r in events if isinstance(r, dict) and r.get("contract") == "public_opening_same_document_v1"]
    same_doc = bool(launch_valid and len(doc_rows)==2 and [r.get("phase") for r in doc_rows]==["armed","finished"]
        and all(r.get("samePublicUrl") is True and type(r.get("topDocumentChanges")) is int
                and r["topDocumentChanges"]==0 and type(r.get("wallUnixMs")) is int for r in doc_rows)
        and isinstance(doc_rows[0].get("documentId"),str) and bool(doc_rows[0]["documentId"])
        and doc_rows[0]["documentId"]==doc_rows[1].get("documentId")
        and started.timestamp()*1000<=doc_rows[0]["wallUnixMs"]<gate_ms<=doc_rows[1]["wallUnixMs"]<=finished.timestamp()*1000
        and (latest is None or latest<=doc_rows[1]["wallUnixMs"]))
    local_ms = round(latest - gate_ms, 3) if complete and latest is not None else None
    from scripts.tw_public_observed_release import opening_cdp_release
    release = opening_cdp_release(launch, events, doc_rows[0].get("documentId") if same_doc else None)
    local_pass = local_ms <= 1000 if launch_valid and complete and clock["stable"] else None
    return {"contract": "native_open_to_all_first_signal_paper_target_and_public_paint_v1",
        "state": "observed" if launch_valid and complete and clock["stable"] else "unverified",
        "session_date": session_date, "scheduled_public_browser_launch_valid": launch_valid,
        "expected_mode_count": expected_count, "observed_mode_count": sum(row["state"] == "observed" for row in modes.values()),
        "all_modes_received_from_open_upper_bound_ms": local_ms,
        "under_one_second_on_local_host_clock": local_pass,
        "strict_exchange_clock_one_second_proven": None,
        "clock": clock, "opening_minute_clock": opening_minute_clock,
        "modes": modes, "simulation_only": True, "broker_fill_claim": False,
        "same_document_from_before_open": same_doc,
        "public_release_readback": release,
        "boundary": "original_first_signal_and_paper_target_to_public_foreground_double_raf_not_broker_fill_or_physical_pixel; UTC/exchange offset unverified"}


def _scheduled_browser_observation(session_date: str, publication: dict, execution_samples: list,
                                   *, observed_at: datetime, browser_root: Path) -> dict:
    """Read the earliest scheduled observer, without replacing failed evidence."""
    paths = sorted((browser_root / session_date).glob("*.json.launch.json"))
    starts = sorted((browser_root / session_date).glob("*.json.start.json"))
    candidates = sorted({str(path).removesuffix(".launch.json") for path in paths}
                        | {str(path).removesuffix(".start.json") for path in starts})
    if not candidates:
        return {"state": "awaiting_or_missing_scheduled_browser_receipt",
                "strict_exchange_clock_one_second_proven": None}
    launcher_path = Path(candidates[0] + ".launch.json")
    if not launcher_path.exists():
        start_path = Path(candidates[0] + ".start.json")
        try:
            body = start_path.read_bytes()
            start = json.loads(body)
            if not isinstance(start, dict):
                raise ValueError("invalid original browser start object")
            arm = start.get("scheduled_observation") or {}
            if not isinstance(arm, dict):
                raise ValueError("invalid original browser arm object")
            started = datetime.fromisoformat(start["started_at_utc"])
            if (start.get("contract") != "owned_native_dashboard_browser_probe_v1"
                    or start.get("status") != "starting" or arm.get("state") != "armed"
                    or arm.get("session_date") != session_date
                    or started.tzinfo is None or started > observed_at):
                raise ValueError("invalid original browser start")
            return {"state": "scheduled_browser_in_progress", "started_at_utc": start["started_at_utc"],
                "start_receipt": str(start_path), "start_sha256": hashlib.sha256(body).hexdigest(),
                "candidate_launch_count": len(candidates), "selection": "earliest_scheduled_receipt",
                "strict_exchange_clock_one_second_proven": None}
        except (OSError, KeyError, TypeError, ValueError) as exc:
            return {"state": "invalid_browser_evidence", "error_type": type(exc).__name__,
                    "launch": str(start_path), "strict_exchange_clock_one_second_proven": None}
    updates_path = Path(str(launcher_path).removesuffix(".launch.json") + ".updates.jsonl")
    try:
        launch_bytes = launcher_path.read_bytes()
        if updates_path.stat().st_size > 32 * 1024 * 1024:
            raise ValueError("browser update evidence exceeds limit")
        updates_bytes = updates_path.read_bytes()
        launch = json.loads(launch_bytes)
        events = [json.loads(line) for line in updates_bytes.splitlines() if line.strip()]
        if not isinstance(launch, dict):
            raise ValueError("invalid launch receipt")
        result = opening_browser_end_to_end(session_date, publication, execution_samples,
                                            launch, events, observed_at=observed_at)
        result["sources"] = {"launch": str(launcher_path),
            "launch_sha256": hashlib.sha256(launch_bytes).hexdigest(),
            "updates": str(updates_path), "updates_sha256": hashlib.sha256(updates_bytes).hexdigest(),
            "candidate_launch_count": len(candidates), "selection": "earliest_scheduled_receipt"}
        return result
    except (OSError, TypeError, ValueError, json.JSONDecodeError) as exc:
        return {"state": "invalid_browser_evidence", "error_type": type(exc).__name__,
                "launch": str(launcher_path), "strict_exchange_clock_one_second_proven": None}


def deadline_assessment(report: dict, target_ms: int, *, attempts: dict) -> dict:
    """Evaluate real event clocks AS OF the deadline, never replay event time."""
    from stockagent.live.opening_execution_latency import opening_execution_slo

    gate = datetime.fromisoformat(report["session_date"] + "T09:00:00+08:00")
    deadline = gate + timedelta(milliseconds=target_ms)
    # The observer may scan well after this deadline. Re-evaluate ORIGINAL
    # publication facts at its cutoff instead of embedding the later summary
    # (which could include a 09:00:20 signal in the 11-second assessment).
    publication = opening_publication_slo(report["session_date"], attempts,
        report["expected_markets"], observed_at=deadline)
    execution = opening_execution_slo(report["session_date"], publication,
        report["engine_modes"], report["execution_samples"],
        observed_at=deadline)
    pub_pass = next(row["passed"] for row in publication["stages"] if row["target_ms"] == target_ms)
    fill_pass = next(row["passed"] for row in execution["stages"] if row["target_ms"] == target_ms)
    trustworthy = not report["evidence_errors"] and report["scope_matches_preopen"]
    source = next((row for row in report.get("source_coverage_milestones", {}).get("milestones", [])
                   if row["after_open_ms"] == target_ms), None)
    return {"contract": "daily_opening_original_clock_deadline_v1",
        "session_date": report["session_date"], "target_ms": target_ms,
        "observed_at": report["observed_at"], "expected_markets": report["expected_markets"],
        "observation_started_at": report.get("observation_started_at", report["observed_at"]),
        "deadline_at": (gate + timedelta(milliseconds=target_ms)).isoformat(),
        "evidence_clock_basis": "retrospective_read_original_events_bounded_by_deadline_v1",
        "current_mode_snapshot_observed_at": report.get("current_mode_snapshot_observed_at"),
        "scope_matches_preopen": report["scope_matches_preopen"],
        "passed": bool(trustworthy and pub_pass and fill_pass),
        "state": "passed" if trustworthy and pub_pass and fill_pass else "missed_or_unverified",
        "evidence_errors": report["evidence_errors"],
        "journal_evidence": report.get("journal_evidence"),
        "publication": publication, "execution": execution, "source_at_deadline": source,
        "simulation_only": True, "broker_fill_claim": False,
        "measurement_boundary": "native_durable_publication_and_full_paper_targets_not_replay_or_hot_probe"}


def postclose_symbol_forensics(*, receipt_bytes: bytes, journal: Path, output_root: Path,
                              observed_at: datetime) -> dict:
    """Retain the first postclose full-axis diagnosis once, off the hot path.

    Later calls link this historical assessment, not a claim about a newer
    source generation. The manual symbol audit can compare any later receipt.
    """
    from scripts.audit_tw_opening_symbol_status import classify_retained_symbols, journal_symbol_timeline
    from stockagent.data.tw_current_trading_universe import load_recorded_universe

    receipt = json.loads(receipt_bytes)
    session = receipt["session_date"]
    gate = datetime.fromisoformat(session + "T13:35:00+08:00")
    if (observed_at.tzinfo is None or observed_at < gate
            or observed_at.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat() != session):
        raise ValueError("full symbol forensics is postclose only")
    path = output_root / "first_postclose_symbols.json"
    if not path.exists():
        universe = load_recorded_universe(session,
            expected_fingerprint=receipt.get("official_trading_universe", {}).get("fingerprint", ""))
        result = classify_retained_symbols(receipt, universe)
        result.update(observed_at=observed_at.isoformat(),
            source_sha256=hashlib.sha256(receipt_bytes).hexdigest(),
            journal_timeline=journal_symbol_timeline(journal, receipt, universe),
            provider_requests_enabled=False, ledger_modified=False)
        _atomic_json(path, result)
    retained_bytes = path.read_bytes()
    retained = json.loads(retained_bytes)
    if (retained.get("session_date") != session
            or retained.get("contract") != "opening_symbol_membership_and_source_evidence_v1"):
        raise ValueError("invalid retained postclose symbol assessment")
    return {"path": str(path), "sha256": hashlib.sha256(retained_bytes).hexdigest(),
        "observed_at": retained["observed_at"], "source_captured_at": retained["source_captured_at"],
        "state": retained["state"] if retained.get("state", "observed") != "observed"
            else retained["journal_timeline"]["state"],
        "journal_state": retained["journal_timeline"]["state"],
        "requested_count": retained["journal_timeline"]["requested_count"],
        "boundary": "first_postclose_historical_diagnosis_not_latest_source_state_or_trading_gate"}


def _daily_coverage_summary(report: dict, detail_path: Path) -> dict:
    """Small read model of the same observation, not another source probe."""
    source = report.get("source_coverage_milestones") or {}
    providers = (source.get("provider_latency") or {}).get("providers") or {}
    keys = ("scope_evidence", "request_job_count", "response_job_count", "failed_jobs",
            "first_request_ms", "first_valid_open_ms", "valid_open_count",
            "observed_no_print_count", "unknown_count", "thresholds")
    return {
        "contract": "daily_opening_provider_coverage_summary_v1",
        "session_date": report["session_date"],
        "observed_at": report["observed_at"],
        "observation_started_at": report["observation_started_at"],
        "daily_state": report["state"],
        "expected_markets": report["expected_markets"],
        "scope_matches_preopen": report["scope_matches_preopen"],
        "source_state": source.get("state", "not_observed"),
        "journal_evidence": report.get("journal_evidence"),
        "requested_count": source.get("requested_count"),
        "malformed_lines": source.get("malformed_lines"),
        "journal_prefix": source.get("journal_prefix"),
        "failed_or_degraded_jobs": source.get("failed_or_degraded_jobs"),
        "combined_session_percent_completion": source.get("combined_session_percent_completion"),
        "providers": {name: {key: row.get(key) for key in keys}
                      for name, row in providers.items()},
        "stock_futures_opening": report.get("stock_futures_opening"),
        "native_opening_registration": report.get("native_opening_registration"),
        "physical_http_by_phase": {phase: {name: group["physical_http_summary"]
            for name, group in groups.items() if "physical_http_summary" in group}
            for phase, groups in (source.get("provider_phase_latency") or {}).get("phases", {}).items()},
        "evidence_errors": report["evidence_errors"],
        "detailed_report": str(detail_path),
        "consistency": "same_observed_at_as_detailed_report_verify_before_joining_v1",
        "boundary": "source_observations_not_verified_reference_prices_or_executions",
    }


def daily_audit(*, session_date: str, state_dir: Path, markets_dir: Path, output_root: Path,
                observed_at: datetime | None = None) -> dict:
    """Independent read-only observer; no Discord/Torch/provider initialization.

    Preopen freezes the current configured mode roster. Later observations
    cannot silently reduce it, erase a missed deadline, or turn late repair
    into live success. The timer also runs after close and after a late boot.
    """
    from stockagent.live.market_config import load_market_configs
    from stockagent.live.market_status import verified_tw_stock_session_day

    now = observed_at or datetime.now(ZoneInfo("Asia/Taipei"))
    if now.tzinfo is None or now.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat() != session_date:
        raise ValueError("daily observer requires the actual current Taipei date/clock")
    root = output_root / session_date
    root.mkdir(parents=True, exist_ok=True)
    configs = load_market_configs(markets_dir)
    overrides_path = ROOT / "artifacts/discord_bot/state.json"
    errors = []
    try:
        overrides = json.loads(overrides_path.read_text())["markets"] if overrides_path.exists() else {}
        if not isinstance(overrides, dict):
            raise ValueError("invalid market overrides")
    except (OSError, KeyError, TypeError, ValueError) as exc:
        overrides = {}
        errors.append("market_overrides_" + type(exc).__name__)
    for name in configs:
        if name in overrides and not isinstance(overrides[name], dict):
            errors.append("invalid_market_override:" + name)
            overrides[name] = {}
    enabled = sorted(name for name, cfg in configs.items() if cfg.day_trade_simulation_enabled
        and overrides.get(name, {}).get("enabled", cfg.enabled))
    if not enabled:
        raise ValueError("daily observer requires a nonempty configured mode roster")
    calendars = {name: verified_tw_stock_session_day(now.date(), configs[name].holidays,
        parquet_root=Path(configs[name].day_trade_rule_data_dir or "data_tw_public")) for name in enabled}
    gate = datetime.fromisoformat(session_date + "T09:00:00+08:00")
    scope = {"contract": "daily_opening_configured_mode_scope_v1", "session_date": session_date,
        "observed_at": now.isoformat(), "markets": enabled, "captured_before_open": now < gate}
    scope_path = root / "scope.json"
    if not scope_path.exists():
        if now < gate and all(row[0] for row in calendars.values()):
            boundaries = {name: _preopen_prefix(state_dir / name, session_date) for name in _DAY_JOURNALS}
            sealed_at = now if observed_at is not None else datetime.now(ZoneInfo("Asia/Taipei"))
            if now <= sealed_at < gate:
                scope.update(journal_boundaries=boundaries, journals_armed_at=sealed_at.isoformat())
            else:
                scope["captured_before_open"] = False
        _atomic_json(scope_path, scope)
    try:
        frozen_scope = json.loads(scope_path.read_text())
        markets = frozen_scope["markets"]
        if (not isinstance(markets, list) or not markets
                or any(not isinstance(name, str) or not name for name in markets)
                or len(set(markets)) != len(markets)):
            raise ValueError("invalid frozen mode roster")
    except (OSError, KeyError, TypeError, ValueError) as exc:
        # Preserve the corrupt original for diagnosis. This observation uses
        # the full CURRENT scope but cannot acquire a preopen attestation.
        errors.append("preopen_scope_" + type(exc).__name__)
        frozen_scope = {"markets": enabled, "captured_before_open": False}
    expected = frozen_scope["markets"]
    try:
        captured = datetime.fromisoformat(frozen_scope["observed_at"])
        preopen_clock_valid = (captured.tzinfo is not None and captured < gate
            and captured.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat() == session_date)
    except (KeyError, TypeError, ValueError):
        preopen_clock_valid = False
    boundaries = {}
    if "journal_boundaries" in frozen_scope:
        try:
            arm = datetime.fromisoformat(frozen_scope["journals_armed_at"])
            if (not preopen_clock_valid or frozen_scope.get("captured_before_open") is not True
                    or frozen_scope.get("contract") != scope["contract"]
                    or frozen_scope.get("session_date") != session_date or arm.tzinfo is None or not captured <= arm < gate
                    or not isinstance(frozen_scope["journal_boundaries"], dict)
                    or set(frozen_scope["journal_boundaries"]) != set(_DAY_JOURNALS)):
                raise ValueError("invalid preopen journal scope")
            boundaries = frozen_scope["journal_boundaries"]
            for name, stamp in boundaries.items():
                if (not isinstance(stamp, dict) or stamp.get("contract") != _PREFIX_CONTRACT
                        or stamp.get("journal") != name or stamp.get("session_date") != session_date
                        or stamp.get("state") not in {"sealed", "absent_at_arm"}
                        or (stamp.get("state") == "sealed" and stamp.get("nonprior_session_rows_at_arm") != 0)):
                    errors.append("preopen_journal_unverified:" + name)
        except (KeyError, TypeError, ValueError):
            errors.append("preopen_journal_clock_or_scope_unverified")
    report = {"schema_version": 1, "session_date": session_date, "observed_at": now.isoformat(),
        "observation_started_at": now.isoformat(),
        "contract": "daily_native_opening_latency_audit_v1", "expected_markets": expected,
        "scope_matches_preopen": bool(frozen_scope.get("captured_before_open") is True and preopen_clock_valid
            and frozen_scope.get("contract") == scope["contract"]
            and frozen_scope.get("session_date") == session_date and expected == enabled),
        "scope_receipt": str(scope_path), "calendars": calendars, "evidence_errors": errors,
        "simulation_only": True, "provider_requests": 0, "signal_published": False,
        "ledger_modified": False, "service_restarts": False, "broker_fill_claim": False}
    from stockagent.live.tw_day_trade_futures_preview import opening_coverage_summary
    report["stock_futures_opening"] = opening_coverage_summary(
        state_dir, session=now.astimezone(ZoneInfo("Asia/Taipei")).date(), observed=now)
    # Keep the real owner's preparation evidence before the next day/restart
    # overwrites its latest status. This is context, not a substitute for the
    # original publication/fill clocks or an additional historical SLO gate.
    try:
        owner = json.loads((ROOT / "artifacts/discord_bot/service_status.json").read_text())
        updated = datetime.fromisoformat(owner["updated_at"])
        if updated.tzinfo is None:
            raise ValueError("owner clock has no timezone")
        warm = owner.get("startup_inference_warmup") or {}
        owner_read_at = datetime.now(ZoneInfo("Asia/Taipei")) if observed_at is None else now
        report["owner_context"] = {"state": "observed", "updated_at": owner["updated_at"],
            "observed_at": owner_read_at.isoformat(),
            "age_seconds": round((owner_read_at - updated).total_seconds(), 3), "run_id": owner["run_id"],
            "discord_connected": owner.get("discord_connected"), "core_health": owner.get("core_health"),
            # A sampled last heartbeat ACK RTT is advisory and its ACK age is
            # unknown; it must never be substituted for actual opening SLOs.
            "discord_gateway": owner.get("discord_gateway"),
            "cuda_allocator": _cuda_allocator_observation(owner.get("cuda_allocator")),
            "live_implementation_admission": owner.get("live_implementation_admission"),
            "startup_inference_warmup": warm,
            "same_owner_resident_warmup_declared": bool(warm.get("run_id") == owner["run_id"]
                and warm.get("status") == "ready" and warm.get("model_cache_resident_ready") is True
                and warm.get("ready_count") == warm.get("market_count") == len(expected)
                and {row["market"] for row in warm.get("markets", []) if row.get("status") == "ready"} == set(expected))}
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
        report["owner_context"] = {"state": "unavailable", "error_type": type(exc).__name__}
    # A closed calendar is not a failed trading-day opening. Unknown evidence
    # is still visible and may not suppress a future missed deadline.
    if not all(row[0] for row in calendars.values()):
        report["state"] = "calendar_closed_or_unverified"
    elif now < gate:
        report["state"] = "armed" if report["scope_matches_preopen"] and not errors else "scope_unverified"
    else:
        revision_rows = []
        journals = report["journal_evidence"] = {k: {} for k in _DAY_JOURNALS}
        previous = _last_journal_proofs(root, session_date)
        attempts_path, execution_path = _DAY_JOURNALS
        attempts, malformed = _attempt_rows(_daily_journal_lines(state_dir / attempts_path,
            boundaries.get(attempts_path), session_date, journals[attempts_path], previous.get(attempts_path)),
            session_date, revision_rows)
        if malformed:
            errors.append(f"malformed_attempt_rows:{malformed}")
        try:
            native = json.loads((state_dir / "status.json").read_text())
            report["current_mode_snapshot_observed_at"] = (
                datetime.now(ZoneInfo("Asia/Taipei")) if observed_at is None else now
            ).isoformat()
            report["engine_modes"] = native["modes"]
            if not isinstance(report["engine_modes"], dict):
                raise ValueError("invalid engine modes")
            report["execution_samples"] = []
            for line in _daily_journal_lines(state_dir / execution_path, boundaries.get(execution_path),
                                            session_date, journals[execution_path], previous.get(execution_path)):
                try:
                    if _journal_session(line) == session_date:
                        report["execution_samples"].append(json.loads(line))
                except (TypeError, ValueError):
                    errors.append("malformed_execution_row")
        except (OSError, KeyError, TypeError, ValueError) as exc:
            errors.append("engine_evidence_" + type(exc).__name__)
            report.setdefault("engine_modes", {})
            report.setdefault("execution_samples", [])
        for name, journal in journals.items():
            if journal.get("state") != "read":
                errors.append(f"journal_evidence:{name}:{journal.get('reason', 'not_observed')}")
                if name == attempts_path:
                    attempts, revision_rows = {}, []
                else:
                    report["execution_samples"] = []
        snapshot_root = Path(os.getenv("STOCKAGENT_TW_OPENING_SNAPSHOT_ROOT") or "artifacts/live/tw_opening_snapshots")
        receipt_path = snapshot_root / (session_date + ".json")
        try:
            receipt_bytes = receipt_path.read_bytes()
            receipt = json.loads(receipt_bytes)
            report["source_coverage_milestones"] = opening_coverage_milestones(
                receipt_path.with_suffix(".acquisition.jsonl"), session_date, receipt["requested_symbols"])
            report["source_coverage_milestones"]["universe_receipt_sha256"] = hashlib.sha256(receipt_bytes).hexdigest()
            if now >= gate + timedelta(hours=4, minutes=35):
                try:
                    report["postclose_symbol_forensics"] = postclose_symbol_forensics(
                        receipt_bytes=receipt_bytes, journal=receipt_path.with_suffix(".acquisition.jsonl"),
                        output_root=root, observed_at=now)
                except (OSError, KeyError, TypeError, ValueError) as exc:
                    report["postclose_symbol_forensics"] = {"state": "unavailable", "error_type": type(exc).__name__}
        except (OSError, KeyError, TypeError, ValueError) as exc:
            report["source_coverage_milestones"] = {"state": "unavailable", "error_type": type(exc).__name__}
        # Large append-only journals may take tens of seconds to read. The
        # invocation clock is not the completion/observation clock and later
        # records read during the scan must not be backdated to its start.
        evidence_completed = datetime.now(ZoneInfo("Asia/Taipei")) if observed_at is None else now
        report["observed_at"] = evidence_completed.isoformat()
        report["opening_publication_slo"] = opening_publication_slo(
            session_date, attempts, expected, observed_at=evidence_completed)
        report["native_opening_registration"] = native_opening_registration(
            session_date, report["opening_publication_slo"], report["engine_modes"],
            report["execution_samples"], observed_at=evidence_completed)
        report["browser_end_to_end"] = _scheduled_browser_observation(
            session_date, report["opening_publication_slo"], report["execution_samples"],
            observed_at=evidence_completed, browser_root=ROOT / "artifacts/operations/tw_opening_browser")
        report["progressive_revision_timings"] = opening_revision_timings(
            session_date, revision_rows, expected, observed_at=evidence_completed)
        report["mode_timings"] = {market: {"attempt_count": stats["attempt_count"],
            "failed_count": stats["failed_count"],
            "first_failure": {key: stats["first"].get(key) for key in ("error_type", "failure_stage", "recorded_at")},
            "ready": [{key: row.get(key) for key in ("run_id", "signal_id", "signal_ready_at", "artifact_published_at",
                "model_admission_at_request", "model_admission_priority",
                "prefetch_age_at_model_admission_ms", "prefetch_cache_only_refresh_ms",
                "stages", "input_preparation_stages_ms", "post_inference_format_steps_ms",
                "post_inference_format_steps_contract", "price_receipt_timing",
                "cuda_forward_stages", "dense_input_transport", "factorized_input_transport")}
                for row in stats["ready"]]}
            for market, stats in attempts.items()}
        report["deadlines"] = [deadline_assessment(report, target, attempts=attempts)
            for target in (1000, 5000, 10000, 11000, 20000, 30000)
            if evidence_completed >= gate + timedelta(milliseconds=target)]
        for deadline in report["deadlines"]:
            path = root / f"first_assessment_{deadline['target_ms']}ms.json"
            if not path.exists():
                _atomic_json(path, deadline)
        report["state"] = next((row["state"] for row in report["deadlines"] if row["target_ms"] == 11000), "observing")
        # Progress rows stay in the existing executor journal, not duplicated
        # into every durable observer snapshot.
        del report["execution_samples"], report["engine_modes"]
    detail_path = root / "latest.json"
    _atomic_json(detail_path, report)
    # Consumers interested in 0–100% coverage should not need to read all
    # individual provider job timings. Retain those in the full report/journal.
    _atomic_json(root / "coverage_summary.json", _daily_coverage_summary(report, detail_path))
    with (output_root / "daily.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({key: report[key] for key in ("session_date", "observed_at", "state", "expected_markets")}) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-date", default=datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat())
    parser.add_argument("--output", type=Path)
    parser.add_argument("--daily", action="store_true", help="Independent native journal observer: no Discord/Torch, inference, providers, orders or restarts")
    parser.add_argument("--infer", action="store_true")
    parser.add_argument("--runtime", action="store_true", help="Attach current owners, Gateway, execution and source-repair receipts; no mutations")
    parser.add_argument("--ledger-fingerprints", action="store_true", help="Explicit deep reload audit with --runtime: stream-hash large immutable ledgers; normal health reads do not scan them")
    parser.add_argument("--rounds", type=int, default=2)
    args = parser.parse_args()
    if args.daily:
        if args.infer or args.runtime or args.ledger_fingerprints:
            parser.error("daily observer is strictly journal-only")
        from dotenv import load_dotenv
        load_dotenv(ROOT / "services/discord_bot/.env", override=False)
        state_dir = Path(os.getenv("TW_DAY_TRADE_STATE_DIR") or "artifacts/live/tw_day_trade_simulation")
        output_root = args.output or state_dir / "opening_audits"
        output_root.mkdir(parents=True, exist_ok=True)
        with (output_root / ".observer.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            report = daily_audit(session_date=args.session_date, state_dir=state_dir,
                markets_dir=Path(os.getenv("STOCKAGENT_MARKETS_DIR") or "services/discord_bot/markets"), output_root=output_root)
        print(json.dumps({key: report[key] for key in ("session_date", "state", "expected_markets", "provider_requests", "ledger_modified")}))
        return 0
    if args.output is None:
        parser.error("--output is required outside --daily")
    from services.discord_bot import bot
    from stockagent.live import signal_engine
    if args.ledger_fingerprints and not args.runtime:
        parser.error("--ledger-fingerprints requires --runtime")
    if not 1 <= args.rounds <= 10:
        parser.error("rounds must be 1..10")
    if args.infer and args.session_date != datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat():
        parser.error("receipt-only inference cannot backdate current observations")
    if args.infer and not (datetime.now(ZoneInfo("Asia/Taipei")).hour >= 9):
        parser.error("receipt-only current-open inference cannot run before 09:00")
    report = {"schema_version": 1, "session_date": args.session_date,
              "observed_at": datetime.now(ZoneInfo("Asia/Taipei")).isoformat(),
              "simulation_only": True, "ledger_modified": False, "signal_published": False,
              "orders_submitted": False, "real_opening_attempts": {}, "receipt_only_model_probes": []}
    report["code_sha256"] = {str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in (Path(__file__), ROOT / "services/discord_bot/bot.py", ROOT / "stockagent/live/quote_provider.py",
                     ROOT / "stockagent/live/signal_engine.py", ROOT / "stockagent/live/opening_price_acquisition.py",
                     ROOT / "stockagent/live/tw_day_trade_simulation.py", ROOT / "stockagent/live/opening_execution_latency.py",
                     ROOT / "scripts/run_tw_day_trade_simulation.py")}
    report["code_identity_scope"] = "audit_current_disk_not_loaded_owner_attestation"
    path = bot._opening_signal_latency_path()
    revision_rows = []
    report["real_opening_attempts"], report["malformed_attempt_rows"] = read_attempts(
        path, args.session_date, revision_rows=revision_rows)
    report["malformed_attempt_boundary"] = "unscoped_full_retained_journal_not_attributed_to_selected_session"
    report["revision_event_count"] = len(revision_rows)
    configured_modes = [cfg for cfg in bot._market_configs().values()
        if cfg.day_trade_simulation_enabled and bot._market_enabled(cfg)]
    expected_markets = sorted(cfg.market for cfg in configured_modes)
    report["session_applicability"] = opening_session_context(configured_modes, args.session_date)
    if args.infer and report["session_applicability"]["native_opening_latency_sample_eligible"] is not True:
        parser.error("current-open inference requires a verified scheduled session, not a closed or unknown calendar")
    report["opening_publication_slo"] = opening_publication_slo(
        args.session_date, report["real_opening_attempts"], expected_markets,
    )
    report["opening_publication_slo"]["scope_basis"] = "current_enabled_mode_roster_not_historical_deployment_proof"
    _atomic_json(args.output, report)
    from stockagent.live import quote_provider as quotes
    receipt_path = quotes._tw_mis_opening_receipt_path(args.session_date)
    try:
        opening_receipt = json.loads(receipt_path.read_text())
        report["source_coverage_milestones"] = opening_coverage_milestones(
            receipt_path.with_suffix(".acquisition.jsonl"), args.session_date,
            opening_receipt["requested_symbols"])
        report["source_coverage_milestones"]["universe_receipt_sha256"] = hashlib.sha256(receipt_path.read_bytes()).hexdigest()
        report["source_coverage_milestones"]["official_scope_observed_at"] = opening_receipt.get("official_trading_universe", {}).get("observed_at_taipei")
    except (OSError, KeyError, TypeError, ValueError) as exc:
        report["source_coverage_milestones"] = {"state": "unavailable", "error_type": type(exc).__name__}
    _atomic_json(args.output, report)
    if args.runtime:
        runtime = {"observed_at": datetime.now(ZoneInfo("Asia/Taipei")).isoformat(),
                   "service_restart_performed": False, "broker_orders_submitted": False}
        clock_started = time.perf_counter()
        recovered = bot._recover_opening_first_observations(args.session_date)
        runtime["first_scheduler_observation_recovery_ms"] = round((time.perf_counter() - clock_started) * 1000, 3)
        runtime["first_scheduler_observations"] = {key: value.isoformat(timespec="microseconds") for key, value in recovered.items()}
        runtime["scheduler_clock_contract"] = "session_first_observation_across_owner_restarts_v1"
        runtime["ledger_fingerprints"] = {}
        runtime["ledger_fingerprints_performed"] = args.ledger_fingerprints
        for name in (("fills.jsonl", "orders.jsonl", "signals.jsonl") if args.ledger_fingerprints else ()):
            path = bot._day_trade_state_dir() / name
            try:
                before = path.stat()
                digest = hashlib.sha256()
                with path.open("rb") as handle:
                    for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                        digest.update(chunk)
                after = path.stat()
                unchanged = (before.st_ino, before.st_size, before.st_mtime_ns) == (after.st_ino, after.st_size, after.st_mtime_ns)
                runtime["ledger_fingerprints"][name] = {"state": "observed" if unchanged else "concurrent_change",
                    "bytes": after.st_size, "sha256": digest.hexdigest() if unchanged else None}
            except OSError as exc:
                runtime["ledger_fingerprints"][name] = {"state": "unavailable", "error_type": type(exc).__name__}
        for name, path in {
            "engine": bot._day_trade_state_dir() / "status.json",
            "discord": bot._discord_service_status_path(),
            "source_repair": bot._day_trade_state_dir() / "opening_source_repair.json",
        }.items():
            try:
                runtime[name] = json.loads(path.read_text())
            except (OSError, ValueError) as exc:
                runtime[name] = {"status": "unavailable", "error_type": type(exc).__name__}
        owner = subprocess.run(["systemctl", "show",
            "stockagent-discord-bot.service", "stockagent-tw-day-trade-simulation.service",
            "-p", "Id", "-p", "ActiveState", "-p", "SubState", "-p", "InvocationID",
            "-p", "MainPID", "-p", "ActiveEnterTimestamp", "-p", "NRestarts"],
            capture_output=True, text=True, timeout=10, check=True)
        runtime["service_owners"] = [dict(line.split("=", 1) for line in block.splitlines()
             if "=" in line) for block in owner.stdout.strip().split("\n\n")]
        runtime["current_session_signal_ready"] = {
            market: bool(stats["ready"]) for market, stats in report["real_opening_attempts"].items()}
        runtime["current_session_engine_registered"] = {
            market: mode.get("session_date") == args.session_date
            for market, mode in (runtime.get("engine", {}).get("modes") or {}).items()}
        # Reuse the dashboard's canonical executor-clock projection. A replay
        # fill's 09:01 economic timestamp is never a real registration clock.
        from stockagent.live.tw_day_trade_dashboard import _tail, _opening_signal_latency_summary
        execution_summary = _opening_signal_latency_summary(
            [*(row for stats in report["real_opening_attempts"].values() for row in stats["ready"]),
             *_tail(bot._day_trade_state_dir() / "latency.jsonl", 2000)],
            expected_markets=expected_markets, session_date=args.session_date,
        )
        runtime["paper_ledger_registration"] = {
            "measurement_boundary": "09:00_gate_to_real_paper_ledger_registration_not_full_target_fill_or_broker_fill",
            "read_scope": "canonical_executor_projection_last_2000_retained_rows",
            **{key: execution_summary.get(key) for key in (
                "session_date", "ledger_complete", "ledger_observed_mode_count",
                "ledger_missing_markets", "first_ledger_ms", "final_ledger_ms",
            )},
            "modes": [{key: row.get(key) for key in (
                "market", "signal_id", "consumer_detected_at", "ledger_persisted_at",
                "ledger_from_0900_ms", "ready_to_ledger_ms", "stages", "bottleneck_stage",
            )} for row in execution_summary.get("modes", ())],
        }
        from stockagent.live.opening_execution_latency import opening_execution_slo
        execution_path = bot._day_trade_state_dir() / "execution_latency.jsonl"
        report["opening_execution_slo"] = opening_execution_slo(
            args.session_date, report["opening_publication_slo"],
            runtime.get("engine", {}).get("modes") or {}, _tail(execution_path, 5000),
            observed_at=datetime.now(ZoneInfo("Asia/Taipei")),
        )
        report["opening_execution_slo"].update(
            source_path=str(execution_path), read_scope="last_5000_progress_rows_missing_clocks_never_assumed_complete",
            scope_basis="current_enabled_mode_roster_not_historical_deployment_proof",
        )
        runtime["opening_slo_success_claim"] = False
        report["runtime_verification"] = runtime
        _atomic_json(args.output, report)
    if not args.infer:
        return 0

    def receipt_only(symbols, fallback, *, parquet_root, fetch_mis):
        return fetch_mis(allow_network=False), True

    with patch.object(signal_engine, "_fetch_tw_opening_source", receipt_only):
        for round_id in range(1, args.rounds + 1):
            for original in bot._market_configs().values():
                if not original.day_trade_simulation_enabled or not bot._market_enabled(original):
                    continue
                cfg = bot._effective_market_config(original)
                checkpoint_sha = hashlib.sha256(Path(cfg.checkpoint_path).read_bytes()).hexdigest()
                started = time.perf_counter()
                timing = {}
                item = {"round": round_id, "market": cfg.market,
                        "measurement_boundary": "current_session_receipt_only_no_network_no_publication",
                        "checkpoint_sha256": checkpoint_sha,
                        "live_opening_slo_claim": False}
                try:
                    result = signal_engine.generate_live_signal(**cfg.signal_kwargs(
                        price_source="tw", write=False, publish_latest=False,
                        ensure_previous_signal=False, previous_signal_backfill_limit=0,
                        defer_rich_artifacts=True, _timing_sink=timing))
                    item.update(status="ready", summary=result.summary,
                                missing_model_targets=[
                                    {k: r.get(k) for k in ("symbol", "model_weight", "target_weight", "open_price", "opening_price_wait_reason")}
                                    for r in result.weights_rows if r.get("opening_price_wait_reason")])
                except Exception as exc:
                    item.update(status="failed", error_type=type(exc).__name__, error=str(exc), timing=timing)
                item["elapsed_ms"] = round((time.perf_counter() - started) * 1000.0, 3)
                report["receipt_only_model_probes"].append(item)
                _atomic_json(args.output, report)
                print(json.dumps({k: v for k, v in item.items() if k not in {"summary", "missing_model_targets", "timing"}}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
