from datetime import datetime, timedelta
import json
from types import SimpleNamespace

import pytest

from scripts.audit_tw_opening_latency import opening_coverage_milestones, opening_publication_slo


def test_native_registration_survives_producer_error_without_rewriting_exact_publication():
    from scripts.audit_tw_opening_latency import native_opening_registration

    session = "2026-11-25"
    start = datetime.fromisoformat(session + "T09:00:00+08:00")
    stamp = lambda seconds: (start + timedelta(seconds=seconds)).isoformat()
    publication = opening_publication_slo(session, {}, ["normal", "waiting", "replay", "missing"])
    current = {m: {"session_date": session, "signal_id": m + "-revision-2",
                   "initial_opening_signal_id": m + "-opening",
                   "initial_opening_publication_proof": {"kind": "pointer_observed_by", "at": stamp(5)},
                   "simulation_replay": m == "replay", "signal_registration_committed": True}
               for m in publication["modes"]}

    def sample(market, seconds, **overrides):
        return {"market": market, "session_date": session, "signal_id": market + "-opening",
                "recorded_at": stamp(seconds), "contract": "state_fsync_then_paper_target_progress_v1",
                "measurement_boundary": "paper_target_quantities_after_state_commit_not_broker_fill",
                "clock_basis": "engine_publication_clock_not_economic_event", "signal_registration_committed": True,
                "simulation_only": True, "production_order_possible": False, "simulation_replay": False,
                "ledger_state_divergence": False, "engine_run_id": "engine", "state_revision": 1,
                "first_fill_observed_this_commit": True, "first_fill_clock_unknown_after_restore": False,
                "entry_filled_shares": 1000, "quantity_contract_valid": True, "live_execution_eligible": True,
                **overrides}

    rows = [sample("normal", 4), sample("normal", 8), sample("normal", 7, first_fill_observed_this_commit=False),
            sample("waiting", 8, live_execution_eligible=False), sample("replay", 8),
            sample("missing", 8, signal_id="missing-revision-2"), sample("missing", 11)]
    result = native_opening_registration(session, publication, current, rows,
                                         observed_at=start + timedelta(seconds=10))
    assert publication["published_mode_count"] == 0
    assert result["registered_mode_count"] == result["registered_without_matching_producer_count"] == 2
    assert result["first_paper_entry_mode_count"] == 1
    assert result["modes"]["normal"]["publication_no_later_than"] == stamp(5)
    assert result["modes"]["normal"]["registration_committed_at"] == stamp(7)
    assert result["modes"]["normal"]["first_paper_entry_committed_at"] == stamp(8)
    assert result["modes"]["waiting"]["first_paper_entry_committed_at"] is None
    assert result["modes"]["replay"]["state"] == result["modes"]["missing"]["state"] == "registration_unverified"


def test_daily_audit_atomic_json_is_compact_without_losing_evidence(tmp_path):
    from scripts.audit_tw_opening_latency import _atomic_json

    path = tmp_path / "daily.json"
    payload = {"來源": ["MIS", {"percent": 100, "elapsed_ms": None}], "valid": False}
    _atomic_json(path, payload)
    encoded = path.read_text(encoding="utf-8")
    assert encoded == json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n"
    assert json.loads(encoded) == payload


def test_emergency_closure_applicability_reuses_configured_holidays_without_reclassifying_prices(tmp_path):
    from scripts.audit_tw_opening_latency import opening_session_context
    from stockagent.live.market_config import LiveMarketConfig

    modes = [LiveMarketConfig(market=name, label=name, config_path="not-loaded.yaml",
        day_trade_rule_data_dir=str(tmp_path), holidays=("2026-10-23",)) for name in ("B", "A")]
    result = opening_session_context(modes, "2026-10-23",
        observed_at=datetime.fromisoformat("2026-10-23T18:20:00+08:00"))
    assert result["state"] == "not_applicable_closed"
    assert result["native_opening_latency_sample_eligible"] is False
    assert result["source_counts_and_original_failures_retained"]
    assert list(result["market_decisions"]) == ["A", "B"]
    assert all(row["status"] == "closed" and row["configured_holiday"]
        for row in result["market_decisions"].values())
    assert "not_historical_loaded_owner_attestation" in result["configuration_basis"]
    assert all(len(row["configuration_projection_sha256"]) == 64 for row in result["market_decisions"].values())


@pytest.mark.parametrize("statuses,state,eligible", [
    (["scheduled_open", "actual_open"], "scheduled_session", True),
    (["unknown", "unknown"], "calendar_unverified_or_mixed", None),
    (["closed", "scheduled_open"], "calendar_unverified_or_mixed", None),
    (["closed", "unknown"], "calendar_unverified_or_mixed", None),
])
def test_session_applicability_never_calls_unknown_or_mixed_a_pass(monkeypatch, statuses, state, eligible):
    from scripts.audit_tw_opening_latency import opening_session_context
    from stockagent.live import market_status
    from stockagent.live.market_config import LiveMarketConfig

    results = iter(statuses)
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda *args, **kwargs:
        market_status.TwStockDayDecision(next(results), "fixture source evidence"))
    modes = [LiveMarketConfig(market=name, label=name, config_path="unused") for name in ("A", "B")]
    result = opening_session_context(modes, "2026-10-23")
    assert result["state"] == state and result["native_opening_latency_sample_eligible"] is eligible
    assert result["scheduled_session_is_actual_trading_proof"] is False
    assert result["broker_fill_claim"] is False


def test_session_applicability_rejects_naive_clock_and_missing_or_duplicate_scope():
    from scripts.audit_tw_opening_latency import opening_session_context
    from stockagent.live.market_config import LiveMarketConfig

    cfg = LiveMarketConfig(market="A", label="A", config_path="unused")
    with pytest.raises(ValueError, match="aware clock"):
        opening_session_context([cfg], "2026-10-23", observed_at=datetime(2026, 10, 23))
    for modes in ([], [cfg, cfg]):
        with pytest.raises(ValueError, match="unique mode scope"):
            opening_session_context(modes, "2026-10-23")


def event(provider, observed_elapsed_ms, observations=(), **overrides):
    start = datetime.fromisoformat("2026-10-13T09:00:00+08:00")
    return {"session_date": "2026-10-13", "provider": provider,
        "observed_at_taipei": (start + timedelta(milliseconds=observed_elapsed_ms)).isoformat(),
        "event": "observations_delta", "observations": list(observations), **overrides}


def write(path, rows):
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n")


def test_daily_audit_keeps_mis_failure_phase_and_unsent_scope_not_private_requests(tmp_path):
    path = tmp_path / "events.jsonl"
    timing = {"mis_failure_phase_counts": {"connect_tls_or_response_headers": 4},
        "mis_dispatch_stopped": True, "mis_dispatch_stop_reason": "consecutive_transport_failures",
        "mis_dispatch_policy": "healthy_parallel_transport_failure_drain_then_probe_v1",
        "mis_deferred_channel_count": 1981, "mis_request_count": 4,
        "mis_http_workers": 4, "mis_requests": [{"private": "must not copy"}]}
    write(path, [event("official_mis", 4200, event="finished", state="failed", transport_timing=timing)])
    result = opening_coverage_milestones(path, "2026-10-13", ["A"])
    kept = result["provider_latency"]["providers"]["official_mis"]["jobs_first_30s"][0]["transport_timing"]
    assert kept["mis_failure_phase_counts"] == {"connect_tls_or_response_headers": 4}
    assert kept["mis_deferred_channel_count"] == 1981 and kept["mis_dispatch_stopped"]
    assert kept["mis_dispatch_stop_reason"] == "consecutive_transport_failures"
    assert kept["mis_dispatch_policy"] == timing["mis_dispatch_policy"]
    assert "mis_requests" not in kept and "must not copy" not in str(result)


def _mis_http_job(requests, source_id="a" * 32):
    return {"stage_timing": {"transport_timing": {
        "mis_source_call_id": source_id, "mis_requests": requests}}}


def _mis_http_request(**overrides):
    return {"source_call_id": "a" * 32, "request_index": 0, "request_role": "original",
        "http_started_offset_ms": .2, "http_status": 200, "http_headers_ms": 8.,
        "decoded_rows_ready_offset_ms": 9., **overrides}


def test_mis_physical_request_summary_deduplicates_shared_followers_not_retries():
    from scripts.audit_tw_opening_latency import mis_http_request_summary

    original = _mis_http_request()
    retry = _mis_http_request(request_index=1, request_role="soft_retry", http_headers_ms=12.)
    summary = mis_http_request_summary([_mis_http_job([original, retry]), _mis_http_job([original])])
    assert summary["state"] == "observed"
    assert summary["request_observations"] == 3
    assert summary["unique_client_http_calls"] == summary["completed_calls"] == 2
    assert summary["deduplicated_repeat_observations"] == 1
    assert summary["http_status_counts"] == {"200": 2}
    assert summary["stage_percentiles_ms"]["http_headers_ms"] == {
        "samples": 2, "p50": 8., "p95": 12., "max": 12.}


def test_mis_connection_rescue_keeps_a_separate_physical_identity_and_failure():
    from scripts.audit_tw_opening_latency import mis_http_request_summary

    failed = _mis_http_request(http_status=None, failure_phase="connect_tls_or_response_headers",
                              error_type="ConnectionError")
    retry = _mis_http_request(request_index=1, request_role="connection_retry",
                             http_session_origin="fresh_connection_rescue")
    summary = mis_http_request_summary([_mis_http_job([failed, retry]), _mis_http_job([retry])])
    assert summary["unique_client_http_calls"] == 2
    assert summary["failed_calls"] == 1 and summary["completed_calls"] == 1
    assert summary["deduplicated_repeat_observations"] == 1


def test_mis_physical_request_summary_excludes_cached_refusal_not_legacy_failures():
    from scripts.audit_tw_opening_latency import mis_http_request_summary

    summary = mis_http_request_summary([_mis_http_job([
        _mis_http_request(failure_reused=True, http_status=429),
        {"http_status": 504, "http_headers_ms": 4000.}])])
    assert summary["state"] == "unverified"
    assert summary["cached_refusal_observations"] == 1
    assert summary["unidentified_or_unstarted_observations"] == 1
    assert summary["unique_client_http_calls"] == 0
    assert summary["stage_percentiles_ms"]["http_headers_ms"]["samples"] == 0


@pytest.mark.parametrize("failure,status", [("http_status", 500), ("http_status", 504),
    ("body_read", 200), ("schema_validation", 200), ("connect_tls_or_response_headers", None)])
def test_mis_physical_request_summary_keeps_failed_200_and_no_response(failure, status):
    from scripts.audit_tw_opening_latency import mis_http_request_summary

    summary = mis_http_request_summary([_mis_http_job([
        _mis_http_request(failure_phase=failure, http_status=status, elapsed_ms=4000.)])])
    assert summary["failed_calls"] == 1 and summary["completed_calls"] == 0
    assert summary["failure_phase_counts"] == {failure: 1}
    assert summary["http_status_counts"] == ({str(status): 1} if status is not None else {})
    assert summary["stage_percentiles_ms"]["elapsed_ms"]["samples"] == 1
    assert summary["stage_percentiles_ms"]["elapsed_ms"]["p95"] == 4000.


def test_mis_physical_identity_conflict_cannot_become_success():
    from scripts.audit_tw_opening_latency import mis_http_request_summary

    summary = mis_http_request_summary([_mis_http_job([
        _mis_http_request(), _mis_http_request(http_status=504)])])
    assert summary["state"] == "partial"
    assert summary["conflicting_client_identities"] == 1
    assert summary["unique_client_http_calls"] == 1
    assert summary["completed_calls"] == summary["failed_calls"] == 0


@pytest.mark.parametrize("field,value", [("source_call_id", "secret-key"),
    ("request_index", True), ("http_started_offset_ms", float("nan")),
    ("http_started_offset_ms", -1.), ("request_role", ["original"])])
def test_mis_invalid_or_unstarted_identity_is_not_counted(field, value):
    from scripts.audit_tw_opening_latency import mis_http_request_summary

    summary = mis_http_request_summary([_mis_http_job([_mis_http_request(**{field: value})])])
    assert summary["state"] == "unverified" and summary["unique_client_http_calls"] == 0
    assert summary["unidentified_or_unstarted_observations"] == 1


def test_daily_audit_retains_safe_mis_identity_and_client_start_without_private_text(tmp_path):
    path = tmp_path / "events.jsonl"
    request = _mis_http_request(request_channel_sha256="b" * 64, failure_phase="body_read",
        http_server_family="nginx", http_content_type="application/json", http_via_present=True,
        http_expected_origin=True, request_target_bytes=300, error_type="never-retain",
        request_channels=["never-retain"], url="never-retain", headers={"Cookie": "never-retain"})
    timing = {"mis_source_call_id": "a" * 32, "mis_source_call_ids": ["a" * 32, "never-retain"],
        "mis_cached_failure_count": 1, "mis_requests": [request,
            {"source_call_id": "never-retain", "request_channel_sha256": "never-retain",
             "request_role": {"private": "never-retain"}, "http_server_family": "never-retain",
             "http_started_offset_ms": float("nan"), "failure_phase": "never-retain"}]}
    write(path, [event("mis", 1, event="started", job_id="safe", requested_count=1),
        event("mis", 10, event="finished", job_id="safe", state="failed", transport_timing=timing)])
    result = opening_coverage_milestones(path, "2026-10-13", ["A"])
    group = result["provider_phase_latency"]["phases"]["opening"]["mis"]
    kept = group["jobs"][0]["stage_timing"]["transport_timing"]
    assert kept["mis_source_call_ids"] == ["a" * 32]
    assert kept["mis_requests"][0]["http_started_offset_ms"] == .2
    assert kept["mis_requests"][0]["http_via_present"] is True
    assert len(kept["mis_requests"]) == 1
    assert "never-retain" not in str(result)
    assert group["physical_http_summary"]["failed_calls"] == 1


def test_daily_compact_sidecar_reuses_same_physical_request_observation(tmp_path):
    from scripts.audit_tw_opening_latency import _daily_coverage_summary, mis_http_request_summary

    summary = mis_http_request_summary([_mis_http_job([_mis_http_request()])])
    report = {"session_date": "2026-10-13", "observed_at": "same-clock",
        "observation_started_at": "original-start", "state": "missed_or_unverified",
        "expected_markets": ["A"], "scope_matches_preopen": True, "evidence_errors": [],
        "source_coverage_milestones": {"provider_phase_latency": {
            "phases": {"opening": {"mis": {"physical_http_summary": summary}}}}}}
    sidecar = _daily_coverage_summary(report, tmp_path / "latest.json")
    assert sidecar["physical_http_by_phase"]["opening"]["mis"] is summary
    assert sidecar["observed_at"] == report["observed_at"]


@pytest.mark.parametrize("value,state", [(None, "unverified"), ({"status": "uninitialized"}, "unverified"),
    ({"status": "available", "allocated_bytes": -1, "reserved_bytes": float("nan")}, "unverified"),
    ({"status": "available", "allocated_bytes": True, "reserved_bytes": 20}, "unverified"),
    ({"status": "available", "allocated_bytes": 10, "reserved_bytes": 20,
      "device": 0, "model_cache_entries": 7, "private": "never-retain"}, "observed")])
def test_cuda_allocator_projection_keeps_unknown_and_avoids_private_or_invalid_values(value, state):
    from scripts.audit_tw_opening_latency import _cuda_allocator_observation

    result = _cuda_allocator_observation(value)
    assert result["state"] == state
    assert "never-retain" not in str(result)
    assert all(type(result[key]) is int and result[key] >= 0 for key in (
        "allocated_bytes", "reserved_bytes", "device", "model_cache_entries") if key in result)


def test_postclose_symbol_forensics_reuses_original_assessment_without_rescanning_or_relabelling(tmp_path, monkeypatch):
    from scripts import audit_tw_opening_latency as audit
    from scripts import audit_tw_opening_symbol_status as symbols
    from stockagent.data import tw_current_trading_universe as registry
    calls = []
    monkeypatch.setattr(registry, "load_recorded_universe", lambda _, **kwargs: {})
    monkeypatch.setattr(symbols, "classify_retained_symbols", lambda receipt, _: {
        "contract": "opening_symbol_membership_and_source_evidence_v1", "session_date": receipt["session_date"],
        "source_captured_at": receipt["captured_at_taipei"]})
    def timeline(*args):
        calls.append(1)
        return {"state": "observed", "requested_count": 2309}
    monkeypatch.setattr(symbols, "journal_symbol_timeline", timeline)
    raw = json.dumps({"session_date": "2026-10-22", "captured_at_taipei": "2026-10-22T13:29:59+08:00"}).encode()
    first = audit.postclose_symbol_forensics(receipt_bytes=raw, journal=tmp_path / "journal.jsonl",
        output_root=tmp_path, observed_at=datetime.fromisoformat("2026-10-22T13:35:00+08:00"))
    path = tmp_path / "first_postclose_symbols.json"
    original = path.read_bytes()
    later = audit.postclose_symbol_forensics(receipt_bytes=raw.replace(b"13:29:59", b"13:30:00"),
        journal=tmp_path / "journal.jsonl", output_root=tmp_path,
        observed_at=datetime.fromisoformat("2026-10-22T14:30:00+08:00"))
    assert first == later and len(calls) == 1 and path.read_bytes() == original
    assert "not_latest_source_state" in later["boundary"]
    with pytest.raises(ValueError, match="postclose only"):
        audit.postclose_symbol_forensics(receipt_bytes=raw, journal=tmp_path / "journal.jsonl",
            output_root=tmp_path, observed_at=datetime.fromisoformat("2026-10-22T09:00:30+08:00"))


def test_postclose_invalid_snapshot_keeps_independent_journal_but_not_success(tmp_path, monkeypatch):
    from scripts import audit_tw_opening_latency as audit
    from scripts import audit_tw_opening_symbol_status as symbols
    from stockagent.data import tw_current_trading_universe as registry
    monkeypatch.setattr(registry, "load_recorded_universe", lambda _, **kwargs: {})
    monkeypatch.setattr(symbols, "classify_retained_symbols", lambda receipt, _: {
        "contract": "opening_symbol_membership_and_source_evidence_v1", "session_date": receipt["session_date"],
        "source_captured_at": receipt["captured_at_taipei"], "state": "invalid_snapshot_clock"})
    monkeypatch.setattr(symbols, "journal_symbol_timeline", lambda *args: {
        "state": "observed", "requested_count": 2316})
    raw = json.dumps({"session_date": "2026-10-30", "captured_at_taipei": "2026-10-30T13:29:59+08:00"}).encode()
    report = audit.postclose_symbol_forensics(receipt_bytes=raw, journal=tmp_path / "journal.jsonl",
        output_root=tmp_path, observed_at=datetime.fromisoformat("2026-10-30T13:35:00+08:00"))
    assert report["state"] == "invalid_snapshot_clock"
    assert report["journal_state"] == "observed" and report["requested_count"] == 2316


def test_corrupt_retained_symbol_assessment_stays_visible_and_is_never_overwritten(tmp_path):
    from scripts import audit_tw_opening_latency as audit
    path = tmp_path / "first_postclose_symbols.json"
    path.write_text('{"session_date":"wrong","contract":"unknown"}')
    original = path.read_bytes()
    raw = b'{"session_date":"2026-10-22"}'
    with pytest.raises(ValueError, match="invalid retained"):
        audit.postclose_symbol_forensics(receipt_bytes=raw, journal=tmp_path / "journal.jsonl",
            output_root=tmp_path, observed_at=datetime.fromisoformat("2026-10-22T14:30:00+08:00"))
    assert path.read_bytes() == original


def test_asof_counts_keep_scope_unknown_and_no_first_print_distinct(tmp_path):
    path = tmp_path / "events.jsonl"
    write(path, [event("mis", 0, event="started"), event("shioaji_shared", 0, event="started"),
        event("mis", 75, [{"symbol": "A", "state": "observed_no_first_print"}]),
        event("shioaji_shared", 250, [{"symbol": "A", "state": "valid_open"}]),
        event("mis", 501, [{"symbol": "B", "state": "valid_open"},
                            {"symbol": "X", "state": "valid_open"}]),
        event("mis", 600, [{"symbol": "B", "state": "no_source_observation"}]),
        event("finmind_snapshot", 10000, [{"symbol": "C", "state": "valid_open"}]),
        event("mis", 11000, event="finished", state="failed")])
    before = path.read_bytes()
    result = opening_coverage_milestones(path, "2026-10-13", ["A", "B", "C"])
    assert result["scope_basis"] == "canonical_receipt_posthoc_axis_not_backdated_registry"
    assert result["measurement_boundary"] == "source_validation_event_clock_not_durable_quorum_or_broker_fill"
    assert result["failed_or_degraded_jobs"] == {"mis": 1}
    samples = {row["after_open_ms"]: row for row in result["milestones"]}
    assert (samples[100]["valid_open_count"], samples[100]["observed_no_print_count"], samples[100]["unknown_count"]) == (0, 1, 2)
    assert (samples[250]["valid_open_count"], samples[250]["observed_no_print_count"], samples[250]["unknown_count"]) == (1, 0, 2)
    assert samples[500]["valid_open_count"] == 1
    assert samples[1000]["valid_open_count"] == samples[5000]["valid_open_count"] == 2
    assert samples[5000]["unknown_count"] == 1
    assert samples[5000]["providers"]["finmind_snapshot"]["valid_open_count"] == 0
    assert samples[10000]["valid_open_count"] == samples[20000]["valid_open_count"] == samples[30000]["valid_open_count"] == 3
    assert samples[30000]["unknown_count"] == 0
    assert path.read_bytes() == before


def test_new_standard_daily_audit_expires_proof_without_refreshing_it_from_delivery(tmp_path):
    path = tmp_path / "proof.jsonl"
    gate = int(datetime.fromisoformat("2026-10-13T09:00:00+08:00").timestamp() * 1000)
    absent = {"symbol": "A", "state": "observed_no_first_print",
              "no_first_print_observed_timestamp_ms": gate + 1000}
    write(path, [event("source", 1500, [absent]), event("source", 19000, [absent])])
    result = opening_coverage_milestones(path, "2026-10-13", ["A", "UNKNOWN"])
    rows = {row["after_open_ms"]: row for row in result["milestones"]}
    assert rows[11000]["last_trade_reference_standard"]["resolved_reference_candidate_count"] == 1
    assert rows[20000]["observed_no_print_count"] == 1  # Kept historical observation, not readiness.
    latest = rows[20000]["last_trade_reference_standard"]
    assert latest["fresh_no_first_print_candidate_count"] == 0
    assert latest["unresolved_reference_candidate_count"] == 2
    assert latest["previous_trade_prices_verified"] is False


@pytest.mark.parametrize("kind", ["direct", "shared", "trial", "future", "unknown", "stale"])
def test_new_standard_daily_audit_only_credits_current_original_absence_clock(tmp_path, kind):
    path = tmp_path / "proof.jsonl"
    gate = int(datetime.fromisoformat("2026-10-13T09:00:00+08:00").timestamp() * 1000)
    observation = {"symbol": "A", "state": "observed_no_first_print", "available": True,
        "source": "twse_tpex:mis", "open_price": None, "simtrade": False,
        "market_timestamp_ms": gate + 1000, "received_timestamp_ms": gate + 1200}
    if kind == "shared":
        observation["source"] = "twse_tpex:shared_opening_snapshot"
    elif kind == "trial":
        observation["simtrade"] = 1
    elif kind == "future":
        observation["no_first_print_observed_timestamp_ms"] = gate + 2000
    elif kind == "unknown":
        observation["state"] = "no_source_observation"
    elif kind == "stale":
        observation["market_timestamp_ms"] = gate - 1
    write(path, [event("official_mis", 1500, [observation])])
    result = opening_coverage_milestones(path, "2026-10-13", ["A"])
    rows = {row["after_open_ms"]: row for row in result["milestones"]}
    standard = rows[2000]["last_trade_reference_standard"]
    assert standard["fresh_no_first_print_candidate_count"] == int(kind == "direct")
    assert rows[20000]["last_trade_reference_standard"]["resolved_reference_candidate_count"] == 0


def test_new_standard_daily_audit_does_not_invent_readiness_for_legacy_missing_proof(tmp_path):
    path = tmp_path / "legacy.jsonl"
    write(path, [event("source", 75, [{"symbol": "A", "state": "observed_no_first_print"}])])
    row = opening_coverage_milestones(path, "2026-10-13", ["A"])["milestones"][0]
    assert row["observed_no_print_count"] == 1
    assert row["last_trade_reference_standard"]["resolved_reference_candidate_count"] == 0


def test_new_standard_daily_audit_retains_valid_open_when_later_absence_expires(tmp_path):
    path = tmp_path / "events.jsonl"
    write(path, [event("source", 75, [{"symbol": "A", "state": "valid_open"}]),
                event("source", 1500, [{"symbol": "A", "state": "observed_no_first_print"}])])
    row = opening_coverage_milestones(path, "2026-10-13", ["A"])["milestones"][-1]
    assert row["last_trade_reference_standard"]["resolved_reference_candidate_count"] == 1
    assert row["last_trade_reference_standard"]["fresh_no_first_print_candidate_count"] == 0


def test_daily_combined_percent_times_use_all_providers_and_expiring_original_proof(tmp_path):
    path = tmp_path / "events.jsonl"
    gate = int(datetime.fromisoformat("2026-10-13T09:00:00+08:00").timestamp() * 1000)
    absence = lambda proof: {"symbol": "A", "state": "observed_no_first_print",
        "no_first_print_observed_timestamp_ms": gate + proof}
    # A's first proof expires before B arrives; a later proof, not the old
    # delivery time, establishes simultaneous two-symbol candidate coverage.
    write(path, [event("mis", 16100, [absence(16050)]),
        event("finmind_snapshot", 16000, [{"symbol": "B", "state": "valid_open"}]),
        event("mis", 1000, [absence(900)]),
        event("shioaji_shared", 16_200_001, [{"symbol": "A", "state": "valid_open"}])])
    result = opening_coverage_milestones(path, "2026-10-13", ["A", "B"])
    combined = result["combined_session_percent_completion"]
    genuine, candidates = combined["fields"]["genuine_open"], combined["fields"]["open_or_fresh_no_first_print"]
    assert genuine["0"] == 0.0 and genuine["50"] == 16000.0 and genuine["51"] is None
    assert candidates["50"] == 1000.0 and candidates["51"] == candidates["100"] == 16100.0
    assert combined["contributing_providers"] == ["finmind_snapshot", "mis"]
    assert "not_executable_fill" in combined["no_first_print_boundary"]


def test_daily_combined_percent_reports_incomplete_evidence_instead_of_pass(tmp_path):
    path = tmp_path / "events.jsonl"
    write(path, [None, event("mis", 10, [{"symbol": "A", "state": "valid_open"}])])
    result = opening_coverage_milestones(path, "2026-10-13", ["A", "B"])
    combined = result["combined_session_percent_completion"]
    assert combined["evidence_state"] == "lower_bound_or_incomplete"
    assert combined["fields"]["genuine_open"]["50"] == 10.0
    assert combined["fields"]["genuine_open"]["100"] is None


def test_daily_audit_keeps_committed_prefix_when_writer_has_partial_tail(tmp_path):
    path = tmp_path / "events.jsonl"
    committed = json.dumps(event("mis", 10, [{"symbol": "A", "state": "valid_open"}])).encode() + b"\n"
    path.write_bytes(committed + b'{"session_date":"2026-10-13","observed_at_taipei":"partial')
    result = opening_coverage_milestones(path, "2026-10-13", ["A", "B"])
    assert result["state"] == "incomplete_journal_prefix"
    assert result["malformed_lines"] == 0
    assert result["journal_prefix"]["partial_or_interrupted_tail"] is True
    combined = result["combined_session_percent_completion"]
    assert combined["evidence_state"] == "lower_bound_or_incomplete"
    assert combined["fields"]["genuine_open"]["50"] == 10.
    assert combined["fields"]["genuine_open"]["100"] is None


@pytest.mark.parametrize("bad", [None, {}, "broken", {"session_date": "2026-10-13"}])
def test_malformed_evidence_remains_visible_as_degraded(tmp_path, bad):
    path = tmp_path / "events.jsonl"
    write(path, [bad, event("mis", 100, [{"symbol": "A", "state": "valid_open"}])])
    result = opening_coverage_milestones(path, "2026-10-13", ["A", "B"])
    assert result["state"] == "degraded"
    assert result["malformed_lines"] == 1
    assert result["milestones"][0]["unknown_count"] == 1


@pytest.mark.parametrize("preceding_source", [False, True])
def test_merged_event_cannot_inherit_or_invent_source_observations(tmp_path, preceding_source):
    path = tmp_path / "merged.jsonl"
    rows = [event("source", 10, [{"symbol": "A", "state": "valid_open"}])] if preceding_source else []
    rows.append(event("merged", 20, [{"symbol": "B", "state": "valid_open"}]))
    write(path, rows)
    result = opening_coverage_milestones(path, "2026-10-13", list("AB"))
    assert result["state"] == "degraded" and result["malformed_lines"] == 1
    assert result["milestones"][0]["valid_open_count"] == int(preceding_source)
    assert "merged" not in result["milestones"][0]["providers"]


def test_preopen_other_day_and_naive_time_cannot_count_as_today(tmp_path):
    path = tmp_path / "events.jsonl"
    observation = [{"symbol": "A", "state": "valid_open"}]
    write(path, [event("mis", -1, observation), event("mis", 0, observation, session_date="2026-10-12"),
                event("mis", 1, observation, observed_at_taipei="2026-10-13T09:00:00.001")])
    result = opening_coverage_milestones(path, "2026-10-13", ["A"])
    assert all(row["unknown_count"] == 1 for row in result["milestones"])
    assert result["malformed_lines"] == 1


def test_half_open_health_probe_stays_partial_and_separate_from_full_sweep():
    import hashlib
    from scripts.audit_tw_opening_latency import provider_phase_latency
    gate = datetime.fromisoformat("2026-10-21T09:00:00+08:00")
    events = [(600., {"provider": "official_mis", "owner_pid": 1, "job_id": "probe:1",
        "event": "started", "requested_count": 1,
        "requested_scope_sha256": hashlib.sha256(b"A").hexdigest()}),
        (610., {"provider": "official_mis", "owner_pid": 1, "job_id": "probe:1", "event": "finished",
            "state": "complete", "transport_recovery_probe": True, "transport_health_recovered": True})]
    report = provider_phase_latency(events, ["A", "B"], gate)
    jobs = report["phases"]["opening"]["official_mis"]
    assert jobs["full_scope_jobs"] == 0
    job = jobs["jobs"][0]
    assert job["transport_recovery_probe"] and job["transport_health_recovered"]


def test_missing_evidence_is_unavailable_not_zero_latency(tmp_path):
    result = opening_coverage_milestones(tmp_path / "missing", "2026-10-13", ["A"])
    assert result["state"] == "unavailable"
    assert "milestones" not in result


def test_legacy_aggregate_without_ids_is_not_reported_as_zero_quotes(tmp_path):
    path = tmp_path / "events.jsonl"
    write(path, [event("shioaji_shared", 1100, event="first_batch", requested_count=2,
                     response_count=2, valid_open_count=1)])
    result = opening_coverage_milestones(path, "2026-10-13", ["A", "B"])
    assert result["state"] == "insufficient_evidence"
    assert not result["per_symbol_schema_usable"]
    assert all(row["valid_open_count"] is None and row["unknown_count"] is None for row in result["milestones"])
    assert result["legacy_aggregate_events"][0]["valid_open_count"] == 1


@pytest.mark.parametrize("symbols", [[], ["A", "A"]])
def test_audit_rejects_invalid_scope(tmp_path, symbols):
    with pytest.raises(ValueError, match="nonempty unique"):
        opening_coverage_milestones(tmp_path / "missing", "2026-10-13", symbols)


def full_snapshot(elapsed, valid, rejected=None, **overrides):
    gate = datetime.fromisoformat("2026-10-13T09:00:00+08:00")
    stamp = (gate + timedelta(milliseconds=elapsed - 1)).isoformat()
    coverage = {"contract": "finmind_unfiltered_market_snapshot_coverage_v1",
        "snapshot_id": str(elapsed), "valid_open_symbols": valid,
        "rejected_symbols": rejected or {}, "received_at_taipei": stamp,
        "validated_at_taipei": stamp, **overrides}
    return event("finmind_snapshot", elapsed, event="provider_snapshot", coverage=coverage)


def test_finmind_first_response_first_valid_and_full_scope_are_separate(tmp_path):
    path = tmp_path / "events.jsonl"
    write(path, [event("finmind_snapshot", 200, event="started", job_id="one"),
        full_snapshot(1000, [], {"other_session_rows": ["A", "B"]}),
        # Another provider's success cannot make FinMind complete.
        event("shioaji_shared", 1100, [{"symbol": "B", "state": "valid_open"}]),
        full_snapshot(2000, ["A", "outside"], {"other_session_rows": ["B"]}),
        # Deliberately out of append order: clock-order, not file-order, wins.
        full_snapshot(12000, ["A", "B", "outside"]), full_snapshot(5000, ["A"])])
    result = opening_coverage_milestones(path, "2026-10-13", ["A", "B"])
    p = result["provider_latency"]["providers"]["finmind_snapshot"]
    assert p["first_request_ms"] == 200
    assert p["first_valid_open_ms"] == 2000
    assert p["first_retained_payload_received_ms"] == 999
    assert p["first_retained_validated_open_ms"] == 1999
    assert p["first_full_positive_scope_observed_ms"] == 12000
    assert p["first_full_validated_payload_ms"] == 11999
    assert p["scope_evidence"] == "full_market_payload"
    assert p["latest_full_scope_snapshot"]["missing_count"] == 0
    milestones = {row["after_open_ms"]: row for row in result["milestones"]}
    assert milestones[1000]["providers"]["finmind_snapshot"]["valid_open_count"] == 0
    assert milestones[11000]["providers"]["finmind_snapshot"]["valid_open_count"] == 1
    assert milestones[20000]["providers"]["finmind_snapshot"]["valid_open_count"] == 2


def test_finmind_scope_keeps_old_missing_and_zero_volume_unknown_not_no_print(tmp_path):
    path = tmp_path / "events.jsonl"
    write(path, [full_snapshot(1000, ["A"], {"other_session_rows": ["B"],
                                           "no_positive_volume_rows": ["C"]})])
    p = opening_coverage_milestones(path, "2026-10-13", list("ABCD"))["provider_latency"]["providers"]["finmind_snapshot"]
    assert p["observed_no_print_count"] == 0 and p["unknown_count"] == 3
    assert p["first_full_positive_scope_observed_ms"] is None
    assert p["latest_full_scope_snapshot"]["missing_symbols_by_reason"] == {
        "other_session_rows": ["B"], "no_positive_volume_rows": ["C"], "absent_from_payload": ["D"]}


def test_old_consumer_delta_is_not_claimed_to_be_full_provider_coverage(tmp_path):
    path = tmp_path / "events.jsonl"
    write(path, [event("finmind_snapshot", 1000, [{"symbol": "A", "state": "valid_open"}])])
    p = opening_coverage_milestones(path, "2026-10-13", ["A", "B"])["provider_latency"]["providers"]["finmind_snapshot"]
    assert p["scope_evidence"] == "consumer_deltas_only_lower_bound"
    assert p["first_valid_open_ms"] == 1000
    assert p["first_full_validated_payload_ms"] is None


@pytest.mark.parametrize("overrides", [
    {"snapshot_id": None}, {"valid_open_symbols": [None]}, {"rejected_symbols": {"bad": None}},
    {"contract": "unknown_contract"},
    {"received_at_taipei": "2026-10-13T08:59:59+08:00"},
    {"validated_at_taipei": "2026-10-13T09:00:02+08:00"},
    {"validated_at_taipei": "2026-10-13T09:00:00.100"},
])
def test_invalid_full_source_evidence_is_degraded_not_counted(tmp_path, overrides):
    path = tmp_path / "events.jsonl"
    write(path, [full_snapshot(1000, ["A"], **overrides)])
    result = opening_coverage_milestones(path, "2026-10-13", ["A"])
    assert result["state"] == "degraded" and result["malformed_lines"] == 1
    assert all(row["unknown_count"] == 1 for row in result["milestones"])


def test_same_full_response_reused_by_another_scope_is_not_another_http_request(tmp_path):
    path = tmp_path / "events.jsonl"
    original = full_snapshot(1000, ["A"])
    duplicate = {**original, "parquet_root": "another_root",
        "observed_at_taipei": "2026-10-13T09:00:02+08:00"}
    write(path, [original, duplicate])
    p = opening_coverage_milestones(path, "2026-10-13", ["A"])["provider_latency"]["providers"]["finmind_snapshot"]
    assert p["full_scope_snapshot_count"] == p["retained_http_request_count"] == 1
    assert p["first_full_positive_scope_observed_ms"] == 1000


def publication(market_name, elapsed_ms, **overrides):
    gate = datetime.fromisoformat("2026-10-14T09:00:00+08:00")
    return {"status": "ready", "session_date": "2026-10-14", "market": market_name,
        "signal_id": market_name + "-immutable", "gate_at": gate.isoformat(),
        "signal_ready_at": (gate + timedelta(milliseconds=elapsed_ms - 1)).isoformat(),
        "artifact_published_at": (gate + timedelta(milliseconds=elapsed_ms)).isoformat(),
        "published_from_open_ms": 0, **overrides}


def revision_fact(market="mode", elapsed_ms=300, **overrides):
    start = datetime.fromisoformat("2026-10-14T09:00:01+08:00")
    return {"event": "opening_signal_revision", "session_date": "2026-10-14", "market": market,
        "signal_id": market + "-revision", "worker_started_at": start.isoformat(),
        "artifact_published_at": (start + timedelta(milliseconds=elapsed_ms)).isoformat(),
        "worker_to_publication_ms": .001,  # Never trust a supplied timing over original clocks.
        "opening_input_coverage": {"opening_price_active_symbol_count": 100,
            "opening_price_active_count": 25, "opening_no_print_active_count": 5,
            "opening_provisional_reference_active_count": 70, "opening_input_resolved_count": 100,
            "opening_coverage_denominator_contract": "fixture_official_axis"}, **overrides}


def test_revision_rows_do_not_corrupt_initial_attempt_or_claim_fresh_complete(tmp_path):
    from scripts.audit_tw_opening_latency import read_attempts, opening_revision_timings
    path = tmp_path / "facts.jsonl"
    path.write_text("\n".join(json.dumps(row) for row in [revision_fact(), publication("mode", 500),
        revision_fact("other")]))
    revisions = []
    attempts, malformed = read_attempts(path, "2026-10-14", revision_rows=revisions)
    assert not malformed and attempts["mode"]["attempt_count"] == 1
    assert attempts["mode"]["first"]["status"] == "ready" and "other" not in attempts
    observed = datetime.fromisoformat("2026-10-14T09:00:03+08:00")
    result = opening_revision_timings("2026-10-14", revisions, ["mode"], observed_at=observed)
    mode = result["modes"]["mode"]
    assert result["state"] == "observed" and result["excluded_rows"] == 1
    assert mode["revision_count"] == mode["within_1s_count"] == 1 and mode["median_ms"] == 300.
    assert mode["latest"]["observed_price_coverage_percent"] == 30.
    assert mode["latest"]["model_input_resolved_percent"] == 100.
    assert mode["coverage_milestones"][-1]["first"] is None
    assert not result["one_second_end_to_end_claim"] and not result["broker_fill_claim"]


def test_attempt_session_projection_preserves_stdlib_and_malformed_evidence(monkeypatch, tmp_path):
    from scripts import audit_tw_opening_latency as audit

    path = tmp_path / "attempts.jsonl"
    target = "2026-10-14"
    lines = [
        json.dumps({"session_date": "2026-10-13", "large": list(range(500))}),
        '{"session_date":"2026-10-13","large":[1,]}',
        '{"session_date":"2026-10-13","x":NaN}',
        '4',
        '{"session_date":"2026-10-13","session_date":"2026-10-14",'
        '"market":"mode","status":"failed"}',
        '{"session_date":"2026-10-14","session_date":"2026-10-13",'
        '"market":"ignored","status":"ready"}',
        '{"session_date":"2026-10-14","market":"mode","status":"ready","x":NaN}',
        '{"session_date":"2026-10-14","market":"","status":"ready"}',
        json.dumps(revision_fact()),
        '{"session_date":"2026-10-14","market":"mode"}',
        '{"session_date":"2026-10-13","x":{"a":tru}}',
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    projected_revisions = []
    projected = audit.read_attempts(path, target, revision_rows=projected_revisions)
    monkeypatch.setattr(audit, "_ATTEMPT_SESSION_DECODER", None)
    reference_revisions = []
    reference = audit.read_attempts(path, target, revision_rows=reference_revisions)
    # NaN does not compare equal to itself, so compare the retained serialized
    # complete rows rather than erasing its evidence from the test.
    assert json.dumps(projected, sort_keys=True) == json.dumps(reference, sort_keys=True)
    assert projected_revisions == reference_revisions
    assert projected[1] == 5


@pytest.mark.parametrize("bad", [
    {"worker_started_at": "2026-10-14T09:00:01"},
    {"artifact_published_at": "2026-10-14T09:00:00+08:00"},
    {"session_date": "2026-10-15"}, {"signal_id": ""}, {"opening_input_coverage": {}},
])
def test_invalid_revision_does_not_earn_latency_or_coverage(bad):
    from scripts.audit_tw_opening_latency import opening_revision_timings
    result = opening_revision_timings("2026-10-14", [revision_fact(**bad)], ["mode"],
        observed_at=datetime.fromisoformat("2026-10-14T09:00:03+08:00"))
    assert result["state"] == "degraded" and result["invalid_rows"] == 1
    assert result["modes"]["mode"]["revision_count"] == 0


def test_revision_conflicts_and_future_rows_never_earn_a_fast_sample():
    from scripts.audit_tw_opening_latency import opening_revision_timings
    observed = datetime.fromisoformat("2026-10-14T09:00:03+08:00")
    result = opening_revision_timings("2026-10-14", [revision_fact(), revision_fact(elapsed_ms=500),
        revision_fact(elapsed_ms=3000, signal_id="future")], ["mode", "missing"], observed_at=observed)
    assert result["state"] == "degraded" and result["revision_count"] == 0
    assert result["excluded_rows"] == result["invalid_rows"] == 1
    assert result["modes"]["missing"]["median_ms"] is None
    with pytest.raises(ValueError, match="aware clock"):
        opening_revision_timings("2026-10-14", [], ["mode"], observed_at=observed.replace(tzinfo=None))


def test_staged_slo_uses_all_mode_original_clocks_not_cached_milliseconds():
    attempts = {"fast": {"attempt_count": 1, "failed_count": 0, "ready": [publication("fast", 250)]},
        "slow": {"attempt_count": 4, "failed_count": 3, "ready": [publication("slow", 30001), publication("slow", 20000)]}}
    result = opening_publication_slo("2026-10-14", attempts, ["fast", "slow"])
    assert result["state"] == "observed"
    assert result["first_mode_published_from_open_ms"] == 250
    assert result["all_modes_published_from_open_ms"] == 20000
    assert [row["passed"] for row in result["stages"]] == [True, True, False, False, False, False]
    assert result["modes"]["slow"]["failed_count"] == 3


@pytest.mark.parametrize("elapsed,passed", [(11000, True), (11001, False)])
def test_eleven_second_publication_deadline_is_inclusive_and_uses_all_modes(elapsed, passed):
    result = opening_publication_slo("2026-10-14", {
        "fast": {"ready": [publication("fast", 500)]},
        "slow": {"ready": [publication("slow", elapsed)]}}, ["fast", "slow"])
    stage = next(row for row in result["stages"] if row["target_ms"] == 11000)
    assert stage["passed"] is passed


def test_missing_mode_cannot_earn_a_stage_from_fast_subset():
    result = opening_publication_slo("2026-10-14", {"fast": {"ready": [publication("fast", 250)]}}, ["fast", "missing"])
    assert result["state"] == "incomplete"
    assert result["published_mode_count"] == 1
    assert result["all_modes_published_from_open_ms"] is None
    assert all(not row["passed"] and row["state"] == "incomplete" for row in result["stages"])


@pytest.mark.parametrize("overrides", [
    {"artifact_published_at": "2026-10-14T09:00:00.500"},
    {"artifact_published_at": "2026-10-14T08:59:59+08:00"},
    {"artifact_published_at": "2026-10-14T09:00:00.498+08:00"},
    {"signal_ready_at": "2026-10-14T08:59:59+08:00"},
    {"gate_at": "2026-10-14T08:59:00+08:00"},
    {"session_date": "2026-10-13"}, {"market": "other"}, {"signal_id": None},
    {"status": "failed"}, {"artifact_published_at": None},
])
def test_invalid_or_backdated_publication_cannot_pass_slo(overrides):
    result = opening_publication_slo("2026-10-14", {"mode": {"ready": [publication("mode", 500, **overrides)]}}, ["mode"])
    assert result["modes"]["mode"]["invalid_ready_records"] == 1
    assert result["all_modes_published_from_open_ms"] is None
    assert not any(row["passed"] for row in result["stages"])


def test_equivalent_utc_clocks_preserve_the_publication_boundary():
    row = publication("mode", 1000, signal_ready_at="2026-10-14T01:00:00.999+00:00",
        artifact_published_at="2026-10-14T01:00:01+00:00")
    result = opening_publication_slo("2026-10-14", {"mode": {"ready": [row]}}, ["mode"])
    assert result["all_modes_published_from_open_ms"] == 1000
    assert all(stage["passed"] for stage in result["stages"])


@pytest.mark.parametrize("markets", [[], ["mode", "mode"]])
def test_publication_slo_requires_explicit_unique_scope(markets):
    with pytest.raises(ValueError, match="nonempty unique"):
        opening_publication_slo("2026-10-14", {}, markets)


@pytest.fixture
def daily_case(monkeypatch, tmp_path):
    from scripts import audit_tw_opening_latency as audit
    from stockagent.live import market_config, market_status
    monkeypatch.setattr(audit, "ROOT", tmp_path)
    monkeypatch.setenv("STOCKAGENT_TW_OPENING_SNAPSHOT_ROOT", str(tmp_path / "snapshots"))
    configs = {"mode": SimpleNamespace(enabled=True, day_trade_simulation_enabled=True,
        holidays=(), day_trade_rule_data_dir=str(tmp_path))}
    monkeypatch.setattr(market_config, "load_market_configs", lambda path: configs)
    monkeypatch.setattr(market_status, "verified_tw_stock_session_day", lambda *a, **k: (True, "official session"))
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    output_root = tmp_path / "observations"
    gate = datetime.fromisoformat("2026-10-14T09:00:00+08:00")

    def observe(seconds):
        return audit.daily_audit(session_date="2026-10-14", state_dir=state_dir,
            markets_dir=tmp_path, output_root=output_root, observed_at=gate + timedelta(seconds=seconds))

    return SimpleNamespace(audit=audit, observe=observe, state=state_dir, output=output_root,
        gate=gate, configs=configs, market_status=market_status)


def fill_evidence(case, elapsed, *, replay=False):
    from stockagent.live.opening_execution_latency import OpeningExecutionObserver
    modes = {"mode": {"session_date": "2026-10-14", "signal_id": "mode-immutable",
        "entry_requested_shares": 1000, "entry_filled_shares": 1000, "entry_unfilled_shares": 0,
        "pending_entry_shares": 0, "pending_entry_source_count": 0, "unsized_entry_target_count": 0,
        "entry_fill_outcome": "filled", "signal_registration_committed": True,
        "entry_fill_policy": "official_open_replay" if replay else "causal_market_full_target_at_best_quote"}}
    (case.state / "status.json").write_text(json.dumps({"modes": modes}))
    samples = OpeningExecutionObserver({}).samples(modes,
        committed_at=case.gate + timedelta(seconds=elapsed), state_revision=1,
        engine_run_id="actual-engine", clock_basis="engine_publication_clock_not_economic_event")
    write(case.state / "execution_latency.jsonl", samples)


def test_daily_freezes_preopen_scope_and_accepts_only_full_original_clock_fills(daily_case):
    case = daily_case
    assert case.observe(-300)["state"] == "armed"
    preopen = json.loads((case.output / "2026-10-14/coverage_summary.json").read_text())
    assert preopen["source_state"] == "not_observed"
    assert preopen["combined_session_percent_completion"] is None
    write(case.state / "opening_signal_latency.jsonl", [publication("mode", 500)])
    fill_evidence(case, 10.9)
    report = case.observe(12)
    assert report["state"] == "passed"
    deadlines = {row["target_ms"]: row for row in report["deadlines"]}
    assert deadlines[11000]["passed"] and not deadlines[10000]["passed"]
    assert report["provider_requests"] == 0 and not report["ledger_modified"]
    assert "execution_samples" not in report


def test_daily_preopen_cut_preserves_old_damage_and_checks_only_new_records(daily_case):
    case = daily_case
    paths = [case.state / name for name in case.audit._DAY_JOURNALS]
    prior = b'{"private":"broken evidence"\n'
    for path in paths:
        path.write_bytes(prior)
    assert case.observe(-300)["state"] == "armed"
    retained = (case.output / "2026-10-14/scope.json").read_bytes()
    anchors = json.loads(retained)["journal_boundaries"]
    assert all(row["preexisting_malformed_or_unattributable"] == 1 for row in anchors.values())
    with paths[0].open("ab") as handle:
        handle.write((json.dumps(publication("mode", 500)) + "\n").encode())
    # The synthetic native fill fixture replaces its output, so preserve its
    # original inode and old prefix by appending just the fixture's new data.
    old = paths[1].with_suffix(".previous")
    paths[1].rename(old)
    fill_evidence(case, 0.9)
    payload = paths[1].read_bytes()
    old.replace(paths[1])
    with paths[1].open("ab") as handle:
        handle.write(payload)
    result = case.observe(12)
    assert result["state"] == "passed" and result["evidence_errors"] == []
    for path in paths:
        evidence = result["journal_evidence"][path.name]
        assert evidence["read_basis"] == "verified_preopen_suffix"
        assert evidence["prefix_verified_bytes"] == len(prior)
        assert evidence["decoded_bytes"] == path.stat().st_size - len(prior)
        assert evidence["preexisting_malformed_or_unattributable"] == 1
    assert (case.output / "2026-10-14/scope.json").read_bytes() == retained
    for path in paths:
        with path.open("ab") as handle:
            handle.write(prior)
    again = case.observe(20)
    assert "malformed_attempt_rows:1" in again["evidence_errors"]
    assert "malformed_execution_row" in again["evidence_errors"]
    assert again["state"] == "missed_or_unverified"
    first = json.loads((case.output / "2026-10-14/first_assessment_11000ms.json").read_bytes())
    assert first["passed"] and not first["evidence_errors"]


@pytest.mark.parametrize("damage", ["truncate", "truncate_regrow", "replace", "partial_new_tail",
    "partial_at_arm", "current_date_at_arm", "wrong_name", "wrong_session", "bad_digest", "missing_damage_count"])
def test_journal_cut_never_grants_an_unproven_range(tmp_path, damage):
    from scripts import audit_tw_opening_latency as audit
    day = "2026-11-30"
    path = tmp_path / "opening_signal_latency.jsonl"
    raw = json.dumps({"session_date": day if damage == "current_date_at_arm" else "2026-11-27", "x": 1}).encode()
    path.write_bytes(raw if damage == "partial_at_arm" else raw + b"\n")
    anchor = audit._preopen_prefix(path, day)
    if damage == "truncate":
        path.write_bytes(raw[:12])
    elif damage == "truncate_regrow":
        path.write_bytes(raw.replace(b'"x": 1', b'"x": 2') + b"\n")
    elif damage == "replace":
        new = path.with_suffix(".new")
        new.write_bytes(path.read_bytes()); new.replace(path)
    elif damage == "wrong_name":
        anchor["journal"] = "execution_latency.jsonl"
    elif damage == "wrong_session":
        anchor["session_date"] = "2026-11-27"
    elif damage == "bad_digest":
        anchor["prefix_sha256"] = "0"*64
    elif damage == "missing_damage_count":
        del anchor["preexisting_malformed_or_unattributable"]
    if damage != "truncate":
        with path.open("ab") as handle:
            handle.write(b'{"session_date":"2026-11-30"}' + (b"" if damage == "partial_new_tail" else b"\n"))
    proof = {}
    assert list(audit._daily_journal_lines(path, anchor, day, proof)) == []
    assert proof["state"] == "unverified" and proof["reason"]


@pytest.mark.parametrize("mutation", ["append", "tamper_and_append", "replace"])
def test_journal_active_writer_never_lends_later_bytes_to_the_sample(tmp_path, mutation):
    from scripts import audit_tw_opening_latency as audit
    day = "2026-11-30"; path = tmp_path / "facts.jsonl"
    path.write_bytes(b'{"session_date":"2026-11-27"}\n')
    anchor = audit._preopen_prefix(path, day)
    row = b'{"session_date":"2026-11-30","v":1}\n'
    with path.open("ab") as h: h.write(row)
    proof = {}
    iterator = audit._daily_journal_lines(path, anchor, day, proof)
    assert next(iterator) == row
    if mutation == "replace":
        new = path.with_suffix(".new"); new.write_bytes(path.read_bytes()); new.replace(path)
    else:
        if mutation == "tamper_and_append":
            with path.open("r+b") as h: h.write(b"!")
        with path.open("ab") as h: h.write(row)
    assert list(iterator) == []
    assert proof["state"] == ("read" if mutation == "append" else "unverified")
    if mutation == "append":
        assert proof["race_recheck_bytes"] == anchor["offset"] + len(row)


def test_legacy_or_late_audit_does_not_retroactively_seal_preexisting_damage(daily_case):
    case = daily_case
    path = case.state / "opening_signal_latency.jsonl"
    path.write_bytes(b"bad historical row of unknown date\n")
    assert case.observe(-300)["state"] == "armed"
    scope_path = case.output / "2026-10-14/scope.json"
    scope = json.loads(scope_path.read_bytes())
    scope.pop("journal_boundaries"); scope.pop("journals_armed_at")
    scope_path.write_text(json.dumps(scope))
    fill_evidence(case, 1)
    result = case.observe(12)
    assert result["journal_evidence"][path.name]["read_basis"] == "full_journal_no_preopen_prefix"
    assert "malformed_attempt_rows:1" in result["evidence_errors"]
    assert not result["deadlines"][0]["passed"]


def test_daily_unchanged_file_reuses_only_a_verified_matching_prefix(tmp_path):
    from scripts import audit_tw_opening_latency as audit
    day="2026-11-30"; path=tmp_path/"journal.jsonl"
    path.write_bytes(b"damaged but historically frozen\n")
    anchor=audit._preopen_prefix(path,day)
    line=b'{"session_date":"2026-11-30"}\n'
    with path.open("ab") as h: h.write(line)
    def run(previous=None):
        proof={}
        rows=list(audit._daily_journal_lines(path,anchor,day,proof,previous))
        assert proof["state"] == "read"
        return proof,rows
    first,rows=run()
    assert rows==[line] and first["prefix_verified_bytes"]==anchor["offset"]
    second,rows=run(first)
    assert rows==[line] and second["prefix_verified_bytes"]==0 and second["reused_unchanged_prefix_proof"]
    assert first["snapshot_sha256"]==second["snapshot_sha256"]
    damaged,rows=run(dict(first,snapshot_sha256="0"*64))
    assert damaged["prefix_verified_bytes"]==anchor["offset"] and damaged["snapshot_sha256"]==first["snapshot_sha256"]
    with path.open("ab") as h: h.write(line)
    third,rows=run(second)
    assert rows==[line,line] and third["prefix_verified_bytes"]==anchor["offset"]
    with path.open("r+b") as h: h.write(b"!")
    proof={}
    assert list(audit._daily_journal_lines(path,anchor,day,proof,third))==[]
    assert proof["state"]=="unverified" and proof["reason"]=="preopen_prefix_digest_changed"


def test_preopen_arm_does_not_confuse_disappeared_journal_and_initial_absence(monkeypatch, tmp_path):
    from scripts import audit_tw_opening_latency as audit
    path = tmp_path / "journal.jsonl"
    assert audit._preopen_prefix(path, "2026-11-30")["state"] == "absent_at_arm"
    path.write_bytes(b'{"session_date":"2026-11-27"}\n')
    original = audit._journal_session
    def disappear(line):
        path.unlink()
        return original(line)
    monkeypatch.setattr(audit, "_journal_session", disappear)
    proof = audit._preopen_prefix(path, "2026-11-30")
    assert proof["state"] == "unverified" and proof["reason"] == "journal_disappeared_at_arm"


def test_daily_coverage_summary_keeps_all_percentages_and_evidence_boundaries(tmp_path):
    from scripts.audit_tw_opening_latency import _daily_coverage_summary

    percent = {str(i): None if i > 50 else i * 2 for i in range(101)}
    combined = {"fields": {"genuine_open": percent}, "evidence_state": "lower_bound_or_incomplete"}
    source = {"state": "degraded", "requested_count": 2, "malformed_lines": 1,
        "combined_session_percent_completion": combined,
        "provider_latency": {"providers": {"mis": {"first_valid_open_ms": 21.5, "failed_jobs": 2}}}}
    report = {"session_date": "2026-10-14", "observed_at": "obs", "observation_started_at": "start",
        "state": "missed_or_unverified", "expected_markets": ["mode"], "scope_matches_preopen": False,
        "source_coverage_milestones": source, "evidence_errors": ["malformed_attempt_rows:1"]}
    summary = _daily_coverage_summary(report, tmp_path / "latest.json")
    assert summary["combined_session_percent_completion"] == combined
    assert len(summary["combined_session_percent_completion"]["fields"]["genuine_open"]) == 101
    assert summary["source_state"] == "degraded" and summary["malformed_lines"] == 1
    assert summary["providers"]["mis"]["failed_jobs"] == 2
    assert summary["scope_matches_preopen"] is False
    assert summary["evidence_errors"] == ["malformed_attempt_rows:1"]
    assert "not_verified_reference_prices_or_executions" in summary["boundary"]


def test_daily_retains_nested_format_telemetry_without_treating_it_as_fills(daily_case):
    case = daily_case
    case.observe(-300)
    row = publication("mode", 500)
    row["post_inference_format_steps_ms"] = {"weight_rows": 0.0, "decision_rows_and_progress": 12.5}
    row["post_inference_format_steps_contract"] = "sequential_nested_wall_time_v1"
    write(case.state / "opening_signal_latency.jsonl", [row])
    report = case.observe(12)
    ready = report["mode_timings"]["mode"]["ready"][0]
    assert ready["post_inference_format_steps_ms"] == {"weight_rows": 0.0, "decision_rows_and_progress": 12.5}
    assert ready["post_inference_format_steps_contract"] == "sequential_nested_wall_time_v1"
    assert report["state"] == "missed_or_unverified"


def test_daily_late_fills_never_rewrite_the_first_deadline(daily_case):
    case = daily_case
    case.observe(-300)
    write(case.state / "opening_signal_latency.jsonl", [publication("mode", 500)])
    fill_evidence(case, 12)
    assert case.observe(13)["state"] == "missed_or_unverified"
    path = case.output / "2026-10-14/first_assessment_11000ms.json"
    original = path.read_bytes()
    assert not json.loads(original)["passed"]
    assert case.observe(60)["state"] == "missed_or_unverified"
    assert path.read_bytes() == original
    assert len((case.output / "daily.jsonl").read_text().splitlines()) == 3


def test_publication_observer_rejects_events_after_its_observation_clock():
    row = publication("mode", 31000)
    attempts = {"mode": {"attempt_count": 1, "failed_count": 0, "ready": [row]}}
    observed = datetime.fromisoformat("2026-10-14T09:00:14+08:00")
    result = opening_publication_slo("2026-10-14", attempts, ["mode"], observed_at=observed)
    assert result["published_mode_count"] == 0
    assert result["modes"]["mode"]["publication_after_observation_count"] == 1


def test_deadline_publication_does_not_include_later_signal_or_fill(daily_case):
    case = daily_case
    case.observe(-300)
    write(case.state / "opening_signal_latency.jsonl", [publication("mode", 20895)])
    fill_evidence(case, 22)
    report = case.observe(40)
    early = next(row for row in report["deadlines"] if row["target_ms"] == 11000)
    late = next(row for row in report["deadlines"] if row["target_ms"] == 30000)
    assert report["opening_publication_slo"]["published_mode_count"] == 1
    assert early["publication"]["published_mode_count"] == 0
    assert early["publication"]["modes"]["mode"]["signal_id"] is None
    assert early["publication"]["modes"]["mode"]["publication_after_observation_count"] == 1
    assert early["execution"]["modes"]["mode"]["signal_id"] is None
    assert not early["passed"]
    assert late["publication"]["published_mode_count"] == 1


def test_daily_long_scan_reports_completion_clock_without_backdating(daily_case, monkeypatch):
    case = daily_case
    case.observe(-300)
    write(case.state / "opening_signal_latency.jsonl", [publication("mode", 31000)])
    fill_evidence(case, 32)
    moments = iter(case.gate + timedelta(seconds=value) for value in (11, 32, 43))

    class SimulatedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return next(moments)

    monkeypatch.setattr(case.audit, "datetime", SimulatedClock)
    report = case.audit.daily_audit(session_date="2026-10-14", state_dir=case.state,
        markets_dir=case.output, output_root=case.output)
    assert report["observation_started_at"] == (case.gate + timedelta(seconds=11)).isoformat()
    assert report["observed_at"] == (case.gate + timedelta(seconds=43)).isoformat()
    assessment = next(row for row in report["deadlines"] if row["target_ms"] == 11000)
    assert assessment["observed_at"] == report["observed_at"]
    assert assessment["deadline_at"] == (case.gate + timedelta(seconds=11)).isoformat()
    assert assessment["current_mode_snapshot_observed_at"] == (
        case.gate + timedelta(seconds=32)).isoformat()
    assert not assessment["passed"]
    assert assessment["publication"]["modes"]["mode"]["artifact_published_at"] is None
    assert assessment["publication"]["modes"]["mode"]["publication_after_observation_count"] == 1
    assert report["opening_publication_slo"]["modes"]["mode"]["artifact_published_at"] == (
        case.gate + timedelta(seconds=31)).isoformat()


def test_daily_late_boot_cannot_fabricate_preopen_scope(daily_case):
    case = daily_case
    write(case.state / "opening_signal_latency.jsonl", [publication("mode", 500)])
    fill_evidence(case, 1)
    report = case.observe(60)
    assert not report["scope_matches_preopen"]
    assert report["state"] == "missed_or_unverified"


def test_daily_roster_change_cannot_shrink_away_a_missing_mode(daily_case):
    case = daily_case
    case.configs["missing"] = SimpleNamespace(**vars(case.configs["mode"]))
    case.observe(-300)
    case.configs["missing"].enabled = False
    write(case.state / "opening_signal_latency.jsonl", [publication("mode", 500)])
    fill_evidence(case, 1)
    report = case.observe(12)
    assert report["expected_markets"] == ["missing", "mode"]
    assert not report["scope_matches_preopen"]
    assert report["state"] == "missed_or_unverified"


@pytest.mark.parametrize("warm_run", ["current-owner", "previous-owner"])
def test_daily_retains_preparation_context_without_rebinding_an_old_warmup(daily_case, warm_run):
    case = daily_case
    path = case.audit.ROOT / "artifacts/discord_bot/service_status.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"updated_at": (case.gate - timedelta(seconds=301)).isoformat(),
        "run_id": "current-owner", "discord_connected": True, "core_health": "ready",
        "discord_gateway": {"status": "available", "heartbeat_ack_rtt_ms": 120.0,
            "sample_contract": "last_library_ack_rtt_ack_timestamp_unavailable_v1"},
        "startup_inference_warmup": {"run_id": warm_run, "status": "ready",
            "ready_count": 1, "market_count": 1, "model_cache_resident_ready": True,
            "markets": [{"market": "mode", "status": "ready"}]}}))
    report = case.observe(-300)
    context = report["owner_context"]
    assert context["state"] == "observed" and context["age_seconds"] == 1
    assert context["discord_gateway"]["heartbeat_ack_rtt_ms"] == 120.0
    assert "ack_timestamp_unavailable" in context["discord_gateway"]["sample_contract"]
    assert context["startup_inference_warmup"]["run_id"] == warm_run
    assert context["same_owner_resident_warmup_declared"] == (warm_run == "current-owner")


@pytest.mark.parametrize("problem", ["replay", "missing_fills", "corrupt_attempt"])
def test_daily_never_hides_missing_corrupt_or_replay_evidence(daily_case, problem):
    case = daily_case
    case.observe(-300)
    write(case.state / "opening_signal_latency.jsonl", [publication("mode", 500)])
    if problem != "missing_fills":
        fill_evidence(case, 1, replay=problem == "replay")
    if problem == "corrupt_attempt":
        with (case.state / "opening_signal_latency.jsonl").open("a") as handle:
            handle.write("broken row\n")
    report = case.observe(12)
    assert report["state"] == "missed_or_unverified"
    if problem != "replay":
        assert report["evidence_errors"]


def test_daily_closed_calendar_does_not_count_as_a_trading_day_failure(daily_case, monkeypatch):
    case = daily_case
    monkeypatch.setattr(case.market_status, "verified_tw_stock_session_day", lambda *a, **k: (False, "official holiday"))
    report = case.observe(12)
    assert report["state"] == "calendar_closed_or_unverified"
    assert "deadlines" not in report


@pytest.mark.parametrize("broken", ["not json", '{"markets": []}', '{"markets": ["mode", "mode"]}'])
def test_daily_corrupt_scope_is_retained_and_cannot_pass(daily_case, broken):
    case = daily_case
    case.observe(-300)
    scope_path = case.output / "2026-10-14/scope.json"
    scope_path.write_text(broken)
    write(case.state / "opening_signal_latency.jsonl", [publication("mode", 500)])
    fill_evidence(case, 1)
    report = case.observe(12)
    assert report["state"] == "missed_or_unverified"
    assert report["expected_markets"] == ["mode"]
    assert any(row.startswith("preopen_scope_") for row in report["evidence_errors"])
    assert scope_path.read_text() == broken


def test_daily_malformed_override_is_visible_without_dropping_mode(daily_case):
    case = daily_case
    path = case.audit.ROOT / "artifacts/discord_bot/state.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"markets": {"mode": None}}))
    report = case.observe(-300)
    assert report["expected_markets"] == ["mode"]
    assert report["evidence_errors"] == ["invalid_market_override:mode"]
    assert report["state"] == "scope_unverified"


@pytest.mark.parametrize("changes", [
    {"captured_before_open": "true"},
    {"observed_at": "2026-10-14T09:00:01+08:00"},
    {"observed_at": "2026-10-14T08:55:00"},
    {"observed_at": "2026-10-13T08:55:00+08:00"},
])
def test_daily_preopen_flag_does_not_replace_original_clock(daily_case, changes):
    case = daily_case
    case.observe(-300)
    path = case.output / "2026-10-14/scope.json"
    scope = json.loads(path.read_text())
    scope.update(changes)
    path.write_text(json.dumps(scope))
    write(case.state / "opening_signal_latency.jsonl", [publication("mode", 500)])
    fill_evidence(case, 1)
    assert case.observe(12)["state"] == "missed_or_unverified"


def test_daily_module_import_does_not_load_discord_torch_or_provider(tmp_path):
    import subprocess
    import sys
    subprocess.run([sys.executable, "-c", "import sys; import scripts.audit_tw_opening_latency; "
        "assert not ({'torch', 'services.discord_bot.bot', 'stockagent.live.quote_provider'} & sys.modules.keys())"],
        check=True, timeout=20)


def test_daily_new_standard_analysis_does_not_initialize_a_provider_or_gpu(tmp_path):
    import subprocess
    import sys
    source = tmp_path / "empty.jsonl"
    source.write_text("")
    subprocess.run([sys.executable, "-c",
        "import sys; from pathlib import Path; "
        "from scripts.audit_tw_opening_latency import opening_coverage_milestones; "
        f"opening_coverage_milestones(Path({str(source)!r}), '2026-10-13', ['A']); "
        "assert not ({'torch', 'services.discord_bot.bot', 'stockagent.live.quote_provider'} & sys.modules.keys())"],
        check=True, timeout=20)


def test_daily_native_units_are_read_only_observers_with_scoped_install():
    from pathlib import Path
    service = Path("deploy/systemd/stockagent-tw-opening-audit.service.in").read_text()
    timer = Path("deploy/systemd/stockagent-tw-opening-audit.timer.in").read_text()
    installer = Path("scripts/install_discord_bot_service.sh").read_text()
    assert "--daily" in service and "Type=oneshot" in service
    assert "PrivateNetwork=true" in service and "ProtectSystem=strict" in service
    assert "ReadWritePaths=@REPO_ROOT@/artifacts/live" in service
    assert "CPUWeight=10" in service and "IOWeight=10" in service
    assert "Requires=" not in service and "PartOf=" not in service
    assert "08:55:00 Asia/Taipei" in timer and "09:00:11 Asia/Taipei" in timer
    assert "09:16:00 Asia/Taipei" in timer
    assert "09:00:31 Asia/Taipei" in timer and "13:40:00 Asia/Taipei" in timer
    assert "Persistent=true" in timer and "RandomizedDelaySec=0" in timer
    scoped = installer.split('if [[ "$OPENING_AUDIT_ONLY" == true ]]; then')[-1].split("fi", 1)[0]
    assert 'systemctl restart "$SERVICE_NAME"' not in scoped
    assert '--opening-audit-only' in installer
    phase_service = Path("deploy/systemd/stockagent-tw-quote-phase-benchmark.service.in").read_text()
    phase_timer = Path("deploy/systemd/stockagent-tw-quote-phase-benchmark.timer.in").read_text()
    assert "--scheduled" in phase_service and "Type=oneshot" in phase_service
    assert "ReadWritePaths=@REPO_ROOT@/artifacts/operations" in phase_service
    assert "CPUWeight=10" in phase_service and "IOWeight=10" in phase_service
    assert "Requires=" not in phase_service and "PartOf=" not in phase_service
    assert "Mon..Fri *-*-* 10:30:00 Asia/Taipei" in phase_timer
    assert "Mon..Fri *-*-* 13:40:00 Asia/Taipei" in phase_timer
    assert "Persistent=false" in phase_timer and "RandomizedDelaySec=0" in phase_timer
    assert "10:31:00 Asia/Taipei" in timer and "15:10:00 Asia/Taipei" in timer


def test_phase_latency_separates_full_scope_delta_no_print_and_failures(tmp_path):
    from hashlib import sha256
    from scripts.audit_tw_opening_latency import quote_session_phase
    symbols = ["A", "B"]
    path = tmp_path / "phase.jsonl"
    base = {"job_id": "full", "owner_pid": 1, "requested_count": 2}
    progress = {**base, "event": "coverage_progress", "measurement_clock": "provider_job_perf_counter_v1",
        "valid_open_count": 1, "observed_no_print_count": 1, "response_count": 2, "elapsed_ms": 12.5}
    stage = {"mis_requests": [{"http_headers_ms": 8., "body_read_ms": 1., "json_decode_ms": .5,
        "row_decode_ms": .25, "http_session_origin": "validated_prewarm_exclusive_handoff",
        "request_index": 0, "enqueued_offset_ms": .1, "request_started_offset_ms": .2,
        "headers_received_offset_ms": 8.2, "body_received_offset_ms": 9.2,
        "decoded_rows_ready_offset_ms": 9.95}], "mis_progress_spans": [{"callback_ms": 2.}],
        "mis_span_policy": "nested_local_wall_spans_overlap_http_not_additive_v1"}
    write(path, [event("mis", 1, event="started", requested_scope_sha256=sha256(b"A\nB").hexdigest(), **base),
        event("mis", 14, **progress), event("mis", 20, event="finished", state="complete", last_total_ms=18.,
            source_and_persistence_ms=19., transport_timing=stage, last_cache_merge_ms=.25,
            provider_call_offset_ms=.1, provider_invocation_at_taipei="2026-10-13T09:00:00.002+08:00",
            dispatch_telemetry_wait_ms=.2, dispatch_telemetry_recorded=False, **base),
        event("mis", 3600000, event="started", job_id="delta", owner_pid=1, requested_count=1),
        event("mis", 3600010, event="finished", job_id="delta", owner_pid=1, requested_count=1, state="failed", last_total_ms=4000.),
        event("mis", 18000000, event="started", job_id="close", owner_pid=1, requested_count=2),
        event("mis", 18000010, event="finished", job_id="close", owner_pid=1, state="failed", last_total_ms=4200.)])
    result = opening_coverage_milestones(path, "2026-10-13", symbols)["provider_phase_latency"]
    assert result["contract"] == "quote_phase_full_scope_per_job_latency_v3"
    opening = result["phases"]["opening"]["mis"]
    assert opening["full_scope_jobs"] == 1
    job = opening["jobs"][0]
    assert job["first_observation_response_ms"] == job["observation_response_coverage_ms"]["1.0"] == 12.5
    assert job["first_valid_open_ms"] == job["resolved_coverage_ms"]["1.0"] == 12.5
    assert "1.0" not in job["positive_coverage_ms"]
    all_percent = job["all_percent_completion_ms"]
    assert set(all_percent["response"]) == {str(p) for p in range(1, 101)}
    assert all_percent["response"]["100"] == all_percent["resolved"]["100"] == 12.5
    assert all_percent["positive_open"]["50"] == 12.5 and all_percent["positive_open"]["51"] is None
    assert job["unknown_count"] == 0 and job["source_and_persistence_ms"] == 19.
    assert job["stage_timing"] == {"transport_timing": stage, "last_cache_merge_ms": .25,
        "provider_call_offset_ms": .1, "dispatch_telemetry_wait_ms": .2, "dispatch_telemetry_recorded": False}
    assert job["stage_timing_boundary"] == "nested_wall_spans_overlap_not_additive_v1"
    assert job["provider_invocation_after_open_ms"] == 2.
    assert job["provider_invocation_boundary"] == "provider_function_entry_not_http_wire_or_exchange_publish"
    intraday = result["phases"]["intraday"]["mis"]
    assert intraday["full_scope_jobs"] == 0 and intraday["failed_or_degraded_jobs"] == 1
    assert intraday["source_duration_percentiles_ms"]["0.99"] == 4000.
    assert intraday["jobs"][0]["stage_timing"] == {}  # Legacy is unmeasured, not zero.
    assert result["phases"]["postclose"]["mis"]["failed_or_degraded_jobs"] == 1
    assert quote_session_phase(datetime.fromisoformat("2026-10-13T01:00:00+00:00")) == "opening"
    with pytest.raises(ValueError, match="aware"):
        quote_session_phase(datetime(2026, 10, 13, 9))


def test_full_raw_payload_with_stale_rows_is_not_full_validated_prices(tmp_path):
    from hashlib import sha256
    path = tmp_path / "raw-scope.jsonl"
    base = {"job_id": "one", "owner_pid": 1, "requested_count": 2}
    snapshot = full_snapshot(1200, ["A"], {"other_session_rows": ["B"]},
        received_at_taipei="2026-10-13T09:00:01+08:00",
        validated_at_taipei="2026-10-13T09:00:01.100+08:00")
    snapshot.update(base)
    write(path, [event("finmind_snapshot", 1, event="started",
        requested_scope_sha256=sha256(b"A\nB").hexdigest(), **base), snapshot,
        event("finmind_snapshot", 1300, event="coverage_progress",
            measurement_clock="provider_job_perf_counter_v1", elapsed_ms=1290.,
            valid_open_count=1, observed_no_print_count=0, response_count=1, **base),
        event("finmind_snapshot", 1400, event="finished", state="complete", last_total_ms=1390., **base)])
    group = opening_coverage_milestones(path, "2026-10-13", list("AB"))["provider_phase_latency"]["phases"]["opening"]["finmind_snapshot"]
    job = group["jobs"][0]
    assert group["full_raw_response_observed_jobs"] == 1
    assert group["full_positive_observed_jobs"] == group["full_resolved_observed_jobs"] == 0
    assert "1.0" not in job["observation_response_coverage_ms"]
    raw = job["raw_payload_coverage"]
    assert raw["response_count"] == 2 and raw["valid_open_count"] == 1 and raw["absent_count"] == 0
    assert raw["rejected_counts"] == {"other_session_rows": 1}
    assert raw["received_after_open_ms"] == 1000. and raw["validated_after_open_ms"] == 1100.
    assert job["first_valid_open_ms"] == 1290. and not job["failure_reasons"]


@pytest.mark.parametrize("corrupt", [False, True])
def test_phase_audit_reads_packed_observations_and_rejects_broken_layout(tmp_path, corrupt):
    from stockagent.live.opening_price_journal import pack_observation_details
    symbols = [f"A{i}" for i in range(128)]
    rows = [{"symbol": symbol, "state": "valid_open", "source": "fixture", "open_price": 100.,
        "available": True, "market_timestamp_ms": 1, "received_timestamp_ms": 2, "simtrade": False}
        for symbol in symbols]
    observation = event("source", 50, **pack_observation_details({"observations": rows}))
    if corrupt:
        observation["observations"][-1].pop()
    path = tmp_path / "packed.jsonl"
    write(path, [observation])
    result = opening_coverage_milestones(path, "2026-10-13", symbols)
    assert result["malformed_lines"] == int(corrupt)
    assert result["milestones"][0]["valid_open_count"] == (0 if corrupt else 128)
    assert result["state"] == ("degraded" if corrupt else "observed")


@pytest.mark.parametrize("status,transport,error,expected", [
    (403, {"http_failure_phase": "http_status"}, "HTTPError", "permission_or_subscription"),
    (429, {}, "HTTPError", "provider_rate_limit"),
    (None, {"mis_failure_phase_counts": {"connect_tls_or_response_headers": 4}}, None, "connection_or_headers_no_http_response"),
    (None, {"mis_failure_phase_counts": {"schema_validation": 1}}, None, "response_body_or_validation"),
    (None, {"mis_connection_prewarm": {"ready": False, "performed": True,
        "elapsed_ms": 700., "error_type": "ConnectionError", "url": "never-retain"}}, "RuntimeError", "connection_or_headers_no_http_response"),
    (None, {"http_failure_phase": "json_decode"}, "ValueError", "response_body_or_validation"),
    (None, {"mis_http_error_statuses": None, "mis_failure_phase_counts": []}, None, "unclassified_failure_not_zero_latency"),
])
def test_phase_failure_classification_preserves_samples_without_guessing_network_cause(
        tmp_path, status, transport, error, expected):
    path = tmp_path / "failure.jsonl"
    write(path, [event("source", 1, event="started", job_id="one", requested_count=1),
        event("source", 100, event="finished", job_id="one", state="failed", last_total_ms=99.,
            http_status=status, error_type=error, transport_timing=transport,
            input_flush_policy="no_source_observations_consumer_retains_scope_barrier_v1")])
    group = opening_coverage_milestones(path, "2026-10-13", ["A"])["provider_phase_latency"]["phases"]["opening"]["source"]
    assert group["failure_reason_counts"] == {expected: 1}
    assert group["source_duration_percentiles_ms"]["0.99"] == 99.
    job = group["jobs"][0]
    assert job["raw_payload_coverage"] is None and job["first_observation_response_ms"] is None
    assert job["stage_timing"]["input_flush_policy"].startswith("no_source_observations")
    assert "never-retain" not in json.dumps(group)


def test_completed_partial_source_still_exposes_failed_requests(tmp_path):
    path = tmp_path / "partial.jsonl"
    write(path, [event("official_mis", 1, event="started", job_id="partial", requested_count=2),
        event("official_mis", 100, event="finished", job_id="partial", state="complete", last_total_ms=99.,
            transport_timing={"mis_failed_request_count": 1,
                "mis_failure_phase_counts": {"connect_tls_or_response_headers": 1}})])
    group = opening_coverage_milestones(path, "2026-10-13", list("AB"))["provider_phase_latency"]["phases"]["opening"]["official_mis"]
    assert group["failed_or_degraded_jobs"] == 0  # Job completion is not full request success.
    assert group["failure_reason_counts"] == {"connection_or_headers_no_http_response": 1}
    assert group["source_duration_percentiles_ms"]["0.99"] == 99.


@pytest.mark.parametrize("damage", [None, "not_object", "bad_arm", "future", "wrong_day"])
def test_running_scheduled_browser_retains_original_arm_without_claiming_completion(tmp_path, damage):
    from scripts.audit_tw_opening_latency import _scheduled_browser_observation
    day = "2026-11-12"
    folder = tmp_path / day
    folder.mkdir()
    start = {"contract": "owned_native_dashboard_browser_probe_v1", "status": "starting",
        "started_at_utc": "2026-11-12T00:58:30+00:00",
        "scheduled_observation": {"state": "armed", "session_date": day}}
    if damage == "not_object":
        start = []
    elif damage == "bad_arm":
        start["scheduled_observation"] = ["armed"]
    elif damage == "future":
        start["started_at_utc"] = "2026-11-12T02:00:00+00:00"
    elif damage == "wrong_day":
        start["scheduled_observation"]["session_date"] = "2026-11-11"
    path = folder / "001.json.start.json"
    path.write_text(json.dumps(start))
    # A later success must not replace the first scheduled observer.
    (folder / "002.json.launch.json").write_text('{}')
    result = _scheduled_browser_observation(day, {}, [],
        observed_at=datetime.fromisoformat("2026-11-12T01:01:00+00:00"), browser_root=tmp_path)
    assert result["state"] == ("scheduled_browser_in_progress" if damage is None else "invalid_browser_evidence")
    assert result["strict_exchange_clock_one_second_proven"] is None
    if damage is None:
        assert result["candidate_launch_count"] == 2
        assert result["start_receipt"] == str(path)


def _browser_end_to_end_fixture():
    import hashlib
    from stockagent.live.public_dashboards import public_paper_signal_key

    session = "2026-10-14"
    gate = datetime.fromisoformat(session + "T09:00:00+08:00")
    gate_ms = int(gate.timestamp() * 1000)
    mono = 5_000_000_000_000

    def clock(delta):
        before = mono + delta * 1_000_000
        return {"wallUnixMs": gate_ms + delta, "monotonicBeforeNs": str(before),
                "monotonicAfterNs": str(before + 1000)}

    launch = {"contract": "owned_native_dashboard_browser_probe_v1", "status": "passed",
        "url": "https://penguin72487.dpdns.org/tw-day-trade/", "simulation_only": True,
        "broker_orders": False, "ledger_writes": False,
        "started_at_utc": "2026-10-14T00:58:30+00:00", "finished_at_utc": "2026-10-14T01:16:00+00:00",
        "scheduled_observation": {"state": "armed", "session_date": session,
                                  "scheduled_at_taipei": "2026-10-14T08:58:30+08:00"}}
    publication, progress = {"expected_mode_count": 6, "modes": {}}, []
    events = [{"contract": "observer_clock_anchor_v1", **clock(-100)}]
    for index in range(6):
        market, signal, run = f"mode{index}", f"signal{index}", "engine-1"
        publication["modes"][market] = {"state": "published", "signal_id": signal,
            "artifact_published_at": (gate + timedelta(milliseconds=200)).isoformat()}
        progress.append({"market": market, "signal_id": signal, "session_date": session,
            "contract": "state_fsync_then_paper_target_progress_v1",
            "measurement_boundary": "paper_target_quantities_after_state_commit_not_broker_fill",
            "clock_basis": "engine_publication_clock_not_economic_event",
            "recorded_at": (gate + timedelta(milliseconds=400)).isoformat(),
            "state_revision": 7, "engine_run_id": run, "simulation_only": True,
            "production_order_possible": False, "live_execution_eligible": True,
            "simulation_replay": False, "entry_fill_policy": "causal_best_quote",
            "entry_requested_shares": 1000, "entry_filled_shares": 1000,
            "entry_unfilled_shares": 0, "pending_entry_shares": 0,
            "pending_entry_source_count": 0, "unsized_entry_target_count": 0,
            "signal_registration_committed": True, "signal_reason_counts": {},
            "entry_fill_outcome": "filled"})
        correlation = {"market": market, "sessionDate": session,
            "signalKey": public_paper_signal_key({"market": market, "session_date": session, "signal_id": signal}),
            "engineGeneration": hashlib.sha256(("public_paper_engine_v1:" + run).encode()).hexdigest()[:32],
            "stateRevision": 8, "viewEvidence": "status_mode_snapshot", "entryCountsVisible": True,
            "entryRequestedShares": 1000, "entryFilledShares": 1000, "entryUnfilledShares": 0,
            "clockBasis": "browser_monotonic_foreground_double_raf_opportunity_not_physical_pixel"}
        events.append({"receivedAtUnixMs": gate_ms + 700, "observerClock": clock(700),
            "browserRecord": {"route": "/tw-day-trade/", "kind": "render", "action": "status_revision_paint",
                "eventType": "revision_applied", "observedAt": gate_ms + 650, "correlation": correlation}})
    events.append({"contract": "observer_clock_anchor_v1", **clock(900)})
    observed = datetime.fromisoformat(session + "T10:31:00+08:00")
    return session, publication, progress, launch, events, observed


def test_browser_end_to_end_requires_six_matching_visible_fsynced_targets_and_honest_clock():
    from copy import deepcopy
    from scripts.audit_tw_opening_latency import opening_browser_end_to_end

    session, publication, progress, launch, events, observed = _browser_end_to_end_fixture()
    def assess(p=publication, rows=progress, receipt=launch, samples=events):
        return opening_browser_end_to_end(session, p, rows, receipt, samples, observed_at=observed)

    result = assess()
    assert result["same_document_from_before_open"] is False
    gate_ms = int(datetime.fromisoformat(session+"T09:00:00+08:00").timestamp()*1000)
    doc = {"contract":"public_opening_same_document_v1","documentId":"loader-1","samePublicUrl":True,"topDocumentChanges":0}
    armed,done = dict(doc,phase="armed",wallUnixMs=gate_ms-1000),dict(doc,phase="finished",wallUnixMs=gate_ms+750)
    assert assess(samples=[armed,*events,done])["same_document_from_before_open"] is True
    for invalid in (dict(done,topDocumentChanges=1),dict(done,documentId="loader-2"),dict(done,samePublicUrl=False)):
        assert assess(samples=[armed,*events,invalid])["same_document_from_before_open"] is False
    assert result["state"] == "observed"
    assert result["observed_mode_count"] == 6
    assert result["all_modes_received_from_open_upper_bound_ms"] == 700
    assert result["under_one_second_on_local_host_clock"] is True
    assert result["strict_exchange_clock_one_second_proven"] is None
    assert result["broker_fill_claim"] is False

    for field, value in (("signalKey", "other"), ("engineGeneration", "other"),
                         ("stateRevision", 6), ("entryCountsVisible", False),
                         ("entryFilledShares", 999), ("sessionDate", "2026-10-13")):
        bad = deepcopy(events)
        bad[1]["browserRecord"]["correlation"][field] = value
        assert assess(samples=bad)["state"] == "unverified"
    bad = deepcopy(progress)
    bad[0]["simulation_replay"] = True
    assert assess(rows=bad)["state"] == "unverified"
    bad = deepcopy(progress)
    bad[0]["pending_entry_source_count"] = 1
    assert assess(rows=bad)["state"] == "unverified"
    bad = deepcopy(launch)
    bad["status"] = "failed"
    assert assess(receipt=bad)["state"] == "unverified"
    bad = deepcopy(events)
    bad[0]["wallUnixMs"] -= 100
    assert not assess(samples=bad)["clock"]["stable"]
    assert assess(samples=events[1:])["under_one_second_on_local_host_clock"] is None


def test_opening_clock_discontinuity_is_visible_even_without_a_matching_fill():
    from scripts.audit_tw_opening_latency import opening_browser_end_to_end

    session, publication, progress, launch, events, observed = _browser_end_to_end_fixture()
    gate_ms = int(datetime.fromisoformat(session + "T09:00:00+08:00").timestamp() * 1000)
    base = 5_000_000_000_000
    # Continue the original 900 ms anchor with one sample per second. A later
    # half-second wall rollback remains observable even when no target fills.
    for delta in range(1900, 61900, 1000):
        wall = gate_ms + delta - (500 if delta >= 14900 else 0)
        before = base + delta * 1_000_000
        events.append({"contract": "observer_clock_anchor_v1", "wallUnixMs": wall,
                       "monotonicBeforeNs": str(before), "monotonicAfterNs": str(before + 1000)})
    result = opening_browser_end_to_end(session, publication, [], launch, events, observed_at=observed)
    assert result["state"] == "unverified"
    assert result["clock"]["reason"] == "no_visible_full_target_evidence"
    assert result["opening_minute_clock"]["stable"] is False
    assert result["opening_minute_clock"]["wall_monotonic_span_ms"] == 500.0
    assert result["opening_minute_clock"]["boundary"].endswith("not_exchange_or_UTC_calibration")

    # Absent minute-spanning samples are not evidence of a stable clock.
    short = opening_browser_end_to_end(session, publication, progress, launch,
                                       events[:8], observed_at=observed)
    assert short["opening_minute_clock"]["stable"] is False
    assert short["opening_minute_clock"]["reason"] == "missing_bracketing_clock_samples"


@pytest.mark.parametrize("reason,expected", [("pre_response_peer_close", True),
    ("transient_gateway_502", True), ("https://private.invalid/?key=secret", False),
    ("untrusted exception text", False), (502, False), (None, False)])
def test_fast_retry_reason_is_a_closed_safe_enum(reason, expected):
    from scripts import audit_tw_opening_latency as audit
    assert audit._safe_mis_request_fact("fast_retry_reason", reason) is expected
