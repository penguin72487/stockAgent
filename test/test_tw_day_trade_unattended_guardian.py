import json
from argparse import Namespace
from datetime import datetime, time as datetime_time
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from scripts import check_outside_tw_opening_resource_window as opening_window
from scripts import check_stockagent_time_sync as time_sync
from scripts import check_tw_day_trade_unattended_health as guardian


ROOT = Path(__file__).resolve().parents[1]
_REAL_OPEN_HYPERV_CLOCK = time_sync._open_hyperv_clock


@pytest.fixture(autouse=True)
def _never_inspect_or_mutate_the_test_hosts_kernel_clock(monkeypatch):
    monkeypatch.setattr(time_sync, "_open_hyperv_clock", lambda: None)
    monkeypatch.setattr(time_sync, "_kernel_time_discipline", lambda: {
        "tick_us": 10000, "nominal_tick_us": 10000, "frequency_ppm": 0.0, "status": 0,
    })


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_postclose_maintenance_requires_current_formal_jobs_and_measured_completion(tmp_path):
    at = datetime.fromisoformat("2026-12-11T20:00:00+08:00")
    file = tmp_path / "backfill.json"
    worker = {"status": "ready", "failed_count": 0, "running_count": 0}
    def proof(payload, *, summary=worker):
        file.write_text(json.dumps({"jobs": payload}), encoding="utf-8")
        return guardian._postclose_maintenance_proof(
            summary, receipt_path=file, session_state="open", observed=at, expected=("a", "b"))

    def job(market, date="2026-12-11", **overrides):
        key = f"{date}:{market}:artifact_backfill"
        return key, {"key": key, "market": market, "status": "ready",
                     "started_at": f"{date}T13:40:00+08:00", "completed_at": f"{date}T14:00:00+08:00", **overrides}

    current = dict([job("a"), job("b")])
    assert proof(current)["ready"] is True
    deferred = proof(current, summary={**worker, "status": "waiting_source", "worker_status":"waiting_source",
        "worker_reason":"factorized_projection_in_progress", "cache_worker_status":"complete"})
    assert deferred["session_jobs"]["ready"] is True and deferred["ready"] is False
    assert deferred["worker_observation"] == {"ready": False, "status": "waiting_source", "formal_history":"waiting_source",
        "formal_history_reason":"factorized_projection_in_progress", "signal_cache":"complete"}
    assert not proof(current, summary={**worker, "running_count": "0"})["ready"]
    assert not proof(current, summary={**worker, "status": "running"})["ready"]
    for case in ({}, dict([job("a"), job("b", "2026-12-10")]),
                 dict([job("a"), job("b", status="waiting_source")]),
                 dict([job("a"), job("b", key="another-formal-job")]),
                 dict([job("a"), job("b", completed_at="2026-12-11T06:00:00")]),
                 dict([job("a"), job("b", completed_at="2026-12-11T22:00:00+08:00")]),
                 dict([job("a"), job("b", completed_at="2026-12-11T13:39:00+08:00")]),
                 dict([job("a"), job("b", started_at="2026-12-11T09:00:00+08:00", completed_at="2026-12-11T09:10:00+08:00")])):
        result = proof(case)
        assert result["status"] == "current_session_jobs_unverified" and not result["ready"]
        assert "b" in result["session_jobs"]["unfinished"]


@pytest.mark.parametrize("state,time,label,worker_ok", [
    ("open", "13:39:59", "not_due", True), ("closed", "23:00:00", "not_applicable", True),
    ("unknown", "20:00:00", "calendar_unknown", False),
])
def test_postclose_before_cut_and_holiday_never_require_new_jobs(monkeypatch, state, time, label, worker_ok):
    monkeypatch.setattr(guardian, "_json", lambda _: pytest.fail("unexpected history read"))
    res = guardian._postclose_maintenance_proof({"status": "ready", "failed_count": 0, "running_count": 0},
        receipt_path=Path("not-read"), session_state=state,
        observed=datetime.fromisoformat(f"2026-12-11T{time}+08:00"), expected=("a",))
    assert res["session_jobs"]["ready"] is None and res["session_jobs"]["state"] == label
    assert res["session_jobs"]["modes"] == {} and not res["session_jobs"]["unfinished"]
    assert res["ready"] is worker_ok


def test_retention_only_prunes_regular_guardian_receipts(tmp_path):
    from datetime import timedelta

    now = datetime.now()
    old, recent = (tmp_path / x.strftime("%Y%m%dT%H%M%S%f.json")
                   for x in (now - timedelta(days=2), now))
    unrelated = tmp_path / "manual-incident.json"
    for path in (old, recent, unrelated):
        path.touch()
    os.utime(old, (now.timestamp() - 2 * 86400,) * 2)
    link = tmp_path / (now + timedelta(seconds=1)).strftime("%Y%m%dT%H%M%S%f.json")
    link.symlink_to(unrelated)
    directory = tmp_path / (now + timedelta(seconds=2)).strftime("%Y%m%dT%H%M%S%f.json")
    directory.mkdir()

    guardian._prune_managed_runs(tmp_path, max_files=1, max_age_days=1)

    assert not old.exists() and recent.is_file()
    assert unrelated.is_file() and link.is_symlink() and directory.is_dir()


def test_prior_terminal_source_arrival_is_detected_without_applying_any_position(tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_service_sync as sync
    from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT

    raw = tmp_path / "raw"
    source = raw / "twse_daily_ohlcv" / "2026-11-27.json"
    source.parent.mkdir(parents=True)
    session, market = "2026-11-27", "mode"
    position = {"signed_shares": -1000, "symbol": "2330",
                "closing_auction_order_status": "waiting_valid_terminal_close_source"}
    state = {"modes": {market: {"session_date": session, "positions": {"one": position},
        "terminal_close_contract": TERMINAL_CLOSE_UNLIMITED_CONTRACT}}}
    pending = {market: {"session_date": session, "open_positions": 1}}
    monkeypatch.setattr(sync, "capture_committed_paper_inputs", lambda path: ({"state_revision": 4}, state, {}))
    def observe():
        return guardian._observe_prior_terminal_sources(pending, state_root=tmp_path / "ledger", raw_root=raw)

    assert observe()["state"] == "source_evidence_pending"
    fields = ["證券代號", "收盤價", "成交股數"]
    source.write_text(json.dumps({"date": "20261126", "stat": "OK",
        "tables": [{"fields": fields, "data": [["2330", "1000", 1000]]}]}))
    yesterday = observe()
    assert yesterday["valid_close_price_rows"] == 0
    assert yesterday["source_sessions"][session]["errors"]["twse"] == "ValueError"
    for volume in (0, 1000):
        source.write_text(json.dumps({"date": "20261127", "stat": "OK",
            "tables": [{"fields": fields, "data": [["2330", "1000", volume]]}]}))
        report = observe()
        assert report["valid_close_price_rows"] == (1 if volume else 0)
        assert report["broker_terminal_reconciliation_verified"] is False
        assert report["auto_apply"] is report["ledger_modified"] is False
    assert report["state"] == "price_evidence_available_reconciliation_unapplied"
    assert position["signed_shares"] == -1000 and not (raw / ".close_evidence").exists()


def test_opening_recovery_distinguishes_postclose_source_wait_from_execution():
    day = "2026-12-03"
    eligible = f"{day}T13:35:00+08:00"
    query = {"requested_union_symbols": 14, "resolved_union_symbols": 0, "unresolved_union_symbols": 14,
             "provider_policy_deferred": True, "deferred_until_taipei": eligible,
             "remote": {"trading_date": day, "deferred_until_taipei": eligible}}
    ledger = {"session_date": day, "query_contract": "bounded_incremental_per_mode_source_queries_v3",
              "simulation_only": True, "production_order_possible": False, "prices": {},
              "updated_at": f"{day}T11:15:00+08:00", "query_receipt": query}

    def classify(payload, clock="11:16:00"):
        return guardian._missed_opening_source_observation(payload, session_date=day,
            observed=datetime.fromisoformat(f"{day}T{clock}+08:00"))

    proof = classify(ledger)
    assert (proof["state"], proof["missing_symbols"], proof["postclose_candidate_only"]) == ("provider_window_deferred", 14, True)
    assert proof["live_entry_cutoff"] == f"{day}T13:20:00+08:00"
    assert proof["execution_proven"] is proof["broker_fill_proven"] is False
    assert classify(ledger, "13:36:00")["state"] == "awaiting_provider_refresh"
    assert classify({**ledger, "production_order_possible": True})["state"] == "receipt_unverified"
    assert classify({**ledger, "updated_at": "2026-12-02T11:15:00+08:00"})["state"] == "receipt_unverified"
    assert classify({**ledger, "query_receipt": {**query, "requested_union_symbols": 15}})["state"] == "receipt_unverified"
    assert classify({**ledger, "query_receipt": {**query, "remote": {**query["remote"],
        "trading_date": "2026-12-02"}}})["state"] == "receipt_unverified"

    filled_input = {**ledger, "prices": {f"symbol{i}": {} for i in range(14)},
        "query_receipt": {**query, "unresolved_union_symbols": 0, "resolved_union_symbols": 14}}
    verified_source = classify(filled_input)
    assert verified_source["state"] == "source_covered_execution_unverified"
    assert verified_source["execution_proven"] is False


def test_runtime_ack_and_ledger_integrity_are_distinct_without_weakening_gate():
    markets = list(guardian.EXPECTED_MARKETS)
    engine = {"simulation_only": True, "production_order_possible": False,
              "enabled_markets": markets, "ledger_integrity_ready": False}
    discord = {"simulation_only": True, "production_order_possible": False,
               "discord_connected": True, "day_trade_markets": markets,
               "scheduled_day_trade_markets": markets}
    checks = guardian._runtime_sync_checks(
        engine, discord, engine_age=1.0, discord_age=1.0,
        acknowledgement={"matched": True},
    )
    assert checks["revision_acknowledged"] is True
    assert checks["ledger_integrity"] is False
    assert not all(checks.values())
    engine["ledger_integrity_ready"] = True
    assert all(guardian._runtime_sync_checks(
        engine, discord, engine_age=1.0, discord_age=1.0,
        acknowledgement={"matched": True},
    ).values())


@pytest.mark.parametrize("changed", [
    {"engine_age": None}, {"engine_age": 21.0}, {"discord_age": None},
    {"discord_age": 21.0}, {"acknowledgement": {"matched": False}},
])
def test_runtime_readiness_still_fails_closed_for_stale_or_unmatched_services(changed):
    markets = list(guardian.EXPECTED_MARKETS)
    engine = {"simulation_only": True, "production_order_possible": False,
              "enabled_markets": markets, "ledger_integrity_ready": True}
    discord = {"simulation_only": True, "production_order_possible": False,
               "discord_connected": True, "day_trade_markets": markets,
               "scheduled_day_trade_markets": markets}
    values = {"engine_age": 1.0, "discord_age": 1.0,
              "acknowledgement": {"matched": True}, **changed}
    assert not all(guardian._runtime_sync_checks(engine, discord, **values).values())


def test_dashboard_reachability_does_not_hide_unverified_ledger():
    status = {"ready": True, "payload": {"simulation_only": True,
              "production_order_possible": False, "ledger_integrity": {"ready": False}}}
    checks = guardian._public_surface_checks(status, {"ready": True})
    assert checks == {"endpoints_reachable": True, "paper_contract": True,
                      "ledger_integrity": False}
    assert not all(checks.values())
    status["payload"]["ledger_integrity"] = {"ready": True}
    assert all(guardian._public_surface_checks(status, {"ready": True}).values())


@pytest.mark.parametrize("observation, included, repair_needed", [
    ({"LoadState": "loaded", "UnitFileState": "enabled", "ActiveState": "inactive"}, True, True),
    ({"LoadState": "loaded", "UnitFileState": "enabled", "ActiveState": "failed"}, True, True),
    ({"LoadState": "loaded", "UnitFileState": "enabled", "ActiveState": "active"}, True, False),
    ({"LoadState": "loaded", "UnitFileState": "enabled", "ActiveState": "activating"}, True, False),
    ({"LoadState": "loaded", "UnitFileState": "enabled", "ActiveState": "unknown", "show_returncode": "1"}, True, False),
    ({"LoadState": "not-found", "ActiveState": "inactive"}, False, False),
    ({"LoadState": "loaded", "UnitFileState": "disabled", "ActiveState": "inactive"}, False, False),
    ({"LoadState": "loaded", "UnitFileState": "masked", "ActiveState": "failed"}, False, False),
    ({"LoadState": "loaded", "UnitFileState": "disabled", "ActiveState": "active"}, True, False),
])
def test_configured_public_ingress_is_observed_without_restarting_healthy_owners(
    monkeypatch, observation, included, repair_needed,
):
    tunnel = "stockagent-public-cloudflared.service"
    observed = []

    def show(unit):
        observed.append(unit)
        return observation if unit == tunnel else {"ActiveState": "active"}

    monkeypatch.setattr(guardian, "_systemctl_show", show)
    rows = guardian._required_service_observations()
    assert set(guardian.REQUIRED_SERVICES) <= rows.keys()
    assert (tunnel in rows) is included
    assert observed.count(tunnel) == 1
    if included:
        assert guardian._required_unit_repair_needed(rows[tunnel], timer=False) is repair_needed
    assert tunnel not in guardian.PAUSABLE_ACQUISITION_UNITS


@pytest.mark.parametrize("ledger", [None, {}, [], "invalid"])
def test_dashboard_missing_or_malformed_ledger_integrity_fails_closed(ledger):
    status = {"ready": True, "payload": {"simulation_only": True,
              "production_order_possible": False, "ledger_integrity": ledger}}
    checks = guardian._public_surface_checks(status, {"ready": True})
    assert checks["endpoints_reachable"] is True
    assert checks["ledger_integrity"] is False
    assert not all(checks.values())


def test_host_clock_uses_validated_bridge_without_changing_parent_environment(monkeypatch):
    signature = ("/verified/interop", 1, 2)
    monkeypatch.setenv("WSL_INTEROP", "/unverified/inherited")
    monkeypatch.setattr(time_sync, "_powershell_path", lambda: "host-clock")
    monkeypatch.setattr(time_sync, "_windows_interop_candidates", lambda: [signature])
    monkeypatch.setattr(time_sync, "_interop_signature", lambda _path: signature)
    real_popen = subprocess.Popen
    observed = []

    def spawn_clock(_command, **kwargs):
        observed.append(kwargs["env"]["WSL_INTEROP"])
        script = (
            "import sys,time\n"
            "print('READY',flush=True)\n"
            "for line in sys.stdin:\n"
            " print(int(time.time()*1000),flush=True)\n"
        )
        return real_popen([sys.executable, "-u", "-c", script], **kwargs)

    monkeypatch.setattr(time_sync.subprocess, "Popen", spawn_clock)
    result = time_sync._sample_windows_host_offset(samples=3)
    assert result["sample_count"] == 3
    assert abs(result["offset_seconds"]) < 0.1
    assert observed == [signature[0]]
    assert os.environ["WSL_INTEROP"] == "/unverified/inherited"


def test_host_clock_candidate_discovery_rejects_untrusted_and_deduplicates(
    monkeypatch, tmp_path,
):
    from stockagent.data_sync import windows_cold_io

    monkeypatch.setattr(windows_cold_io, "_INTEROP_DIRECTORY", tmp_path)
    monkeypatch.setenv("WSL_INTEROP", "/untrusted/inherited")
    for name in ("1_interop", "2_interop", "3_interop"):
        (tmp_path / name).touch()
    first = (str(tmp_path / "2_interop"), 1, 2)
    second = (str(tmp_path / "3_interop"), 1, 3)
    identities = {
        tmp_path / "1_interop": first,
        tmp_path / "2_interop": first,
        tmp_path / "3_interop": second,
    }
    monkeypatch.setattr(time_sync, "_interop_signature", lambda path: identities.get(Path(path)))
    assert time_sync._windows_interop_candidates() == [second, first]
    assert os.environ["WSL_INTEROP"] == "/untrusted/inherited"


def test_host_clock_candidates_use_numeric_recency_and_keep_explicit_caller_first(monkeypatch, tmp_path):
    from stockagent.data_sync import windows_cold_io
    monkeypatch.setattr(windows_cold_io, "_INTEROP_DIRECTORY", tmp_path)
    signatures = {}
    for name in ("1_interop", "9_interop", "10_interop", "100_interop"):
        path = tmp_path / name
        path.touch()
        signatures[path] = (str(path), 1, int(name.split("_", 1)[0]))
    monkeypatch.setattr(time_sync, "_interop_signature", lambda path: signatures.get(Path(path)))
    monkeypatch.delenv("WSL_INTEROP", raising=False)
    assert [Path(row[0]).name for row in time_sync._windows_interop_candidates()] == [
        "100_interop", "10_interop", "9_interop", "1_interop"]
    monkeypatch.setenv("WSL_INTEROP", str(tmp_path / "9_interop"))
    assert [Path(row[0]).name for row in time_sync._windows_interop_candidates()] == [
        "9_interop", "100_interop", "10_interop", "1_interop"]


def test_host_clock_allows_slow_startup_but_does_not_count_it_as_clock_offset(monkeypatch):
    signature = ("/verified/123_interop", 1, 2)
    monkeypatch.setattr(time_sync, "_interop_signature", lambda _: signature)
    real_popen = subprocess.Popen
    def spawn_clock(_command, **kwargs):
        script = (
            "import sys,time\n"
            "time.sleep(6.05)\n"
            "print('READY',flush=True)\n"
            "for line in sys.stdin:\n"
            " print(int(time.time()*1000),flush=True)\n"
        )
        return real_popen([sys.executable, "-u", "-c", script], **kwargs)
    monkeypatch.setattr(time_sync.subprocess, "Popen", spawn_clock)
    result = time_sync._sample_windows_clock_process(executable="host-clock", command="fixed",
        signature=signature, samples=3, deadline=time.monotonic() + 12)
    assert result["sampler_startup_ms"] >= 6000
    assert abs(result["offset_seconds"]) < .1
    assert result["round_trip_seconds"] < .2
    assert result["interop_bridge"] == signature[0]


def test_host_clock_retries_only_failed_bridge_handshake(monkeypatch):
    dead, good = ("/verified/dead", 1, 2), ("/verified/good", 1, 3)
    monkeypatch.setattr(time_sync, "_powershell_path", lambda: "host-clock")
    monkeypatch.setattr(time_sync, "_windows_interop_candidates", lambda: [dead, good])
    attempted = []

    def sample(**kwargs):
        attempted.append(kwargs["signature"])
        if kwargs["signature"] == dead:
            raise time_sync._WindowsClockHandshakeError("process exited")
        return {"offset_seconds": 0.0, "sample_count": kwargs["samples"]}

    monkeypatch.setattr(time_sync, "_sample_windows_clock_process", sample)
    assert time_sync._sample_windows_host_offset(samples=3)["sample_count"] == 3
    assert attempted == [dead, good]


def test_host_clock_retries_an_exited_process_with_another_bridge(monkeypatch):
    dead, good = ("/verified/dead", 1, 2), ("/verified/good", 1, 3)
    monkeypatch.setattr(time_sync, "_powershell_path", lambda: "host-clock")
    monkeypatch.setattr(time_sync, "_windows_interop_candidates", lambda: [dead, good])
    monkeypatch.setattr(time_sync, "_interop_signature", lambda path: dead if path == dead[0] else good)
    real_popen = subprocess.Popen
    attempted = []

    def spawn_clock(_command, **kwargs):
        bridge = kwargs["env"]["WSL_INTEROP"]
        attempted.append(bridge)
        script = (
            "import sys,time\n"
            "print('READY',flush=True)\n"
            "for line in sys.stdin:\n"
            " print(int(time.time()*1000),flush=True)\n"
        ) if bridge == good[0] else "raise SystemExit(7)"
        return real_popen([sys.executable, "-u", "-c", script], **kwargs)

    monkeypatch.setattr(time_sync.subprocess, "Popen", spawn_clock)
    assert time_sync._sample_windows_host_offset(samples=2)["sample_count"] == 2
    assert attempted == [dead[0], good[0]]


def test_host_clock_never_hides_measurement_failure_by_trying_another_bridge(monkeypatch):
    candidates = [("/verified/one", 1, 2), ("/verified/two", 1, 3)]
    monkeypatch.setattr(time_sync, "_powershell_path", lambda: "host-clock")
    monkeypatch.setattr(time_sync, "_windows_interop_candidates", lambda: candidates)
    attempted = []

    def sample(**kwargs):
        attempted.append(kwargs["signature"])
        raise RuntimeError("local clock changed during host clock sample")

    monkeypatch.setattr(time_sync, "_sample_windows_clock_process", sample)
    with pytest.raises(RuntimeError, match="local clock changed"):
        time_sync._sample_windows_host_offset(samples=3)
    assert attempted == candidates[:1]


def test_missing_trusted_bridge_fails_closed_without_clock_adjustment(monkeypatch):
    monkeypatch.setattr(time_sync, "_is_wsl", lambda: True)
    monkeypatch.setattr(time_sync, "_chrony_tracking", lambda: {})
    monkeypatch.setattr(time_sync, "_powershell_path", lambda: "host-clock")
    monkeypatch.setattr(time_sync, "_windows_interop_candidates", lambda: [])
    monkeypatch.setattr(time_sync.time, "clock_settime", lambda *_args: pytest.fail(
        "unverified Windows interop must never cause a clock step"
    ))
    result = time_sync.evaluate_time_sync(
        repair=True, max_offset_ms=500.0, max_repair_offset_seconds=300.0, samples=3,
    )
    assert result["ready"] is False
    assert result["repaired"] is False
    assert any("no trusted local WSL interop" in reason for reason in result["failures"])


def test_changed_bridge_identity_rejects_sample(monkeypatch):
    signature = ("/verified/interop", 1, 2)
    monkeypatch.setattr(time_sync, "_interop_signature", lambda _path: None)
    monkeypatch.setattr(time_sync.subprocess, "Popen", lambda *_a, **_k: pytest.fail(
        "must revalidate bridge identity before starting Windows"
    ))
    with pytest.raises(time_sync._WindowsClockHandshakeError, match="identity changed"):
        time_sync._sample_windows_clock_process(
            executable="host-clock", command="test", signature=signature,
            samples=3, deadline=time.monotonic() + 2.0,
        )


def test_wsl_host_clock_is_authoritative_even_when_chrony_is_unsynchronised(
    monkeypatch,
) -> None:
    monkeypatch.setattr(time_sync, "_is_wsl", lambda: True)
    monkeypatch.setattr(
        time_sync,
        "_chrony_tracking",
        lambda: {"stratum": 0, "leap_status": "Not synchronised"},
    )
    monkeypatch.setattr(
        time_sync,
        "_sample_windows_host_offset",
        lambda **_kwargs: {
            "source": "wsl_windows_host_clock",
            "offset_seconds": 0.012,
            "round_trip_seconds": 0.03,
            "sample_count": 3,
        },
    )

    payload = time_sync.evaluate_time_sync(
        repair=False,
        max_offset_ms=500.0,
        max_repair_offset_seconds=300.0,
        samples=3,
    )

    assert payload["ready"] is True
    assert payload["status"] == "ok"
    assert payload["simulation_schedule_authority"]["source"] == (
        "wsl_windows_host_clock"
    )
    assert payload["chrony_observation"]["leap_status"] == "Not synchronised"


def test_wsl_large_clock_offset_fails_closed_without_repair(monkeypatch) -> None:
    monkeypatch.setattr(time_sync, "_is_wsl", lambda: True)
    monkeypatch.setattr(time_sync, "_chrony_tracking", lambda: {})
    monkeypatch.setattr(
        time_sync,
        "_sample_windows_host_offset",
        lambda **_kwargs: {
            "source": "wsl_windows_host_clock",
            "offset_seconds": 2.0,
            "round_trip_seconds": 0.03,
            "sample_count": 3,
        },
    )

    payload = time_sync.evaluate_time_sync(
        repair=False,
        max_offset_ms=500.0,
        max_repair_offset_seconds=300.0,
        samples=3,
    )

    assert payload["ready"] is False
    assert payload["status"] == "failed"
    assert any("exceeds" in row for row in payload["failures"])


def test_wsl_uncertain_clock_does_not_step_the_system(monkeypatch) -> None:
    monkeypatch.setattr(time_sync, "_is_wsl", lambda: True)
    monkeypatch.setattr(time_sync, "_chrony_tracking", lambda: {})
    monkeypatch.setattr(time_sync, "_sample_windows_host_offset", lambda **_kwargs: {
        "source": "wsl_windows_host_clock", "offset_seconds": 0.7,
        "round_trip_seconds": 1.0, "uncertainty_seconds": 0.501,
        "sample_count": 3,
    })
    monkeypatch.setattr(time_sync.time, "clock_settime", lambda *_args: pytest.fail(
        "an uncertain measurement must not step the system clock"
    ))
    payload = time_sync.evaluate_time_sync(
        repair=True, max_offset_ms=500.0, max_repair_offset_seconds=300.0, samples=3,
    )
    assert payload["ready"] is False
    assert payload["repaired"] is False
    assert any("uncertainty" in row for row in payload["failures"])


@pytest.mark.parametrize("tick", [9625, 9994, 10026])
def test_abnormal_wsl_tick_does_not_pass_or_step_on_a_momentarily_correct_offset(monkeypatch, tick):
    monkeypatch.setattr(time_sync, "_is_wsl", lambda: True)
    monkeypatch.setattr(time_sync, "_chrony_tracking", lambda: {})
    monkeypatch.setattr(time_sync, "_kernel_time_discipline", lambda: {
        "tick_us": tick, "nominal_tick_us": 10000, "frequency_ppm": 34.0, "status": 0})
    monkeypatch.setattr(time_sync, "_sample_windows_host_offset", lambda **_kwargs: {
        "offset_seconds": 0.01, "uncertainty_seconds": 0.001,
        "round_trip_seconds": 0.001, "sample_monotonic_seconds": 1.0})
    monkeypatch.setattr(time_sync.time, "clock_settime", lambda *_: pytest.fail("no step"))
    result = time_sync.evaluate_time_sync(
        repair=True, max_offset_ms=500, max_repair_offset_seconds=300, samples=3)
    assert not result["ready"]
    assert not result["repaired"]
    assert time_sync.WSL_RATE_PENDING_FAILURE in result["failures"]


def test_clock_discipline_observer_rejects_mutating_modes():
    command = time_sync._Timex()
    command.modes = 0x4000
    with pytest.raises(ValueError, match="read-only"):
        time_sync._adjtimex(command)


def _mock_hyperv_clock(monkeypatch, tmp_path):
    device = tmp_path / "ptp7"
    device.touch()
    signature = time_sync._ptp_signature(device.stat())
    monkeypatch.setattr(time_sync, "_open_hyperv_clock", lambda: (123, device, signature))
    original_fstat = time_sync.os.fstat
    monkeypatch.setattr(time_sync.os, "fstat", lambda fd: device.stat() if fd == 123 else original_fstat(fd))
    closed = []
    original_close = time_sync.os.close
    monkeypatch.setattr(time_sync.os, "close", lambda fd: closed.append(fd) if fd == 123 else original_close(fd))
    return device, closed


def test_hyperv_clock_is_read_only_and_does_not_launch_windows(monkeypatch, tmp_path):
    device, closed = _mock_hyperv_clock(monkeypatch, tmp_path)
    monkeypatch.setattr(time_sync, "_sample_windows_host_offset", lambda **_: pytest.fail("no Windows startup"))
    monkeypatch.setattr(time_sync.time, "clock_settime", lambda *_: pytest.fail("read-only"))
    seen = []
    def read(clock_id):
        seen.append(clock_id)
        return time.time_ns() + 2_000_000
    monkeypatch.setattr(time_sync.time, "clock_gettime_ns", read)
    result = time_sync._sample_wsl_host_offset(samples=3)
    assert seen == [(~123 << 3) | 3] * 3
    assert closed == [123]
    assert result["source"] == "wsl_hyperv_ptp_host_clock"
    assert result["device"] == str(device)
    assert result["windows_processes_started"] == 0
    assert abs(result["offset_seconds"] - .002) < .001
    assert result["uncertainty_seconds"] >= .001


def test_hyperv_read_failure_is_not_hidden_by_a_windows_fallback(monkeypatch, tmp_path):
    import errno
    _, closed = _mock_hyperv_clock(monkeypatch, tmp_path)
    monkeypatch.setattr(time_sync, "_sample_windows_host_offset", lambda **_: pytest.fail("do not hide broken PHC"))
    def stale(_):
        raise OSError(errno.ESTALE, "host timestamp stale")
    monkeypatch.setattr(time_sync.time, "clock_gettime_ns", stale)
    with pytest.raises(OSError, match="stale"):
        time_sync._sample_wsl_host_offset(samples=3)
    assert closed == [123]


def test_hyperv_clock_rejects_an_actual_wall_step(monkeypatch, tmp_path):
    _, closed = _mock_hyperv_clock(monkeypatch, tmp_path)
    wall = iter((10_000_000_000, 10_100_000_000))
    monkeypatch.setattr(time_sync.time, "time_ns", lambda: next(wall))
    monkeypatch.setattr(time_sync.time, "clock_gettime_ns", lambda _: 10_000_000_000)
    with pytest.raises(RuntimeError, match="clock changed"):
        time_sync._sample_wsl_host_offset(samples=1)
    assert closed == [123]


def test_hyperv_clock_keeps_preemption_as_uncertainty_not_a_false_step(monkeypatch, tmp_path):
    _mock_hyperv_clock(monkeypatch, tmp_path)
    wall = iter((10_000_000_000, 10_020_000_000))
    mono = iter((1_000_000_000, 1_019_990_000, 1_019_991_000, 1_020_010_000))
    monkeypatch.setattr(time_sync.time, "time_ns", lambda: next(wall))
    monkeypatch.setattr(time_sync.time, "monotonic_ns", lambda: next(mono))
    monkeypatch.setattr(time_sync.time, "clock_gettime_ns", lambda _: 10_010_000_000)
    result = time_sync._sample_wsl_host_offset(samples=1)
    assert result["uncertainty_seconds"] > .010
    assert result["offset_seconds"] == 0


def test_absent_hyperv_clock_retains_independent_windows_sampling(monkeypatch):
    expected = {"source": "wsl_windows_host_clock"}
    monkeypatch.setattr(time_sync, "_sample_windows_host_offset", lambda **_: expected)
    assert time_sync._sample_wsl_host_offset(samples=3) is expected


@pytest.mark.parametrize("damage", ["regular_file", "symlink", "wrong_device_number"])
def test_hyperv_admission_rejects_fake_or_redirected_device(monkeypatch, tmp_path, damage):
    import stat
    from types import SimpleNamespace
    sysfs = tmp_path / "sys"
    entry = sysfs / "ptp7"
    entry.mkdir(parents=True)
    (entry / "clock_name").write_text("hyperv\n")
    (entry / "dev").write_text("246:7\n")
    device = tmp_path / "ptp7"
    device.touch()
    monkeypatch.setattr(time_sync, "HYPERV_PTP_SYSFS_ROOT", sysfs)
    monkeypatch.setattr(time_sync, "HYPERV_PTP_DEVICE_ROOT", tmp_path)
    if damage == "symlink":
        device.unlink()
        device.symlink_to(entry / "clock_name")
    elif damage == "wrong_device_number":
        real_lstat = Path.lstat
        monkeypatch.setattr(Path, "lstat", lambda p, **kw: SimpleNamespace(
            st_mode=stat.S_IFCHR | 0o660, st_uid=0, st_rdev=os.makedev(246, 8))
            if p == device else real_lstat(p, **kw))
    monkeypatch.setattr(time_sync.os, "open", lambda *_a, **_k: pytest.fail("unverified device must not be opened"))
    with pytest.raises(ValueError, match="character device|kernel identity"):
        _REAL_OPEN_HYPERV_CLOCK()


def test_hyperv_clock_guard_keeps_the_same_five_good_sample_gate():
    previous = _wsl_rate_payload(rate_bad=True)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    for count in range(1, 6):
        current = _wsl_rate_payload()
        current["simulation_schedule_authority"]["source"] = "wsl_hyperv_ptp_host_clock"
        time_sync._apply_wsl_rate_stability_guard(current, previous)
        assert current["wsl_rate_stability"]["consecutive_good_samples"] == count
        assert current["ready"] is (count == 5)
        previous = current


def _wsl_rate_payload(*, rate_bad=False, other_failure=False):
    failures = (["WSL kernel tick rate is abnormal and is not continuously synchronized"] if rate_bad else [])
    if other_failure:
        failures.append("another measurement failed")
    return {"status": "failed" if failures else "ok", "ready": not failures,
            "failures": failures, "simulation_schedule_authority": {"source": "wsl_windows_host_clock"},
            "repair_evidence": {"kernel_time_discipline": {"tick_us": 10000, "nominal_tick_us": 10000}}}


def test_wsl_rate_fault_requires_five_consecutive_good_checks():
    previous = _wsl_rate_payload(rate_bad=True)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    assert previous["wsl_rate_stability"]["status"] == "unstable"
    for count in range(1, 6):
        current = _wsl_rate_payload()
        time_sync._apply_wsl_rate_stability_guard(current, previous)
        assert current["wsl_rate_stability"]["consecutive_good_samples"] == count
        assert current["ready"] is (count == 5)
        previous = current


def test_wsl_rate_failed_sample_resets_recovery_and_old_receipt_is_recognized():
    previous = _wsl_rate_payload(rate_bad=True)  # legacy receipt without a guard field
    current = _wsl_rate_payload()
    time_sync._apply_wsl_rate_stability_guard(current, previous)
    assert current["wsl_rate_stability"]["consecutive_good_samples"] == 1
    failed = _wsl_rate_payload(other_failure=True)
    time_sync._apply_wsl_rate_stability_guard(failed, current)
    assert failed["wsl_rate_stability"]["status"] == "unstable"
    assert failed["wsl_rate_stability"]["consecutive_good_samples"] == 0


def test_wsl_rate_guard_rejects_corrupt_prior_state():
    current = _wsl_rate_payload()
    time_sync._apply_wsl_rate_stability_guard(current, {"wsl_rate_stability": {"status": "stable"}})
    assert not current["ready"]
    assert "previous WSL clock stability receipt is invalid" in current["failures"]


def test_time_main_never_steps_during_remembered_rate_instability(tmp_path, monkeypatch):
    receipt = tmp_path / "latest.json"
    previous = _wsl_rate_payload(rate_bad=True)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    receipt.write_text(json.dumps(previous), encoding="utf-8")
    monkeypatch.setattr(time_sync, "parse_args", lambda: Namespace(
        repair=True, max_offset_ms=500.0, max_repair_offset_seconds=300.0,
        samples=3, receipt=receipt))
    requested = []
    monkeypatch.setattr(time_sync, "evaluate_time_sync", lambda **kwargs: (
        requested.append(kwargs) or _wsl_rate_payload()))
    assert time_sync.main() == 1
    assert requested[0]["repair"] is False
    assert json.loads(receipt.read_text())["wsl_rate_stability"]["status"] == "recovering"


def _phc_tracking_payload(mono, *, offset=0.0, uncertainty=0.001, correction=True):
    current = _wsl_rate_payload()
    current["simulation_schedule_authority"] = {
        "source": "wsl_hyperv_ptp_host_clock",
        "sampling_method": "verified_hyperv_phc_readonly_v1",
        "sample_monotonic_seconds": mono, "offset_seconds": offset,
        "uncertainty_seconds": uncertainty,
    }
    if correction:
        current.update(ready=False, status="failed", failures=[time_sync.WSL_RATE_PENDING_FAILURE])
        current["repair_evidence"]["kernel_time_discipline"]["estimated_combined_rate_deviation_ppm"] = 1500.0
    return current


def test_host_tracking_proof_allows_servo_correction_only_after_five_real_intervals():
    previous = _phc_tracking_payload(100)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    assert not previous["ready"]
    assert previous["wsl_rate_stability"]["host_tracking"]["status"] == "baseline_required"
    for count in range(1, 6):
        current = _phc_tracking_payload(100 + 30 * count, offset=count * 0.0001)
        time_sync._apply_wsl_rate_stability_guard(current, previous)
        guard = current["wsl_rate_stability"]
        assert guard["contract"] == "wsl_host_tracking_stability_guard_v2"
        assert guard["host_tracking"]["status"] == "verified"
        assert guard["host_tracking"]["host_relative_drift_upper_bound_ppm"] < 500
        assert guard["consecutive_good_samples"] == count
        assert current["ready"] is (count == 5)
        previous = current


@pytest.mark.parametrize("elapsed", [1, 29, 601])
def test_servo_correction_needs_a_bounded_not_instantaneous_or_stale_interval(elapsed):
    previous = _phc_tracking_payload(100)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    current = _phc_tracking_payload(100 + elapsed)
    time_sync._apply_wsl_rate_stability_guard(current, previous)
    assert not current["ready"]
    assert time_sync.WSL_RATE_PENDING_FAILURE in current["failures"]
    assert current["wsl_rate_stability"]["consecutive_good_samples"] == 0


@pytest.mark.parametrize("offset,uncertainty", [(0.03, 0.001), (0, 0.015)])
def test_real_host_drift_or_uncertainty_blocks_even_nominal_kernel_correction(offset, uncertainty):
    previous = _phc_tracking_payload(100, correction=False)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    current = _phc_tracking_payload(130, offset=offset, uncertainty=uncertainty, correction=False)
    time_sync._apply_wsl_rate_stability_guard(current, previous)
    assert not current["ready"]
    assert current["wsl_rate_stability"]["status"] == "unstable"
    assert current["wsl_rate_stability"]["host_tracking"]["status"] == "unverified"


def test_host_tracking_proof_does_not_clear_other_measurement_failures():
    previous = _phc_tracking_payload(100)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    current = _phc_tracking_payload(130)
    current["failures"].append("host offset uncertainty exceeds 500ms")
    time_sync._apply_wsl_rate_stability_guard(current, previous)
    assert not current["ready"]
    assert current["failures"][0] == "host offset uncertainty exceeds 500ms"
    assert current["wsl_rate_stability"]["consecutive_good_samples"] == 0


@pytest.mark.parametrize("offset,verified", [(0.0001, True), (0.03, False)])
def test_colliding_native_checks_use_older_raw_endpoint_not_cached_success(offset, verified):
    previous = _phc_tracking_payload(100)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    first = _phc_tracking_payload(130)
    time_sync._apply_wsl_rate_stability_guard(first, previous)
    current = _phc_tracking_payload(135, offset=offset)
    time_sync._apply_wsl_rate_stability_guard(current, first)
    tracking = current["wsl_rate_stability"]["host_tracking"]
    assert tracking["used_previous_anchor"]
    assert tracking["elapsed_seconds"] == 35
    assert tracking["anchor"]["sample_monotonic_seconds"] == 135
    assert tracking["status"] == ("verified" if verified else "unverified")
    assert current["wsl_rate_stability"]["consecutive_good_samples"] == (2 if verified else 0)


@pytest.mark.parametrize("damage", ["boot", "regression", "nan", "shape"])
def test_host_tracking_rejects_cross_boot_regression_and_corrupt_baseline(damage):
    previous = _phc_tracking_payload(100)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    anchor = previous["wsl_rate_stability"]["host_tracking"]["anchor"]
    if damage == "boot":
        anchor["boot_id"] = "00000000-0000-0000-0000-000000000001"
    elif damage == "regression":
        anchor["sample_monotonic_seconds"] = 200
    elif damage == "nan":
        anchor["offset_seconds"] = float("nan")
    else:
        previous["wsl_rate_stability"]["host_tracking"] = []
    current = _phc_tracking_payload(130)
    time_sync._apply_wsl_rate_stability_guard(current, previous)
    assert not current["ready"]
    assert current["wsl_rate_stability"]["consecutive_good_samples"] == 0


def test_source_failure_after_stability_restarts_the_five_sample_recovery():
    previous = _phc_tracking_payload(100, correction=False)
    time_sync._apply_wsl_rate_stability_guard(previous, None)
    current = _wsl_rate_payload(other_failure=True)
    current["simulation_schedule_authority"] = {}
    time_sync._apply_wsl_rate_stability_guard(current, previous)
    assert not current["ready"]
    assert current["wsl_rate_stability"]["status"] == "unstable"
    assert current["wsl_rate_stability"]["consecutive_good_samples"] == 0


def test_previous_v1_fault_is_migrated_without_forgiving_its_recovery_samples():
    previous = _wsl_rate_payload()
    previous["wsl_rate_stability"] = {"contract": "wsl_kernel_rate_stability_guard_v1",
                                    "status": "recovering", "consecutive_good_samples": 2}
    current = _wsl_rate_payload()
    time_sync._apply_wsl_rate_stability_guard(current, previous)
    assert not current["ready"]
    assert current["wsl_rate_stability"]["consecutive_good_samples"] == 3


def test_weekly_guardian_uses_existing_authoritative_units_without_active_restart() -> None:
    guardian = _read("scripts/check_tw_day_trade_unattended_health.py")
    timer = _read(
        "deploy/systemd/stockagent-tw-day-trade-unattended-guardian.timer.in"
    )
    time_timer = _read("deploy/systemd/stockagent-time-sync-check.timer.in")

    assert "OnCalendar=Mon..Fri" in timer
    assert "OnCalendar=Mon..Fri" in time_timer
    assert "OnCalendar=Sat..Sun *-*-* *:0/5:15 Asia/Taipei" in time_timer
    assert "OnBootSec=30s" in time_timer
    installer = _read("scripts/install_tw_day_trade_simulation_service.sh")
    assert '--time-sync-only)' in installer
    assert 'units=(stockagent-time-sync-check.service "$TIME_SYNC_TIMER")' in installer
    assert "stockagent-tw-day-trade-eligibility.service" in guardian
    assert "stockagent-tw-public-0830-check.service" in guardian
    assert "stockagent-tw-public-calendar-refresh.timer" in guardian
    assert "stockagent-tw-trading-universe.timer" in guardian
    assert "stockagent-discord-artifact-maintenance.timer" in guardian
    assert "stockagent-tw-day-trade-margin-actions.timer" in guardian
    assert "post_close_artifact_maintenance" in guardian
    assert "scheduled_day_trade_markets" in guardian
    assert "systemctl\", \"restart" not in guardian
    assert "production_order_possible\": False" in guardian
    assert "enabled_day_trade_markets" in guardian


def test_acceptance_wrappers_verify_clock_before_canonical_gate() -> None:
    for relative, command in (
        ("scripts/run_tw_public_0830_check.sh", "run_tw_public_0830_check.py"),
        (
            "scripts/run_tw_day_trade_preopen_gate.sh",
            "check_tw_day_trade_preopen_readiness.py",
        ),
    ):
        wrapper = _read(relative)
        assert wrapper.index("check_stockagent_time_sync.py --repair") < wrapper.index(
            command
        )


def test_source_event_watchdog_tracks_probe_lock_and_download_progress() -> None:
    source = _read("scripts/watch_tw_public_source_events.py")

    assert "pending_hosts={len(pending)}" in source
    assert "waiting for canonical TW public refresh lock" in source
    assert "waiting for stable TW public opening revision gate" in source
    assert "fcntl.LOCK_EX | fcntl.LOCK_NB" in source
    assert "applying TW public source event pid={process.pid}" in source
    assert "subprocess.Popen(command, cwd=REPO_ROOT)" in source


def test_paper_executor_is_protected_from_bulk_refresh_oom_pressure() -> None:
    service = (
        ROOT
        / "deploy/systemd/stockagent-tw-day-trade-simulation.service.in"
    ).read_text(encoding="utf-8")

    assert "OOMScoreAdjust=-500" in service
    assert "CPUWeight=10000" in service
    assert "IOWeight=10000" in service
    assert "MemoryHigh=infinity" in service
    assert "MemoryMax=infinity" in service
    assert "MemorySwapMax=infinity" in service
    assert "TasksMax=infinity" in service

    for name in (
        "stockagent-registered-data-backfill.service.in",
        "stockagent-registered-data-daily.service.in",
        "stockagent-registered-data-intraday.service.in",
    ):
        bulk_service = (ROOT / "deploy/systemd" / name).read_text(
            encoding="utf-8"
        )
        assert "OOMScoreAdjust=750" in bulk_service
        assert "Slice=stockagent-heavy-data.slice" in bulk_service

    aggregate = (
        ROOT / "deploy/systemd/stockagent-heavy-data.slice.in"
    ).read_text(encoding="utf-8")
    assert "MemoryHigh=64G" in aggregate
    assert "MemoryMax=76G" in aggregate
    assert "MemorySwapMax=12G" in aggregate
    assert "TasksMax=8192" in aggregate


def test_guardian_distinguishes_missing_signal_from_nonlive_recovery() -> None:
    session_date = "2026-09-02"
    modes = {
        market: {
            "session_date": session_date,
            "signal_id": f"{market}-signal",
            "entry_completed_at": f"{session_date}T09:01:00+08:00",
            "entry_fill_policy": "causal_best_quote",
            "entry_price_offset_ticks": 0,
        }
        for market in guardian.EXPECTED_MARKETS
    }
    modes["tw_day_trade_100m"]["entry_fill_policy"] = (
        "official_open_signal_0900_execute_0901_vwap"
    )
    modes["tw_day_trade_multi_basis"].pop("entry_completed_at")

    missing, recovered = guardian._classify_session_signals(
        modes, session_date=session_date
    )

    assert missing == ["tw_day_trade_multi_basis"]
    assert recovered == ["tw_day_trade_100m"]


def test_guardian_accepts_both_causal_best_quote_paper_contracts() -> None:
    session_date = "2026-09-24"
    modes = {
        market: {
            "session_date": session_date,
            "signal_id": f"{market}-signal",
            "entry_completed_at": f"{session_date}T09:00:05+08:00",
            "entry_fill_policy": "causal_market_full_target_at_best_quote",
            "entry_price_offset_ticks": 0,
        }
        for market in guardian.EXPECTED_MARKETS
    }
    modes["tw_day_trade_100m"]["entry_fill_policy"] = "causal_best_quote"

    assert guardian._classify_session_signals(modes, session_date=session_date) == (
        [],
        [],
    )

    modes["tw_day_trade_multi_basis"]["entry_fill_policy"] = (
        "official_open_signal_0900_execute_0901_vwap"
    )
    modes["tw_day_trade_multi_basis_22"]["entry_price_offset_ticks"] = 1
    assert guardian._classify_session_signals(modes, session_date=session_date) == (
        [],
        ["tw_day_trade_multi_basis", "tw_day_trade_multi_basis_22"],
    )


def test_guardian_rearms_failed_unit_without_restart(monkeypatch) -> None:
    commands: list[tuple[str, ...]] = []

    def fake_systemctl(*arguments: str) -> dict[str, object]:
        commands.append(arguments)
        return {"command": ["systemctl", *arguments], "returncode": 0}

    monkeypatch.setattr(guardian, "_run_systemctl", fake_systemctl)
    actions = guardian._repair_unit(
        "stockagent-discord-bot.service",
        timer=False,
        repair=True,
        action_state={},
        observed=time_sync.datetime.now(time_sync.TAIPEI),
        cooldown_seconds=300.0,
    )

    assert commands == [
        ("reset-failed", "stockagent-discord-bot.service"),
        ("enable", "--now", "--no-block", "stockagent-discord-bot.service"),
    ]
    assert all("restart" not in row["command"] for row in actions)
    assert actions[-1]["readiness"] == "unverified_until_next_observation"


@pytest.mark.parametrize("state", ["activating", "deactivating", "reloading", "unknown", ""])
@pytest.mark.parametrize("timer", [False, True])
def test_guardian_never_rearms_an_unverified_or_transitioning_owner(state, timer):
    assert not guardian._required_unit_repair_needed({"ActiveState": state}, timer=timer)


@pytest.mark.parametrize("state", ["inactive", "failed"])
@pytest.mark.parametrize("timer", [False, True])
def test_guardian_rearms_only_a_known_stopped_unit(state, timer):
    assert guardian._required_unit_repair_needed(
        {"ActiveState": state, "LoadState": "loaded", "show_returncode": "0"}, timer=timer)
    assert not guardian._required_unit_repair_needed(
        {"ActiveState": state, "LoadState": "not-found", "show_returncode": "0"}, timer=timer)
    assert not guardian._required_unit_repair_needed(
        {"ActiveState": state, "show_returncode": "1"}, timer=timer)


def test_guardian_rearms_a_disabled_but_active_timer_without_restart():
    assert guardian._required_unit_repair_needed(
        {"ActiveState": "active", "UnitFileState": "disabled"}, timer=True)
    assert not guardian._required_unit_repair_needed(
        {"ActiveState": "active", "UnitFileState": "enabled"}, timer=True)
    assert not guardian._required_unit_repair_needed(
        {"ActiveState": "active", "UnitFileState": "disabled"}, timer=False)


def test_minute_source_trigger_recovers_from_failed_boot_dependency_with_cooldown(monkeypatch):
    unit = guardian.MINUTE_CURVE_SOURCE_TRIGGER
    systemd = {"LoadState": "loaded", "UnitFileState": "enabled", "ActiveState": "inactive", "show_returncode": "0"}
    calls = []
    monkeypatch.setattr(guardian, "_systemctl_show", lambda actual: systemd.copy() if actual == unit else {})
    monkeypatch.setattr(guardian, "_run_systemctl", lambda *args: (calls.append(args) or {"returncode": 0}))
    kwargs = dict(action_state={}, observed=time_sync.datetime.now(guardian.TAIPEI), cooldown_seconds=300.)

    observed, actions = guardian._observe_minute_curve_trigger(repair=False, **kwargs)
    assert observed["ready"] is False and not actions and not calls
    observed, actions = guardian._observe_minute_curve_trigger(repair=True, **kwargs)
    assert observed["ready"] is False and len(actions) == 1
    assert calls == [("start", "--no-block", unit)]
    assert not guardian._observe_minute_curve_trigger(repair=True, **kwargs)[1]
    systemd["ActiveState"] = "active"
    assert guardian._observe_minute_curve_trigger(repair=True, **kwargs)[0]["ready"] is True
    systemd.update(UnitFileState="disabled", ActiveState="inactive")
    assert guardian._observe_minute_curve_trigger(repair=True, **kwargs) == (
        {"unit": unit, "ready": False, "systemd": systemd}, [])
    assert len(calls) == 1


def test_systemctl_timeout_is_unverified_not_a_success_or_guardian_crash(monkeypatch):
    import subprocess

    def timeout(command, **_kwargs):
        raise subprocess.TimeoutExpired(command, 10)

    monkeypatch.setattr(guardian.subprocess, "run", timeout)
    assert guardian._systemctl_show("gateway.service") == {
        "ActiveState": "unknown", "show_returncode": "-1", "show_error_type": "TimeoutExpired"}
    result = guardian._run_systemctl("enable", "--now", "--no-block", "gateway.service")
    assert result["returncode"] is None and result["outcome"] == "unverified"
    assert result["error_type"] == "TimeoutExpired"


def test_failed_systemctl_show_never_trusts_partial_output(monkeypatch):
    import subprocess

    monkeypatch.setattr(guardian.subprocess, "run", lambda *args, **kwargs:
        subprocess.CompletedProcess(args[0], 1, stdout="ActiveState=inactive\n", stderr="error"))
    result = guardian._systemctl_show("gateway.service")
    assert result["ActiveState"] == "unknown" and result["show_returncode"] == "1"
    assert not guardian._required_unit_repair_needed(result, timer=False)


def test_user_acquisition_pause_is_strict_and_fails_closed(tmp_path: Path) -> None:
    path = tmp_path / "pause.json"
    assert guardian._acquisition_pause(path) == {"state": "absent", "paused": False}
    path.write_text(json.dumps({"contract": "stockagent.user_acquisition_pause.v1",
                                "paused": True, "reason": "storage verification"}))
    assert guardian._acquisition_pause(path)["state"] == "paused"
    path.write_text('{"contract":"stockagent.user_acquisition_pause.v1",'
                    '"paused":true,"paused":false,"reason":"test"}')
    assert guardian._acquisition_pause(path) == {"state": "invalid", "paused": True}
    path.unlink()
    path.symlink_to(tmp_path / "missing-target")
    assert guardian._acquisition_pause(path) == {"state": "invalid", "paused": True}


def test_user_acquisition_pause_blocks_only_named_guardian_starts(monkeypatch) -> None:
    commands: list[tuple[str, ...]] = []
    monkeypatch.setattr(guardian, "_run_systemctl", lambda *args: commands.append(args) or {
        "command": ["systemctl", *args], "returncode": 0})
    observed = time_sync.datetime.now(time_sync.TAIPEI)
    paused = guardian.PAUSABLE_ACQUISITION_UNITS
    kwargs = {"repair": True, "action_state": {}, "observed": observed,
              "cooldown_seconds": 300.0, "paused_units": paused}
    critical = {
        "stockagent-tw-public-source-events.service",
        "stockagent-tw-public-0830-check.service",
        "stockagent-tw-day-trade-eligibility.service",
        "stockagent-tw-public-calendar-refresh.timer",
        "stockagent-tw-trading-universe.timer",
    }
    assert critical.isdisjoint(paused)
    assert guardian._trigger_oneshot("stockagent-registered-data-intraday.service", **kwargs) == []
    assert guardian._repair_unit("stockagent-openbb-archive.timer", timer=True, **kwargs) == []
    guardian._repair_unit("stockagent-tw-public-source-events.service", timer=False, **kwargs)
    guardian._trigger_oneshot("stockagent-tw-public-0830-check.service", **kwargs)
    guardian._trigger_oneshot("stockagent-tw-day-trade-eligibility.service", **kwargs)
    guardian._repair_unit("stockagent-discord-bot.service", timer=False, **kwargs)
    assert commands == [("reset-failed", "stockagent-tw-public-source-events.service"),
                        ("enable", "--now", "--no-block", "stockagent-tw-public-source-events.service"),
                        ("start", "--no-block", "stockagent-tw-public-0830-check.service"),
                        ("start", "--no-block", "stockagent-tw-day-trade-eligibility.service"),
                        ("reset-failed", "stockagent-discord-bot.service"),
                        ("enable", "--now", "--no-block", "stockagent-discord-bot.service")]


def test_user_acquisition_pause_preserves_pending_resume(monkeypatch) -> None:
    service, timer = "bulk.service", "bulk.timer"
    monkeypatch.setattr(guardian, "BEST_EFFORT_MAINTENANCE_UNITS", {service: timer})
    monkeypatch.setattr(guardian, "_systemctl_show", lambda _unit: {
        "ActiveState": "inactive", "SubState": "dead"})
    commands: list[tuple[str, ...]] = []
    monkeypatch.setattr(guardian, "_run_systemctl", lambda *args: commands.append(args) or {
        "command": ["systemctl", *args], "returncode": 0})
    action_state = {f"opening-resource-pause:{service}": {
        "resume_pending": True, "service_was_active": True, "timer_was_active": True}}
    common = {"observed": time_sync.datetime(2026, 9, 14, 10, 0, tzinfo=guardian.TAIPEI),
              "repair": True, "action_state": action_state}
    result, actions, failures = guardian._protect_opening_resources(
        **common, paused_units=frozenset({service, timer}))
    assert not actions and not failures and not commands
    assert result["units"][service]["resume_pending"] is True
    assert result["units"][service]["resume_deferred_by_user"] is True
    guardian._protect_opening_resources(**common)
    assert commands == [("start", "--no-block", service), ("start", "--no-block", timer)]
    assert action_state[f"opening-resource-pause:{service}"]["resume_pending"] is False


def test_guardian_clears_only_latch_for_receipted_oneshot(monkeypatch) -> None:
    commands: list[tuple[str, ...]] = []

    def fake_systemctl(*arguments: str) -> dict[str, object]:
        commands.append(arguments)
        return {"command": ["systemctl", *arguments], "returncode": 0}

    monkeypatch.setattr(guardian, "_run_systemctl", fake_systemctl)
    actions = guardian._clear_receipted_oneshot_failure(
        "stockagent-tw-day-trade-preopen-gate.service",
        repair=True,
        action_state={},
        observed=time_sync.datetime.now(time_sync.TAIPEI),
        cooldown_seconds=300.0,
    )

    assert commands == [
        ("reset-failed", "stockagent-tw-day-trade-preopen-gate.service")
    ]
    assert actions[0]["incident_receipt_retained"] is True


def test_guardian_pauses_and_resumes_bulk_jobs_around_open(monkeypatch) -> None:
    commands: list[tuple[str, ...]] = []
    managed_units = {
        unit
        for pair in guardian.BEST_EFFORT_MAINTENANCE_UNITS.items()
        for unit in pair
    }
    active = {unit: "active" for unit in managed_units}

    monkeypatch.setattr(
        guardian,
        "_systemctl_show",
        lambda unit: {"ActiveState": active[unit], "SubState": "running"},
    )

    def fake_systemctl(*arguments: str) -> dict[str, object]:
        commands.append(arguments)
        unit = arguments[-1]
        active[unit] = "inactive" if arguments[0] == "stop" else "active"
        return {"command": ["systemctl", *arguments], "returncode": 0}

    monkeypatch.setattr(guardian, "_run_systemctl", fake_systemctl)
    action_state: dict[str, object] = {}
    guard, pause_actions, failures = guardian._protect_opening_resources(
        observed=time_sync.datetime(2026, 9, 14, 8, 30, tzinfo=guardian.TAIPEI),
        repair=True,
        action_state=action_state,
    )

    assert guard["protected"] is True
    assert failures == []
    assert len(pause_actions) == len(managed_units)
    assert all(command[:2] == ("stop", "--no-block") for command in commands)
    assert all(row["timer_active_state"] == "active" for row in guard["units"].values())

    commands.clear()
    guard, resume_actions, failures = guardian._protect_opening_resources(
        observed=time_sync.datetime(2026, 9, 14, 9, 10, tzinfo=guardian.TAIPEI),
        repair=True,
        action_state=action_state,
    )

    assert guard["protected"] is False
    assert failures == []
    assert len(resume_actions) == len(managed_units)
    assert all(command[:2] == ("start", "--no-block") for command in commands)


def test_guardian_does_not_pause_bulk_jobs_on_verified_closed_weekday(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        guardian,
        "_systemctl_show",
        lambda _unit: {"ActiveState": "active", "SubState": "running"},
    )
    monkeypatch.setattr(
        guardian,
        "_run_systemctl",
        lambda *_args: (_ for _ in ()).throw(
            AssertionError("closed session must not pause maintenance")
        ),
    )
    guard, actions, failures = guardian._protect_opening_resources(
        observed=time_sync.datetime(2026, 9, 25, 8, 30, tzinfo=guardian.TAIPEI),
        repair=True,
        action_state={},
        session_open=False,
    )
    assert guard["protected"] is False
    assert actions == []
    assert failures == []


def test_opening_resource_guard_never_manages_critical_services() -> None:
    managed = set(guardian.BEST_EFFORT_MAINTENANCE_UNITS)

    assert "stockagent-openbb-archive.service" in managed
    assert (
        guardian.BEST_EFFORT_MAINTENANCE_UNITS[
            "stockagent-openbb-archive.service"
        ]
        == "stockagent-openbb-archive.timer"
    )
    assert managed.isdisjoint(guardian.REQUIRED_SERVICES)
    assert "stockagent-discord-bot.service" not in managed
    assert "stockagent-tw-day-trade-simulation.service" not in managed
    assert "stockagent-public-dashboards.service" not in managed


def test_guardian_pauses_active_timer_without_starting_idle_service(
    monkeypatch,
) -> None:
    commands: list[tuple[str, ...]] = []
    active = {
        service: "inactive"
        for service in guardian.BEST_EFFORT_MAINTENANCE_UNITS
    }
    active.update(
        {
            timer: "active"
            for timer in guardian.BEST_EFFORT_MAINTENANCE_UNITS.values()
        }
    )
    monkeypatch.setattr(
        guardian,
        "_systemctl_show",
        lambda unit: {
            "ActiveState": active[unit],
            "SubState": "waiting" if active[unit] == "active" else "dead",
        },
    )

    def fake_systemctl(*arguments: str) -> dict[str, object]:
        commands.append(arguments)
        unit = arguments[-1]
        active[unit] = "inactive" if arguments[0] == "stop" else "active"
        return {"command": ["systemctl", *arguments], "returncode": 0}

    monkeypatch.setattr(guardian, "_run_systemctl", fake_systemctl)
    action_state: dict[str, object] = {}
    guardian._protect_opening_resources(
        observed=time_sync.datetime(2026, 9, 14, 8, 20, tzinfo=guardian.TAIPEI),
        repair=True,
        action_state=action_state,
    )

    assert {command[-1] for command in commands} == set(
        guardian.BEST_EFFORT_MAINTENANCE_UNITS.values()
    )

    commands.clear()
    guardian._protect_opening_resources(
        observed=time_sync.datetime(2026, 9, 14, 9, 10, tzinfo=guardian.TAIPEI),
        repair=True,
        action_state=action_state,
    )

    assert {command[-1] for command in commands} == set(
        guardian.BEST_EFFORT_MAINTENANCE_UNITS.values()
    )
    assert all(not command[-1].endswith(".service") for command in commands)


def test_guardian_treats_long_oneshot_activating_state_as_running(
    monkeypatch,
) -> None:
    service = "bulk.service"
    timer = "bulk.timer"
    states = {service: "activating", timer: "active"}
    commands: list[tuple[str, ...]] = []
    monkeypatch.setattr(
        guardian, "BEST_EFFORT_MAINTENANCE_UNITS", {service: timer}
    )
    monkeypatch.setattr(
        guardian,
        "_systemctl_show",
        lambda unit: {"ActiveState": states[unit], "SubState": "start"},
    )

    def fake_systemctl(*arguments: str) -> dict[str, object]:
        commands.append(arguments)
        return {"command": ["systemctl", *arguments], "returncode": 0}

    monkeypatch.setattr(guardian, "_run_systemctl", fake_systemctl)
    guardian._protect_opening_resources(
        observed=time_sync.datetime(2026, 9, 14, 8, 30, tzinfo=guardian.TAIPEI),
        repair=True,
        action_state={},
    )

    assert ("stop", "--no-block", service) in commands
    assert ("stop", "--no-block", timer) in commands


def test_opening_resource_guard_write_ahead_journals_before_systemd_mutation(
    monkeypatch, tmp_path: Path
) -> None:
    service = "bulk.service"
    timer = "bulk.timer"
    active = {service: "active", timer: "active"}
    monkeypatch.setattr(
        guardian, "BEST_EFFORT_MAINTENANCE_UNITS", {service: timer}
    )
    monkeypatch.setattr(
        guardian,
        "_systemctl_show",
        lambda unit: {"ActiveState": active[unit], "SubState": "running"},
    )
    action_path = tmp_path / "action_state.json"

    def fake_systemctl(*arguments: str) -> dict[str, object]:
        persisted = json.loads(action_path.read_text(encoding="utf-8"))
        assert persisted[f"opening-resource-pause:{service}"]["resume_pending"]
        unit = arguments[-1]
        active[unit] = "inactive" if arguments[0] == "stop" else "active"
        return {"command": ["systemctl", *arguments], "returncode": 0}

    monkeypatch.setattr(guardian, "_run_systemctl", fake_systemctl)
    state: dict[str, object] = {}
    guardian._protect_opening_resources(
        observed=time_sync.datetime(
            2026, 9, 14, 8, 20, tzinfo=guardian.TAIPEI
        ),
        repair=True,
        action_state=state,
        action_path=action_path,
    )

    persisted = json.loads(action_path.read_text(encoding="utf-8"))
    assert persisted[f"opening-resource-pause:{service}"]["stop_succeeded"]

    guardian._protect_opening_resources(
        observed=time_sync.datetime(
            2026, 9, 14, 9, 10, tzinfo=guardian.TAIPEI
        ),
        repair=True,
        action_state=state,
        action_path=action_path,
    )
    persisted = json.loads(action_path.read_text(encoding="utf-8"))
    assert not persisted[f"opening-resource-pause:{service}"]["resume_pending"]


def test_bulk_services_fail_safe_before_guardian_can_stop_them() -> None:
    root = Path(__file__).resolve().parents[1]
    wrapper = (root / "scripts/run_outside_tw_opening_resource_window.sh").read_text(
        encoding="utf-8"
    )
    assert "resolve_fintech_python" in wrapper
    for service in guardian.BEST_EFFORT_MAINTENANCE_SERVICES:
        template = (
            root / "deploy/systemd" / f"{service}.in"
        ).read_text(encoding="utf-8")
        assert "ExecCondition=" in template
        assert "run_outside_tw_opening_resource_window.sh" in template

    for timestamp, allowed in (
        ("2026-09-14T08:19:59+08:00", True),
        ("2026-09-14T08:20:00+08:00", False),
        ("2026-09-14T09:09:59+08:00", False),
        ("2026-09-14T09:10:00+08:00", True),
        ("2026-09-13T08:30:00+08:00", True),
    ):
        result = opening_window.evaluate(time_sync.datetime.fromisoformat(timestamp))
        assert result["allowed"] is allowed


def test_openbb_compaction_reserves_full_runway_before_opening() -> None:
    template = _read("deploy/systemd/stockagent-openbb-l1-compaction.service.in")
    assert "run_outside_tw_opening_resource_window.sh" in template
    assert "--minimum-runway-minutes 45" in template
    assert "--protected-until 13:35" in template
    for timestamp, allowed in (
        ("2026-09-14T07:34:59+08:00", True),
        ("2026-09-14T07:35:00+08:00", False),
        ("2026-09-14T08:18:00+08:00", False),
        ("2026-09-14T09:09:59+08:00", False),
        ("2026-09-14T09:10:00+08:00", False),
        ("2026-09-14T13:34:59+08:00", False),
        ("2026-09-14T13:35:00+08:00", True),
        ("2026-09-13T08:30:00+08:00", True),
    ):
        result = opening_window.evaluate(
            time_sync.datetime.fromisoformat(timestamp),
            minimum_runway_minutes=45,
            protected_until=datetime_time(13, 35),
        )
        assert result["allowed"] is allowed
        assert result["protected_start"] == "07:35:00"


def test_disk_guard_warns_before_it_reaches_the_fail_closed_floor(
    monkeypatch, tmp_path: Path
) -> None:
    usage = type("Usage", (), {"total": 100, "used": 90, "free": 10})()
    monkeypatch.setattr(guardian.shutil, "disk_usage", lambda _path: usage)

    result = guardian._disk_health(
        tmp_path,
        minimum_gib=0.0,
        minimum_percent=5.0,
        warning_percent=15.0,
    )

    assert result["ready"] is True
    assert result["warning"] is True
    assert result["policy"]["automatic_deletion"] is False


def test_required_service_resource_pressure_warns_before_cgroup_exhaustion() -> None:
    result = guardian._unit_resource_pressure(
        {
            "MemoryCurrent": "900",
            "MemoryHigh": "1000",
            "MemoryMax": "2000",
            "TasksCurrent": "10",
            "TasksMax": "100",
        }
    )

    assert result["memory_high_ratio"] == 0.9
    assert result["memory_max_ratio"] == 0.45
    assert result["warning"] is True


def test_opening_resource_guard_preserves_maintenance_failure_evidence(
    monkeypatch,
) -> None:
    service = "bulk.service"
    timer = "bulk.timer"
    monkeypatch.setattr(
        guardian, "BEST_EFFORT_MAINTENANCE_UNITS", {service: timer}
    )

    def fake_show(unit: str) -> dict[str, str]:
        if unit == service:
            return {
                "ActiveState": "failed",
                "SubState": "failed",
                "Result": "oom-kill",
                "NRestarts": "0",
            }
        return {"ActiveState": "active", "SubState": "waiting"}

    monkeypatch.setattr(guardian, "_systemctl_show", fake_show)
    result, actions, failures = guardian._protect_opening_resources(
        observed=time_sync.datetime(
            2026, 9, 14, 10, 0, tzinfo=guardian.TAIPEI
        ),
        repair=False,
        action_state={},
    )

    assert actions == []
    assert failures == []
    assert result["units"][service]["result"] == "oom-kill"
    assert result["units"][service]["restart_count"] == "0"
