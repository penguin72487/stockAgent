import ast
from datetime import datetime
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import pytest

from scripts.activate_tw_dashboard_reader_overlay import main as activate, reference_clock_admitted, reference_clock_runway
from scripts.audit_public_tw_dashboard_nightly import browser_latency_readback
from scripts.qualify_tw_dashboard_cold_reader import _worker_command
from scripts.verify_tw_day_trade_dashboard_functions import empty_reference_readback


def test_opening_reader_rebase_preserves_other_releases_and_rejects_overlap(tmp_path, monkeypatch):
    from scripts import activate_tw_dashboard_reader_overlay as control

    selected = control.SIGNAL_ISOLATION_MEMBERS
    old_files = {**dict.fromkeys(selected, "old"), "unrelated.py": "old backing"}
    new_files = {**dict.fromkeys(selected, "corrected"), "unrelated.py": "old backing"}
    live_files = {**old_files, "unrelated.py": "new backing"}

    def receipt(name, files):
        out = tmp_path / name / "release.json"
        out.parent.mkdir(exist_ok=True)
        out.write_text(json.dumps({"code": {"files": files}}))
        return out

    prior = receipt("old", old_files)
    requested = receipt("requested", new_files)
    current = receipt("live", live_files)
    qualified = receipt("qualified", {**live_files, **{name: new_files[name] for name in selected}})
    freezes, tests = [], []

    def freeze(*args, **kwargs):
        assert kwargs == {"base_receipt": current, "include_sources": tuple(sorted(selected)),
                          "include_root": requested.parent / "source"}
        freezes.append(True)
        return qualified

    def check(release, root, command, **kwargs):
        assert release == qualified and command == control.OPENING_READ_RACE_TESTS
        tests.append(True)
        return SimpleNamespace(returncode=0, stdout="16 passed", stderr="")

    monkeypatch.setattr(control, "freeze_source", freeze)
    monkeypatch.setattr(control, "run_in_namespace", check)
    monkeypatch.setattr(control, "verify_frozen_source", lambda *a: None)
    def adapt(live):
        return control.adapted_reader(requested, prior, live, tmp_path,
               members=selected, tests=control.OPENING_READ_RACE_TESTS)

    assert adapt(current) == (qualified, current)
    assert adapt(current) == (qualified, current)
    assert freezes == tests == [True]  # A matching reviewed base does not rerun the qualification.
    overlap = receipt("overlap", {**live_files, sorted(selected)[0]: "concurrent edit"})
    with pytest.raises(ValueError, match="overlap changed"):
        adapt(overlap)


def test_frozen_worker_does_not_require_operator_or_auditor_modules():
    release, work = Path("/test/frozen/release.json"), Path("/test/operations/readback")
    flags = _worker_command(release, work, "serve", "1")
    assert flags[:2] == ["-B", "-c"]
    assert flags[3:] == ["serve", str(release), str(work), "1"]
    imports = {n.module for n in ast.walk(ast.parse(flags[2])) if isinstance(n, ast.ImportFrom)}
    assert not (imports & {"scripts.qualify_tw_dashboard_cold_reader", "playwright.sync_api",
                           "scripts.activate_tw_dashboard_reader_overlay", "scripts.audit_public_tw_dashboard_nightly",
                           "scripts.verify_tw_day_trade_dashboard_functions"})
    assert "scripts.serve_public_dashboards" in imports
    assert "stockagent.live.service_code_release" in imports


@pytest.mark.parametrize(("flags", "expected"), [
    (["--qualify-cold", "/new"], "supplied together"),
    (["--qualify-cold", "/new", "--positive-session", "2026-12-02"], "read_recovery apply only"),
    (["--apply", "--profile", "read_recovery", "--qualify-cold", "/new", "--positive-session", "2026-12-02",
      "--cold-proof", "/other"], "without external cold proofs"),
])
def test_reject_ambiguous_or_unprotected_automatic_cold_admission(flags, expected, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["activate", "--release", "/release", "--tests", "/tests",
                                     "--work", "/work", "--session", "2026-12-02", *flags])
    with pytest.raises(SystemExit) as error:
        activate()
    assert error.value.code == 2
    assert expected in capsys.readouterr().err


def missing_reference(**changes):
    good = dict(channel="preopen-reference", mode_count=8, count_text="當日 · 已更新 0/8 模式 · 0 筆",
                body_text="此交易日尚無通過驗收的 08:30 重算；盤後參考仍可單獨查看。",
                payload_rows=0, rendered_rows=0, can_page=False)
    return empty_reference_readback(**{**good, **changes})


def test_unavailable_reference_passes_only_ui_and_does_not_certify_publication():
    assert missing_reference() == {"ui_state": "explicit_source_unavailable", "modes": 0, "rows": 0,
                                   "source_publication_verified": False}


@pytest.mark.parametrize("changes", [{"count_text": "已更新 8/8 模式 · 0 筆"}, {"body_text": "讀取中"},
                                      {"body_text": "逾時"}, {"payload_rows": 1}, {"rendered_rows": 1},
                                      {"can_page": True}, {"mode_count": 0}])
def test_no_reference_cannot_mask_an_incorrect_or_failed_view(changes):
    with pytest.raises(ValueError, match="empty state"):
        missing_reference(**changes)


def test_preopen_public_only_hotfix_requires_fresh_complete_non_executable_prior_close():
    from scripts.observe_tw_day_trade_signal_phases import EXPECTED

    def at(hhmm):
        return datetime.fromisoformat(f"2026-12-04T{hhmm}:00+08:00")

    day, prior = "2026-12-04", "2026-12-03"
    assert reference_clock_runway(at("08:03"), day)
    assert reference_clock_runway(at("08:14"), day)
    for clock in ("08:02", "08:15", "08:30", "09:00"):
        assert not reference_clock_runway(at(clock), day)
    modes = {market: {"price_date": prior, "stale": False, "executable": False, "phase": "close"}
             for market in EXPECTED}
    proof = {"observed_at": at("08:09").isoformat(), "session_date": day, "previous_price_date": prior,
             "expected_close_date": prior, "simulation_only": True, "production_order_possible": False,
             "completed_modes": modes}
    admit = lambda row, time=at("08:13"): reference_clock_admitted(row, session=day, prior=prior, now=time)
    assert admit(proof)
    assert not admit(proof, at("08:08"))
    assert not admit(proof, at("08:20"))
    assert not admit({**proof, "previous_price_date": day})
    market = next(iter(modes))
    for override in ({"stale": True}, {"executable": True}, {"phase": "preopen"}):
        assert not admit({**proof, "completed_modes": {**modes, market: {**modes[market], **override}}})
    assert not admit({**proof, "completed_modes": {k: v for k, v in modes.items() if k != market}})


def test_archival_browser_latency_does_not_conflate_wire_and_display():
    report = browser_latency_readback({
        "checks": [{"id": "18.year_to_date_signals", "state": "passed", "ms": 16_268},
                   {"id": "invalid", "state": "passed", "ms": float("nan")}],
        "wire_timing": [
            {"path": "/tw-day-trade/api/signals", "status": 200, "ttfb_ms": 25_328, "duration_ms": 25_419,
             "start_date": "2026-01-01", "end_date": "2026-12-03","range":"all","encoding":"not-whitelisted",
             "origin_ms":{"app":120,"build":116,"cache_wait":-1,"arbitrary":"do not export"}},
            {"path": "/tw-day-trade/api/events", "status": 503, "ttfb_ms": 50, "duration_ms": 51},
            {"path": "/tw-day-trade/api/positions", "status": 200, "ttfb_ms": 80, "duration_ms": 70},
            {"path": "/tw-day-trade/assets/style.css", "status": 200, "ttfb_ms": 1, "duration_ms": 2},
        ],
    })
    assert report["timed_checks"] == 1
    assert report["timed_api_responses"] == 2
    assert report["api_responses_without_valid_timing"] == 1
    assert report["slowest_checks"][0]["ms"] == 16_268
    assert report["slowest_first_byte"][0]["after_first_byte_ms"] == 91
    assert report["slowest_first_byte"][0]["origin_ms"] == {"app":120,"build":116}
    assert report["slowest_first_byte"][0]["range"] == "all" and "encoding" not in report["slowest_first_byte"][0]
    assert report["slowest_first_byte"][1]["origin_ms"] == {}
    assert report["slowest_first_byte"][1]["status"] == 503


def test_slow_origin_residual_requires_complete_nonoverlapping_timing():
    def measure(**origin):
        return browser_latency_readback({"wire_timing": [
            {"path":"/tw-day-trade/api/signals","status":200,"ttfb_ms":25069,
             "duration_ms":25102,"origin_ms":origin}]})["slowest_origin_residual"]
    row = measure(app=24846.435,build=1056.772,cache_wait=.002)
    assert row["origin_outside_build_and_key_wait_ms"] == 23789.661
    assert measure(app=5, build=2) is None
    assert measure(app=5, build=4, cache_wait=2) is None
    assert measure(app=5, build=3, cache_wait=2)["origin_outside_build_and_key_wait_ms"] == 0


def test_live_inventory_deadline_includes_transfer_and_cannot_pass_from_304_alone():
    def verify(*samples):
        return browser_latency_readback({"wire_timing":[{"path":"/tw-day-trade/api/live-snapshot",
            "status":status,"ttfb_ms":first,"duration_ms":total} for status, first, total in samples]})["live_inventory"]
    assert verify()["state"] == verify((304, 2, 3))["state"] == "not_observed"
    assert verify((200, 100, 80))["state"] == "not_observed"
    assert verify((200, 1, 2), (200, 100, 80))["state"] == "not_observed"
    assert verify((200, 150, 30000))["state"] == "failed"
    assert verify((200, 2, 3), (503, 1, 2))["failure_count"] == 1
    assert verify((200, 2, 3), (304, 29999, 30001))["state"] == "failed"
    result = verify((200, 90, 100), (304, 4, 5))
    assert (result["state"], result["bodies"], result["revalidations"]) == ("passed", 1, 1)
    assert result["cache_state"] == "not_inferred"
