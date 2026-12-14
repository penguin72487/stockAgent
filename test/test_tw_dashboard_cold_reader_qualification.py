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


@pytest.mark.parametrize("scenario", [
    "success", "unverified", "before_write", "after_write", "wrong_mount", "old_not_running",
    "late_pin", "roster_drift", "undo_failed", "install_takeover", "restart_timeout", "same_owner",
    "bad_native", "browser_takeover", "browser_pid", "browser_pin", "browser_mount", "failed_takeover",
    "undo_takeover", "success_eio", "failure_eio", "undo_eio",
])
def test_handoff_never_infers_recovery_from_the_drop_in_alone(monkeypatch, scenario):
    from scripts import activate_tw_dashboard_reader_overlay as deploy

    old, new = Path("/previous"), Path("/candidate")
    steps, evidence = [], []
    roster = [f"test{i}" for i in range(8)]
    problem = ValueError("synthetic input must not appear in receipts")
    io_error = OSError(5, "private path must not be recorded")
    pin, invocation, pid = old, 1, 101

    def owner(unit):
        assert unit == deploy.PUBLIC
        return dict(ActiveState="active", MainPID=str(10 + invocation), InvocationID=str(invocation))

    def install(path, root, **kw):
        nonlocal pin, invocation
        assert kw["expected_previous"] == pin
        steps.append(("install", path))
        if path == new:
            if scenario == "unverified":
                problem.unit_rollback_verified = False
                raise problem
            if scenario == "before_write":
                raise problem
            if scenario == "install_takeover":
                invocation += 1
        else:
            assert path == old and kw["rollback_from"] == new and pin == new
            if scenario in ("undo_failed", "undo_eio"):
                raise OSError("blocked undo")
            if scenario == "undo_takeover":
                invocation += 1
        pin = path

    def manager(action, unit):
        nonlocal invocation, pid
        assert unit == deploy.PUBLIC and action == "restart"
        steps.append((action, pin))
        if scenario != "same_owner":
            invocation += 1
            pid += 1
        if scenario == "restart_timeout":
            raise problem  # A changed unit after an uncertain request is not ours.

    def bind(path, _root, *, role):
        assert role == "public"
        steps.append(("bind", path))
        if (pin != path or (scenario == "wrong_mount" and invocation == 3)
                or (scenario == "browser_mount" and ("browser", new) in steps)):
            raise RuntimeError("mount mismatch")

    def verify(path, role):
        steps.append(("native", path))
        assert role == "public"
        if path == new and scenario == "bad_native":
            raise problem
        if invocation == 3 and scenario == "old_not_running":
            raise RuntimeError("old PID missing")
        return {"native_python_pid": pid}

    def scope(*, before_fetch=None):
        nonlocal pin
        if before_fetch is not None:
            before_fetch()
        steps.append(("roster", pin))
        if scenario == "late_pin" and invocation == 3:
            pin = new
        return [] if scenario == "roster_drift" else roster

    def browser(*_):
        nonlocal invocation, pin, pid
        steps.append(("browser", pin))
        if scenario in ("browser_takeover", "failed_takeover"):
            invocation += 1
        if scenario == "browser_pid":
            pid += 1
        if scenario == "browser_pin":
            pin = old
        if scenario not in ("success", "success_eio") and not scenario.startswith("browser_"):
            raise problem
        return ["ok"]

    def record(state, **fields):
        evidence.append((state, fields))
        if scenario.endswith("_eio"):
            raise io_error

    monkeypatch.setattr(deploy, "install_drop_in", install)
    monkeypatch.setattr(deploy, "manager", manager)
    monkeypatch.setattr(deploy, "_verify_role", verify)
    monkeypatch.setattr(deploy, "_unit_owner", owner)
    monkeypatch.setattr(deploy, "native_owner_pid", lambda *_a, **_kw: pid)
    monkeypatch.setattr(deploy, "verify_configured_bindings", bind)
    monkeypatch.setattr(deploy, "configured_release", lambda *_a, **_kw: pin)

    def run():
        deploy._handoff_reader(new, old, roster, scope, browser, record)

    if scenario in ("success", "success_eio"):
        if scenario == "success_eio":
            with pytest.raises(OSError) as caught:
                run()
            assert caught.value is io_error
        else:
            run()
        assert evidence == [("native_reader_verified", {"local_browser": ["ok"]})]
        assert steps[steps.index(("browser", new)) + 1:] == [
            ("roster", new), ("bind", new), ("native", new)]
        assert [s for s in steps if s[0] in ("install", "restart")] == [("install", new), ("restart", new)]
        return

    with pytest.raises((ValueError, RuntimeError)) as caught:
        run()
    if scenario not in ("roster_drift", "install_takeover", "same_owner") and not scenario.startswith("browser_"):
        assert caught.value is problem
    if scenario.endswith("_eio"):
        assert "failure receipt not confirmed" in caught.value.__notes__[-1]
        assert "private path" not in str(caught.value.__notes__)
    assert len(evidence) == 1
    status, fields = evidence[0]
    assert str(problem) not in json.dumps(fields)
    ok = scenario in ("before_write", "after_write", "failure_eio")
    assert fields["service_restore_verified"] is ok
    assert status == ("admission_failed_prior_reader_restored" if ok else "admission_failed_prior_reader_unverified")
    actions = [s for s in steps if s[0] in ("install", "restart")]
    wanted = [("install", new)]
    if scenario not in ("before_write", "unverified", "install_takeover"):
        wanted.append(("restart", new))
    if scenario in ("after_write", "failure_eio", "wrong_mount", "old_not_running", "late_pin", "roster_drift",
                    "undo_failed", "undo_eio", "undo_takeover"):
        wanted.append(("install", old))
        if scenario not in ("undo_failed", "undo_eio", "undo_takeover"):
            wanted.append(("restart", old))
    assert actions == wanted
    if ok:
        assert steps[-2:] == [("bind", old), ("native", old)]


@pytest.mark.parametrize("error_type", ["wrapped", "plain"])
def test_restarted_reader_waits_for_listener_only_while_pinned(monkeypatch, error_type):
    from scripts import activate_tw_dashboard_reader_overlay as control

    elapsed, pauses, calls = 0.0, [], []
    pin = Path("/trial")
    active = ("new", 2, 3)
    monkeypatch.setattr(control, "_reader_identity", lambda: active)
    monkeypatch.setattr(control, "configured_release", lambda *a, **kw: pin)

    def wait(delay):
        nonlocal elapsed
        assert 0 < delay <= 1.0
        elapsed += delay
        pauses.append(delay)

    def read(*, before_fetch):
        before_fetch()
        calls.append(elapsed)
        if elapsed < 2:
            cause = ConnectionRefusedError(111, "fixture")
            raise control.URLError(cause) if error_type == "wrapped" else cause
        return ["ready"]

    assert control._read_starting_roster(pin, active, read, clock=lambda: elapsed, retry_wait=wait) == ["ready"]
    assert calls[0] == 0 and len(pauses) + 1 == len(calls)
    assert 2 <= elapsed < 15


@pytest.mark.parametrize("scenario", [
    "unchanged_timeout", "oversleep", "pin", "new_pid", "terminal_response", "bad_roster",
    "unexpected_error", "connect_timeout", "name_resolution", "new_invocation_on_success",
])
def test_reader_startup_fails_closed_on_timeout_or_changed_authority(monkeypatch, scenario):
    from scripts import activate_tw_dashboard_reader_overlay as control

    target = pin = Path("/trial")
    expected = current = ("new", 20, 30)
    attempts, delays = [], []
    elapsed = 0.
    monkeypatch.setattr(control, "_reader_identity", lambda: current)
    monkeypatch.setattr(control, "configured_release", lambda *a, **kw: pin)
    error = {
        "bad_roster": ValueError("invalid roster"),
        "terminal_response": control.HTTPError("http://localhost", 503, "busy", {}, None),
        "connect_timeout": control.URLError(TimeoutError()),
        "name_resolution": control.URLError("unavailable"),
        "unexpected_error": ConnectionResetError(),
    }.get(scenario, ConnectionRefusedError())

    def wait(delay):
        nonlocal elapsed, pin, current
        elapsed += 20 if scenario == "oversleep" else delay
        delays.append(delay)
        if scenario == "pin":
            pin = Path("/changed")
        elif scenario == "new_pid":
            current = ("new", 20, 31)

    def read(*, before_fetch):
        nonlocal current
        before_fetch()
        assert len(attempts) < 25 and elapsed < 15
        attempts.append(elapsed)
        if scenario == "new_invocation_on_success":
            current = ("another", 20, 30)
            return ["ready"]
        raise error

    changed = scenario in {"pin", "new_pid", "new_invocation_on_success"}
    with pytest.raises(RuntimeError if changed else type(error)) as caught:
        control._read_starting_roster(target, expected, read, clock=lambda: elapsed, retry_wait=wait)
    if not changed:
        assert caught.value is error
    if scenario == "unchanged_timeout":
        assert 14 <= elapsed < 15 and 2 < len(attempts) < 25
    else:
        assert len(attempts) == 1
        assert len(delays) == int(scenario in {"oversleep", "pin", "new_pid"})


def test_handoff_waits_during_candidate_start_and_actual_recovery_only(monkeypatch):
    from scripts import activate_tw_dashboard_reader_overlay as control

    old, new = Path("/a"), Path("/b")
    pin, pid = old, 10
    got, reads, phases = [], [], []
    problem = ValueError("private injected UI failure")
    real_wait = control._read_starting_roster

    def install(current, *args, **kw):
        nonlocal pin
        assert current == new or kw["rollback_from"] == new
        pin = current

    def restart(current, previous):
        nonlocal pid
        assert pin == current and previous == ("start", pid, pid)
        pid += 1
        return "start", pid, pid

    def fetch(*, before_fetch):
        before_fetch()
        reads.append((pin, pid))
        if len(reads) in (1, 3):
            raise control.URLError(ConnectionRefusedError(111, "not listening yet"))
        return ["simulation"]

    def check(current, identifier, scope, **kw):
        phases.append((current, identifier[1]))
        return real_wait(current, identifier, scope, retry_wait=lambda _: None, **kw)

    def fail_ui(*args):
        raise problem

    monkeypatch.setattr(control, "_reader_identity", lambda: ("start", pid, pid))
    monkeypatch.setattr(control, "_check_reader", lambda *a: None)
    monkeypatch.setattr(control, "_restart_reader", restart)
    monkeypatch.setattr(control, "configured_release", lambda *a, **kw: pin)
    monkeypatch.setattr(control, "install_drop_in", install)
    monkeypatch.setattr(control, "_read_starting_roster", check)
    with pytest.raises(ValueError) as caught:
        control._handoff_reader(new, old, ["simulation"], fetch, fail_ui,
                                lambda status, **fields: got.append((status, fields)))
    assert caught.value is problem
    assert reads == [(new, 11), (new, 11), (old, 12), (old, 12)]
    assert phases == [(new, 11), (old, 12)]
    assert got == [("admission_failed_prior_reader_restored",
                    {"reason": "ValueError", "service_restore_verified": True})]


@pytest.mark.parametrize("change", ["pin", "owner", "error", "before_second", "after_response"])
def test_startup_loss_once_forbids_rollback_even_after_an_identical_resample(monkeypatch, change):
    from scripts import activate_tw_dashboard_reader_overlay as control

    old, new = Path("/before"), Path("/after")
    installed, restarted, history, requests = [], [], [], []
    observation = "normal"

    def active():
        nonlocal observation
        if observation in {"owner", "before_second", "after_response"}:
            observation = "normal"
            return ("different", 48, 71)
        return ("new", 20, 30) if restarted else ("old", 10, 11)

    def configured(*a, **kw):
        nonlocal observation
        if observation in {"pin", "error"}:
            failure = observation == "error"
            observation = "normal"
            if failure:
                raise OSError("private configuration path")
            return Path("/brief-change")
        return installed[-1] if installed else old

    def restart(release, previous):
        nonlocal observation
        restarted.append(release)
        if change in {"pin", "owner", "error"}:
            observation = change
        return active() if change != "owner" else ("new", 20, 30)

    def scope(*, before_fetch=None):
        def request():
            nonlocal observation
            requests.append(True)
            observation = change
            if change == "before_second":
                raise ConnectionRefusedError()
            return dict(simulation_only=True, production_order_possible=False,
                        modes=[{"market": str(i)} for i in range(8)])
        return control.read_paper_roster(request, retry_wait=lambda _: None, before_fetch=before_fetch)

    monkeypatch.setattr(control, "_reader_identity", active)
    monkeypatch.setattr(control, "_check_reader", lambda *args: None)
    monkeypatch.setattr(control, "configured_release", configured)
    monkeypatch.setattr(control, "install_drop_in", lambda path, *a, **kw: installed.append(path))
    monkeypatch.setattr(control, "_restart_reader", restart)
    with pytest.raises((RuntimeError, OSError)) as caught:
        control._handoff_reader(new, old, [str(i) for i in range(8)], scope,
                                lambda *args: pytest.fail("lost ownership"),
                                lambda status, **fields: history.append((status, fields)))
    assert type(caught.value) is (OSError if change == "error" else RuntimeError)
    assert len(requests) == int(change in {"before_second", "after_response"})
    assert installed == restarted == [new]
    assert observation == "normal" and configured() == new and active() == ("new", 20, 30)
    assert history[0][0] == "admission_failed_prior_reader_unverified"
    assert history[0][1]["service_restore_verified"] is False
    assert "private configuration path" not in str(history)


def test_startup_deadline_checked_inside_original_roster_retry(monkeypatch):
    from scripts import activate_tw_dashboard_reader_overlay as control

    trial = Path("/pin")
    current = ("current", 20, 30)
    monkeypatch.setattr(control, "_reader_identity", lambda: current)
    monkeypatch.setattr(control, "configured_release", lambda *a, **kw: trial)
    attempts = []
    now = 0.

    def scope(*, before_fetch):
        def request():
            nonlocal now
            attempts.append(now)
            now += 15
            raise ConnectionRefusedError()
        return control.read_paper_roster(request, retry_wait=lambda _: None, before_fetch=before_fetch)

    with pytest.raises(TimeoutError, match="startup window"):
        control._read_starting_roster(trial, current, scope, clock=lambda: now)
    assert attempts == [0.]
