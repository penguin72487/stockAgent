"""Completed-close reads share the source fence; real builds remain exclusive."""
from copy import deepcopy
from datetime import datetime, timedelta
import fcntl
import json
import os
from types import SimpleNamespace

import pytest

from scripts import finalize_tw_public_completed_session as finalizer


LABELS = (
    "corporate_action_reference", "stock_panel",
    "corporate_action_entitlements", "public_features",
)


def state(*stale):
    errors = {name: (["stale dependency"] if name in stale else []) for name in LABELS}
    return {
        "dates": {name: "2026-10-14" for name in (*LABELS, "twse_close", "tpex_close")},
        "derived_errors": errors,
        "errors": [f"{name}: stale dependency" for name in stale],
        "current": not stale,
    }


@pytest.fixture
def configured(tmp_path, monkeypatch):
    live = tmp_path / "live" / "data_tw_public"
    live.mkdir(parents=True)
    args = SimpleNamespace(
        workers=2, step_attempts=2, step_retry_base_seconds=0,
        public_feature_incremental_days=14, live_root=live,
        publication_root=tmp_path / "publications", receipt=tmp_path / "receipt.json",
        expected_date="2026-10-14", publication_phase=None, force=False,
    )
    monkeypatch.setattr(finalizer, "parse_args", lambda: args)
    monkeypatch.setattr(finalizer, "_accepted_close_publication", lambda *a, **k: (
        "close_final", {"completed_at_taipei": "2026-10-14T14:40:00+08:00"}, {},
    ))
    monkeypatch.setattr(finalizer, "_build_commands", lambda **k: [[name] for name in LABELS])
    return args, live.parent / ".locks" / "tw-public-refresh.lock"


def forbidden(*args, **kwargs):
    raise AssertionError("already-current close attempted a build or provider request")


@pytest.mark.parametrize("requested", [None, "close_initial"])
def test_waiting_initial_cannot_overwrite_accepted_final(configured, monkeypatch, requested):
    args, _ = configured
    args.publication_phase = requested
    first = {"completed_at_taipei":"2026-10-14T14:02:00+08:00"}
    final = {"completed_at_taipei":"2026-10-14T18:22:00+08:00"}
    old = {"status":"ok","expected_date":args.expected_date,"source_publication_phase":"close_final",
           "source_publication_completed_at_taipei":final["completed_at_taipei"]}
    args.receipt.write_text(json.dumps(old))
    states = iter([("close_initial", first, {}), ("close_final", final, {}), ("close_final", final, {})])
    monkeypatch.setattr(finalizer,"_accepted_close_publication",lambda *a,**k:next(states))
    monkeypatch.setattr(finalizer,"_derived_state",lambda *a,**k:state())
    monkeypatch.setattr(finalizer,"_build_commands",forbidden)
    if requested:
        assert finalizer.main() == 75
        assert json.loads(args.receipt.read_bytes()) == old
    else:
        assert finalizer.main() == 0
        assert json.loads(args.receipt.read_bytes())["source_publication_phase"] == "close_final"


def test_revision_arriving_during_validation_requires_new_derivation(configured, monkeypatch):
    args, _ = configured
    one = {"completed_at_taipei":"2026-10-14T18:22:00+08:00","rows_generation":1}
    two = {**one,"rows_generation":2}
    seen = iter([one,one,two])
    monkeypatch.setattr(finalizer,"_accepted_close_publication",lambda *a,**k:("close_final",next(seen),{}))
    monkeypatch.setattr(finalizer,"_derived_state",lambda *a,**k:state())
    assert finalizer.main() == 75
    assert not args.receipt.exists()
    assert json.loads(args.receipt.with_name("receipt.last_unapplied.json").read_bytes())["reason"]=="newer_session_or_source"


def test_stale_day_failure_cannot_replace_next_accepted_session(tmp_path):
    path=tmp_path/"latest.json"
    assert finalizer._publish_current_receipt(path,{"status":"ok","expected_date":"2026-12-01"})
    assert not finalizer._publish_current_receipt(path,{"status":"failed","expected_date":"2026-11-30"})
    assert json.loads(path.read_bytes())["expected_date"]=="2026-12-01"


@pytest.mark.parametrize('ready',[False,True])
def test_accept_only_never_builds_and_publishes_only_while_same_generation_is_locked(configured,monkeypatch,ready):
    args,lock=configured;args.accept_current_only=True
    args.receipt.write_text('old accepted receipt')
    monkeypatch.setattr(finalizer,'_derived_state',lambda *a,**k:state() if ready else state('stock_panel'))
    monkeypatch.setattr(finalizer,'_build_commands',forbidden)
    monkeypatch.setattr(finalizer,'require_working_stream_headroom',forbidden)
    real=finalizer._atomic_json
    def write(path,payload):
        assert_lock(lock,reader_allowed=True)
        assert payload['status']=='ok';real(path,payload)
    monkeypatch.setattr(finalizer,'_atomic_json',write)
    assert finalizer.main()==(0 if ready else 75)
    if not ready:assert args.receipt.read_text()=='old accepted receipt'


def assert_lock(lock_path, *, reader_allowed):
    with lock_path.open("a+") as other:
        if reader_allowed:
            fcntl.flock(other, fcntl.LOCK_SH | fcntl.LOCK_NB)
            fcntl.flock(other, fcntl.LOCK_UN)
        else:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_SH | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_current_generation_validates_once_allows_readers_and_excludes_writers(configured, monkeypatch):
    args, lock_path = configured
    observed = []

    def validated(*a, **k):
        assert_lock(lock_path, reader_allowed=True)
        observed.append(k)
        return state()

    monkeypatch.setattr(finalizer, "_derived_state", validated)
    monkeypatch.setattr(finalizer, "_build_commands", forbidden)
    monkeypatch.setattr(finalizer.subprocess, "run", forbidden)
    assert finalizer.main() == 0
    receipt = json.loads(args.receipt.read_bytes())
    assert len(observed) == receipt["derived_validation_count"] == 1
    assert receipt["source_lease_mode"] == "shared"
    assert receipt["before"] == receipt["after"] == state()
    assert receipt["reused"] is True and receipt["steps"] == []
    assert receipt["status"] == "ok"
    assert receipt["derived_validation_contract"] == "completed_session_read_then_write_v2"
    with lock_path.open("a+") as writer:
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_closed_write_capacity_does_not_start_builders_or_report_reuse(configured, monkeypatch):
    args, lock_path = configured
    monkeypatch.setattr(finalizer, "_derived_state", lambda *a, **k: state("stock_panel"))
    monkeypatch.setattr(finalizer, "_build_commands", forbidden)
    monkeypatch.setattr(finalizer.subprocess, "run", forbidden)

    def capacity(path):
        assert path == args.live_root
        assert_lock(lock_path, reader_allowed=False)
        raise finalizer.SourceWorkingCapacityDeferred({
            "state": "deferred", "reason": "filesystem_reserve",
            "available_bytes": 51, "required_bytes": 64,
        })

    monkeypatch.setattr(finalizer, "require_working_stream_headroom", capacity)
    assert finalizer.main() == 75
    receipt = json.loads(args.receipt.read_bytes())
    assert receipt["status"] == "capacity_deferred"
    assert receipt["derived_commands_started"] == 0 and not receipt["steps"]
    assert receipt["capacity_admission"]["reason"] == "filesystem_reserve"
    assert receipt["reused"] is False and not receipt["after"]["current"]
    with lock_path.open("a+") as writer:
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_upgrade_revalidates_and_reuses_generation_completed_by_another_writer(configured, monkeypatch):
    args, lock_path = configured
    observations = []
    real_flock = fcntl.flock
    upgraded = False

    def convert(fd, operation):
        nonlocal upgraded
        # Only the source SH->EX conversion can yield this source lease.
        # The independent latest-pointer lock must not release the source.
        descriptor = fd if isinstance(fd, int) else fd.fileno()
        if operation == fcntl.LOCK_EX and os.path.samestat(os.fstat(descriptor), lock_path.stat()):
            # Simulate the documented non-atomic conversion: an intervening
            # producer finishes before this owner obtains its exclusive lease.
            real_flock(fd, fcntl.LOCK_UN)
            with lock_path.open("a+") as producer:
                real_flock(producer, fcntl.LOCK_EX | fcntl.LOCK_NB)
                upgraded = True
                real_flock(producer, fcntl.LOCK_UN)
        return real_flock(fd, operation)

    def validated(*a, **k):
        observations.append(upgraded)
        return state() if upgraded else state("stock_panel")

    monkeypatch.setattr(finalizer.fcntl, "flock", convert)
    monkeypatch.setattr(finalizer, "_derived_state", validated)
    monkeypatch.setattr(finalizer, "_build_commands", forbidden)
    monkeypatch.setattr(finalizer.subprocess, "run", forbidden)
    assert finalizer.main() == 0
    receipt = json.loads(args.receipt.read_bytes())
    assert observations == [False, True]
    assert receipt["before"] == receipt["after"] == state()
    assert receipt["source_lease_mode"] == "exclusive"
    assert receipt["derived_validation_count"] == 2 and receipt["reused"] is True


@pytest.mark.parametrize("advance_before_upgrade", [False, True])
def test_stale_close_worker_never_builds_after_canonical_close_advances(configured, monkeypatch, advance_before_upgrade):
    args, _ = configured
    stale = state("public_features")
    advanced = deepcopy(stale)
    advanced["dates"]["twse_close"] = "2026-10-15"
    states = iter([advanced] if advance_before_upgrade else [stale, advanced])
    monkeypatch.setattr(finalizer, "_derived_state", lambda *a, **k: next(states))
    monkeypatch.setattr(finalizer, "require_working_stream_headroom", forbidden)
    monkeypatch.setattr(finalizer, "_build_commands", forbidden)
    monkeypatch.setattr(finalizer.subprocess, "run", forbidden)
    assert finalizer.main() == 75
    receipt = json.loads(args.receipt.read_bytes())
    assert receipt["status"] == "waiting_source" and receipt["derived_commands_started"] == 0
    assert receipt["actual_close_dates"] == {"twse_close": "2026-10-15", "tpex_close": "2026-10-14"}


def test_stale_steps_and_retries_still_run_exclusively_and_require_final_validation(configured, monkeypatch):
    args, lock_path = configured
    stale = set(LABELS)
    calls = []
    validation_count = 0

    def validated(*a, **k):
        nonlocal validation_count
        validation_count += 1
        assert_lock(lock_path, reader_allowed=validation_count == 1)
        return state(*(name for name in LABELS if name in stale))

    def build(command, **kwargs):
        assert_lock(lock_path, reader_allowed=False)
        calls.append(command[0])
        if len(calls) == 1:
            return SimpleNamespace(returncode=1)
        stale.discard(command[0])
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(finalizer, "_derived_state", validated)
    monkeypatch.setattr(finalizer.subprocess, "run", build)
    assert finalizer.main() == 0
    receipt = json.loads(args.receipt.read_bytes())
    assert calls == [LABELS[0], *LABELS]
    assert receipt["derived_validation_count"] == validation_count == 12
    assert receipt["source_lease_mode"] == "exclusive" and receipt["reused"] is False
    assert receipt["before"]["current"] is False and receipt["after"] == state()
    assert [row["attempt_count"] for row in receipt["steps"]] == [2, 1, 1, 1]


def test_force_keeps_all_four_builds_even_when_the_original_generation_is_current(configured, monkeypatch):
    args, lock_path = configured
    args.force = True
    calls = []
    monkeypatch.setattr(finalizer, "_derived_state", lambda *a, **k: state())

    def build(command, **kwargs):
        assert_lock(lock_path, reader_allowed=False)
        calls.append(command[0])
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(finalizer.subprocess, "run", build)
    assert finalizer.main() == 0
    receipt = json.loads(args.receipt.read_bytes())
    assert calls == list(LABELS) and receipt["derived_validation_count"] == 11
    assert receipt["source_lease_mode"] == "exclusive" and receipt["reused"] is False


def test_failed_dependency_is_not_accepted_or_hidden_by_reuse(configured, monkeypatch):
    args, _ = configured
    monkeypatch.setattr(finalizer, "_derived_state", lambda *a, **k: state("stock_panel"))
    monkeypatch.setattr(finalizer.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=1))
    assert finalizer.main() == 1
    receipt = json.loads(args.receipt.read_bytes())
    assert receipt["status"] == "failed" and receipt["after"]["current"] is False
    assert receipt["reused"] is False and len(receipt["steps"]) == 1
    assert receipt["steps"][0]["attempt_count"] == 2


@pytest.mark.parametrize("builder", ["stock_panel", "public_features"])
def test_capacity_deferred_releases_lease_without_repeating_or_claiming_ready(configured, monkeypatch, builder):
    args, lock_path = configured
    calls = []
    monkeypatch.setattr(finalizer, "_derived_state", lambda *a, **k: state(builder))

    def build(command, **kwargs):
        calls.append(command[0])
        return SimpleNamespace(returncode=75)

    monkeypatch.setattr(finalizer.subprocess, "run", build)
    assert finalizer.main() == 75
    receipt = json.loads(args.receipt.read_bytes())
    assert calls == [builder]
    assert receipt["status"] == "capacity_deferred" and receipt["after"]["current"] is False
    assert receipt["reused"] is False and receipt["derived_commands_started"] == 1
    assert receipt["capacity_admission"] == {
        "state": "deferred", "reason": "builder_capacity_deferred", "step": receipt["steps"][0]["step"],
    }
    assert receipt["steps"][0]["attempt_count"] == 1
    assert receipt["steps"][0]["attempts"][0]["retry_deferred"] == "capacity"
    with lock_path.open("a+") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_source_owner_retries_child_deferral_then_verifies_fresh_generation(configured, monkeypatch):
    from scripts import watch_tw_public_source_events as events

    args, _ = configured
    events_root = args.receipt.parent / "events"
    args.receipt = events_root.parent / "completed_session" / "latest.json"
    observed = datetime.fromisoformat(f"{args.expected_date}T15:01:00+08:00")

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return observed.astimezone(tz)

    owner = {"completed_session_pending": {"datasets": ["cbc_usdtwd_closing_rate"],
             "reasons": ["official_close_accepted"], "first_pending_at_taipei": observed.isoformat()}}
    current = False
    builds = []

    def build(command, **kwargs):
        nonlocal current
        builds.append(command[0])
        current = len(builds) > 1
        return SimpleNamespace(returncode=0 if current else 75)

    def launch(command, **kwargs):
        code = finalizer.main()
        return SimpleNamespace(returncode=code, poll=lambda: code)

    monkeypatch.setattr(events, "datetime", Clock)
    monkeypatch.setattr(events, "_latest_completed_taiex_session", lambda *a, **k: args.expected_date)
    monkeypatch.setattr(finalizer, "require_working_stream_headroom", lambda *a: None)
    monkeypatch.setattr(finalizer, "_derived_state", lambda *a, **k: state() if current else state("public_features"))
    monkeypatch.setattr(finalizer.subprocess, "run", build)
    monkeypatch.setattr(events.subprocess, "Popen", launch)

    def drain(at):
        return events._drain_completed_session_reconcile(owner, live_root=args.live_root,
            state_root=events_root, heartbeat_seconds=10, observed=at)

    assert drain(observed)["status"] == "capacity_deferred"
    retry_at = datetime.fromisoformat(owner["completed_session_pending"]["next_retry_at_taipei"])
    assert not json.loads(args.receipt.read_bytes())["after"]["current"]
    assert drain(retry_at - timedelta(seconds=1))["status"] == "retry_deferred"
    assert builds == ["public_features"]
    assert drain(retry_at)["status"] == "ok"
    assert json.loads(args.receipt.read_bytes())["after"]["current"]
    assert builds == ["public_features", "public_features"]
    assert "completed_session_pending" not in owner


def test_untyped_exit_75_is_not_misreported_as_capacity(configured, monkeypatch):
    args, _ = configured
    monkeypatch.setattr(finalizer, "_derived_state", lambda *a, **k: state("corporate_action_reference"))
    monkeypatch.setattr(finalizer.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=75))
    assert finalizer.main() == 1
    receipt = json.loads(args.receipt.read_bytes())
    assert receipt["status"] == "failed" and not receipt["after"]["current"]
    assert "capacity_admission" not in receipt
    assert receipt["steps"][0]["attempt_count"] == args.step_attempts


def test_missing_publication_never_obtains_a_source_lease_or_calls_a_builder(configured, monkeypatch):
    args, lock_path = configured
    monkeypatch.setattr(finalizer, "_accepted_close_publication", lambda *a, **k: (
        None, {}, {"close_final": ["official close incomplete"]},
    ))
    monkeypatch.setattr(finalizer, "_derived_state", forbidden)
    monkeypatch.setattr(finalizer.subprocess, "run", forbidden)
    assert finalizer.main() == 75
    receipt = json.loads(args.receipt.read_bytes())
    assert receipt["status"] == "waiting_source" and not lock_path.exists()


@pytest.mark.parametrize("fresh_for_expected_day", [True, False])
def test_native_entitlement_failure_yields_to_canonical_retry_only_with_current_receipt(
    configured, monkeypatch, fresh_for_expected_day,
):
    args, lock_path = configured
    calls = []
    path = args.live_root / "tw_corporate_action_entitlements.attempt.summary.json"
    monkeypatch.setattr(finalizer, "_derived_state", lambda *a, **k: state("corporate_action_entitlements"))

    def incomplete(command, **kwargs):
        assert_lock(lock_path, reader_allowed=False)
        calls.append(command)
        finalizer._atomic_json(path, {"coverage_end": args.expected_date if fresh_for_expected_day else "2026-10-13",
            "coverage_complete": False, "failure_count": 1, "raw_receipt_manifest": {"sha256": "recorded"}})
        return SimpleNamespace(returncode=2)

    monkeypatch.setattr(finalizer.subprocess, "run", incomplete)
    assert finalizer.main() == 1
    proof = json.loads(args.receipt.read_bytes())
    attempts = proof["steps"][0]["attempts"]
    assert proof["status"] == "failed" and not proof["after"]["current"]
    assert len(calls) == len(attempts) == (1 if fresh_for_expected_day else 2)
    assert attempts[-1].get("retry_deferred") == ("official_entitlements_incomplete" if fresh_for_expected_day else None)
    with lock_path.open("a+") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)


@pytest.mark.parametrize("defect", ["date", "dependency", "coverage"])
def test_every_real_derived_error_still_prevents_fast_current_reuse(configured, monkeypatch, defect):
    args, _ = configured
    broken = deepcopy(state("public_features"))
    broken["errors"] = [defect]
    monkeypatch.setattr(finalizer, "_derived_state", lambda *a, **k: deepcopy(broken))
    monkeypatch.setattr(finalizer.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=0))
    assert finalizer.main() == 1
    receipt = json.loads(args.receipt.read_bytes())
    assert receipt["source_lease_mode"] == "exclusive" and receipt["status"] == "failed"
    assert receipt["steps"][0]["attempt_count"] == 2


@pytest.mark.parametrize("defect", [None, "one_source", "replaced", "stale_market", "early_clock"])
def test_late_stock_close_uses_both_downloads_not_aggregate_phase(tmp_path, monkeypatch, defect):
    publications = tmp_path / "publications"
    events = tmp_path / "events"
    events.mkdir()
    now = datetime.now(finalizer.TAIPEI)
    day = (now - timedelta(days=1)).date().isoformat()
    rows = {name: {"dataset": name, "source": source, "last_download_status": "ok",
                   "observed_version": "same", "applied_version": "same",
                   "last_applied_at_taipei": f"{day}T18:05:00+08:00"}
            for name, source in finalizer.STOCK_CLOSE_SOURCES.items()}
    if defect == "one_source":
        rows.pop("tpex_daily_ohlcv")
    elif defect == "replaced":
        rows["twse_daily_ohlcv"]["observed_version"] = "new-and-unapplied"
    elif defect == "early_clock":
        rows["tpex_daily_ohlcv"]["last_applied_at_taipei"] = f"{day}T13:15:00+08:00"
    (events / "latest.json").write_text(json.dumps({"status": "degraded", "datasets": rows}))
    monkeypatch.setattr(finalizer, "_max_date",
                        lambda p: "2026-02-26" if defect == "stale_market" and p.name.startswith("tpex") else day)
    phase, evidence, failures = finalizer._accepted_close_publication(
        publications, expected_date=day, live_root=tmp_path)
    assert failures  # The aggregate event receipt never passed.
    if defect is not None:
        assert phase is None and evidence == {}
    else:
        assert phase == "close_event" and evidence["contract"] == "stock_close_from_downloader_events_v1"
        assert evidence["source_event_receipt"] == str(events / "latest.json")
        assert evidence["completed_at_taipei"] == f"{day}T18:05:00+08:00"
        assert set(evidence["source_versions"]) == set(finalizer.STOCK_CLOSE_SOURCES)
