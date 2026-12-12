from __future__ import annotations

import argparse
import csv
from datetime import date, datetime, time as datetime_time, timedelta
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from downloader.download_tw_public_data import DEFAULT_DATASETS
from scripts.check_tw_day_trade_preopen_readiness import evaluate_readiness
from scripts import run_tw_public_0830_check
from scripts import publish_tw_public_cold_release as cold_publication
from scripts import audit_tw_public_data_layer as public_audit
from scripts import finalize_tw_public_completed_session as completed_session
from scripts import watch_tw_public_publication_group as publication
from scripts import watch_tw_public_source_events as source_events
from stockagent.live import tw_public_opening_revision as opening_revision
from stockagent.live.market_status import TwStockDayDecision
from stockagent.live.tw_public_source_guard import (
    TWPublicSourceUpdatePending,
    live_tw_public_source_read_guard,
)
from stockagent.data.working_parquet import store_table


TAIPEI = ZoneInfo("Asia/Taipei")


def test_0830_audit_read_lease_allows_live_readers_but_excludes_writers(tmp_path: Path) -> None:
    live_root = tmp_path / "data_tw_public"
    stocks = live_root / "stocks"
    stocks.mkdir(parents=True)
    (live_root / "tw_corporate_action_reference.parquet").touch()
    lock_path = tmp_path / ".locks" / "tw-public-refresh.lock"
    lock_path.parent.mkdir()
    with lock_path.open("a+", encoding="utf-8") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX)
        with pytest.raises(TWPublicSourceUpdatePending):
            with live_tw_public_source_read_guard(stocks):
                pytest.fail("derived writes must remain exclusive")
        run_tw_public_0830_check._downgrade_refresh_lock_for_audit(owner)
        with live_tw_public_source_read_guard(stocks):
            with lock_path.open("a+", encoding="utf-8") as writer:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # The audit lease remains held after an inference reader finishes.
        with lock_path.open("a+", encoding="utf-8") as writer:
            with pytest.raises(BlockingIOError):
                fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
    with lock_path.open("a+", encoding="utf-8") as writer:
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_0830_revalidates_after_lock_downgrade_before_audit() -> None:
    source = Path("scripts/run_tw_public_0830_check.py").read_text(encoding="utf-8")
    main_source = source[source.index("def main("):]
    downgrade = main_source.index("_downgrade_refresh_lock_for_audit(lock_handle)")
    revalidate = main_source.index("derived_status_after = _derived_data_status(", downgrade)
    audit = main_source.index("audit_started = time.perf_counter()", revalidate)
    assert downgrade < revalidate < audit


def test_0830_failed_full_group_crossing_reader_window_does_not_poll_unrelated_receipt(tmp_path, monkeypatch):
    owner = run_tw_public_0830_check
    now = datetime.fromisoformat("2026-12-11T08:25:34+08:00")
    monkeypatch.setattr(owner, "_accepted_source_names", lambda: {"a", "b"})
    publication = {"status":"failed", "phase":"preopen_all", "failed_datasets":[{"dataset":"b"}],
                   "selected_datasets":["a", "b"], "completed_at_taipei":"2026-12-11T08:25:33+08:00"}
    def plan(pub=publication, failures=("source failed",), observed=now):
        return owner._event_settle_plan(pub, failures, observed=observed, configured=70.0)

    budget, step = plan()
    assert budget == 0 and step["failed_publication_completed_at"] == publication["completed_at_taipei"]
    assert step["not_before"] == "2026-12-11T09:10:00+08:00"
    reads = []
    monkeypatch.setattr(owner, "_json", lambda path: reads.append(path) or {"observed": True})
    monkeypatch.setattr(owner, "_event_monitor_errors", lambda *_a, **_kw: ["failed_probe_count"])
    monkeypatch.setattr(owner.time, "sleep", lambda *_: pytest.fail("useless sleep after fixed rejection"))
    path = tmp_path / "events.json"
    for _ in range(2):
        receipt, errors, _ = owner._wait_for_event_monitor(path, timeout_seconds=budget)
        assert receipt["observed"] and errors == ["failed_probe_count"]
    assert reads == [path, path]
    assert plan(failures=()) == (70.0, None)
    assert plan({**publication, "completed_at_taipei": "2026-12-10T08:25:33+08:00"}) == (70.0, None)
    assert plan({**publication, "selected_datasets": ["b"]}) == (70.0, None)
    assert plan(observed=now.replace(hour=9, minute=10)) == (70.0, None)


@pytest.mark.parametrize("refresh,raced,probe_failed,cold_stale", [
    (refresh, raced, probe_failed, False)
    for refresh, raced in [(False, False), (True, False), (True, True)] for probe_failed in (False, True)
] + [(False, False, False, True)])
def test_0830_main_read_scans_allow_inference_and_recheck_write_upgrade(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, refresh: bool, raced: bool,
    probe_failed: bool, cold_stale: bool,
) -> None:
    """Exercise actual flock calls, including conversion and receipt fencing."""
    owner = run_tw_public_0830_check
    root = tmp_path / "live"
    root.mkdir()
    (tmp_path / "data_tw_public").symlink_to(root)
    config = tmp_path / "config.yaml"
    config.touch()
    receipt = tmp_path / "receipts/latest.json"
    lock_path = tmp_path / ".locks/tw-public-refresh.lock"
    (tmp_path / "eligibility.json").write_text(json.dumps({
        "status": "ok", "trading_date": datetime.now(TAIPEI).date().isoformat()}))
    monkeypatch.setattr(owner, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(owner, "parse_args", lambda: argparse.Namespace(
        config=config, live_root=root, receipt=receipt,
        publication_receipt=tmp_path / "publication.json",
        eligibility_receipt=tmp_path / "eligibility.json",
        event_receipt=tmp_path / "events.json", audit_root=tmp_path / "audit",
        event_settle_seconds=0, force=False))
    monkeypatch.setattr(owner, "_session_contract", lambda *_: ("open", "fixture", ("TSE", "OTC")))
    monkeypatch.setattr(owner, "_latest_completed_taiex_session", lambda *a, **k: "2026-10-15")
    monkeypatch.setattr(owner, "_audit_dependency_state", lambda **k: {"sha256": "same"})
    monkeypatch.setattr(owner, "require_exact_session_eligibility", lambda **k: {})
    monkeypatch.setattr(owner, "_same_session_accepted", lambda *a, **k: True)
    monkeypatch.setattr(owner, "_reuse_accepted_session", lambda **k: None)
    monkeypatch.setattr(owner, "_publication_errors", lambda *a, **k: [])
    probe_errors = ["failed_probe_count"] if probe_failed else []
    waits = []

    def wait(*_args, **_kwargs):
        # The monitor must be able to apply its queued writes while acceptance
        # waits, including when the early lease creation was a no-op.
        if lock_path.exists():
            with lock_path.open("a+") as writer:
                fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        waits.append(True)
        return {}, probe_errors, 0.

    monkeypatch.setattr(owner, "_wait_for_event_monitor", wait)
    checks = []

    def monitor_errors(*_args, **_kwargs):
        checks.append(True)
        return ["status", "blocking_unapplied_event_count"] if cold_stale and len(checks) == 2 else probe_errors

    monkeypatch.setattr(owner, "_event_monitor_errors", monitor_errors)
    monkeypatch.setattr(owner, "create_opening_revision_freeze", lambda *a, **k: {})
    monkeypatch.setattr(owner, "_defer_opening_bulk_step", lambda *a, **k: False)
    monkeypatch.setattr(owner, "_reusable_audit", lambda *a, **k: None if cold_stale else ({"model_safe": True}, {}))
    monkeypatch.setattr(owner, "_live_runtime_errors", lambda **k: [])
    monkeypatch.setattr(owner, "_derived_data_dates", lambda *a: {})
    scans, commands = [], []
    labels = ("corporate_action_reference", "stock_panel", "corporate_action_entitlements", "public_features")

    def status(*a, **k):
        with lock_path.open("a+") as reader:
            try:
                fcntl.flock(reader, fcntl.LOCK_SH | fcntl.LOCK_NB)
                shared = True
            except BlockingIOError:
                shared = False
        with lock_path.open("a+") as writer:
            with pytest.raises(BlockingIOError):
                fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        scans.append(shared)
        needs_build = refresh and not commands and (not raced or len(scans) == 1)
        errors = {label: [] for label in labels}
        if needs_build:
            errors["stock_panel"] = ["fixture source mismatch"]
        return {"current": not needs_build, "errors": errors}

    def run(command, **kwargs):
        assert scans == [True, False], "a builder needs an exclusive, revalidated revision"
        commands.append(command)
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(owner, "_derived_data_status", status)
    monkeypatch.setattr(owner.subprocess, "run", run)
    assert owner.main() == (1 if probe_failed or cold_stale else 0)
    payload = json.loads(receipt.read_bytes())
    assert payload["status"] == ("failed" if probe_failed or cold_stale else "ok")
    assert len(waits) == 2
    if not probe_failed:
        handoff = next(row for row in payload["steps"] if row["step"] == "freeze_opening_source_revision")
        assert handoff["status"] == "outside_freeze_window" and handoff["frozen_at_taipei"] is None
    if cold_stale:
        assert not commands, "do not scan a cold, already-blocked generation"
        assert "event_monitor_before_cold_audit:status" in payload["failures"]
        assert payload["acceptance"]["strict_model_safety_audit"] is False
    elif probe_failed:
        assert scans == [True, True]
        assert not commands, "an upstream failure must not start source/audit rebuilds"
        assert "event_monitor:failed_probe_count" in payload["failures"]
        assert payload["acceptance"]["strict_model_safety_audit"] is (not refresh)
        assert payload["derived_data_status_after"]["current"] is (not refresh)
        assert not any("revision changed" in error for error in payload["failures"])
        if not refresh:
            assert payload["audit_dependency_state"] == {"sha256": "same"}
            assert not any("audit_revision_final:" in error for error in payload["failures"])
    elif not refresh:
        assert scans == [True, True, True]  # before, after, final; not seven scans
        assert not commands
    elif raced:
        assert scans == [True, False, True, True]
        assert not commands, "a competing accepted rebuild makes our write unnecessary"
    else:
        assert scans == [True, False, False, True, True]
        assert len(commands) == 1
    final = next(step for step in payload["steps"] if step["step"] == "freeze_final_acceptance_revision")
    assert final["mode"] == "shared"


def test_publication_receipt_separates_command_success_from_data_completeness() -> None:
    assert publication._download_data_status(None) == "unknown"
    assert publication._download_data_status(
        {"coverage_complete": True, "failed_count": 0}
    ) == "complete"
    assert publication._download_data_status(
        {
            "coverage_complete": False,
            "failed_count": 2,
            "publication_lag_count": 2,
            "blocking_failed_count": 0,
        }
    ) == "waiting_publication"
    assert publication._download_data_status(
        {"coverage_complete": False, "failed_count": 2, "publication_lag_count": 1}
    ) == "incomplete"


def test_preopen_sweep_covers_every_registered_official_dataset() -> None:
    phase = publication.PUBLICATION_PHASES["preopen_all"]
    selected = publication._select_specs(list(phase.selectors))
    assert {spec.name for spec in selected} == set(DEFAULT_DATASETS)
    assert all("research_platform" not in spec.tags for spec in selected)


def test_auto_phase_accepts_two_minute_retry() -> None:
    observed = datetime(2026, 8, 17, 14, 52, tzinfo=TAIPEI)
    phase = publication.resolve_phase(observed, window_minutes=20.0)
    assert phase.name == "institutional_initial"


@pytest.mark.parametrize("phase", publication.PUBLICATION_PHASES.values(), ids=lambda phase: phase.name)
def test_auto_phase_never_selects_a_future_release(phase) -> None:
    boundary = datetime.combine(date(2026, 10, 15), phase.anchor, tzinfo=TAIPEI)
    selected = publication.resolve_phase(boundary - timedelta(microseconds=1), window_minutes=20.0)
    assert selected is None or selected.anchor < phase.anchor
    assert publication.resolve_phase(boundary, window_minutes=20.0) == phase
    assert publication.resolve_phase(boundary + timedelta(seconds=120), window_minutes=20.0) == phase


@pytest.mark.parametrize("hour,minute,second", [(12, 0, 0), (14, 30, 46), (14, 49, 59), (0, 1, 0)])
def test_auto_phase_outside_due_window_does_not_expand_to_full_sweep(hour, minute, second) -> None:
    observed = datetime(2026, 10, 15, hour, minute, second, tzinfo=TAIPEI)
    assert publication.resolve_phase(observed, window_minutes=20.0) is None


@pytest.mark.parametrize("window", [0.0, -1.0, float("nan"), float("inf")])
def test_auto_phase_rejects_invalid_window(window: float) -> None:
    with pytest.raises(ValueError, match="finite and positive"):
        publication.resolve_phase(datetime(2026, 10, 15, 14, 50, tzinfo=TAIPEI), window_minutes=window)


def test_late_coalesced_timer_records_skip_without_touching_sources_or_providers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    observed = datetime(2026, 10, 15, 14, 30, 46, tzinfo=TAIPEI)

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return observed.astimezone(tz) if tz is not None else observed.replace(tzinfo=None)

    monkeypatch.setattr(publication, "datetime", FixedDateTime)
    monkeypatch.setattr(publication, "parse_args", lambda: argparse.Namespace(
        workers=8, date_workers=4, timeout=20, retries=2, auto_window_minutes=20.0,
        phase="auto", live_root=tmp_path / "nonexistent-live-source",
        receipt_root=tmp_path / "receipts",
    ))

    def forbidden(*args, **kwargs):
        raise AssertionError("out-of-window timer must not inspect or refresh source data")

    monkeypatch.setattr(publication, "_select_specs", forbidden)
    monkeypatch.setattr(publication, "_file_hashes", forbidden)
    monkeypatch.setattr(publication.subprocess, "run", forbidden)
    assert publication.main() == 0
    receipt = json.loads((tmp_path / "receipts/auto/latest.json").read_bytes())
    assert receipt["status"] == "skipped_outside_publication_window"
    assert receipt["phase_selection_contract"] == "elapsed_publication_window_v2"
    assert receipt["commands"] == []
    assert receipt["selected_dataset_count"] == 0
    assert receipt["content_change_observed"] is False
    assert not (tmp_path / "nonexistent-live-source").exists()


def test_close_command_requires_verified_publication(tmp_path: Path) -> None:
    args = type(
        "Args",
        (),
        {"workers": 8, "date_workers": 4, "timeout": 20, "retries": 2},
    )()
    phase = publication.PUBLICATION_PHASES["close_initial"]
    command = publication._download_command(
        live_root=tmp_path,
        metadata_dir=tmp_path / "receipts",
        phase=phase,
        args=args,
    )
    assert "--require-taiex-session-calendar" in command
    assert "--require-daily-close-publication" in command
    assert "--run-metadata-dir" in command
    assert "--no-write-run-metadata" not in command


@pytest.mark.parametrize(
    ("status", "reason", "expected"),
    [
        ("closed", "official TWSE schedule as-of 2026-09-16: 中秋節", True),
        ("scheduled_open", "official TWSE schedule as-of 2026-09-16: ordinary weekday session", False),
        ("unknown", "official TWSE holiday schedule is missing", False),
        ("unknown", "official TWSE holiday schedule has conflicting open/closed events", False),
    ],
)
def test_close_sweep_skips_only_verified_non_sessions(
    tmp_path: Path, monkeypatch, status: str, reason: str, expected: bool,
) -> None:
    monkeypatch.setattr(
        publication, "tw_stock_day_decision", lambda *_args, **_kwargs: TwStockDayDecision(status, reason)
    )
    evidence = publication._confirmed_closed_stock_session(
        tmp_path, datetime(2026, 9, 25, 14, 0, tzinfo=TAIPEI)
    )
    assert (evidence is not None) is expected


def test_verified_holiday_close_sweep_does_not_download_or_finalize(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    live_root = tmp_path / "live"
    live_root.mkdir()
    receipt_root = tmp_path / "receipts"
    monkeypatch.setattr(
        publication,
        "parse_args",
        lambda: SimpleNamespace(
            phase="close_initial",
            live_root=live_root,
            receipt_root=receipt_root,
            workers=8,
            date_workers=4,
            timeout=20,
            retries=2,
            auto_window_minutes=20.0,
        ),
    )
    monkeypatch.setattr(
        publication,
        "_confirmed_closed_stock_session",
        lambda *_args: "official TWSE schedule as-of 2026-09-16: 中秋節",
    )
    monkeypatch.setattr(
        publication,
        "_file_hashes",
        lambda *_args: pytest.fail("verified holiday must not scan daily prices"),
    )
    monkeypatch.setattr(
        publication.subprocess,
        "run",
        lambda *_args, **_kwargs: pytest.fail("verified holiday must not download"),
    )

    assert publication.main() == 0
    receipt = json.loads((receipt_root / "close_initial/latest.json").read_text())
    assert receipt["status"] == "skipped_verified_non_session"
    assert receipt["data_status"] == "not_applicable"
    assert receipt["commands"] == []
    assert receipt["completed_session_finalize"] == "not_applicable"
    assert json.loads(capsys.readouterr().out)["status"] == receipt["status"]


def test_completed_session_gate_accepts_official_close_without_next_opening(
    tmp_path: Path,
) -> None:
    phase = "close_initial"
    phase_root = tmp_path / phase
    phase_root.mkdir()
    receipt = {
        "status": "ok",
        "phase": phase,
        "started_at_taipei": "2026-08-26T14:02:00+08:00",
        "selected_datasets": [
            "twse_daily_ohlcv",
            "tpex_daily_ohlcv",
        ],
        "download_summary": {
            "end_date": "2026-08-26",
            "daily_close_ready": True,
            "blocking_failed_count": 0,
            "incomplete_count": 0,
            # Initial close may truthfully retain nonblocking publication lag.
            "coverage_complete": False,
            "publication_lag_count": 2,
        },
    }
    (phase_root / "latest.json").write_text(json.dumps(receipt), encoding="utf-8")

    accepted_phase, accepted, failures = (
        completed_session._accepted_close_publication(
            tmp_path,
            expected_date="2026-08-26",
            required_phase=phase,
        )
    )

    assert accepted_phase == phase
    assert accepted == receipt
    assert failures == {}


def test_completed_session_gate_accepts_event_verified_close(tmp_path: Path) -> None:
    phase_root = tmp_path / "close_event"
    phase_root.mkdir()
    receipt = {
        "status": "ok",
        "phase": "close_event",
        "started_at_taipei": "2026-09-03T13:46:30+08:00",
        "selected_datasets": ["twse_daily_ohlcv", "tpex_daily_ohlcv"],
        "download_summary": {
            "end_date": "2026-09-03",
            "daily_close_ready": True,
            "blocking_failed_count": 0,
            "incomplete_count": 0,
        },
    }
    (phase_root / "latest.json").write_text(json.dumps(receipt), encoding="utf-8")

    accepted_phase, accepted, failures = (
        completed_session._accepted_close_publication(
            tmp_path,
            expected_date="2026-09-03",
        )
    )

    assert accepted_phase == "close_event"
    assert accepted == receipt
    assert failures == {
        "close_final": [
            "status is not ok",
            "phase is not close_final",
            "receipt is not from the completed session date",
            "download_summary is missing",
        ],
        "close_revision": [
            "status is not ok",
            "phase is not close_revision",
            "receipt is not from the completed session date",
            "download_summary is missing",
        ],
        "close_initial": [
            "status is not ok",
            "phase is not close_initial",
            "receipt is not from the completed session date",
            "download_summary is missing",
        ],
    }


def test_completed_session_gate_accepts_late_preopen_close_with_selected_prices(
    tmp_path: Path, monkeypatch,
) -> None:
    monkeypatch.setattr(
        "stockagent.data_sync.cache_capacity.acquisition_dispatch_status",
        lambda *args, **kwargs: {"state": "admitted"},
    )
    root = tmp_path / "public"
    root.mkdir()
    for dataset in ("twse_daily_ohlcv", "tpex_daily_ohlcv"):
        path = root / f"{dataset}.parquet"
        pl.DataFrame({"date": [date(2026, 11, 13)]}).write_parquet(path)
        store_table(
            path,
            pl.DataFrame({"date": [date(2026, 11, 13), date(2026, 11, 16)]}).to_arrow(),
            source_identity={"provider": "test"},
            partition_rows=1,
        )
    phase_root = tmp_path / "publications" / "preopen_all"
    phase_root.mkdir(parents=True)
    receipt = {
        "status": "ok",
        "phase": "preopen_all",
        "started_at_taipei": "2026-11-17T07:50:00+08:00",
        "download_end_date": "2026-11-16",
        "selected_datasets": ["twse_daily_ohlcv", "tpex_daily_ohlcv"],
        "download_summary": {
            "end_date": "2026-11-16",
            "daily_close_ready": True,
            "blocking_failed_count": 0,
            "incomplete_count": 0,
        },
    }
    (phase_root / "latest.json").write_text(json.dumps(receipt), encoding="utf-8")
    phase, accepted, _failures = completed_session._accepted_close_publication(
        tmp_path / "publications", expected_date="2026-11-16", live_root=root,
    )
    assert phase == "preopen_all" and accepted == receipt

    receipt["download_end_date"] = "2026-11-13"
    (phase_root / "latest.json").write_text(json.dumps(receipt), encoding="utf-8")
    phase, _accepted, failures = completed_session._accepted_close_publication(
        tmp_path / "publications", expected_date="2026-11-16", live_root=root,
    )
    assert phase is None
    assert "preopen download end_date does not match completed session" in failures["preopen_all"]


def test_completed_session_gate_rejects_receipt_when_one_close_core_is_stale(
    tmp_path: Path,
) -> None:
    phase_root = tmp_path / "publications" / "close_initial"
    phase_root.mkdir(parents=True)
    receipt = {
        "status": "ok",
        "phase": "close_initial",
        "started_at_taipei": "2026-09-07T14:00:00+08:00",
        "selected_datasets": ["twse_daily_ohlcv", "tpex_daily_ohlcv"],
        "download_summary": {
            "end_date": "2026-09-07",
            "daily_close_ready": True,
            "blocking_failed_count": 0,
            "incomplete_count": 0,
        },
    }
    (phase_root / "latest.json").write_text(json.dumps(receipt), encoding="utf-8")
    pl.DataFrame({"date": ["2026-09-07"]}).write_parquet(
        tmp_path / "twse_daily_ohlcv.parquet"
    )
    pl.DataFrame({"date": ["2026-09-04"]}).write_parquet(
        tmp_path / "tpex_daily_ohlcv.parquet"
    )

    phase, _accepted, failures = completed_session._accepted_close_publication(
        tmp_path / "publications",
        expected_date="2026-09-07",
        required_phase="close_initial",
        live_root=tmp_path,
    )

    assert phase is None
    assert failures["close_initial"] == [
        "tpex_daily_ohlcv: effective date '2026-09-04' != 2026-09-07"
    ]


def test_calendar_advance_forces_both_close_core_downloads(
    monkeypatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(source_events, "_completed_calendar_is_current", lambda *_: False)
    names, refresh_calendar = source_events._calendar_advance_refresh_names(
        ["twse_daily_valuation"],
        live_root=tmp_path,
        specs_by_name=DEFAULT_DATASETS,
        observed=datetime(2026, 9, 7, 14, 26, tzinfo=TAIPEI),
    )

    assert refresh_calendar
    assert {"twse_daily_ohlcv", "tpex_daily_ohlcv"} <= set(names)


def test_close_event_finalizer_uses_newest_accepted_phase(
    monkeypatch,
    tmp_path: Path,
) -> None:
    captured: list[list[str]] = []

    class Process:
        returncode = 0
        pid = 123

        def poll(self):
            return self.returncode

    def launch(command, cwd):
        captured.append(command)
        receipt_path = Path(command[command.index("--receipt") + 1])
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        receipt_path.write_text(json.dumps({
            "status": "ok", "expected_date": "2026-09-07", "after": {"current": True},
        }), encoding="utf-8")
        return Process()

    monkeypatch.setattr(source_events.subprocess, "Popen", launch)
    result = source_events._finalize_completed_session_close_event(
        {
            "status": "ok",
            "expected_date": "2026-09-07",
            "reused": False,
        },
        live_root=tmp_path / "live",
        state_root=tmp_path / "events",
        heartbeat_seconds=30.0,
    )

    assert result["status"] == "ok"
    assert "--publication-phase" not in captured[0]
    assert captured[0][captured[0].index("--expected-date") + 1] == "2026-09-07"


def test_completed_session_refreshes_all_causal_close_layers(tmp_path: Path) -> None:
    commands = completed_session._build_commands(
        live_root=tmp_path,
        expected_date="2026-08-26",
        workers=4,
    )

    assert [Path(command[1]).name for command in commands] == [
        "download_tw_corporate_action_reference.py",
        "build_tw_official_symbol_parquets.py",
        "download_tw_corporate_action_entitlements.py",
        "build_tw_public_training_features.py",
    ]
    assert all(
        command[command.index("--end-date") + 1] == "2026-08-26"
        for command in commands
    )
    assert all("activate_tw_public_opening_data.py" not in command for command in commands)
    assert all("fetch_tw_day_trade_eligibility_on_publish.py" not in command for command in commands)


def test_close_publication_triggers_completed_session_finalizer(tmp_path: Path) -> None:
    command = publication._completed_session_finalize_command(
        live_root=tmp_path / "live",
        receipt_root=tmp_path / "publications",
        phase=publication.PUBLICATION_PHASES["close_final"],
        expected_date="2026-08-26",
    )

    assert Path(command[1]).name == "finalize_tw_public_completed_session.py"
    assert command[command.index("--publication-phase") + 1] == "close_final"
    assert command[command.index("--expected-date") + 1] == "2026-08-26"


def test_preopen_command_stops_historical_rows_at_completed_session(
    tmp_path: Path,
) -> None:
    args = type(
        "Args",
        (),
        {"workers": 8, "date_workers": 4, "timeout": 20, "retries": 2},
    )()
    command = publication._download_command(
        live_root=tmp_path,
        metadata_dir=tmp_path / "receipts",
        phase=publication.PUBLICATION_PHASES["preopen_all"],
        args=args,
        end_date="2026-08-17",
    )
    end_index = command.index("--end-date")
    assert command[end_index + 1] == "2026-08-17"


def test_snapshot_fingerprint_ignores_download_clock_but_detects_content(
    tmp_path: Path,
) -> None:
    name = "twse_api_exchangereport_mi_margn"
    path = tmp_path / f"{name}.parquet"
    pl.DataFrame(
        {
            "symbol": ["2330", "2317"],
            "balance": ["10", "20"],
            "_downloaded_at_utc": ["2026-08-17T01:00:00Z"] * 2,
        }
    ).write_parquet(path)
    first = publication._file_hashes(tmp_path, [name])[name]["sha256"]
    pl.DataFrame(
        {
            "symbol": ["2317", "2330"],
            "balance": ["20", "10"],
            "_downloaded_at_utc": ["2026-08-17T02:00:00Z"] * 2,
        }
    ).write_parquet(path)
    reordered = publication._file_hashes(tmp_path, [name])[name]["sha256"]
    assert reordered == first

    pl.DataFrame(
        {
            "symbol": ["2317", "2330"],
            "balance": ["21", "10"],
            "_downloaded_at_utc": ["2026-08-17T03:00:00Z"] * 2,
        }
    ).write_parquet(path)
    changed = publication._file_hashes(tmp_path, [name])[name]["sha256"]
    assert changed != first


def test_sweep_fingerprints_logical_only_government_dataset(tmp_path):
    import pyarrow as pa
    from stockagent.data.working_parquet import store_table

    name = "sitca_domestic_fund_nav"
    path = tmp_path / f"{name}.parquet"
    store_table(path, pa.table({"date": ["2026-11-25"], "基金淨值": ["10.01"]}),
                source_identity={"provider": "test"})
    assert not path.exists()
    result = publication._file_hashes(tmp_path, [name])
    assert result[name]["fingerprint_kind"] == "semantic_without_download_clock"
    assert len(result[name]["sha256"]) == 64


def test_sitca_keeps_unissued_nav_separate_and_rejects_unidentified_values(tmp_path):
    from downloader import download_tw_public_data as source

    spec = next(spec for spec in source.DATA_GOV_DATASETS if spec.name == "sitca_domestic_fund_nav")
    body = ("日期,會員代號,公司名稱,基金統編,基金代號,基金名稱,基金淨值,漲跌,漲跌幅,類型代號,幣別,受益憑證代號\n"
            "20261202,A01,甲投信,1234,D1,甲基金,12.98,0.03,0.23,AB2,TWD,T01\n"
            "20261202,A01,甲投信,4321,D2,乙基金,-,-,-,AB2,TWD,\n").encode()
    digest = hashlib.sha256(body).hexdigest()
    frame = source._parse_resource_bytes(body, url="https://example.com/nav.csv").with_columns(
        pl.lit(digest).alias("_payload_sha256"))
    observed = source._dated_gov_observations(spec, frame,
        record_without_nav=lambda rows: source._record_sitca_without_nav(tmp_path, spec, rows))
    assert observed.get_column("受益憑證代號").to_list() == ["T01"]
    proof = tmp_path / "metadata/sitca_nav_nonobservations" / f"{digest}.json"
    doc = json.loads(proof.read_bytes())
    assert doc["payload_sha256"] == digest and doc["row_count"] == 1
    assert doc["rows"][0]["基金淨值"] == "-" and doc["rows"][0]["基金統編"] == "4321"
    assert doc["state"] == "source_has_no_nav_observation"
    before = proof.stat().st_mtime_ns
    source._dated_gov_observations(spec, frame,
        record_without_nav=lambda rows: source._record_sitca_without_nav(tmp_path, spec, rows))
    assert proof.stat().st_mtime_ns == before
    for key, value in (("基金淨值", "0"), ("漲跌", "1"), ("漲跌幅", "0"), ("日期", "20261305"), ("幣別", "")):
        invalid = frame.with_columns(pl.when(pl.col("基金代號") == "D2").then(pl.lit(value)).otherwise(pl.col(key)).alias(key))
        with pytest.raises(ValueError, match="missing natural key|invalid source period"):
            source._dated_gov_observations(spec, invalid, record_without_nav=lambda _: pytest.fail("not a proven empty measure"))
    with pytest.raises(ValueError, match="no identified NAV"):
        source._dated_gov_observations(spec, frame.tail(1), record_without_nav=lambda _: None)
    with pytest.raises(ValueError, match="source receipt"):
        source._dated_gov_observations(spec, frame)


def test_unnamed_official_column_roundtrips_without_alias_or_lost_content(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from stockagent.data import polars_io
    from stockagent.data.working_parquet import store_table

    direct, logical = tmp_path/"physical.parquet", tmp_path/"logical.parquet"
    # Polars' default name for field 1 would collide with the real field 0.
    src = pa.table({"column_1":["A","B",None], "":["actual",None,"B"], "_downloaded_at_utc":["old"]*3})
    pq.write_table(src,direct)
    store_table(logical,src,source_identity={"provider":"test"})
    assert polars_io.read_parquet_schema(logical) == pl.read_parquet_schema(direct)
    assert polars_io.read_parquet(logical).equals(pl.read_parquet(direct))
    assert polars_io.read_parquet(logical,columns=["","column_1"],n_rows=1).rows()==[("actual","A")]
    assert polars_io.scan_parquet(logical).select("", "column_1").collect(engine="streaming").equals(
        pl.read_parquet(direct).select("", "column_1"))
    original=publication._semantic_snapshot_sha256(direct)
    assert publication._semantic_snapshot_sha256(logical)==original
    new = tmp_path/"changed.parquet"
    store_table(new,src.set_column(1,"",pa.array(["edited",None,"B"])),source_identity={"provider":"test"})
    assert publication._semantic_snapshot_sha256(new)!=original


@pytest.mark.parametrize("stage",["before_download","after_download"])
def test_fingerprint_failure_names_dataset_without_replacing_accepted_publication(tmp_path,monkeypatch,stage):
    name="twse_api_exchangereport_mi_margn"
    pl.DataFrame({"x":["a"]}).write_parquet(tmp_path/(name+".parquet"))
    root=tmp_path/"receipts";phase=publication.PUBLICATION_PHASES["preopen_all"]
    success=root/phase.name/"latest.json";success.parent.mkdir(parents=True);success.write_text('{"status":"ok"}')
    def broken(*_):
        raise ValueError("private transport detail")
    monkeypatch.setattr(publication,"_dataset_fingerprint",broken)
    with pytest.raises(ValueError,match="private transport detail"):
        publication._observed_file_hashes(tmp_path,[name],receipt_root=root,phase=phase,
                                         started=datetime.now(TAIPEI),stage=stage)
    proof=json.loads((success.parent/"latest_failure.json").read_bytes())
    assert proof["accepted"] is False and (proof["dataset"],proof["error_type"],proof["stage"])==(name,"ValueError",stage)
    assert "private transport detail" not in str(proof) and json.loads(success.read_bytes())=={"status":"ok"}
    failed,=(success.parent/"failed_attempts").glob("*.json");assert json.loads(failed.read_bytes())==proof


def test_content_change_comparison_ignores_parquet_serialization_size() -> None:
    before = {
        "dataset": {
            "sha256": "semantic-fingerprint",
            "bytes": 100,
            "fingerprint_kind": "semantic_without_download_clock",
        }
    }
    after = {
        "dataset": {
            "sha256": "semantic-fingerprint",
            "bytes": 120,
            "fingerprint_kind": "semantic_without_download_clock",
        }
    }
    assert publication._changed_files(before, after) == []


def test_0830_command_refreshes_the_live_preopen_source_not_legacy_snapshot(
    tmp_path: Path,
) -> None:
    command = run_tw_public_0830_check.refresh_command(tmp_path / "tw.yaml")
    assert Path(command[1]).name == "watch_tw_public_publication_group.py"
    assert command[-2:] == ["--phase", "preopen_all"]
    assert "refresh_tw_public_live_snapshot.py" not in command
    forced = run_tw_public_0830_check.refresh_command(
        tmp_path / "tw.yaml", force=True
    )
    assert "--auto-window-minutes" in forced


@pytest.mark.parametrize(
    ("session_state", "expected_status", "expected_exit"),
    [
        ("closed", "skipped", 0),
        ("unknown", "failed", 1),
        ("error", "failed", 1),
    ],
)
def test_0830_session_gate_precedes_expensive_opening_work(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    session_state: str,
    expected_status: str,
    expected_exit: int,
) -> None:
    config = tmp_path / "config.yaml"
    config.touch()
    live_root = tmp_path / "live"
    live_root.mkdir()
    receipt = tmp_path / "latest.json"
    monkeypatch.setattr(
        run_tw_public_0830_check,
        "parse_args",
        lambda: argparse.Namespace(
            config=config,
            live_root=live_root,
            receipt=receipt,
            publication_receipt=tmp_path / "publication.json",
            eligibility_receipt=tmp_path / "eligibility.json",
            event_receipt=tmp_path / "event.json",
            audit_root=tmp_path / "audit",
            event_settle_seconds=0,
            force=False,
        ),
    )
    def session_contract(_observed: datetime) -> tuple[str, str, tuple[str, ...]]:
        if session_state == "error":
            raise OSError("official calendar unavailable")
        return session_state, "verified schedule reason", ("market",)

    monkeypatch.setattr(run_tw_public_0830_check, "_session_contract", session_contract)

    def unexpected(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("expensive opening work must not run")

    monkeypatch.setattr(
        run_tw_public_0830_check, "_latest_completed_taiex_session", unexpected
    )
    assert run_tw_public_0830_check.main() == expected_exit
    payload = json.loads(receipt.read_text(encoding="utf-8"))
    assert payload["status"] == expected_status
    assert payload["acceptance"]["same_session_eligibility"] is False
    assert payload["acceptance"]["strict_model_safety_audit"] is False
    assert payload["steps"] == []
    assert len(list((tmp_path / "runs").glob("*.json"))) == 1


def test_0830_opening_gate_never_publishes_or_materializes_packed_data() -> None:
    source = Path("scripts/run_tw_public_0830_check.py").read_text(encoding="utf-8")
    assert "run_data_cache.sh" not in source
    assert '"packed_publish"' not in source
    assert '"materialize_verify"' not in source
    assert '"authority": "catalog_mutable_live_root"' in source
    assert '"runtime_materialization_required": False' in source
    publication_source = Path(
        "scripts/watch_tw_public_publication_group.py"
    ).read_text(encoding="utf-8")
    assert "strict_packed_publication_deferred_to_0800" not in publication_source
    assert '"opening_materialization_required": False' in publication_source
    assert '"cold_packed_publication_deferred_to_2350": True' in publication_source


def test_0830_runtime_link_selects_live_root_atomically(tmp_path: Path) -> None:
    first = tmp_path / "live-a"
    second = tmp_path / "live-b"
    first.mkdir()
    second.mkdir()
    link = tmp_path / "data_tw_public"

    run_tw_public_0830_check._atomic_symlink(first, link)
    assert link.is_symlink()
    assert link.resolve(strict=True) == first

    run_tw_public_0830_check._atomic_symlink(second, link)
    assert link.is_symlink()
    assert link.resolve(strict=True) == second
    assert not list(tmp_path.glob(".data_tw_public.tmp.*"))


def test_0830_live_runtime_acceptance_does_not_require_packed_release(
    tmp_path: Path,
) -> None:
    live_root = tmp_path / "live"
    live_root.mkdir()
    link = tmp_path / "data_tw_public"
    link.symlink_to(live_root)
    errors = run_tw_public_0830_check._live_runtime_errors(
        live_root=live_root.resolve(),
        active_link=link,
        active_summary={
            "end_date": "2026-08-21",
            "dataset_count": len(DEFAULT_DATASETS),
            "failed_count": 0,
            "blocking_failed_count": 0,
            "publication_lag_count": 0,
            "incomplete_count": 0,
            "missing_dates_after": 0,
            "coverage_complete": True,
            "daily_close_ready": True,
        },
        expected_latest="2026-08-21",
        derived_status={"current": True},
        audit={"model_safe": True},
    )
    assert errors == []


def test_0830_reuses_only_exact_dependency_audit_receipt(tmp_path: Path) -> None:
    summary = tmp_path / "summary.json"
    summary.write_text('{"model_safe": true}\n', encoding="utf-8")
    cache = tmp_path / "latest.json"
    run_tw_public_0830_check._atomic_json(
        cache,
        {
            "status": "ok",
            "expected_latest_date": "2026-08-25",
            "dependency_sha256": "current-dependencies",
            "audit_summary_path": str(summary),
            "audit_summary_sha256": hashlib.sha256(summary.read_bytes()).hexdigest(),
            "model_safe": True,
        },
    )

    reused = run_tw_public_0830_check._reusable_audit(
        cache,
        expected_latest="2026-08-25",
        dependency_sha256="current-dependencies",
    )
    assert reused is not None
    assert reused[0]["model_safe"] is True
    assert (
        run_tw_public_0830_check._reusable_audit(
            cache,
            expected_latest="2026-08-25",
            dependency_sha256="changed-dependencies",
        )
        is None
    )

    summary.write_text('{"model_safe": false}\n', encoding="utf-8")
    assert (
        run_tw_public_0830_check._reusable_audit(
            cache,
            expected_latest="2026-08-25",
            dependency_sha256="current-dependencies",
        )
        is None
    )


@pytest.mark.parametrize("changed_member", [
    "live/tw_short_sale_download_report.json",
    "repo/stockagent/data/panel.py",
    "repo/stockagent/data/panel_cache.py",
    "repo/stockagent/data/panel_chunks.py",
])
def test_0830_audit_cache_invalidates_on_rule_receipt_or_shared_panel_code_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, changed_member: str,
) -> None:
    repo = tmp_path / "repo"
    live = tmp_path / "live"
    config = repo / "config.yaml"
    monkeypatch.setattr(run_tw_public_0830_check, "REPO_ROOT", repo)
    relative_files = run_tw_public_0830_check.AUDIT_CODE_DEPENDENCIES
    live_files = (
        "download_summary.json",
        "tw_short_sale_download_report.json",
        "twse_taiex_ohlc.summary.json",
        "tw_corporate_action_reference.summary.json",
        "tw_corporate_action_entitlements.summary.json",
        "stocks/official_symbol_build_summary.json",
        "stocks/official_symbol_build_report.csv",
        "features/tw_public_stock_daily.summary.json",
    )
    for path in (config, *(repo / item for item in relative_files), *(live / item for item in live_files)):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("unchanged", encoding="utf-8")

    before = run_tw_public_0830_check._audit_dependency_state(
        config=config, live_root=live
    )["sha256"]
    (tmp_path / changed_member).write_text("changed admitted dependency", encoding="utf-8")
    after = run_tw_public_0830_check._audit_dependency_state(
        config=config, live_root=live
    )["sha256"]
    assert before != after


def test_0830_reuses_completed_session_only_for_exact_source_revision() -> None:
    datasets = {
        name: {"applied_version": f"v-{index}", "observed_version": f"v-{index}"}
        for index, name in enumerate(DEFAULT_DATASETS)
    }
    event = {
        "status": "ok",
        "coverage_complete": True,
        "registered_dataset_count": len(DEFAULT_DATASETS),
        "monitored_dataset_count": len(DEFAULT_DATASETS),
        "observed_dataset_count": len(DEFAULT_DATASETS),
        "failed_probe_count": 0,
        "blocking_unapplied_event_count": 0,
        "updated_at_taipei": datetime.now(TAIPEI).isoformat(),
        "datasets": datasets,
        "registry": [{"dataset": name} for name in datasets],
    }
    candidate = {
        "status": "ok",
        "started_at_taipei": "2026-09-16T08:20:00+08:00",
        "expected_latest_date": "2026-09-15",
        "acceptance": {
            "subprocess_ok": True,
            "live_root_receipt_fresh": True,
            "live_root_status_ok": True,
            "live_root_verified": True,
            "coverage_complete": True,
            "same_session_eligibility": True,
            "all_156_sources": True,
            "source_event_monitor": True,
            "strict_model_safety_audit": True,
            "runtime_materialization_required": False,
            "runtime_materialized_snapshot": False,
        },
        "final_audit_dependency_state": {"sha256": "same"},
        "event_monitor": json.loads(json.dumps(event)),
    }
    assert run_tw_public_0830_check._reusable_session_acceptance(
        candidate,
        session_date="2026-09-16",
        expected_latest="2026-09-15",
        event_receipt=event,
        dependency_sha256="same",
    )
    def reuse(flags):
        return run_tw_public_0830_check._reusable_session_acceptance(
            {**candidate, "acceptance": flags}, session_date="2026-09-16",
            expected_latest="2026-09-15", event_receipt=event, dependency_sha256="same")

    flags = dict(candidate["acceptance"])
    flags["all_registered_sources"] = True
    assert reuse(flags)
    assert not reuse({**flags, "all_156_sources": False})
    assert not reuse({**flags, "all_registered_sources": False})
    del flags["all_156_sources"]
    assert reuse(flags)
    event["datasets"][next(iter(datasets))]["applied_version"] = "changed"
    assert not run_tw_public_0830_check._reusable_session_acceptance(
        candidate,
        session_date="2026-09-16",
        expected_latest="2026-09-15",
        event_receipt=event,
        dependency_sha256="same",
    )


def test_early_0830_reuse_freezes_only_exact_sources_without_rewriting_acceptance_clock(tmp_path, monkeypatch):
    owner = run_tw_public_0830_check
    live = tmp_path / "live"
    live.mkdir()
    (tmp_path / "data_tw_public").symlink_to(live)
    now = datetime(2026, 12, 1, 8, 20, tzinfo=TAIPEI)
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz) if tz else now.replace(tzinfo=None)
    monkeypatch.setattr(owner, "datetime", Clock)
    monkeypatch.setattr(owner, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(owner, "_event_monitor_errors", lambda *a, **kw: [])
    monkeypatch.setattr(owner, "_same_session_accepted", lambda *a, **kw: True)
    monkeypatch.setattr(owner, "require_exact_session_eligibility", lambda **kw: {})
    monkeypatch.setattr(owner, "_audit_dependency_state", lambda **kw: {"sha256": "source-proof"})
    durable = tmp_path / "latest.json"
    event_path = tmp_path / "events.json"
    event_path.write_text("{}")
    earlier = now.replace(hour=7, minute=59).isoformat()
    original = {"status": "ok", "completed_at_taipei": earlier, "steps": [{"step": "strict"}]}
    monkeypatch.setattr(owner, "_accepted_session_candidates", lambda *a: iter([original]))
    matched = []
    def exactly(_candidate, **params):
        with (tmp_path / ".locks/tw-public-refresh.lock").open("a+") as writer:
            with pytest.raises(BlockingIOError):
                fcntl.flock(writer.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with opening_revision.opening_revision_gate_path(live).open("a+") as writer:
            with pytest.raises(BlockingIOError):
                fcntl.flock(writer.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        matched.append(params["dependency_sha256"])
        return params["dependency_sha256"] == "source-proof"
    monkeypatch.setattr(owner, "_reusable_session_acceptance", exactly)
    args = dict(config=tmp_path/"config", live_root=live, event_path=event_path, receipt_path=durable,
                started=now, expected_latest="2026-11-30")
    gate = opening_revision.opening_revision_gate_path(live)
    gate.parent.mkdir()
    with gate.open("a+") as writer:
        fcntl.flock(writer.fileno(), fcntl.LOCK_EX)
        assert owner._try_reuse_accepted_preopen(**args) is None
    assert matched == [] and not durable.exists()
    assert not opening_revision.active_opening_revision_freeze(live, observed=now)
    accepted = owner._try_reuse_accepted_preopen(**args)
    assert matched == ["source-proof"]
    assert accepted["completed_at_taipei"] == earlier
    assert accepted["opening_revision_freeze"]["session_date"] == "2026-12-01"
    assert accepted["opening_revision_freeze"]["defer_apply_until_taipei"] == "2026-12-01T09:05:00+08:00"
    assert json.loads(durable.read_bytes())["reuse"]["original_completed_at_taipei"] == earlier


def test_preopen_receipt_discovery_only_opens_same_session_archive(tmp_path, monkeypatch):
    owner = run_tw_public_0830_check
    receipts = tmp_path / "runs"
    receipts.mkdir()
    for name in ("20261130T080000000000.json","20261201T072500000000.json","20261201T080000000000.json"):
        (receipts/name).touch()
    opened = []
    def read(path):
        opened.append(path.name)
        return {}
    monkeypatch.setattr(owner, "_json", read)
    assert len(list(owner._accepted_session_candidates(tmp_path/"latest.json","2026-12-01"))) == 4
    assert opened == ["latest.json","accepted.json","20261201T080000000000.json","20261201T072500000000.json"]


def test_0830_final_revision_rejects_event_applied_after_audit() -> None:
    assert run_tw_public_0830_check._audit_revision_errors(
        derived_status={"current": True},
        audited_dependency_state={"sha256": "same"},
        final_dependency_state={"sha256": "same"},
    ) == []
    errors = run_tw_public_0830_check._audit_revision_errors(
        derived_status={"current": False},
        audited_dependency_state={"sha256": "before"},
        final_dependency_state={"sha256": "after"},
    )
    assert "derived data changed or became stale after audit" in errors
    assert (
        "live-root dependency revision changed after audit; retry convergence"
        in errors
    )


def test_0830_missing_audit_is_not_reported_as_observed_source_drift() -> None:
    errors = run_tw_public_0830_check._audit_revision_errors(
        derived_status={"current": True}, audited_dependency_state={},
        final_dependency_state={"sha256": "same"},
    )
    assert errors == ["audit dependency revision was not observed; acceptance remains unverified"]


def test_0830_missing_current_revision_is_not_reported_as_observed_drift() -> None:
    errors = run_tw_public_0830_check._audit_revision_errors(
        derived_status={"current": True}, audited_dependency_state={"sha256": "same"},
        final_dependency_state={},
    )
    assert errors == ["current live-root dependency revision is unavailable"]

@pytest.mark.parametrize("retry_code", [0, 75, 1])
def test_symbol_cache_capacity_fallback_keeps_full_canonical_scope(monkeypatch, retry_code):
    module = run_tw_public_0830_check
    command = module._derived_data_commands(live_root=Path("/exact/live"), expected_latest="2026-11-03")[1]
    command.append("--incremental-merge-cache")
    calls, steps = [], []

    def run(arguments, **kwargs):
        calls.append(list(arguments))
        assert kwargs == {"cwd": module.REPO_ROOT, "check": False}
        return SimpleNamespace(returncode=75 if len(calls) == 1 else retry_code)

    monkeypatch.setattr(module.subprocess, "run", run)
    result = module._run_derived_command(command, step_name="build_official_symbol_panel", steps=steps)
    assert result.returncode == retry_code and len(calls) == 2
    assert calls[0] == command  # The caller's command must not be mutated.
    assert calls[1] == [value for value in command if value != "--incremental-merge-cache"] + ["--no-source-cache"]
    assert steps[0]["original_return_code"] == 75
    assert steps[0]["status"] == "retry_without_optional_cache_write"


@pytest.mark.parametrize("return_code,uncached,other_builder", [(0, False, False), (1, False, False), (75, True, False), (75, False, True)])
def test_symbol_cache_fallback_never_retries_other_failures_or_owners(monkeypatch, return_code, uncached, other_builder):
    module = run_tw_public_0830_check
    command = module._derived_data_commands(live_root=Path("/exact/live"), expected_latest="2026-11-03")[0 if other_builder else 1]
    if uncached:
        command.append("--no-source-cache")
    calls, steps = [], []

    def run(arguments, **kwargs):
        calls.append(list(arguments))
        return SimpleNamespace(returncode=return_code)

    monkeypatch.setattr(module.subprocess, "run", run)
    result = module._run_derived_command(command, step_name="fixture", steps=steps)
    assert result.returncode == return_code and calls == [command] and steps == []


def test_0830_builds_canonical_derived_layers_from_accepted_source_date(
    tmp_path: Path,
) -> None:
    commands = run_tw_public_0830_check._derived_data_commands(
        live_root=tmp_path,
        expected_latest="2026-08-21",
        workers=4,
    )

    assert [Path(command[1]).name for command in commands] == [
        "download_tw_corporate_action_reference.py",
        "build_tw_official_symbol_parquets.py",
        "download_tw_corporate_action_entitlements.py",
        "build_tw_public_training_features.py",
    ]
    assert all(command[command.index("--end-date") + 1] == "2026-08-21" for command in commands)
    assert commands[1][commands[1].index("--output-dir") + 1] == str(
        tmp_path / "stocks"
    )
    assert commands[3][commands[3].index("--output-path") + 1] == str(
        tmp_path / "features" / "tw_public_stock_daily.parquet"
    )
    assert commands[3][commands[3].index("--incremental-tail-days") + 1] == "14"
    assert "--incremental-auto" in commands[3]
    assert "--allow-daily-publication-lag" in commands[1]
    assert "--allow-daily-publication-lag" in commands[3]


def test_0830_explicit_full_rebuild_does_not_admit_incremental_proofs(tmp_path):
    commands = run_tw_public_0830_check._derived_data_commands(
        live_root=tmp_path, expected_latest="2026-08-21", public_feature_incremental_days=0)
    assert "--incremental-auto" not in commands[-1]
    assert "--incremental-tail-days" not in commands[-1]


def test_0830_new_stock_universe_invalidates_same_date_feature_projection(tmp_path, monkeypatch):
    from stockagent.data.tw_public_features import _symbol_universe_receipt

    stocks = tmp_path / "stocks"
    stocks.mkdir()
    (tmp_path / "features").mkdir()
    old_universe = _symbol_universe_receipt(stocks)
    (tmp_path / "features/tw_public_stock_daily.summary.json").write_text(
        json.dumps({"symbol_universe_receipt": old_universe}), encoding="utf-8")
    pl.DataFrame({"date": [date(2026, 11, 16)], "value": [1.0]}).write_parquet(
        stocks / "2330_features.parquet")
    monkeypatch.setattr(run_tw_public_0830_check, "_derived_data_dates",
                        lambda _: {key: "2026-11-16" for key in (
                            "corporate_action_reference", "stock_panel",
                            "corporate_action_entitlements", "public_features")})
    monkeypatch.setattr(run_tw_public_0830_check, "_receipt_dependency_errors",
                        lambda *args, **kwargs: [])
    monkeypatch.setattr(run_tw_public_0830_check, "_taipei_receipt_date",
                        lambda _: "2026-11-17")
    status = run_tw_public_0830_check._derived_data_status(
        tmp_path, expected_latest="2026-11-16", session_date="2026-11-17")
    assert not status["current"]
    assert "symbol universe receipt differs from current stock panel" in status["errors"]["public_features"]


def test_0830_detects_same_date_source_content_revision(tmp_path: Path) -> None:
    source = tmp_path / "tdcc_shareholding_distribution.parquet"
    source.write_bytes(b"old")
    summary = tmp_path / "tw_public_stock_daily.summary.json"
    summary.write_text(
        json.dumps(
            {
                "source_receipts": [
                    {
                        "name": source.name,
                        "size": source.stat().st_size,
                        "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    assert (
        run_tw_public_0830_check._receipt_dependency_errors(
            summary,
            live_root=tmp_path,
            keys=("source_receipts",),
        )
        == []
    )

    source.write_bytes(b"new")
    errors = run_tw_public_0830_check._receipt_dependency_errors(
        summary,
        live_root=tmp_path,
        keys=("source_receipts",),
    )
    assert errors == ["source_receipts: sha256 mismatch tdcc_shareholding_distribution.parquet"]


def test_feature_gate_ignores_archive_revision_only_under_exact_loaded_reader(tmp_path):
    from stockagent.data.tw_public_features import _LOADED_FEATURE_IMPLEMENTATION_SHA256

    archive = tmp_path / "mops_etf_quarterly_filing_holdings.parquet"
    model_input = tmp_path / "twse_daily_ohlcv.parquet"
    archive.write_bytes(b"new")
    model_input.write_bytes(b"old")
    summary = tmp_path / "tw_public_stock_daily.summary.json"
    body = {"feature_implementation_sha256": _LOADED_FEATURE_IMPLEMENTATION_SHA256,
            "source_receipts": [{"name": path.name, "size": 3, "sha256": hashlib.sha256(b"old").hexdigest()}
                                for path in (archive, model_input)]}

    def check(**options):
        summary.write_text(json.dumps(body), encoding="utf-8")
        return run_tw_public_0830_check._receipt_dependency_errors(
            summary, live_root=tmp_path, keys=("source_receipts",), **options)

    assert check(model_feature_inputs_only=True) == []
    assert check() == [f"source_receipts: sha256 mismatch {archive.name}"]
    model_input.write_bytes(b"new")
    assert check(model_feature_inputs_only=True) == [f"source_receipts: sha256 mismatch {model_input.name}"]
    body["feature_implementation_sha256"] = "0" * 64
    assert len(check(model_feature_inputs_only=True)) == 2


def test_0830_verifies_release_semantics_not_parquet_file_size(tmp_path: Path) -> None:
    import polars as pl

    from stockagent.data.tw_public_features import _release_feature_content_receipt

    source = tmp_path / "cbc_fx_reserve_release_vintages.parquet"
    row = {
        "period": "2026-07",
        "published_on": "2026-08-05",
        "metric": "fx_reserve_usd_100m",
        "value": 5987.0,
        "value_evidence": "official_release_headline",
        "html_sha256": "a" * 64,
        "html_path": "first.html",
    }
    pl.DataFrame([row]).write_parquet(source)
    receipt = _release_feature_content_receipt(source)
    assert receipt["size"] != source.stat().st_size
    summary = tmp_path / "feature.summary.json"
    summary.write_text(json.dumps({"source_receipts": [receipt]}), encoding="utf-8")
    check = lambda: run_tw_public_0830_check._receipt_dependency_errors(
        summary, live_root=tmp_path, keys=("source_receipts",)
    )
    assert check() == []

    pl.DataFrame([{**row, "html_path": "rewrapped.html"}]).write_parquet(source)
    assert check() == []

    pl.DataFrame([{**row, "value": 5990.0}]).write_parquet(source)
    assert check() == [
        "source_receipts: sha256 mismatch cbc_fx_reserve_release_vintages.parquet"
    ]


def test_semantic_receipt_names_logical_source_after_working_promotion(tmp_path, monkeypatch):
    import pyarrow as pa
    from stockagent.data.partitioned_parquet import resolve_source
    from stockagent.data.tw_public_features import _release_feature_content_receipt
    from stockagent.data.working_parquet import store_table

    monkeypatch.setattr('stockagent.data_sync.cache_capacity.acquisition_dispatch_status',
                        lambda *args, **kwargs: {'state': 'admitted'})
    path = tmp_path / "cbc_fx_reserve_release_vintages.parquet"
    row = {"period": "2026-07", "published_on": "2026-08-05",
           "metric": "fx_reserve_usd_100m", "value": 5987.0,
           "value_evidence": "official_release_headline", "html_sha256": "a" * 64}
    pl.DataFrame([row]).write_parquet(path)
    store_table(path, pa.Table.from_pylist([{**row, "value": 5990.0}]),
                source_identity={"provider": "test"})
    receipt = _release_feature_content_receipt(resolve_source(path))
    assert receipt["name"] == path.name
    summary = tmp_path / "feature.summary.json"
    summary.write_text(json.dumps({"source_receipts": [receipt]}), encoding="utf-8")
    assert run_tw_public_0830_check._receipt_dependency_errors(
        summary, live_root=tmp_path, keys=("source_receipts",)) == []


def test_0830_verifies_actual_session_calendar_semantics(tmp_path: Path) -> None:
    from stockagent.data.tw_public_features import _session_calendar_content_receipt

    source = tmp_path / "twse_taiex_ohlc.summary.json"
    row = {
        "dataset": "twse_taiex_ohlc", "source": "TWSE",
        "source_product": "indicesReport/MI_5MINS_HIST",
        "coverage_complete": True, "replacement_promoted": True,
        "failed_count": 0, "unresolved_month_count": 0,
        "effective_start_date": "2026-01-02", "effective_end_date": "2026-10-29",
        "output_rows": 200, "output_receipt": {"size": 123, "sha256": "a" * 64},
    }
    source.write_text(json.dumps(row), encoding="utf-8")
    receipt = _session_calendar_content_receipt(source)
    assert receipt["basis"] == "actual_session_receipt_semantics_v1"
    summary = tmp_path / "feature.summary.json"
    summary.write_text(json.dumps({"source_receipts": [receipt]}), encoding="utf-8")
    check = lambda: run_tw_public_0830_check._receipt_dependency_errors(
        summary, live_root=tmp_path, keys=("source_receipts",)
    )
    assert check() == []

    source.write_text(json.dumps({**row, "completed_at": "new metadata"}, indent=2), encoding="utf-8")
    assert check() == []

    source.write_text(json.dumps({**row, "output_rows": 201}), encoding="utf-8")
    assert check() == ["source_receipts: sha256 mismatch twse_taiex_ohlc.summary.json"]

    source.write_text("{bad json", encoding="utf-8")
    assert check() == ["source_receipts: semantic schema mismatch twse_taiex_ohlc.summary.json"]


def test_0830_accepts_only_exact_partitioned_source_lineage(tmp_path: Path, monkeypatch) -> None:
    import pyarrow as pa
    from stockagent.data import partitioned_parquet as parts
    from stockagent.data.tw_public_features import _file_content_receipt
    from stockagent.data_sync import cache_capacity

    controls = tmp_path / "capacity-controls"
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, "CONTROL_ROOT", controls)
    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", lambda *_: {})
    source = tmp_path / "official.parquet"

    def publish(value: int) -> None:
        table = pa.table({"date": pa.array([date(2026, 11, 13)], type=pa.date32()),
                          "value": pa.array([value], type=pa.int64())})
        parts.write_partitioned_table(table, source, source_identity={"fixture": value})

    publish(1)
    receipt = _file_content_receipt(source)
    assert receipt["basis"] == "explicit_parquet_byte_lineage_v1"
    assert not source.exists()  # Logical file is represented by a manifest.
    summary = tmp_path / "feature.summary.json"

    def check(rows):
        summary.write_text(json.dumps({"source_receipts": rows}), encoding="utf-8")
        return run_tw_public_0830_check._receipt_dependency_errors(
            summary, live_root=tmp_path, keys=("source_receipts",))

    assert check([receipt]) == []
    changed_claim = {**receipt, "source": {**receipt["source"], "rows": 999}}
    assert check([receipt, changed_claim]) == ["source_receipts: lineage mismatch official.parquet"]
    assert check([{**receipt, "sha256": "0" * 64}]) == ["source_receipts: invalid partition lineage receipt"]
    publish(2)
    assert check([receipt]) == ["source_receipts: lineage mismatch official.parquet"]


def test_0830_partition_lineage_cannot_relabel_another_key_or_nested_path(tmp_path: Path) -> None:
    source = {"contract": "parquet_byte_lineage_v1", "kind": "partitioned"}
    receipt = {"name": "nested/official.parquet", "size": 1,
               "basis": "explicit_parquet_byte_lineage_v1", "source": source}
    summary = tmp_path / "feature.summary.json"
    summary.write_text(json.dumps({"source_receipts": [receipt]}), encoding="utf-8")
    errors = run_tw_public_0830_check._receipt_dependency_errors(
        summary, live_root=tmp_path, keys=("source_receipts",))
    assert errors == ["source_receipts: unsupported receipt basis explicit_parquet_byte_lineage_v1: official.parquet"]


def test_0830_accepts_only_named_calendar_and_lifecycle_lineage_keys(tmp_path, monkeypatch):
    import pyarrow as pa
    from stockagent.data.partitioned_parquet import write_partitioned_table
    from stockagent.data.tw_public_features import _file_content_receipt
    from stockagent.data_sync import cache_capacity

    controls = tmp_path / "capacity-controls"
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, "CONTROL_ROOT", controls)
    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", lambda *_: {})
    calendar = tmp_path / "twse_taiex_ohlc.parquet"
    lifecycle = tmp_path / "twse_delisted_company.parquet"
    for path in (calendar, lifecycle):
        write_partitioned_table(pa.table({"date": pa.array([date(2026, 11, 16)], type=pa.date32()),
                                          "value": [1]}),
                                path, source_identity={"fixture": path.name})
    summary = tmp_path / "feature.summary.json"
    summary.write_text(json.dumps({
        "session_calendar_receipt": _file_content_receipt(calendar),
        "lifecycle_source_receipts": [_file_content_receipt(lifecycle)],
    }), encoding="utf-8")
    assert run_tw_public_0830_check._receipt_dependency_errors(
        summary, live_root=tmp_path,
        keys=("session_calendar_receipt", "lifecycle_source_receipts")) == []


def test_0830_accepts_exact_cbc_supplemental_lineage_only(tmp_path: Path, monkeypatch) -> None:
    import pyarrow as pa
    from stockagent.data.partitioned_parquet import write_partitioned_table
    from stockagent.data.tw_public_features import _file_content_receipt
    from stockagent.data_sync import cache_capacity

    controls = tmp_path / "capacity-controls"
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, "CONTROL_ROOT", controls)
    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", lambda *_: {})
    source = tmp_path / "supplemental" / "cbc_overnight_official_pages.parquet"
    source.parent.mkdir()
    write_partitioned_table(pa.table({"date": pa.array([date(2026, 11, 16)], type=pa.date32()),
                                      "value": [1]}),
                            source, source_identity={"fixture": True})
    receipt = {**_file_content_receipt(source), "name": "supplemental/" + source.name}
    summary = tmp_path / "feature.summary.json"
    summary.write_text(json.dumps({"source_receipts": [receipt]}), encoding="utf-8")
    assert run_tw_public_0830_check._receipt_dependency_errors(
        summary, live_root=tmp_path, keys=("source_receipts",)) == []


@pytest.mark.parametrize("misuse", ["other_file", "other_key", "nested_path"])
def test_0830_rejects_calendar_semantics_for_other_dependencies(tmp_path: Path, misuse: str) -> None:
    from stockagent.data.tw_public_features import _session_calendar_content_receipt

    source = tmp_path / "twse_taiex_ohlc.summary.json"
    source.write_text(json.dumps({"dataset": "twse_taiex_ohlc"}), encoding="utf-8")
    receipt = _session_calendar_content_receipt(source)
    key = "source_receipts"
    if misuse == "other_file":
        other = tmp_path / "other.summary.json"
        other.write_bytes(source.read_bytes())
        receipt["name"] = other.name
    elif misuse == "other_key":
        key = "other_receipts"
    else:
        other = tmp_path / "nested" / source.name
        other.parent.mkdir()
        other.write_bytes(source.read_bytes())
        receipt["name"] = other.relative_to(tmp_path).as_posix()
    summary = tmp_path / "feature.summary.json"
    summary.write_text(json.dumps({key: [receipt]}), encoding="utf-8")
    errors = run_tw_public_0830_check._receipt_dependency_errors(
        summary, live_root=tmp_path, keys=(key,)
    )
    assert len(errors) == 1
    assert "unsupported receipt basis actual_session_receipt_semantics_v1" in errors[0]


@pytest.mark.parametrize("basis", ["raw", "calendar"])
def test_0830_rejects_conflicting_receipts_for_the_same_path(tmp_path: Path, basis: str) -> None:
    from stockagent.data.tw_public_features import _session_calendar_content_receipt

    source = tmp_path / "twse_taiex_ohlc.summary.json"
    source.write_text(json.dumps({"dataset": "twse_taiex_ohlc"}), encoding="utf-8")
    receipt = (
        _session_calendar_content_receipt(source)
        if basis == "calendar"
        else {"name": source.name, "size": source.stat().st_size,
              "sha256": hashlib.sha256(source.read_bytes()).hexdigest()}
    )
    conflicting = {**receipt, "sha256": "0" * 64}
    summary = tmp_path / "feature.summary.json"
    summary.write_text(json.dumps({"source_receipts": [receipt, conflicting]}), encoding="utf-8")
    errors = run_tw_public_0830_check._receipt_dependency_errors(
        summary, live_root=tmp_path, keys=("source_receipts",)
    )
    assert errors == ["source_receipts: sha256 mismatch twse_taiex_ohlc.summary.json"]


def test_0830_reuses_hash_bound_entitlements_without_timestamp_refresh(
    tmp_path: Path,
) -> None:
    import polars as pl
    from stockagent.data.tw_public_features import _symbol_universe_receipt

    live_root = tmp_path / "live"
    stock_root = live_root / "stocks"
    feature_root = live_root / "features"
    stock_root.mkdir(parents=True)
    feature_root.mkdir(parents=True)

    reference = live_root / "tw_corporate_action_reference.parquet"
    entitlements = live_root / "tw_corporate_action_entitlements.parquet"
    universe = stock_root / "official_symbol_build_report.csv"
    pl.DataFrame({"date": [date(2026, 8, 21)]}).write_parquet(reference)
    pl.DataFrame({"date": [date(2026, 8, 21)]}).write_parquet(entitlements)
    pl.DataFrame({"date": [date(2026, 8, 21)]}).write_parquet(
        stock_root / "2330_features.parquet"
    )
    pl.DataFrame({"date": [date(2026, 8, 21)]}).write_parquet(
        feature_root / "tw_public_stock_daily.parquet"
    )
    universe.write_text("symbol,security_type,market\n2330,stock,twse\n", encoding="utf-8")

    def receipt(path: Path) -> dict[str, object]:
        return {
            "path": str(path),
            "size": path.stat().st_size,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }

    (live_root / "tw_corporate_action_reference.summary.json").write_text(
        json.dumps(
            {
                "generated_at_utc": "2026-08-24T00:00:00+00:00",
                "end_date": "2026-08-21",
                "coverage_complete": True,
                "failure_count": 0,
                "source_receipts": [],
            }
        ),
        encoding="utf-8",
    )
    (live_root / "tw_corporate_action_entitlements.summary.json").write_text(
        json.dumps(
            {
                # An older generation clock is valid when the complete
                # content-addressed dependency graph is unchanged.
                "generated_at_utc": "2026-08-22T00:00:00+00:00",
                "coverage_end": "2026-08-21",
                "coverage_complete": True,
                "failure_count": 0,
                "reference_receipt": receipt(reference),
                "universe_receipt": receipt(universe),
                "raw_receipt_manifest": [],
            }
        ),
        encoding="utf-8",
    )
    (stock_root / "official_symbol_build_summary.json").write_text(
        json.dumps(
            {
                "source_receipts": [],
                "fallback_source_receipts": [],
                "legacy_source_receipts": [],
                "lifecycle_source_receipts": [],
            }
        ),
        encoding="utf-8",
    )
    (feature_root / "tw_public_stock_daily.summary.json").write_text(
        json.dumps({"source_receipts": [],
                    "symbol_universe_receipt": _symbol_universe_receipt(stock_root)}),
        encoding="utf-8",
    )

    status = run_tw_public_0830_check._derived_data_status(
        live_root,
        expected_latest="2026-08-21",
        session_date="2026-08-24",
    )

    assert status["current"] is True
    assert status["errors"]["corporate_action_entitlements"] == []


def test_preopen_full_sweep_requires_zero_lag_before_live_metadata_promotion() -> None:
    accepted = {
        "end_date": "2026-08-20",
        "dataset_count": len(DEFAULT_DATASETS),
        "failed_count": 0,
        "blocking_failed_count": 0,
        "publication_lag_count": 0,
        "incomplete_count": 0,
        "missing_dates_after": 0,
        "coverage_complete": True,
        "daily_close_ready": True,
    }
    assert publication._preopen_acceptance_errors(
        accepted,
        expected_end_date="2026-08-20",
        expected_dataset_count=len(DEFAULT_DATASETS),
    ) == []
    accepted["publication_lag_count"] = 1
    assert publication._preopen_acceptance_errors(
        accepted,
        expected_end_date="2026-08-20",
        expected_dataset_count=len(DEFAULT_DATASETS),
    )


def test_0830_requires_both_exact_session_venues() -> None:
    snapshot = {
        "same_session_eligibility": {
            "trading_date": "2026-08-17",
            "venues": {
                "twse": {"covered": True, "target_date": "2026-08-17"},
                "tpex": {"covered": True, "target_date": "2026-08-17"},
            },
        }
    }
    assert run_tw_public_0830_check._same_session_accepted(
        snapshot,
        trading_date="2026-08-17",
    )
    snapshot["same_session_eligibility"]["venues"]["tpex"]["covered"] = False
    assert not run_tw_public_0830_check._same_session_accepted(
        snapshot,
        trading_date="2026-08-17",
    )


def test_systemd_timers_have_no_random_delay() -> None:
    publication_timer = (
        Path("deploy/systemd/stockagent-tw-public-publication-sweep.timer.in")
        .read_text(encoding="utf-8")
    )
    acceptance_timer = (
        Path("deploy/systemd/stockagent-tw-public-0830-check.timer.in")
        .read_text(encoding="utf-8")
    )
    assert "07:50:00 Asia/Taipei" in publication_timer
    assert "21:00:30 Asia/Taipei" in publication_timer
    assert "21:01:00 Asia/Taipei" in publication_timer
    assert "21:02:00 Asia/Taipei" in publication_timer
    assert "RandomizedDelaySec=0" in publication_timer
    assert "08:00:00 Asia/Taipei" in acceptance_timer
    assert "08:15:00 Asia/Taipei" in acceptance_timer
    assert "08:24:00 Asia/Taipei" in acceptance_timer
    assert "08:29:00 Asia/Taipei" in acceptance_timer
    assert "09:10:00 Asia/Taipei" in acceptance_timer
    assert "09:15:00 Asia/Taipei" in acceptance_timer
    assert "08:30:00 Asia/Taipei" not in acceptance_timer
    assert "09:00:05 Asia/Taipei" not in acceptance_timer
    assert "09:05:00 Asia/Taipei" not in acceptance_timer
    assert "RandomizedDelaySec=0" in acceptance_timer

    cold_timer = Path(
        "deploy/systemd/stockagent-tw-public-cold-publish.timer.in"
    ).read_text(encoding="utf-8")
    cold_service = Path(
        "deploy/systemd/stockagent-tw-public-cold-publish.service.in"
    ).read_text(encoding="utf-8")
    cold_path = Path(
        "deploy/systemd/stockagent-tw-public-cold-publish.path.in"
    ).read_text(encoding="utf-8")
    cold_installer = Path(
        "scripts/install_tw_public_publication_services.sh"
    ).read_text(encoding="utf-8")
    feature_service = Path(
        "deploy/systemd/stockagent-tw-public-feature-reconcile.service.in"
    ).read_text(encoding="utf-8")
    cold_runner = Path("scripts/run_tw_public_cold_publish.sh").read_text(
        encoding="utf-8"
    )
    assert "Mon..Fri *-*-* 23:50:00 Asia/Taipei" in cold_timer
    assert "RandomizedDelaySec=0" in cold_timer
    assert "Restart=on-failure" in cold_service
    assert "RestartPreventExitStatus=75" in cold_service
    assert "RestartSec=5min" in cold_service
    assert "--minimum-runway-minutes 180 --protected-until 13:30" in cold_service
    assert "official_symbol_build_summary.json" in cold_path
    assert "tw_public_stock_daily.summary.json" in cold_path
    assert "stockagent-tw-public-cold-publish.path" in cold_installer
    assert "  stockagent-tw-public-cold-publish.timer \\" in (
        cold_installer.splitlines()
    )
    assert "OnSuccess=stockagent-tw-public-cold-publish.service" in feature_service
    assert "run_tw_public_cold_publish.sh" in cold_service
    assert "publish_tw_public_cold_release.py" in cold_runner
    assert " use " not in cold_runner

    margin_runner = Path("scripts/run_tw_day_trade_margin_actions.sh").read_text(
        encoding="utf-8"
    )
    assert "refresh_tw_day_trade_margin_actions.py" in margin_runner
    assert "publish_tw_public_cold_release.py" in margin_runner
    assert "--defer-stale-derived-receipts" in margin_runner
    assert "run_downloader_with_release.sh" not in margin_runner


def test_completed_session_source_uses_existing_bounded_trading_priority():
    service = Path("deploy/systemd/stockagent-tw-public-publication-sweep.service.in").read_text()
    installer = Path("scripts/install_tw_public_publication_services.sh").read_text()
    assert 'Environment="STOCKAGENT_TW_DAY_TRADE_PRIORITY_SOURCE=1"' in service
    assert "--publication-only) publication_only=true" in installer
    assert "scoped install options are mutually exclusive" in installer
    scoped = installer.rsplit('if [[ "$publication_only" == true ]]; then', 1)[1].split("fi", 1)[0]
    assert "systemctl daemon-reload" in scoped
    assert "systemctl enable --now stockagent-tw-public-publication-sweep.timer" in scoped
    assert "restart" not in scoped.split("echo", 1)[0]
    assert "exit 0" in scoped


def test_cold_publish_sanitizes_active_writer_preflight() -> None:
    payload = {
        "datasets": [
            {
                "active_blockers": [
                    {
                        "pid": 123,
                        "pattern": "download_tw_public_data.py",
                        "command": "secret command arguments must not persist",
                    },
                    {
                        "pid": 456,
                        "pattern": "download_tw_public_data.py",
                        "command": "another command",
                    },
                    {"pid": 789, "pattern": "refresh_tw_day_trade_margin_actions.py"},
                ]
            }
        ]
    }
    assert cold_publication._active_writer_labels(payload) == [
        "download_tw_public_data.py",
        "refresh_tw_day_trade_margin_actions.py",
    ]


def test_cold_publish_holds_canonical_refresh_lock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    live_root = tmp_path / "data_tw_public"
    monkeypatch.setattr(cold_publication, "_live_root", lambda: live_root)
    monkeypatch.setattr(cold_publication, "_check_training_receipts", lambda *_: None)
    lock_path = tmp_path / ".locks/tw-public-refresh.lock"
    calls: list[list[str]] = []

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        with lock_path.open("a+", encoding="utf-8") as other:
            fcntl.flock(other.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        with lock_path.open("a+", encoding="utf-8") as other:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, stdout="{}", stderr="")

    monkeypatch.setattr(cold_publication.subprocess, "run", run)
    result = cold_publication._publish_while_source_stable(["publish"], 30)
    assert result.returncode == 0
    assert calls == [["publish"]]

    with lock_path.open("a+", encoding="utf-8") as other:
        fcntl.flock(other.fileno(), fcntl.LOCK_EX)
        with pytest.raises(RuntimeError, match="refresh is active"):
            cold_publication._publish_while_source_stable(["publish"], 30)
    assert calls == [["publish"]]


def test_exact_release_audit_writes_panel_cache_outside_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[object] = []
    monkeypatch.setattr(public_audit, "_panel_kwargs", lambda *_, **__: {})
    def cached(root, **kwargs):
        assert kwargs["panel_cache_root"] == cache
        return None

    monkeypatch.setattr(public_audit, "load_cached_panel", cached)

    def build(root: Path, **kwargs: object) -> object:
        calls.append((root, kwargs.get("panel_cache_root")))
        return object()

    monkeypatch.setattr(public_audit, "build_panel", build)
    source = tmp_path / "immutable/stocks"
    cache = tmp_path / "writable-cache"
    _, origin = public_audit._load_or_build_panel(
        SimpleNamespace(data=SimpleNamespace(panel_cache_root="")), source, tmp_path / "immutable/features.parquet",
        build_if_missing=True, panel_cache_root=cache,
    )
    assert origin == "built"
    assert calls == [(source, cache)]


def test_cold_publish_rejects_stale_training_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    finding = type("Finding", (), {"severity": "critical", "code": "stale_feature_build_receipt"})()
    monkeypatch.setattr(public_audit, "audit_official_symbol_build", lambda *a: ({}, []))
    monkeypatch.setattr(public_audit, "audit_feature_build_receipt", lambda *a: ({}, [finding]))
    with pytest.raises(RuntimeError, match="stale_feature_build_receipt"):
        cold_publication._check_training_receipts(tmp_path)


def test_cold_publish_records_exact_failed_checks_without_weakening_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    finding = type("Finding", (), {"severity": "critical", "code": "stale_feature_build_receipt"})()
    monkeypatch.setattr(
        public_audit, "audit_official_symbol_build",
        lambda *a: ({"checks": {"source_receipts": False, "symbol_count": True}}, []),
    )
    monkeypatch.setattr(
        public_audit, "audit_feature_build_receipt",
        lambda *a: ({"checks": {"source_bytes": False, "output_bytes": True}}, [finding]),
    )
    with pytest.raises(cold_publication.StaleDerivedReceipts) as error:
        cold_publication._check_training_receipts(tmp_path)
    assert error.value.codes == ["stale_feature_build_receipt"]
    assert error.value.failed_checks == {
        "official_symbols": ["source_receipts"], "public_features": ["source_bytes"]
    }


@pytest.mark.parametrize("defer,expected_status", [(False, "failed"), (True, "deferred")])
def test_source_only_job_can_defer_stale_cold_receipts_without_hiding_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, defer: bool, expected_status: str,
) -> None:
    receipt_path = tmp_path / "latest.json"
    args = type("Args", (), {
        "receipt": receipt_path,
        "timeout_seconds": 30.0,
        "defer_stale_derived_receipts": defer,
    })()
    monkeypatch.setattr(cold_publication, "parse_args", lambda: args)
    monkeypatch.setattr(
        cold_publication.subprocess, "run",
        lambda command, **kwargs: subprocess.CompletedProcess(
            command, 0, stdout='{"datasets":[{"active_blockers":[]}]}', stderr=""
        ),
    )

    def stale(*args: object, **kwargs: object) -> None:
        raise cold_publication.StaleDerivedReceipts(
            ["stale_feature_build_receipt", "stale_official_symbol_build_receipt"],
            failed_checks={"public_features": ["source_bytes"]},
        )

    monkeypatch.setattr(cold_publication, "_publish_while_source_stable", stale)
    assert cold_publication.main() == (0 if defer else 75)
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert receipt["status"] == expected_status
    assert receipt["release"] is None
    assert receipt["blocking_checks"] == {"public_features": ["source_bytes"]}
    assert receipt["blocking_findings"] == [
        "stale_feature_build_receipt", "stale_official_symbol_build_receipt"
    ]
    if defer:
        assert receipt["reason"] == "stale_derived_receipts"
        assert receipt["blocking_findings"] == [
            "stale_feature_build_receipt", "stale_official_symbol_build_receipt"
        ]
        assert receipt["error"] is None
    else:
        assert "stale_feature_build_receipt" in receipt["error"]


def test_source_only_cold_defer_does_not_suppress_other_publish_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    receipt_path = tmp_path / "latest.json"
    args = type("Args", (), {
        "receipt": receipt_path,
        "timeout_seconds": 30.0,
        "defer_stale_derived_receipts": True,
    })()
    monkeypatch.setattr(cold_publication, "parse_args", lambda: args)
    monkeypatch.setattr(
        cold_publication.subprocess, "run",
        lambda command, **kwargs: subprocess.CompletedProcess(
            command, 0, stdout='{"datasets":[{"active_blockers":[]}]}', stderr=""
        ),
    )

    def fail(*args: object, **kwargs: object) -> None:
        raise RuntimeError("unrelated publish failure")

    monkeypatch.setattr(cold_publication, "_publish_while_source_stable", fail)
    assert cold_publication.main() == 1
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert receipt["status"] == "failed"
    assert receipt["error"] == "unrelated publish failure"


@pytest.mark.parametrize("damaged_receipt", [False, True])
def test_cold_commit_releases_source_lease_before_waking_scan_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, damaged_receipt: bool,
) -> None:
    live_root = tmp_path / "live/data_tw_public"
    live_root.mkdir(parents=True)
    sync_root = tmp_path / "cold"
    sync_root.mkdir()
    (sync_root / ".stockagent-d-primary").touch()
    monkeypatch.setenv("STOCKAGENT_PACKED_SYNC_ROOT", str(sync_root))
    monkeypatch.setattr(cold_publication, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(cold_publication, "_live_root", lambda: live_root)
    monkeypatch.setattr(cold_publication, "_check_training_receipts", lambda *_: None)
    receipt_path = tmp_path / "operations/latest.json"
    args = type("Args", (), {"receipt": receipt_path, "timeout_seconds": 30.0,
                            "defer_stale_derived_receipts": False})()
    monkeypatch.setattr(cold_publication, "parse_args", lambda: args)
    lock_path = live_root.parent / ".locks/tw-public-refresh.lock"
    release = {"published": [{"dataset": "tw-public", "snapshot_id": "tw-public-fixed",
                              "scan_policy": "durably_queued"}], "skipped": []}
    wake_calls = []

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        if "publish-status" in command:
            return subprocess.CompletedProcess(command, 0, stdout='{"datasets":[]}', stderr="")
        fd = int(command[command.index("--source-lock-fd") + 1])
        assert kwargs["pass_fds"] == (fd,)
        assert os.fstat(fd).st_ino == lock_path.stat().st_ino
        with lock_path.open("a+") as reader:
            fcntl.flock(reader, fcntl.LOCK_SH | fcntl.LOCK_NB)
        with lock_path.open("a+") as other:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert "--defer-scan" in command
        result_path = Path(command[command.index("--result-receipt") + 1])
        assert not result_path.exists()
        result_path.write_text(json.dumps({} if damaged_receipt else release))
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(release), stderr="")

    def wake() -> dict[str, object]:
        with lock_path.open("a+") as other:
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        wake_calls.append("source_lease_released")
        return {"status": "retry_service_requested"}

    monkeypatch.setattr(cold_publication.subprocess, "run", run)
    monkeypatch.setattr(cold_publication, "_start_scan_retry", wake)
    assert cold_publication.main() == (1 if damaged_receipt else 0)
    receipt = json.loads(receipt_path.read_text())
    if damaged_receipt:
        assert receipt["status"] == "failed" and receipt["local_publication_committed"] is None
        assert wake_calls == []
    else:
        assert receipt["status"] == "committed_scan_pending"
        assert receipt["local_publication_committed"] is True
        assert receipt["peer_convergence"] == "not_checked"
        assert receipt["release"] == release
        assert wake_calls == ["source_lease_released"]
        assert receipt["runtime_link_changed"] is receipt["materialization_performed"] is False


def test_source_event_registry_covers_all_official_datasets() -> None:
    args = type(
        "Args",
        (),
        {
            "fast_interval_seconds": 60.0,
            "medium_interval_seconds": 300.0,
            "slow_interval_seconds": 900.0,
        },
    )()
    digest, rows = source_events._registry(list(DEFAULT_DATASETS.values()), args)
    assert len(digest) == 64
    assert len(rows) == len(DEFAULT_DATASETS)
    assert {row["dataset"] for row in rows} == set(DEFAULT_DATASETS)
    assert {row["interval_seconds"] for row in rows} == {60.0, 300.0, 900.0}


def test_preopen_requires_exact_published_registered_and_observed_source_names(monkeypatch):
    required=frozenset(("A","B"));gate=run_tw_public_0830_check
    monkeypatch.setattr(gate,"_accepted_source_names",lambda:required)
    now=datetime.now(TAIPEI)
    pub={"selected_datasets":["B","A"],"selected_dataset_count":2}
    def publication(names):
        return gate._publication_errors({**pub,"selected_datasets":names},session_date=now.date().isoformat(),expected_latest="2026-11-27")
    tag="preopen publication does not cover all registered datasets"
    assert tag not in publication(["B","A"])
    for substituted in (["A","C"],["B","B"],None):assert tag in publication(substituted)
    ev={"updated_at_taipei":now.isoformat(),"registry":[{"dataset":"B"},{"dataset":"A"}],
        "datasets":{n:{"observed_version":"source"} for n in required}}
    assert not {"registered_dataset_names","observed_dataset_names"}.intersection(gate._event_monitor_errors(ev,observed=now))
    assert "registered_dataset_names" in gate._event_monitor_errors({**ev,"registry":[{"dataset":"A"}]*2},observed=now)
    assert "observed_dataset_names" in gate._event_monitor_errors({**ev,"datasets":{"A":{"observed_version":"a"},"B":{}}},observed=now)


def test_pure_registry_addition_only_probes_new_sources_and_never_trusts_unregistered_rows(tmp_path):
    from types import SimpleNamespace
    args=SimpleNamespace(fast_interval_seconds=60.,medium_interval_seconds=300.,slow_interval_seconds=900.)
    prior=list(DEFAULT_DATASETS.values())[:3];fresh=list(DEFAULT_DATASETS.values())[3]
    original=source_events._new_state(prior,args)
    row={"observed_version":"receipt","next_probe_at_taipei":"2026-11-30T08:48:00+08:00"}
    original["datasets"]={s.name:row.copy() for s in [*prior,fresh]}
    path=tmp_path/"state.json";path.write_text(json.dumps(original))
    result=source_events._load_state(path,[*prior,fresh],args)
    assert all(result["datasets"][s.name]==row for s in prior)
    assert result["datasets"][fresh.name]=={}
    original["registry_sha256"]="0"*64;path.write_text(json.dumps(original))
    uncertain=source_events._load_state(path,[*prior,fresh],args)
    assert all("next_probe_at_taipei" not in r for r in uncertain["datasets"].values())


def test_source_event_prioritizes_five_second_close_detection() -> None:
    args = type(
        "Args",
        (),
        {
            "fast_interval_seconds": 60.0,
            "close_probe_interval_seconds": 5.0,
            "medium_interval_seconds": 300.0,
            "slow_interval_seconds": 900.0,
        },
    )()
    spec = DEFAULT_DATASETS["tpex_daily_ohlcv"]

    assert source_events._probe_interval(
        spec,
        args,
        observed=datetime(2026, 9, 3, 13, 45, tzinfo=TAIPEI),
    ) == 5.0
    assert source_events._probe_interval(
        spec,
        args,
        observed=datetime(2026, 9, 3, 12, 45, tzinfo=TAIPEI),
    ) == 60.0


def test_source_event_close_probes_do_not_wait_for_full_due_batch(
    tmp_path: Path,
) -> None:
    observed = datetime(2026, 9, 3, 13, 45, 10, tzinfo=TAIPEI)
    due = [
        DEFAULT_DATASETS["twse_daily_ohlcv"],
        DEFAULT_DATASETS["twse_daily_valuation"],
        DEFAULT_DATASETS["tpex_daily_ohlcv"],
    ]

    prioritized = source_events._prioritize_unpublished_close_event(
        due,
        state={"datasets": {}},
        state_root=tmp_path / "events",
        observed=observed,
        close_probe_interval_seconds=5.0,
    )

    assert [spec.name for spec in prioritized] == [
        "twse_daily_ohlcv",
        "tpex_daily_ohlcv",
    ]


def test_source_event_close_priority_ends_after_today_receipt(
    tmp_path: Path,
) -> None:
    receipt = tmp_path / "publications" / "close_event" / "latest.json"
    receipt.parent.mkdir(parents=True)
    receipt.write_text(
        json.dumps(
            {
                "status": "ok",
                "started_at_taipei": "2026-09-03T13:46:00+08:00",
            }
        ),
        encoding="utf-8",
    )
    due = [
        DEFAULT_DATASETS["twse_daily_ohlcv"],
        DEFAULT_DATASETS["twse_daily_valuation"],
    ]

    selected = source_events._prioritize_unpublished_close_event(
        due,
        state={"datasets": {}},
        state_root=tmp_path / "events",
        observed=datetime(2026, 9, 3, 13, 47, tzinfo=TAIPEI),
        close_probe_interval_seconds=5.0,
    )

    assert selected == due


def test_source_event_publishes_close_only_after_both_applied_sources_are_current(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    live_root = tmp_path / "live"
    state_root = tmp_path / "events"
    live_root.mkdir()
    state_root.mkdir()
    monkeypatch.setattr(
        source_events,
        "_latest_completed_taiex_session",
        lambda *_args, **_kwargs: "2026-09-03",
    )
    close_dates = {
        "twse_daily_ohlcv": "2026-09-03",
        "tpex_daily_ohlcv": "2026-09-02",
    }
    monkeypatch.setattr(
        source_events,
        "_parquet_max_date",
        lambda path: close_dates[path.stem],
    )
    state = {
        "datasets": {
            name: {
                "observed_version": f"{name}-v1",
                "applied_version": f"{name}-v1",
                "last_download_status": "ok",
                "last_checked_at_taipei": "2026-09-03T13:45:05+08:00",
                "last_applied_at_taipei": "2026-09-03T13:45:10+08:00",
            }
            for name in source_events.CLOSE_EVENT_DATASETS
        }
    }
    observed = datetime(2026, 9, 3, 13, 45, 10, tzinfo=TAIPEI)

    pending = source_events._publish_event_close_receipt_if_ready(
        state=state,
        live_root=live_root,
        state_root=state_root,
        triggered_datasets=["twse_daily_ohlcv"],
        observed=observed,
    )
    assert pending["status"] == "waiting_source"
    assert not (tmp_path / "publications" / "close_event" / "latest.json").exists()

    close_dates["tpex_daily_ohlcv"] = "2026-09-03"
    ready = source_events._publish_event_close_receipt_if_ready(
        state=state,
        live_root=live_root,
        state_root=state_root,
        triggered_datasets=["tpex_daily_ohlcv"],
        observed=observed,
    )
    receipt = json.loads(Path(ready["receipt"]).read_text(encoding="utf-8"))
    assert ready["status"] == "ok"
    assert receipt["phase"] == "close_event"
    assert receipt["download_summary"]["daily_close_ready"] is True
    assert receipt["selected_datasets"] == [
        "tpex_daily_ohlcv",
        "twse_daily_ohlcv",
    ]

    reused = source_events._publish_event_close_receipt_if_ready(
        state=state,
        live_root=live_root,
        state_root=state_root,
        triggered_datasets=["tpex_daily_ohlcv"],
        observed=observed,
    )
    assert reused["reused"] is True


def test_source_event_download_retries_are_more_resilient_than_fast_probes() -> None:
    args = type("Args", (), {"timeout": 20, "retries": 2})()

    resolved = source_events._resilient_download_args(args)

    assert resolved.timeout == 60
    assert resolved.retries == 4
    assert args.timeout == 20
    assert args.retries == 2


def test_source_event_tpex_dependents_refresh_their_calendar_baseline_first() -> None:
    selected = source_events._refresh_selector_names(
        ["tpex_margin_balance", "tpex_daily_valuation"]
    )
    assert selected == [
        "tpex_daily_ohlcv",
        "tpex_daily_valuation",
        "tpex_margin_balance",
    ]
    assert source_events._refresh_selector_names(["twse_notice_stock"]) == [
        "twse_notice_stock"
    ]


def test_source_event_failed_download_retry_is_bounded_independently_of_probes() -> None:
    observed = datetime(2026, 8, 25, 8, 0, tzinfo=TAIPEI)
    assert source_events._download_retry_due({}, observed)
    assert source_events._download_retry_due(
        {"next_download_retry_at_taipei": "2026-08-25T07:59:59+08:00"},
        observed,
    )
    assert not source_events._download_retry_due(
        {"next_download_retry_at_taipei": "2026-08-25T08:00:01+08:00"},
        observed,
    )


def test_source_event_json_fingerprint_ignores_row_order() -> None:
    left = b'[{"symbol":"2330","value":1},{"symbol":"2317","value":2}]'
    right = b'[{"value":2,"symbol":"2317"},{"value":1,"symbol":"2330"}]'
    changed = b'[{"symbol":"2330","value":3},{"symbol":"2317","value":2}]'
    assert source_events._body_sha256(left, expected_json=True) == (
        source_events._body_sha256(right, expected_json=True)
    )
    assert source_events._body_sha256(left, expected_json=True) != (
        source_events._body_sha256(changed, expected_json=True)
    )


def test_source_event_accepts_taifex_csv_representation_but_rejects_html() -> None:
    left = "日期,身份別,口數\n20260817,自營商,1\n20260817,外資,2\n".encode()
    reordered = "日期,身份別,口數\n20260817,外資,2\n20260817,自營商,1\n".encode()
    assert source_events._response_body_sha256(
        left,
        expected_json=True,
        content_type="application/octet-stream",
        content_disposition="attachment; filename=table.csv",
    ) == source_events._response_body_sha256(
        reordered,
        expected_json=True,
        content_type="application/octet-stream",
        content_disposition="attachment; filename=table.csv",
    )
    with pytest.raises(json.JSONDecodeError):
        source_events._response_body_sha256(
            b"<html>publisher error</html>",
            expected_json=True,
            content_type="text/html",
            content_disposition=None,
        )


def test_twse_t187ap11_csv_and_json_versions_match_without_losing_rows_or_values() -> None:
    url = "https://openapi.twse.com.tw/v1/opendata/t187ap11_L"
    first = ["1151020", "11509", "1101", "台泥", "董事", "張,安平", "12", "13",
             "0", "0.00%", "1", "0", "0.00%"]
    second = [*first]
    second[2], second[7] = "2330", "22"

    def csv_bytes(rows):
        stream = io.StringIO(newline="")
        writer = csv.writer(stream)
        writer.writerow(source_events.T187AP11_CSV_FIELDS)
        writer.writerows(rows)
        return stream.getvalue().encode("utf-8-sig")

    records = [dict(zip(source_events.T187AP11_JSON_FIELDS, row, strict=True))
               for row in (first, second, first)]
    body = json.dumps(records, ensure_ascii=False).encode()
    expected = source_events._body_sha256(body, expected_json=True)
    kwargs = dict(expected_json=True, content_type="text/csv", content_disposition="data.csv", source_url=url)
    assert source_events._response_body_sha256(csv_bytes([second, first, first]), **kwargs) == expected
    assert source_events._response_body_sha256(csv_bytes([second, first]), **kwargs) != expected
    changed = list(first)
    changed[7] = "14"
    assert source_events._response_body_sha256(csv_bytes([second, first, changed]), **kwargs) != expected
    assert source_events._response_body_sha256(csv_bytes([second, first, first]),
        **{**kwargs, "source_url": "https://other.example/v1/opendata/t187ap11_L"}) != expected
    response = _probe_test_response(csv_bytes([second, first, first]), content_type="text/csv")
    result = source_events._request(
        SimpleNamespace(get=lambda *_args, **_kwargs: response), url=url, previous={},
        expected_json=True, limiter=SimpleNamespace(wait=lambda: None),
        args=SimpleNamespace(timeout=1, retries=0),
    )
    assert result["version"] == expected
    spec = DEFAULT_DATASETS["twse_api_opendata_t187ap11_l"]
    state = {"datasets": {spec.name: {"observed_version": expected, "applied_version": expected}}}
    intervals = SimpleNamespace(fast_interval_seconds=60, medium_interval_seconds=300, slow_interval_seconds=300)
    def apply(version):
        return source_events._apply_probe_results(state, [source_events.ProbeResult(
            dataset=spec.name, status="ok", url=url,
            checked_at_taipei="2026-11-04T09:40:00+08:00", version=version,
            body_sha256=version)], specs_by_name={spec.name: spec}, args=intervals)
    assert apply(result["version"]) == []
    changed_version = source_events._response_body_sha256(csv_bytes([second, first, changed]), **kwargs)
    assert apply(changed_version) == [spec.name]
    assert state["datasets"][spec.name]["applied_version"] == expected
    invalid = csv_bytes([first]).replace("公司代號".encode(), "證券代號".encode(), 1)
    with pytest.raises(ValueError, match="schema"):
        source_events._response_body_sha256(invalid, **kwargs)


def _probe_test_response(body: bytes, *, status: int = 200, content_type="application/json"):
    response = source_events.requests.Response()
    response.status_code = status
    response.url = "https://official.example/data"
    response._content = body
    response.headers["content-type"] = content_type
    return response


def test_source_probe_retries_html_without_accepting_its_version(monkeypatch):
    responses = iter([
        _probe_test_response(b"<html>publisher error</html>", content_type="text/html"),
        _probe_test_response(b'[{"symbol":"2330"}]'),
    ])
    waits = []
    monkeypatch.setattr(source_events.time, "sleep", lambda *_: None)
    result = source_events._request(
        SimpleNamespace(get=lambda *_a, **_kw: next(responses)),
        url="https://official.example/data", previous={}, expected_json=True,
        limiter=SimpleNamespace(wait=lambda: waits.append(True)),
        args=SimpleNamespace(timeout=1, retries=1),
    )
    assert len(waits) == 2
    assert result["version"] == source_events._body_sha256(
        b'[{"symbol":"2330"}]', expected_json=True,
    )


def test_source_probe_failure_has_current_response_not_stale_304(monkeypatch):
    body = b"<html>publisher error</html>"
    response = _probe_test_response(body, content_type="text/html")
    monkeypatch.setattr(source_events.requests, "Session", lambda: SimpleNamespace(get=lambda *_a, **_kw: response))
    spec = DEFAULT_DATASETS["twse_api_opendata_t187ap11_l"]
    result = source_events._probe_one(
        spec, observed=datetime(2026, 11, 2, 8, 30, tzinfo=TAIPEI),
        previous={"http_status": 304, "observed_version": "accepted"},
        limiter=SimpleNamespace(wait=lambda: None), args=SimpleNamespace(timeout=1, retries=0),
    )
    assert result.status == "failed"
    assert result.http_status == 200
    assert result.error_kind == "invalid_source_payload"
    assert result.response_content_type == "text/html"
    assert result.response_bytes == len(body)
    assert result.response_sha256 == hashlib.sha256(body).hexdigest()
    assert "HTTP 200" in result.error
    assert body.decode() not in result.error
    state = {"datasets": {spec.name: {
        "http_status": 304, "observed_version": "accepted",
        "applied_version": "accepted", "body_sha256": "accepted-hash",
    }}}
    args = SimpleNamespace(fast_interval_seconds=60, medium_interval_seconds=300, slow_interval_seconds=300)
    assert source_events._apply_probe_results(state, [result], specs_by_name={spec.name: spec}, args=args) == []
    row = state["datasets"][spec.name]
    assert row["http_status"] == 304
    assert row["last_probe_http_status"] == 200
    assert row["observed_version"] == row["applied_version"] == "accepted"
    assert row["body_sha256"] == "accepted-hash"
    assert row["last_probe_response_sha256"] == hashlib.sha256(body).hexdigest()


def test_source_probe_timeout_does_not_reuse_previous_response_evidence(monkeypatch):
    calls = []

    def get(*_args, **_kwargs):
        calls.append(True)
        if len(calls) == 1:
            return _probe_test_response(b"<html>error</html>", content_type="text/html")
        raise source_events.requests.Timeout("timed out")

    monkeypatch.setattr(source_events.time, "sleep", lambda *_: None)
    with pytest.raises(source_events.SourceProbeError) as caught:
        source_events._request(
            SimpleNamespace(get=get), url="https://official.example/data", previous={},
            expected_json=True, limiter=SimpleNamespace(wait=lambda: None),
            args=SimpleNamespace(timeout=1, retries=1),
        )
    assert caught.value.evidence == {"error_kind": "request_error"}


def test_source_event_version_uses_content_not_dynamic_attachment_name() -> None:
    common = {
        "url": "https://official.example/data.csv",
        "body_sha256": "canonical-content",
        "etag": None,
        "last_modified": None,
        "content_length": "42",
    }
    first = source_events._version(
        **common,
        content_disposition='attachment; filename="report_100001.csv"',
    )
    second = source_events._version(
        **common,
        content_disposition='attachment; filename="report_100002.csv"',
    )
    assert first == second == "canonical-content"


def test_source_event_version_migration_preserves_pending_state() -> None:
    state = {
        "datasets": {
            "accepted": {
                "body_sha256": "accepted-body",
                "observed_version": "old-accepted",
                "applied_version": "old-accepted",
            },
            "pending": {
                "body_sha256": "pending-body",
                "observed_version": "old-observed",
                "applied_version": "older-applied",
            },
        }
    }
    source_events._migrate_version_contract(state)
    assert state["version_contract"] == source_events.VERSION_CONTRACT
    assert state["datasets"]["accepted"]["observed_version"] == "accepted-body"
    assert state["datasets"]["accepted"]["applied_version"] == "accepted-body"
    assert state["datasets"]["pending"]["observed_version"] == "pending-body"
    assert state["datasets"]["pending"]["applied_version"] == "older-applied"


def test_source_event_v2_upgrade_preserves_exact_observed_and_applied_hashes() -> None:
    state = {"version_contract": "canonical_body_sha256_v2", "datasets": {
        "accepted_csv": {"body_sha256": "csv-v2", "observed_version": "csv-v2", "applied_version": "csv-v2"},
        "pending": {"body_sha256": "json-v2", "observed_version": "json-v2", "applied_version": "csv-v2"},
    }}
    source_events._migrate_version_contract(state)
    assert state["version_contract"] == source_events.VERSION_CONTRACT
    assert state["datasets"]["accepted_csv"]["observed_version"] == "csv-v2"
    assert state["datasets"]["accepted_csv"]["applied_version"] == "csv-v2"
    assert state["datasets"]["pending"]["observed_version"] == "json-v2"
    assert state["datasets"]["pending"]["applied_version"] == "csv-v2"


def test_source_event_is_unacknowledged_until_download_accepts_it() -> None:
    spec = DEFAULT_DATASETS["twse_notice_stock"]
    args = type(
        "Args",
        (),
        {
            "fast_interval_seconds": 60.0,
            "medium_interval_seconds": 300.0,
            "slow_interval_seconds": 300.0,
        },
    )()
    state = {
        "datasets": {
            spec.name: {
                "observed_version": "old",
                "applied_version": "old",
            }
        }
    }
    changed = source_events._apply_probe_results(
        state,
        [
            source_events.ProbeResult(
                dataset=spec.name,
                status="ok",
                url=str(spec.url),
                checked_at_taipei="2026-08-18T12:00:00+08:00",
                http_status=200,
                version="new",
                body_sha256="body",
            )
        ],
        specs_by_name={spec.name: spec},
        args=args,
    )
    assert changed == [spec.name]
    assert state["datasets"][spec.name]["observed_version"] == "new"
    assert state["datasets"][spec.name]["applied_version"] == "old"
    source_events._summarize_state(state, specs=[spec], changed=changed)
    assert state["status"] == "degraded"
    assert state["unapplied_event_count"] == 1
    assert state["blocking_unapplied_event_count"] == 1


def test_opening_revision_freeze_is_bounded_to_weekday_recovery_edge(
    tmp_path: Path,
) -> None:
    live_root = tmp_path / "data_tw_public"
    live_root.mkdir()
    assert not opening_revision.create_opening_revision_freeze(
        live_root,
        observed=datetime(2026, 8, 28, 8, 19, 59, tzinfo=TAIPEI),
    )
    created = opening_revision.create_opening_revision_freeze(
        live_root,
        observed=datetime(2026, 8, 28, 8, 30, tzinfo=TAIPEI),
        owner={"service": "test"},
    )

    assert created["defer_apply_until_taipei"] == "2026-08-28T09:05:00+08:00"
    assert opening_revision.active_opening_revision_freeze(
        live_root,
        observed=datetime(2026, 8, 28, 9, 4, 59, tzinfo=TAIPEI),
    )
    assert not opening_revision.active_opening_revision_freeze(
        live_root,
        observed=datetime(2026, 8, 28, 9, 5, tzinfo=TAIPEI),
    )
    assert not opening_revision.create_opening_revision_freeze(
        live_root,
        observed=datetime(2026, 8, 29, 8, 30, tzinfo=TAIPEI),
    )


def test_source_event_exposes_but_does_not_block_opening_deferred_event() -> None:
    spec = DEFAULT_DATASETS["twse_notice_stock"]
    state = {
        "datasets": {
            spec.name: {
                "observed_version": "new",
                "applied_version": "old",
            }
        },
        "opening_apply_deferred_until_taipei": "2026-08-28T09:05:00+08:00",
        "opening_apply_deferred_datasets": [spec.name],
    }

    source_events._summarize_state(
        state,
        specs=[spec],
        changed=[spec.name],
        observed=datetime(2026, 8, 28, 8, 59, tzinfo=TAIPEI),
    )
    assert state["status"] == "ok"
    assert state["unapplied_event_count"] == 1
    assert state["blocking_unapplied_event_count"] == 0
    assert state["opening_apply_deferred"] is True

    source_events._summarize_state(
        state,
        specs=[spec],
        changed=[],
        observed=datetime(2026, 8, 28, 9, 5, tzinfo=TAIPEI),
    )
    assert state["status"] == "degraded"
    assert state["blocking_unapplied_event_count"] == 1
    assert state["opening_apply_deferred"] is False


def test_source_event_does_not_mutate_live_root_during_opening_freeze(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    live_root = tmp_path / "data_tw_public"
    live_root.mkdir()
    state_root = tmp_path / "events"
    opening_revision.create_opening_revision_freeze(
        live_root,
        observed=datetime(2026, 8, 28, 8, 40, tzinfo=TAIPEI),
    )
    monkeypatch.setattr(
        source_events,
        "_refresh_pending_serialized",
        lambda *args, **kwargs: pytest.fail("canonical downloader must not run"),
    )
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):  # type: ignore[no-untyped-def]
            value = datetime(2026, 8, 28, 8, 45, tzinfo=TAIPEI)
            return value if tz is None else value.astimezone(tz)

    monkeypatch.setattr(source_events, "datetime", FrozenDateTime)
    result = source_events._refresh_pending(
        ["twse_notice_stock"],
        state={},
        live_root=live_root,
        state_root=state_root,
        specs_by_name={},
        args=object(),
    )

    assert result["status"] == "deferred_opening_revision"
    assert result["triggered_datasets"] == ["twse_notice_stock"]
    assert result["failed_dataset_count"] == 0
    assert (state_root / "events" / "latest.json").is_file()


def test_source_event_accepts_verified_superseded_endpoint_fallback() -> None:
    shadow_name = "tdcc_shareholding_distribution"
    replacement_name = "data_gov_tdcc_shareholding_distribution"
    specs = [DEFAULT_DATASETS[shadow_name], DEFAULT_DATASETS[replacement_name]]
    state = {
        "datasets": {
            shadow_name: {
                "observed_version": "shadow-old",
                "applied_version": "shadow-old",
                "last_probe_status": "failed",
                "last_download_status": "up_to_date",
            },
            replacement_name: {
                "observed_version": "canonical-current",
                "applied_version": "canonical-current",
                "last_probe_status": "ok",
                "last_download_status": "ok",
            },
        }
    }

    source_events._summarize_state(state, specs=specs, changed=[])

    assert state["status"] == "ok"
    assert state["failed_probe_count"] == 0
    assert state["raw_failed_probe_count"] == 1
    assert state["nonblocking_shadow_failed_probe_count"] == 1
    assert state["accepted_source_fallbacks"] == {
        shadow_name: replacement_name,
    }


@pytest.mark.parametrize(
    ("replacement_probe", "replacement_applied", "replacement_download"),
    [
        ("failed", "canonical-current", "failed"),
        ("ok", "canonical-old", "ok"),
    ],
)
def test_source_event_rejects_unhealthy_superseded_endpoint_fallback(
    replacement_probe: str,
    replacement_applied: str,
    replacement_download: str,
) -> None:
    shadow_name = "tdcc_shareholding_distribution"
    replacement_name = "data_gov_tdcc_shareholding_distribution"
    specs = [DEFAULT_DATASETS[shadow_name], DEFAULT_DATASETS[replacement_name]]
    state = {
        "datasets": {
            shadow_name: {
                "observed_version": "shadow-old",
                "applied_version": "shadow-old",
                "last_probe_status": "failed",
            },
            replacement_name: {
                "observed_version": "canonical-current",
                "applied_version": replacement_applied,
                "last_probe_status": replacement_probe,
                "last_download_status": replacement_download,
            },
        }
    }

    source_events._summarize_state(state, specs=specs, changed=[])

    assert state["status"] == "degraded"
    assert shadow_name in state["failed_probe_datasets"]
    assert state["nonblocking_shadow_failed_probe_count"] == 0


def test_source_event_calendar_failure_is_persisted_without_crashing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    spec = next(
        item
        for item in DEFAULT_DATASETS.values()
        if item.kind == "historical_json_table"
    )
    state = {
        "datasets": {
            spec.name: {
                "observed_version": "new",
                "applied_version": "old",
            }
        }
    }
    args = type("Args", (), {})()
    class MorningDatetime(datetime):
        @classmethod
        def now(cls, tz=None):  # type: ignore[no-untyped-def]
            return cls(2026, 8, 20, 9, 30, tzinfo=tz)

    monkeypatch.setattr(source_events, "datetime", MorningDatetime)
    monkeypatch.setattr(
        source_events,
        "_latest_completed_taiex_session",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("timeout")),
    )
    monkeypatch.setattr(
        source_events,
        "TAIPEI",
        ZoneInfo("Asia/Taipei"),
    )

    result = source_events._refresh_pending(
        [spec.name],
        state=state,
        live_root=tmp_path / "live",
        state_root=tmp_path / "state",
        specs_by_name={spec.name: spec},
        args=args,
    )

    assert result["status"] == "failed"
    assert result["calendar_status"] == "unavailable"
    assert result["failed_dataset_count"] == 1
    assert state["datasets"][spec.name]["last_download_status"] == (
        "blocked_taiex_session_calendar"
    )
    assert (tmp_path / "state" / "events" / "latest.json").is_file()


def test_source_event_service_is_persistent_and_restarting() -> None:
    service = Path(
        "deploy/systemd/stockagent-tw-public-source-events.service.in"
    ).read_text(encoding="utf-8")
    assert "Type=notify" in service
    assert "NotifyAccess=main" in service
    assert "WatchdogSec=5min" in service
    assert "Restart=always" in service
    assert "OOMScoreAdjust=-250" in service
    assert "Nice=0" in service
    assert "CPUWeight=5000" in service
    assert "IOWeight=5000" in service
    assert "MemoryHigh=infinity" in service
    assert "MemoryMax=infinity" in service
    assert "MemorySwapMax=infinity" in service
    assert "TasksMax=infinity" in service
    assert "watch_tw_public_source_events" not in service
    assert "run_tw_public_source_event_monitor.sh" in service


def test_source_event_refresh_batches_prioritize_and_isolate_heavy_tables() -> None:
    pending = [
        "twse_api_opendata_t187ap31_l",
        "tpex_daily_ohlcv",
        "twse_day_trade_eligibility",
        "twse_api_opendata_t187ap02_l",
    ]
    assert source_events._bounded_refresh_names(pending, maximum=12) == [
        "twse_day_trade_eligibility"
    ]
    assert source_events._bounded_refresh_names(
        ["tpex_day_trade_eligibility", "twse_day_trade_eligibility"],
        maximum=12,
    ) == ["twse_day_trade_eligibility", "tpex_day_trade_eligibility"]
    assert source_events._bounded_refresh_names(
        [
            "twse_api_opendata_t187ap31_l",
            "twse_api_opendata_t187ap02_l",
            "twse_api_opendata_t187ap05_l",
        ],
        maximum=2,
    ) == [
        "twse_api_opendata_t187ap02_l",
        "twse_api_opendata_t187ap05_l",
    ]


def test_0830_acceptance_uses_bounded_timer_retries() -> None:
    service = (
        Path("deploy/systemd/stockagent-tw-public-0830-check.service.in")
        .read_text(encoding="utf-8")
    )
    timer = (
        Path("deploy/systemd/stockagent-tw-public-0830-check.timer.in")
        .read_text(encoding="utf-8")
    )
    assert "Restart=on-failure" in service
    assert "RestartSec=30s" in service
    assert "StartLimitIntervalSec=5min" in service
    assert "StartLimitBurst=2" in service
    assert "08:00:00 Asia/Taipei" in timer
    assert "08:15:00 Asia/Taipei" in timer
    assert "08:20:00 Asia/Taipei" in timer
    assert "08:24:00 Asia/Taipei" in timer
    assert "08:29:00 Asia/Taipei" in timer
    assert "09:15:00 Asia/Taipei" in timer
    assert "ExecStartPost" not in service
    assert "Nice=0" in service
    assert "CPUWeight=10000" in service
    assert "IOWeight=10000" in service
    assert "MemoryHigh=infinity" in service
    assert "MemoryMax=infinity" in service
    assert "OOMScoreAdjust=-250" in service
    assert "TasksMax=infinity" in service
    assert "Slice=system.slice" in service


def test_0830_derived_warmup_does_not_wait_for_same_session_eligibility() -> None:
    assert run_tw_public_0830_check._derived_refresh_blockers(
        [
            "eligibility:both exact-session venues are not covered",
            "eligibility:publication watcher receipt is not current",
        ]
    ) == []
    assert run_tw_public_0830_check._derived_refresh_blockers(
        [
            "eligibility:publication watcher receipt is not current",
            "publication:preopen publication is not current",
        ]
    ) == ["publication:preopen publication is not current"]


def test_0830_only_optional_work_defers_through_opening_window() -> None:
    check = run_tw_public_0830_check._defer_opening_bulk_step
    for step in (
        "refresh_corporate_action_reference",
        "build_official_symbol_panel",
        "build_public_feature_panel",
        "strict_model_safety_audit",
    ):
        assert not check(step, datetime(2026, 9, 22, 8, 39, tzinfo=TAIPEI))
        assert check(step, datetime(2026, 9, 22, 8, 40, tzinfo=TAIPEI))
        assert check(step, datetime(2026, 9, 22, 8, 45, tzinfo=TAIPEI))
        assert check(step, datetime(2026, 9, 22, 8, 50, tzinfo=TAIPEI))
        assert check(step, datetime(2026, 9, 22, 9, 4, tzinfo=TAIPEI))
        assert check(step, datetime(2026, 9, 22, 9, 5, tzinfo=TAIPEI))
        assert check(step, datetime(2026, 9, 22, 9, 9, 59, tzinfo=TAIPEI))
        assert not check(step, datetime(2026, 9, 22, 9, 10, tzinfo=TAIPEI))
        assert not check(step, datetime(2026, 9, 22, 8, 50, tzinfo=TAIPEI), required=True)
        assert not check(step, datetime(2026, 9, 22, 9, 0, tzinfo=TAIPEI), required=True)
    assert not check(
        "refresh_corporate_action_entitlements",
        datetime(2026, 9, 22, 9, 0, tzinfo=TAIPEI),
    )


def test_eligibility_timer_has_weekday_boot_and_opening_catchups() -> None:
    timer = Path(
        "deploy/systemd/stockagent-tw-day-trade-eligibility.timer.in"
    ).read_text(encoding="utf-8")

    for wall_time in (
        "22:29:55",
        "05:30:00",
        "07:30:00",
        "08:00:00",
        "08:50:00",
        "09:00:05",
        "09:15:00",
    ):
        assert f"Mon..Fri *-*-* {wall_time} Asia/Taipei" in timer
    assert "Persistent=true" in timer
    assert "RandomizedDelaySec=0" in timer


@pytest.mark.parametrize("transport", ["mis", "parallel"])
def test_final_preopen_gate_requires_public_model_and_executor_proofs(transport) -> None:
    observed = datetime(2026, 8, 17, 8, 59, tzinfo=TAIPEI)
    public = {
        "status": "ok",
        "started_at_taipei": "2026-08-17T08:20:00+08:00",
        "completed_at_taipei": "2026-08-17T08:40:00+08:00",
        "acceptance": {
            "subprocess_ok": True,
            "live_root_receipt_fresh": True,
            "live_root_status_ok": True,
            "live_root_verified": True,
            "coverage_complete": True,
            "same_session_eligibility": True,
            "runtime_materialization_required": False,
            "runtime_materialized_snapshot": False,
        },
    }
    model = {
        "run_id": "discord-process-1",
        "markets": {
            "tw_day_trade": {
                "status": "ready",
                "completed_at": "2026-08-17T08:50:00+08:00",
                "final_arm": {
                    "status": "ready",
                    "run_id": "discord-process-1",
                    "completed_at": "2026-08-17T08:55:00+08:00",
                    "panel_cache_epoch": 12,
                    "live_latency": {
                        "panel_cache_hit": True,
                        "checkpoint_cache_hit": True,
                        "model_cache_hit": True,
                        "alignment_cache_hit": True,
                    },
                    "opening_source_prewarm": {
                        "ready": True,
                        "run_id": "discord-process-1",
                        "source": "twse_tpex:mis",
                    },
                },
            }
        }
    }
    if transport == "parallel":
        model["markets"]["tw_day_trade"]["final_arm"]["opening_source_prewarm"].update({
            "source": "parallel_opening_sources",
            "proof": "responding_transport_not_opening_price_readiness",
            "providers": {"official_mis": {"state": "failed", "ready": False},
                          "finmind_snapshot": {"state": "complete", "ready": True}},
        })
    simulation = {
        "status": "ready",
        "session_date": "2026-08-17",
        "updated_at": "2026-08-17T08:55:01+08:00",
        "components": {
            "eligibility": {
                "status": "ready",
                "checked_at": "2026-08-17T08:30:00+08:00",
            },
            "shioaji_quote": {
                "status": "ready",
                "checked_at": "2026-08-17T08:55:01+08:00",
            },
        },
    }
    services = {
        "stockagent-discord-bot.service": "active",
        "stockagent-tw-day-trade-simulation.service": "active",
    }
    model_cache = {"run_id": "discord-process-1", "live_panel_cache_epoch": 12,
                   "updated_at": observed.isoformat()}
    ready = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=("tw_day_trade",),
        public_receipt=public,
        model_receipt=model,
        simulation_receipt=simulation,
        service_states=services,
        model_cache_receipt=model_cache,
    )
    assert ready["status"] == "ready"
    stale_cache = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=("tw_day_trade",), public_receipt=public, model_receipt=model,
        simulation_receipt=simulation, service_states=services,
        model_cache_receipt={**model_cache, "live_panel_cache_epoch": 13},
    )
    assert not stale_cache["model_final_arm"]["tw_day_trade"]["ready"]
    assert stale_cache["model_final_arm"]["tw_day_trade"]["observed_cache_epoch"] == 13
    simulation["components"]["shioaji_quote"]["status"] = "failed"
    failed = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=("tw_day_trade",),
        public_receipt=public,
        model_receipt=model,
        simulation_receipt=simulation,
        service_states=services,
        model_cache_receipt=model_cache,
    )
    assert failed["status"] == "failed"
    assert failed["ready"] is False


@pytest.mark.parametrize("change", ["missing_proof", "prices_not_transport", "empty", "running",
                                   "failed", "false_ready", "malformed_providers"])
def test_parallel_prewarm_requires_real_completed_transport_evidence(change) -> None:
    from stockagent.live.opening_readiness import opening_transport_proven

    receipt = {"ready": True, "source": "parallel_opening_sources",
               "proof": "responding_transport_not_opening_price_readiness",
               "providers": {"official_mis": {"state": "complete", "ready": True}}}
    if change == "missing_proof":
        receipt.pop("proof")
    elif change == "prices_not_transport":
        receipt["proof"] = "opening_prices_ready"
    elif change == "empty":
        receipt["providers"] = {}
    elif change == "running":
        receipt["providers"]["official_mis"]["state"] = "running"
    elif change == "failed":
        receipt["providers"]["official_mis"]["state"] = "failed"
    elif change == "false_ready":
        receipt["ready"] = False
    else:
        receipt["providers"] = ["official_mis"]
    assert opening_transport_proven(receipt) is False


def test_final_preopen_gate_rejects_legacy_materialized_snapshot_receipt() -> None:
    result = evaluate_readiness(
        observed=datetime(2026, 8, 17, 8, 59, tzinfo=TAIPEI),
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(),
        public_receipt={
            "status": "ok",
            "started_at_taipei": "2026-08-17T08:20:00+08:00",
            "acceptance": {
                "subprocess_ok": True,
                "snapshot_receipt_fresh": True,
                "snapshot_status_ok": True,
                "coverage_complete": True,
                "same_session_eligibility": True,
                "packed_release_verified": True,
            },
        },
        model_receipt={},
        simulation_receipt={},
        service_states={},
    )
    assert result["public_data"]["ready"] is False
    assert "08:30 public-data acceptance receipt is not ready" in result["failures"]


def test_final_preopen_gate_rejects_unapplied_public_source_event() -> None:
    observed = datetime(2026, 8, 17, 8, 59, tzinfo=TAIPEI)
    changed_name = next(iter(DEFAULT_DATASETS))
    event = {
        "status": "ok",
        "coverage_complete": True,
        "registered_dataset_count": len(DEFAULT_DATASETS),
        "monitored_dataset_count": len(DEFAULT_DATASETS),
        "observed_dataset_count": len(DEFAULT_DATASETS),
        "failed_probe_count": 0,
        "unapplied_event_count": 1,
        "updated_at_taipei": "2026-08-17T08:58:30+08:00",
        "registry": [{"dataset": name} for name in DEFAULT_DATASETS],
        "datasets": {name: {"observed_version": "v2" if name == changed_name else "v1",
                            "applied_version": "v1"} for name in DEFAULT_DATASETS},
    }
    result = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(),
        public_receipt={},
        model_receipt={},
        simulation_receipt={},
        service_states={
            "stockagent-discord-bot.service": "active",
            "stockagent-tw-day-trade-simulation.service": "active",
            "stockagent-tw-public-source-events.service": "active",
        },
        event_receipt=event,
    )
    assert result["source_event_monitor"]["ready"] is False
    assert f"{len(DEFAULT_DATASETS)}-dataset source-event monitor is not healthy" in result["failures"]

    event["blocking_unapplied_event_count"] = 0
    event["opening_apply_deferred"] = True
    event["opening_apply_deferred_count"] = 1
    event["opening_apply_deferred_datasets"] = [changed_name]
    event["opening_revision_frozen_at_taipei"] = "2026-08-17T08:26:30+08:00"
    event["opening_apply_deferred_until_taipei"] = "2026-08-17T09:05:00+08:00"
    deferred = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(),
        public_receipt={},
        model_receipt={},
        simulation_receipt={},
        service_states={
            "stockagent-discord-bot.service": "active",
            "stockagent-tw-day-trade-simulation.service": "active",
            "stockagent-tw-public-source-events.service": "active",
        },
        event_receipt=event,
    )
    assert deferred["source_event_monitor"]["ready"] is True
    assert deferred["source_event_monitor"]["unapplied_event_count"] == 1
    assert deferred["source_event_monitor"]["blocking_unapplied_event_count"] == 0

    event.pop("blocking_unapplied_event_count")
    event["unapplied_event_count"] = 0
    event["datasets"][changed_name]["applied_version"] = "v2"
    event.update(opening_apply_deferred=False, opening_apply_deferred_count=0,
                 opening_apply_deferred_datasets=[])
    healthy = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(),
        public_receipt={},
        model_receipt={},
        simulation_receipt={},
        service_states={
            "stockagent-discord-bot.service": "active",
            "stockagent-tw-day-trade-simulation.service": "active",
            "stockagent-tw-public-source-events.service": "active",
        },
        event_receipt=event,
    )
    assert healthy["source_event_monitor"]["ready"] is True


def test_final_preopen_gate_requires_durable_engine_and_exact_discord_revision() -> None:
    observed = datetime(2026, 8, 17, 8, 59, tzinfo=TAIPEI)
    market = "tw_day_trade"
    engine_status = {
        "updated_at": "2026-08-17T08:58:59+08:00",
        "health": "waiting",
        "simulation_only": True,
        "production_order_possible": False,
        "ledger_integrity": {"ready": True, "divergence_count": 0},
        "modes": {
            market: {
                "engine_status": "waiting_09_00_signal",
                "checkpoint_ready": True,
                "readiness_error": None,
            }
        },
    }
    engine_sync = {
        "published_at": "2026-08-17T08:58:59+08:00",
        "engine_run_id": "engine-run",
        "state_revision": 42,
        "simulation_only": True,
        "production_order_possible": False,
        "ledger_integrity_ready": True,
        "enabled_markets": [market],
    }
    discord_status = {
        "updated_at": "2026-08-17T08:58:59+08:00",
        "engine_run_id": "engine-run",
        "engine_state_revision": 42,
        "simulation_only": True,
        "production_order_possible": False,
        "discord_connected": True,
        "day_trade_markets": [market],
        "scheduled_day_trade_markets": [market],
    }

    result = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(market,),
        public_receipt={},
        model_receipt={},
        simulation_receipt={},
        service_states={},
        engine_status_receipt=engine_status,
        engine_sync_receipt=engine_sync,
        discord_status_receipt=discord_status,
    )
    assert result["engine_runtime"]["ready"] is True
    assert result["runtime_sync"]["ready"] is True

    discord_status["scheduled_day_trade_markets"] = []
    unscheduled = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(market,),
        public_receipt={},
        model_receipt={},
        simulation_receipt={},
        service_states={},
        engine_status_receipt=engine_status,
        engine_sync_receipt=engine_sync,
        discord_status_receipt=discord_status,
    )
    assert unscheduled["runtime_sync"]["ready"] is False
    discord_status["scheduled_day_trade_markets"] = [market]

    discord_status["engine_state_revision"] = 41
    failed = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(market,),
        public_receipt={},
        model_receipt={},
        simulation_receipt={},
        service_states={},
        engine_status_receipt=engine_status,
        engine_sync_receipt=engine_sync,
        discord_status_receipt=discord_status,
    )
    assert failed["runtime_sync"]["ready"] is False
    assert "paper engine/Discord revision is not synchronized" in failed["failures"]


def test_post_open_gate_requires_same_session_signal_commit_for_every_mode() -> None:
    observed = datetime(2026, 8, 17, 9, 0, 15, tzinfo=TAIPEI)
    market = "tw_day_trade"
    engine_sync = {
        "modes": {
            market: {
                "session_date": "2026-08-17",
                "signal_id": "signal-1",
                "signal_at": "2026-08-17T09:00:00.100+08:00",
                "entry_completed_at": "2026-08-17T09:00:02+08:00",
                "engine_status": "active",
                "checkpoint_ready": True,
                "entry_fill_policy": "causal_market_full_target_at_best_quote",
                "entry_price_offset_ticks": 0,
                "entry_requested_shares": 1_000,
                "entry_filled_shares": 1_000,
                "entry_unfilled_shares": 0,
                "pending_entry_shares": 0,
            }
        }
    }
    latency_rows = [{
        "market": market, "signal_id": "signal-1", "session_date": "2026-08-17",
        "result": "registered", "simulation_only": True,
        "measurement_boundary": "signal_input_to_simulation_ledger_persisted",
        "ledger_persisted_at": "2026-08-17T09:00:02.500000+08:00",
    }]
    result = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(market,),
        public_receipt={},
        model_receipt={},
        simulation_receipt={},
        service_states={},
        engine_sync_receipt=engine_sync,
        execution_latency_rows=latency_rows,
    )
    assert result["opening_execution"]["ready"] is False
    assert result["opening_execution"]["modes"][market]["commit_slo_met"] is False
    assert result["opening_execution"]["modes"][market]["entry_commit_delay_ms"] == 2500.0
    assert result["opening_ledger_slo_met"] is False
    assert result["opening_slo_met"] is None
    assert result["deadline_taipei"] == "2026-08-17T09:00:01+08:00"

    engine_sync["modes"][market]["entry_completed_at"] = "2026-08-17T09:00:00.800+08:00"
    on_time_row = {**latency_rows[0], "ledger_persisted_at": "2026-08-17T09:00:01+08:00"}
    on_time = evaluate_readiness(
        observed=observed, strict_after=datetime_time(8, 57), market_names=(market,),
        public_receipt={}, model_receipt={}, simulation_receipt={}, service_states={},
        engine_sync_receipt=engine_sync, execution_latency_rows=[on_time_row],
    )
    # Registration plus current quantities do not prove when targets filled.
    assert on_time["opening_execution"]["ready"] is False
    assert on_time["opening_ledger_slo_met"] is False
    assert on_time["opening_slo_met"] is None  # Browser paint is not measured here.
    progress_row = {
        "market": market, "signal_id": "signal-1", "session_date": "2026-08-17",
        "contract": "state_fsync_then_paper_target_progress_v1",
        "measurement_boundary": "paper_target_quantities_after_state_commit_not_broker_fill",
        "clock_basis": "engine_publication_clock_not_economic_event",
        "recorded_at": "2026-08-17T09:00:01+08:00", "state_revision": 1,
        "engine_run_id": "run-1", "simulation_only": True,
        "production_order_possible": False, "live_execution_eligible": True,
        "simulation_replay": False, "entry_fill_policy": "causal_market_full_target_at_best_quote",
        "entry_requested_shares": 1000, "entry_filled_shares": 1000,
        "entry_unfilled_shares": 0, "pending_entry_shares": 0,
        "pending_entry_source_count": 0, "unsized_entry_target_count": 0,
        "signal_registration_committed": True, "entry_fill_outcome": "filled",
        "signal_reason_counts": {},
    }

    def with_progress(row):
        return evaluate_readiness(
            observed=observed, strict_after=datetime_time(8, 57), market_names=(market,),
            public_receipt={}, model_receipt={}, simulation_receipt={}, service_states={},
            engine_sync_receipt=engine_sync, execution_latency_rows=[on_time_row],
            execution_progress_rows=[row],
        )

    proven = with_progress(progress_row)
    assert proven["opening_execution"]["ready"] is True
    assert proven["opening_ledger_slo_met"] is True
    assert proven["opening_execution"]["modes"][market]["target_progress_delay_ms"] == 1000.0
    assert proven["opening_slo_met"] is None
    for changes in (
        {"signal_id": "other"}, {"simulation_replay": True},
        {"recorded_at": "2026-08-17T09:00:00.900"},
        {"recorded_at": "2026-08-17T09:00:01.001+08:00"},
        {"pending_entry_source_count": 1}, {"state_revision": True},
        {"entry_fill_policy": "official_open_replay"},
        {"signal_reason_counts": 1}, {"signal_reason_counts": {1: 1}},
    ):
        assert not with_progress({**progress_row, **changes})["opening_execution"]["ready"]
    engine_sync["modes"][market]["entry_filled_shares"] = 500
    engine_sync["modes"][market]["entry_unfilled_shares"] = 500
    partial = evaluate_readiness(
        observed=observed, strict_after=datetime_time(8, 57), market_names=(market,),
        public_receipt={}, model_receipt={}, simulation_receipt={}, service_states={},
        engine_sync_receipt=engine_sync, execution_latency_rows=[on_time_row],
    )
    assert partial["opening_execution"]["modes"][market]["entry_execution_complete"]
    assert not partial["opening_execution"]["modes"][market]["all_requested_shares_filled"]
    assert not partial["opening_execution"]["ready"]
    # A truly cash-only signal is distinct from a rejected or unsized order.
    engine_sync["modes"][market]["entry_requested_shares"] = 0
    engine_sync["modes"][market]["entry_filled_shares"] = 0
    engine_sync["modes"][market]["entry_unfilled_shares"] = 0
    no_order = {**progress_row, "entry_requested_shares": 0, "entry_filled_shares": 0,
                "entry_fill_outcome": "no_order"}
    assert with_progress(no_order)["opening_execution"]["ready"]
    assert not with_progress({**no_order, "unsized_entry_target_count": 1})["opening_execution"]["ready"]
    engine_sync["modes"][market]["entry_requested_shares"] = 1000
    engine_sync["modes"][market]["entry_filled_shares"] = 1000
    engine_sync["modes"][market]["entry_unfilled_shares"] = 0

    unknown_commit = evaluate_readiness(
        observed=observed, strict_after=datetime_time(8, 57), market_names=(market,),
        public_receipt={}, model_receipt={}, simulation_receipt={}, service_states={},
        engine_sync_receipt=engine_sync,
    )
    assert unknown_commit["opening_execution"]["operational_ready"] is True
    assert unknown_commit["opening_execution"]["ready"] is False
    assert unknown_commit["opening_execution"]["modes"][market]["entry_commit_delay_ms"] is None

    engine_sync["modes"][market]["entry_completed_at"] = None
    failed = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(market,),
        public_receipt={},
        model_receipt={},
        simulation_receipt={},
        service_states={},
        engine_sync_receipt=engine_sync,
        execution_latency_rows=latency_rows,
    )
    assert failed["opening_execution"]["ready"] is False
    assert (
        "09:00 live signals and full causal paper targets were not durably complete for every mode within 1 second(s)"
        in failed["failures"]
    )

    engine_sync["modes"][market]["entry_completed_at"] = (
        "2026-08-17T09:00:16+08:00"
    )
    latency_rows[0]["ledger_persisted_at"] = "2026-08-17T09:00:16.125000+08:00"
    late = evaluate_readiness(
        observed=observed,
        strict_after=datetime(2026, 8, 17, 8, 57, tzinfo=TAIPEI).time(),
        market_names=(market,),
        public_receipt={},
        model_receipt={},
        simulation_receipt={},
        service_states={},
        engine_sync_receipt=engine_sync,
        execution_latency_rows=latency_rows,
    )
    assert late["opening_execution"]["ready"] is False
    assert late["opening_execution"]["modes"][market]["commit_slo_met"] is False
    assert late["opening_execution"]["operational_ready"] is True


def test_post_open_gate_keeps_fractional_commit_overrun_and_replay_delay():
    from scripts.check_tw_day_trade_preopen_readiness import _execution_commit_times

    market = "tw_day_trade"
    mode = {"session_date": "2026-08-17", "signal_id": "signal-1",
            "signal_at": "2026-08-17T09:00:14+08:00",
            "entry_completed_at": "2026-08-17T09:00:14+08:00",
            "engine_status": "active", "checkpoint_ready": True,
            "entry_fill_policy": "causal_market_full_target_at_best_quote",
            "entry_price_offset_ticks": 0, "entry_requested_shares": 1000,
            "entry_filled_shares": 1000, "entry_unfilled_shares": 0,
            "pending_entry_shares": 0}
    record = {"market": market, "signal_id": "signal-1", "session_date": "2026-08-17",
              "result": "registered", "simulation_only": True,
              "measurement_boundary": "signal_input_to_simulation_ledger_persisted",
              "ledger_persisted_at": "2026-08-17T09:00:15.001000+08:00"}

    def evaluate(rows):
        return evaluate_readiness(
            observed=datetime(2026, 8, 17, 9, 10, tzinfo=TAIPEI),
            strict_after=datetime_time(8, 57), market_names=(market,),
            public_receipt={}, model_receipt={}, simulation_receipt={}, service_states={},
            engine_sync_receipt={"modes": {market: mode}}, execution_latency_rows=rows,
            opening_commit_slo_seconds=15.0,
        )["opening_execution"]["modes"][market]

    late = evaluate([record])
    assert late["entry_commit_delay_ms"] == 15001.0
    assert late["commit_slo_met"] is False
    assert late["same_session_commit_present"] is True
    at_boundary = evaluate([{**record, "ledger_persisted_at": "2026-08-17T09:00:15+08:00"}])
    assert at_boundary["commit_slo_met"] is True

    mode["entry_completed_at"] = "2026-08-17T09:01:00+08:00"
    replay = evaluate([{**record, "ledger_persisted_at": "2026-08-17T09:04:52.500000+08:00"}])
    assert replay["entry_commit_delay_ms"] == 292500.0
    assert replay["commit_slo_met"] is False
    assert replay["entry_ledger_persisted_at"] == "2026-08-17T09:04:52.500000+08:00"
    for changes in ({"signal_id": "other"}, {"session_date": "2026-08-16"},
                    {"result": "duplicate"}, {"simulation_only": False},
                    {"ledger_persisted_at": "invalid"},
                    {"ledger_persisted_at": "2026-08-16T09:00:02+08:00"}):
        assert evaluate([{**record, **changes}])["entry_commit_delay_ms"] is None
    repeated = [{**record, "ledger_persisted_at": "2026-08-17T09:05:00+08:00"},
                {**record, "ledger_persisted_at": "2026-08-17T09:04:00+08:00"}]
    assert _execution_commit_times(repeated, "2026-08-17")[(market, "signal-1")].minute == 4


def test_final_preopen_gate_timer_checks_until_085930() -> None:
    timer = Path(
        "deploy/systemd/stockagent-tw-day-trade-preopen-gate.timer.in"
    ).read_text(encoding="utf-8")
    assert "08:50:00 Asia/Taipei" in timer
    assert "08:56:00 Asia/Taipei" in timer
    assert "08:58:00 Asia/Taipei" in timer
    assert "08:59:30 Asia/Taipei" in timer
    assert "09:00:15 Asia/Taipei" in timer
    assert "09:00:30 Asia/Taipei" in timer
    assert "09:01:00 Asia/Taipei" in timer
    assert "09:01:15 Asia/Taipei" in timer
    assert "09:02:00 Asia/Taipei" in timer
    assert "09:03:00 Asia/Taipei" in timer
    assert "09:05:00 Asia/Taipei" in timer
    assert "09:10:00 Asia/Taipei" in timer
    assert "09:15:00 Asia/Taipei" in timer
    assert "RandomizedDelaySec=0" in timer


def test_day_trade_critical_services_have_fast_restart_and_watchdogs() -> None:
    for name in (
        "stockagent-discord-bot.service.in",
        "stockagent-tw-day-trade-simulation.service.in",
    ):
        service = (Path("deploy/systemd") / name).read_text(encoding="utf-8")
        assert "Type=notify" in service
        assert "NotifyAccess=all" in service
        assert "RestartSec=1s" in service
        assert "StartLimitBurst=20" in service

    discord = Path(
        "deploy/systemd/stockagent-discord-bot.service.in"
    ).read_text(encoding="utf-8")
    assert "WatchdogSec=90s" in discord

    executor = Path(
        "deploy/systemd/stockagent-tw-day-trade-simulation.service.in"
    ).read_text(encoding="utf-8")
    assert "Restart=always" in executor
    # The outer watchdog must exceed one bounded Shioaji historical Tick call
    # (30s); opening latency is guarded independently inside the process.
    assert "WatchdogSec=90s" in executor
    assert "Nice=-5" in executor


def test_eligibility_watcher_retries_delayed_official_publication() -> None:
    service = (
        Path("deploy/systemd/stockagent-tw-day-trade-eligibility.service.in")
        .read_text(encoding="utf-8")
    )
    assert "Restart=on-failure" in service
    assert "RestartSec=30s" in service
    assert "StartLimitIntervalSec=10min" in service
    assert "StartLimitBurst=3" in service
    assert "Nice=0" in service
    assert "CPUWeight=10000" in service
    assert "IOWeight=10000" in service


def test_service_wrappers_exec_resolved_python_not_shell_function() -> None:
    for name in (
        "run_tw_day_trade_eligibility_watcher.sh",
        "run_tw_public_publication_sweep.sh",
        "run_tw_public_0830_check.sh",
        "run_tw_public_source_event_monitor.sh",
    ):
        body = (Path("scripts") / name).read_text(encoding="utf-8")
        assert 'python_bin="$(resolve_fintech_python)"' in body
        assert "exec run_fintech_python" not in body
