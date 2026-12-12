from __future__ import annotations

import json
from pathlib import Path
import sys

import pytest

from scripts import refresh_tw_public_release_archives as refresh
from scripts.refresh_tw_public_release_archives import (
    ARCHIVES, _command, _money_recent_pages, _source_update_lock,
)


def test_recent_scan_requires_completed_full_archive(tmp_path: Path) -> None:
    state_path = tmp_path / "state" / "cbc_money_release_vintages.json"
    state_path.parent.mkdir()
    assert _money_recent_pages(tmp_path, full_index=False) == 0
    state_path.write_text(json.dumps({"status": "running", "complete": False}))
    assert _money_recent_pages(tmp_path, full_index=False) == 0
    state_path.write_text(json.dumps({"status": "complete", "complete": True}))
    # Bare green flags are not a recoverable full-index proof.
    assert _money_recent_pages(tmp_path, full_index=False) == 0
    state_path.write_text(json.dumps({
        "dataset": "cbc_money_release_vintages", "status": "complete", "complete": True,
        "saved_releases": 1, "registered_releases": 1,
        "parquet_sha256": "a" * 64, "listing_receipts": [{"page": 1}],
        "scan_scope": "full_index", "generated_at_utc": "2026-09-25T00:00:00+00:00",
    }))
    assert _money_recent_pages(tmp_path, full_index=False) == 2
    assert _money_recent_pages(tmp_path, full_index=True) == 0


def test_separate_hosts_are_rate_budgeted_independently(tmp_path: Path) -> None:
    dgbas = _command("dgbas_release_vintages", tmp_path, money_recent_pages=2)
    cbc_fx = _command("cbc_fx_reserve_release_vintages", tmp_path, money_recent_pages=2)
    cbc_money = _command("cbc_money_release_vintages", tmp_path, money_recent_pages=2)
    assert dgbas[dgbas.index("--request-interval") + 1] == "1.0"
    assert cbc_fx[cbc_fx.index("--request-interval") + 1] == "0.25"
    assert cbc_money[cbc_money.index("--recent-pages") + 1] == "2"


def test_refresh_respects_canonical_source_update_lock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    monkeypatch.setattr(refresh.subprocess, "run", lambda *_args, **_kwargs: None)
    root = tmp_path / "data_tw_public"
    root.mkdir()
    with _source_update_lock(root):
        with pytest.raises(RuntimeError, match="remained busy"):
            with _source_update_lock(root, wait_seconds=0.01):
                pass


def test_refresh_waits_for_transient_source_lock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    monkeypatch.setattr(refresh.subprocess, "run", lambda *_args, **_kwargs: None)
    original_flock = refresh.fcntl.flock
    attempts = 0

    def transient_busy(fd: int, operation: int) -> None:
        nonlocal attempts
        if operation & refresh.fcntl.LOCK_NB:
            attempts += 1
            if attempts <= 2:
                raise BlockingIOError("transient producer")
        original_flock(fd, operation)

    monkeypatch.setattr(refresh.fcntl, "flock", transient_busy)
    with _source_update_lock(tmp_path / "data_tw_public", wait_seconds=1):
        assert attempts == 3


def test_lock_timeout_retries_without_refreshing_sources(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    monkeypatch.setattr(sys, "argv", ["refresh", "--output-dir", str(tmp_path)])
    monkeypatch.setattr(refresh, "_refresh_strict", lambda *_args: pytest.fail("source called"))

    def busy(_root: Path):
        raise refresh.SourceUpdateLockBusy("source lock busy")

    monkeypatch.setattr(refresh, "_source_update_lock", busy)
    assert refresh.main() == 75


def test_refresh_rechecks_opening_guard_after_lock_and_releases_on_reject(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    def reject_guard(_command: list[str], **_kwargs: object) -> None:
        raise refresh.subprocess.CalledProcessError(1, "opening guard")

    monkeypatch.setattr(refresh.subprocess, "run", reject_guard)
    root = tmp_path / "data_tw_public"
    with pytest.raises(refresh.subprocess.CalledProcessError):
        with _source_update_lock(root, wait_seconds=0):
            pytest.fail("source writes must not start after guard rejection")

    with (tmp_path / ".locks" / "tw-public-refresh.lock").open("a+") as handle:
        refresh.fcntl.flock(
            handle.fileno(), refresh.fcntl.LOCK_EX | refresh.fcntl.LOCK_NB
        )
        refresh.fcntl.flock(handle.fileno(), refresh.fcntl.LOCK_UN)


def test_service_waits_inside_producer_before_running_archive() -> None:
    service = Path("deploy/systemd/stockagent-tw-public-release-archives.service.in").read_text(
        encoding="utf-8"
    )
    assert "ExecCondition=/usr/bin/flock -n" not in service
    assert "--minimum-runway-minutes 45" in service
    assert "refresh_tw_public_release_archives.py" in service
    assert "After=network-online.target time-sync.target local-fs.target stockagent-tw-public-official-catalogs.service" in service
    assert "RestartForceExitStatus=75" in service
    assert "SuccessExitStatus=75" in service
    assert "StartLimitIntervalSec=0" in service
    assert "ReadWritePaths=__REPO_ROOT__/artifacts /srv/stockagent-live/data_tw_public /srv/stockagent-live/.locks" in service


def test_archive_refresh_builds_research_after_last_mof_source(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    commands: list[list[str]] = []
    monkeypatch.setattr(
        refresh.subprocess, "run",
        lambda command, **_kwargs: commands.append(command),
    )
    refresh._refresh(tmp_path, {name: [name] for name in ARCHIVES})
    # The opening-window guard runs when each source acquires the writer.
    publications = [cmd for cmd in commands if len(cmd) > 1 and Path(cmd[1]).name != "run_outside_tw_opening_resource_window.sh"]
    assert [Path(command[1]).name for command in publications[-5:]] == [
        "download_tw_mof_release_archive.py",
        "build_tw_public_provisional_macro.py",
        "build_tw_public_research_features.py",
        "build_tw_public_research_taifex.py",
        "build_tw_public_research_all_features.py",
    ]


def test_strict_publication_releases_lease_before_research_and_rechecks_opening(monkeypatch, tmp_path):
    from contextlib import contextmanager

    trace = []

    @contextmanager
    def lease(root):
        assert root == tmp_path
        trace.append("admitted")
        try:
            yield
        finally:
            trace.append("released")

    monkeypatch.setattr(refresh, "_source_update_lock", lease)
    monkeypatch.setattr(refresh, "_refresh_strict", lambda *a: trace.append("strict"))
    monkeypatch.setattr(refresh, "_publish_research_features", lambda *a: trace.append("research-generation"))
    def source(cmd, **kw):
        assert trace[-1] == "admitted" and "--source-update-lock-held" in cmd
        trace.append(Path(cmd[1]).name)
    monkeypatch.setattr(refresh.subprocess,"run",source)
    refresh._refresh(tmp_path, {})
    stages = ["strict", "download_tw_mof_macro_release_dates.py", "download_tw_mof_trade_release_values.py",
              "download_tw_mof_release_archive.py", "research-generation"]
    assert trace == [step for stage in stages for step in ("admitted", stage, "released")]


@pytest.mark.parametrize("returncode", [75, 1])
def test_archive_cli_forwards_only_exact_capacity_deferral_to_existing_service_retry(monkeypatch, tmp_path, returncode):
    from contextlib import contextmanager

    trace = []

    @contextmanager
    def lease(_root):
        trace.append("locked")
        try:
            yield
        finally:
            trace.append("released")

    def run(command, **_kwargs):
        if Path(command[1]).name == "reconcile_tw_public_training_features.py":
            trace.append("reconcile")
            raise refresh.subprocess.CalledProcessError(returncode, command)

    monkeypatch.setattr(refresh, "_source_update_lock", lease)
    monkeypatch.setattr(refresh.subprocess, "run", run)
    monkeypatch.setattr(refresh, "_refresh_research", lambda *_: pytest.fail("no strict features accepted"))
    monkeypatch.setattr(refresh.sys, "argv", ["refresh", "--output-dir", str(tmp_path)])
    if returncode == 75:
        assert refresh.main() == 75
    else:
        with pytest.raises(refresh.subprocess.CalledProcessError) as error:
            refresh.main()
        assert error.value.returncode == 1
    assert trace == ["locked", "reconcile", "released"]


@pytest.mark.parametrize(('script', 'code', 'deferred'), [
    ('build_tw_public_research_features.py', 75, True),
    ('build_tw_public_research_features.py', 1, False),
    ('build_tw_public_research_taifex.py', 75, False),
])
def test_only_research_capacity_waits_for_regular_timer(monkeypatch, tmp_path, script, code, deferred):
    from contextlib import nullcontext
    monkeypatch.setattr(refresh, '_source_update_lock', lambda *_: nullcontext())
    monkeypatch.setattr(refresh, '_refresh_strict', lambda *_: 0)

    def blocked(_):
        raise refresh.subprocess.CalledProcessError(code, [refresh.sys.executable, str(refresh.REPO_ROOT/'scripts'/script)])

    monkeypatch.setattr(refresh, '_refresh_research', blocked)
    if deferred:
        assert refresh._refresh(tmp_path, {}) == refresh.RESEARCH_CAPACITY_WAIT == 76
    else:
        with pytest.raises(refresh.subprocess.CalledProcessError):
            refresh._refresh(tmp_path, {})
