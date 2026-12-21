from datetime import UTC, datetime
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from downloader.shioaji_us_history_access import ROOT, SCHEDULER, calendar_wakes, main


def check_denial(receipt):
    assert receipt["scheduler"] == SCHEDULER
    assert receipt["state"] == "deferred"
    assert receipt["reason"] == "production_route_not_authorized"
    assert receipt["market_data_response_verified"] is False
    assert receipt["provider_calls"] == 0
    assert receipt["next_eligible_timer_at_utc"] is None
    assert receipt["provenance"] == {
        "stage": "route_admission",
        "environment": None,
        "simulation": None,
        "login_attempted": False,
        "query_attempted": False,
    }
    assert datetime.fromisoformat(receipt["next_check_at_utc"]) > datetime.fromisoformat(
        receipt["observed_at_utc"]
    )


def test_no_admission_in_simulation_or_with_ambient_env(tmp_path, monkeypatch, capsys):
    # Synthetic markers exercise the historical ambient input names only.
    for key in ("SHIOAJI_API_KEY", "SHIOAJI_SECRET_KEY", "SHIOAJI_ENV_FILE", "SJ_PRODUCTION"):
        monkeypatch.setenv(key, "fixture-poison")
    history = tmp_path / "marketdata_access.json"
    history.write_bytes(b'{"state":"production_marketdata_permission_rejected"}\n')
    out = tmp_path / "data"
    lock = tmp_path / "login.lock"
    assert main(["--control-dir", str(tmp_path), "--env-file", str(tmp_path / "do-not-read"),
                 "--output-dir", str(out), "--lock", str(lock)]) == 75
    report = json.loads((tmp_path / "scheduler.json").read_text())
    check_denial(report)
    assert json.loads(capsys.readouterr().out) == report
    assert not out.exists() and not lock.exists()
    assert history.read_bytes() == b'{"state":"production_marketdata_permission_rejected"}\n'
    assert (tmp_path / "scheduler.json").stat().st_mode & 0o777 == 0o600


def test_calendar_matches_original_cross_midnight_and_extra_wake():
    def at(value):
        return datetime.fromisoformat(value).astimezone(UTC)
    assert calendar_wakes(at("2026-12-19T23:05:00+08:00"))[0].isoformat() == "2026-12-20T00:05:00+08:00"
    extra = calendar_wakes(at("2026-12-20T04:05:00+08:00"))
    assert extra[0].isoformat() == "2026-12-20T05:00:20+08:00"
    assert extra[1].isoformat() == "2026-12-20T05:05:00+08:00"
    with pytest.raises(ValueError, match="timezone-aware"):
        calendar_wakes(datetime(2026, 12, 20))


def test_native_exit_is_not_access_evidence(tmp_path):
    assert main(["--control-dir", str(tmp_path), "--native-exit", "139"]) == 0
    report = json.loads((tmp_path / "scheduler.json").read_text())
    assert (report["state"], report["reason"], report["signal"]) == ("failed", "native_process_signal", 11)
    assert report["provenance"] == {"stage": "process_exit"}
    assert "market_data_response_verified" not in report and "provider_calls" not in report


@pytest.mark.skipif(not shutil.which("strace"), reason="syscall evidence requires strace")
def test_native_wrapper_opens_no_fixture_store_or_network_socket(tmp_path):
    poison = tmp_path / "test-home"
    poison.mkdir()
    explicit = poison / "poison-explicit.env"
    explicit.write_text("SHIOAJI_API_KEY=fixture-poison\n")
    (poison / ".env").write_text("SHIOAJI_SECRET_KEY=fixture-poison\n")
    (poison / "sitecustomize.py").write_text("raise RuntimeError('fixture-poison')\n")
    trace = tmp_path / "trace"
    output = tmp_path / "report"
    run = subprocess.run(
        ["/usr/bin/strace", "-f", "-qq", "-e", "trace=openat,open,connect,socket", "-o", str(trace),
         "/usr/bin/bash", str(ROOT / "scripts/run_shioaji_us_history.sh"),
         "--control-dir", str(output), "--env-file", str(explicit)],
        cwd=poison,
        env={"PATH": os.defpath, "HOME": str(poison), "PYTHONPATH": str(poison),
             "SHIOAJI_ENV_FILE": str(explicit), "SHIOAJI_API_KEY": "fixture-poison",
             "SHIOAJI_SECRET_KEY": "fixture-poison", "SJ_PRODUCTION": "true"},
        capture_output=True, text=True, timeout=15,
    )
    assert run.returncode == 75, run.stderr
    check_denial(json.loads(run.stdout))
    events = trace.read_text()
    assert str(poison) not in events
    assert 'openat(AT_FDCWD, ".env"' not in events
    assert "socket(AF_INET" not in events and "sa_family=AF_INET" not in events
    # glibc can query the machine-local NSS cache; no other sockets allowed.
    assert all("AF_UNIX" in line for line in events.splitlines() if "socket(" in line)
    assert all("/nscd/socket" in line for line in events.splitlines() if "connect(" in line)
    assert "site-packages" not in events
    assert "fixture-poison" not in run.stdout + run.stderr
