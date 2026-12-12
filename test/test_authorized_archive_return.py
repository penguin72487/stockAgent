from datetime import datetime, timedelta
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from scripts import run_authorized_archive_return as job


def test_return_admission_only_one_taipei_day(tmp_path, monkeypatch):
    day = datetime(2026, 11, 19, 23, 59, 59, tzinfo=job.TAIPEI)
    path = tmp_path / "window.json"
    control = {
        "contract": job.CONTRACT,
        "scope": "registered_E_to_D_only",
        "taipei_date": "2026-11-19",
        "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
    }
    path.write_text(json.dumps(control))
    path.chmod(0o600)
    actual = os.fstat

    def root_owned(fd):
        s = actual(fd)
        return SimpleNamespace(
            st_mode=s.st_mode, st_uid=0, st_nlink=s.st_nlink, st_size=s.st_size
        )

    monkeypatch.setattr(job.os, "fstat", root_owned)
    assert job.active(path, now=day)
    assert not job.active(path, now=day + timedelta(seconds=1))
    path.chmod(0o644)
    assert not job.active(path, now=day)
    path.chmod(0o600)
    for field, bad in (("scope", "all"), ("boot_id", "other")):
        path.write_text(json.dumps({**control, field: bad}))
        assert not job.active(path, now=day)
    path.write_text(json.dumps(control))
    symlink = tmp_path / "redirect"
    symlink.symlink_to(path)
    assert not job.active(symlink, now=day)


def test_window_only_calls_registered_return_owner(monkeypatch):
    calls = []
    monkeypatch.setattr(job, "active", lambda: True)
    monkeypatch.setattr(job.placement, "load_policy", lambda: {"cold_residency": "D"})

    def drain(*, apply, guard, max_objects):
        guard()
        calls.append((apply, max_objects))
        return {"state": "cold_resident"}

    monkeypatch.setattr(job.returns, "run_if_needed", drain)
    job.main("run")
    assert calls == [(True, 64)]


@pytest.mark.parametrize("mode", ["condition", "run"])
def test_expired_window_dispatches_original_service_command(monkeypatch, mode):
    monkeypatch.setattr(job, "active", lambda: False)

    class Dispatched(Exception):
        pass

    def execute(program, arguments):
        assert program == job.sys.executable
        assert arguments == [program, *job.ORDINARY[mode]]
        raise Dispatched

    monkeypatch.setattr(job.os, "execv", execute)
    with pytest.raises(Dispatched):
        job.main(mode)


def test_dated_return_yields_to_original_owner_lock(monkeypatch):
    monkeypatch.setattr(job, "active", lambda: True)
    monkeypatch.setattr(job.placement, "load_policy", lambda: {"cold_residency": "D"})

    def busy(**_):
        raise job.PackedPublicationBusy("existing owner")

    monkeypatch.setattr(job.returns, "run_if_needed", busy)
    assert job.main("run") == 75
