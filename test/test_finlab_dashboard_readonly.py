"""Monitoring does not need the collector's imports, credentials or SDK."""
import builtins
from datetime import datetime, timezone

import pytest

from stockagent.live.finlab_dashboard import build_finlab_public_status
from stockagent.data.finlab_quota_policy import opening_workload_policy


def test_dashboard_does_not_import_or_start_acquisition_workers(tmp_path, monkeypatch):
    original = builtins.__import__
    def guarded(name, *args, **kwargs):
        if name in {"scripts.finlab_workload", "scripts.download_finlab_history", "scripts.check_acquisition_capacity", "finlab"}:
            pytest.fail(f"read-only dashboard imported acquisition worker: {name}")
        return original(name, *args, **kwargs)
    monkeypatch.setattr(builtins, "__import__", guarded)
    result = build_finlab_public_status(tmp_path, staged_root=tmp_path/"stage")
    assert result["read_only"] is True
    assert result["production_control_possible"] is False


@pytest.mark.parametrize("clock", ["00:07:29","00:07:30","00:30:00","01:09:59","01:10:00"])
def test_account_schedule_has_no_artificial_opening_delay(tmp_path, clock):
    instant = datetime.fromisoformat("2026-11-13T"+clock+"+00:00")
    assert opening_workload_policy(tmp_path)(instant) == instant
