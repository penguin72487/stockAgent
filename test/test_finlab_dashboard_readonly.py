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


@pytest.mark.parametrize("session,clock,expected", [
    (True, "00:07:29", "00:07:29"), (True, "00:07:30", "01:10:00"),
    (True, "01:09:59", "01:10:00"), (True, "01:10:00", "01:10:00"),
    (False, "00:30:00", "00:30:00"),
])
def test_shared_opening_runway_preserves_original_boundaries(tmp_path, monkeypatch, session, clock, expected):
    from scripts import check_outside_tw_opening_resource_window as opening
    monkeypatch.setattr(opening, "evaluate", lambda *_args, **_kwargs: {"stock_session":session})
    shift = opening_workload_policy(tmp_path)
    instant = datetime.fromisoformat("2026-11-13T"+clock+"+00:00")
    assert shift(instant) == datetime.fromisoformat("2026-11-13T"+expected+"+00:00")
