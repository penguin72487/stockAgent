"""Diagnostic profiling cannot alter or escape an isolated native paper book."""

from dataclasses import dataclass
from datetime import datetime, timezone

import pytest

from scripts import probe_native_opening_paper_worker as worker


def test_private_profile_path_is_new_and_confined(tmp_path):
    root = tmp_path / "private"
    root.mkdir()
    accepted = root / "entry-profiles" / "mode.pstats"
    assert worker._private_profile_path(str(accepted), root) == accepted
    assert worker._private_profile_path(None, root) is None
    for value in (tmp_path / "outside.pstats", root / "bad.json"):
        with pytest.raises(ValueError, match="private pstats"):
            worker._private_profile_path(str(value), root)
    (root / "redirect").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ValueError, match="private pstats"):
        worker._private_profile_path(str(root / "redirect" / "escaped.pstats"), root)
    existing = root / "already.pstats"
    existing.write_bytes(b"keep")
    with pytest.raises(ValueError, match="private pstats"):
        worker._private_profile_path(str(existing), root)
    assert existing.read_bytes() == b"keep"


def test_native_register_passes_opt_in_profile_without_changing_result(monkeypatch, tmp_path):
    @dataclass
    class Spec:
        market: str = "paper"

    calls = []
    started = 42.0
    monkeypatch.setattr(worker.time, "perf_counter", lambda: 42.25)
    monkeypatch.setattr(worker, "request", lambda _socket, payload: (
        calls.append(payload) or {"native_worker_completed_monotonic": 42.2,
                                  "entry_fill_outcome": "partial"}))
    profile = tmp_path / "paper.pstats"
    result, native_ms, ipc_ms = worker.register(tmp_path / "probe.sock", started=started,
        spec=Spec(), summary={"signal_id": "sample"}, weights_rows=[],
        observed=datetime(2026, 11, 13, 9, 0, tzinfo=timezone.utc), profile_path=profile)
    assert result == {"entry_fill_outcome": "partial"}
    assert round(native_ms) == 200 and round(ipc_ms) == 250
    assert calls[0]["profile_path"] == str(profile)
    assert calls[0]["spec"] == {"market": "paper"}
