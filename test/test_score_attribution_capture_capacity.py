"""The score writer owns this vault; publishing a signal never admits a disk write."""

from dataclasses import dataclass
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pytest

from stockagent.data_sync import cache_capacity
from stockagent.live import score_attribution_capture as capture
from stockagent.live import score_attribution_store as store
from stockagent.live.public_dashboards import public_paper_signal_key
from stockagent.live.signal_engine import _checkpoint_cache_key


@dataclass(frozen=True)
class _Config:
    example: bool = True


def _original(folder):
    root = store.attribution_root(folder)
    published = folder / "published"
    published.mkdir()
    checkpoint = folder / "opaque-checkpoint"
    checkpoint.write_bytes(b"fixture; no model is loaded")
    day, market, sid = "2026-11-25", "tw_day_trade_capture_test", "test-only"
    key = public_paper_signal_key({"market": market, "session_date": day, "signal_id": sid})
    identity = {"contract": store.CAPTURE_CONTRACT, "day": day, "market": market, "key": key,
                "signal_id": sid, "score_field": "score_logits", "published_opening_artifact": None}
    store.write_private_json(published / "execution_weights.json",
                             {"rows": [{"symbol": "2330", "score": 0.25}]})
    window = np.asarray([[[0.25, 0.5]]], dtype=np.float32)
    window.setflags(write=False)
    return capture._Capture(root, store.revision_directory(root, market, day, key), published,
        identity, window, np.ones(1, dtype=bool), ("2330",), ("first", "second"),
        (day,), [{"path": "fixture.py", "sha256": "e" * 64}], _Config(),
        checkpoint, _checkpoint_cache_key(checkpoint))


def _assert_readback(record):
    header = store.read_object(record.directory / "capture.json", 8192)
    original = store.read_object(record.directory / "input.json", store.INPUT_LIMIT)
    assert header["status"] == "captured" and header["receipt_id"] == original["receipt_id"]
    base = original["window"]["base"]
    stored = np.load(record.root / "input_bases" / (base["sha256"] + ".npy"), allow_pickle=False)
    assert base["bytes"] == record.window.nbytes
    np.testing.assert_array_equal(stored, record.window)
    assert capture._array_digest(stored) == base["sha256"]


def test_default_admission_only_on_new_immutable_base(tmp_path, monkeypatch):
    record = _original(tmp_path)
    calls = []

    def owner(root, *, maximum_growth_bytes):
        calls.append((root, maximum_growth_bytes))
        return {"state": "admitted"}

    monkeypatch.setattr(cache_capacity, "acquisition_dispatch_status", owner)
    capture.persist_capture(record)
    _assert_readback(record)
    assert calls == [(record.root, record.window.nbytes + 64 * 1024**2)]
    capture.persist_capture(record)
    second = record.window.copy()
    second.setflags(write=False)
    capture._archive_base(record.root, second, admit=capture._admit_vault_growth)
    assert len(calls) == 1


@pytest.mark.parametrize("reply,reason", [
    ({"state": "not_enrolled"}, "not_enrolled"),
    ({"state": "deferred", "reason": "physical_backing_reserve"}, "physical_backing_reserve"),
    ({"state": "deferred", "reason": "private-untrusted-detail"}, "capacity_deferred"),
    (ModuleNotFoundError("private-untrusted-detail"), "dependency_unavailable"),
    (ValueError("private-untrusted-detail"), "capacity_probe_failed"),
])
def test_deferred_or_broken_owner_records_private_failure_never_original(tmp_path, monkeypatch, reply, reason):
    record = _original(tmp_path)

    def owner(*_args, **_kwargs):
        if isinstance(reply, BaseException):
            raise reply
        return reply

    monkeypatch.setattr(cache_capacity, "acquisition_dispatch_status", owner)
    with pytest.raises((OSError, ImportError)):
        capture.persist_capture(record)
    header = store.read_object(record.directory / "capture.json", 8192)
    assert (header["status"], header["failure_stage"], header["failure_reason"]) == (
        "waiting_original_files", "archive_window", reason)
    assert header["key"] == record.identity["key"] and header["error_type"]
    assert "receipt_id" not in header and "private-untrusted-detail" not in str(header)
    assert not (record.directory / "input.json").exists()
    assert not list((record.root / "input_bases").iterdir())
    assert store.read_score_attribution(record.root, market=header["market"], day=header["day"],
        key=header["key"], symbol="2330", score=0.25, allowed=True, detail=True) == {
            "status": "waiting_original_files" if reason == "dependency_unavailable" else "capture_capacity_deferred"}

    # Only a still-available original submitted again may replace the failure.
    capture.persist_capture(record, admit=lambda *_: {"state": "admitted"})
    _assert_readback(record)


def test_written_payload_is_not_a_committed_original_if_header_fails(tmp_path, monkeypatch):
    record = _original(tmp_path)
    write = capture.write_private_json

    def fail_commit(path, body):
        if path.name == "capture.json" and body.get("status") == "captured":
            raise OSError("fixture commit failed")
        write(path, body)

    monkeypatch.setattr(capture, "write_private_json", fail_commit)
    with pytest.raises(OSError, match="fixture commit failed"):
        capture.persist_capture(record, admit=lambda *_: {"state": "admitted"})
    assert (record.directory / "input.json").is_file()
    header = store.read_object(record.directory / "capture.json", 8192)
    assert (header["status"], header["failure_stage"]) == ("waiting_original_files", "commit_receipt")
    assert "receipt_id" not in header
    assert store.read_score_attribution(record.root, market=header["market"], day=header["day"],
        key=header["key"], symbol="2330", score=0.25, allowed=True, detail=True) == {
            "status": "waiting_original_files"}

    from stockagent.live.score_capture_recovery import recover_capture_header
    monkeypatch.setattr(capture, "write_private_json", write)
    assert recover_capture_header(record.root, record.directory, older_than_ns=2**63-1)
    _assert_readback(record)
    assert not recover_capture_header(record.root, record.directory, older_than_ns=2**63-1)


def test_capacity_defer_does_not_drop_same_original_or_block_other_versions(tmp_path, monkeypatch):
    from dataclasses import replace
    from datetime import datetime
    from queue import Empty, Queue
    from threading import BoundedSemaphore

    first = _original(tmp_path)
    second = replace(first, identity={**first.identity, "key": "b" * 32})
    now = [0.]

    class TestQueue(Queue):
        def get(self, block=True, timeout=None):
            try:
                return super().get(block=False)
            except Empty:
                if now[0] >= 5.:
                    raise StopIteration
                now[0] += timeout
                raise

    q = TestQueue(maxsize=2)
    permits = BoundedSemaphore(2)
    for item in (first, second):
        assert permits.acquire(False) and capture._reserve_window(item.window)
        q.put_nowait(item)
    calls = []

    def persist(item):
        calls.append(item)
        if len(calls) == 1:
            raise capture._VaultGrowthDenied({"state":"deferred", "reason":"physical_backing_reserve"})

    monkeypatch.setattr(capture,"_QUEUE",q)
    monkeypatch.setattr(capture,"_PENDING",permits)
    monkeypatch.setattr(capture,"persist_capture",persist)
    with pytest.raises(StopIteration):
        capture._writer(clock=lambda:now[0],wall=lambda:datetime.fromisoformat("2026-11-25T15:00:00+08:00"))
    assert [id(x) for x in calls] == [id(first),id(second),id(first)]
    assert capture.drain_score_captures(0.) and not capture._PINNED.get(id(first.window))
    assert permits.acquire(False) and permits.acquire(False) and not permits.acquire(False)


@pytest.mark.skipif(os.getenv("STOCKAGENT_TEST_NATIVE_ATTRIBUTION_CAPACITY") != "1",
                    reason="requires the enrolled physical backing volume")
def test_native_capacity_owner_persists_small_original_on_service_filesystem():
    # /tmp may be tmpfs: use the service's physical filesystem, but never its
    # live vault. No model, provider, signal publisher or live ledger is used.
    repo = Path(__file__).resolve().parents[1]
    with TemporaryDirectory(dir=repo / "artifacts/operations", prefix="score-capacity-test-") as folder:
        assert Path(folder).stat().st_dev == store.attribution_root(repo).stat().st_dev
        record = _original(Path(folder))
        capture.persist_capture(record)
        _assert_readback(record)
