from contextlib import contextmanager
import hashlib
import os
from pathlib import Path

import pytest

from scripts import promote_tw_day_trade_replay as promoter
from stockagent.live import paper_validation_hash as hashes


@pytest.fixture
def tracked(monkeypatch):
    original = hashes.open_paper_journal
    calls = []
    @contextmanager
    def reader(path):
        calls.append(Path(path))
        with original(path) as stream:
            yield stream
    monkeypatch.setattr(hashes, "open_paper_journal", reader)
    return calls


def test_scoped_full_and_registered_prefixes_use_one_exact_byte_pass(tmp_path, tracked):
    path = tmp_path / "signals.jsonl"
    payload = b"ledger-record\n" * 200_000
    path.write_bytes(payload)
    limits = (0, 7, 1024**2 - 1, len(payload))
    with hashes.validation_hash_scope():
        for count in limits:
            hashes.register_validation_prefix(path, count)
        assert hashes.paper_input_sha256(path) == hashlib.sha256(payload).hexdigest()
        for count in limits:
            assert hashes.paper_input_sha256(path, count) == hashlib.sha256(payload[:count]).hexdigest()
        assert hashes.paper_input_sha256(path) == hashlib.sha256(payload).hexdigest()
        assert tracked == [path]
        assert hashes.paper_input_sha256(path, 17, offset=5) == hashlib.sha256(payload[5:22]).hexdigest()
        assert tracked == [path, path]
    hashes.paper_input_sha256(path)
    assert tracked == [path, path, path]


@pytest.mark.parametrize("change", ["same_size_restored_mtime", "replace", "append"])
def test_current_generation_is_checked_before_every_reuse(tmp_path, tracked, change):
    path = tmp_path / "signals.jsonl"
    path.write_bytes(b"original")
    with hashes.validation_hash_scope():
        hashes.paper_input_sha256(path)
        before = path.stat()
        payload = b"modified" if change != "append" else b"original-added"
        if change == "replace":
            other = tmp_path / "replacement"
            other.write_bytes(payload)
            other.replace(path)
        else:
            path.write_bytes(payload)
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        assert hashes.paper_input_sha256(path) == hashlib.sha256(payload).hexdigest()
        assert len(tracked) == 2


def test_managed_journal_enrollment_never_reuses_ordinary_file_digest(tmp_path, tracked, monkeypatch):
    path = tmp_path / "signals.jsonl"
    path.write_bytes(b"legacy")
    enrolled = False
    monkeypatch.setattr(hashes, "managed", lambda _path: enrolled)
    with hashes.validation_hash_scope():
        hashes.paper_input_sha256(path)
        enrolled = True
        hashes.paper_input_sha256(path)
        hashes.paper_input_sha256(path)
    assert tracked == [path, path, path]


def test_real_managed_journal_always_uses_verified_canonical_reader(tmp_path, tracked):
    from stockagent.live import paper_journal as journal
    path = tmp_path / "signals.jsonl"
    payload = b'{"session_date":"2026-11-10","quantity":1000}\n'
    path.write_bytes(payload)
    journal.publish_snapshot(path, operation="seed")
    assert journal.managed(path)
    with hashes.validation_hash_scope():
        assert hashes.paper_input_sha256(path) == hashlib.sha256(payload).hexdigest()
        appended = b'{"session_date":"2026-11-10","quantity":2000}\n'
        journal.append_paper_journal(path, appended)
        assert hashes.paper_input_sha256(path) == hashlib.sha256(payload + appended).hexdigest()
    assert tracked == [path, path]


def test_mutation_during_a_read_fails_closed_and_does_not_publish_a_digest(tmp_path, monkeypatch):
    path = tmp_path / "signals.jsonl"
    path.write_bytes(b"initial")
    original = hashes.open_paper_journal
    @contextmanager
    def changing_reader(target):
        with original(target) as stream:
            yield stream
        target.write_bytes(b"changed")
    monkeypatch.setattr(hashes, "open_paper_journal", changing_reader)
    with hashes.validation_hash_scope(), pytest.raises(RuntimeError, match="changed while hashing"):
        hashes.paper_input_sha256(path)


def test_registered_prefix_cannot_hide_truncation(tmp_path, tracked):
    path = tmp_path / "signals.jsonl"
    path.write_bytes(b"abc")
    with hashes.validation_hash_scope():
        hashes.register_validation_prefix(path, 5)
        hashes.paper_input_sha256(path)
        with pytest.raises(ValueError, match="truncated"):
            hashes.paper_input_sha256(path, 5)


@pytest.mark.parametrize("mutate", [False, True])
def test_promoter_rechecks_cutover_without_rehashing_unchanged_large_inputs(tmp_path, tracked, monkeypatch, mutate):
    live, candidate = tmp_path / "live", tmp_path / "candidate"
    live.mkdir()
    candidate.mkdir()
    (live / "original.txt").write_text("retained rollback")
    for name in ("state.json", "rebuild_receipt.json"):
        (candidate / name).write_text("{}")
    history = candidate / "signals.jsonl"
    history.write_bytes(b"original-history")
    before = history.stat()
    def accepted(root, **kwargs):
        return {"promotion_input_hashes": promoter._promotion_input_hashes(root),
            "state_sha256": promoter._sha256(root / "state.json"),
            "rebuild_receipt_sha256": promoter._sha256(root / "rebuild_receipt.json")}
    monkeypatch.setattr(promoter, "_validate_rebuild", accepted)
    monkeypatch.setattr(promoter, "_cutover_blockers", lambda *args, **kwargs: [])
    def cutover():
        if mutate:
            history.write_bytes(b"modified-history")
            os.utime(history, ns=(before.st_atime_ns, before.st_mtime_ns))
    argv = ["--live-dir", str(live), "--candidate-dir", str(candidate), "--expected-market", "m"]
    if mutate:
        with pytest.raises(RuntimeError, match="changed after validation"):
            promoter.main(argv=argv, before_exchange=cutover)
        assert (live / "original.txt").read_text() == "retained rollback"
        assert not (live / "promotion_receipt.json").exists()
    else:
        promoter.main(argv=argv, before_exchange=cutover)
        assert (live / "signals.jsonl").read_bytes() == b"original-history"
        assert (candidate / "original.txt").read_text() == "retained rollback"
        assert tracked.count(history) == 1


def test_invalid_candidate_never_reaches_writer_drain(tmp_path, monkeypatch):
    live, candidate = tmp_path / "live", tmp_path / "candidate"
    live.mkdir()
    candidate.mkdir()
    def reject(*args, **kwargs):
        raise RuntimeError("invalid independent candidate")
    monkeypatch.setattr(promoter, "_validate_rebuild", reject)
    called = []
    with pytest.raises(RuntimeError, match="invalid independent"):
        promoter.main(argv=["--live-dir", str(live), "--candidate-dir", str(candidate), "--expected-market", "m"],
            before_exchange=lambda: called.append(True))
    assert called == []
