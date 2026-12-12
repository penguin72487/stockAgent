"""Lossless journal representation, verified ancestry and fail-closed recovery."""
from datetime import timedelta
import hashlib
import io
import json
import os
from pathlib import Path
import shutil

import pytest

from stockagent.live import paper_journal as journal
from stockagent.live import tw_day_trade_simulation as simulation
from stockagent.live import tw_day_trade_dashboard as dashboard
from stockagent.live.tw_day_trade_service_sync import (
    PaperReadChanged, committed_paper_read_guard, committed_paper_history_read_guard, paper_journal_generations,
)
from test_paper_mode_snapshot import CLOCK, state
from paper_journal_fixtures import seed


@pytest.mark.parametrize("raw", [b"", b"\r\n", b'{"value":-0.0}\r\n[1,2]\nnull', "台積電\n".encode()])
def test_lossless_seekable_bytes_and_text(tmp_path, raw):
    path, pointer = seed(tmp_path, raw)
    with journal.open_paper_journal(path) as stream:
        assert stream.read() == raw
        assert journal.snapshot_of(stream).head == pointer["head"]
        assert os.fstat(stream.fileno()).st_size == len(raw)
        stream.seek(0)
        assert stream.read(3) == raw[:3]
        stream.seek(0, io.SEEK_END)
        assert stream.read() == b""
        if raw:
            stream.seek(-1, io.SEEK_END)
            assert stream.read() == raw[-1:]
        with pytest.raises(ValueError):
            stream.seek(-1)
    with journal.open_paper_journal(path, "r", encoding="utf-8", newline="") as stream:
        assert stream.read() == raw.decode()
        assert journal.snapshot_of(stream).head == pointer["head"]
    assert path.read_bytes() == raw
    assert list(tmp_path.rglob(".pending-*")) == []


def test_incompressible_large_chunks_and_cross_chunk_seeks(tmp_path):
    raw = os.urandom(journal.CHUNK_BYTES + 1024)
    path, _ = seed(tmp_path, raw)
    view = journal.JournalSnapshot(path)
    assert len(view.chunks) == 2
    assert view.chunks[0]["size_bytes"] > journal.MAX_HEAD_BYTES
    with journal.open_paper_journal(path) as stream:
        stream.seek(journal.CHUNK_BYTES - 19)
        assert stream.read(75) == raw[journal.CHUNK_BYTES - 19:journal.CHUNK_BYTES + 56]
        stream.seek(0)
        assert hashlib.file_digest(stream, "sha256").digest() == hashlib.sha256(raw).digest()


def test_bounded_restart_hash_keeps_byte_order_truncation_and_object_validation(tmp_path):
    from scripts.audit_tw_day_trade_restart import prefix_sha256
    raw = b"".join(bytes([index]) * journal.CHUNK_BYTES for index in range(9)) + b"final"
    path, _ = seed(tmp_path, raw)
    for size in (0, len(raw) - 212, len(raw)):
        assert prefix_sha256(path, size) == hashlib.sha256(raw[:size]).hexdigest()
    with pytest.raises(RuntimeError, match="truncated"):
        prefix_sha256(path, len(raw) + 1)
    chunk = journal.JournalSnapshot(path).chunks[1]
    obj = tmp_path / journal.DIRECTORY / (chunk["sha256"] + ".zst")
    obj.chmod(0o600)
    obj.write_bytes(b"?" * obj.stat().st_size)
    with pytest.raises(ValueError, match="hash mismatch"):
        prefix_sha256(path, len(raw))


def test_cutover_prefix_accepts_proven_append_during_hashing(tmp_path, monkeypatch):
    raw = b'{"first":1}\n'
    path, _ = seed(tmp_path, raw)
    read = journal.JournalSnapshot.read_chunk

    def append_while_reading(snapshot, index):
        monkeypatch.setattr(journal.JournalSnapshot, "read_chunk", read)
        journal.append_paper_journal(path, b'{"next":2}\n', require_line_boundary=True)
        return read(snapshot, index)

    monkeypatch.setattr(journal.JournalSnapshot, "read_chunk", append_while_reading)
    before = journal.audit_append_only_prefix(path)
    assert before["sha256"] == hashlib.sha256(raw).hexdigest()
    assert before["current_size_bytes"] > before["size_bytes"]
    assert journal.audit_append_only_prefix(path, before)["verified_prefix_bytes"] == len(raw)
    path.write_bytes(raw)
    journal.publish_snapshot(path, operation="replace")
    with pytest.raises(OSError, match="accepted append-only prefix"):
        journal.audit_append_only_prefix(path, before)


@pytest.mark.parametrize("replace", [False, True])
def test_segmented_snapshot_is_one_lossless_seed_or_replacement(tmp_path, monkeypatch, replace):
    monkeypatch.setattr(journal, "CHUNK_BYTES", 96)
    monkeypatch.setattr(journal, "_SNAPSHOT_CHUNKS_PER_NODE", 2)
    path = tmp_path / "signals.jsonl"
    prior = None
    if replace:
        path.write_bytes(b'{"session_date":"2026-10-05","weight":0}\n')
        prior = journal.publish_snapshot(path, operation="seed")
    raw = b'{"session_date":"2026-10-06","weight":-0.0}\r\n' * 20
    path.write_bytes(raw)
    pointer = journal.publish_snapshot(
        path, operation="replace" if replace else "seed",
        expected_parent=prior["head"]["sha256"] if prior else None,
    )
    view = journal.JournalSnapshot(path)
    assert view.covered_start == 0 and view.size == len(raw)
    assert len(view.ancestors) == (len(view.chunks) + 1) // 2 > 1
    with journal.open_paper_journal(path) as reader:
        assert reader.read() == raw
    if prior:
        assert prior["head"]["sha256"] not in view.ancestors
    # An ordinary writer extends the segmented seed with the same old ABI.
    delta = b'{"session_date":"2026-10-07","weight":0.4}\n'
    journal.append_paper_journal(path, delta, require_line_boundary=True)
    assert journal.JournalSnapshot(path).extends(pointer["head"]["sha256"], len(raw))
    with journal.open_paper_journal(path) as reader:
        assert reader.read() == raw + delta
    assert path.read_bytes() == raw + delta


def test_segmented_seed_failure_does_not_enroll_a_partial_archive(tmp_path, monkeypatch):
    monkeypatch.setattr(journal, "CHUNK_BYTES", 64)
    monkeypatch.setattr(journal, "_SNAPSHOT_CHUNKS_PER_NODE", 2)
    path = tmp_path / "signals.jsonl"
    raw = b'{"session_date":"2026-10-06","weight":1}\n' * 20
    path.write_bytes(raw)
    install = journal._put_object
    published_nodes = []

    def fail_late(directory, body, *, suffix=".json"):
        if suffix == ".json":
            published_nodes.append(json.loads(body)["size_bytes"])
            if len(published_nodes) > 1:
                raise OSError("injected late seal failure")
        return install(directory, body, suffix=suffix)

    monkeypatch.setattr(journal, "_put_object", fail_late)
    with pytest.raises(OSError, match="late seal"):
        journal.publish_snapshot(path, operation="seed")
    assert published_nodes == [128, 256]
    assert not journal.managed(path)
    assert path.read_bytes() == raw


@pytest.mark.parametrize("hot_tail", [False, True])
def test_private_sparse_signal_candidate_preserves_exact_rows_and_appends(tmp_path, hot_tail):
    folder = tmp_path / "candidate"
    folder.mkdir()
    source, target = tmp_path / "signals.jsonl", folder / "signals.jsonl"
    history = b'{"session_date":"2026-11-18","target_weight":-0.0}\n' * 4400
    hot = b'{"session_date":"2026-11-19","target_weight":null}\n' if hot_tail else b""
    source.write_bytes(history + hot)
    before = journal._generation(source.stat())
    proof = journal.stage_sparse_signal_journal(source, target, sealed_prefix_bytes=len(history),
                                                expected_generation=before)
    assert proof["logical_sha256"] == hashlib.sha256(history + hot).hexdigest()
    assert proof["sealed_prefix_sha256"] == hashlib.sha256(history).hexdigest()
    assert proof["raw_allocated_bytes"] < len(history) // 8
    assert target.stat().st_size == len(history) + len(hot)
    assert proof["line_count"] == 4400 + int(hot_tail)
    with target.open("rb") as physical:
        assert physical.read(1) == b"\0"
        physical.seek(len(history))
        assert physical.read() == hot
    with journal.open_paper_journal(target) as logical:
        logical.seek(len(history) - 4)
        assert logical.read(10) == (history + hot)[len(history) - 4:len(history) + 6]
        logical.seek(0)
        assert logical.read() == history + hot
    with pytest.raises(ValueError, match="streaming logical reader"):
        with journal.verified_journal_projection(target):
            pytest.fail("file-only reader must not see the sparse projection")
    with pytest.raises(ValueError, match="dense private projection"):
        with journal.journal_write_transaction(target, operation="replace"):
            pytest.fail("raw replace must not truncate archived history")
    delta = b'{"session_date":"2026-11-19","target_weight":0.5}\n'
    journal.append_paper_journal(target, delta, require_line_boundary=True)
    assert journal.JournalSnapshot(target).sealed_prefix_bytes == len(history)
    with journal.open_paper_journal(target) as reader:
        assert reader.read() == history + hot + delta
    assert source.read_bytes() == history + hot and journal._generation(source.stat()) == before


def test_sparse_signal_candidate_rejects_unaccepted_or_mid_record_boundary(tmp_path):
    folder = tmp_path / "candidate"
    folder.mkdir()
    source, target = tmp_path / "signals.jsonl", folder / "signals.jsonl"
    source.write_bytes(b'{"weight":0}\n')
    generation = journal._generation(source.stat())
    with pytest.raises(ValueError, match="complete JSONL record"):
        journal.stage_sparse_signal_journal(source, target, sealed_prefix_bytes=3,
                                            expected_generation=generation)
    source.write_bytes(b'{"weight":1}\n')
    with pytest.raises(OSError, match="admitted generation"):
        journal.stage_sparse_signal_journal(source, target, sealed_prefix_bytes=generation[2],
                                            expected_generation=generation)
    assert not target.exists() and not journal.managed(target)


def test_sparse_signal_recovers_completed_hot_append_only_from_exact_intent(tmp_path, monkeypatch):
    folder = tmp_path / "candidate"
    folder.mkdir()
    source, target = tmp_path / "signals.jsonl", folder / "signals.jsonl"
    history = b'{"symbol":"0050"}\n' * 2000
    source.write_bytes(history)
    journal.stage_sparse_signal_journal(source, target, sealed_prefix_bytes=len(history),
                                        expected_generation=journal._generation(source.stat()))
    delta = b'{"symbol":"2330"}\n'
    head = journal._pointer(target)
    write = journal.atomic_write_json

    def interrupted(path, body, **kwargs):
        if path == journal._head_path(target):
            raise OSError("injected head interruption")
        return write(path, body, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(journal, "atomic_write_json", interrupted)
        with pytest.raises(OSError, match="injected head interruption"):
            journal.append_paper_journal(target, delta, require_line_boundary=True)
    assert journal._pointer(target) == head
    with pytest.raises(OSError, match="outside accepted lineage"):
        with journal.open_paper_journal(target):
            pytest.fail("an unaccepted physical tail cannot be read")
    result = journal.recover_paper_journal_append(target)
    assert not result["financial_commit_acknowledged"]
    assert journal._pointer(target)["sealed_prefix_bytes"] == len(history)
    with journal.open_paper_journal(target) as stream:
        assert stream.read() == history + delta


def test_daily_rotation_only_reads_previous_raw_tail_and_reuses_archive(tmp_path, monkeypatch):
    monkeypatch.setattr(journal, "CHUNK_BYTES", 4096)
    monkeypatch.setattr(journal, "_SNAPSHOT_CHUNKS_PER_NODE", 2)
    folder = tmp_path / "candidate"
    folder.mkdir()
    source, target = tmp_path / "signals.jsonl", folder / "signals.jsonl"
    history = b'{"session_date":"2026-11-18","target_weight":-0.0}\n' * 4000
    close = b'{"session_date":"2026-11-19","target_weight":1}\n' * 100
    next_open = b'{"session_date":"2026-11-20","target_weight":null}\n'
    source.write_bytes(history + close + next_open)
    journal.stage_sparse_signal_journal(source, target, sealed_prefix_bytes=len(history),
                                        expected_generation=journal._generation(source.stat()))
    old = journal.JournalSnapshot(target)
    good = journal._decode_chunk
    decoded: list[str] = []

    def traced(directory, item):
        decoded.append(item["sha256"])
        return good(directory, item)

    new = target.parent / ".signals-projection-current"
    with monkeypatch.context() as patch:
        patch.setattr(journal, "_decode_chunk", traced)
        patch.setattr(journal, "_put_object", lambda *_a, **_k: pytest.fail("already sealed bytes were re-encoded"))
        proof = journal.stage_signal_projection_rotation(target, new, sealed_prefix_bytes=len(history + close),
                                                          expected_generation=old.generation)
    assert set(decoded).isdisjoint(chunk["sha256"] for chunk, start in zip(old.chunks, old.starts)
                                    if start + chunk["raw_size_bytes"] <= len(history))
    assert proof["head_reused"] and proof["candidate_pointer"]["head"] == old.head
    assert proof["checked_hot_bytes"] == len(close + next_open)
    assert proof["newly_sealed_sha256"] == hashlib.sha256(close).hexdigest()
    assert proof["raw_tail_sha256"] == hashlib.sha256(next_open).hexdigest()
    with new.open("rb") as stream:
        stream.seek(len(history + close))
        assert stream.read() == next_open
    assert journal._pointer(target) == old.pointer


def test_verified_legacy_successor_reuses_closed_prefix_and_reads_back_only_new_bytes(tmp_path, monkeypatch):
    monkeypatch.setattr(journal, "CHUNK_BYTES", 4096)
    monkeypatch.setattr(journal, "_SNAPSHOT_CHUNKS_PER_NODE", 2)
    for name in ("base", "next"):
        (tmp_path / name).mkdir(mode=0o700)
    source, base, target = (folder / "signals.jsonl" for folder in [tmp_path, tmp_path / "base", tmp_path / "next"])
    history = b'{"session_date":"2026-11-18","weight":-0.0}\n' * 2000
    close = b'{"session_date":"2026-11-19","weight":1}\n' * 400
    today = b'{"session_date":"2026-11-20","weight":null}\n' * 70
    source.write_bytes(history)
    parent_receipt = journal.stage_sparse_signal_journal(source, base, sealed_prefix_bytes=len(history),
                                                        expected_generation=journal._generation(source.stat()))
    old = journal.JournalSnapshot(base)
    with source.open("ab") as stream:
        stream.write(close + today)
    witness = journal.verify_raw_signal_prefix(source, prefix_bytes=len(history),
                                               expected_generation=journal._generation(source.stat()))
    original_decode = journal._decode_chunk
    prefix_chunks = {chunk["sha256"] for chunk in old.chunks}

    def decode_new_only(directory, chunk):
        assert chunk["sha256"] not in prefix_chunks
        return original_decode(directory, chunk)

    with monkeypatch.context() as patch:
        patch.setattr(journal, "_decode_chunk", decode_new_only)
        proof = journal.stage_signal_journal_successor(source, base, target, sealed_prefix_bytes=len(history + close),
                                                       parent_readback=parent_receipt, source_prefix=witness)
    assert proof["candidate_delta_readback"] is True
    assert proof["promotion_authorized"] is proof["independent_backup_verified"] is False
    assert proof["delta_sha256"] == hashlib.sha256(close + today).hexdigest()
    assert proof["delta_lines"] == 470
    assert proof["raw_tail_bytes"] == len(today)
    assert journal._pointer(base) == old.pointer
    assert journal.JournalSnapshot(target).extends(old.head["sha256"], len(history))
    member = Path(journal.DIRECTORY) / (old.head["sha256"] + ".json")
    assert (base.parent / member).stat().st_ino == (target.parent / member).stat().st_ino
    with journal.open_paper_journal(target) as stream:
        assert stream.read() == source.read_bytes() == history + close + today
    with target.open("rb") as stream:
        assert stream.read(4096) == bytes(4096)
        stream.seek(len(history + close))
        assert stream.read() == today


def test_legacy_successor_does_not_infer_an_unchanged_prefix_from_the_inode(tmp_path):
    (tmp_path / "base").mkdir(mode=0o700)
    (tmp_path / "next").mkdir(mode=0o700)
    source, base, target = (folder / "signals.jsonl" for folder in [tmp_path, tmp_path / "base", tmp_path / "next"])
    history = b'{"weight":1}\n' * 600
    source.write_bytes(history)
    old_generation = journal._generation(source.stat())
    parent = journal.stage_sparse_signal_journal(source, base, sealed_prefix_bytes=len(history),
                                                expected_generation=old_generation)
    with source.open("r+b") as stream:
        stream.write(b" ")
        stream.seek(0, 2)
        stream.write(b'{"weight":2}\n')
    generation = journal._generation(source.stat())
    assert generation[:2] == old_generation[:2] and generation[2] > old_generation[2]
    witness = journal.verify_raw_signal_prefix(source, prefix_bytes=len(history), expected_generation=generation)
    with pytest.raises(ValueError, match="exact verified prefix"):
        journal.stage_signal_journal_successor(source, base, target, sealed_prefix_bytes=len(history),
                                               parent_readback=parent, source_prefix=witness)
    stale = {**witness, "source_generation": list(old_generation)}
    with pytest.raises(OSError, match="verified generation"):
        journal.verify_raw_signal_prefix(source, prefix_bytes=stale["prefix_bytes"], expected_generation=old_generation)
    assert list(target.parent.iterdir()) == []


def test_file_only_projection_bridge_collects_exact_managed_columns(tmp_path):
    import polars as pl
    from scripts.deploy_tw_overnight_history import _selected_frame
    raw = (b'{"session_date":"2026-10-06","market":"one","symbol":"2330","shares":1000}\n'
           b'{"session_date":"2026-10-07","market":"one","symbol":"0050","shares":2000}\n')
    path, _ = seed(tmp_path, raw)
    expected = pl.read_ndjson(path)
    with journal.verified_journal_projection(path) as accepted:
        assert accepted != path and accepted.read_bytes() == raw
        assert pl.scan_ndjson(accepted).collect().equals(expected)
    assert _selected_frame(path, tuple(expected.columns)).equals(expected)
    assert path.read_bytes() == raw


def test_file_only_projection_bridge_does_not_enroll_legacy(tmp_path, monkeypatch):
    path = tmp_path / "signals.jsonl"
    path.write_bytes(b'{"quantity":1000}\n')
    def forbidden(*args, **kwargs):
        raise AssertionError("legacy input must not construct an immutable view")
    monkeypatch.setattr(journal, "JournalSnapshot", forbidden)
    with journal.verified_journal_projection(path) as accepted:
        assert accepted == path
    assert not (tmp_path / journal.HEADS).exists()


@pytest.mark.parametrize("controls", [("head",), ("marker",), ("head", "marker")])
def test_broken_control_symlinks_never_downgrade_to_legacy(tmp_path, controls):
    path, _ = seed(tmp_path)
    head = journal._head_path(path)
    marker = head.with_suffix(".enrolled")
    head.unlink()
    marker.unlink()
    for name in controls:
        (head if name == "head" else marker).symlink_to("missing-control-target")
    assert journal.managed(path)
    before = path.read_bytes()
    with pytest.raises(OSError):
        with journal.open_paper_journal(path) as stream:
            stream.read()
    with pytest.raises(OSError):
        with journal.journal_write_transaction(path, operation="append"):
            pytest.fail("damaged enrollment authorized a legacy write")
    assert path.read_bytes() == before


def test_file_only_projection_bridge_refuses_unverified_raw_bytes(tmp_path):
    path, pointer = seed(tmp_path, b'{"quantity":1000}\n')
    path.write_bytes(b'{"quantity":2000}\n')
    # Even a forged metadata binding cannot make the changed raw values the
    # accepted immutable history consumed by a file-only library.
    pointer["source_generation"] = list(journal._generation(path.stat()))
    journal.atomic_write_json(journal._head_path(path), pointer, durable=True)
    with pytest.raises(ValueError, match="differs from immutable"):
        with journal.verified_journal_projection(path):
            pytest.fail("unverified values reached the parser")


@pytest.mark.parametrize("change", ["projection", "head", "object"])
def test_file_only_projection_bridge_fences_changes_and_corruption(tmp_path, change):
    path, _ = seed(tmp_path)
    if change == "object":
        chunk = journal.JournalSnapshot(path).chunks[0]
        target = tmp_path / journal.DIRECTORY / (chunk["sha256"] + ".zst")
        target.chmod(0o600)
        target.write_bytes(b"x" * target.stat().st_size)
        with pytest.raises(ValueError, match="hash"):
            with journal.verified_journal_projection(path):
                pytest.fail("corrupt object reached the parser")
        return
    with pytest.raises(OSError, match="changed"):
        with journal.verified_journal_projection(path) as accepted:
            assert accepted.read_bytes() == path.read_bytes()
            if change == "projection":
                with path.open("ab") as stream:
                    stream.write(b'{"quantity":2000}\n')
            else:
                journal.publish_snapshot(path, operation="replace")


def test_unenrolled_canonical_writer_does_not_create_format(tmp_path):
    path = tmp_path / "signals.jsonl"
    simulation._append_jsonl(path, {"quantity": 1000})
    assert journal.managed(path) is False
    with journal.open_paper_journal(path) as stream:
        assert json.loads(stream.read())["quantity"] == 1000
    assert not (tmp_path / journal.DIRECTORY).exists()
    assert set(paper_journal_generations(tmp_path)) == set(journal.FILENAMES)


def test_compare_and_append_requires_the_exact_managed_parent(tmp_path):
    path, pointer = seed(tmp_path, name="fills.jsonl")
    original = path.read_bytes()
    parent = {"head": pointer["head"], "size": len(original)}
    journal.append_paper_journal(path, b'{"quantity":2000}\n', expected_parent=parent)
    after = path.read_bytes()
    assert after == original + b'{"quantity":2000}\n'
    with pytest.raises(OSError, match="expected parent changed"):
        journal.append_paper_journal(path, b'{"quantity":3000}\n', expected_parent=parent)
    assert path.read_bytes() == after
    with pytest.raises(ValueError, match="nonempty"):
        journal.append_paper_journal(path, b"", expected_parent=parent)


def test_compare_and_append_never_enrolls_or_mutates_legacy(tmp_path):
    path = tmp_path / "fills.jsonl"
    path.write_bytes(b'{"quantity":1000}\n')
    before = path.read_bytes()
    with pytest.raises(ValueError, match="enrolled"):
        journal.append_paper_journal(path, b'{"quantity":2000}\n',
                                     expected_parent={"head": {}, "size": len(before)})
    assert path.read_bytes() == before
    assert not journal.managed(path)


@pytest.mark.parametrize("name", journal.FILENAMES)
def test_all_six_canonical_append_owners_preserve_bytes_and_parent(tmp_path, name):
    path, first = seed(tmp_path, name=name)
    before = path.read_bytes()
    payload = {"session_date": "2026-10-07", "quantity": 2000, "signed": -0.0}
    simulation._append_jsonl(path, payload)
    expected = before + simulation.ledger_lines_bytes([payload])
    with journal.open_paper_journal(path) as stream:
        assert stream.read() == expected == path.read_bytes()
        assert journal.snapshot_of(stream).extends(first["head"]["sha256"], len(before))
    assert all((tmp_path / journal.DIRECTORY / (r["sha256"] + ".zst")).stat().st_mode & 0o222 == 0
               for r in journal.JournalSnapshot(path).chunks)


def test_explicit_replacement_retires_append_ancestry_but_preserves_old_objects(tmp_path):
    path, first = seed(tmp_path)
    prior_objects = set((tmp_path / journal.DIRECTORY).iterdir())
    with journal.journal_write_transaction(path, operation="replace"):
        path.write_bytes(b'{"repaired":true}\n')
    view = journal.JournalSnapshot(path)
    assert not view.extends(first["head"]["sha256"], first["source_generation"][2])
    with journal.open_paper_journal(path) as stream:
        assert stream.read() == b'{"repaired":true}\n'
    assert prior_objects.issubset(set((tmp_path / journal.DIRECTORY).iterdir()))


def test_unknown_same_inode_rewrite_and_growth_never_become_an_append(tmp_path):
    path, _ = seed(tmp_path)
    with path.open("r+b") as stream:
        stream.write(b"!")
        stream.seek(0, io.SEEK_END)
        stream.write(b"\n")
    before = path.read_bytes()
    with pytest.raises(OSError, match="outside accepted lineage"):
        with journal.open_paper_journal(path) as stream:
            stream.read()
    with pytest.raises(OSError, match="outside accepted lineage"):
        simulation._append_jsonl(path, {"must_not_write": True})
    assert path.read_bytes() == before


@pytest.mark.parametrize("damage", ["missing", "hash", "symlink", "fifo"])
def test_corrupt_immutable_chunk_never_becomes_empty_or_cached_good_bytes(tmp_path, damage):
    path, _ = seed(tmp_path)
    with journal.open_paper_journal(path) as stream:
        stream.read()  # Include a genuinely warm object-cache case.
    chunk = journal.JournalSnapshot(path).chunks[0]
    target = tmp_path / journal.DIRECTORY / (chunk["sha256"] + ".zst")
    before = target.read_bytes()
    target.unlink()
    if damage == "hash":
        target.write_bytes(bytes([before[0] ^ 1]) + before[1:])
    elif damage == "symlink":
        alternate = tmp_path / "alternate"
        alternate.write_bytes(before)
        target.symlink_to(alternate)
    elif damage == "fifo":
        os.mkfifo(target)
    with pytest.raises((OSError, ValueError)):
        with journal.open_paper_journal(path) as stream:
            stream.read()


def test_lost_head_keeps_permanent_enrollment_marker_and_fails_closed(tmp_path):
    path, _ = seed(tmp_path)
    journal._head_path(path).unlink()
    assert journal.managed(path)
    with pytest.raises(FileNotFoundError):
        with journal.open_paper_journal(path) as stream:
            stream.read()


def test_failed_head_publication_is_not_an_accepted_partial_book(tmp_path, monkeypatch):
    path, first = seed(tmp_path)
    original = journal.atomic_write_json
    def fail(target, *args, **kwargs):
        if target == journal._head_path(path):
            raise OSError("injected head publication failure")
        return original(target, *args, **kwargs)
    monkeypatch.setattr(journal, "atomic_write_json", fail)
    with pytest.raises(OSError, match="injected"):
        simulation._append_jsonl(path, {"quantity": 2000})
    assert journal._pointer(path) == first
    with pytest.raises(OSError, match="ahead of its accepted head"):
        paper_journal_generations(tmp_path)
    with pytest.raises(OSError, match="outside accepted lineage"):
        with journal.open_paper_journal(path) as stream:
            stream.read()
    # Explicit private-fixture recovery is a new epoch, not an invented append.
    monkeypatch.setattr(journal, "atomic_write_json", original)
    journal.publish_snapshot(path, operation="replace", expected_parent=first["head"]["sha256"])
    with journal.open_paper_journal(path) as stream:
        assert stream.read() == path.read_bytes()


def test_cached_tail_and_session_index_use_verified_parent_not_old_prefix_scan(tmp_path, monkeypatch):
    path, _ = seed(tmp_path)
    original = dashboard._tail(path, 100, verified_append=True)
    initial = dashboard._ledger_session_index(path)
    def no_prefix(*args):
        raise AssertionError("immutable ancestry should not rescan the old prefix")
    monkeypatch.setattr(dashboard, "_hash_jsonl_prefix", no_prefix)
    row = {"session_date": "2026-10-07", "quantity": 2000}
    simulation._append_jsonl(path, row)
    assert dashboard._tail(path, 100, verified_append=True) == [*original, row]
    later = dashboard._ledger_session_index(path)
    assert later.lineage == initial.lineage
    assert later.prefix_sha256 is None
    assert set(later.spans) == {"2026-10-06", "2026-10-07"}
    assert later.journal_head != initial.journal_head


def test_commit_binds_small_heads_not_only_unchanged_flat_projection(tmp_path):
    engine = simulation.TwDayTradeSimulationEngine(tmp_path)
    engine.state = state()
    path, _ = seed(tmp_path)
    engine._persist(CLOCK)
    with committed_paper_read_guard(tmp_path):
        pass
    # This changes only representation, not a single financial byte.
    journal.publish_snapshot(path, operation="replace")
    with pytest.raises(PaperReadChanged):
        with committed_paper_read_guard(tmp_path):
            pass
    engine._persist(CLOCK + timedelta(seconds=1))
    with committed_paper_read_guard(tmp_path):
        pass


@pytest.mark.parametrize("managed", [False, True])
def test_history_scope_accepts_unrelated_commits_not_uncommitted_marks(tmp_path, managed):
    engine = simulation.TwDayTradeSimulationEngine(tmp_path)
    engine.state = state()
    for name in journal.FILENAMES:
        if managed:
            seed(tmp_path, name=name)
        else:
            (tmp_path / name).write_bytes(b'{"session_date":"2026-10-06"}\n')
    engine._persist(CLOCK)
    with committed_paper_history_read_guard(tmp_path) as captured:
        assert captured == {"product": "tw_day_trade", "enabled_markets": None}
        journal.append_paper_journal(tmp_path / "orders.jsonl", b'{"quantity":1000}\n')
        # A normal order/position commit changes state/status/positions and the
        # global revision. Neither changes any complete-minute curve input.
        engine._persist(CLOCK + timedelta(seconds=1))
    with committed_paper_history_read_guard(tmp_path):
        pass
    journal.append_paper_journal(tmp_path / "orders.jsonl", b'{"quantity":2000}\n')
    with committed_paper_history_read_guard(tmp_path):
        pass
    with pytest.raises(PaperReadChanged):
        with committed_paper_read_guard(tmp_path):
            pass  # The broader financial DTO fence is deliberately unchanged.
    journal.append_paper_journal(tmp_path / "marks.jsonl", b'{"equity_twd":1000}\n')
    with pytest.raises(PaperReadChanged, match="ahead"):
        with committed_paper_history_read_guard(tmp_path):
            pass


@pytest.mark.parametrize("name", ["marks.jsonl", "benchmark_marks.jsonl"])
def test_history_scope_rejects_relevant_committed_changes_during_read(tmp_path, name):
    engine = simulation.TwDayTradeSimulationEngine(tmp_path)
    engine.state = state()
    engine._persist(CLOCK)
    with pytest.raises(PaperReadChanged, match="history inputs changed"):
        with committed_paper_history_read_guard(tmp_path):
            journal.append_paper_journal(tmp_path / name, b'{"equity_twd":1000}\n')
            engine._persist(CLOCK + timedelta(seconds=1))


def test_history_scope_retries_atomic_state_rename_against_a_new_receipt(tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_service_sync as sync
    engine = simulation.TwDayTradeSimulationEngine(tmp_path)
    engine.state = state()
    engine._persist(CLOCK)
    original = sync._history_state_at_receipt
    calls = []
    def replace_while_capturing(root, receipt):
        calls.append(receipt["state_revision"])
        if len(calls) == 1:
            engine._persist(CLOCK + timedelta(seconds=1))
        return original(root, receipt)
    monkeypatch.setattr(sync, "_history_state_at_receipt", replace_while_capturing)
    with committed_paper_history_read_guard(tmp_path) as captured:
        assert captured == {"product": "tw_day_trade", "enabled_markets": None}
    assert len(calls) >= 3  # retry admission and independently verify on exit
    assert calls[1] > calls[0]


def test_history_scope_retry_never_accepts_a_new_mark_or_uncommitted_rewrite(tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_service_sync as sync
    engine = simulation.TwDayTradeSimulationEngine(tmp_path)
    engine.state = state()
    engine._persist(CLOCK)
    original = sync._history_state_at_receipt
    calls = []
    def append_during_capture(root, receipt):
        calls.append(receipt["state_revision"])
        if len(calls) == 1:
            journal.append_paper_journal(tmp_path / "marks.jsonl", b'{"equity_twd":1000}\n')
            engine._persist(CLOCK + timedelta(seconds=1))
        return original(root, receipt)
    monkeypatch.setattr(sync, "_history_state_at_receipt", append_during_capture)
    with pytest.raises(PaperReadChanged):
        with committed_paper_history_read_guard(tmp_path):
            pass

    monkeypatch.setattr(sync, "_history_state_at_receipt", original)
    before = engine.state_path.stat()
    engine.state_path.write_bytes(engine.state_path.read_bytes())
    os.utime(engine.state_path, ns=(before.st_atime_ns, before.st_mtime_ns))
    with pytest.raises(PaperReadChanged):
        with committed_paper_history_read_guard(tmp_path):
            pass


def test_history_scope_rejects_removed_immutable_head_and_owner_change(tmp_path):
    engine = simulation.TwDayTradeSimulationEngine(tmp_path)
    engine.state = state()
    path, _ = seed(tmp_path, name="marks.jsonl")
    engine._persist(CLOCK)
    with committed_paper_history_read_guard(tmp_path):
        pass
    head = journal._head_path(path)
    saved = head.read_bytes()
    head.unlink()
    with pytest.raises(PaperReadChanged, match="history journal"):
        with committed_paper_history_read_guard(tmp_path):
            pass
    head.write_bytes(saved)
    engine._persist(CLOCK + timedelta(seconds=1))
    # The generation fence may reject the uncommitted replacement before its
    # changed owner is decoded; both outcomes remain fail-closed.
    with pytest.raises(PaperReadChanged, match="owner|ahead"):
        with committed_paper_history_read_guard(tmp_path):
            value = json.loads(engine.state_path.read_bytes())
            value["engine_run_id"] = "new-owner"
            engine.state_path.write_text(json.dumps(value))


def test_source_mutation_during_seal_never_publishes_head(tmp_path, monkeypatch):
    path = tmp_path / "signals.jsonl"
    path.write_bytes(b"before\n")
    original = journal._put_object
    def mutate(*args, **kwargs):
        result = original(*args, **kwargs)
        path.write_bytes(b"changed\n")
        return result
    monkeypatch.setattr(journal, "_put_object", mutate)
    with pytest.raises(OSError, match="changed"):
        journal.publish_snapshot(path, operation="seed")
    assert not journal._head_path(path).exists()


def test_live_reader_fences_concurrent_flat_mutation(tmp_path):
    path, _ = seed(tmp_path)
    stream = journal.open_paper_journal(path)
    path.write_bytes(b"changed\n")
    with pytest.raises(OSError, match="outside accepted lineage"):
        stream.read()
    with pytest.raises(OSError, match="outside accepted lineage"):
        stream.close()


def test_reusable_benchmark_keeps_full_bytes_and_charges_sealing_separately(tmp_path, monkeypatch):
    from scripts.benchmark_day_trade_persistence import benchmark_journal_snapshots
    from scripts import benchmark_day_trade_persistence as benchmark
    # Unit-sized fixtures do not depend on production capacity. Admission is
    # exercised explicitly below; no real benchmark bypasses the 8 GiB gate.
    usage = shutil.disk_usage(tmp_path)
    monkeypatch.setattr(benchmark.shutil, "disk_usage", lambda _: usage._replace(free=16 * 1024**3))
    path, _ = seed(tmp_path)
    before = path.read_bytes()
    report = benchmark_journal_snapshots(path, repeats=2, output=tmp_path / "report.json")
    assert report["all_retained_bytes_and_deltas_equal"]
    assert report["complete_readback_each_sample_outside_delta_timing"]
    assert report["state_commit_ack_and_public_transport_not_measured"]
    assert len(report["samples"]) == 4
    assert report["initial_preparation"]["immutable_verified_parent"]["initial_seal_ms"] > 0
    assert path.read_bytes() == before
    with pytest.raises(ValueError, match="overwrite"):
        benchmark_journal_snapshots(path, repeats=2, output=path)
    monkeypatch.setattr(benchmark.shutil, "disk_usage", lambda _: usage._replace(free=4 * 1024**3))
    with pytest.raises(RuntimeError, match="8 GiB"):
        benchmark_journal_snapshots(path, repeats=1, output=tmp_path / "insufficient.json")
    assert path.read_bytes() == before


def test_private_clone_requires_complete_readback_then_keeps_parent_and_source_unchanged(tmp_path):
    source, target = tmp_path / "source", tmp_path / "clone"
    source.mkdir()
    original, head = seed(source)
    simulation._append_jsonl(original, {"unchanged_clock": "2026-10-06T09:00:00+08:00", "quantity": 2000})
    accepted = journal._pointer(original)
    shutil.copytree(source, target)
    with pytest.raises(OSError, match="outside accepted lineage"):
        journal.open_paper_journal(target / original.name)
    proofs = journal.rebind_cloned_journals(source, target)
    assert proofs[original.name]["verified_bytes"] == original.stat().st_size
    assert proofs[original.name]["head_sha256"] == accepted["head"]["sha256"]
    assert proofs[original.name]["target_generation"] != proofs[original.name]["source_generation"]
    with journal.open_paper_journal(target / original.name) as stream:
        assert stream.read() == original.read_bytes()
        assert journal.snapshot_of(stream).extends(head["head"]["sha256"], head["source_generation"][2])
    simulation._append_jsonl(target / original.name, {"clone_only": True})
    assert journal._pointer(original) == accepted
    assert original.read_bytes() != (target / original.name).read_bytes()


@pytest.mark.parametrize("corruption", ["raw", "object", "head", "source"])
def test_clone_rebind_rejects_corruption_before_any_pointer_changes(tmp_path, corruption):
    source, target = tmp_path / "source", tmp_path / "clone"
    source.mkdir()
    original, _ = seed(source)
    seed(source, name="orders.jsonl")
    shutil.copytree(source, target)
    if corruption == "raw":
        (target / "orders.jsonl").write_bytes(b"x" * (source / "orders.jsonl").stat().st_size)
    elif corruption == "object":
        snapshot = journal.JournalSnapshot(target / "orders.jsonl")
        member = target / journal.DIRECTORY / (snapshot.chunks[0]["sha256"] + ".zst")
        member.chmod(0o600)
        member.write_bytes(b"x" * member.stat().st_size)
    elif corruption == "head":
        journal._head_path(target / "orders.jsonl").unlink()
    else:
        original.write_bytes(b"x" * original.stat().st_size)
    before = journal._head_path(target / "signals.jsonl").read_bytes()
    with pytest.raises((OSError, ValueError)):
        journal.rebind_cloned_journals(source, target)
    assert journal._head_path(target / "signals.jsonl").read_bytes() == before


def test_legacy_clone_remains_unenrolled_and_in_place_rebind_is_rejected(tmp_path):
    source, target = tmp_path / "source", tmp_path / "clone"
    source.mkdir()
    (source / "signals.jsonl").write_bytes(b"legacy\n")
    shutil.copytree(source, target)
    assert journal.rebind_cloned_journals(source, target) == {}
    assert not (target / journal.HEADS).exists()
    with pytest.raises(ValueError, match="distinct"):
        journal.rebind_cloned_journals(source, source)


@pytest.mark.parametrize("fault", ["range", "hash"])
def test_clone_rebind_rejects_wrong_copy_proof_before_binding(tmp_path, fault):
    source, target = tmp_path / "source", tmp_path / "clone"
    source.mkdir()
    original, _ = seed(source)
    shutil.copytree(source, target)
    pointer = journal._head_path(target / original.name)
    before = pointer.read_bytes()
    correct = hashlib.sha256(original.read_bytes()).hexdigest()
    proof = (1, correct) if fault == "range" else (0, "0" * 64)
    with pytest.raises(ValueError, match="clone copy digest|source copy digest"):
        journal.rebind_cloned_journals(source, target, expected_stored_hashes={original.name: proof})
    assert pointer.read_bytes() == before


@pytest.mark.parametrize("persistent", [False, True])
def test_line_count_never_treats_same_inode_rewrite_and_growth_as_append(tmp_path, monkeypatch, persistent):
    path = tmp_path / "signals.jsonl"
    raw, changed = b"aaaaa\nbbbbb\n", b"a\nb\nc\nd\ne\nf\nx\n"
    path.write_bytes(raw)
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache) if persistent else "")
    assert dashboard._line_count(path) == 2
    original_inode = path.stat().st_ino
    path.write_bytes(changed)
    assert path.stat().st_ino == original_inode
    if persistent:
        dashboard._LINE_COUNT_CACHE.clear()
    assert dashboard._line_count(path) == changed.count(b"\n")
    with path.open("ab") as stream:
        stream.write(b"final\r\nunterminated")
    assert dashboard._line_count(path) == changed.count(b"\n") + 1


def test_line_count_uses_immutable_ancestry_and_rejects_head_corruption(tmp_path, monkeypatch):
    path, _ = seed(tmp_path, raw=b"first\r\nsecond\nlast")
    assert dashboard._line_count(path) == 2
    monkeypatch.setattr(dashboard, "_hash_jsonl_prefix", lambda *_: pytest.fail("immutable old bytes rehashed"))
    # This fixture is a lossless byte view, deliberately not valid JSONL.
    # Financial JSONL writers must now reject its unterminated final record.
    journal.append_paper_journal(path, b'{"next":true}\n')
    assert dashboard._line_count(path) == 3
    # Replacing content is a new epoch, even when it grows in place.
    with journal.journal_write_transaction(path, operation="replace"):
        path.write_bytes(b"a\nb\nc\nd\ne\n" * 10)
    assert dashboard._line_count(path) == 50
    journal._head_path(path).unlink()
    with pytest.raises(FileNotFoundError):
        dashboard._line_count(path)


def test_line_count_reuses_a_newer_verified_index_instead_of_rehashing_legacy_prefix(tmp_path, monkeypatch):
    path = tmp_path / "signals.jsonl"
    raw = b'{"session_date":"2026-10-06","sizing_open_price":null}\n'
    path.write_bytes(raw)
    assert dashboard._line_count(path) == 1
    with path.open("ab") as stream:
        stream.write(raw)
    index = dashboard._ledger_session_index(path, recorded_at_fallback=False)
    assert index.line_count == 2
    monkeypatch.setattr(dashboard, "_hash_jsonl_prefix",
                        lambda *_: pytest.fail("recount must reuse the exact current index"))
    assert dashboard._line_count(path) == 2


def test_bounded_range_verifies_only_selected_ancestors_and_never_serves_earlier_bytes(tmp_path, monkeypatch):
    path = tmp_path / "fills.jsonl"
    body = b'{"source":"base"}\n' * 200
    path.write_bytes(body)
    journal.publish_snapshot(path, operation="seed")
    for i in range(40):
        block = ('{"sequence":'+str(i)+',"data":"'+'x'*4000+'"}\n').encode()
        journal.append_paper_journal(path, block)
        body += block
    original = journal._read_node
    calls = []
    def read_node(*args):
        calls.append(True)
        return original(*args)
    monkeypatch.setattr(journal, "_read_node", read_node)
    start = len(body) - 512
    with journal.open_paper_journal_range(path, minimum_offset=start) as stream:
        assert stream.read() == body[start:]
        assert journal.snapshot_of(stream).covered_start > 0
        with pytest.raises(ValueError, match="precedes"):
            stream.seek(0)
    assert len(calls) == 1
    calls.clear()
    with journal.open_paper_journal(path, "rb") as stream:
        assert stream.read() == body
    assert len(calls) == 41


def test_live_append_cost_does_not_walk_closed_history(tmp_path, monkeypatch):
    path = tmp_path / "signals.jsonl"
    path.write_bytes(b'{"source":"base"}\n' * 400)
    journal.publish_snapshot(path, operation="seed")
    for index in range(24):
        journal.append_paper_journal(path, f'{{"index":{index}}}\n'.encode(), require_line_boundary=True)
    before = path.read_bytes()
    original = journal._read_node
    calls = []

    def traced(*args):
        calls.append(args[-1]["sha256"])
        return original(*args)

    monkeypatch.setattr(journal, "_read_node", traced)
    suffix = b'{"index":24}\n'
    journal.append_paper_journal(path, suffix, require_line_boundary=True)
    assert 1 <= len(calls) <= 3  # prior intent parent and head, then current tip
    calls.clear()
    with journal.open_paper_journal(path) as stream:
        assert stream.read() == before + suffix
    assert len(calls) == 26


@pytest.mark.parametrize("offset", [-1, True, 2**50])
def test_bounded_range_rejects_invalid_offsets(tmp_path, offset):
    path = tmp_path / "fills.jsonl"
    path.write_bytes(b"x\n")
    journal.publish_snapshot(path, operation="seed")
    with pytest.raises(ValueError):
        journal.open_paper_journal_range(path, minimum_offset=offset)
