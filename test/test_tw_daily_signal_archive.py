"""Independent incremental recovery and fail-closed physical reseal."""
import json
from pathlib import Path
import tempfile

import pytest

from stockagent.live import paper_journal as journal, paper_signal_daily_archive as archive


def rows(version, count):
    return b"".join(json.dumps({"session_date": "2026-11-20", "market": "fixture", "signal_id": version,
          "symbol": str(i), "target_weight": .2, "diagnostic": "pad" * 15}).encode() + b"\n" for i in range(count))


@pytest.fixture
def journal_and_independent_pack(tmp_path):
    live, seed = tmp_path / "live", tmp_path / "seed"
    live.mkdir()
    seed.mkdir()
    source, raw = live / "signals.jsonl", seed / "signals.jsonl"
    history, today = rows("past", 150), rows("today", 1800)
    raw.write_bytes(history)
    journal.stage_sparse_signal_journal(raw, source, sealed_prefix_bytes=len(history),
                                       expected_generation=journal._generation(raw.stat()))
    anchored = journal.JournalSnapshot(source)
    previous = {"head": anchored.head, "bytes": anchored.size, "epoch": anchored.epoch, "manifest_sha256": "a" * 64}
    journal.append_paper_journal(source, today, require_line_boundary=True)
    pointer = journal._pointer(source)
    if not Path("/dev/shm").is_dir() or Path("/dev/shm").stat().st_dev == live.stat().st_dev:
        pytest.skip("needs a distinct filesystem for independent backup")
    with tempfile.TemporaryDirectory(dir="/dev/shm") as independent:
        yield source, Path(independent) / "delta", previous, pointer, history, today


def test_close_seal_only_delta_and_keeps_offsets_and_index(journal_and_independent_pack, tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_dashboard as dashboard

    source, destination, previous, pointer, history, today = journal_and_independent_pack
    before = source.stat()
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    index = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert dashboard._materialize_projected_ledger_session_bounded(source, index=index, session_date="2026-11-20",
        projected_schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES)

    backup = archive.archive_delta(source, destination, previous, pointer=pointer)
    collected = []
    restored = archive.verify_delta(destination, previous, consume=lambda offset, raw: collected.append((offset, raw)))
    assert restored["verified_new_bytes"] == len(today)
    assert len(collected) > 0 and collected[0][0] == len(history)
    assert b"".join(raw for _, raw in collected) == today
    result = archive.seal_verified_projection(source, pointer, backup)
    assert result["head"] == pointer["head"] and result["newly_sealed_bytes"] == len(today)
    assert source.stat().st_ino == before.st_ino and 0 < result["reclaimed_allocated_bytes"] <= before.st_blocks * 512
    assert journal.sealed_projection_bytes(source) == len(history + today)
    with journal.open_paper_journal(source) as selected:
        assert selected.read() == history + today
    with monkeypatch.context() as check:
        dashboard._LEDGER_SESSION_INDEX_CACHE.pop((source.resolve(), False), None)
        check.setattr(dashboard, "_ledger_line_session_date", lambda *a, **kw: pytest.fail("no full reindex"))
        rebound = dashboard._ledger_session_index(source, recorded_at_fallback=False)
        assert rebound.spans == index.spans and rebound.lineage == index.lineage
        assert dashboard._validated_projected_ledger_session_file(source, index=rebound, session_date="2026-11-20",
            projected_schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES)
    journal.append_paper_journal(source, rows("after", 1), require_line_boundary=True)
    assert journal.sealed_projection_bytes(source) == len(history + today)


@pytest.mark.parametrize("after_punch", [False, True])
def test_reseal_interruption_boots_without_reopening_independent_archive(journal_and_independent_pack, monkeypatch, after_punch):
    source, destination, previous, pointer, history, today = journal_and_independent_pack
    backup = archive.archive_delta(source, destination, previous, pointer=pointer)

    def crash(*_args, **_keywords):
        raise OSError("injected stop at storage boundary")

    with monkeypatch.context() as injected:
        if after_punch:
            injected.setattr(journal, "_write_projection_head", crash)
        else:
            injected.setattr(archive, "_punch_verified_suffix", crash)
        with pytest.raises(OSError, match="injected"):
            archive.seal_verified_projection(source, pointer, backup)
    assert archive.reseal_intent(source).is_file()
    destination.rename(destination.with_name("disconnected"))
    result = journal.recover_pending_journal_heads(source.parent)[0]
    assert result["state"] == ("resealed" if after_punch else "no_physical_change")
    assert not archive.reseal_intent(source).exists()
    with journal.open_paper_journal(source) as restored:
        assert restored.read() == history + today
    assert journal.recover_pending_journal_heads(source.parent) == []


def test_changed_backup_cannot_authorize_removal(journal_and_independent_pack):
    source, destination, previous, pointer, _history, _today = journal_and_independent_pack
    backup = archive.archive_delta(source, destination, previous, pointer=pointer)
    Path(backup["manifest"]).touch()
    before = archive.generation(source)
    with pytest.raises(ValueError, match="fresh complete independent proof"):
        archive.seal_verified_projection(source, pointer, backup)
    assert archive.generation(source) == before and journal._pointer(source) == pointer
    assert not archive.reseal_intent(source).exists()


def test_second_close_is_a_delta_and_restore_chain_never_needs_c(journal_and_independent_pack):
    source, destination, first_anchor, pointer, history, today = journal_and_independent_pack
    first = archive.archive_delta(source, destination, first_anchor, pointer=pointer)
    archive.seal_verified_projection(source, pointer, first)
    tomorrow = rows("next", 200)
    journal.append_paper_journal(source, tomorrow, require_line_boundary=True)
    second_anchor = {key: first[key] for key in ("head", "bytes", "epoch", "manifest_sha256")}
    second_path = destination.with_name("delta-next")
    second = archive.archive_delta(source, second_path, second_anchor, pointer=journal._pointer(source))
    assert second["verified_new_bytes"] == len(tomorrow)
    assert second["bytes"] == len(history + today + tomorrow)
    with pytest.raises(ValueError, match="expected successor"):
        archive.verify_delta(second_path, first_anchor)
    # Full base is pre-verified separately. Each successor must restore its
    # exact suffix without the live inode, and the bytes compose in order.
    source.rename(source.with_name("unavailable-to-restore"))
    recovered = bytearray(history)

    def apply(offset, raw):
        assert offset == len(recovered)
        recovered.extend(raw)

    archive.verify_delta(destination, first_anchor, consume=apply)
    archive.verify_delta(second_path, second_anchor, consume=apply)
    assert recovered == history + today + tomorrow
