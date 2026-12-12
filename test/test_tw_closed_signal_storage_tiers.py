from datetime import datetime
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path

import pytest

from scripts import publish_tw_closed_signal_history as cold, rotate_tw_day_trade_closed_signals as rotation
from scripts import retire_tw_old_signal_aliases as retire, verify_tw_closed_signal_prefix as prefix
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.packed_member_stream import stream_members
from stockagent.live import paper_journal as journal, paper_signal_daily_archive as archive


def sha(data):
    return hashlib.sha256(data).hexdigest()


def synthetic_anchor(identity, size):
    return {"bytes": size, "head": {"sha256": sha(identity), "size_bytes": 11},
            "epoch": "opaque", "manifest_sha256": sha(identity + b"-manifest")}


def carrier(n, root, body):
    path = root / n / "objects.zip"
    path.parent.mkdir()
    path.write_bytes(body)
    return (path, archive.generation(path), sha(body))


@pytest.fixture
def private_d(tmp_path):
    root = tmp_path/".local-state"/"private-history"
    root.mkdir(parents=True)
    (root/"private-history.json").write_text(json.dumps(
        {"shared_export": False, "nas_export": False, "source_retirement": False}))
    packed.initialize_packed_layout(root, node_id="fixture")
    return root


def test_closure_increment_and_interrupted_receipt_reuse_only_new_e_and_d(tmp_path, private_d, monkeypatch):
    staged = tmp_path/"E"
    staged.mkdir()
    scratch0, scratch1, scratch2 = (tmp_path / name for name in ("work0", "work1", "work2"))
    for path in (scratch0, scratch1, scratch2):
        path.mkdir()
    row0 = {"first/objects.zip": carrier("first", staged, b"past-bytes" * 100)}
    row1 = {"second/objects.zip": carrier("second", staged, b"today-bytes" * 100)}
    baseline = cold.publish_range(private_d, scratch0, synthetic_anchor(b"base", 100), row0, None, lambda: None)
    # A previous E carrier is no longer available. The next acceptance can't
    # access it. The old logical D name and content must still be restorable.
    row0["first/objects.zip"][0].parent.rename(staged/"inaccessible")
    real_digest, calls = archive._digest, []

    def observe(path):
        calls.append(path)
        return real_digest(path)

    monkeypatch.setattr(archive, "_digest", observe)
    accepted = cold.publish_range(private_d, scratch1, synthetic_anchor(b"next", 200), row1, baseline, lambda: None)
    assert calls == [row1["second/objects.zip"][0]]
    assert accepted["new_carrier_bytes_read"] == len(b"today-bytes")*100
    assert accepted["new_carriers_read"] == 1
    assert set(accepted["members"]) == set(row0) | set(row1)
    resumed = cold.publish_range(private_d, scratch2, synthetic_anchor(b"next", 200), row1, baseline, lambda: None)
    assert resumed["resumed_published_head"] and resumed["snapshot_id"] == accepted["snapshot_id"]
    assert calls == [row1["second/objects.zip"][0]]
    fixed = packed.resolve_packed_snapshot_id(private_d, cold.DATASET, resumed["snapshot_id"])
    loaded = {}
    stream_members(private_d, fixed, names=set(accepted["members"]), consume=loaded.__setitem__,
                   maximum_file_bytes=8192, maximum_total_bytes=16384)
    assert loaded == {"first/objects.zip": b"past-bytes"*100, "second/objects.zip": b"today-bytes"*100}


def test_unverified_same_size_carrier_cannot_advance_d(tmp_path, private_d):
    original = carrier("base", tmp_path, b"hello")
    original[0].write_bytes(b"other")
    scratch = tmp_path/"work"
    scratch.mkdir()
    with pytest.raises(ValueError, match="accepted recovery proof"):
        cold.publish_range(private_d, scratch, synthetic_anchor(b"base", 100),
                           {"base/objects.zip": original}, None, lambda: None)
    assert not (private_d/"heads"/cold.DATASET).exists()


def test_byte_equal_closed_carriers_share_existing_cas_objects(tmp_path, private_d):
    body = b"the same verified compressed carrier"
    first = {"first/objects.zip": carrier("first", tmp_path, body)}
    second = {"next/objects.zip": carrier("next", tmp_path, body)}
    one, two = tmp_path/"work1", tmp_path/"work2"
    one.mkdir()
    two.mkdir()
    baseline = cold.publish_range(private_d, one, synthetic_anchor(b"base", 10), first, None, lambda: None)
    updated = cold.publish_range(private_d, two, synthetic_anchor(b"next", 20), second, baseline, lambda: None)
    a = packed.resolve_packed_snapshot_id(private_d, cold.DATASET, baseline["snapshot_id"])
    b = packed.resolve_packed_snapshot_id(private_d, cold.DATASET, updated["snapshot_id"])
    def physical(release):
        return [(row["relpath"], row["sha256"], row["bytes"]) for row in release.manifest["archive"]["objects"]]

    assert physical(a) == physical(b)
    assert b.manifest["source"]["files"] == 2


@pytest.mark.parametrize('change', ['approved_repack', 'unproven', 'changed_member'])
def test_append_after_physical_repack_keeps_exact_logical_parent(tmp_path, private_d, change):
    work1, work2 = (tmp_path / n for n in ('first', 'next'))
    view = tmp_path / 'repacked' / 'paper-signal-archive-v1'
    for path in (work1, work2, view):
        path.mkdir(parents=True)
    original = b'previous exact archive\n'
    base = synthetic_anchor(b'base', 100)
    old_member = carrier('original', tmp_path, original)
    prior = cold.publish_range(private_d, work1, base, {'original/objects.zip': old_member}, None, lambda: None)
    fixed = packed.resolve_packed_snapshot_id(private_d, cold.DATASET, prior['snapshot_id'])
    (view/'original').mkdir()
    (view/'original/objects.zip').write_bytes(original if change != 'changed_member' else b'other bytes')
    repacked = packed.publish_packed_snapshot(private_d, cold.DATASET, view, private_observation_cohort=True,
        metadata={**fixed.manifest['metadata'], 'physical_repack_original_manifest_sha256': prior['manifest_sha256']})
    latest = synthetic_anchor(b'new', 200)
    new = {'day/objects.zip': carrier('day', tmp_path, b'new tail\n')}
    verify = lambda previous, actual: change != 'unproven' and previous == prior and actual.manifest_sha256 == repacked.manifest_sha256
    if change != 'approved_repack':
        with pytest.raises(ValueError, match='outside|logical member set'):
            cold.publish_range(private_d, work2, latest, new, prior, lambda: None, verify_repacked_parent=verify)
        assert packed.resolve_latest_packed(private_d, cold.DATASET).manifest_sha256 == repacked.manifest_sha256
    else:
        result = cold.publish_range(private_d, work2, latest, new, prior, lambda: None, verify_repacked_parent=verify)
        assert result['repacked_parent_manifest_sha256'] == repacked.manifest_sha256
        assert set(result['members']) == {'original/objects.zip', 'day/objects.zip'}
        assert result['new_carrier_bytes_read'] == len(b'new tail\n')


def test_latest_recent_query_cold_process_uses_persisted_index_and_append_only(tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_dashboard as dashboard

    raw = tmp_path/"raw"/"signals.jsonl"
    raw.parent.mkdir()
    source = tmp_path/"C"/"signals.jsonl"
    source.parent.mkdir()
    cache = tmp_path/"C"/"index"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))

    def row(day, symbol):
        return {"session_date": day, "market": "fixture", "symbol": symbol, "signal_id": "accepted",
                "target_weight": None, "diagnostic": "pad"*600}

    history = [row("2026-11-19", str(i)) for i in range(2500)]
    today = [row("2026-11-20", str(i)) for i in range(10)]
    encode = lambda rows: b"".join(json.dumps(item).encode()+b"\n" for item in rows)
    raw.write_bytes(encode(history))
    journal.stage_sparse_signal_journal(raw, source, sealed_prefix_bytes=raw.stat().st_size,
                                      expected_generation=journal._generation(raw.stat()))
    accepted = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    journal.append_paper_journal(source, encode(today), require_line_boundary=True)
    dashboard._LEDGER_SESSION_INDEX_CACHE.pop((source.resolve(), False), None)
    # Exercise a cold process's local index rebuild without the full or cold path.
    for module in (dashboard, journal):
        monkeypatch.setattr(module, "open_paper_journal",
                            lambda *a, **k: pytest.fail("recent query tried full history"))
    monkeypatch.setattr(cold.workspace_volume, "check", lambda *a, **k: pytest.fail("recent query touched E"))
    monkeypatch.setattr(packed, "_check_packed_read_authority", lambda *a, **k: pytest.fail("recent query touched D"))
    assert dashboard._rows_for_sessions(source, ["2026-11-20"], None) == {"2026-11-20": tuple(today)}
    final = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert final.line_count-accepted.line_count == len(today)
    assert final.lineage == accepted.lineage


@pytest.mark.parametrize("selected_in_hot_tail", [True, False])
def test_committed_decision_uses_live_tail_first_and_can_fall_back(tmp_path, monkeypatch, selected_in_hot_tail):
    from stockagent.live import tw_day_trade_dashboard as dashboard

    def row(symbol):
        return {"session_date": "2026-11-20", "market": "fixture", "symbol": symbol,
                "signal_id": f"decision-{symbol}", "target_weight": None}

    raw = tmp_path/"seed"/"signals.jsonl"
    raw.parent.mkdir()
    destination = tmp_path/"C"/"signals.jsonl"
    destination.parent.mkdir()
    raw.write_bytes((json.dumps(row("old"))+"\n").encode())
    base_size = raw.stat().st_size
    journal.stage_sparse_signal_journal(raw, destination, sealed_prefix_bytes=base_size,
                                      expected_generation=journal._generation(raw.stat()))
    journal.append_paper_journal(destination, (json.dumps(row("new"))+"\n").encode(), require_line_boundary=True)
    offsets = []
    original = dashboard.open_paper_journal_range

    def read(path, *, minimum_offset):
        offsets.append(minimum_offset)
        return original(path, minimum_offset=minimum_offset)

    monkeypatch.setattr(dashboard, "open_paper_journal_range", read)
    symbol = "new" if selected_in_hot_tail else "old"
    state = {"modes": {"fixture": {"session_date": "2026-11-20",
              "signal_id": f"decision-{symbol}", "target_symbol_count": 1}}}
    result = dashboard._latest_committed_signal_rows(destination.parent, state,
         day="2026-11-20", mode="all", maximum_scan_rows=100)
    assert result == [row(symbol)]
    assert offsets == ([base_size] if selected_in_hot_tail else [base_size, 0])


@pytest.mark.parametrize("unsealed", [False, True])
def test_idle_or_unclosed_native_book_never_reads_e_or_waits_for_discord(tmp_path, monkeypatch, unsealed):
    initial = synthetic_anchor(b"seed", 100)
    source = tmp_path/"signals.jsonl"
    source.touch()
    plan = {"head": initial["head"], "sealed_prefix_bytes": initial["bytes"]}
    pointer = {"head": synthetic_anchor(b"unclosed", 170)["head"] if unsealed else initial["head"],
               "source_generation": [1, 1, 170 if unsealed else 100, 1, 1], "sealed_prefix_bytes": 100}
    (tmp_path/"activation.json").write_text(json.dumps(
        {"state": "native_accepted_pending_public_and_natural_append"}))
    monkeypatch.setattr(rotation.controller, "STATE_PATH", tmp_path/"state.json")
    monkeypatch.setattr(rotation.tier, "_plan", lambda work: (work, plan, source, None))
    monkeypatch.setattr(rotation.journal, "_pointer", lambda _source: pointer)
    monkeypatch.setattr(rotation.archive, "generation", lambda _source: pointer["source_generation"])
    monkeypatch.setattr(rotation, "control_lease", lambda **kw: pytest.fail("negative preflight took engine lease"))
    monkeypatch.setattr(rotation, "moment", lambda: datetime(2026, 11, 20, 15, tzinfo=rotation.native.TAIPEI))
    monkeypatch.setattr(rotation.tier, "_check_backup", lambda *_: pytest.fail("C blocker touched E"))
    monkeypatch.setattr(rotation.native, "_native_inputs", lambda *_: pytest.fail("C blocker polled Discord"))
    monkeypatch.setattr(rotation.controller, "read_object", lambda _: {"modes": {}})
    result = rotation.run(tmp_path, apply=True)
    assert result["state"] == ("waiting_terminal_proof" if unsealed else "no_new_bytes")
    assert not (tmp_path/rotation.SUCCESS).exists()


def test_exact_prefix_walks_full_chunks_and_stops_at_the_requested_record():
    first = b'old\n'
    output = BytesIO()
    checked = prefix.PrefixProof(len(first), sha(first), output=output)
    checked(first[:2])
    checked(first[2:]+b'new data')
    checked(b'more')
    checked.finish()
    assert output.getvalue() == first


@pytest.mark.parametrize("wanted,data", [(b'old\n', b'new\n'), (b'old\n', b'old'), (b'old', b'old\n')])
def test_prefix_refuses_changed_missing_or_mid_record_bytes(wanted, data):
    checked = prefix.PrefixProof(len(wanted), sha(wanted))
    checked(data)
    with pytest.raises(ValueError, match="exact complete-record"):
        checked.finish()


def test_old_alias_retirement_rejects_live_unexpected_and_linked_inodes(tmp_path, monkeypatch):
    a, b, live = (tmp_path / n for n in ('first', 'second', 'live'))
    a.write_bytes(b'old\n')
    os.link(a, b)
    live.write_bytes(b'new\n')
    monkeypatch.setattr(retire, 'SIZE', a.stat().st_size)
    generation, blocks = retire.validate_aliases((a, b), live)
    assert blocks > 0 and generation[1] == a.stat().st_ino
    with pytest.raises(ValueError, match="active, redirected"):
        retire.validate_aliases((a,b), a)
    os.link(a, tmp_path/'unknown')
    with pytest.raises(ValueError, match="other hardlinks"):
        retire.validate_aliases((a,b), live)


def test_cleanup_readback_binds_the_live_committed_generation(tmp_path):
    old = tmp_path/'seed'/'signals.jsonl'
    old.parent.mkdir()
    live = tmp_path/'signals.jsonl'
    sealed = b'{"day":1}\n' * 20000
    old.write_bytes(sealed)
    journal.stage_sparse_signal_journal(old, live, sealed_prefix_bytes=len(sealed),
                                        expected_generation=journal._generation(old.stat()))
    journal.append_paper_journal(live, b'{"day":2}\n', require_line_boundary=True)
    before = journal.JournalSnapshot(live, minimum_offset=len(sealed)-1)
    readback = retire._committed_signal_readset(live, before)
    assert readback['head'] == before.head and len(readback['ranges']) == 3
    journal.append_paper_journal(live, b'{"day":3}\n', require_line_boundary=True)
    with pytest.raises(OSError, match="head changed"):
        retire._committed_signal_readset(live, before)
