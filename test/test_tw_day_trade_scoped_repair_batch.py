import hashlib
import json
from contextlib import nullcontext
from copy import deepcopy
from dataclasses import replace
from datetime import date

import pytest

from scripts import prepare_tw_day_trade_scoped_repair_batch as batch
from scripts import repair_tw_day_trade_flat_opening as repair
from stockagent.live import paper_journal
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
from test_tw_day_trade_simulation import _now, _spec


def _digest(data):
    return hashlib.sha256(data).hexdigest()


@pytest.mark.parametrize("broken", [None, "mismatched_bytes", "shared_inode"])
def test_resume_clone_reuses_only_verified_independent_bytes_and_defers_exact_archive(tmp_path, broken):
    live, candidate = tmp_path / "live", tmp_path / "candidate"
    live.mkdir()
    candidate.mkdir()
    (live / "marks.jsonl").write_bytes(b'{"a":1}\n')
    if broken == "shared_inode":
        (candidate / "marks.jsonl").hardlink_to(live / "marks.jsonl")
    else:
        (candidate / "marks.jsonl").write_bytes(b'{"a":2}\n' if broken else b'{"a":1}\n')
    recent, older = (live / "position_history" / d for d in ("2026-11-25", "2026-11-24"))
    for path in (recent, older):
        path.mkdir(parents=True)
        (path / "mode.json").write_bytes(b"{}")
    if broken:
        with pytest.raises(RuntimeError, match="resume"):
            batch.clone_paper_repair_source(live, candidate, lambda _: None,
                resume=True, deferred_archive_date="2026-11-25")
        return
    copied = []
    proof = batch.clone_paper_repair_source(live, candidate, copied.append,
        resume=True, deferred_archive_date="2026-11-25")
    assert proof["reused_members"] == 1
    assert sum(copied) == 2
    assert not (candidate / "position_history/2026-11-25").exists()
    assert (candidate / "position_history/2026-11-24/mode.json").read_bytes() == b"{}"
    batch.verify_paper_repair_prefixes(candidate, proof, journals=("marks.jsonl",))


@pytest.mark.parametrize("thin", [False, True])
def test_managed_clone_combines_stored_hash_and_immutable_readback(tmp_path, monkeypatch, thin):
    live, candidate, before = [tmp_path / name for name in ("live", "candidate", "before")]
    for directory in (live, candidate, before):
        directory.mkdir()
    history, hot = b'{"old":1}\n' * 501, b'{"hot":2}\n' * 300
    offset = len(history) if thin else 0
    source, target = live / "signals.jsonl", candidate / "signals.jsonl"
    if thin:
        dense = before / source.name
        dense.write_bytes(history + hot)
        paper_journal.stage_sparse_signal_journal(dense, source, sealed_prefix_bytes=offset,
                                                 expected_generation=batch._generation(dense.stat()))
    else:
        source.write_bytes(history + hot)
        paper_journal.publish_snapshot(source, operation="seed")
    expected = _digest((history + hot)[offset:])
    real_hash = batch._raw_hash
    with monkeypatch.context() as context:
        def no_second_target_read(path, start, end):
            assert path != target
            return real_hash(path, start, end)

        context.setattr(batch, "_raw_hash", no_second_target_read)
        result = batch.clone_paper_repair_source(live, candidate, lambda _: None)
    copied = result["copied_source_proofs"][source.name]
    assert copied["bytes"] == len(history + hot)
    assert copied.get("stored_suffix_sha256", copied.get("sha256")) == expected
    assert source.stat().st_ino != target.stat().st_ino
    batch.verify_paper_repair_prefixes(candidate, result, journals=(source.name,))
    with paper_journal.open_paper_journal(target) as stream:
        assert stream.read() == history + hot


@pytest.mark.parametrize("managed", [False, True])
def test_private_append_retains_exact_prefix_and_immutable_journal(tmp_path, managed):
    source = tmp_path / "candidate" / "signals.jsonl"
    target = tmp_path / "merged" / "signals.jsonl"
    source.parent.mkdir()
    target.parent.mkdir()
    old, new = b'{"old":1}\n', b'{"new":2}\n'
    source.write_bytes(new)
    target.write_bytes(old)
    if managed:
        paper_journal.publish_snapshot(target, operation="seed")
    capacity = []
    assert batch._append_pinned(source, target, _digest(new), capacity.append) == len(new)
    with paper_journal.open_paper_journal(target) as handle:
        assert handle.read() == old + new
    assert sum(capacity) == len(new)


def test_private_append_rejects_torn_source_prefix_before_writing(tmp_path):
    source, target = tmp_path / "source", tmp_path / "signals.jsonl"
    source.write_bytes(b'{"new":2}\n')
    target.write_bytes(b'{"old":1}')
    with pytest.raises(RuntimeError, match="torn final row"):
        batch._append_pinned(source, target, _digest(source.read_bytes()), lambda _: None)
    assert target.read_bytes() == b'{"old":1}'


def test_private_append_rejects_candidate_changed_since_audit(tmp_path):
    source, target = tmp_path / "source", tmp_path / "signals.jsonl"
    source.write_bytes(b'{"new":2}\n')
    target.write_bytes(b'{"old":1}\n')
    with pytest.raises(RuntimeError, match="changed during append"):
        batch._append_pinned(source, target, _digest(b'different'), lambda _: None)
    # Failed bytes are confined to this disposable candidate, never the live ledger.


def test_inventory_rejects_symlinks_and_ignores_only_volatile_state(tmp_path):
    (tmp_path / "financial.jsonl").write_text("{}\n")
    (tmp_path / "state.json").write_text("{}")
    (tmp_path / "quote_broker").mkdir()
    (tmp_path / "quote_broker" / "request.json").write_text("{}")
    assert set(batch._inventory(tmp_path)) == {"financial.jsonl"}
    (tmp_path / "redirect").symlink_to(tmp_path / "financial.jsonl")
    with pytest.raises(RuntimeError, match="symlink"):
        batch._inventory(tmp_path)


@pytest.mark.parametrize("defect", ["position", "unknown_quantity", "divergence", "commit", "not_paper"])
def test_flat_gate_fails_closed(defect):
    state = {"production_order_possible": False,
             "modes": {"m": {"positions": {"p": {"signed_shares": 0}}}}}
    if defect == "position":
        state["modes"]["m"]["positions"]["p"]["signed_shares"] = 1000
    elif defect == "unknown_quantity":
        state["modes"]["m"]["positions"]["p"]["signed_shares"] = None
    elif defect == "divergence":
        state["modes"]["m"]["ledger_state_divergence"] = {"kind": "unknown"}
    elif defect == "commit":
        state["modes"]["m"]["research_terminal_pending_commit"] = True
    else:
        state["production_order_possible"] = True
    with pytest.raises(RuntimeError):
        batch._require_flat(state)


@pytest.fixture
def simple_batch(tmp_path):
    live, merged, source = tmp_path / "live", tmp_path / "merged", tmp_path / "source"
    merged.mkdir()
    source.mkdir()
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    spec = replace(_spec(workspace), market="target")
    engine = TwDayTradeSimulationEngine(live)
    engine.update_readiness([spec], now=_now(8, 45))
    mode = engine.state["modes"]["target"]
    mode.update(session_date="2026-08-12", signal_id="previous", positions={},
                pending_entry_orders={}, pending_reduction_orders={})
    for name in batch.JOURNALS:
        (live / name).touch(exist_ok=True)
        (source / name).write_text(json.dumps({"market": "target", "session_date": "2026-08-13"}) + "\n")
    engine._persist(_now(8, 45))
    original = batch._read_committed_state(live)
    old_mode = original["modes"]["target"]
    new_mode = deepcopy(old_mode)
    new_mode.update(session_date="2026-08-13", signal_id="new", execution_evidence_complete=False)
    manifest = {"market": "target", "sessions": [{"session_date": "2026-08-13"}],
                "anchor": repair._anchor(old_mode), "candidate_final_outcome": repair._outcome(new_mode)}
    candidate = {"manifest": manifest, "candidate": source, "mode": new_mode,
                 "expected_hashes": {name: repair._sha256(source / name) for name in batch.JOURNALS},
                 "manifest_path": "manifest", "candidate_directory": str(source),
                 "manifest_sha256": "m", "source_audit": "a", "source_audit_sha256": "s",
                 "accounting_audit": "b", "accounting_audit_sha256": "t"}
    return live, merged, candidate, original


def test_composition_creates_private_only_successor_and_preserves_original(simple_batch):
    live, merged, candidate, original = simple_batch
    old = {name: (live / name).read_bytes() for name in batch.JOURNALS}
    receipt = batch.compose(live, merged, [candidate], lambda _: None)
    assert receipt["status"] == "candidate_built_not_promoted"
    assert receipt["annual_minute_validation"] == "pending"
    assert batch._read_committed_state(live) == original
    composed = batch._read_committed_state(merged)
    assert composed["modes"]["target"]["session_date"] == "2026-08-13"
    for name in batch.JOURNALS:
        assert (live / name).read_bytes() == old[name]
        assert (merged / name).read_bytes().startswith(old[name])


def test_composition_preserves_thin_signal_archive_and_appends_only_new_bytes(simple_batch, tmp_path):
    live, merged, candidate, _ = simple_batch
    source_root = tmp_path / "dense_seed"
    source_root.mkdir()
    source = source_root / "signals.jsonl"
    history, hot = b'{"market":"earlier"}\n' * 500, b'{"market":"retained"}\n'
    source.write_bytes(history + hot)
    (live / source.name).unlink()  # Only this synthetic fixture's empty file.
    paper_journal.stage_sparse_signal_journal(source, live / source.name,
        sealed_prefix_bytes=len(history), expected_generation=batch._generation(source.stat()))
    old_head = paper_journal.JournalSnapshot(live / source.name).head["sha256"]
    original_engine = TwDayTradeSimulationEngine(live)
    original_engine._persist(_now(9, 0))
    receipt = batch.compose(live, merged, [candidate], lambda _: None)
    before = paper_journal.JournalSnapshot(live / source.name)
    after = paper_journal.JournalSnapshot(merged / source.name)
    assert after.sealed_prefix_bytes == before.sealed_prefix_bytes == len(history)
    assert before.head["sha256"] == old_head
    assert after.extends(old_head, len(history + hot))
    assert receipt["copied_source_proofs"][source.name] == {
        "bytes": len(history + hot), "stored_offset": len(history), "stored_suffix_sha256": _digest(hot),
    }
    appended = (candidate["candidate"] / source.name).read_bytes()
    with paper_journal.open_paper_journal(merged / source.name) as stream:
        assert stream.read() == history + hot + appended


def test_composition_rejects_changed_anchor_without_touching_original(simple_batch):
    live, merged, candidate, original = simple_batch
    candidate["manifest"]["anchor"]["total_equity_twd"] = -1
    writes = []
    with pytest.raises(RuntimeError, match="economic anchor changed"):
        batch.compose(live, merged, [candidate], writes.append)
    assert not writes and not any(merged.iterdir())
    assert batch._read_committed_state(live) == original


@pytest.mark.parametrize("change", ["before", "during_copy"])
def test_retained_account_mismatch_stops_before_any_ledger_append(simple_batch, monkeypatch, change):
    live, merged, candidate, original = simple_batch
    candidate.update(kind="retained_valuation", expected_hashes={"marks.jsonl": "unused"})
    candidate["manifest"]["proof"] = {
        "account_sha256": "incorrect" if change == "before" else repair._digest(original["modes"]["target"]),
    }
    if change == "during_copy":
        changed = deepcopy(original)
        changed["modes"]["target"]["signal_id"] = "concurrent_revision"
        states = iter([original, changed])
        monkeypatch.setattr(batch, "_read_committed_state", lambda _: next(states))
    writes = []
    with pytest.raises(RuntimeError, match="retained financial account changed"):
        batch.compose(live, merged, [candidate], writes.append)
    if change == "before":
        assert not writes and not any(merged.iterdir())
    assert not (merged / "state.json").exists()


def test_composition_rejects_a_moved_live_source(simple_batch, monkeypatch):
    live, merged, candidate, original = simple_batch
    real = batch.shutil.copytree

    def move_source(*args, **kwargs):
        result = real(*args, **kwargs)
        with (live / "events.jsonl").open("a") as handle:
            handle.write('{"market":"outside"}\n')
        return result

    monkeypatch.setattr(batch.shutil, "copytree", move_source)
    with pytest.raises(RuntimeError, match="live ledger changed"):
        batch.compose(live, merged, [candidate], lambda _: None)
    # The injected competing append remains observable; the merger never swaps.
    from stockagent.live.tw_day_trade_service_sync import PaperReadChanged
    with pytest.raises(PaperReadChanged):
        batch._read_committed_state(live)
    assert json.loads((live / "state.json").read_text())["modes"] == original["modes"]


@pytest.mark.parametrize("failure", [None, "busy", "preflight", "after_exchange"])
def test_guarded_application_keeps_a_distinct_original_and_recovers_when_rejected(
        simple_batch, tmp_path, monkeypatch, failure):
    from scripts import audit_tw_day_trade_restart as restart_audit
    from scripts import prepare_tw_day_trade_recovery_batch as operation
    from scripts import reload_tw_day_trade_services_if_flat as reload
    from stockagent.data_sync import cache_capacity, completed_forward_capacity
    from stockagent.live import day_trade_maintenance

    live, _, candidate, original = simple_batch
    old_inode = live.stat().st_ino
    old_journals = {name: (live / name).read_bytes() for name in batch.JOURNALS}
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")
    candidate.update(manifest_path=str(manifest), manifest_sha256=repair._sha256(manifest),
                     minute_source_coverage={"minute_points": 270}, fill_accounting={},
                     manifest={**candidate["manifest"], "source_pins": []})
    monkeypatch.setattr(operation, "_check_application_clock", lambda _, **_context: None)
    monkeypatch.setattr(operation, "enabled_day_trade_markets", lambda _: ["target"])
    monkeypatch.setattr(reload, "STATE_PATH", live / "state.json")
    monkeypatch.setattr(reload, "owner", lambda _: {"ActiveState": "inactive"})
    monkeypatch.setattr(batch, "pin_strict_candidate", lambda *_a, **_k: candidate)
    monkeypatch.setattr(cache_capacity, "_control_directory", lambda _: tmp_path)
    def admit(*_):
        assert failure != "busy", "a held control lease must defer before capacity or cloning"
        return {}

    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", admit)
    monkeypatch.setattr(completed_forward_capacity, "reserve_capacity", lambda *a, **k:
        nullcontext({"other_reserved_growth_bytes": 0, "control_bytes": 0}))
    monkeypatch.setattr(day_trade_maintenance, "control_lease", lambda **_: nullcontext({"acquired": failure != "busy"}))
    monkeypatch.setattr(operation, "_read_native_after_apply", lambda *_: {"native_readback": True})
    monkeypatch.setattr(operation, "_financial_plan", lambda _: (original, {"engine_run_id": "original",
        "previous_discord_run_id": "bot"}) if failure != "preflight" else (_ for _ in ()).throw(
            RuntimeError("pending working order")))
    real_fence = restart_audit.committed_financial_fence

    def fence(root):
        if failure == "after_exchange" and root == live and root.stat().st_ino != old_inode:
            raise RuntimeError("cannot verify successor")
        return real_fence(root)

    monkeypatch.setattr(restart_audit, "committed_financial_fence", fence)
    lifecycle = []
    monkeypatch.setattr(operation.subprocess, "run", lambda args, **_: lifecycle.append(args[1]))
    result_path = tmp_path / "apply.json"

    def apply():
        return operation.apply_verified_batch(date(2026, 8, 13), result_path, manifests=[manifest],
            live=live, markets_dir=tmp_path, expected_markets={"target"}, automatic_postclose=failure == "busy")

    if failure:
        with pytest.raises(RuntimeError, match="control busy|pending working order|cannot verify successor"):
            apply()
        assert json.loads(result_path.read_text())["live_ledger_replaced"] is False
        assert live.stat().st_ino == old_inode
        assert batch._read_committed_state(live) == original
        assert lifecycle == (["stop", "start"] if failure == "after_exchange" else [])
    else:
        result = apply()
        rollback = batch.Path(result["rollback_directory"])
        assert result["status"] == "applied_native_readback_verified"
        assert result["original_executions_preserved"] is True
        assert lifecycle == ["stop", "start"]
        assert rollback.stat().st_ino == old_inode != live.stat().st_ino
        assert batch._read_committed_state(rollback) == original
        assert {name: (rollback / name).read_bytes() for name in batch.JOURNALS} == old_journals
        assert batch._read_committed_state(live)["modes"]["target"]["session_date"] == "2026-08-13"


def test_retained_valuation_candidate_adds_only_mark_delta(simple_batch, tmp_path):
    live, merged, candidate, before = simple_batch
    mode = before["modes"]["target"]
    mark_dir = tmp_path / "retained_marks"
    mark_dir.mkdir()
    mark_file = mark_dir / "marks.jsonl"
    mark_file.write_text('{"market":"target","session_date":"2026-08-12","minute":"2026-08-12T09:02+08:00"}\n')
    original = {name: (live / name).read_bytes() for name in batch.JOURNALS}
    item = {"kind": "retained_valuation", "manifest": {"market": "target",
        "proof": {"account_sha256": repair._digest(mode)}}, "candidate": mark_dir,
        "expected_hashes": {"marks.jsonl": repair._sha256(mark_file)}}
    result = batch.compose(live, merged, [item], lambda _: None)
    assert result["marks_only_markets"] == ["target"] and result["ledger_replayed_markets"] == []
    assert batch._read_committed_state(merged)["modes"] == before["modes"]
    for name in batch.JOURNALS:
        assert (merged / name).read_bytes() == original[name] + (mark_file.read_bytes() if name == "marks.jsonl" else b"")
        assert (live / name).read_bytes() == original[name]
