"""Layout-only exchange, independent backup admission and rollback."""
import json
from pathlib import Path
import tempfile

import pytest

from stockagent.live import paper_journal as journal, paper_recovery as recovery, paper_signal_tiering as tier


@pytest.fixture
def staged_layout(tmp_path):
    live, work, seed, candidate = (tmp_path / name for name in ("live", "work", "seed", "closed"))
    for path in (live, work, seed, candidate):
        path.mkdir(mode=0o700)
    history = b'{"session_date":"2026-11-18","target_weight":0.5}\n' * 200
    closed = b'{"session_date":"2026-11-19","target_weight":0.1}\n' * 70
    signals = live / "signals.jsonl"
    signals.write_bytes(history)
    starter = journal.stage_sparse_signal_journal(signals, seed / signals.name, sealed_prefix_bytes=len(history),
                                                   expected_generation=tier._member(signals))
    with signals.open("ab") as stream:
        stream.write(closed)
    witness = journal.verify_raw_signal_prefix(signals, prefix_bytes=len(history), expected_generation=tier._member(signals))
    target = candidate / signals.name
    proof = journal.stage_signal_journal_successor(signals, seed / signals.name, target, sealed_prefix_bytes=len(history + closed),
                                                  parent_readback=starter, source_prefix=witness)
    proof.update(candidate=str(target), source_prefix_readback=witness)
    other = live / "orders.jsonl"
    other.write_bytes(b'{"order":"test orders stay unchanged"}\n')
    journal.publish_snapshot(other, operation="seed")
    # Require a physically distinct filesystem for the independent oracle.
    if not Path("/dev/shm").is_dir() or Path("/dev/shm").stat().st_dev == live.stat().st_dev:
        pytest.skip("requires an independent tmpfs for the tiny archive fixture")
    with tempfile.TemporaryDirectory(dir="/dev/shm") as temporary:
        e = Path(temporary) / "backup"
        archive = recovery.prepare_archive(candidate, e)
        recovery.restore_archive(e, Path(temporary) / "oracle")
        accepted = {"state": "independent_current_signal_member_restored_not_promoted", "independent_restore_verified": True,
                    "scoped_to_signal_member": True, "backup": str(e), "logical_bytes": proof["logical_bytes"],
                    "head_sha256": proof["head_sha256"], "archive_sha256": archive["archive_sha256"],
                    "logical_sha256": archive["files"][signals.name]["sha256"],
                    "archive_generation": list(tier._member(e / "original.zip")),
                    "manifest_generation": list(tier._member(e / "manifest.json"))}
        yield live, work, proof, accepted, history + closed


def test_install_retains_original_and_restarts_append_on_same_closed_head(staged_layout):
    live, work, stage, restore, original = staged_layout
    signals = live / "signals.jsonl"
    input_generation = tier._member(signals)
    order_layout = journal._pointer(live / "orders.jsonl")
    plan = tier.stage_install(live, work, stage, restore)
    assert signals.read_bytes() == original and tier._member(signals) == input_generation
    assert not journal.managed(signals)
    result = tier.install_stopped(work)
    retained = Path(plan["incoming"])
    assert result["state"] == "installed_waiting_native_acceptance" and retained.read_bytes() == original
    assert signals.stat().st_blocks == 0 and journal.recover_pending_journal_heads(live) == []
    with journal.open_paper_journal(signals) as stream:
        assert stream.read() == original
    assert journal._pointer(live / "orders.jsonl") == order_layout
    extension = b'{"session_date":"2026-11-20","target_weight":0.2}\n'
    held = retained.with_name("hidden-for-isolated-append-audit.jsonl")
    retained.rename(held)
    assert not retained.exists()
    journal.append_paper_journal(signals, extension, require_line_boundary=True)
    assert journal.recover_pending_journal_heads(live) == []
    with journal.open_paper_journal(signals) as stream:
        assert stream.read() == original + extension
    held.rename(retained)
    with pytest.raises(OSError, match="history already advanced"):
        tier.rollback_stopped(work)
    assert retained.read_bytes() == original


@pytest.mark.parametrize("changed", ("append", "encoded_chunk"))
def test_early_raw_retirement_requires_exact_closed_and_readable_object_set(staged_layout, changed):
    from scripts.retire_tw_signal_tier_original import verify_exact_installed_closed_prefix

    live, work, stage, restore, original = staged_layout
    tier.stage_install(live, work, stage, restore)
    plan = tier.install_stopped(work)
    source = live / "signals.jsonl"
    snapshot = journal.JournalSnapshot(source)
    receipt = verify_exact_installed_closed_prefix(source, snapshot, plan)
    assert receipt["closed_prefix_bytes"] == len(original)
    assert receipt["additional_e_restore_performed"] is False
    if changed == "append":
        journal.append_paper_journal(source, b'{"session_date":"2026-11-20"}\n')
        snapshot = journal.JournalSnapshot(source)
    else:
        member = live / journal.DIRECTORY / (snapshot.chunks[0]["sha256"] + ".zst")
        member.unlink()
    with pytest.raises(OSError):
        verify_exact_installed_closed_prefix(source, snapshot, plan)
    assert Path(plan["incoming"]).read_bytes() == original


def test_failed_pointer_publication_cannot_expose_holes_and_can_restore_raw(staged_layout, monkeypatch):
    live, work, stage, restore, original = staged_layout
    signals = live / "signals.jsonl"
    tier.stage_install(live, work, stage, restore)
    with monkeypatch.context() as patch:
        def crash(*args, **kwargs):
            raise OSError("injected pointer publication failure")
        patch.setattr(journal, "_write_projection_head", crash)
        with pytest.raises(OSError, match="injected"):
            tier.install_stopped(work)
    assert journal.managed(signals) and signals.stat().st_blocks == 0
    with pytest.raises(OSError):
        with journal.open_paper_journal(signals):
            pytest.fail("holes reached a legacy reader")
    rolled = tier.rollback_stopped(work)
    assert rolled["state"] == "rolled_back_before_new_append"
    assert not journal.managed(signals) and signals.read_bytes() == original


def test_disallows_missing_or_changed_backup(staged_layout):
    live, work, stage, restore, original = staged_layout
    with pytest.raises(ValueError, match="independently restored"):
        tier.stage_install(live, work, stage, {**restore, "independent_restore_verified": False})
    assert not list(work.iterdir()) and (live / "signals.jsonl").read_bytes() == original
    tier.stage_install(live, work, stage, restore)
    (Path(restore["backup"]) / "manifest.json").touch()
    with pytest.raises(OSError, match="backup changed"):
        tier.install_stopped(work)
    assert not journal.managed(live / "signals.jsonl")


def test_native_acceptance_protects_other_journals_and_their_heads(staged_layout):
    from scripts.activate_tw_day_trade_signal_tiers import untouched_journals
    from stockagent.live.tw_day_trade_service_sync import paper_journal_generations

    live, work, stage, restore, _original = staged_layout
    previous = {"journals": paper_journal_generations(live)}
    tier.stage_install(live, work, stage, restore)
    tier.install_stopped(work)
    current = {"journals": paper_journal_generations(live)}
    assert previous != current  # raw signal inode, enrolled sentinel, new head
    assert untouched_journals(previous) == untouched_journals(current)
    journal.append_paper_journal(live / "orders.jsonl", b'{"order":"different durable ledger"}\n')
    assert untouched_journals(current) != untouched_journals({"journals": paper_journal_generations(live)})


def test_representation_handoff_reuses_only_exact_session_index_and_projection(staged_layout, tmp_path, monkeypatch):
    from scripts.rebind_tw_signal_tier_read_model import reconcile
    from stockagent.live import tw_day_trade_dashboard as dashboard

    live, work, stage, restore, original = staged_layout
    signal = live / "signals.jsonl"
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(tmp_path))
    index = dashboard._ledger_session_index(signal, recorded_at_fallback=False)
    index_path = dashboard._persistent_ledger_index_path(signal, recorded_at_fallback=False)
    persisted = index_path.read_bytes()
    root = dashboard._detail_session_projection_root(signal, dashboard._SIGNAL_PAGE_COLUMN_TYPES)
    assert index.line_count == 270
    # The exact storage witness depends on the body bytes and the established
    # span receipt, not an eager Parquet decode. One invalid shard is not reused.
    import hashlib
    root.mkdir()
    for day, ranges in index.spans.items():
        body = (root / f"{day}.parquet")
        body.write_bytes(b"unchanged fixture body")
        payload = {"schema_version": dashboard._DETAIL_SESSION_PROJECTION_VERSION, "source": str(signal),
                   "source_identity": list(tier._member(signal)[:2]), "source_lineage": index.lineage,
                   "spans": [list(span) for span in ranges], "source_observed_size": index.observed_size,
                   "source_modified_ns": index.modified_ns, "source_changed_ns": index.changed_ns,
                   "parquet_sha256": (hashlib.sha256(body.read_bytes()).hexdigest() if day == "2026-11-19" else "bad"),
                   "rows": 1}
        (root / f"{day}.json").write_text(json.dumps(payload))
    tier.stage_install(live, work, stage, restore)
    tier.install_stopped(work)
    index_path.write_text(json.dumps({**json.loads(persisted), "prefix_sha256": "f" * 64}))
    with pytest.raises(OSError, match="full-stream SHA"):
        reconcile(work, apply=False)
    index_path.write_bytes(persisted)
    assert reconcile(work, apply=False)["reusable_session_projections"] == 1
    assert index_path.read_bytes() == persisted
    result = reconcile(work, apply=True)
    assert result["state"] == "rebound_verified" and result["logical_size"] == len(original)
    assert result["reused_latest_projection"] and result["historical_jsonl_bytes_reindexed"] == 0
    dashboard._LEDGER_SESSION_INDEX_CACHE.pop((signal.resolve(), False), None)

    def no_history_parse(*args, **kwargs):
        pytest.fail("the proof-bound date index should be a cold disk hit")

    monkeypatch.setattr(dashboard, "_ledger_line_session_date", no_history_parse)
    adopted = dashboard._ledger_session_index(signal, recorded_at_fallback=False)
    assert adopted.spans == index.spans and adopted.line_count == index.line_count
    assert adopted.lineage == index.lineage and adopted.inode != index.inode and adopted.journal_head == stage["head_sha256"]
    assert dashboard._validated_projected_ledger_session_file(signal, index=adopted, session_date="2026-11-18",
                                                             projected_schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES) is None


def test_retirement_rejects_partial_actual_browser_or_native_write_receipt(tmp_path):
    from scripts.retire_tw_signal_tier_original import EXPECTED, require_actual_opening_readback

    path = tmp_path / "actual-readback.json"
    evidence = {"contract": "actual_public_tw_signal_handoff_20261120_v1", "session_date": "2026-11-20",
                "native_post_cutover_write": {"accepted": True, "appended_bytes": 52}}
    complete = {"accepted": True, "on_time": True, "navigation_count_after_initial": 0,
                "per_mode": dict.fromkeys(EXPECTED, {})}
    evidence.update(preopen_0830=complete, opening_0900={**complete, "navigation_count_after_initial": 1})
    path.write_text(json.dumps(evidence))
    with pytest.raises(ValueError, match="opening_0900"):
        require_actual_opening_readback(path)
    evidence.update(opening_0900=complete)
    path.write_text(json.dumps(evidence))
    assert require_actual_opening_readback(path)["native_post_cutover_write"]["appended_bytes"] == 52


def test_retirement_rejects_original_equivalence_when_raw_is_visible_or_release_changes(tmp_path, monkeypatch):
    import hashlib
    from scripts import retire_tw_signal_tier_original as retirement

    releases = {role: tmp_path / f"{role}-release.json" for role in ("public", "engine")}
    for file in releases.values():
        file.write_text('{"state":"pinned"}')
    monkeypatch.setattr(retirement, "configured_release", lambda _root, *, role: releases[role])
    plan = {"head": {"sha256": "a"}, "logical_sha256": "b", "retained_generation": [1, 2, 3]}
    out = tmp_path / "no-original-equivalence.json"
    with pytest.raises(ValueError, match="isolated"):
        retirement.require_no_original_equivalence(tmp_path, plan)

    facts = {"modes": dict.fromkeys(retirement.EXPECTED, {}),
             "sessions": dict.fromkeys(("2026-01-05", "2026-08-13", "2026-11-19"),
                                      dict(signals={"total": 1}, positions={"total": 1}, minute_series_sha256="c"))}
    proof = {"contract": "tw_closed_signals_without_raw_original_v1", "closed_head_sha256": "a",
             "logical_sha256": "b", "hidden_original_generation": [1, 2, 3],
             "private_namespace_mask_verified": False,
             "readback_with_original": facts, "readback_without_original": facts,
             "engine_restart": {"status": "accepted", "inventory_restored_exactly": True,
                                "complete_mode_values_verified": True, "committed_financial_boundary_verified": True,
                                "production_state_modified": False, "production_order_possible": False,
                                "markets": dict.fromkeys(retirement.EXPECTED, {})},
             "releases": {role: {"receipt": str(file), "sha256": hashlib.sha256(file.read_bytes()).hexdigest()}
                          for role, file in releases.items()}}
    out.write_text(json.dumps(proof))
    with pytest.raises(ValueError, match="disagrees"):
        retirement.require_no_original_equivalence(tmp_path, plan)
    proof["private_namespace_mask_verified"] = True
    out.write_text(json.dumps(proof))
    assert retirement.require_no_original_equivalence(tmp_path, plan) == out
    releases["public"].write_text('{"state":"changed"}')
    with pytest.raises(ValueError, match="public code release"):
        retirement.require_no_original_equivalence(tmp_path, plan)
