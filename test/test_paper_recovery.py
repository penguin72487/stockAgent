"""Lossless bytes, bounded-copy clones and fail-closed recovery acceptance."""
import os
import hashlib
import zipfile

import pytest

from stockagent.live import paper_recovery as recovery
from stockagent.live.paper_journal import (
    _generation, open_paper_journal, publish_snapshot, rebind_cloned_journals, stage_sparse_signal_journal,
)


def sample(tmp_path):
    root = tmp_path / "source"
    root.mkdir(mode=0o700)
    (root / "signals.jsonl").write_bytes((b'{"model":"same", "weights":[0.1,0.2]}\n' * 3000) + b'partial')
    (root / "orders.jsonl").write_bytes(b'{"order":1}\n')
    (root / "fills.jsonl").write_bytes(b'{"fill":1}\n')
    (root / "state.json").write_text('{"value":"\u539f\u503c"}')
    (root / "history").mkdir()
    (root / "history/empty").mkdir()
    (root / "history/raw.bin").write_bytes(bytes(range(256)) * 11)
    (root / "quote_broker").mkdir()
    (root / "quote_broker/request.json").write_bytes(b"volatile IPC")
    (root / ".engine.lock").touch()
    return root


def test_large_member_progress_does_not_claim_unverified_bytes(tmp_path, monkeypatch):
    monkeypatch.setattr(recovery, "_PROGRESS_BYTES", 8 << 20)
    root = tmp_path / "original"
    root.mkdir()
    payload = b"A" * (9 << 20)
    (root / "signals.jsonl").write_bytes(payload)
    seen = []
    manifest = recovery.prepare_archive(root, tmp_path / "archive", progress=seen.append)
    for phase in ("packing", "independent_readback"):
        rows = [r for r in seen if r["phase"] == phase]
        assert rows[0]["completed_bytes"] == 0
        assert rows[0]["member_bytes"] == 8 << 20
        assert rows[0]["member_size"] == rows[-1]["completed_bytes"] == len(payload)
    assert manifest["files"]["signals.jsonl"]["sha256"] == hashlib.sha256(payload).hexdigest()


def test_compact_capacity_accounts_only_stored_extents_without_underestimating_block_alignment():
    prefix = (154 << 30) + 13
    observation = {"stored_bytes": 4090 + 512, "logical_bytes": prefix + 4090 + 512,
        "shareable_files": ["hash.json"], "directories": {"journal_heads": {}},
        "files": {"signals.jsonl": {"size": prefix+4090, "stored_offset": prefix},
                  "hash.json":{"size":512}}}
    bounds = recovery.recovery_growth_bounds(observation, allocation_unit=4096)
    assert bounds["stored_bytes"] == 4602
    assert 8192 <= bounds["clone_bytes"] - (1 << 30) < 32768
    assert observation["stored_bytes"] < bounds["archive_bytes"] < observation["logical_bytes"]
    with pytest.raises(ValueError, match="stored inventory"):
        recovery.recovery_growth_bounds({**observation,"stored_bytes":1}, allocation_unit=4096)


def test_archive_cannot_start_if_capacity_inventory_advanced(tmp_path):
    root = sample(tmp_path)
    prior = recovery.inventory(root)
    (root/"fills.jsonl").write_bytes(b'{"fill":2}\n')
    with pytest.raises(OSError, match="changed after capacity admission"):
        recovery.prepare_archive(root,tmp_path/"no-pack",expected_observation=prior)
    assert not (tmp_path/"no-pack").exists()


def test_complete_archive_restores_without_original_names_and_preserves_empty_dirs(tmp_path):
    root = sample(tmp_path)
    before = {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*")
              if p.is_file() and not p.name.startswith(".") and "quote_broker" not in p.parts}
    manifest = recovery.prepare_archive(root, tmp_path / "pack")
    assert manifest["independent_archive_readback"] is True
    assert manifest["archive_bytes"] < manifest["logical_bytes"]
    root.rename(tmp_path / "retained-original-not-needed")
    result = recovery.restore_archive(tmp_path / "pack", tmp_path / "restored")
    assert result["verified_files"] == len(before)
    assert result["status"] == "source_bytes_restored_runtime_rebind_required"
    assert (tmp_path / "restored/history/empty").is_dir()
    assert all((tmp_path / "restored" / k).read_bytes() == v for k, v in before.items())
    assert (tmp_path / "pack/original.zip").stat().st_mode & 0o777 == 0o600
    assert not (tmp_path / "restored/quote_broker").exists()


def test_parallel_unpack_resumes_exact_members_and_rechecks_original_metadata(tmp_path):
    root = sample(tmp_path)
    pack = tmp_path / "pack"
    manifest = recovery.prepare_archive(root, pack)
    target = tmp_path / "partial"
    target.mkdir(mode=0o700)
    copied = target / "orders.jsonl"
    copied.write_bytes((root / "orders.jsonl").read_bytes())
    copied.chmod(0o400)
    old_inode = copied.stat().st_ino
    root.rename(tmp_path / "not-used-for-restore")
    progress = []
    result = recovery.restore_archive(pack, target, resume_unpack=True, workers=3, progress=progress.append)
    assert result["verified_files"] == len(manifest["files"])
    assert copied.stat().st_ino == old_inode
    for name, metadata in manifest["files"].items():
        path = target / name
        assert hashlib.sha256(path.read_bytes()).hexdigest() == metadata["sha256"]
        assert path.stat().st_mtime_ns == metadata["mtime_ns"]
        assert path.stat().st_mode & 0o777 == metadata["mode"]
    assert progress[-1]["resumed_members"] == 1
    assert progress[-1]["files"] == len(manifest["files"])


@pytest.mark.parametrize("condition", ["truncated", "same_size_tampering", "redirect", "unknown", "hardlink"])
def test_resume_rejects_unproven_members_without_overwriting_them(tmp_path, condition):
    root = sample(tmp_path)
    pack = tmp_path / "pack"
    recovery.prepare_archive(root, pack)
    target = tmp_path / "partial"
    target.mkdir(mode=0o700)
    copied = target / "fills.jsonl"
    if condition == "redirect":
        copied.symlink_to(root / "fills.jsonl")
    elif condition == "unknown":
        copied = target / ".unknown"
        copied.touch()
    elif condition == "hardlink":
        os.link(root / "fills.jsonl", copied)
    elif condition == "same_size_tampering":
        copied.write_bytes((root / "fills.jsonl").read_bytes().replace(b"1", b"9"))
    else:
        copied.write_bytes(b"partial")
    original = copied.lstat()
    data = copied.read_bytes()
    with pytest.raises(ValueError, match="restored paper member differs|unexpected or aliased member"):
        recovery.restore_archive(pack, target, resume_unpack=True, workers=3)
    assert copied.lstat().st_ino == original.st_ino
    assert copied.read_bytes() == data


def test_selective_clone_does_not_copy_signal_bytes_and_independent_archive_survives_append(tmp_path):
    root = sample(tmp_path)
    original = (root / "signals.jsonl").read_bytes()
    manifest = recovery.prepare_archive(root, tmp_path / "pack")
    clone = tmp_path / "candidate"
    proof = recovery.clone_candidate(root, clone, manifest)
    assert proof["shared_bytes"] == len(original)
    assert proof["physical_copy_bytes"] == manifest["logical_bytes"] - len(original)
    assert (clone / "signals.jsonl").samefile(root / "signals.jsonl")
    assert not (clone / "orders.jsonl").samefile(root / "orders.jsonl")
    recovery.validate_shared_observations(root, clone, proof)
    (clone / "orders.jsonl").write_bytes(b"isolated financial candidate")
    assert (root / "orders.jsonl").read_bytes() == b'{"order":1}\n'
    with (clone / "signals.jsonl").open("ab") as stream:
        stream.write(b"later append")
    with pytest.raises(OSError, match="unexpectedly changed"):
        recovery.validate_shared_observations(root, clone, proof)
    recovery.restore_archive(tmp_path / "pack", tmp_path / "restored")
    assert (tmp_path / "restored/signals.jsonl").read_bytes() == original


def test_managed_signals_are_never_shared_or_underbudgeted(tmp_path):
    root = sample(tmp_path)
    publish_snapshot(root / "signals.jsonl", operation="seed")
    inventory = recovery.inventory(root)
    assert "signals.jsonl" not in inventory["shareable_files"]
    manifest = recovery.prepare_archive(root, tmp_path / "pack")
    clone = tmp_path / "candidate"
    proof = recovery.clone_candidate(root, clone, manifest)
    assert "signals.jsonl" not in proof["shared_generations"]
    assert proof["physical_copy_bytes"] == manifest["logical_bytes"] - proof["shared_bytes"]
    result = rebind_cloned_journals(root, clone)
    assert result["signals.jsonl"]["verified_bytes"] == (root / "signals.jsonl").stat().st_size
    with open_paper_journal(clone / "signals.jsonl", "rb") as stream:
        assert stream.read() == (root / "signals.jsonl").read_bytes()


def test_fixed_capture_can_restore_directly_from_D_carrier_without_original_trees(tmp_path):
    from stockagent.live import paper_journal as journal

    before = sample(tmp_path)
    source = before/"signals.jsonl"
    raw = b'{"fixed":"original_2026-11-27"}\n' * 700
    source.write_bytes(raw)
    staged = tmp_path/"complete-sparse-capture"
    staged.mkdir(mode=0o700)
    stage_sparse_signal_journal(source,staged/source.name,sealed_prefix_bytes=len(raw),
                                expected_generation=_generation(source.stat()))
    (staged/"fills.jsonl").write_text('{"trade":"original"}\n')
    journal.publish_snapshot(staged/"fills.jsonl",operation="seed")
    pointers={name:journal._pointer(staged/name) for name in ("signals.jsonl","fills.jsonl")}
    captured={"contract":"fixed_committed_paper_restore_v1","staged":str(staged),
              "source_pointers":pointers,"signal_logical_sha256":hashlib.sha256(raw).hexdigest(),
              "fence":{"journals":{name:p["source_generation"] for name,p in pointers.items()}}}
    archive=tmp_path/"compact"
    manifest=recovery.prepare_archive(staged,archive,fixed_signal_capture=captured)
    before.rename(tmp_path/"unreachable-live")
    staged.rename(tmp_path/"unreachable-staging")
    direct=tmp_path/"000D-cas-object"
    (archive/"original.zip").rename(direct)
    restored=tmp_path/"restored-from-D"
    recovery.restore_archive_file(direct,manifest,restored,workers=3)
    rebound=recovery.rebind_fixed_restore(restored,manifest,pointers)
    assert rebound["signals.jsonl"]["logical_bytes"]==len(raw)
    assert set(rebound)==set(pointers)
    with journal.open_paper_journal(restored/source.name,"rb") as stream:
        assert stream.read()==raw
    with journal.open_paper_journal(restored/"fills.jsonl","rb") as stream:
        assert stream.read()==b'{"trade":"original"}\n'
    with pytest.raises(ValueError,match="not the original exact head"):
        recovery.rebind_fixed_restore(restored,manifest,
            {**pointers,"signals.jsonl":{**pointers["signals.jsonl"],"head":{"sha256":"1"*64}}})


def test_filesystem_commit_reuses_exact_partial_members_and_requires_final_barrier(tmp_path, monkeypatch):
    from stockagent.data_sync import workspace_relocation

    source = sample(tmp_path)
    archive = tmp_path / "carrier"
    manifest = recovery.prepare_archive(source, archive)
    target = tmp_path / "partial"
    target.mkdir(mode=0o700)
    orders = target / "orders.jsonl"
    orders.write_bytes((source / "orders.jsonl").read_bytes())
    original_inode = orders.stat().st_ino
    syncs = []

    def filesystem_barrier(root):
        assert root == target
        assert orders.stat().st_ino == original_inode
        for name, member in manifest["files"].items():
            value = root / name
            assert recovery._hash(value) == member["sha256"]
            assert value.stat().st_mtime_ns == member["mtime_ns"]
        syncs.append(root)

    monkeypatch.setattr(workspace_relocation, "sync_filesystem", filesystem_barrier)
    result = recovery.restore_archive_file(archive / "original.zip", manifest, target,
        resume_unpack=True, workers=3, filesystem_commit=True)
    assert len(syncs) == 1 and result["durability"] == "completed_private_filesystem_sync"
    assert result["verified_files"] == len(manifest["files"])

    def failed_barrier(_):
        raise OSError("device did not commit")

    monkeypatch.setattr(workspace_relocation, "sync_filesystem", failed_barrier)
    with pytest.raises(OSError, match="did not commit"):
        recovery.restore_archive_file(archive / "original.zip", manifest, tmp_path / "uncommitted",
            filesystem_commit=True)
    orders.write_bytes(b"same-length-ish invalid material")
    with pytest.raises(ValueError, match="restored paper member differs"):
        recovery.restore_archive_file(archive / "original.zip", manifest, target,
            resume_unpack=True, filesystem_commit=True)
    assert orders.read_bytes() == b"same-length-ish invalid material"


@pytest.mark.parametrize("has_tail", [False, True])
def test_sealed_recovery_packs_no_inert_prefix_and_restores_without_original(tmp_path, has_tail):
    dense = sample(tmp_path)
    root = tmp_path / "thin"
    root.mkdir(mode=0o700)
    history = b'{"session_date":"2026-11-18","weight":-0.0}\n' * 4096
    tail = b'{"session_date":"2026-11-19","weight":null}\n' if has_tail else b""
    incoming = dense / "signals.jsonl"
    incoming.write_bytes(history + tail)
    stage_sparse_signal_journal(incoming, root / "signals.jsonl", sealed_prefix_bytes=len(history),
                                expected_generation=_generation(incoming.stat()))
    (root / "state.json").write_bytes(b'{"paper":true}')
    destination = tmp_path / "pack"
    manifest = recovery.prepare_archive(root, destination)
    assert manifest["contract"] == recovery.SPARSE_CONTRACT
    assert manifest["logical_bytes"] - manifest["stored_bytes"] == len(history)
    assert manifest["files"]["signals.jsonl"]["sha256"] == hashlib.sha256(history + tail).hexdigest()
    with zipfile.ZipFile(destination / "original.zip") as packed:
        assert packed.read("signals.jsonl") == tail
    clone = tmp_path / "candidate"
    proof = recovery.clone_candidate(root, clone, manifest)
    assert proof["physical_copy_bytes"] == manifest["stored_bytes"] - proof["shared_bytes"]
    rebind_cloned_journals(root, clone)
    assert (clone / "signals.jsonl").stat().st_blocks * 512 < len(history) // 8
    with open_paper_journal(clone / "signals.jsonl") as journal:
        assert journal.read() == history + tail
    root.rename(tmp_path / "retained-not-used")
    dense.rename(tmp_path / "dense-not-used")
    restored = tmp_path / "restored"
    decoded = []
    recovery.restore_archive(destination, restored, observe_signal=decoded.append)
    assert b"".join(decoded) == history + tail
    assert (restored / "state.json").read_bytes() == b'{"paper":true}'
    assert (restored / "signals.jsonl").stat().st_blocks * 512 < len(history) // 8
    with open_paper_journal(restored / "signals.jsonl") as journal:
        assert journal.read() == history + tail


def test_logical_signal_observer_requires_sparse_archive(tmp_path):
    root = sample(tmp_path)
    recovery.prepare_archive(root, tmp_path / "pack")
    with pytest.raises(ValueError, match="observer requires a sparse"):
        recovery.restore_archive(tmp_path / "pack", tmp_path / "restored", observe_signal=lambda _: None)
    assert not (tmp_path / "restored").exists()


def _signal_supplement_inputs(tmp_path, *, rewrite_prefix=False):
    root = sample(tmp_path)
    source = root / "signals.jsonl"
    prefix = b'{"symbol":"0050","weight":-0.0}\n' * 1024
    suffix = b'{"symbol":"2330","weight":null}\n' * 256
    source.write_bytes(prefix)
    base = tmp_path / "base"
    recovery.prepare_archive(root, base)
    _, identity = recovery._before_image_identity(base)
    base_proof = {"contract": "paper_base_archive_fresh_full_readback_v1", "archive_directory": str(base),
                  **identity, **recovery.verify_archive(base)}
    if rewrite_prefix:
        prefix = prefix.replace(b"0050", b"0051")
    source.write_bytes(prefix + suffix)
    source_proof = {"contract": "paper_prior_signal_original_sha_readonly_v1", "source": str(source),
                    "source_generation": list(_generation(source.stat())), "prefix_size": len(prefix),
                    "retained_source_size": len(prefix + suffix), "tail_bytes": len(suffix),
                    "manifest_sha256": identity["manifest_sha256"],
                    "observed_prefix_sha256": hashlib.sha256(prefix).hexdigest(),
                    "logical_sha256": hashlib.sha256(prefix + suffix).hexdigest(),
                    "tail_sha256": hashlib.sha256(suffix).hexdigest()}
    return root, source, base, source_proof, base_proof, prefix, suffix


def test_backup_supplement_stores_only_missing_signal_tail_and_recovers_exact_history(tmp_path):
    root, source, base, source_proof, base_proof, prefix, tail = _signal_supplement_inputs(tmp_path)
    supplement = tmp_path / "tail"
    receipt = recovery.prepare_signal_tail_backup(source, base, supplement,
        source_proof=source_proof, base_proof=base_proof)
    assert receipt["tail"]["size"] == len(tail) and receipt["logical_bytes"] == len(prefix + tail)
    assert not receipt["retirement_authorized"]
    with zipfile.ZipFile(supplement / "signals-tail.zip") as archive:
        assert archive.namelist() == ["signals-tail.jsonl"]
        assert archive.read("signals-tail.jsonl") == tail
    root.rename(tmp_path / "original-not-available")
    rows = []
    proof = recovery.verify_signal_tail_backup(base, supplement, consume=rows.append)
    assert proof["restorable_without_original_signal_inode"] and b"".join(rows) == prefix + tail
    with (supplement / "signals-tail.zip").open("r+b") as handle:
        handle.write(b"INVALID")
    with pytest.raises(ValueError, match="ZIP identity"):
        recovery.verify_signal_tail_backup(base, supplement)


@pytest.mark.parametrize("invalid", ["rewritten_prefix", "changed_source_after_proof", "old_backup_generation"])
def test_backup_supplement_refuses_unproven_append_before_allocating(tmp_path, invalid):
    _, source, base, source_proof, base_proof, _, _ = _signal_supplement_inputs(
        tmp_path, rewrite_prefix=invalid == "rewritten_prefix")
    if invalid == "changed_source_after_proof":
        with source.open("ab") as handle:
            handle.write(b"unverified append\n")
    if invalid == "old_backup_generation":
        path = base / "manifest.json"
        os.utime(path, None)
    destination = tmp_path / "tail"
    with pytest.raises(ValueError, match="independent proofs"):
        recovery.prepare_signal_tail_backup(source, base, destination,
            source_proof=source_proof, base_proof=base_proof)
    assert not destination.exists()


@pytest.mark.parametrize("mutation", ["append", "same_size", "replace", "new_member"])
def test_clone_refuses_any_unknown_source_generation(tmp_path, mutation):
    root = sample(tmp_path)
    manifest = recovery.prepare_archive(root, tmp_path / "pack")
    path = root / "signals.jsonl"
    if mutation == "append":
        with path.open("ab") as stream:
            stream.write(b"extra")
    elif mutation == "same_size":
        with path.open("r+b") as stream:
            stream.write(b"changed")
    elif mutation == "replace":
        other = root / "replacement"
        other.write_bytes(path.read_bytes())
        os.replace(other, path)
    else:
        (root / "new-member").touch()
    with pytest.raises(OSError, match="source changed"):
        recovery.clone_candidate(root, tmp_path / "candidate", manifest)
    assert not (tmp_path / "candidate").exists()


def test_source_change_during_pack_has_no_success_manifest(tmp_path):
    root = sample(tmp_path)
    mutated = False

    def mutate(progress):
        nonlocal mutated
        if not mutated:
            (root / "state.json").write_bytes(b"concurrent writer")
            mutated = True

    with pytest.raises((OSError, RuntimeError), match="changed"):
        recovery.prepare_archive(root, tmp_path / "pack", progress=mutate)
    assert not (tmp_path / "pack/manifest.json").exists()
    assert (tmp_path / "pack/original.zip").exists()  # preserve the failed attempt


def test_corrupt_backup_is_rejected_before_restore_target_exists(tmp_path):
    root = sample(tmp_path)
    recovery.prepare_archive(root, tmp_path / "pack")
    pack = tmp_path / "pack/original.zip"
    with pack.open("r+b") as stream:
        stream.write(b"corrupt")
    with pytest.raises(ValueError, match="identity"):
        recovery.restore_archive(tmp_path / "pack", tmp_path / "restored")
    assert not (tmp_path / "restored").exists()


@pytest.mark.parametrize("key", ["../escape", "/absolute", "history/../../escape", "history//double"])
def test_manifest_path_traversal_is_rejected(tmp_path, key):
    root = sample(tmp_path)
    manifest = recovery.prepare_archive(root, tmp_path / "pack")
    item = manifest["files"].pop("signals.jsonl")
    manifest["files"][key] = item
    with pytest.raises(ValueError, match="unsafe"):
        recovery.verify_archive(tmp_path / "pack", manifest)


def test_incomplete_or_redirected_beforeimage_is_not_clone_authority(tmp_path):
    root = sample(tmp_path)
    manifest = recovery.prepare_archive(root, tmp_path / "pack")
    unverified = {**manifest, "independent_archive_readback": False}
    with pytest.raises(ValueError, match="verified independent"):
        recovery.clone_candidate(root, tmp_path / "candidate", unverified)
    with pytest.raises(ValueError, match="external sibling"):
        recovery.clone_candidate(root, root / "recursive", manifest)
    redirected = root / "history/redirect"
    redirected.symlink_to(root / "state.json")
    with pytest.raises(ValueError, match="not a regular"):
        recovery.inventory(root)


def test_pack_cannot_be_created_inside_its_own_source_or_overwrite_existing(tmp_path):
    root = sample(tmp_path)
    with pytest.raises(ValueError, match="inside its source"):
        recovery.prepare_archive(root, root / "pack")
    recovery.prepare_archive(root, tmp_path / "pack")
    with pytest.raises(FileExistsError):
        recovery.prepare_archive(root, tmp_path / "pack")


def test_only_readonly_hash_verified_cas_objects_share_storage(tmp_path):
    root = sample(tmp_path)
    objects = root / "journal_objects"
    objects.mkdir()
    body = b"original immutable object"
    digest = hashlib.sha256(body).hexdigest()
    path = objects / (digest + ".json")
    path.write_bytes(body)
    path.chmod(0o400)
    unknown = objects / "unknown.json"
    unknown.write_bytes(b"not a CAS object")
    manifest = recovery.prepare_archive(root, tmp_path / "pack")
    proof = recovery.clone_candidate(root, tmp_path / "candidate", manifest)
    assert (tmp_path / "candidate/journal_objects" / path.name).samefile(path)
    assert not (tmp_path / "candidate/journal_objects/unknown.json").samefile(unknown)
    recovery.validate_shared_observations(root, tmp_path / "candidate", proof)


def test_corrupt_readonly_cas_does_not_get_a_successful_backup_receipt(tmp_path):
    root = sample(tmp_path)
    (root / "journal_objects").mkdir()
    path = root / "journal_objects" / ("a" * 64 + ".json")
    path.write_bytes(b"not the declared content address")
    path.chmod(0o400)
    with pytest.raises(ValueError, match="address differs"):
        recovery.prepare_archive(root, tmp_path / "pack")
    assert not (tmp_path / "pack/manifest.json").exists()
