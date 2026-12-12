import fcntl
import json
import os
import time

import pytest

from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync import materialized_cache as cache
from stockagent.data_sync.packed_snapshots import (
    initialize_packed_layout,
    publish_packed_snapshot,
)


def staging_fixture(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "good.txt").write_text("recoverable")
    (source / "large.txt").write_text("big data" * 1000)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test-node")
    release = publish_packed_snapshot(
        cold, "example", source, pack_buckets=2, loose_file_threshold_bytes=1000
    )
    sid = release.manifest["snapshot_id"]
    hot = tmp_path / "hot"
    name = f".{sid}.partial." + "a" * 32
    target = hot / "example" / name
    target.mkdir(parents=True)
    old = time.time() - 10 * 86400
    for name in ("good.txt", "large.txt"):
        (target / name).write_bytes((source / name).read_bytes())
        os.utime(target / name, (old, old))
    return cold, hot, sid, target, release


def prune(cold, hot, sid, target, *, apply=False):
    return cache.prune_partial_materialization(
        cold,
        hot,
        "example",
        sid,
        target.name,
        receipt_dir=hot / "receipts",
        apply=apply,
    )


def test_partial_dry_run_decodes_both_pack_and_blob_but_deletes_nothing(tmp_path):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    result = prune(cold, hot, sid, target)
    assert result["deleted_files"] == 0
    assert result["independently_decoded_files"] == 2
    assert len(result["selected"]) == 2
    assert (target / "good.txt").exists()


def test_partial_apply_unlinks_only_cold_verified_copy(tmp_path):
    cold, hot, sid, target, release = staging_fixture(tmp_path)
    result = prune(cold, hot, sid, target, apply=True)
    assert result["deleted_files"] == 2
    assert result["deleted_allocated_bytes"] > 0
    assert not target.exists()
    assert all(
        (cold / obj["relpath"]).exists()
        for obj in release.manifest["archive"]["objects"]
    )
    assert (tmp_path / "source/good.txt").read_text() == "recoverable"


def test_unknown_changed_and_young_files_remain(tmp_path):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    (target / "unknown.txt").write_text("unique evidence")
    (target / "good.txt").write_text("different!!")
    old = time.time() - 10 * 86400
    os.utime(target / "good.txt", (old, old))
    os.utime(target / "large.txt", None)
    result = prune(cold, hot, sid, target, apply=True)
    assert result["deleted_files"] == 0
    assert {row["path"] for row in result["kept"]} == {
        "good.txt",
        "unknown.txt",
        "large.txt",
    }
    assert (target / "unknown.txt").read_text() == "unique evidence"


def test_partial_missing_cold_object_fails_closed(tmp_path):
    cold, hot, sid, target, release = staging_fixture(tmp_path)
    (cold / release.manifest["archive"]["objects"][0]["relpath"]).unlink()
    with pytest.raises(SnapshotError, match="not locally complete"):
        prune(cold, hot, sid, target, apply=True)
    assert (target / "good.txt").exists()


def test_partial_corrupt_cold_object_fails_closed(tmp_path):
    cold, hot, sid, target, release = staging_fixture(tmp_path)
    obj = cold / release.manifest["archive"]["objects"][0]["relpath"]
    value = bytearray(obj.read_bytes())
    value[0] ^= 1
    obj.write_bytes(value)
    with pytest.raises(SnapshotError):
        prune(cold, hot, sid, target, apply=True)
    assert (target / "good.txt").exists()


def test_complete_materialization_name_cannot_be_targeted(tmp_path):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    with pytest.raises(SnapshotError, match="staging name"):
        cache.prune_partial_materialization(
            cold, hot, "example", sid, sid, receipt_dir=hot / "receipts", apply=True
        )
    assert target.exists()


def test_partial_active_process_or_pin_blocks(tmp_path, monkeypatch):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    monkeypatch.setattr(cache, "process_references", lambda target: ["pid=1:fd"])
    with pytest.raises(SnapshotError, match="in use"):
        prune(cold, hot, sid, target, apply=True)
    monkeypatch.setattr(cache, "process_references", lambda target: [])
    (hot / "example.pin.json").write_text(
        json.dumps({"manifest": {"snapshot_id": sid}})
    )
    with pytest.raises(SnapshotError, match="pinned"):
        prune(cold, hot, sid, target, apply=True)


def test_partial_fetch_lock_is_nonblocking(tmp_path):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    lock = hot / ".locks" / f"fetch-example-{sid}.lock"
    lock.parent.mkdir()
    with lock.open("a+b") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            prune(cold, hot, sid, target, apply=True)
    assert target.exists()


def test_shared_payload_does_not_claim_freed_space(tmp_path):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    os.link(target / "good.txt", tmp_path / "another-alias.txt")
    result = prune(cold, hot, sid, target, apply=True)
    assert result["deleted_files"] == 1
    assert (target / "good.txt").exists()
    assert any(row["reason"] == "shared-inode-preserve" for row in result["kept"])


def test_unknown_empty_directory_is_preserved(tmp_path):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    (target / "unknown-empty-evidence").mkdir()
    result = prune(cold, hot, sid, target, apply=True)
    assert result["deleted_files"] == 2
    assert (target / "unknown-empty-evidence").is_dir()


def test_redirected_materialized_root_cannot_be_targeted(tmp_path):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    redirected = tmp_path / "hot-alias"
    redirected.symlink_to(hot, target_is_directory=True)
    with pytest.raises(SnapshotError, match="redirected"):
        prune(cold, redirected, sid, target, apply=True)
    assert (target / "good.txt").exists()


def test_file_changed_after_cold_verification_is_preserved(tmp_path, monkeypatch):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    verify = cache.verify_packed_snapshot

    def change_after_proof(*args, **kwargs):
        result = verify(*args, **kwargs)
        (target / "good.txt").write_text("unique changed data")
        return result

    monkeypatch.setattr(cache, "verify_packed_snapshot", change_after_proof)
    result = prune(cold, hot, sid, target, apply=True)
    assert result["deleted_files"] == 1
    assert (target / "good.txt").read_text() == "unique changed data"
    assert {row["reason"] for row in result["kept"]} == {"changed-before-unlink"}


@pytest.mark.parametrize("immediate", [False, True])
def test_young_partial_requires_explicit_manual_age_bypass_and_retains_unknowns(tmp_path, immediate):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    for file in target.iterdir():
        os.utime(file, None)
    (target / "unknown-proof").write_bytes(b"unique evidence")
    result = cache.prune_partial_materialization(cold, hot, "example", sid, target.name,
        receipt_dir=hot / "receipts", apply=True, manual_immediate=immediate)
    assert result["deleted_files"] == (2 if immediate else 0)
    assert result["manual_immediate"] is immediate
    assert result["configured_min_age_days"] == 7
    assert result["effective_min_age_days"] == (0 if immediate else 7)
    assert (target / "unknown-proof").read_bytes() == b"unique evidence"
    assert (tmp_path / "source/good.txt").read_text() == "recoverable"


@pytest.mark.parametrize("flag", [1, "true", None])
def test_partial_manual_mode_requires_explicit_boolean(tmp_path, flag):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    with pytest.raises(SnapshotError, match="explicit booleans"):
        cache.prune_partial_materialization(cold, hot, "example", sid, target.name,
            receipt_dir=hot / "receipts", apply=True, manual_immediate=flag)
    assert (target / "good.txt").exists()


def test_native_partial_reads_cannot_target_unenrolled_cold_namespace(tmp_path):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    with pytest.raises(SnapshotError, match="canonical D authority"):
        cache.prune_partial_materialization(cold, hot, "example", sid, target.name,
            receipt_dir=hot / "receipts", apply=True, manual_immediate=True, d_primary_native_reads=True)
    assert (target / "good.txt").exists()


def test_many_interrupted_copies_share_one_complete_cold_reconstruction(tmp_path, monkeypatch):
    cold, hot, sid, first, release = staging_fixture(tmp_path)
    second = first.parent / (f".{sid}.partial." + "b" * 32)
    second.mkdir()
    for name in ("good.txt", "large.txt"):
        (second / name).write_bytes((first / name).read_bytes())
    (second / "unknown.txt").write_bytes(b"unique evidence")
    verify = cache.verify_packed_snapshot
    calls = []
    def measured_verify(*args, **kwargs):
        calls.append(kwargs)
        return verify(*args, **kwargs)
    monkeypatch.setattr(cache, "verify_packed_snapshot", measured_verify)
    result = cache.prune_partial_materializations(cold, hot, "example", sid,
        [first.name, second.name], receipt_dir=hot / "receipts", apply=True,
        manual_immediate=True)
    assert len(calls) == result["cold_verification_passes"] == 1
    assert calls[0]["reconstruct_all"] is True and "reconstruct_paths" not in calls[0]
    assert result["deleted_files"] == 4 and result["deleted_allocated_bytes"] > 0
    assert not first.exists() and (second / "unknown.txt").read_bytes() == b"unique evidence"
    assert len(result["results"]) == 2
    assert all(row["cold_files_removed"] == row["source_files_removed"] == 0
               for row in result["results"])
    assert all((cold / row["relpath"]).exists() for row in release.manifest["archive"]["objects"])


@pytest.mark.parametrize("change", ["pin", "process", "hardlink"])
def test_batch_rechecks_each_copy_after_cold_proof(tmp_path, monkeypatch, change):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    verify = cache.verify_packed_snapshot
    pinned = []
    monkeypatch.setattr(cache, "_pinned_snapshot_ids", lambda _: set(pinned))
    active = []
    monkeypatch.setattr(cache, "process_references", lambda _: list(active))
    def changed(*args, **kwargs):
        result = verify(*args, **kwargs)
        if change == "pin":
            pinned.append(sid)
        elif change == "process":
            active.append("pid=1:fd")
        else:
            os.link(target / "good.txt", tmp_path / "new-consumer.txt")
        return result
    monkeypatch.setattr(cache, "verify_packed_snapshot", changed)
    if change == "hardlink":
        result = prune(cold, hot, sid, target, apply=True)
        assert result["deleted_files"] == 1
        assert (target / "good.txt").exists()
    else:
        with pytest.raises(SnapshotError, match="referenced or pinned"):
            prune(cold, hot, sid, target, apply=True)
        assert (target / "good.txt").exists() and (target / "large.txt").exists()


@pytest.mark.parametrize("names", [[], ["invalid"], [[], "x"], ["x", "x"], "not-a-list"])
def test_batch_rejects_invalid_scope_before_cold_reads(tmp_path, names):
    cold, hot, sid, target, _ = staging_fixture(tmp_path)
    with pytest.raises(SnapshotError):
        cache.prune_partial_materializations(cold, hot, "example", sid, names,
            receipt_dir=hot / "receipts", apply=True, manual_immediate=True)
    assert (target / "good.txt").exists()


def test_cleanup_progress_is_coalesced_without_losing_terminal_events(tmp_path,monkeypatch):
    cold,hot,sid,target,_=staging_fixture(tmp_path)
    original=cache.verify_packed_snapshot;events=[]
    monkeypatch.setattr(cache.time,'monotonic',lambda:100.)
    def many_updates(*args,**kwargs):
        result=original(*args,**kwargs)
        for count in range(1001):
            kwargs['progress']({'stage':'mock-source-sha','completed_items':count,'total_items':1000})
        return result
    monkeypatch.setattr(cache,'verify_packed_snapshot',many_updates)
    result=cache.prune_partial_materializations(cold,hot,'example',sid,[target.name],
        receipt_dir=hot/'receipts',apply=True,progress=events.append)
    sampled=[row for row in events if row['stage']=='mock-source-sha']
    assert [row['completed_items'] for row in sampled]==[0,1000]
    assert result['deleted_files']==2 and events[-1]['stage']=='partial-copy-retirement'
    retiring=[row for row in events if row['stage']=='partial-copy-file-retirement']
    assert [row['completed_items'] for row in retiring]==[0,2]
    assert retiring[-1]['completed_bytes']==retiring[-1]['total_bytes']==8011


def test_cleanup_reports_real_file_retirement_and_resumes_after_callback_cancellation(tmp_path,monkeypatch):
    cold,hot,sid,target,release=staging_fixture(tmp_path)
    ticks=iter(range(100,100000,2));events=[]
    monkeypatch.setattr(cache.time,'monotonic',lambda:float(next(ticks)))
    def cancel(event):
        events.append(event)
        if event['stage']=='partial-copy-file-retirement' and event['completed_items']==1:
            raise InterruptedError('original owner cancelled at a file boundary')
    with pytest.raises(InterruptedError,match='file boundary'):
        cache.prune_partial_materializations(cold,hot,'example',sid,[target.name],
            receipt_dir=hot/'receipts',apply=True,progress=cancel)
    assert len(list(target.iterdir()))==1
    assert (tmp_path/'source/good.txt').read_text()=='recoverable'
    assert all((cold/obj['relpath']).is_file() for obj in release.manifest['archive']['objects'])
    assert [r['completed_items'] for r in events if r['stage']=='partial-copy-file-retirement']==[0,1]
    result=cache.prune_partial_materializations(cold,hot,'example',sid,[target.name],
        receipt_dir=hot/'receipts',apply=True,progress=events.append)
    assert result['deleted_files']==1 and not target.exists()
