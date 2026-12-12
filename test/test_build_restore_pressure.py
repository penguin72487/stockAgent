import json
from pathlib import Path
import shutil
import time

import pytest

from stockagent.data_sync import (
    build_restore_pressure as pressure,
    materialized_cache as cache,
)
from stockagent.data_sync import (
    cold_primary,
    local_migration_window,
    packed_object_placement,
    packed_snapshots as packed,
)
from stockagent.data_sync import (
    packed_archive_headroom,
    packed_retention,
    workspace_volume,
)
from stockagent.data_sync.desync_snapshots import SnapshotError


@pytest.fixture
def build(tmp_path, monkeypatch):
    workspace = tmp_path / "workspace"
    cold = tmp_path / "D"
    packed.initialize_packed_layout(cold, node_id="penguin")
    data = tmp_path / "source"
    data.mkdir()
    (data / "prices.txt").write_text("fixed source content")
    release = packed.publish_packed_snapshot(
        cold, "prices", data, node_id="penguin", pack_buckets=1
    )
    hot = workspace / "build" / "study" / "materialized"
    hot.mkdir(parents=True)
    marker = tmp_path / "retention" / packed_retention.RESEARCH_PIN_MARKER
    marker.parent.mkdir()
    marker.write_text(
        json.dumps(
            {"contract": packed_retention.RESEARCH_PIN_CONTRACT, "schema_version": 1}
        )
    )
    monkeypatch.setattr(pressure, "RETENTION", marker.parent)
    monkeypatch.setattr(
        workspace_volume,
        "configuration",
        lambda: {"mount_point": str(workspace), "cold_root": str(cold)},
    )
    monkeypatch.setattr(workspace_volume, "check", lambda *, c: c)
    monkeypatch.setattr(cold_primary, "_check_d_primary_mount", lambda p: None)
    monkeypatch.setattr(local_migration_window, "restore_waiver", lambda: "a" * 64)
    monkeypatch.setattr(
        packed_object_placement,
        "load_policy",
        lambda: {"workspace_root": str(workspace)},
    )
    monkeypatch.setattr(
        packed_archive_headroom,
        "workspace_request",
        lambda _: {"available_bytes": shutil.disk_usage(tmp_path).total},
    )
    monkeypatch.setattr(cache, "process_references", lambda _: [])
    sid = release.manifest["snapshot_id"]
    cache.use_materialized_snapshot(
        cold, hot, "prices", snapshot_id=sid, ttl_days=1, now_ns=1
    )
    return cold, hot, release, hot / "prices" / sid


def test_expired_build_reclaims_after_encoded_checks_and_original_reader_can_restore(
    build, monkeypatch
):
    cold, root, release, target = build
    calls = []
    original = pressure._verify_release

    def observe(*args, **kwargs):
        calls.append(args[1].manifest_sha256)
        return original(*args, **kwargs)

    monkeypatch.setattr(pressure, "_verify_release", observe)
    events = []
    with monkeypatch.context() as patch:
        patch.setattr(
            pressure.zipfile.ZipFile,
            "open",
            lambda *_args, **_kw: pytest.fail("build GC decoded a ZIP member"),
        )
        result = pressure.reclaim(
            apply=True, guard=lambda: None, progress=events.append
        )
    assert result["state"] == "retired" and result["reclaimed_single_link_bytes"] > 0
    assert result["last_retirement"]["manifest_sha256"] == release.manifest_sha256
    assert any(
        event.get("progress", {}).get("stage") == "verify-materialized-files"
        for event in events
    )
    assert (
        pressure.reclaim(apply=True, guard=lambda: None)["last_retirement"]
        == result["last_retirement"]
    )
    assert calls == [release.manifest_sha256] and not target.exists()
    sid = release.manifest["snapshot_id"]
    assert (
        json.loads(cache._lease_path(root, "prices", sid).read_text())["state"]
        == "cold-only"
    )
    cache.use_materialized_snapshot(cold, root, "prices", snapshot_id=sid)
    assert (target / "prices.txt").read_text() == "fixed source content"


@pytest.mark.parametrize(
    "changed", ["D", "E", "active", "pin", "wrong_waiver", "outside_build"]
)
def test_refuses_changed_bytes_or_live_materialization(build, monkeypatch, changed):
    cold, root, release, target = build
    sid = release.manifest["snapshot_id"]
    if changed == "D":
        obj = cold / release.manifest["archive"]["objects"][0]["relpath"]
        raw = obj.read_bytes()
        obj.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
    elif changed == "E":
        (target / "prices.txt").write_text("live input has changed")
    elif changed == "active":
        monkeypatch.setattr(cache, "process_references", lambda _root: ["busy"])
    elif changed == "pin":
        monkeypatch.setattr(cache, "_pinned_snapshot_ids", lambda _: {sid})
    else:
        with pytest.raises(SnapshotError):
            pressure.check_scope(
                cold,
                root if changed == "wrong_waiver" else root.parent,
                "c" * 64 if changed == "wrong_waiver" else "a" * 64,
            )
        return
    result = pressure.reclaim(apply=True, guard=lambda: None)
    assert (
        result["reclaimed_single_link_bytes"] == 0 and (target / "prices.txt").is_file()
    )


def test_interrupted_retirement_finishes_without_removing_a_new_readers_copy(
    build, monkeypatch
):
    cold, root, release, target = build
    sid = release.manifest["snapshot_id"]
    original = shutil.rmtree

    def injected(path, *args, **kwargs):
        if Path(path).name.startswith(".retiring-"):
            raise OSError("injected interrupted retired directory cleanup")
        return original(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(pressure.shutil, "rmtree", injected)
        assert pressure.reclaim(apply=True, guard=lambda: None)["state"] == "deferred"
    assert not target.exists() and pressure.is_retiring(
        root, json.loads(cache._lease_path(root, "prices", sid).read_text())
    )
    cache.use_materialized_snapshot(cold, root, "prices", snapshot_id=sid)
    renewed = json.loads(cache._lease_path(root, "prices", sid).read_text())
    assert renewed["state"] == "hot" and renewed["expires_ns"] > time.time_ns()
    assert pressure.reclaim(apply=True, guard=lambda: None)["state"] == "retired"
    assert (target / "prices.txt").read_text() == "fixed source content"
    assert json.loads(cache._lease_path(root, "prices", sid).read_text()) == renewed


def test_missing_build_tree_keeps_existing_lease_and_alias_for_diagnosis(build):
    cold, root, release, target = build
    sid = release.manifest["snapshot_id"]
    path = cache._lease_path(root, "prices", sid)
    previous = path.read_bytes()
    target.rename(target.with_name("unclassified"))
    result = pressure.reclaim(apply=True, guard=lambda: None)
    assert (
        result["state"] == "deferred"
        and "build-source-already-absent" in result["deferred"]
    )
    assert path.read_bytes() == previous and not result["last_retirement"]


def test_pressure_defers_occupied_reader_lock_and_retries_on_release(build):
    _, root, _, target = build
    with cache._exclusive_lock(cache._lock_path(root, "prices")):
        result = pressure.reclaim(apply=True, guard=lambda: None)
    assert (
        result["state"] == "deferred" and "PackedPublicationBusy" in result["deferred"]
    )
    assert target.exists() and result["reclaimed_single_link_bytes"] == 0
    assert pressure.reclaim(apply=True, guard=lambda: None)["state"] == "retired"


def test_checked_build_waits_through_D_contention_and_keeps_one_turn_until_retirement(
    build, monkeypatch
):
    import fcntl

    cold, _, _, target = build
    assert pressure.reclaim(apply=False, guard=lambda: None)["state"] == "dry_run"
    assert target.exists()
    boundaries = []
    original = packed._source_publication_boundary

    def boundary(*args, **kwargs):
        boundaries.append(args)
        return original(*args, **kwargs)

    monkeypatch.setattr(packed, "_source_publication_boundary", boundary)
    lock = cold / ".local-state/locks/publish-retention-global.lock"
    with lock.open("rb") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        waits = []

        def observe(event):
            if (
                event.get("progress", {}).get("stage")
                == "waiting_catalog_retirement_turn"
            ):
                waits.append(event)
                fcntl.flock(owner, fcntl.LOCK_UN)

        result = pressure.reclaim(apply=True, guard=lambda: None, progress=observe)
    assert waits and len(boundaries) == 1 and result["state"] == "retired"
    assert (
        result["last_retirement"]["reclaimed_single_link_bytes"] > 0
        and not target.exists()
    )
