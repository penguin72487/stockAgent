from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import time

import pytest

from stockagent.data_sync import packed_retention as module
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_backup import BackupConfig, PackedBackup
from stockagent.data_sync.packed_retention import RetentionConfig, apply_plan, build_plan
from stockagent.data_sync.packed_snapshots import (
    initialize_packed_layout,
    publish_packed_snapshot,
    resolve_latest_packed,
    resolve_packed_snapshot_id,
    verify_packed_snapshot,
    write_packed_pin,
)


class TestGuard:
    __test__ = False

    def __init__(self, *_args, **_kwargs):
        pass

    def check(self, **_kwargs):
        pass


def test_materialized_pin_scan_preserves_nested_names_without_scanning_ignored_cache(tmp_path, monkeypatch):
    root = tmp_path/'materialized'; root.mkdir()
    for relative in ('root.pin.json', 'nested/deep/source.pin.json', 'nested/中文.pin.json'):
        path = root/relative; path.parent.mkdir(parents=True, exist_ok=True); path.write_text('{}')
    (root/'malformed.pin.json').mkdir()
    external = tmp_path/'external'; external.mkdir(); (external/'outside.pin.json').write_text('{}')
    (root/'directory-link').symlink_to(external, target_is_directory=True)
    (root/'linked.pin.json').symlink_to(external/'outside.pin.json')
    (root/'broken.pin.json').symlink_to(tmp_path/'missing')
    for index in range(20):
        path = root/'.cache-state/quarantine'/str(index)/'deeper/ignored.pin.json'
        path.parent.mkdir(parents=True); path.write_text('{}')
    original = module.os.scandir
    calls = []
    def counted(path):
        calls.append(Path(path))
        return original(path)
    monkeypatch.setattr(module.os, 'scandir', counted)
    previous = {path for path in root.rglob('*.pin.json') if '.cache-state' not in path.parts}
    old_calls = len(calls); calls.clear()
    current = set(module._materialized_pin_paths(root))
    assert current == previous
    assert all('.cache-state' not in path.parts for path in calls)
    assert len(calls) == len(set(calls)) < old_calls
    assert root/'linked.pin.json' in current and root/'malformed.pin.json' in current
    assert not any(path.is_relative_to(root/'directory-link') for path in current)


def test_materialized_scan_keeps_leases_ready_quarantine_and_nested_protections(tmp_path):
    root = tmp_path/'materialized'; root.mkdir()
    target = tmp_path/'hot-target'; target.mkdir()
    rows = {
        'deep/controls/source.pin.json': {'snapshot_id':'nested'},
        'dataset/.ready.READY.json': {'snapshot_id':'ready'},
        '.cache-state/leases/study/lease.json': {'snapshot_id':'lease', 'state':'hot', 'target':str(target)},
        '.cache-state/deep/ignored.pin.json': {'snapshot_id':'ignored'},
    }
    for relative, value in rows.items():
        path = root/relative; path.parent.mkdir(parents=True, exist_ok=True); path.write_text(json.dumps(value))
    quarantine = root/'.cache-state/quarantine/dataset/failed-quarantined-copy'
    quarantine.mkdir(parents=True)
    protected, evidence, errors = module._local_protected_snapshot_ids(
        root, {'nested','ready','lease','quarantined'})
    assert protected == {'nested','ready','lease','quarantined'} and not errors
    assert len(evidence) == 4


def test_canonical_retirement_protects_demand_cache_and_quarantine_on_e(tmp_path, monkeypatch):
    from stockagent.data_sync import workspace_volume
    legacy, hot = tmp_path/'C', tmp_path/'E'
    monkeypatch.setattr(module, 'SERVICE_MATERIALIZED_ROOT', legacy)
    monkeypatch.setattr(workspace_volume,'demand_archive_root',
                        lambda authority: None if authority.name=='private-history' else hot)
    controls={'.cache-state/leases/ds/hot.json':{'state':'hot','snapshot_id':'hot'},
              '.cache-state/leases/ds/expired.json':{'state':'evicted','snapshot_id':'expired'},
              'ds/.restored.READY.json':{'snapshot_id':'restored'}}
    for relative, row in controls.items():
        file=hot/relative
        file.parent.mkdir(parents=True,exist_ok=True)
        file.write_text(json.dumps(row))
    (hot/'.cache-state/quarantine/ds/quarantined-original').mkdir(parents=True)
    pins,_,errors=module._local_protected_snapshot_ids(legacy,{'hot','expired','restored','original'})
    assert not errors and pins=={'hot','restored','original'}
    (hot/'ds/.restored.READY.json').write_text('{"snapshot_id":"wrong"}')
    assert module._local_protected_snapshot_ids(legacy,{'restored'})[2]


def test_unreadable_pin_namespace_is_not_an_empty_protection_set(tmp_path, monkeypatch):
    root = tmp_path/'materialized'; root.mkdir()
    unreadable = root/'unreadable'; unreadable.mkdir()
    original = module.os.scandir
    def inaccessible(path):
        if Path(path) == unreadable:
            raise PermissionError('protection namespace unavailable')
        return original(path)
    monkeypatch.setattr(module.os, 'scandir', inaccessible)
    protected, _, errors = module._local_protected_snapshot_ids(root, {'original'})
    assert not protected and len(errors) == 1 and 'cannot enumerate materialized protection' in errors[0]


def _peer_proof(*, ok: bool = True) -> dict:
    return {
        "ok": ok,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "peers": [
            {"name": "lab203", "ok": ok},
            {"name": "vastai1T", "ok": ok},
        ],
    }


@pytest.fixture
def retention_store(tmp_path: Path, monkeypatch):
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="penguin")
    source = tmp_path / "source"
    source.mkdir()
    (source / "stable.txt").write_text("stable\n")
    (source / "changing.bin").write_bytes(b"old" * 2048)
    old = publish_packed_snapshot(
        cold, "prices", source, loose_file_threshold_bytes=1024, pack_buckets=2
    )

    backup_cfg = BackupConfig(
        source=cold,
        destination=tmp_path / "d/stockagent-backup/packed",
        mount_point=tmp_path / "d",
        mount_source="D:\\",
        volume_id="test-volume",
        state_dir=tmp_path / "backup-state",
        reserve_bytes=0,
    )
    backup_cfg.mount_point.mkdir()
    backup = PackedBackup(backup_cfg, guard=TestGuard())
    assert backup.run_once()["state"] == "up_to_date"

    (source / "changing.bin").write_bytes(b"new" * 2048)
    current = publish_packed_snapshot(
        cold, "prices", source, loose_file_threshold_bytes=1024, pack_buckets=2
    )
    assert backup.run_once()["state"] == "up_to_date"
    backup.close()

    backup_config_path = tmp_path / "packed_backup.json"
    backup_config_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "source": str(backup_cfg.source),
                "destination": str(backup_cfg.destination),
                "mount_point": str(backup_cfg.mount_point),
                "mount_source": backup_cfg.mount_source,
                "volume_id": backup_cfg.volume_id,
                "state_dir": str(backup_cfg.state_dir),
                "authority_node_id": backup_cfg.authority_node_id,
                "reserve_bytes": 0,
                "batch_objects": 32,
                "poll_seconds": 1,
                "checksum_recheck_days": 30,
            }
        )
    )
    cfg = RetentionConfig(
        sync_root=cold,
        archive_root=backup_cfg.destination,
        materialized_root=tmp_path / "materialized",
        backup_config=backup_config_path,
        state_dir=tmp_path / "retention-state",
        folder_id="stockagent-packed",
        required_peer_names=("lab203", "vastai1T"),
        grace_hours=0,
    )
    monkeypatch.setattr(module, "VolumeGuard", TestGuard)
    monkeypatch.setattr(module, "process_references", lambda _root: [])
    yield cfg, old, current


def test_rolling_retention_keeps_current_on_c_and_old_release_on_d(retention_store):
    cfg, old, current = retention_store
    plan = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    assert not plan["blockers"]
    assert plan["candidate_manifests"] == 1
    assert plan["candidate_objects"] >= 2
    assert plan["reclaimable_bytes"] > 0
    assert all(item["archive_proven"] for item in plan["entries"])

    result = apply_plan(cfg, plan["plan_fingerprint"], peer_proof=_peer_proof())
    assert result["removed_manifests"] == 1
    assert result["removed_objects"] == plan["candidate_objects"]
    verify_packed_snapshot(cfg.sync_root, resolve_latest_packed(cfg.sync_root, "prices"))
    verify_packed_snapshot(
        cfg.archive_root,
        resolve_packed_snapshot_id(
            cfg.archive_root, "prices", old.manifest["snapshot_id"]
        ),
    )
    assert not old.manifest_path.exists()
    assert current.manifest_path.exists()


def test_pin_keeps_an_old_release_and_its_objects(retention_store):
    cfg, old, _current = retention_store
    pins = cfg.materialized_root / "pins"
    pins.mkdir(parents=True)
    (pins / "prices.pin.json").write_text(
        json.dumps({"snapshot_id": old.manifest["snapshot_id"]})
    )
    plan = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    assert plan["protected_release_count"] == 2
    assert plan["candidate_manifests"] == 0
    assert plan["candidate_objects"] == 0


def test_research_pin_retains_cold_release_without_pinning_materialized_copy(retention_store):
    from stockagent.data_sync.materialized_cache import _pinned_snapshot_ids
    cfg, old, _current = retention_store
    pins = cfg.state_dir / "research-pins" / ("a" * 64)
    pins.mkdir(parents=True)
    (cfg.state_dir / module.RESEARCH_PIN_MARKER).write_text(json.dumps(
        {"contract": module.RESEARCH_PIN_CONTRACT, "schema_version": 1}))
    write_packed_pin(pins / "source.pin.json", old, exclusive=True)
    plan = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    assert not plan["blockers"] and plan["candidate_manifests"] == 0
    assert old.manifest['snapshot_id'] not in _pinned_snapshot_ids(cfg.materialized_root)


def test_redirected_research_pin_root_blocks_retention(retention_store, tmp_path):
    cfg, _old, _current = retention_store
    cfg.state_dir.mkdir(parents=True)
    (cfg.state_dir / "research-pins").symlink_to(tmp_path, target_is_directory=True)
    plan = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    assert "local retention protection metadata requires audit" in plan["blockers"]


def test_missing_research_pin_root_after_enrollment_blocks_retention(retention_store):
    cfg, _old, _current = retention_store
    cfg.state_dir.mkdir(parents=True)
    (cfg.state_dir / module.RESEARCH_PIN_MARKER).write_text(json.dumps(
        {"contract": module.RESEARCH_PIN_CONTRACT, "schema_version": 1}))
    plan = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    assert "local retention protection metadata requires audit" in plan["blockers"]


def test_missing_d_object_and_stale_peer_proof_fail_closed(retention_store):
    cfg, old, _current = retention_store
    old_blob = next(
        item for item in old.manifest["archive"]["objects"] if item["kind"] == "blob"
    )
    (cfg.archive_root / old_blob["relpath"]).unlink()
    plan = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    assert "D archive proof incomplete" in plan["blockers"]

    with pytest.raises(SnapshotError, match="peer convergence proof"):
        apply_plan(cfg, plan["plan_fingerprint"], peer_proof=_peer_proof(ok=False))


def test_d_receipts_survive_device_number_change_but_not_file_change(retention_store):
    cfg, _old, _current = retention_store
    plan = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    object_path = next(item["path"] for item in plan["entries"] if item["kind"] == "object")
    db_path = BackupConfig.load(cfg.backup_config).state_dir / "verified.sqlite3"
    with sqlite3.connect(db_path) as connection:
        source_json, target_json = connection.execute(
            "SELECT source_sig,target_sig FROM verified WHERE path=?", (object_path,)
        ).fetchone()
        old_source = json.loads(source_json)
        old_target = json.loads(target_json)
        old_source[0] += 1
        old_target[0] += 1
        connection.execute(
            "UPDATE verified SET source_sig=?,target_sig=? WHERE path=?",
            (json.dumps(old_source), json.dumps(old_target), object_path),
        )
    remounted = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    assert not remounted["blockers"]

    old_target[4] += 1
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "UPDATE verified SET target_sig=? WHERE path=?",
            (json.dumps(old_target), object_path),
        )
    changed = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    assert "D archive proof incomplete" in changed["blockers"]


def test_conflict_file_blocks_retention(retention_store):
    cfg, _old, _current = retention_store
    conflict = cfg.sync_root / "heads/prices/penguin.sync-conflict-20260913.json"
    conflict.write_text("{}")
    plan = build_plan(cfg, now_ns=time.time_ns() + 1_000_000_000)
    assert "Syncthing conflict files require audit" in plan["blockers"]
    assert conflict.relative_to(cfg.sync_root).as_posix() in plan["conflict_files"]
