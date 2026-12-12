from __future__ import annotations

import hashlib
import json
import errno
import os
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

import stockagent.data_sync.cold_primary as cold_primary
from stockagent.data_sync.desync_snapshots import SnapshotError


def _marker(root: Path) -> Path:
    marker = root / cold_primary.D_PRIMARY_MARKER
    marker.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "volume_id": cold_primary.D_PRIMARY_VOLUME_ID,
                "backing": cold_primary.D_PRIMARY_BACKING,
                "authority_node_id": "penguin",
                "resilience": "single_d_volume",
            }
        )
    )
    return marker


@pytest.mark.parametrize('incoming', [False, True])
def test_mounted_D_hash_keeps_verified_prefix_across_ENOMEM(tmp_path, monkeypatch, incoming):
    path, alias = tmp_path/'canonical', tmp_path/'other-mount'
    content = b'one immutable complete payload'
    path.write_bytes(content)
    os.link(path, alias)
    monkeypatch.setattr(cold_primary, 'd_primary_incoming_alias', lambda p:alias)
    monkeypatch.setattr(cold_primary, 'd_primary_read_alias', lambda p, **kw:alias)
    read = os.pread
    calls = []
    def constrained(fd, count, offset):
        calls.append((fd, offset))
        if len(calls) in (2,3):
            raise OSError(errno.ENOMEM, 'transport allocation refused')
        return read(fd, min(5,count) if len(calls)==1 else count, offset)
    monkeypatch.setattr(os, 'pread', constrained)
    assert cold_primary.hash_mounted_d_file(path, len(content), incoming=incoming) == hashlib.sha256(content).hexdigest()
    assert [offset for _,offset in calls] == [0,5,5,5]
    assert calls[0][0] == calls[1][0] != calls[2][0] == calls[3][0]


def test_mounted_D_hash_rejects_replaced_name_and_other_IO_failures(tmp_path, monkeypatch):
    path, alias = tmp_path/'canonical', tmp_path/'other-mount'
    path.write_bytes(b'one');os.link(path,alias)
    monkeypatch.setattr(cold_primary, 'd_primary_read_alias', lambda p, **kw:alias)
    read = os.pread
    def fail(*args):
        raise OSError(errno.EIO, 'hardware failure')
    monkeypatch.setattr(os, 'pread', fail)
    with pytest.raises(OSError) as error:
        cold_primary.hash_mounted_d_file(path,3)
    assert error.value.errno == errno.EIO
    def replace(fd, count, offset):
        path.unlink()
        path.write_bytes(b'two')
        return read(fd,count,offset)
    monkeypatch.setattr(os,'pread',replace)
    with pytest.raises(SnapshotError,match='changed'):
        cold_primary.hash_mounted_d_file(path,3)


@pytest.mark.parametrize("failure,detail", [
    (OSError(errno.EMFILE, "private command arguments"), "OSError errno=24"),
    (PermissionError(errno.EACCES, "private command arguments"), "PermissionError errno=13"),
    (cold_primary.subprocess.TimeoutExpired(["private command arguments"], 30), "timed out after 30s"),
])
def test_mount_check_preserves_safe_failure_class_without_relaxing_guard(monkeypatch, failure, detail):
    def fail(*args, **kwargs):
        raise failure
    monkeypatch.setattr(cold_primary.subprocess, "run", fail)
    with pytest.raises(SnapshotError, match=detail) as raised:
        cold_primary._check_d_primary_mount(Path("/srv/stockagent-packed"))
    assert "private command arguments" not in str(raised.value)
    assert raised.value.__cause__ is failure


def test_pin_census_only_reuses_an_unchanged_mount_check_in_its_own_scope(monkeypatch):
    from contextvars import copy_context
    root = Path('/srv/stockagent-packed')
    stamp = [1]
    calls = []
    monkeypatch.setattr(cold_primary,'_pin_mount_generation',lambda p: stamp[0])
    monkeypatch.setattr(cold_primary,'_check_d_primary_mount',lambda p: calls.append(p))
    with cold_primary.pin_read_batch(root):
        escaped = copy_context()
        for _ in range(8):
            cold_primary.check_packed_read_mount(root)
    assert calls == [root,root]
    escaped.run(cold_primary.check_packed_read_mount,root)
    assert calls == [root,root,root]
    with pytest.raises(SnapshotError,match='different D mount generation'):
        with cold_primary.pin_read_batch(root):
            stamp[0]=2
            with pytest.raises(SnapshotError,match='mount generation changed'):
                cold_primary.check_packed_read_mount(root)
            stamp[0]=1  # A caught per-pin failure still invalidates this entire census.


def test_pin_mount_generation_observes_nested_mounts_controls_and_script_changes(tmp_path,monkeypatch):
    volume=tmp_path/'D'
    canonical=tmp_path/'bound'
    primary=volume/'stockagent-cold-primary/packed'
    for path in (primary,canonical):
        (path/'.local-state').mkdir(parents=True)
        (path/'.local-state/node-id').write_text('penguin')
        (path/cold_primary.D_PRIMARY_MARKER).write_text('{}')
    (primary/'.stfolder').mkdir()
    (primary/'.stignore').write_text('rules')
    (primary.parent/'volume.json').write_text('{}')
    checker=tmp_path/'check.sh'
    checker.write_text('guard')
    monkeypatch.setattr(cold_primary,'_PIN_CHECKER',checker)
    mountinfo=tmp_path/'mounts'
    mountinfo.write_text(f'1 0 0:1 / {canonical} rw - 9p D: rw,msize=8192\n')
    def generation():
        return cold_primary._pin_mount_generation(canonical,volume=volume,mountinfo=mountinfo)
    first=generation()
    mountinfo.write_text(mountinfo.read_text()+f'2 1 0:2 / {canonical}/.local-state ro - 9p E: ro\n')
    second=generation()
    assert first!=second
    (canonical/cold_primary.D_PRIMARY_MARKER).write_text('replacement')
    third=generation()
    assert third!=second
    checker.write_text('new guard')
    assert generation()!=third
    (canonical/cold_primary.D_PRIMARY_MARKER).unlink()
    (canonical/cold_primary.D_PRIMARY_MARKER).symlink_to(primary/cold_primary.D_PRIMARY_MARKER)
    with pytest.raises(SnapshotError,match='redirected'):
        generation()


def test_d_primary_reports_single_volume_not_independent_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "packed"
    root.mkdir()
    _marker(root)
    checked = []
    monkeypatch.setattr(
        cold_primary, "_check_d_primary_mount", lambda path: checked.append(path)
    )
    resolved = SimpleNamespace(manifest={"dataset": "example", "snapshot_id": "one"})
    proof = cold_primary.verify_cold_resilience(
        root, resolved, tmp_path / "unused.json"
    )
    assert checked == [root]
    assert proof == {
        "backup_verified": False,
        "cold_primary_verified": True,
        "resilience": "single_d_volume",
    }


def test_d_primary_fails_closed_for_bad_identity_or_mount(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "packed"
    root.mkdir()
    marker = _marker(root)
    resolved = SimpleNamespace(manifest={"dataset": "example", "snapshot_id": "one"})
    marker.write_text('{"schema_version":1}')
    with pytest.raises(SnapshotError, match="identity mismatch"):
        cold_primary.verify_cold_resilience(root, resolved, tmp_path / "unused.json")
    _marker(root)
    monkeypatch.setattr(
        cold_primary,
        "_check_d_primary_mount",
        lambda path: (_ for _ in ()).throw(SnapshotError("mount unavailable")),
    )
    with pytest.raises(SnapshotError, match="mount unavailable"):
        cold_primary.verify_cold_resilience(root, resolved, tmp_path / "unused.json")


@pytest.mark.parametrize("difference", [None, "permissions", "st_ino", "st_size",
                                       "st_mtime_ns", "st_uid", "st_gid", "st_nlink", "file-type"])
def test_native_alias_requires_physical_identity_but_not_mount_permission_projection(
    tmp_path, monkeypatch, difference
):
    canonical, native = tmp_path / "canonical", tmp_path / "native"
    for root in (canonical, native):
        (root / "objects").mkdir(parents=True)
        _marker(root)
    source = canonical / "objects/exact.blob"
    source.write_bytes(b"unchanged immutable bytes")
    alias = native / "objects/exact.blob"
    os.link(source, alias)
    original_mode = source.stat().st_mode
    actual_lstat = Path.lstat

    def projected_lstat(path):
        observed = actual_lstat(path)
        if path != alias or difference is None:
            return observed
        values = {key: getattr(observed, key) for key in (
            "st_ino", "st_size", "st_mtime_ns", "st_mode", "st_uid", "st_gid", "st_nlink")}
        if difference == "permissions":
            values["st_mode"] = stat.S_IFREG | 0o744
        elif difference == "file-type":
            values["st_mode"] = stat.S_IFDIR | 0o744
        else:
            values[difference] += 1
        return SimpleNamespace(**values)

    monkeypatch.setattr(cold_primary, "Path", lambda value: canonical if value == "/srv/stockagent-packed" else Path(value))
    monkeypatch.setattr(cold_primary, "NATIVE_D_PRIMARY", native)
    monkeypatch.setattr(cold_primary, "_check_d_primary_mount", lambda path: None)
    monkeypatch.setattr(cold_primary.subprocess, "check_output", lambda *a, **k: json.dumps(
        {"filesystems": [{"source": "D:\\", "fstype": "9p"}]}))
    monkeypatch.setattr(Path, "lstat", projected_lstat)
    if difference in (None, "permissions"):
        assert cold_primary.d_primary_read_alias(source) == alias
        assert source.read_bytes() == alias.read_bytes() == b"unchanged immutable bytes"
    else:
        with pytest.raises(SnapshotError, match="identity differs|regular immutable"):
            cold_primary.d_primary_read_alias(source)
    assert source.stat().st_mode == original_mode
