"""Regression for the public UI recorder, with no real scanner, Git or service calls."""

import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import record_public_dashboard_version as history
from stockagent.live import service_code_release as owner
from stockagent.runtime_identity import identity_sha256


@pytest.fixture
def capture(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    ui = tmp_path / "public-ui"
    files = {}
    for name in sorted(owner.public_asset_members()):
        path = ui / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(name.encode())
        path.chmod(0o444)
        files[name] = hashlib.sha256(name.encode()).hexdigest()
    dirs = {ui / p for n in files for p in Path(n).parents}
    for folder in dirs:
        folder.chmod(0o555)

    prefix = "services/tw_day_trade_dashboard/"
    assets = {"/tw-day-trade/" + n: files[prefix + n] for n in history.REQUIRED}
    assets["/dashboard-core.js"] = files["services/public_dashboards/dashboard-core.js"]
    manifest = history.published_manifest(
        "a" * 64,
        "b" * 64,
        "c" * 40,
        files[prefix + "index.html"],
        assets,
        identity_sha256(files),
    )
    state = SimpleNamespace(
        events=[],
        blobs=[],
        last=ui / next(reversed(files)),
        same=False,
        on_scan=lambda: 0,
        on_commit=lambda: None,
    )
    oid = "d" * 40

    def git(root, command, *args, data=None, check=True):
        assert root == tmp_path
        state.events.append(command)
        if command == "rev-parse" and not state.same:
            return SimpleNamespace(returncode=1, stdout=b"")
        if command == "show":
            previous = {**manifest, "source_bundle_sha256": "e" * 64}
            return SimpleNamespace(stdout=json.dumps(previous).encode())
        if command == "hash-object":
            state.blobs.append(data)
        if command == "commit-tree":
            state.on_commit()
        if command == "update-ref":
            assert args[-3:] == (history.REF, oid, "0" * 40)
        return SimpleNamespace(returncode=0, stdout=oid.encode())

    def scan(argv, *, env, capture_output, timeout):
        state.events.append("scan")
        assert argv == [
            "gitleaks",
            "detect",
            "--no-git",
            "--source",
            str(ui),
            "--redact",
            "--no-banner",
        ]
        assert env == {"PRESERVE": "yes"} and capture_output and timeout == 30
        assert Path.cwd() == tmp_path
        return SimpleNamespace(returncode=state.on_scan())

    # Use a synthetic environment only in this module. Never inspect user settings.
    env = {"PRESERVE": "yes", "GITLEAKS_CONFIG": "unused"}
    monkeypatch.setattr(history, "os", SimpleNamespace(**{**vars(os), "environ": env}))
    monkeypatch.setattr(history, "subprocess", SimpleNamespace(run=scan))
    monkeypatch.setattr(history, "_git", git)
    state.record = lambda: history.record(
        tmp_path,
        manifest,
        ui_root=ui,
        ui_files=files,
        verify_current=lambda: state.events.append("verify"),
    )
    state.assets = {n.encode() for n in files}
    state.manifest = manifest
    yield state
    for folder in dirs:
        folder.chmod(0o700)


def alter(path, problem):
    path.parent.chmod(0o700)
    if problem == "extra":
        (path.parent / "unlisted").touch(mode=0o400)
    elif problem == "same_bytes":
        replacement = path.with_suffix(".new")
        replacement.write_bytes(path.read_bytes())
        replacement.chmod(0o444)
        replacement.replace(path)
    elif problem == "missing":
        path.unlink()
    elif problem == "symlink":
        other = next(p for p in path.parent.iterdir() if p != path)
        path.unlink()
        path.symlink_to(other)
    else:
        path.chmod(0o600)
        if problem == "oversize":
            with path.open("wb") as stream:
                stream.truncate((2 << 20) + 1)
        else:
            assert problem == "digest"
            path.write_bytes(b"x" * path.stat().st_size)
        path.chmod(0o444)
    path.parent.chmod(0o555)
    return 0


@pytest.mark.parametrize(
    "problem", ["missing", "extra", "digest", "oversize", "symlink"]
)
def test_reject_before_scan_or_any_git_write(capture, problem):
    alter(capture.last, problem)
    with pytest.raises((ValueError, OSError)):
        capture.record()
    assert capture.events == ["rev-parse", "verify"]


@pytest.mark.parametrize("problem", ["missing", "extra", "same_bytes", "scan_rejected"])
def test_no_object_written_if_scanner_rejects_or_tree_moves(capture, problem):
    capture.on_scan = lambda: (
        1 if problem == "scan_rejected" else alter(capture.last, problem)
    )
    with pytest.raises((ValueError, OSError)):
        capture.record()
    assert capture.events == ["rev-parse", "verify", "scan"]


def test_real_files_scanned_before_capture_and_owner_checked_before_cas(capture):
    assert capture.record() == "d" * 40
    assert capture.events[:4] == ["rev-parse", "verify", "scan", "hash-object"]
    assert capture.events[-3:] == ["commit-tree", "verify", "update-ref"]
    assert len(capture.blobs) == len(capture.assets) + 1
    assert set(capture.blobs[:-1]) == capture.assets
    assert json.loads(capture.blobs[-1]) == capture.manifest


def test_late_replacement_stops_ref_update(capture):
    capture.on_commit = lambda: alter(capture.last, "same_bytes")
    with pytest.raises(ValueError, match="changed"):
        capture.record()
    assert capture.events[-2:] == ["commit-tree", "verify"]


def test_existing_software_identity_keeps_no_capture_shortcut(capture, monkeypatch):
    capture.same = True
    monkeypatch.setattr(
        history, "_control_bytes", lambda *a, **kw: pytest.fail("unnecessary capture")
    )
    assert capture.record() == "d" * 40
    assert capture.events == ["rev-parse", "verify", "show", "rev-parse"]
