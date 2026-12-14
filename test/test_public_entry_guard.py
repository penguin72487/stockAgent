"""Entry-point regression. No release service, web access, owner locks, Git writes or real data."""

import hashlib
import io
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from scripts import activate_tw_dashboard_reader_overlay as overlay
from scripts import maintain_public_signal_read_model as model
from scripts import record_public_dashboard_version as history
from stockagent import runtime_identity
from stockagent.live import service_code_release as owner


READERS = (model, overlay, history)
MEMBER = "scripts/maintain_public_signal_read_model.py"
GATES = (
    "native_restore",
    "native_publish",
    "closed",
    "requested",
    "current",
    "base",
    "reuse",
    "qualify",
    "observe",
    "asset",
)


def setup_entry(tmp_path, monkeypatch, gate):
    control = tmp_path / "release.json"
    base = tmp_path / "base.json"
    live = tmp_path / "live.json"
    doc = dict(
        code=dict(files={MEMBER: "f"}, source_sha256="a" * 64),
        public_ui=dict(sha256="b" * 64),
    )
    for path in (control, base, live):
        path.write_text(json.dumps(doc))

    def forbidden(*a, **k):
        pytest.fail("continued beyond rejected control")

    for module, function in (
        (owner, "run_in_namespace"),
        (model, "publish"),
        (overlay, "run_in_namespace"),
        (overlay, "freeze_source"),
        (history, "_git"),
        (history, "record"),
    ):
        monkeypatch.setattr(module, function, forbidden)
    if gate.startswith("native"):
        monkeypatch.setattr(owner, "configured_release", lambda *a, **k: control)
        return control, lambda: model.run_pinned(
            gate.split("_")[1],
            closed_receipt=base if gate == "native_publish" else None,
        )
    if gate == "closed":
        monkeypatch.setattr(
            sys, "argv", ["reader", "publish", "--closed-receipt", str(control)]
        )
        return control, model.main
    if gate in ("requested", "current", "base", "reuse"):
        target = dict(requested=control, current=live, base=base).get(gate)
        if gate == "reuse":
            live.write_text(
                json.dumps(doc | dict(source_overlay=dict(base_receipt=str(base))))
            )
            target = tmp_path / "reviewed-bases" / (base.parent.name + ".json")
            target.parent.mkdir()
            target.touch()
        return target, lambda: overlay.adapted_reader(control, base, live, tmp_path)
    if gate == "qualify":
        return control, lambda: overlay.qualify_version_browser(control, tmp_path)
    if gate == "observe":
        monkeypatch.setattr(history, "configured_release", lambda *a, **k: control)
        monkeypatch.setattr(history, "native_owner_pid", lambda *a, **k: 123)
        proof = dict(
            source_sha256="a" * 64,
            public_ui_sha256="b" * 64,
            receipt_sha256=hashlib.sha256(control.read_bytes()).hexdigest(),
        )
        monkeypatch.setattr(history, "verify_owner_namespace", lambda *a, **k: proof)
        monkeypatch.setattr(history, "browser_version", lambda *a: ("c" * 64, {}))
        return control, lambda: history.observe(tmp_path, store=False)
    assert gate == "asset"
    ui = tmp_path / "public-ui"
    ui.mkdir()
    asset = ui / "index.html"
    asset.touch()
    monkeypatch.setattr(owner, "public_asset_members", lambda: {"index.html"})

    def no_scan(argv, **kwargs):
        pytest.fail("scanner must not see an unverified control")

    monkeypatch.setattr(history.subprocess, "run", no_scan)
    return asset, lambda: history._source_tree(tmp_path, ui, {"index.html": "c" * 64})


@pytest.mark.parametrize("gate", GATES)
def test_entry_checks_kind_before_read(tmp_path, monkeypatch, gate):
    target, call = setup_entry(tmp_path, monkeypatch, gate)
    target.unlink()
    os.mkfifo(target)
    normal, low = io.open, os.open
    verified = []

    def guard(path, *a, **k):
        if path == target:
            pytest.fail("blocking Path.open for public control")
        return normal(path, *a, **k)

    def guard_fd(path, flags, *a, **k):
        if path == target:
            if not flags & os.O_NONBLOCK or not flags & os.O_NOFOLLOW:
                pytest.fail("unsafe os.open for public control")
            verified.append(path)
        return low(path, flags, *a, **k)

    monkeypatch.setattr(io, "open", guard)
    monkeypatch.setattr(os, "open", guard_fd)
    with pytest.raises(ValueError, match="regular"):
        call()
    assert verified == ([] if gate == "asset" else [target])


@pytest.mark.parametrize("action", ["restore", "publish"])
def test_native_regular_only_uses_pinned_member(tmp_path, monkeypatch, action):
    target = tmp_path / "release.json"
    target.write_text(json.dumps(dict(code=dict(files={MEMBER: "digest"}))))
    monkeypatch.setattr(owner, "configured_release", lambda *a, **k: target)
    calls = []

    def isolated(receipt, root, args, **kwargs):
        assert (
            receipt == target
            and root == model.ROOT
            and args[:3] == ["-B", MEMBER, action]
        )
        assert kwargs == dict(
            timeout=240 if action == "restore" else 1800,
            mount_role="public",
            measure_wsl_backing=True,
        )
        assert ("--closed-receipt" in args) == (action == "publish")
        calls.append(action)
        return SimpleNamespace(returncode=0, stdout='{"status":"sample"}')

    monkeypatch.setattr(owner, "run_in_namespace", isolated)
    kw = dict(closed_receipt=target if action == "publish" else None)
    assert model.run_pinned(action, **kw) == dict(
        status="sample", native_release=str(target)
    )
    target.write_text('{"code":{"files":{}}}')
    with pytest.raises(ValueError, match="admitted recovery helper"):
        model.run_pinned(action, **kw)
    assert calls == [action]


@pytest.mark.parametrize("module", READERS)
def test_reader_never_downgrades_after_failure(tmp_path, monkeypatch, module):
    target = tmp_path / "receipt"
    target.write_bytes(b"{}")
    calls = []

    def read(path, *, expected=None, empty=False):
        assert (
            path == target and os.path.samestat(expected, target.lstat()) and not empty
        )
        calls.append(path)
        raise RuntimeError("preimage differs")

    monkeypatch.setattr(runtime_identity, "read_regular_bytes", read, raising=False)
    monkeypatch.setattr(
        owner, "_read_source_bytes", lambda p: pytest.fail("retry after failure")
    )
    with pytest.raises(RuntimeError, match="^preimage differs$"):
        module._control_bytes(target)
    assert calls == [target]


def test_version_receipt_checked_again_after_observation(tmp_path, monkeypatch):
    path, call = setup_entry(tmp_path, monkeypatch, "observe")

    def change(*args):
        path.write_bytes(path.read_bytes() + b" ")
        return "c" * 64, {}

    monkeypatch.setattr(history, "browser_version", change)
    with pytest.raises(ValueError, match="changed after native verification"):
        call()


def test_owner_first_rejection(tmp_path, monkeypatch):
    path = tmp_path / "release.json"
    path.write_bytes(b"{}")
    monkeypatch.delattr(runtime_identity, "read_regular_bytes", raising=False)
    for module in READERS:
        with pytest.raises(RuntimeError, match="matching runtime_identity"):
            module._control_bytes(path, receipt=True)


@pytest.mark.parametrize("module", READERS)
def test_keep_original_size_limits(tmp_path, module):
    path = tmp_path / "extent"
    for size in (2_000_000, 2 << 20, 8 << 20):
        with path.open("wb") as f:
            f.truncate(size)
        assert len(module._control_bytes(path, maximum=size)) == size
        with path.open("wb") as f:
            f.truncate(size + 1)
        with pytest.raises(ValueError, match="exceeds limit"):
            module._control_bytes(path, maximum=size)
        assert len(module._control_bytes(path)) == size + 1
        if size == (8 << 20) and hasattr(owner, "_receipt_bytes"):
            with pytest.raises(ValueError, match="oversized"):
                module._control_bytes(path, receipt=True)
        else:
            assert len(module._control_bytes(path, receipt=True)) == size + 1


@pytest.mark.parametrize("module", READERS)
@pytest.mark.parametrize("kind", ["fifo", "dir", "symlink", "same", "after", "fail"])
def test_late_replacement_and_fd_lifetime(tmp_path, monkeypatch, kind, module):
    path = tmp_path / "control"
    path.write_bytes(b"{}")
    old = tmp_path / "before"
    opened = []
    low = os.open
    stream = os.fdopen

    def race(p, flags, *args, **kw):
        if p != path:
            return low(p, flags, *args, **kw)
        assert flags & os.O_NONBLOCK and flags & os.O_NOFOLLOW
        if kind not in ("after", "fail"):
            path.rename(old)
            if kind == "fifo":
                os.mkfifo(path)
            if kind == "dir":
                path.mkdir()
            if kind == "symlink":
                path.symlink_to(old)
            if kind == "same":
                path.write_bytes(b"{}")
        fd = low(p, flags, *args, **kw)
        opened.append(fd)
        return fd

    def swap(fd, *args, **kw):
        if fd in opened:
            if kind == "fail":
                raise IsADirectoryError("injected")
            if kind == "after":
                path.rename(old)
                path.write_bytes(b"{}")
        return stream(fd, *args, **kw)

    monkeypatch.setattr(os, "open", race)
    monkeypatch.setattr(os, "fdopen", swap)
    with pytest.raises((ValueError, OSError, RuntimeError)):
        module._control_bytes(path)
    assert len(opened) == int(kind != "symlink")
    if opened:
        with pytest.raises(OSError):
            os.fstat(opened[0])


def test_native_large_receipt_and_sequence(tmp_path, monkeypatch):
    release = tmp_path / "release.json"
    helper = "scripts/maintain_public_signal_read_model.py"
    release.write_bytes(
        json.dumps({"code": {"files": {helper: "x"}}}).encode() + b" " * (3 << 20)
    )
    log = []

    def configured(root, *, role):
        assert root == model.ROOT and role == "public"
        log.append("pin")
        return release

    def run(receipt, root, args, **kwargs):
        assert (
            receipt == release
            and root == model.ROOT
            and args
            == [
                "-B",
                helper,
                "restore",
                "--store",
                str(model.DEFAULT_STORE),
                "--cache",
                str(model.DEFAULT_CACHE),
            ]
        )
        assert kwargs == dict(
            timeout=240, mount_role="public", measure_wsl_backing=True
        )
        log.append("dispatch")
        return SimpleNamespace(returncode=0, stdout="{}")

    monkeypatch.setattr(owner, "configured_release", configured)
    monkeypatch.setattr(owner, "run_in_namespace", run)
    assert model.run_pinned("restore") == {"native_release": str(release)}
    assert log == ["pin", "dispatch", "pin"]
    log.clear()
    with pytest.raises(ValueError, match="invalid native"):
        model.run_pinned("publish")
    assert log == []
    release.write_bytes(b"{}")
    with pytest.raises(KeyError):
        model.run_pinned("restore")
    assert log == ["pin"]


def test_cold_gate_only_converts_read_changes(tmp_path, monkeypatch):
    from scripts import audit_public_tw_dashboard_nightly as check

    work = tmp_path / "work"
    work.mkdir()
    for name in ("private-capture", "private-restore", "cold-browser"):
        (work / f"{name}.json").write_text('{"observed_at":"example"}')

    def fail(*args, **kw):
        raise RuntimeError("gate failure")

    def gate():
        return overlay.cold_reader_admitted(
            [work, work], Path("unused"), operations=tmp_path, expected_head="test"
        )

    monkeypatch.setattr(check, "complete_browser", fail)
    with pytest.raises(RuntimeError, match="gate failure"):
        gate()
    monkeypatch.setattr(overlay, "_control_bytes", fail)
    assert gate() is False
