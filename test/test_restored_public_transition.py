"""Public A/B/A planning from synthetic, fully repinned service capsules."""

import json
import os
from pathlib import Path
import sys
import zipfile

import pytest

from scripts import plan_restored_public_release as planner
from stockagent.live import service_code_release as owner
from stockagent.live import service_release_readback as reader
from test_pack_release_capsule import A, B, U, canonical, replace, sample, sha, write
import test_release_readback as readback
from test_restore_release_capsule import inspect


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux sealed releases")
EDIT = "scripts/example.py"


def _sample(tmp_path, ui, fault):
    """Edit the input before packaging so bad lineage has genuine independent pins."""
    root, request, scratch = sample(tmp_path, ui=ui)
    ids = json.loads(request.read_bytes())
    base = root / reader._BASE
    for rid in (A, B):
        folder = base / rid
        src = folder / "source"
        receipt = folder / "release.json"
        doc = json.loads(receipt.read_bytes())
        folder.chmod(0o700)
        scripts = src / "scripts"
        scripts.chmod(0o700)
        files = doc["code"]["files"]
        if rid == A or fault != "no-entrypoint":
            write(
                src / owner.PUBLIC_ENTRYPOINT, b"raise AssertionError('never execute')"
            )
            files[owner.PUBLIC_ENTRYPOINT] = sha(
                (src / owner.PUBLIC_ENTRYPOINT).read_bytes()
            )
        if rid == B:
            if fault == "delete":
                (src / EDIT).unlink()
                del files[EDIT]
            if fault == "unlisted":
                replace(src / "stockagent/shared.py", b"# not reviewed")
                files["stockagent/shared.py"] = sha(b"# not reviewed")
            if fault == "ui-only":
                replace(src / EDIT, A.encode())
                files[EDIT] = sha(A.encode())
                assets = {}
                for name in sorted(owner.public_asset_members()):
                    raw = b"new " + name.encode()
                    write(folder / "public-ui" / name, raw)
                    assets[name] = sha(raw)
                doc["public_ui"] = dict(
                    owner=B, files=assets, sha256=sha(canonical(assets))
                )
                for path in (folder / "public-ui", *(folder / "public-ui").rglob("*")):
                    if path.is_dir():
                        path.chmod(0o555)
            doc["source_overlay"] = dict(
                contract="verified_base_explicit_source_overlay_v1",
                base_receipt=str(base / A / "release.json"),
                base_source_sha256=json.loads((base / A / "release.json").read_bytes())[
                    "code"
                ]["source_sha256"],
                included_sources=[EDIT],
                unselected_workspace_changes_promoted=False,
            )
            link = doc["source_overlay"]
            link.update(
                {
                    "wrong-parent": dict(base_receipt=str(base / U / "release.json")),
                    "wrong-digest": dict(base_source_sha256="a" * 64),
                    "ui-only": dict(included_sources=[]),
                    "unreviewed": dict(included_sources=[]),
                    "delete": dict(included_sources=[]),
                    "duplicate": dict(included_sources=[EDIT, EDIT]),
                    "missing-member": dict(included_sources=[EDIT, "unknown.py"]),
                    "promoted": dict(unselected_workspace_changes_promoted=True),
                    "bool-as-int": dict(unselected_workspace_changes_promoted=0),
                    "contract": dict(contract="unknown"),
                }.get(fault, {})
            )
        elif fault == "cycle":
            doc["source_overlay"] = dict(base_receipt=str(base / B / "release.json"))
        scripts.chmod(0o555)
        bundle = folder / "source.zip"
        bundle.chmod(0o600)
        with zipfile.ZipFile(bundle, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name in sorted(files):
                archive.write(src / name, name)
        bundle.chmod(0o444)
        doc["source_bundle"].update(files=files, sha256=sha(bundle.read_bytes()))
        doc["code"]["source_sha256"] = sha(canonical(files))
        replace(receipt, canonical(doc))
        ids["releases"][rid] = sha(receipt.read_bytes())
        if doc.get("public_ui", {}).get("owner") == rid:
            ids["ui_owners"][rid] = ids["releases"][rid]
        folder.chmod(0o555)
    for path in base.rglob("*"):
        if path.is_file():
            path.read_bytes()
    replace(request, canonical(ids))
    return root, request, scratch


def _fixture(tmp_path, monkeypatch, *, ui=U, fault=None):
    monkeypatch.setattr(
        readback, "sample", lambda path, *, ui: _sample(path, ui, fault)
    )
    item = readback.package(tmp_path, monkeypatch, ui=ui)
    monkeypatch.setattr(reader, "_readonly", lambda _: True)
    # Real read-only mounts preserve access clocks. Simulate this property on
    # the two receipt reads while keeping both production transition checks.
    receipts = {item.base / rid / "release.json" for rid in (A, B)}
    original_open = os.open
    original_read = Path.read_bytes

    def open_file(path, flags, *args, **kwargs):
        if path in receipts:
            flags |= os.O_NOATIME
        return original_open(path, flags, *args, **kwargs)

    def read_file(path):
        if path in receipts:
            return owner._read_source_bytes(path)[0]
        return original_read(path)

    monkeypatch.setattr(os, "open", open_file)
    monkeypatch.setattr(Path, "read_bytes", read_file)
    return item


def _argv(item, parent=A, child=B):
    return [*readback.args(item), "--parent", parent, "--child", child]


def _reject(argv, capsys):
    assert planner.main(argv) == 2
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == "Offline public transition rejected.\n"


@pytest.mark.parametrize("ui,fault", [(U, None), (A, None), (U, "ui-only")])
def test_both_directions_and_exact_plan_without_writes(
    tmp_path, monkeypatch, capsys, ui, fault
):
    item = _fixture(tmp_path, monkeypatch, ui=ui, fault=fault)
    saved = inspect(item.base)
    transitions = []
    original = owner._public_transition

    def observed(current, candidate, *, rollback_from=None):
        transitions.append((current, candidate, rollback_from))
        original(current, candidate, rollback_from=rollback_from)

    def denied(*args, **kwargs):
        pytest.fail("planner attempted to use a live service or write a control")

    monkeypatch.setattr(owner, "_public_transition", observed)
    for method in (
        "install_drop_in",
        "configured_release",
        "verify_unit_bindings",
        "native_owner_pid",
    ):
        monkeypatch.setattr(owner, method, denied)
    assert planner.main(_argv(item)) == 0
    output = capsys.readouterr()
    assert output.err == "" and str(tmp_path) not in output.out
    result = json.loads(output.out)
    plan = result["plan"]
    first, second = (item.base / rid / "release.json" for rid in (A, B))
    assert transitions == [(first, second, None), (second, first, second)]
    assert plan["steps"] == [A, B, A] and plan["role"] == "public"
    assert plan["scope"] == "offline_public_transition"
    assert result["plan_sha256"] == sha(canonical(plan))
    assert plan["readback_sha256"] == sha(canonical(result["readback"]))
    assert result["readback"]["request_sha256"] == item.digest
    assert plan["protected_releases"] == sorted({A, B, ui})
    assert all(
        plan[k] is False
        for k in ("service_activated", "deployment_authorized", "retirement_authorized")
    )
    changed = [] if fault else [EDIT]
    assert plan["lineage"] == dict(
        selected=len(changed),
        changed=len(changed),
        changed_names_sha256=sha(canonical({"members": changed})),
        ui_changed=bool(fault),
    )
    for key, path in (("parent", first), ("child", second)):
        endpoint = plan[key]
        assert endpoint["receipt_sha256"] == sha(path.read_bytes())
        assert (
            endpoint["ui_receipt_sha256"]
            == result["readback"]["ui_receipts"][endpoint["ui_owner"]]
        )
        rendered = owner.render_drop_in(path, item.root, role="public")
        assert endpoint["drop_in_sha256"] == sha(rendered.encode())
        assert (
            "BindPaths=" not in rendered and rendered.count("BindReadOnlyPaths=") == 3
        )
    assert inspect(item.base) == saved


@pytest.mark.parametrize(
    "fault",
    [
        "wrong-parent",
        "wrong-digest",
        "promoted",
        "bool-as-int",
        "contract",
        "duplicate",
        "cycle",
        "missing-member",
        "unlisted",
        "unreviewed",
        "delete",
        "no-entrypoint",
        "no-ui",
    ],
)
def test_reject_even_when_repacked_and_reissued(tmp_path, monkeypatch, capsys, fault):
    item = _fixture(
        tmp_path, monkeypatch, ui=None if fault == "no-ui" else U, fault=fault
    )
    _reject(_argv(item), capsys)
    # Rejected at planning, after successful full readback of the new pins.
    assert item.seen[:2] == [A, B]


def test_cli_rejects_invalid_selections_and_pins(tmp_path, monkeypatch, capsys):
    item = _fixture(tmp_path, monkeypatch)
    for parent, child in (
        (B, A),
        (A, A),
        (U, B),
        (A, U),
        ("../" + A, B),
        (A, B.upper()),
    ):
        _reject(_argv(item, parent, child), capsys)
    args = _argv(item)
    for flag in (
        "--parent",
        "--child",
        "--request-sha256",
        "--raw-sha256",
        "--receipt-sha256",
    ):
        pos = args.index(flag)
        _reject(args[:pos] + args[pos + 2 :], capsys)
        _reject(args + args[pos : pos + 2], capsys)
        if flag.endswith("sha256"):
            bad = args.copy()
            bad[pos + 1] = "0" * 64
            _reject(bad, capsys)
    _reject(args + ["--apply"], capsys)


@pytest.mark.parametrize("what", ["pin", "blob", "parent", "code", "ui"])
def test_reject_change_during_planning(tmp_path, monkeypatch, capsys, what):
    item = _fixture(tmp_path, monkeypatch)
    original = owner._public_transition
    calls = []

    def change(*args, **kwargs):
        original(*args, **kwargs)
        calls.append(kwargs.get("rollback_from"))
        if len(calls) == 2:
            path = {
                "pin": next(item.store.receipts.iterdir()),
                "blob": next(item.store.objects.iterdir()),
                "parent": item.base / A / "release.json",
                "code": item.base / A / "source" / EDIT,
                "ui": item.base
                / U
                / "public-ui"
                / sorted(owner.public_asset_members())[0],
            }[what]
            replace(path, b"changed through a second view")

    monkeypatch.setattr(owner, "_public_transition", change)
    _reject(_argv(item), capsys)
    assert calls == [None, item.base / B / "release.json"]


@pytest.mark.parametrize("part", ["objects", "receipts", "pin", "blob", "source", "ui"])
def test_reject_mount_becoming_writable_after_last_transition(
    tmp_path, monkeypatch, capsys, part
):
    item = _fixture(tmp_path, monkeypatch)
    path = {
        "objects": item.store.objects,
        "receipts": item.store.receipts,
        "pin": next(item.store.receipts.iterdir()),
        "blob": next(item.store.objects.iterdir()),
        "source": item.base / A / "source" / EDIT,
        "ui": item.base / U / "public-ui",
    }[part]
    calls = []
    original = owner._public_transition

    def remount(*args, **kwargs):
        original(*args, **kwargs)
        calls.append(kwargs.get("rollback_from"))

    # Only the mount flag changes. Preserve the inode, mode, bytes and clocks.
    monkeypatch.setattr(owner, "_public_transition", remount)
    monkeypatch.setattr(
        reader, "_readonly", lambda p: len(calls) < 2 or p.resolve() != path
    )
    _reject(_argv(item), capsys)
    assert calls == [None, item.base / B / "release.json"]


@pytest.mark.parametrize("fault", ["writable-bind", "wrong-receipt", "no-public-flag"])
def test_reject_writable_workspace_and_unexpected_binding(
    tmp_path, monkeypatch, capsys, fault
):
    item = _fixture(tmp_path, monkeypatch)
    with monkeypatch.context() as m:
        m.setattr(reader, "_readonly", lambda p: p != item.root)
        _reject(_argv(item), capsys)
        assert not item.seen
    original = owner.render_drop_in

    def rendered(*args, **kwargs):
        text = original(*args, **kwargs)
        old, new = {
            "writable-bind": ("BindReadOnlyPaths=", "BindPaths="),
            "wrong-receipt": (
                f"{owner.ENVIRONMENT}={item.base}/{A}/",
                f"{owner.ENVIRONMENT}={item.base}/{B}/",
            ),
            "no-public-flag": ('Environment="STOCKAGENT_PUBLIC_PINNED_SOURCE=1"\n', ""),
        }[fault]
        return text.replace(old, new, 1)

    monkeypatch.setattr(owner, "render_drop_in", rendered)
    _reject(_argv(item), capsys)
