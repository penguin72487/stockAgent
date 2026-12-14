"""Offline role proofs on separate, independently pinned synthetic releases."""

import json
import os
from pathlib import Path
import sys
import zipfile

import pytest

from scripts import check_restored_service_roles as roles
from stockagent.live import service_code_release as owner
from stockagent.live import service_release_readback as reader
from test_pack_release_capsule import A, B, U, canonical, replace, sample, sha, write
import test_release_readback as readback
from test_restore_release_capsule import inspect, stable_controls


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux sealed releases")
PAIRS = {
    "public": (A, B),
    "engine": ("20261003T010101Z-aaaaaaaaaaaa", "20261004T010101Z-bbbbbbbbbbbb"),
    "discord": ("20261005T010101Z-cccccccccccc", "20261006T010101Z-dddddddddddd"),
}
EXTRA = "20260901T120000Z-0123456789ab"
EDIT = "scripts/example.py"


def _package(tmp_path, monkeypatch, fault=None):
    """Recompute real ZIPs, owner proofs and independent request even for bad lineage."""
    members = [rid for pair in PAIRS.values() for rid in pair]
    if fault == "extra":
        members.append(EXTRA)
    root, request, scratch = sample(tmp_path, ids=members)
    base = root / reader._BASE
    ids = json.loads(request.read_bytes())
    for role, pair in PAIRS.items():
        prior = None
        for rid in pair:
            folder = base / rid
            source = folder / "source"
            receipt = folder / "release.json"
            doc = json.loads(receipt.read_bytes())
            if role != "public":
                del doc["public_ui"]
            files = doc["code"]["files"]
            folder.chmod(0o700)
            for part in ("scripts", "stockagent"):
                (source / part).chmod(0o700)
            required = {
                "public": [owner.PUBLIC_ENTRYPOINT],
                "engine": owner.ENGINE_CODE_FILES,
                "discord": [],
            }[role]
            for name in required:
                if fault == "incomplete-engine" and name == owner.ENGINE_CODE_FILES[-1]:
                    continue
                raw = b"raise AssertionError('never execute')"
                write(source / name, raw)
                files[name] = sha(raw)
            if rid == pair[1]:
                doc["source_overlay"] = link = dict(
                    contract="verified_base_explicit_source_overlay_v1",
                    base_receipt=str(base / pair[0] / "release.json"),
                    base_source_sha256=prior,
                    included_sources=[EDIT],
                    unselected_workspace_changes_promoted=False,
                )
                if role == "discord":
                    link.update(
                        {
                            "wrong-parent": dict(
                                base_receipt=str(base / A / "release.json")
                            ),
                            "outside": dict(base_receipt="/private/canary.json"),
                            "wrong-source": dict(base_source_sha256="f" * 64),
                            "promoted": dict(
                                unselected_workspace_changes_promoted=True
                            ),
                            "undeclared": dict(included_sources=[]),
                            "duplicate": dict(included_sources=[EDIT, EDIT]),
                        }.get(fault, {})
                    )
            elif role == "discord" and fault == "remove":
                # A valid parent with an additional member omitted by its child.
                write(source / "scripts/legacy.py", b"# legacy")
                files["scripts/legacy.py"] = sha(b"# legacy")
            elif fault == "cycle" and role == "engine":
                doc["source_overlay"] = dict(
                    base_receipt=str(base / pair[1] / "release.json")
                )
            for part in ("scripts", "stockagent", "stockagent/live"):
                if (source / part).is_dir():
                    (source / part).chmod(0o555)
            bundle = folder / "source.zip"
            bundle.chmod(0o600)
            with zipfile.ZipFile(
                bundle, "w", compression=zipfile.ZIP_DEFLATED
            ) as archive:
                for name in sorted(files):
                    archive.write(source / name, name)
            bundle.chmod(0o444)
            doc["source_bundle"].update(files=files, sha256=sha(bundle.read_bytes()))
            doc["code"]["source_sha256"] = prior = sha(canonical(files))
            replace(receipt, canonical(doc))
            ids["releases"][rid] = sha(receipt.read_bytes())
            folder.chmod(0o555)
    replace(request, canonical(ids))
    others = {
        rid: owner.verify_frozen_source(base / rid / "release.json", root)
        for rid in members
        if rid not in (A, B)
    }
    for path in base.rglob("*"):
        if path.is_file():
            path.read_bytes()
    monkeypatch.setattr(
        readback, "sample", lambda path, *, ui: (root, request, scratch)
    )
    item = readback.package(tmp_path, monkeypatch)
    item.proofs.update(others)
    # As in the public transition tests, emulate the access clocks and
    # read-only flag of the real sealed mount on the writable unit fixture.
    monkeypatch.setattr(reader, "_readonly", lambda _: True)
    receipts = {base / rid / "release.json" for rid in members}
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


@pytest.fixture
def case(tmp_path, monkeypatch):
    return _package(tmp_path, monkeypatch)


def _digest(item, role, rid):
    text = owner.render_drop_in(item.base / rid / "release.json", item.root, role=role)
    return sha(text.encode())


def _pins(item):
    return {role: _digest(item, role, child) for role, (_, child) in PAIRS.items()}


def _argv(item, **changes):
    argv = readback.args(item)
    for role, pin in (_pins(item) | changes).items():
        argv.extend([f"--{role}-sha256", pin])
    return argv


def _reject(argv, capsys):
    assert roles.main(argv) == 2
    streams = capsys.readouterr()
    assert streams.out == ""
    assert streams.err == "Offline service role check rejected.\n"


def test_independent_roles_and_parent_pins_without_side_effects(
    case, capsys, monkeypatch
):
    before = inspect(case.base), stable_controls(case.store)

    def deny(*args, **kwargs):
        pytest.fail("offline role check accessed a real service")

    for method in (
        "install_drop_in",
        "configured_release",
        "verify_unit_bindings",
        "native_owner_pid",
    ):
        monkeypatch.setattr(owner, method, deny)
    assert roles.main(_argv(case)) == 0
    streams = capsys.readouterr()
    assert streams.err == "" and str(case.root) not in streams.out
    result = json.loads(streams.out)
    manifest = result["manifest"]
    assert manifest["scope"] == "offline_service_role_pairs"
    assert result["manifest_sha256"] == sha(canonical(manifest))
    public = result["transition"]
    assert manifest["public_plan_sha256"] == sha(canonical(public["plan"]))
    assert manifest["readback_sha256"] == sha(canonical(public["readback"]))
    assert public["plan"]["steps"] == [A, B, A]
    assert public["readback"]["request_sha256"] == case.digest
    assert set(manifest["roles"]) == set(PAIRS)
    assert sorted(case.seen) == sorted(case.proofs)
    assert manifest["protected_releases"] == sorted([U, *case.proofs])
    for role, (parent, child) in PAIRS.items():
        row = manifest["roles"][role]
        assert (row["parent"], row["current"]) == (parent, child)
        assert row["current_drop_in_sha256"] == _digest(case, role, child)
        assert row["parent_drop_in_sha256"] == _digest(case, role, parent)
        assert row["lineage"]["selected"] == row["lineage"]["changed"] == 1
        assert row["lineage"]["changed_names_sha256"] == sha(
            canonical({"members": [EDIT]})
        )
    assert all(
        manifest[k] is False
        for k in (
            "service_activated",
            "deployment_authorized",
            "retirement_authorized",
            "live_inputs_verified",
        )
    )
    assert before == (inspect(case.base), stable_controls(case.store))


@pytest.mark.parametrize(
    "fault",
    [
        "extra",
        "wrong-parent",
        "outside",
        "wrong-source",
        "promoted",
        "undeclared",
        "duplicate",
        "remove",
        "cycle",
        "incomplete-engine",
    ],
)
def test_invalid_fully_repinned_package(tmp_path, monkeypatch, fault, capsys):
    item = _package(tmp_path, monkeypatch, fault)
    _reject(_argv(item), capsys)
    assert sorted(item.seen) == sorted(item.proofs)


@pytest.mark.parametrize("role", ["engine", "discord"])
def test_explicit_overlay_never_authorizes_live_members(case, role):
    # The ZIP reader rejects these paths earlier. Exercise the policy guard
    # independently, with a valid proof first to rule out unrelated failures.
    old, new = [
        json.loads((case.base / rid / "release.json").read_bytes())
        for rid in PAIRS[role]
    ]
    assert roles._private_pair(role, old, new)["changed"] == 1
    for leaf, kind, _ in owner.LIVE_INPUTS:
        reserved = f"{owner.SERVICE_DIR}/{leaf}"
        if kind == "directory":
            reserved += "/unexpected.py"
        files = new["code"]["files"]
        files[reserved] = sha(b"canary")
        new["source_overlay"]["included_sources"] = sorted([EDIT, reserved])
        with pytest.raises(ValueError):
            roles._private_pair(role, old, new)
        del files[reserved]


def test_missing_wrong_stale_or_interchanged_controls(case, capsys):
    pins = _pins(case)
    argv = _argv(case)
    for bad in (
        argv[:-2],
        argv + argv[-2:],
        argv + ["--unknown", "canary-secret"],
        _argv(case, engine="canary-secret"),
        _argv(case, discord=pins["engine"]),
        _argv(case, engine=pins["discord"], discord=pins["engine"]),
        _argv(case, public=_digest(case, "public", EXTRA)),
        *(
            _argv(case, **{role: _digest(case, role, parent)})
            for role, (parent, _) in PAIRS.items()
        ),
    ):
        _reject(bad, capsys)


@pytest.mark.parametrize("role, index", [("engine", 0), ("discord", 1)])
def test_changed_live_mount_with_recomputed_control(
    case, monkeypatch, capsys, role, index
):
    target = PAIRS[role][index]
    bindings = owner.mount_bindings

    def changed(path, root, *, role="discord"):
        rows = bindings(path, root, role=role)
        if path.parent.name == target:
            src, dst, mode = rows[-1]
            rows[-1] = (src, dst, not mode)
        return rows

    monkeypatch.setattr(owner, "mount_bindings", changed)
    _reject(_argv(case), capsys)


@pytest.mark.parametrize("role,index", [("engine", 0), ("discord", 1)])
def test_renderer_must_not_smuggle_live_paths(case, monkeypatch, capsys, role, index):
    target = PAIRS[role][index]
    render = owner.render_drop_in

    def changed(path, root, *, role="discord"):
        text = render(path, root, role=role)
        if path.parent.name == target:
            return text + "BindPaths=/private/canary:/unapproved\n"
        return text

    monkeypatch.setattr(owner, "render_drop_in", changed)
    _reject(_argv(case), capsys)


@pytest.mark.parametrize("change", ["control", "receipt", "placeholder", "readonly"])
def test_changes_after_final_decision_are_rejected(case, monkeypatch, change):
    controls = _pins(case)
    audit = roles._audit
    version = case.base / PAIRS["engine"][0]
    fired = []

    def race(*args, **kwargs):
        report = audit(*args, **kwargs)
        fired.append(True)
        if change == "control":
            controls["engine"] = "0" * 64
        elif change == "receipt":
            replace(version / "release.json", b"canary")
        elif change == "placeholder":
            replace(version / "source" / owner.SERVICE_DIR / ".env", b"canary")
        else:
            monkeypatch.setattr(reader, "_readonly", lambda p: p != case.store.objects)
        return report

    monkeypatch.setattr(roles, "_audit", race)
    with pytest.raises(ValueError):
        roles.check_roles(
            case.store,
            workspace=case.root,
            pin=case.pin,
            request_sha256=case.digest,
            controls=controls,
        )
    assert fired == [True]
