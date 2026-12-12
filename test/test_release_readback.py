"""Receipt and namespace checks on synthetic releases, without starting a service."""

import json
import os
import sys
from types import SimpleNamespace

import pytest

from scripts.check_restored_release import main
from stockagent.data_sync.release_capsule_store import CapsulePin, CapsuleStore
from stockagent.live import service_code_release as owner
from stockagent.live import service_release_capsule as sender
from stockagent.live import service_release_readback as rb
from stockagent.live.service_release_restore import restore_release_capsule
from test_pack_release_capsule import (
    A,
    B,
    U,
    canonical,
    empty,
    replace,
    sample,
    sha,
)
from test_restore_release_capsule import inspect, private

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux capsule store")


@pytest.mark.parametrize("case", ["different-root", "bool-as-number", "null"])
def test_refuse_wrong_namespace_on_external_owner_before_store(
    tmp_path, monkeypatch, case
):
    root, request, scratch = sample(tmp_path)
    monkeypatch.setattr(sender, "_readonly", lambda path: True)
    receipt = root / sender._BASE / U / "release.json"
    data = json.loads(receipt.read_bytes())
    namespace = owner.namespace_contract(root)
    if case == "different-root":
        namespace["workspace_root"] = "/other"
    elif case == "bool-as-number":
        namespace["mutable_data_and_configs_preserved"] = 1
    else:
        namespace = None
    data["service_namespace"] = namespace
    replace(receipt, canonical(data))
    ids = json.loads(request.read_bytes())
    ids["ui_owners"][U] = sha(receipt.read_bytes())
    replace(request, canonical(ids))
    with pytest.raises(ValueError):
        sender.pack_release_capsule(
            root,
            request,
            request_sha256=sha(request.read_bytes()),
            scratch_root=scratch,
        )
    empty(scratch)


def package(tmp_path, monkeypatch, ui=U, *, second=False):
    root, request, scratch = sample(tmp_path, ui=ui)
    monkeypatch.setattr(sender, "_readonly", lambda path: True)
    request_sha = sha(request.read_bytes())

    def send(folder):
        report = sender.pack_release_capsule(
            root, request, request_sha256=request_sha, scratch_root=folder
        )
        store = CapsuleStore(folder / "objects", folder / "receipts")
        pin = CapsulePin(report["raw_sha256"], report["receipt_sha256"])
        return report, store, pin

    report, store, pin = send(scratch)
    base = root / sender._BASE
    # Use genuine per-version proofs captured before hiding the originals.
    # Unit tests substitute these proofs because the actual owner traverses
    # directories, changing access times on the writable fixture filesystem.
    proofs = {
        rid: owner.verify_frozen_source(base / rid / "release.json", root)
        for rid in (A, B)
    }
    different = None
    if second == "owner":
        path = base / U / "release.json"
        old = json.loads(path.read_bytes())
        replace(
            path, canonical(dict(old, service_namespace=owner.namespace_contract(root)))
        )
        ids = json.loads(request.read_bytes())
        ids["ui_owners"][U] = sha(path.read_bytes())
        replace(request, canonical(ids))
        request_sha = sha(request.read_bytes())
    elif second:
        leaf = base / A / "source" / owner.ENTRYPOINT
        st = leaf.stat()
        os.utime(leaf, ns=(st.st_atime_ns + 10**11, st.st_mtime_ns))
    if second:
        separate = private(tmp_path / "another")
        private(separate / "objects")
        private(separate / "receipts")
        different = send(separate)
        assert (
            restore_release_capsule(
                different[1], pin=different[2], expected_workspace=root
            )["tree"]
            == "checked"
        )
    root.rename(tmp_path / "original")
    target = private(tmp_path / "private")
    tree = restore_release_capsule(
        store, pin=pin, destination=target, expected_workspace=root
    )
    base.parent.mkdir(parents=True)
    (target / "releases").rename(base)
    seen = []

    def captured(path, workspace):
        assert workspace == root and path == base / path.parent.name / "release.json"
        seen.append(path.parent.name)
        return dict(proofs[path.parent.name])

    monkeypatch.setattr(owner, "verify_frozen_source", captured)
    return SimpleNamespace(
        root=root,
        base=base,
        report=report,
        store=store,
        pin=pin,
        proofs=proofs,
        tree=tree,
        request=request,
        digest=report["request_sha256"],
        seen=seen,
        second=different,
    )


@pytest.fixture
def case(tmp_path, monkeypatch):
    item = package(tmp_path, monkeypatch)
    monkeypatch.setattr(rb, "_readonly", lambda path: True)
    return item


def args(item):
    return [
        "--objects",
        str(item.store.objects),
        "--receipts",
        str(item.store.receipts),
        "--workspace",
        str(item.root),
        "--request-sha256",
        item.digest,
        "--raw-sha256",
        item.pin.raw_sha256,
        "--receipt-sha256",
        item.pin.receipt_sha256,
    ]


def reject(argv, capsys):
    assert main(argv) == 2
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == "Offline service readback failed.\n"


@pytest.mark.parametrize("ui", [None, A, U])
def test_compare_three_pins_and_all_owner_proofs(tmp_path, monkeypatch, capsys, ui):
    item = package(tmp_path, monkeypatch, ui)
    # A real writable mount is never a valid acceptance input.
    reject(args(item), capsys)
    assert item.seen == []
    monkeypatch.setattr(rb, "_readonly", lambda path: True)
    original = inspect(item.base)
    assert main(args(item)) == 0
    proof = json.loads(capsys.readouterr().out)
    assert item.seen == [A, B] and inspect(item.base) == original
    assert proof["scope"] == "offline_native_readback" and proof["schema"] == 1
    assert proof["remote_ack"] is False and proof["service_activated"] is False
    assert proof["tree_entries"] == item.tree["files"] + item.tree["directories"]
    assert proof["code_files"] == 6
    assert proof["container_clock_ns"] == item.tree["container_clock_ns"]
    for name in ("blob", "receipt", "request", "index", "metadata", "raw"):
        assert proof[name + "_sha256"] == item.report[name + "_sha256"]
    request = json.loads(item.request.read_bytes())
    assert proof["ui_receipts"] == request["ui_owners"]
    assert {
        k: v["receipt_sha256"] for k, v in proof["owner_proofs"].items()
    } == request["releases"]
    assert original == inspect(item.base)


@pytest.mark.parametrize("field", ["request", "receipt", "raw"])
@pytest.mark.parametrize("problem", ["absent", "wrong", "duplicate", "abbreviated"])
def test_fail_closed_on_cli_mismatch(case, capsys, field, problem):
    argv = args(case)
    option = "--" + field + "-sha256"
    i = argv.index(option)
    if problem == "absent":
        del argv[i : i + 2]
    elif problem == "wrong":
        argv[i + 1] = "f" * 64
    elif problem == "duplicate":
        argv.extend(argv[i : i + 2])
    else:
        argv[i] = option[:-1]
    reject(argv, capsys)
    assert not case.seen


@pytest.mark.parametrize("ui", [A, U])
@pytest.mark.parametrize("problem", ["omitted", "changed", "extra"])
def test_request_requires_exact_external_and_in_batch_owners(
    tmp_path, monkeypatch, capsys, ui, problem
):
    c = package(tmp_path, monkeypatch, ui)
    monkeypatch.setattr(rb, "_readonly", lambda path: True)
    req = json.loads(c.request.read_bytes())
    if problem == "omitted":
        del req["ui_owners"][ui]
    elif problem == "changed":
        req["ui_owners"][ui] = "7" * 64
    else:
        req["ui_owners"][B] = req["releases"][B]
    c.digest = sha(canonical(req))
    reject(args(c), capsys)
    assert not c.seen


def test_another_correct_capsule_for_same_request_cannot_validate_this_tree(
    tmp_path, monkeypatch, capsys
):
    c = package(tmp_path, monkeypatch, second=True)
    report, c.store, c.pin = c.second
    assert report["request_sha256"] == c.digest
    assert report["raw_sha256"] != c.report["raw_sha256"]
    monkeypatch.setattr(rb, "_readonly", lambda path: True)
    reject(args(c), capsys)
    assert not c.seen


def test_external_owner_changed_receipt_even_if_ui_bytes_unchanged(
    tmp_path, monkeypatch, capsys
):
    c = package(tmp_path, monkeypatch, second="owner")
    report, c.store, c.pin = c.second
    assert report["request_sha256"] != c.digest
    monkeypatch.setattr(rb, "_readonly", lambda path: True)
    # Mismatched request. Even a valid new request must not match the old tree.
    reject(args(c), capsys)
    c.digest = report["request_sha256"]
    reject(args(c), capsys)
    assert not c.seen


@pytest.mark.parametrize("index", [2, 3])
def test_separately_pinned_numeric_account_mismatch(tmp_path, monkeypatch, index):
    root, request, scratch = sample(tmp_path)
    monkeypatch.setattr(sender, "_readonly", lambda path: True)
    original = sender._Inputs.attributes

    def foreign(self, folder, nodes):
        rows = original(self, folder, nodes)
        if owner.ENTRYPOINT in rows:
            rows[owner.ENTRYPOINT][index] += 1
        return rows

    # Model a sender whose numeric account differs at the receiver. The
    # transport hashes are valid, but the in-memory tree must fail preflight.
    monkeypatch.setattr(sender._Inputs, "attributes", foreign)
    report = sender.pack_release_capsule(
        root, request, request_sha256=sha(request.read_bytes()), scratch_root=scratch
    )
    destination = private(tmp_path / "destination")
    with pytest.raises(ValueError):
        restore_release_capsule(
            CapsuleStore(scratch / "objects", scratch / "receipts"),
            pin=CapsulePin(report["raw_sha256"], report["receipt_sha256"]),
            expected_workspace=root,
            destination=destination,
        )
    assert not list(destination.iterdir())


@pytest.mark.parametrize(
    "part", ["workspace", "tree", "code", "control", "empty", "ui", "file", "folder"]
)
def test_reject_writable_scope_even_if_enclosing_mount_is_readonly(
    case, monkeypatch, capsys, part
):
    source = case.base / A / "source"
    writable = {
        "workspace": case.root,
        "tree": case.base,
        "code": source / owner.ENTRYPOINT,
        "empty": source / owner.SERVICE_DIR / "models",
        "ui": case.base / U / "public-ui",
        "control": case.base / B / "release.json",
        "file": next(case.store.objects.iterdir()),
        "folder": case.store.receipts,
    }[part]
    monkeypatch.setattr(rb, "_readonly", lambda p: p.resolve() != writable)
    reject(args(case), capsys)
    assert not case.seen


@pytest.mark.parametrize(
    "part", ["workspace", "outside", "source", "timestamp", "zip", "alias"]
)
def test_no_legacy_reads_of_unexpected_tree(case, capsys, part):
    src = case.base / A / "source"
    if part == "workspace":
        (case.root / "stockagent").mkdir()
    elif part == "outside":
        (case.base.parent / "extra").touch()
    elif part == "source":
        replace(src / owner.ENTRYPOINT, b"changed")
    elif part == "timestamp":
        p = src / owner.ENTRYPOINT
        st = p.stat()
        os.utime(p, ns=(st.st_atime_ns + 1, st.st_mtime_ns))
    elif part == "zip":
        p = case.base / B / "source.zip"
        st = p.stat()
        os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns + 1))
    else:
        alias = case.root.parent / "alias"
        alias.symlink_to(case.root)
        case.root = alias
    reject(args(case), capsys)
    assert not case.seen


@pytest.mark.parametrize(
    "key,wrong",
    [
        ("receipt_sha256", "3" * 64),
        ("source_sha256", "4" * 64),
        ("source_bundle_sha256", "5" * 64),
        ("public_ui_sha256", "6" * 64),
        ("verified_file_count", 2),
        ("verified_file_count", 3.0),
        ("source_files_verified", 1),
        ("data_publication", True),
        ("loaded_service_revision_verified", True),
    ],
)
def test_native_output_bound_to_each_pin(case, capsys, key, wrong):
    case.proofs[B][key] = wrong
    reject(args(case), capsys)
    assert case.seen == [A, B]


@pytest.mark.parametrize("changed", ["atime", "control", "workspace"])
def test_recheck_earlier_member_after_last_owner_call(
    case, capsys, monkeypatch, changed
):
    original = owner.verify_frozen_source

    def swap(path, workspace):
        proof = original(path, workspace)
        if path.parent.name == B:
            if changed == "atime":
                p = case.base / A / "source" / owner.ENTRYPOINT
                st = p.stat()
                os.utime(p, ns=(st.st_atime_ns + 1, st.st_mtime_ns))
            elif changed == "control":
                next(case.store.receipts.iterdir()).chmod(0o600)
            else:
                (workspace / "extra").mkdir()
        return proof

    monkeypatch.setattr(owner, "verify_frozen_source", swap)
    reject(args(case), capsys)
    assert case.seen == [A, B]
