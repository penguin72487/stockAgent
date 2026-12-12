"""Offline service restore with synthetic owner releases and independently pinned mistakes."""

import fcntl
import io
import json
import os
from pathlib import Path
import stat
import sys
from types import SimpleNamespace
import zipfile

import pytest

from scripts.restore_release_capsule import main
from stockagent.data_sync.release_capsule import pack_capsule
from stockagent.data_sync.release_capsule_store import (
    CapsulePin,
    CapsuleStore,
    make_receipt,
)
from stockagent.data_sync.release_capsule_verify import verify_release_capsule
from stockagent.live import service_release_capsule as sender
from stockagent.live import service_code_release as owner
from stockagent.live.service_release_restore import restore_release_capsule
from test_pack_release_capsule import A, B, U, canonical, sha, sample, replace

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Linux-only sealed capsule store"
)
BAD = (ValueError, OSError)
EPOCH = 315532800 * 10**9
PLACEHOLDER = owner.SERVICE_DIR + "/.env"


def private(p):
    p.mkdir(mode=0o700)
    return p


def inspect(root):
    """Read without perturbing the very clocks checked on idempotent retry."""
    rows = {}

    def visit(p):
        info = p.lstat()
        directory = stat.S_ISDIR(info.st_mode)
        assert directory or stat.S_ISREG(info.st_mode)
        fd = os.open(p, os.O_RDONLY | os.O_NOATIME | os.O_NOFOLLOW)
        try:
            nodes = sorted(os.listdir(fd)) if directory else []
            if directory:
                content = None
            else:
                with os.fdopen(fd, "rb", closefd=False) as stream:
                    content = sha(stream.read())
            rows[p.relative_to(root).as_posix()] = dict(
                mode=info.st_mode,
                uid=info.st_uid,
                gid=info.st_gid,
                links=info.st_nlink,
                mtime=info.st_mtime_ns,
                atime=info.st_atime_ns,
                xattrs=sorted(os.listxattr(fd)),
                generation=(info.st_dev, info.st_ino, info.st_ctime_ns),
                content=content,
            )
        finally:
            os.close(fd)
        for child in nodes:
            visit(p / child)

    visit(root)
    return rows


def destination_state(folder):
    """Only the caller's 0700 scratch itself may acquire a fresh read time."""
    rows = inspect(folder)
    del rows["."]["atime"]
    return rows


def stable_controls(store):
    """Storage reads may change atime. Names, generations and bytes must stay pinned."""
    return [
        {
            k: {n: v for n, v in row.items() if n != "atime"}
            for k, row in inspect(folder).items()
        }
        for folder in (store.objects, store.receipts)
    ]


def build(tmp_path, ui):
    workspace, request, scratch = sample(tmp_path, ui=ui)
    # Only the mount flag is substituted for the unit fixture. The original
    # owner, inventory, deterministic ZIP, store and verifier all run.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(sender, "_readonly", lambda _: True)
        record = sender.pack_release_capsule(
            workspace,
            request,
            request_sha256=sha(request.read_bytes()),
            scratch_root=scratch,
        )
    store = CapsuleStore(scratch / "objects", scratch / "receipts")
    pin = CapsulePin(record["raw_sha256"], record["receipt_sha256"])
    original = workspace.with_name("offline-original")
    workspace.rename(original)
    assert not workspace.exists()
    return SimpleNamespace(
        root=workspace, original=original, store=store, pin=pin, ui=ui
    )


@pytest.fixture(scope="module")
def source(tmp_path_factory):
    return build(tmp_path_factory.mktemp("direct"), U)


def run(case, dest=None, **kwargs):
    fields = dict(pin=case.pin, expected_workspace=case.root, destination=dest)
    return restore_release_capsule(case.store, **(fields | kwargs))


def accepted(report, state, ui):
    assert report["scope"] == "offline_service_tree"
    assert report["service_activated"] is False
    assert report["container_clock_ns"] == EPOCH
    assert report["tree"] == state
    assert report["releases"] == 2 and report["code_files"] == 6
    assert report["ui_files"] == (len(owner.public_asset_members()) if ui else 0)
    assert report["ui_owners"] == int(ui is not None)
    assert report["receipts"] == (3 if ui == U else 2)


def compare_owner(root, out):
    before, after = inspect(root), inspect(out)
    assert after["."]["atime"] == after["."]["mtime"] == EPOCH
    assert before.keys() == after.keys()
    for name, row in before.items():
        if name == ".":
            continue
        actual = after[name]
        assert row.pop("generation")[:2] != actual.pop("generation")[:2]
        if len(Path(name).parts) == 1 or Path(name).name in {
            "release.json",
            "source.zip",
        }:
            row.update(atime=EPOCH, mtime=EPOCH)
        assert actual == row, name
    for rid in (A, B):
        assert after[rid + "/source/" + PLACEHOLDER]["content"] == sha(b"")
        for leaf in ("markets", "staged_accounts", "models"):
            key = rid + "/source/" + owner.SERVICE_DIR + "/" + leaf
            assert stat.S_ISDIR(after[key]["mode"])
            assert not any(n.startswith(key + "/") for n in after)


@pytest.mark.parametrize("ui,workers", [(None, 1), (A, 2), (U, 8)])
def test_real_sender_checked_created_and_reused_without_source(tmp_path, ui, workers):
    case = build(tmp_path, ui)
    dest = private(tmp_path / "restore")
    before = inspect(tmp_path)
    controls = stable_controls(case.store)
    source = inspect(case.original)
    accepted(run(case, workers=workers), "checked", ui)
    assert inspect(tmp_path).keys() == before.keys() and not case.root.exists()
    accepted(run(case, dest, workers=workers), "created", ui)
    assert os.listdir(dest) == ["releases"]
    compare_owner(case.original / sender._BASE, dest / "releases")
    existing = inspect(dest / "releases")
    accepted(run(case, dest, workers=1), "reused", ui)
    assert inspect(dest / "releases") == existing
    assert stable_controls(case.store) == controls and not case.root.exists()
    assert inspect(case.original) == source


def reissue(original, tmp_path, case):
    """Emulate a mistaken publisher. Recompute index, receipt and external pins."""
    path, meta = original.store.restore(private(tmp_path / "outer"), pin=original.pin)
    meta = json.loads(meta)
    with zipfile.ZipFile(path) as z:
        data = {name: z.read(name) for name in z.namelist() if name != "index.json"}
    receipt = json.loads(data["receipts/" + A])
    fields = json.loads(data["attributes/" + A])
    assets = json.loads(data["ui-attributes/" + U])
    pin = meta["pins"][A]
    if case == "different_inner_generation":
        bundle = data["source/" + B + ".zip"]
        data["source/" + A + ".zip"] = bundle
        pin["zip_sha256"] = receipt["source_bundle"]["sha256"] = sha(bundle)
    elif case == "namespace_type":
        receipt["service_namespace"]["mutable_data_and_configs_preserved"] = 1
    elif case == "prior_ui_rows":
        del assets[min(owner.public_asset_members())]
    elif case == "missing_placeholder":
        del fields["source"][PLACEHOLDER]
    elif case == "writable_source":
        fields["source"][owner.ENTRYPOINT][1] = 0o755
    elif case == "hardlinked":
        fields["source"][owner.ENTRYPOINT][4] = 2
    elif case == "extra_attribute":
        fields["source"][owner.ENTRYPOINT][-1] = ["user.fixture"]
    elif case == "invalid_clock":
        fields["source"][owner.ENTRYPOINT][5] = False
    elif case == "missing_empty_directory":
        del fields["source"][owner.SERVICE_DIR + "/markets"]
    elif case == "wrong_ui_mode":
        assets["."][1] = 0o777
    elif case == "wrong_ui_owner_workspace":
        external = json.loads(data["receipts/" + U])
        external["service_namespace"] = owner.namespace_contract(
            Path("/unrelated/checkout")
        )
        data["receipts/" + U] = canonical(external)
    else:
        assert case == "stale_sidecar_receipt"
    data["receipts/" + A] = canonical(receipt)
    pin["receipt_sha256"] = sha(data["receipts/" + A])
    fields["receipt_sha256"] = (
        meta["pins"][B]["receipt_sha256"]
        if case == "stale_sidecar_receipt"
        else pin["receipt_sha256"]
    )
    data["attributes/" + A] = canonical(fields)
    data["ui-attributes/" + U] = canonical(assets)
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as z:
        outer = sender._Outer(z)
        for name, body in data.items():
            outer.put(name, body, stored=name.startswith("source/"))
        index = canonical(outer.index)
        outer.put("index.json", index)
    raw = output.getvalue()
    meta.update(bytes=len(raw), sha256=sha(raw), index_sha256=sha(index))
    members = {
        "source/" + rid + ".zip": p["zip_sha256"] for rid, p in meta["pins"].items()
    }
    blob = pack_capsule(raw, expected_sha256=sha(raw), members=members)
    body = make_receipt(
        blob, raw_sha256=sha(raw), raw_bytes=len(raw), metadata=canonical(meta)
    )
    trusted = CapsulePin(sha(raw), sha(body))
    assert trusted != original.pin
    store = CapsuleStore(private(tmp_path / "objects"), private(tmp_path / "receipts"))
    store.install(blob, body, pin=trusted)
    assert verify_release_capsule(store, pin=trusted)["scope"] == "offline_capsule_only"
    return SimpleNamespace(store=store, pin=trusted, root=original.root)


@pytest.mark.parametrize(
    "issue",
    [
        "different_inner_generation",
        "namespace_type",
        "prior_ui_rows",
        "stale_sidecar_receipt",
        "missing_placeholder",
        "writable_source",
        "hardlinked",
        "extra_attribute",
        "invalid_clock",
        "missing_empty_directory",
        "wrong_ui_mode",
        "wrong_ui_owner_workspace",
    ],
)
def test_reissued_pins_pass_outer_but_not_service_contract(source, tmp_path, issue):
    case = reissue(source, tmp_path, issue)
    out = private(tmp_path / "target")
    before = stable_controls(case.store)
    for destination in (None, out):
        with pytest.raises(BAD):
            run(case, destination)
        assert not os.listdir(out)
    assert stable_controls(case.store) == before


@pytest.mark.parametrize("bad", [0, 9, -1, True, False, 1.0, "1", None])
def test_invalid_workers_never_write(source, tmp_path, bad):
    out = private(tmp_path / "target")
    with pytest.raises(ValueError):
        run(source, out, workers=bad)
    assert not os.listdir(out)


@pytest.mark.parametrize(
    "problem",
    [
        "relative",
        "wrong_workspace",
        "wrong_pin",
        "public",
        "alias",
        "nested",
        "inside_workspace",
        "ancestor_of_workspace",
        "nonempty",
    ],
)
def test_reject_unsafe_or_inconsistent_destinations(source, tmp_path, problem):
    dest = private(tmp_path / "target")
    kwargs = {}
    if problem == "relative":
        kwargs["destination"] = Path("target")
    elif problem == "wrong_workspace":
        kwargs["expected_workspace"] = tmp_path / "other"
    elif problem == "wrong_pin":
        kwargs["pin"] = CapsulePin("0" * 64, source.pin.receipt_sha256)
    elif problem == "public":
        dest.chmod(0o755)
    elif problem == "alias":
        alias = tmp_path / "alias"
        alias.symlink_to(dest)
        kwargs["destination"] = alias
    elif problem == "nested":
        kwargs["destination"] = source.store.objects
    elif problem == "inside_workspace":
        kwargs["expected_workspace"] = tmp_path
    elif problem == "ancestor_of_workspace":
        kwargs["expected_workspace"] = dest / "previous"
    else:
        (dest / "preserve").write_bytes(b"prior")
    before = destination_state(dest)
    controls = stable_controls(source.store)
    with pytest.raises(BAD):
        run(source, dest, **kwargs)
    assert (
        destination_state(dest) == before and stable_controls(source.store) == controls
    )


@pytest.mark.parametrize(
    "problem",
    [
        "source",
        "zip",
        "receipt",
        "ui",
        "placeholder",
        "extra",
        "extra_version",
        "mtime",
        "atime",
        "parent_atime",
        "parent_mtime",
        "mode",
    ],
)
def test_existing_drift_is_not_repaired_or_replaced(source, tmp_path, problem):
    dest = private(tmp_path / "target")
    run(source, dest)
    releases = dest / "releases"
    base = releases / A
    member = base / "source" / "scripts/example.py"
    if problem == "source":
        replace(member, b"modified")
    elif problem == "zip":
        replace(base / "source.zip", b"broken ZIP")
    elif problem == "receipt":
        replace(base / "release.json", b"{}")
    elif problem == "ui":
        replace(
            releases / U / "public-ui" / min(owner.public_asset_members()), b"changed"
        )
    elif problem == "placeholder":
        replace(base / "source" / PLACEHOLDER, b"fixture")
    elif problem == "extra":
        (dest / "keep").write_bytes(b"keep")
    elif problem == "extra_version":
        releases.chmod(0o700)
        (releases / "unrelated").mkdir()
        releases.chmod(0o555)
    elif problem.endswith("time"):
        target = releases if problem.startswith("parent") else member
        info = target.stat()
        atime = info.st_atime_ns + int(problem.endswith("atime"))
        mtime = info.st_mtime_ns + int(problem.endswith("mtime"))
        os.utime(target, ns=(atime, mtime))
    else:
        member.chmod(0o644)
    before = destination_state(dest)
    with pytest.raises(BAD):
        run(source, dest)
    assert destination_state(dest) == before


def test_private_destination_lock_prevents_competing_writer(source, tmp_path):
    dest = private(tmp_path / "target")
    fd = os.open(dest, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            run(source, dest)
        assert not os.listdir(fd)
    finally:
        os.close(fd)
    accepted(run(source, dest), "created", U)


def test_sync_error_never_accepts_partial_tree(source, tmp_path, monkeypatch):
    dest = private(tmp_path / "target")
    original = os.fsync

    def fail(fd):
        if stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError("synthetic write failure")
        original(fd)

    before = stable_controls(source.store)
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail)
        with pytest.raises(BAD):
            run(source, dest, workers=2)
    assert not (dest / "releases").exists()
    assert stable_controls(source.store) == before
    accepted(run(source, private(tmp_path / "retry")), "created", U)


def argv(case):
    return [
        "--objects",
        str(case.store.objects),
        "--receipts",
        str(case.store.receipts),
        "--raw-sha256",
        case.pin.raw_sha256,
        "--receipt-sha256",
        case.pin.receipt_sha256,
        "--expected-workspace",
        str(case.root),
    ]


def test_cli_verification_and_restore(source, tmp_path, capsys):
    out = private(tmp_path / "delivery")
    args = argv(source)
    for status in ("checked", "created", "reused"):
        assert main(args) == 0
        observed = capsys.readouterr()
        assert (
            not observed.err
            and str(source.root) not in observed.out
            and str(out) not in observed.out
        )
        accepted(json.loads(observed.out), status, U)
        if status == "checked":
            assert not os.listdir(out)
            args += ["--destination", str(out), "--workers", "2"]


@pytest.mark.parametrize(
    "issue",
    [
        "wrong_sha",
        "wrong_root",
        "workers",
        "unknown",
        "missing",
        "repeated",
        "relative",
    ],
)
def test_cli_failure_is_closed_and_redacted(source, tmp_path, capsys, issue):
    args = argv(source)
    if issue == "wrong_sha":
        args[7] = "1" * 64
    elif issue == "wrong_root":
        args[-1] = str(tmp_path / "private")
    elif issue == "workers":
        args += ["--workers", "0"]
    elif issue == "missing":
        args = args[:-2]
    elif issue == "repeated":
        args += args[:2]
    elif issue == "relative":
        args[-1] = "work"
    else:
        args += ["--unexpected", "private"]
    out = private(tmp_path / "output")
    assert main([*args, "--destination", str(out)]) == 2
    captured = capsys.readouterr()
    assert not captured.out and str(tmp_path) not in captured.err
    assert (
        str(source.root) not in captured.err
        and source.pin.receipt_sha256 not in captured.err
    )
    assert not os.listdir(out)
