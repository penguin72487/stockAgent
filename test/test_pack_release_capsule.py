"""Synthetic sender tests. No live release, service, SSH or network input."""

from concurrent.futures import ThreadPoolExecutor
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
from threading import Event
import zipfile

import pytest

from scripts.pack_release_capsule import main
from stockagent.data_sync.release_capsule_store import CapsulePin, CapsuleStore
from stockagent.live import service_code_release as owner
from stockagent.live import service_release_capsule as sender

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Linux sealed release store"
)
A = "20261001T010101Z-123456789abc"
B = "20261002T010101Z-abcdef012345"
U = "20260930T010101Z-0123456789ab"
ERR = "Offline service capsule build failed.\n"


def sha(b):
    return hashlib.sha256(b).hexdigest()


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()


def write(p, body, mode=0o444):
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(body)
    p.chmod(mode)


def sample(tmp_path, *, ids=(A, B), ui=U):
    root = tmp_path / "work"
    base = root / sender._BASE
    req = {"schema": 1, "releases": {}, "ui_owners": {}}
    spec = None
    if ui:
        hashes = {}
        for name in sorted(owner.public_asset_members()):
            data = name.encode()
            hashes[name] = sha(data)
            write(base / ui / "public-ui" / name, data)
        spec = dict(owner=ui, files=hashes, sha256=sha(canonical(hashes)))
        if ui not in ids:
            external = canonical({"public_ui": spec})
            write(base / ui / "release.json", external)
            req["ui_owners"][ui] = sha(external)
    for rid in ids:
        selected = base / rid
        src = selected / "source"
        code = {
            owner.ENTRYPOINT: b"raise SystemExit(91)",
            "stockagent/shared.py": b"# shared",
            "scripts/example.py": rid.encode(),
        }
        for name, data in code.items():
            write(src / name, data, 0o555 if name == owner.ENTRYPOINT else 0o444)
        for leaf, kind, _ in owner.LIVE_INPUTS:
            p = src / owner.SERVICE_DIR / leaf
            if kind == "directory":
                p.mkdir()
            else:
                write(p, b"")
        bundle = selected / "source.zip"
        with zipfile.ZipFile(bundle, "x", compression=zipfile.ZIP_DEFLATED) as z:
            for n in code:
                z.write(src / n, n)
        bundle.chmod(0o444)
        files = {k: sha(v) for k, v in code.items()}
        doc = dict(
            schema_version=1,
            state="built",
            code={"files": files, "source_sha256": sha(canonical(files))},
            source_bundle={
                "file": "source.zip",
                "files": files,
                "sha256": sha(bundle.read_bytes()),
            },
            service_namespace=owner.namespace_contract(root),
        )
        if ui:
            doc["public_ui"] = spec
        receipt = canonical(doc)
        write(selected / "release.json", receipt)
        req["releases"][rid] = sha(receipt)
        if ui == rid:
            req["ui_owners"][rid] = sha(receipt)
    for p in base.rglob("*"):
        if p.is_dir():
            p.chmod(0o555)
    # Synthetic tests run on a writable relatime filesystem. Prime access clocks
    # before substituting just the mount flag in unit tests.
    for p in base.rglob("*"):
        if p.is_file():
            p.read_bytes()
    path = tmp_path / "trust" / "request.json"
    write(path, canonical(req), 0o400)
    out = tmp_path / "scratch"
    out.mkdir(mode=0o700)
    for d in ("objects", "receipts"):
        (out / d).mkdir(mode=0o700)
    return root, path, out


def argv(sample):
    root, path, out = sample
    return [
        "--workspace-root",
        str(root),
        "--request",
        str(path),
        "--request-sha256",
        sha(path.read_bytes()),
        "--scratch-root",
        str(out),
    ]


def reject(args, capsys):
    assert main(args) == 2
    output = capsys.readouterr()
    assert output.out == "" and output.err == ERR


def empty(out):
    assert not list((out / "objects").iterdir()) and not list(
        (out / "receipts").iterdir()
    )


def replace(p, data):
    p.chmod(0o600)
    write(p, data)


@pytest.fixture
def approved(tmp_path, monkeypatch):
    monkeypatch.setattr(sender, "_readonly", lambda p: True)
    return sample(tmp_path)


@pytest.mark.parametrize("ui", [None, U, A])
def test_sender_retries_recover_original_bytes_and_attributes(
    tmp_path, monkeypatch, capsys, ui
):
    monkeypatch.setattr(sender, "_readonly", lambda p: True)
    args = sample(tmp_path, ui=ui)
    root, path, out = args
    assert main(argv(args)) == 0
    first = json.loads(capsys.readouterr().out)
    assert first["releases"] == 2 and first["ui_owners"] == int(bool(ui))
    assert first["request_sha256"] == sha(path.read_bytes())
    assert str(tmp_path) not in str(first)

    def snapshot():
        return {
            p.name: (p.stat().st_ino, p.stat().st_mtime_ns)
            for p in out.rglob("*")
            if p.is_file()
        }

    frozen = snapshot()
    assert set(frozen) == {
        first["receipt_sha256"] + ".pin",
        first["blob_sha256"] + ".sac",
    }
    assert main(argv(args)) == 0
    assert first == json.loads(capsys.readouterr().out) and frozen == snapshot()
    store = CapsuleStore(out / "objects", out / "receipts")
    pin = CapsulePin(first["raw_sha256"], first["receipt_sha256"])
    restore = tmp_path / "restored"
    restore.mkdir(mode=0o700)
    archive, data = store.restore(restore, pin=pin)
    meta = json.loads(data)
    assert (
        sha(data) == first["metadata_sha256"]
        and meta["bytes"] == archive.stat().st_size
    )
    base = root / sender._BASE
    with zipfile.ZipFile(archive) as z:
        assert all(i.date_time == (1980, 1, 1, 0, 0, 0) for i in z.infolist())
        assert sha(z.read("index.json")) == meta["index_sha256"]
        index = json.loads(z.read("index.json"))
        assert set(index) == set(z.namelist()) - {"index.json"}
        assert all(sha(z.read(n)) == v for n, v in index.items())
        for rid in (A, B):
            assert (
                z.read("source/" + rid + ".zip")
                == (base / rid / "source.zip").read_bytes()
            )
            assert (
                z.read("receipts/" + rid) == (base / rid / "release.json").read_bytes()
            )
            side = json.loads(z.read("attributes/" + rid))
            assert side["receipt_sha256"] == meta["pins"][rid]["receipt_sha256"]
            assert side["source"][owner.SERVICE_DIR + "/.env"][0] == "file"
            assert side["source"][owner.SERVICE_DIR + "/markets"][0] == "dir"
            assert_rows(base / rid / "source", side["source"])
        if ui:
            assert_rows(
                base / ui / "public-ui", json.loads(z.read("ui-attributes/" + ui))
            )
            for n in owner.public_asset_members():
                assert (
                    z.read("ui/" + ui + "/" + n)
                    == (base / ui / "public-ui" / n).read_bytes()
                )


def assert_rows(root, rows):
    assert set(rows) == {"."} | {str(p.relative_to(root)) for p in root.rglob("*")}
    for name, row in rows.items():
        st = (root / name).lstat()
        role = "dir" if stat.S_ISDIR(st.st_mode) else "file"
        assert row == [
            role,
            stat.S_IMODE(st.st_mode),
            st.st_uid,
            st.st_gid,
            st.st_nlink,
            st.st_mtime_ns,
            st.st_atime_ns,
            [],
        ]


def test_mutable_mount_refused(tmp_path, capsys):
    args = sample(tmp_path)
    reject(argv(args), capsys)
    empty(args[2])


def test_atime_is_part_of_layout_and_needs_fresh_scratch(approved, tmp_path, capsys):
    root, request, scratch = approved
    assert main(argv(approved)) == 0
    before = json.loads(capsys.readouterr().out)
    target = root / sender._BASE / A / "source" / owner.ENTRYPOINT
    st = target.stat()
    os.utime(target, ns=(st.st_atime_ns + 3600 * 10**9, st.st_mtime_ns))
    reject(argv(approved), capsys)
    assert len([p for p in scratch.rglob("*") if p.is_file()]) == 2
    new = tmp_path / "new"
    new.mkdir(mode=0o700)
    for child in ("objects", "receipts"):
        (new / child).mkdir(mode=0o700)
    assert main(argv((root, request, new))) == 0
    after = json.loads(capsys.readouterr().out)
    assert before["request_sha256"] == after["request_sha256"]
    for field in ("raw_sha256", "index_sha256", "receipt_sha256", "blob_sha256"):
        assert before[field] != after[field]


@pytest.mark.parametrize(
    "bad",
    [
        "schema",
        "empty",
        "extra",
        "duplicate",
        "case",
        "release",
        "owner",
        "foreign",
        "missing",
        "unneeded",
        "many",
        "newline",
        "invalid",
        "id",
        "path",
        "control",
        "ambiguous",
    ],
)
def test_invalid_request_never_writes(approved, capsys, bad):
    root, path, out = approved
    request = json.loads(path.read_bytes())
    args = argv(approved)
    if bad == "schema":
        request["schema"] = True
    if bad == "empty":
        request["releases"] = {}
    if bad == "extra":
        request["latest"] = True
    if bad == "case":
        request["releases"][A] = request["releases"][A].upper()
    if bad == "release":
        request["releases"][A] = "0" * 64
    if bad == "owner":
        request["ui_owners"][U] = "0" * 64
    if bad == "foreign":
        request["ui_owners"][A] = "0" * 64
    if bad == "missing":
        request["ui_owners"] = {}
    if bad == "unneeded":
        request["ui_owners"][A] = request["releases"][A]
    if bad == "many":
        request["releases"] = {
            f"20261001T010101Z-{i:012x}": "a" * 64 for i in range(17)
        }
    if bad == "id":
        request["releases"] = {"../private": "0" * 64}
    raw = canonical(request)
    if bad == "duplicate":
        raw = b'{"schema":1,' + raw[1:]
    if bad == "newline":
        raw += b"\n"
    if bad == "invalid":
        raw = b"\xff"
    replace(path, raw)
    args[5] = sha(raw)
    if bad == "path":
        args[1] = "relative"
    if bad == "control":
        args[5] = "0" * 64
    if bad == "ambiguous":
        args += args[:2]
    reject(args, capsys)
    empty(out)


@pytest.mark.parametrize(
    "bad",
    [
        "mode",
        "changed",
        "linked",
        "extra",
        "escape",
        "control",
        "foreign",
        "same",
        "dot",
        "alias",
        "scratch",
        "permissions",
        "outside",
        "ui",
    ],
)
def test_refuses_drift_redirects_and_unsafe_output(approved, tmp_path, capsys, bad):
    root, request, out = approved
    args = argv(approved)
    group = root / sender._BASE / A
    src = group / "source"
    target = src / "stockagent/shared.py"
    if bad == "mode":
        target.chmod(0o644)
    if bad == "changed":
        replace(target, b"replaced")
    if bad == "linked":
        (tmp_path / "link").hardlink_to(target)
    if bad == "extra":
        src.chmod(0o755)
        write(src / "extra", b"x")
        src.chmod(0o555)
    if bad == "escape":
        replace(src / owner.SERVICE_DIR / ".env", b"synthetic unexpected bytes")
    if bad == "control":
        request.chmod(0o644)
    if bad == "foreign":
        replace(group / "source.zip", b"wrong")
    if bad == "same":
        args[-1] = str(root)
    if bad == "dot":
        args[-1] = str(out) + "/../scratch"
    if bad == "alias":
        alias = tmp_path / "linked"
        alias.symlink_to(out)
        args[-1] = str(alias)
    if bad == "scratch":
        write(out / "keep", b"keep")
    if bad == "permissions":
        (out / "objects").chmod(0o755)
    if bad == "outside":
        args[3] = str(group / "release.json")
    if bad == "ui":
        replace(
            root / sender._BASE / U / "public-ui" / min(owner.public_asset_members()),
            b"wrong",
        )
    reject(args, capsys)
    empty(out)


def test_busy_existing_store_untouched(approved, capsys):
    out = approved[2]
    other = out / "objects" / "foreign"
    write(other, b"keep")
    reject(argv(approved), capsys)
    assert (
        list((out / "objects").iterdir()) == [other] and other.read_bytes() == b"keep"
    )
    assert not list((out / "receipts").iterdir())


def test_race_after_owner_verification_refuses_install(approved, monkeypatch, capsys):
    root, _, out = approved
    original = sender.pack_capsule
    target = root / sender._BASE / A / "source" / owner.ENTRYPOINT

    def change(*args, **kwargs):
        encoded = original(*args, **kwargs)
        target.chmod(0o644)
        return encoded

    monkeypatch.setattr(sender, "pack_capsule", change)
    reject(argv(approved), capsys)
    empty(out)


def _build(case):
    root, request, scratch = case
    return sender.pack_release_capsule(
        root, request, request_sha256=sha(request.read_bytes()), scratch_root=scratch
    )


@pytest.mark.parametrize("same_request", [True, False])
@pytest.mark.parametrize("phase", ["request", "readback"])
def test_one_sender_per_scratch(approved, tmp_path, monkeypatch, phase, same_request):
    root, path, out = approved
    request = json.loads(path.read_bytes())
    if not same_request:
        del request["releases"][B]
        path = path.with_name("only-a.json")
        write(path, canonical(request), 0o400)
    contender = (root, path, out)
    entered, resume = Event(), Event()
    module, name = (
        (sender, "_request")
        if phase == "request"
        else (sender.receiver, "verify_release_capsule")
    )
    original = getattr(module, name)

    def hold_owner(*args, **kwargs):
        if not entered.is_set():
            entered.set()
            assert resume.wait(10)
        return original(*args, **kwargs)

    monkeypatch.setattr(module, name, hold_owner)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(_build, approved)
        try:
            assert entered.wait(5)
            with pytest.raises(BlockingIOError):
                pool.submit(_build, contender).result(timeout=3)
            if phase == "request":
                empty(out)
        finally:
            resume.set()
        published = first.result(timeout=5)
    assert _build(approved) == published
    if same_request:
        assert _build(contender) == published
    else:
        with pytest.raises(ValueError):
            _build(contender)
        independent = tmp_path / "independent"
        independent.mkdir(mode=0o700)
        for child in ("objects", "receipts"):
            (independent / child).mkdir(mode=0o700)
        assert _build((root, path, independent))["releases"] == 1
    assert [p.name for p in (out / "objects").iterdir()] == [
        published["blob_sha256"] + ".sac"
    ]
    assert [p.name for p in (out / "receipts").iterdir()] == [
        published["receipt_sha256"] + ".pin"
    ]


@pytest.mark.parametrize("part", [".", "objects", "receipts"])
def test_external_lock_blocks_before_request(approved, monkeypatch, capsys, part):
    _, _, out = approved
    fd = os.open(out / part, os.O_DIRECTORY | os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with monkeypatch.context() as guard:
            guard.setattr(
                sender, "_request", lambda *_: pytest.fail("read request while busy")
            )
            reject(argv(approved), capsys)
            empty(out)
    finally:
        os.close(fd)
    assert _build(approved)["releases"] == 2


@pytest.mark.parametrize("part", [".", "objects", "receipts"])
def test_rebind_before_install_never_redirects_output(
    approved, tmp_path, monkeypatch, part
):
    _, _, out = approved
    folder = out / part
    held = tmp_path / "previous"
    real = sender.pack_capsule

    def relocate(*args, **kwargs):
        encoded = real(*args, **kwargs)
        folder.rename(held)
        folder.mkdir(mode=0o700)
        if part == ".":
            for child in ("objects", "receipts"):
                (folder / child).mkdir(mode=0o700)
        return encoded

    with monkeypatch.context() as change:
        change.setattr(sender, "pack_capsule", relocate)
        with pytest.raises(ValueError, match="binding changed"):
            _build(approved)
    empty(out)
    assert not any(p.is_file() for p in held.rglob("*"))
    folder.rename(tmp_path / "replacement")
    held.rename(folder)
    assert _build(approved)["releases"] == 2


@pytest.mark.parametrize("phase", ["encode", "readback"])
def test_failure_releases_sender_lock_for_exact_retry(approved, monkeypatch, phase):
    _, _, out = approved
    module, name = (
        (sender, "pack_capsule")
        if phase == "encode"
        else (sender.receiver, "verify_release_capsule")
    )

    def fail(*args, **kwargs):
        raise OSError("synthetic interruption")

    with monkeypatch.context() as interrupted:
        interrupted.setattr(module, name, fail)
        with pytest.raises(OSError, match="synthetic interruption"):
            _build(approved)

    def files():
        return {p.name: p.stat().st_ino for p in out.rglob("*") if p.is_file()}

    before = files()
    assert len(before) == (0 if phase == "encode" else 2)
    assert _build(approved)["releases"] == 2
    assert len(files()) == 2
    if before:
        assert files() == before
