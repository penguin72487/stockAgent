"""Synthetic, offline SACPIN01 service packages. No service or production files."""

from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import zipfile

import pytest

from scripts.verify_release_capsule import main
from stockagent.data_sync import release_capsule_verify
from stockagent.data_sync.release_capsule import pack_capsule
from stockagent.data_sync.release_capsule_store import (
    CapsulePin,
    CapsuleStore,
    make_receipt,
)

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux capsule store")
RID = "20261201T000001Z-abcdef123456"
OWNER = "20261129T120000Z-abcdef123456"
ROOT = Path(__file__).resolve().parents[1]
ERROR = "Offline release capsule verification failed.\n"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def zipped(files):
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as z:
        for name, payload in files.items():
            z.writestr(
                zipfile.ZipInfo(name),
                payload,
                compress_type=zipfile.ZIP_STORED
                if name.startswith("source/")
                else zipfile.ZIP_DEFLATED,
            )
    return data.getvalue()


@pytest.fixture
def private(tmp_path):
    roots = [tmp_path / name for name in ("objects", "receipts", "restore")]
    for p in roots:
        p.mkdir(mode=0o700)
    return CapsuleStore(*roots[:2]), roots[2]


def prepare(
    store, *, owner=OWNER, alter=None, outer=None, index_filter=None, raw_filter=None
):
    code = {"module.py": b"raise SystemExit(99)"}
    source = zipped(code)
    files = {k: sha(v) for k, v in code.items()}
    control = {
        "code": {"files": files, "source_sha256": sha(encode(files))},
        "source_bundle": {"files": files, "sha256": sha(source)},
    }
    data = {"source/" + RID + ".zip": source, "attributes/" + RID: b"{}"}
    ui_hash = None
    if owner is not None:
        static = {"ui/app.js": sha(b"fixture")}
        ui_hash = sha(encode(static))
        control["public_ui"] = {"owner": owner, "files": static, "sha256": ui_hash}
        data["ui/" + owner + "/ui/app.js"] = b"fixture"
        data["ui-attributes/" + owner] = b"{}"
        data["receipts/" + owner] = encode({"public_ui": control["public_ui"]})
    data["receipts/" + RID] = encode(control)
    if outer:
        outer(data)
    index = encode({k: sha(v) for k, v in data.items()})
    data["index.json"] = index_filter(index) if index_filter else index
    raw = zipped(data)
    if raw_filter:
        raw = raw_filter(raw)
    member = "source/" + RID + ".zip"
    blob = pack_capsule(raw, expected_sha256=sha(raw), members={member: sha(source)})
    info = {
        "release": RID,
        "source_sha256": control["code"]["source_sha256"],
        "zip_sha256": sha(source),
        "receipt_sha256": sha(data["receipts/" + RID]),
        "ui_owner": owner,
        "ui_sha256": ui_hash,
    }
    meta = {
        "sha256": sha(raw),
        "bytes": len(raw),
        "index_sha256": sha(data["index.json"]),
        "pins": {RID: info},
    }
    metadata = alter(meta, info) if alter else None
    if metadata is None:
        metadata = encode(meta)
    receipt = make_receipt(
        blob, raw_sha256=sha(raw), raw_bytes=len(raw), metadata=metadata
    )
    pin = CapsulePin(sha(raw), sha(receipt))
    store.install(blob, receipt, pin=pin)
    args = [
        "--objects",
        str(store.objects),
        "--receipts",
        str(store.receipts),
        "--raw-sha256",
        pin.raw_sha256,
        "--receipt-sha256",
        pin.receipt_sha256,
    ]
    return args, raw, metadata


def reject(args, out, capsys):
    assert main([*args, "--restore-dir", str(out)]) == 2
    captured = capsys.readouterr()
    assert captured.err == ERROR and captured.out == ""
    assert not list(out.iterdir())


@pytest.mark.parametrize("owner", [None, RID, OWNER])
def test_verify_and_idempotent_restore(private, capsys, owner):
    store, out = private
    args, raw, metadata = prepare(store, owner=owner)
    assert main(args) == 0
    report = json.loads(capsys.readouterr().out)
    assert report == dict(
        scope="offline_capsule_only",
        raw_sha256=sha(raw),
        receipt_sha256=args[-1],
        raw_bytes=len(raw),
        metadata_sha256=sha(metadata),
        index_sha256=json.loads(metadata)["index_sha256"],
        releases=1,
        ui_owners=int(owner is not None),
        archive_written_or_reused=False,
    )
    assert not list(out.iterdir())
    path = out / (sha(raw) + ".zip")
    prior = None
    for _ in range(2):
        assert main([*args, "--restore-dir", str(out)]) == 0
        assert json.loads(capsys.readouterr().out)["archive_written_or_reused"] is True
        assert list(out.iterdir()) == [path] and path.read_bytes() == raw
        assert path.stat().st_mode & 0o777 == 0o400
        if prior is None:
            prior = path.stat().st_ino
        assert prior == path.stat().st_ino


@pytest.mark.parametrize(
    "alter",
    [
        lambda m, i: m.update(bytes=True),
        lambda m, i: m.update(bytes=m["bytes"] + 1),
        lambda m, i: m.update(sha256="0" * 64),
        lambda m, i: m.update(index_sha256="0" * 64),
        lambda m, i: m.update(path="/outside"),
        lambda m, i: m.update(pins={}),
        lambda m, i: m.update(pins={"../": i}),
        lambda m, i: i.update(release=OWNER),
        lambda m, i: i.update(path="../secret"),
        lambda m, i: i.update(source_sha256="0" * 64),
        lambda m, i: i.update(zip_sha256="a" * 64),
        lambda m, i: i.update(receipt_sha256="b" * 64),
        lambda m, i: i.update(ui_owner=RID),
        lambda m, i: i.update(ui_owner="../owner"),
        lambda m, i: i.update(ui_sha256=None),
        lambda m, i: i.update(ui_sha256="f" * 64),
        lambda m, i: encode(m) + b"\n",
        lambda m, i: b'{"bytes":1,' + encode(m)[1:],
        lambda m, i: b"\xff",
        lambda m, i: b'{"n":NaN}',
    ],
)
def test_rehashed_bad_controls_never_restore(private, capsys, alter):
    store, out = private
    args, _, _ = prepare(store, alter=alter)
    reject(args, out, capsys)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"outer": lambda d: d.update({"../out": b"x"})},
        {"outer": lambda d: d.update({"unexpected": b"x"})},
        {"outer": lambda d: d.update({"oversized": b"x" * (8 * 1024**2 + 1)})},
        {"outer": lambda d: d.pop("attributes/" + RID)},
        {"outer": lambda d: d.update({"receipts/" + OWNER: b'{"public_ui":{}}'})},
        {"outer": lambda d: d.update({"ui/" + OWNER + "/ui/app.js": b"x"})},
        {"index_filter": lambda x: b'{"entry":"hidden",' + x[1:]},
        {
            "index_filter": lambda x: (
                b'{"attributes/' + RID.encode() + b'":"' + b"0" * 64 + b'",' + x[1:]
            )
        },
        {"raw_filter": lambda x: x + b"opaque"},
        {"raw_filter": lambda x: b"prefix" + x},
        {"raw_filter": lambda x: x.replace(b"index.json", b"index.jsoX", 1)},
        {
            "raw_filter": lambda x: x.replace(
                b"receipts/" + OWNER.encode(), b"receipts/" + RID.encode()
            )
        },
    ],
)
def test_rehashed_outer_errors(private, capsys, kwargs):
    store, out = private
    args, _, _ = prepare(store, **kwargs)
    reject(args, out, capsys)


@pytest.mark.parametrize(
    "case",
    [
        "relative",
        "alias",
        "nested",
        "public",
        "repeat",
        "raw",
        "receipt",
        "corrupt",
        "unknown",
        "traversal",
    ],
)
def test_reject_untrusted_inputs(private, capsys, case):
    store, out = private
    args, _, _ = prepare(store)
    if case == "relative":
        args[1] = "relative"
    elif case == "alias":
        alias = out.parent / "alias"
        alias.symlink_to(store.objects)
        args[1] = str(alias)
    elif case == "nested":
        target = store.objects / "other"
        target.mkdir(mode=0o700)
        out = target
    elif case == "public":
        store.receipts.chmod(0o755)
    elif case == "repeat":
        args += args[:2]
    elif case == "raw":
        args[-3] = "0" * 64
    elif case == "receipt":
        args[-1] = "0" * 64
    elif case == "corrupt":
        blob = next(store.objects.iterdir())
        data = blob.read_bytes()
        blob.chmod(0o600)
        blob.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
        blob.chmod(0o400)
    elif case == "unknown":
        args.extend(["--payload", "/secret"])
    else:
        args[1] = str(store.receipts) + "/../objects"
    reject(args, out, capsys)


@pytest.mark.parametrize("role", ["objects", "receipts"])
def test_replacement_during_controls_rejected(private, capsys, monkeypatch, role):
    store, out = private
    args, _, _ = prepare(store)
    inspect = release_capsule_verify._inventory

    def replace_after_inspection(view, meta):
        count = inspect(view, meta)
        path = next(getattr(store, role).iterdir())
        path.rename(path.with_suffix(".moved"))
        return count

    monkeypatch.setattr(release_capsule_verify, "_inventory", replace_after_inspection)
    assert main(args) == 2
    captured = capsys.readouterr()
    assert captured.err == ERROR and captured.out == ""
    assert not list(out.iterdir())


def test_existing_output_conflict_never_replaced(private, capsys):
    store, out = private
    args, raw, _ = prepare(store)
    target = out / (sha(raw) + ".zip")
    target.write_bytes(b"unrelated")
    target.chmod(0o400)
    assert main([*args, "--restore-dir", str(out)]) == 2
    captured = capsys.readouterr()
    assert captured.err == ERROR and captured.out == ""
    assert target.read_bytes() == b"unrelated"
    assert list(out.iterdir()) == [target]


def test_fresh_interpreter_with_only_stdlib_and_four_files(private, tmp_path):
    store, out = private
    args, raw, _ = prepare(store)
    target = tmp_path / "distribution"
    script = Path("scripts/verify_release_capsule.py")
    for rel in [
        script,
        *(
            Path("stockagent/data_sync") / (n + ".py")
            for n in (
                "release_capsule",
                "release_capsule_store",
                "release_capsule_verify",
            )
        ),
    ]:
        (target / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / rel, target / rel)
    received = subprocess.run(
        [sys.executable, "-I", "-S", "-B", str(target / script), *args],
        cwd=out,
        env={},
        check=True,
        capture_output=True,
        timeout=20,
    )
    assert not received.stderr and json.loads(received.stdout)["raw_sha256"] == sha(raw)
    assert not list(out.iterdir())
    assert len([p for p in target.rglob("*") if p.is_file()]) == 4
