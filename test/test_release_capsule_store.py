"""Private scratch only. No real service owner or release is referenced."""

from concurrent.futures import ThreadPoolExecutor
import errno
import hashlib
import io
import os
from pathlib import Path
import stat
import sys
from types import SimpleNamespace
import zipfile

import pytest

from stockagent.data_sync.release_capsule import pack_capsule
from stockagent.data_sync.release_capsule_store import (
    CapsulePin,
    CapsuleStore,
    make_receipt,
)

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="O_TMPFILE and procfs")
METADATA = b'{"owner":"isolated","version":2}\n'
BAD = (OSError, ValueError)


def sha(body):
    return hashlib.sha256(body).hexdigest()


def zipped(name, data):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as z:
        z.writestr(zipfile.ZipInfo(name), data)
    return stream.getvalue()


def build(source):
    name = "source/20261212T235959Z-abcd1234abcd.zip"
    nested = zipped("source.py", source)
    original = zipped(name, nested)
    encoded = pack_capsule(
        original, expected_sha256=sha(original), members={name: sha(nested)}
    )
    body = make_receipt(
        encoded, raw_sha256=sha(original), raw_bytes=len(original), metadata=METADATA
    )
    return SimpleNamespace(
        raw=original,
        data=encoded,
        receipt=body,
        pin=CapsulePin(sha(original), sha(body)),
    )


@pytest.fixture(scope="module")
def first():
    return build(b"A version")


@pytest.fixture(scope="module")
def second():
    return build(b"B version")


@pytest.fixture
def area(tmp_path):
    objects, receipts, output = [
        tmp_path / key for key in ("objects", "receipts", "output")
    ]
    for path in objects, receipts, output:
        path.mkdir(mode=0o700)
    return CapsuleStore(objects, receipts), output


def put(store, example):
    store.install(example.data, example.receipt, pin=example.pin)


def files(store, example):
    return (
        store.objects / (sha(example.data) + ".sac"),
        store.receipts / (example.pin.receipt_sha256 + ".pin"),
    )


def state(paths):
    return [(p.stat().st_ino, p.stat().st_mtime_ns, p.read_bytes()) for p in paths]


def test_immutable_generations_restore_without_index_or_latest(area, first, second):
    store, out = area
    put(store, first)
    original = state(files(store, first))
    put(store, second)
    put(store, first)
    assert state(files(store, first)) == original
    (store.receipts / "latest").write_text(second.pin.receipt_sha256)
    for item in second, first, second:
        assert store.verify(pin=item.pin) == METADATA
        result, metadata = store.restore(out, pin=item.pin)
        assert result == out / (sha(item.raw) + ".zip")
        assert result.read_bytes() == item.raw and metadata == METADATA
        for path in [result, *files(store, item)]:
            info = path.stat()
            assert stat.S_IMODE(info.st_mode) == 0o400 and info.st_nlink == 1
        snapshot = state([result])
        store.restore(out, pin=item.pin)
        assert state([result]) == snapshot
    assert len(list(out.iterdir())) == 2


def test_concurrent_same_and_distinct_receipts(area, first, second):
    store, out = area

    def run(item):
        put(store, item)
        path, meta = store.restore(out, pin=item.pin)
        assert path.read_bytes() == item.raw and meta == METADATA

    with ThreadPoolExecutor(max_workers=4) as jobs:
        list(jobs.map(run, [first, first, second, first, second, second]))
    for directory in store.objects, store.receipts, out:
        assert len(list(directory.iterdir())) == 2


@pytest.mark.parametrize(
    "bad",
    ["", "a" * 63, "A" * 64, "../" + "a" * 61, "a" * 64 + "\n", None, 0, b"a" * 64],
)
def test_reject_bad_pin(bad):
    for fields in [(bad, "a" * 64), ("a" * 64, bad)]:
        with pytest.raises(ValueError):
            CapsulePin(*fields)


@pytest.mark.parametrize(
    "changes",
    [
        dict(raw_bytes=True),
        dict(raw_bytes=0),
        dict(raw_bytes=512 * 1024**2 + 1),
        dict(raw_sha256="xyz"),
        dict(metadata=b""),
        dict(metadata=b"x" * (256 * 1024 + 1)),
        dict(metadata=bytearray(b"x")),
        dict(encoded=bytearray(b"abc")),
        dict(encoded=b""),
    ],
)
def test_reject_bad_envelope(first, changes):
    args = dict(raw_sha256=sha(first.raw), raw_bytes=len(first.raw), metadata=METADATA)
    changes = changes.copy()
    data = changes.pop("encoded", first.data)
    with pytest.raises(ValueError):
        make_receipt(data, **(args | changes))


@pytest.mark.parametrize(
    "kind",
    [
        "swapped",
        "replay",
        "cut",
        "oversize",
        "magic",
        "control",
        "rehashed",
        "rehashed_wrong_original",
        "fake",
    ],
)
def test_reject_mismatch_before_publication(area, first, second, kind):
    store, out = area
    data, body, pin = first.data, first.receipt, first.pin
    if kind == "swapped":
        data = second.data
    elif kind == "replay":
        pin = CapsulePin(second.pin.raw_sha256, pin.receipt_sha256)
    elif kind == "cut":
        body = body[:8]
        pin = CapsulePin(sha(first.raw), sha(body))
    elif kind == "oversize":
        body += b"." * 262144
        pin = CapsulePin(sha(first.raw), sha(body))
    elif kind == "magic":
        body = b"X" + body[1:]
        pin = CapsulePin(sha(first.raw), sha(body))
    elif kind == "control":
        body = body[:-1] + b"!"
    elif kind.startswith("rehashed"):
        data = second.data if kind.endswith("original") else data[:-6] + b"abcdef"
        body = make_receipt(
            data, raw_sha256=sha(first.raw), raw_bytes=len(first.raw), metadata=METADATA
        )
        pin = CapsulePin(sha(first.raw), sha(body))
    else:
        pin = SimpleNamespace(receipt_sha256="../test", raw_sha256=sha(first.raw))
        with pytest.raises(ValueError):
            store.restore(out, pin=pin)
    with pytest.raises(ValueError):
        store.install(data, body, pin=pin)
    assert all(not list(p.iterdir()) for p in (store.objects, store.receipts, out))


@pytest.mark.parametrize("role", ["blob", "receipt", "output"])
@pytest.mark.parametrize(
    "error", ["symlink", "hardlink", "mode", "content", "directory", "pipe"]
)
def test_conflict_is_never_overwritten(area, first, role, error, tmp_path):
    store, out = area
    put(store, first)
    target, _ = store.restore(out, pin=first.pin)
    path = dict(
        zip(("blob", "receipt", "output"), [*files(store, first), target], strict=True)
    )[role]
    if role != "output":
        target.unlink()  # This test's scratch output only.
    other = tmp_path / "other"
    if error == "symlink":
        path.rename(other)
        path.symlink_to(other)
    elif error == "hardlink":
        other.hardlink_to(path)
    elif error == "mode":
        path.chmod(0o600)
    elif error == "content":
        original = path.read_bytes()
        path.chmod(0o600)
        path.write_bytes(b"X" + original[1:])
        path.chmod(0o400)
    else:
        path.unlink()
        if error == "directory":
            path.mkdir()
        else:
            os.mkfifo(path, 0o400)
    inode = path.lstat().st_ino
    with pytest.raises(BAD):
        store.restore(out, pin=first.pin)
    if role != "output":
        with pytest.raises(BAD):
            put(store, first)
        assert not list(out.iterdir())
    assert path.lstat().st_ino == inode


@pytest.mark.parametrize(
    "error", ["equal", "nested", "redirect", "mode", "gone", "output", "relative"]
)
def test_disjoint_private_directories(area, first, error, tmp_path):
    store, out = area
    objects = store.objects
    if error == "equal":
        objects = store.receipts
    elif error == "nested":
        objects = store.receipts / "inside"
        objects.mkdir(mode=0o700)
    elif error == "redirect":
        objects = tmp_path / "alias"
        objects.symlink_to(store.objects, target_is_directory=True)
    elif error == "mode":
        objects.chmod(0o750)
    elif error == "gone":
        objects = tmp_path / "missing"
    elif error == "relative":
        objects = Path(".")
    else:
        put(store, first)
        with pytest.raises(ValueError):
            store.restore(store.receipts, pin=first.pin)
        return
    with pytest.raises(BAD):
        put(CapsuleStore(objects, store.receipts), first)
    assert not list(out.iterdir())


@pytest.mark.parametrize("missing", ["blob", "receipt"])
def test_missing_required_component_refuses_fallback(area, first, second, missing):
    store, out = area
    for example in first, second:
        put(store, example)
    files(store, second)[int(missing == "receipt")].unlink()
    with pytest.raises(FileNotFoundError):
        store.restore(out, pin=second.pin)
    assert not list(out.iterdir())
    assert store.restore(out, pin=first.pin)[0].read_bytes() == first.raw


@pytest.mark.parametrize("event", ["file1", "link1", "dir1", "file2", "link2", "dir2"])
def test_io_error_retry_is_idempotent(area, first, monkeypatch, event):
    store, out = area
    original_fsync, original_link = os.fsync, os.link
    counters = {"dir": 0, "file": 0, "link": 0}

    def inject(key):
        counters[key] += 1
        if f"{key}{counters[key]}" == event:
            raise OSError(errno.ENOSPC, "private fault")

    def sync(fd):
        inject("dir" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file")
        original_fsync(fd)

    def link(*args, **kwargs):
        inject("link")
        return original_link(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", sync)
        patch.setattr(os, "link", link)
        with pytest.raises(OSError) as caught:
            put(store, first)
        assert caught.value.errno == errno.ENOSPC
    blob, receipt = files(store, first)
    assert blob.exists() == (event not in {"file1", "link1"})
    assert receipt.exists() == (event == "dir2")
    if not receipt.exists():
        with pytest.raises(FileNotFoundError):
            store.restore(out, pin=first.pin)
        assert not list(out.iterdir())
    put(store, first)
    assert store.restore(out, pin=first.pin)[0].read_bytes() == first.raw


def test_fully_written_conflicting_generation_wins_race(area, first, monkeypatch):
    store, out = area
    target, _ = files(store, first)
    original = os.link

    def rival(*args, **kwargs):
        target.write_bytes(b"other party")
        target.chmod(0o400)
        original(*args, **kwargs)

    monkeypatch.setattr(os, "link", rival)
    with pytest.raises(ValueError, match="conflict"):
        put(store, first)
    assert target.read_bytes() == b"other party"
    assert not list(store.receipts.iterdir()) and not list(out.iterdir())


def test_root_move_prevents_receipt_commit(area, first, monkeypatch, tmp_path):
    store, _ = area
    original = os.link

    def move(*args, **kwargs):
        original(*args, **kwargs)
        store.objects.rename(tmp_path / "moved")
        store.objects.mkdir(mode=0o700)

    monkeypatch.setattr(os, "link", move)
    with pytest.raises(ValueError, match="binding"):
        put(store, first)
    assert not list(store.objects.iterdir()) and not list(store.receipts.iterdir())


def test_shared_blob_distinct_metadata(area, first):
    store, out = area
    put(store, first)
    blob, _ = files(store, first)
    saved = state([blob])
    body = make_receipt(
        first.data,
        raw_sha256=sha(first.raw),
        raw_bytes=len(first.raw),
        metadata=b"second approval",
    )
    other = CapsulePin(first.pin.raw_sha256, sha(body))
    store.install(first.data, body, pin=other)
    assert len(list(store.objects.iterdir())) == 1 and state([blob]) == saved
    assert len(list(store.receipts.iterdir())) == 2
    assert store.restore(out, pin=other)[1] == b"second approval"
    assert store.restore(out, pin=first.pin)[1] == METADATA


@pytest.mark.parametrize("when", ["before", "during", "after"])
def test_blob_moved_during_receipt_commit(area, first, monkeypatch, tmp_path, when):
    store, out = area
    blob, receipt = files(store, first)
    old_sync, old_link = os.fsync, os.link

    def move():
        blob.rename(tmp_path / "held")

    def intercept(fd):
        old_sync(fd)
        if when == "before" and blob.exists() and stat.S_ISREG(os.fstat(fd).st_mode):
            move()

    def link(src, name, **kwargs):
        if name == receipt.name and when == "during":
            move()
        old_link(src, name, **kwargs)
        if name == receipt.name and when == "after":
            move()

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", intercept)
        patch.setattr(os, "link", link)
        with pytest.raises(FileNotFoundError):
            put(store, first)
    assert receipt.exists() == (when != "before")
    assert (tmp_path / "held").read_bytes() == first.data
    with pytest.raises(FileNotFoundError):
        store.restore(out, pin=first.pin)
    assert not list(out.iterdir())
    put(store, first)
    assert store.verify(pin=first.pin) == METADATA


def test_receipt_changed_after_read_cannot_publish_output(
    area, first, monkeypatch, tmp_path
):
    store, out = area
    put(store, first)
    _, receipt = files(store, first)
    old_sync = os.fsync

    def disturb(fd):
        old_sync(fd)
        if stat.S_ISREG(os.fstat(fd).st_mode):
            receipt.rename(tmp_path / "held")
            receipt.write_bytes(first.receipt)
            receipt.chmod(0o400)

    monkeypatch.setattr(os, "fsync", disturb)
    with pytest.raises(ValueError, match="entry changed"):
        store.restore(out, pin=first.pin)
    assert not list(out.iterdir())
