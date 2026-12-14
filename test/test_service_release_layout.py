"""Exact service source layout from retained ZIPs. Only synthetic fixtures."""

from contextlib import ExitStack
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import sys
import zipfile
import zlib

import pytest

from stockagent.live import service_code_release as release
from stockagent.live import service_release_layout as candidate
from stockagent.live import service_release_restore as restore
from stockagent.runtime_identity import identity_sha256

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Linux O_NOATIME and renameat2"
)
BAD = (ValueError, OSError)
ENTRY = release.ENTRYPOINT
EXAMPLE = {
    ENTRY: b"# launch\n",
    "stockagent/init.py": b"# model",
    "downloader/src.py": b"data",
    "train.py": b"train",
    "scripts/one.py": b"print('one')",
}
EMPTY = "services/discord_bot/.env"
BASE = 1700000000000000000


def sha(body):
    return hashlib.sha256(body).hexdigest()


def frame(files, *, mode=0o444, mutate=None, extra=()):
    expected = {name: sha(body) for name, body in files.items()}
    raw = io.BytesIO()
    with zipfile.ZipFile(raw, "w") as z:
        for name, body in [*files.items(), *extra]:
            info = zipfile.ZipInfo(name)
            info.create_system = 3
            info.external_attr = (
                stat.S_IFREG | (0o555 if name == ENTRY else mode)
            ) << 16
            z.writestr(info, body, compress_type=zipfile.ZIP_DEFLATED)
    data = raw.getvalue()
    doc = dict(
        state="built",
        schema_version=1,
        code=dict(files=expected, source_sha256=identity_sha256(expected)),
        source_bundle=dict(file="source.zip", files=expected, sha256=sha(data)),
        service_namespace=release.namespace_contract(Path("/example/checkout")),
    )
    if mutate:
        mutate(doc)
    return json.dumps(doc, sort_keys=True).encode(), data


def tree(root, files):
    root.mkdir()
    for key, body in {**files, EMPTY: b""}.items():
        p = root / key
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(body)
        p.chmod(0o555 if key == ENTRY else 0o444)
    for leaf in ("markets", "models", "staged_accounts"):
        (root / release.SERVICE_DIR / leaf).mkdir()
    for i, path in enumerate([root, *sorted(root.rglob("*"))]):
        if path.is_dir():
            path.chmod(0o555)
        os.utime(path, ns=(BASE + i * 13 + 3, BASE + i * 17 + 1))


def snap(root):
    result = {}

    def inspect(p):
        s = p.lstat()
        result[str(p.relative_to(root))] = (
            s.st_mode,
            s.st_nlink,
            s.st_uid,
            s.st_gid,
            s.st_mtime_ns,
            s.st_atime_ns,
            s.st_size if p.is_file() else None,
        )
        fd = os.open(p, os.O_RDONLY | os.O_NOATIME)
        try:
            if p.is_dir():
                for n in sorted(os.listdir(fd)):
                    inspect(p / n)
            else:
                result[str(p.relative_to(root))] += (os.read(fd, 4096),)
        finally:
            os.close(fd)

    inspect(root)
    return result


@pytest.fixture
def fixture(tmp_path):
    src = tmp_path / "original"
    scratch = tmp_path / "scratch"
    scratch.mkdir(mode=0o700)
    tree(src, EXAMPLE)
    receipt, bundle = frame(EXAMPLE)
    layout = candidate.capture_layout(src, receipt, bundle, receipt_sha256=sha(receipt))
    return src, scratch, receipt, bundle, layout


def unpack(scratch, receipt, bundle, layout, **kwargs):
    pins = dict(receipt_sha256=sha(receipt), layout_sha256=sha(layout))
    return candidate.restore_layout(scratch, receipt, bundle, layout, **(pins | kwargs))


def test_scoped_members_check_each_read_and_close_on_failure(fixture, monkeypatch):
    _, _, receipt, bundle, _ = fixture
    with pytest.raises(ValueError, match="ZIP member checksum mismatch"):
        with ExitStack() as lifetime:
            nodes = candidate._inventory(
                receipt, bundle, sha(receipt), lifetime=lifetime
            )
            member = nodes[ENTRY].body
            assert isinstance(member, candidate._ZipBody)
            assert all(
                isinstance(nodes[key].body, candidate._ZipBody) for key in EXAMPLE
            )
            assert member.read() == EXAMPLE[ENTRY]
            assert nodes[EMPTY].body == b""
            monkeypatch.setattr(member.archive, "read", lambda _: b"x" * len(member))
            member.read()
    assert member.archive.fp is None


@pytest.mark.parametrize("size", [candidate._MIB, 2 * candidate._MIB + 4])
def test_large_source_readback_bounds_reads_and_compares_to_exact_eof(size):
    class Bounded(io.BytesIO):
        def read(self, n=-1):
            assert 0 < n <= candidate._MIB
            return super().read(n)

    body = b"a" * (size - 4) + b"last"
    assert candidate._matches(Bounded(body), body)
    for other in [body[:-1], body + b"x", body[:-1] + b"z", b"x" + body[1:]]:
        assert not candidate._matches(Bounded(other), body)
    assert candidate._matches(Bounded(b""), b"")
    assert not candidate._matches(Bounded(b"x"), b"")


def test_restores_every_member_metadata_placeholder_and_empty_directory(fixture):
    src, scratch, receipt, bundle, layout = fixture
    reference = snap(src)
    result = unpack(scratch, receipt, bundle, layout)
    assert result == scratch / "source" and snap(result) == reference
    assert all(
        (src / p).lstat().st_ino != (result / p).lstat().st_ino for p in reference
    )
    assert all(
        oct((result / release.SERVICE_DIR / k).stat().st_mode & 0o777) == "0o555"
        for k in ("markets", "models", "staged_accounts")
    )
    assert (result / EMPTY).stat().st_size == 0
    assert (
        candidate.capture_layout(result, receipt, bundle, receipt_sha256=sha(receipt))
        == layout
    )
    with pytest.raises(ValueError, match="scratch"):
        unpack(scratch, receipt, bundle, layout)
    assert snap(result) == snap(src) == reference


@pytest.mark.parametrize(
    "issue",
    [
        "checksum",
        "missing",
        "bad_zip",
        "mode",
        "writable",
        "extra",
        "bytes",
        "linked",
        "redirect",
        "input",
        "lost_empty",
        "receipt",
        "wrong_contract",
        "xattr",
    ],
)
def test_reject_drift_and_unsupported_capture(fixture, issue, tmp_path):
    src, _, receipt, bundle, _ = fixture
    p = src / "scripts/one.py"
    if issue == "checksum":
        bundle = b"x" + bundle[1:]
    elif issue == "missing":
        p.parent.chmod(0o700)
        p.unlink()
        p.parent.chmod(0o555)
    elif issue == "bad_zip":
        bundle = b"no"
        doc = json.loads(receipt)
        doc["source_bundle"]["sha256"] = sha(bundle)
        receipt = json.dumps(doc).encode()
    elif issue == "mode":
        receipt, bundle = frame(EXAMPLE, mode=0o777)
    elif issue == "writable":
        p.chmod(0o644)
    elif issue == "extra":
        p.parent.chmod(0o700)
        (p.parent / "junk").write_bytes(b"x")
        p.parent.chmod(0o555)
    elif issue == "bytes":
        p.chmod(0o600)
        p.write_bytes(b"A" * len(EXAMPLE["scripts/one.py"]))
        p.chmod(0o444)
    elif issue == "linked":
        (tmp_path / "alias").hardlink_to(p)
    elif issue == "redirect":
        p.parent.chmod(0o700)
        p.rename(tmp_path / "external")
        p.symlink_to(tmp_path / "external")
        p.parent.chmod(0o555)
    elif issue == "input":
        (src / EMPTY).chmod(0o600)
        (src / EMPTY).write_bytes(b"placeholder must stay empty")
        (src / EMPTY).chmod(0o444)
    elif issue == "lost_empty":
        (src / release.SERVICE_DIR).chmod(0o700)
        (src / release.SERVICE_DIR / "markets").rmdir()
        (src / release.SERVICE_DIR).chmod(0o555)
    elif issue == "receipt":
        receipt = b"{}"
    elif issue == "wrong_contract":
        receipt, bundle = frame(
            EXAMPLE, mutate=lambda d: d.update(service_namespace={})
        )
    else:
        p.chmod(0o600)
        try:
            os.setxattr(p, "user.fixture", b"x")
        except OSError:
            pytest.skip("user xattrs unavailable")
        p.chmod(0o444)
    with pytest.raises(BAD):
        candidate.capture_layout(src, receipt, bundle, receipt_sha256=sha(receipt))


@pytest.mark.parametrize(
    "name",
    [
        "../escape",
        "/user",
        "scripts//x",
        "scripts/./x.py",
        "scripts/../outside",
        "scripts/bytecode.pyc",
        "stockagent/__pycache__/a",
        "scripts/.env",
        EMPTY,
        "services/discord_bot/models/hidden.py",
        "services/discord_bot/new/child.py",
        "scripts/x\\y",
        "other/folder",
        "train.py/file",
        "downloader",
        "scripts/one.py/abc",
    ],
)
def test_reject_extra_paths_before_write(fixture, name):
    _, scratch, _, _, side = fixture
    receipt, bundle = frame({**EXAMPLE, name: b"bad"})
    with pytest.raises(
        ValueError, match="invalid frozen service member|file is also a directory"
    ):
        unpack(scratch, receipt, bundle, side)
    assert not list(scratch.iterdir())


@pytest.mark.parametrize(
    "issue",
    [
        "torn",
        "surplus",
        "compressed_bomb",
        "altered_zip",
        "wrong_pin",
        "swapped",
        "bad_side_sha",
        "magic",
        "short",
        "empty",
        "different_inventory",
        "invalid_zlib",
    ],
)
def test_reject_invalid_or_wrong_sidecar(fixture, issue):
    _, scratch, receipt, bundle, side = fixture
    header = side[: candidate._HEADER.size]
    pins = {}
    if issue == "torn":
        side = side[:-1]
    elif issue == "surplus":
        side += zlib.compress(b"leftover")
    elif issue == "compressed_bomb":
        side = header + zlib.compress(b"." * 2**20)
    elif issue == "altered_zip":
        bundle = bundle[:-1] + b"!"
    elif issue == "wrong_pin":
        pins = dict(receipt_sha256="0" * 64)
    elif issue == "swapped":
        receipt, bundle = frame({**EXAMPLE, "train.py": b"other"})
    elif issue == "bad_side_sha":
        pins = dict(layout_sha256="f" * 64)
    elif issue == "magic":
        side = b"X" + side[1:]
    elif issue == "short":
        side = header + zlib.compress(b"")
    elif issue == "empty":
        side = b""
    elif issue == "different_inventory":
        receipt, bundle = frame(
            EXAMPLE, mutate=lambda r: r["code"].update(source_sha256="0" * 64)
        )
    else:
        side = header + b"random"
    with pytest.raises(ValueError):
        unpack(scratch, receipt, bundle, side, **pins)
    assert not list(scratch.iterdir())


@pytest.mark.parametrize(
    "issue",
    ["redirect", "busy", "parent", "mode", "sync", "replace", "conflict", "short_read"],
)
def test_cannot_replace_or_partially_publish(fixture, tmp_path, monkeypatch, issue):
    original, scratch, receipt, bundle, side = fixture
    before = snap(original)
    if issue == "redirect":
        link = tmp_path / "link"
        link.symlink_to(scratch, target_is_directory=True)
        scratch = link
    elif issue == "busy":
        (scratch / "old").write_bytes(b"retain")
    elif issue == "parent":
        scratch = scratch / ".." / "scratch"
    elif issue == "mode":
        scratch.chmod(0o750)
    elif issue == "sync":

        def bad(fd):
            raise OSError("sync failed")

        monkeypatch.setattr(os, "fsync", bad)
    elif issue == "short_read":
        monkeypatch.setattr(candidate, "_timestamps", lambda *args: b"unexpected")
    elif issue == "replace":

        def stop(*args):
            raise OSError("private interruption")

        monkeypatch.setattr(candidate, "rename_without_overwrite", stop)
    else:
        real = candidate.rename_without_overwrite

        def rival(src, dst):
            dst.mkdir()
            (dst / "keep").write_bytes(b"first")
            real(src, dst)

        monkeypatch.setattr(candidate, "rename_without_overwrite", rival)
    with pytest.raises(BAD):
        unpack(scratch, receipt, bundle, side)
    if issue == "conflict":
        assert (scratch / "source" / "keep").read_bytes() == b"first"
    elif issue == "busy":
        assert (scratch / "old").read_bytes() == b"retain"
    else:
        assert not list(scratch.iterdir())
    assert snap(original) == before


@pytest.mark.parametrize("writers", [1, 2, 4, 8])
def test_parallel_recovery_preserves_durability_and_identity(
    fixture, monkeypatch, writers
):
    src, scratch, receipt, bundle, layout = fixture
    seen = []
    original = os.fsync

    def count(fd):
        original(fd)
        seen.append(os.fstat(fd).st_ino)

    monkeypatch.setattr(os, "fsync", count)
    result = unpack(scratch, receipt, bundle, layout, workers=writers)
    expected = snap(src)
    assert snap(result) == expected
    assert all((result / key).lstat().st_ino in seen for key in expected)
    assert scratch.stat().st_ino in seen


@pytest.mark.parametrize("writers", [0, -1, True, "2", 9])
def test_reject_invalid_writers(fixture, writers):
    _, scratch, receipt, bundle, layout = fixture
    with pytest.raises(ValueError, match="writer count"):
        unpack(scratch, receipt, bundle, layout, workers=writers)
    assert not list(scratch.iterdir())


def test_failed_worker_never_publishes(fixture, monkeypatch):
    src, scratch, receipt, bundle, layout = fixture
    original = os.fsync
    seen = []

    def fail_one(fd):
        if stat.S_ISREG(os.fstat(fd).st_mode) and not seen:
            seen.append(True)
            raise OSError("synthetic writer failure")
        original(fd)

    monkeypatch.setattr(os, "fsync", fail_one)
    with pytest.raises(OSError, match="synthetic writer"):
        unpack(scratch, receipt, bundle, layout, workers=4)
    assert seen and not list(scratch.iterdir())
    assert (
        candidate.capture_layout(src, receipt, bundle, receipt_sha256=sha(receipt))
        == layout
    )


@pytest.mark.parametrize("flag", [1, 1.0, "true", None, 0, False])
def test_nested_namespace_type_is_strict(fixture, flag):
    src, scratch, _, _, layout = fixture
    receipt, bundle = frame(
        EXAMPLE,
        mutate=lambda doc: doc["service_namespace"].update(
            mutable_data_and_configs_preserved=flag
        ),
    )
    with pytest.raises(ValueError, match="namespace"):
        candidate.capture_layout(src, receipt, bundle, receipt_sha256=sha(receipt))
    with pytest.raises(ValueError, match="namespace"):
        unpack(scratch, receipt, bundle, layout)
    assert not list(scratch.iterdir())


@pytest.mark.parametrize("key", [b"state", b"entrypoint", b"source_sha256", b"files"])
def test_duplicate_fields_are_not_silently_ignored(fixture, key):
    src, scratch, receipt, bundle, layout = fixture
    prefix = b'"' + key + b'":'
    assert prefix in receipt
    duplicate = receipt.replace(prefix, prefix + b"null, " + prefix, 1)
    with pytest.raises(ValueError, match="duplicate"):
        candidate.capture_layout(src, duplicate, bundle, receipt_sha256=sha(duplicate))
    with pytest.raises(ValueError, match="duplicate"):
        unpack(scratch, duplicate, bundle, layout)
    assert not list(scratch.iterdir())


def test_namespace_type_is_strict(fixture):
    _, scratch, _, _, layout = fixture
    receipt, bundle = frame(EXAMPLE, mutate=lambda doc: doc.update(schema_version=True))
    with pytest.raises(ValueError, match="receipt"):
        unpack(scratch, receipt, bundle, layout)
    assert not list(scratch.iterdir())


def test_no_privileged_cross_parent_move_of_sealed_tree(fixture, monkeypatch):
    _, scratch, receipt, bundle, layout = fixture
    publish = candidate.rename_without_overwrite

    def same_parent(src, dst):
        assert os.path.samestat(src.parent.stat(), dst.parent.stat())
        assert stat.S_IMODE(src.lstat().st_mode) == 0o555
        publish(src, dst)

    monkeypatch.setattr(candidate, "rename_without_overwrite", same_parent)
    assert unpack(scratch, receipt, bundle, layout) == scratch / "source"


def test_changed_child_at_publication_refuses_success(fixture, monkeypatch):
    _, scratch, receipt, bundle, layout = fixture
    publish = candidate.rename_without_overwrite

    def disturb(src, dst):
        path = src / "scripts/one.py"
        st = path.stat()
        path.chmod(0o600)
        path.write_bytes(b"!" * st.st_size)
        path.chmod(0o444)
        os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
        publish(src, dst)

    monkeypatch.setattr(candidate, "rename_without_overwrite", disturb)
    with pytest.raises(ValueError, match="bytes differ"):
        unpack(scratch, receipt, bundle, layout)
    assert (scratch / "source").is_dir()


def test_directory_sync_failure_leaves_unaccepted_output_for_inspection(
    fixture, monkeypatch, tmp_path
):
    src, scratch, receipt, bundle, layout = fixture
    real = os.fsync

    def fail(fd):
        if os.path.samestat(os.fstat(fd), scratch.stat()):
            raise OSError("late fsync")
        real(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail)
        with pytest.raises(OSError, match="late fsync"):
            unpack(scratch, receipt, bundle, layout)
    assert snap(scratch / "source") == snap(src)
    with pytest.raises(ValueError, match="empty"):
        unpack(scratch, receipt, bundle, layout)
    fresh = tmp_path / "another"
    fresh.mkdir(mode=0o700)
    assert snap(unpack(fresh, receipt, bundle, layout)) == snap(src)


def test_directory_change_during_inventory(fixture, monkeypatch):
    src, _, receipt, bundle, _ = fixture
    original = os.listdir

    def changed(fd):
        names = original(fd)
        if isinstance(fd, int) and os.path.samestat(os.fstat(fd), src.stat()):
            src.chmod(0o700)
            (src / "extra").write_bytes(b"")
            src.chmod(0o555)
        return names

    monkeypatch.setattr(os, "listdir", changed)
    with pytest.raises(ValueError, match="directory changed"):
        candidate.capture_layout(src, receipt, bundle, receipt_sha256=sha(receipt))


@pytest.mark.parametrize("published", [False, True])
def test_scratch_must_stay_private_through_readback(fixture, monkeypatch, published):
    _, scratch, receipt, bundle, layout = fixture
    timestamps = candidate._timestamps
    target = scratch / "source"

    def change_mode(path, nodes):
        stamps = timestamps(path, nodes)
        if (path == target) == published:
            scratch.chmod(0o750)
        return stamps

    monkeypatch.setattr(candidate, "_timestamps", change_mode)
    with pytest.raises(ValueError, match="binding changed"):
        unpack(scratch, receipt, bundle, layout)
    assert stat.S_IMODE(scratch.stat().st_mode) == 0o750
    assert target.is_dir() == published


def test_reuse_refuses_changed_child_during_destination_fsync(tmp_path, monkeypatch):
    class Package:
        keys = ["version"]

        @staticmethod
        def tree(rid, lifetime):
            return restore._Tree(
                {
                    ".": candidate._Node(None, 0o555),
                    "release.json": candidate._Node(b"{}", 0o444),
                },
                {},
            )

    scratch = tmp_path / "scratch"
    scratch.mkdir(mode=0o700)
    fd = os.open(scratch, candidate._DIRECTORY)
    try:
        args = Package(), (), scratch, fd, 1
        assert restore._publish(*args) == "created"
        assert restore._publish(*args) == "reused"
        leaf = scratch / "releases/version/release.json"
        original = leaf.stat()
        sync = os.fsync

        def disturb(other):
            sync(other)
            if other == fd:
                leaf.chmod(0o600)

        monkeypatch.setattr(os, "fsync", disturb)
        with pytest.raises(ValueError):
            restore._publish(*args)
        assert os.path.samestat(original, leaf.stat())
        assert stat.S_IMODE(leaf.stat().st_mode) == 0o600
    finally:
        os.close(fd)
