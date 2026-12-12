import json
import ctypes
import errno
import os
import shutil
from pathlib import Path
import pytest

from stockagent.data_sync.immutable_replication import digest, replicate, seal, verify
from stockagent.data_sync import immutable_replication as immutable


def test_atomic_read_open_combines_full_path_guard_and_nonblocking_read(tmp_path, monkeypatch):
    path = tmp_path/'control'
    path.write_bytes(b'original')
    calls = []
    def syscall(number, dfd, target, how, size):
        assert (number.value,dfd.value,target.value,size.value) == (437,-100,os.fsencode(path),24)
        assert how._obj.resolve == 4 and how._obj.mode == 0
        assert how._obj.flags == os.O_RDONLY | os.O_CLOEXEC | os.O_NONBLOCK | os.O_NOFOLLOW
        calls.append(how._obj.flags)
        if len(calls)==1:
            ctypes.set_errno(errno.EINTR)
            return -1
        return os.open(path, how._obj.flags)
    monkeypatch.setattr(immutable, '_OPENAT2', syscall)
    with os.fdopen(immutable.open_readonly_no_symlinks(path),'rb') as fd:
        after = tmp_path/'next'
        after.write_bytes(b'replaced')
        after.replace(path)
        assert fd.read() == b'original'
    assert len(calls)==2


@pytest.mark.parametrize('error', [errno.ENOSYS,errno.EINVAL,errno.EPERM,errno.ENOENT,errno.ELOOP])
def test_atomic_read_open_keeps_capability_and_file_errors_distinct(tmp_path, monkeypatch, error):
    path = tmp_path/'file'
    path.write_bytes(b'control')
    def unavailable(*args):
        ctypes.set_errno(error)
        return -1
    monkeypatch.setattr(immutable, '_OPENAT2', unavailable)
    if error in {errno.ENOENT,errno.ELOOP}:
        with pytest.raises(OSError) as failure:
            immutable.open_readonly_no_symlinks(path)
        assert failure.value.errno == error and immutable._OPENAT2 is unavailable
    else:
        with os.fdopen(immutable.open_readonly_no_symlinks(path),'rb') as fd:
            assert fd.read() == b'control'
        assert immutable._OPENAT2 is None
        (tmp_path/'loop').symlink_to(tmp_path, target_is_directory=True)
        with pytest.raises(ValueError,match='redirected'):
            immutable.open_readonly_no_symlinks(tmp_path/'loop/file')


@pytest.fixture
def sealed(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "觀測.parquet").write_bytes(b"real test contract bytes")
    (source / "nested").mkdir()
    (source / "nested" / "provenance.json").write_text('{"date":"2026-10-05"}')
    seal(source, {"kind": "engineering_contract_fixture"})
    return source


@pytest.fixture
def rclone():
    selected = os.environ.get("STOCKAGENT_TEST_RCLONE") or shutil.which("rclone")
    if not selected:
        pytest.skip("the real rclone integration needs STOCKAGENT_TEST_RCLONE or PATH")
    path = Path(selected)
    assert path.is_file()
    return path


def test_real_copy_retry_noop_and_incomplete_resume(sealed, tmp_path, rclone):
    destination = tmp_path / "destination"
    first = replicate(sealed, destination, rclone)
    before = {p.relative_to(destination).as_posix(): digest(p) for p in destination.rglob("*") if p.is_file()}
    second = replicate(sealed, destination, rclone)
    assert first["delivery_identity_sha256"] == second["delivery_identity_sha256"]
    assert first["command_exit_codes"] == [0, 0]
    assert verify(destination) == verify(sealed)
    (destination / "READY").unlink()
    replicate(sealed, destination, rclone)
    assert {p.relative_to(destination).as_posix(): digest(p) for p in destination.rglob("*") if p.is_file()} == before


def test_replication_reuses_verified_inventory_but_rechecks_source_after_copy(sealed, tmp_path, rclone, monkeypatch):
    inventories = []
    original = immutable.inventory
    expected = original(sealed)

    def record(root):
        inventories.append(root)
        return original(root)

    monkeypatch.setattr(immutable, "inventory", record)
    destination = tmp_path / "destination"
    proof = replicate(sealed, destination, rclone)
    assert inventories == [sealed, destination, sealed, destination]
    assert proof["complete_files"] == len(expected)
    assert proof["complete_bytes"] == sum(row["bytes"] for row in expected.values())
    assert proof["all_files_sha256_verified"] and proof["source_unchanged_verified"]
    assert proof["exact_file_set_verified"]
    assert verify(destination) == verify(sealed)


@pytest.mark.parametrize("mutation", ["payload", "extra", "ready"])
def test_mutation_after_payload_copy_cannot_return_acceptance(sealed, tmp_path, rclone, monkeypatch, mutation):
    original = immutable.subprocess.run

    def mutate_after_copy(argv, **kwargs):
        result = original(argv, **kwargs)
        if argv[1] == "copy":
            if mutation == "payload":
                path = sealed / "觀測.parquet"
                path.write_bytes(b"x" * path.stat().st_size)
            elif mutation == "extra":
                (sealed / "unexpected").write_bytes(b"new observation")
            else:
                (sealed / "READY").write_text("0" * 64 + "\n")
        return result

    monkeypatch.setattr(immutable.subprocess, "run", mutate_after_copy)
    with pytest.raises(ValueError, match="full SHA|READY"):
        replicate(sealed, tmp_path / "destination", rclone)


def test_same_length_conflict_refuses_before_writing(sealed, tmp_path, rclone):
    destination = tmp_path / "destination"
    destination.mkdir()
    original = (sealed / "觀測.parquet").read_bytes()
    (destination / "觀測.parquet").write_bytes(b"x" * len(original))
    with pytest.raises(ValueError, match="conflicting"):
        replicate(sealed, destination, rclone)
    assert not (destination / "manifest.json").exists()
    assert (destination / "觀測.parquet").read_bytes() == b"x" * len(original)


def test_source_mutation_and_extra_file_block_ready(sealed):
    (sealed / "nested/provenance.json").write_text("changed")
    with pytest.raises(ValueError, match="full SHA"):
        verify(sealed)


def test_unknown_destination_member_is_retained(sealed, tmp_path, rclone):
    destination = tmp_path / "destination"
    destination.mkdir()
    (destination / "unknown").write_bytes(b"unique retained evidence")
    with pytest.raises(ValueError, match="unexpected"):
        replicate(sealed, destination, rclone)
    assert (destination / "unknown").exists()


def test_symlink_and_wrong_ready_are_rejected(sealed, tmp_path):
    (sealed / "READY").write_text("0" * 64 + "\n")
    with pytest.raises(ValueError, match="READY"):
        verify(sealed)
    (sealed / "evil").symlink_to(tmp_path)
    with pytest.raises(ValueError, match="redirected"):
        verify(sealed)
