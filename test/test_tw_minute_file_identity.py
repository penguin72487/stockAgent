"""FD hand-off, private publication and crash cases. Uses only the tiny builder fixture."""

import errno
import fcntl
import os
from pathlib import Path

import pytest

import test_tw_minute_developing_resume as case
from test_tw_minute_developing_resume import run_upgrade as run_upgrade

upgrade = case.upgrade


@pytest.mark.parametrize("reader", [upgrade._read_json, upgrade._sha256])
@pytest.mark.parametrize("replacement", ["directory", "link", "fifo", "same", "fdopen"])
def test_atomic_open_and_cleanup(tmp_path, monkeypatch, reader, replacement):
    target = tmp_path / "manifest.json"
    target.write_bytes(b"{}")
    previous = tmp_path / "previous"
    opened = []
    real = upgrade._open_data

    def replace(path):
        if replacement != "fdopen":
            path.rename(previous)
            if replacement == "directory":
                path.mkdir()
            elif replacement == "link":
                path.symlink_to(previous)
            elif replacement == "fifo":
                os.mkfifo(path)
            else:
                path.write_bytes(b"{}")
        fd = real(path)
        opened.append(fd)
        return fd

    def fail(*args, **kwargs):
        raise IsADirectoryError("fdopen rejected")

    monkeypatch.setattr(upgrade, "_open_data", replace)
    if replacement == "fdopen":
        monkeypatch.setattr(os, "fdopen", fail)
    with pytest.raises((OSError, RuntimeError)):
        reader(target)
    assert bool(opened) == (replacement != "link")
    if opened:
        with pytest.raises(OSError) as caught:
            os.fstat(opened[0])
        assert caught.value.errno == errno.EBADF


@pytest.mark.parametrize(
    "parser", ["read_parquet", "scan_parquet", "read_table", "ParquetFile"]
)
def test_parquet_parser_uses_verified_inode(tmp_path, run_upgrade, monkeypatch, parser):
    out = tmp_path / "out"
    resume = parser == "ParquetFile"
    if resume:
        run_upgrade("out", maximum=1)
    manifest = out / "manifest.json"
    before = manifest.read_bytes() if resume else None
    target = {
        "read_parquet": case._partition(tmp_path / "v4", 0) / "data.parquet",
        "scan_parquet": tmp_path / "seed" / "2330_features.parquet",
        "read_table": tmp_path / "seed" / "0050_features.parquet",
        "ParquetFile": case._partition(out, 0) / "data.parquet",
    }[parser]
    node = target.stat()
    lib = upgrade.pl if parser in {"read_parquet", "scan_parquet"} else upgrade.pq
    original = getattr(lib, parser)
    digest = upgrade.hashlib.file_digest
    hashed, parsed = [], []

    def record(stream, *args, **kwargs):
        if os.path.samestat(os.fstat(stream.fileno()), node):
            hashed.append(stream)
        return digest(stream, *args, **kwargs)

    def redirect(stream, *args, **kwargs):
        if os.path.samestat(os.fstat(stream.fileno()), node):
            other = tmp_path / "unparseable"
            other.write_bytes(b"not a parquet")
            other.replace(target)
            result = original(stream, *args, **kwargs)
            parsed.append(stream)
            return result
        return original(stream, *args, **kwargs)

    monkeypatch.setattr(upgrade.hashlib, "file_digest", record)
    monkeypatch.setattr(lib, parser, redirect)
    with pytest.raises(RuntimeError, match="minute input changed"):
        run_upgrade("out", maximum=1, resume=resume)
    assert len(parsed) == 1 and parsed[0].closed
    if parser in ("read_parquet", "ParquetFile"):
        assert hashed == parsed
    assert (manifest.read_bytes() if manifest.exists() else None) == before


def test_seed_names(tmp_path, run_upgrade, monkeypatch):
    assert upgrade._seed_path(tmp_path, "00919A").parent == tmp_path
    manifest = tmp_path / "v4" / "manifest.json"
    source = case._read(manifest)
    monkeypatch.setattr(
        upgrade, "_session_inputs", lambda *_: pytest.fail("late guard")
    )
    for bad in ("", "../symbol", "/escaped", "A/B", "A\\B", "?", "*.csv", "\0", 3):
        with pytest.raises(RuntimeError):
            upgrade._seed_path(tmp_path, bad)
        case._write(manifest, {**source, "symbols": ["2330", bad]})
        with pytest.raises(RuntimeError, match="source minute manifest is incomplete"):
            run_upgrade("out", maximum=1)
    assert not list((tmp_path / "out").iterdir())


def test_private_writer(tmp_path, run_upgrade, monkeypatch):
    out = tmp_path / "out"
    out.mkdir()
    out.chmod(0o777)
    with pytest.raises(RuntimeError, match="owner-controlled"):
        run_upgrade("out", maximum=1)
    out.chmod(0o700)
    lock = os.open(out, os.O_DIRECTORY)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with pytest.raises(BlockingIOError):
            run_upgrade("out", maximum=1)
    finally:
        os.close(lock)
    assert not list(out.iterdir())
    original = upgrade._publish

    def dropped(*args, **kwargs):
        out.chmod(0o777)
        return original(*args, **kwargs)

    monkeypatch.setattr(upgrade, "_publish", dropped)
    with pytest.raises(RuntimeError, match="owner-controlled"):
        run_upgrade("out", maximum=1)
    assert not list(out.glob("trade_date=*")) and not (out / "manifest.json").exists()


@pytest.mark.parametrize(
    "fault", ["summary.json", "manifest.json", "data.parquet", "EIO", "none"]
)
def test_sync_order_and_retry(tmp_path, run_upgrade, monkeypatch, fault):
    out = run_upgrade("out", maximum=1)
    manifest = out / "manifest.json"
    old = manifest.read_bytes()
    first = case._snapshot(case._partition(out, 0))
    sync = os.fsync
    records = []

    def intercept(fd):
        path = Path(os.readlink(f"/proc/self/fd/{fd}"))
        if path.is_relative_to(out):
            records.append(path.name)
            if path.name == fault:
                os.ftruncate(fd, 1)
            if path.name == "manifest.json" and fault == "EIO":
                raise OSError(errno.EIO, "manifest sync")
        return sync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", intercept)
        if fault == "none":
            run_upgrade("out", maximum=2, resume=True)
            names = ["stage" if n.startswith(".minute-v5-") else n for n in records]
            assert names == [
                "data.parquet",
                "summary.json",
                "stage",
                "out",
                "manifest.json",
                "stage",
                "out",
                "stage",
            ]
        else:
            with pytest.raises(OSError if fault == "EIO" else RuntimeError):
                run_upgrade("out", maximum=2, resume=True)
            assert old == manifest.read_bytes()
    run_upgrade("out", maximum=2, resume=True)
    assert case._read(manifest)["dates"] == list(case.DATES[:2])
    assert first == case._snapshot(case._partition(out, 0))
