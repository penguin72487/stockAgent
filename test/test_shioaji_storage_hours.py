"""Hourly capture metadata summaries must preserve the full walk's public totals."""
from datetime import datetime, timedelta, timezone
import json
import os

import pytest

from stockagent.live import shioaji_storage_monitor as monitor

NOW = datetime(2026, 12, 17, 10, 0, tzinfo=timezone.utc)


def _part(directory, number=1, *, when=NOW, legacy=False):
    directory.mkdir(parents=True, exist_ok=True)
    prefix = "" if legacy else "capture=worker.1-"
    path = directory / f"{prefix}worker=01-part={number:06d}-1785309876314056421.parquet"
    path.write_bytes(b"x" * number)
    ns = int(when.timestamp()) * 10**9 + 110
    os.utime(path, ns=(ns, ns))
    return path


def _fixture(tmp_path):
    root = tmp_path / "captures"
    cache = tmp_path / "private"
    cache.mkdir(mode=0o700)
    path = root / "ticks/trade_date=2026-12-18/hour=23"
    a = _part(path, 7, when=NOW - timedelta(days=3))
    b = _part(path, 5, when=NOW - timedelta(days=2), legacy=True)
    c = _part(root / "book_1s/trade_date=2026-12-18/hour=00", 3)
    manifest = root / "manifests"
    manifest.mkdir()
    (manifest / "manifest.json").write_text("{}")
    return root, cache, a, b, c


def _scan(root, cache, *, now=NOW, force=False, dataset="fop_stream"):
    spec = monitor.StorageDatasetSpec(dataset, "test", "source", "realtime", (root,), "")
    options = dict(now=now, force_full_scan=force)
    expected = monitor._scan_dataset(spec, **options)
    actual = monitor._scan_dataset(spec, inventory_cache=cache, **options)
    stats = actual.pop("inventory_reuse")
    assert actual == expected
    return stats


@pytest.mark.parametrize("dataset", ["top200_stream", "fop_stream"])
def test_full_walk_equivalence_midnight_and_late_trade(tmp_path, dataset):
    root, cache, a, b, c = _fixture(tmp_path)
    assert _scan(root, cache, dataset=dataset)["scanned_epoch_roots"] == 2
    assert _scan(root, cache, now=NOW + timedelta(hours=8), dataset=dataset)["avoided_file_stats"] == 3
    _part(a.parent, 11, when=NOW - timedelta(days=28))
    assert _scan(root, cache, dataset=dataset)["avoided_file_stats"] == 1
    assert _scan(root, cache, dataset=dataset)["avoided_file_stats"] == 4
    b.unlink()
    assert _scan(root, cache, dataset=dataset)["avoided_file_stats"] == 1
    _part(a.parent, 13).replace(a)
    assert _scan(root, cache, dataset=dataset)["avoided_file_stats"] == 1
    _part(root / "book_events/trade_date=2026-12-16/hour=20", 4)
    assert _scan(root, cache, dataset=dataset)["avoided_file_stats"] == 3


@pytest.mark.parametrize("item", ["temporary", "dir", "hardlink", "symlink", "mixed", "foreign"])
def test_noncanonical_leaf_never_qualifies(tmp_path, item):
    root, cache, a, b, c = _fixture(tmp_path)
    _scan(root, cache)
    extra = a.with_name("worker=77-part=001-111.parquet")
    if item == "temporary":
        extra = a.with_name(".new-part.partial")
        extra.write_bytes(b"incomplete")
    elif item == "mixed":
        extra = a.with_name("info.json")
        extra.write_text("{}")
    elif item == "dir":
        _part(extra)
    elif item == "hardlink":
        os.link(a, extra)
    elif item == "foreign":
        a.with_name("orphan.parquet").write_bytes(b"unknown")
    else:
        extra.symlink_to(c)
    assert _scan(root, cache)["avoided_file_stats"] == 1
    if item in ("temporary", "mixed"):
        extra.write_bytes(b"still changing")
    assert _scan(root, cache)["avoided_file_stats"] == 1


@pytest.mark.parametrize("fault", ["force", "ttl", "clock", "checksum", "corrupt", "perms", "symlink", "size", "malformed"])
def test_untrusted_cache_is_not_a_source(tmp_path, fault):
    root, cache, a, b, c = _fixture(tmp_path)
    _scan(root, cache)
    meta, = cache.glob("capture-*.json")
    before = meta.read_bytes()
    now = NOW
    if fault == "ttl":
        now += timedelta(days=1)
    elif fault == "clock":
        now -= timedelta(seconds=1)
    elif fault == "checksum":
        data = json.loads(before)
        data["sha256"] = "0" * 64
        meta.write_text(json.dumps(data))
    elif fault == "malformed":
        data = json.loads(before)
        data.pop("sha256")
        for entry in data["hours"].values():
            entry["groups"] = [["123", 0, 1]]
        data["sha256"] = monitor._inventory_digest(data)
        meta.write_text(json.dumps(data))
    elif fault == "perms":
        meta.chmod(0o644)
    elif fault == "corrupt":
        meta.write_text("[]")
    elif fault == "size":
        with meta.open("wb") as file:
            file.truncate(8 * 1024**2 + 1)
    elif fault == "symlink":
        meta.unlink()
        meta.symlink_to(a)
    a.write_bytes(b"out-of-protocol operator repair")
    assert _scan(root, cache, now=now, force=fault == "force")["avoided_file_stats"] == 0
    assert a.read_bytes() == b"out-of-protocol operator repair"


def test_changed_during_enumeration(tmp_path, monkeypatch):
    root, cache, a, b, c = _fixture(tmp_path)
    original = monitor._flat_hour

    def change(directory):
        groups = original(directory)
        if directory == a.parent:
            _part(directory, 23)
        return groups

    monkeypatch.setattr(monitor, "_flat_hour", change)
    spec = monitor.StorageDatasetSpec("fop_stream", "test", "source", "realtime", (root,), "")
    value = monitor._scan_dataset(spec, inventory_cache=cache, now=NOW)
    assert value.pop("inventory_reuse")["changed_during_scan_roots"] == 1
    assert value == monitor._scan_dataset(spec, now=NOW)
    monkeypatch.setattr(monitor, "_flat_hour", original)
    assert _scan(root, cache)["avoided_file_stats"] == 1


def test_immutable_control_failure_is_advisory(tmp_path, monkeypatch):
    root, cache, *_ = _fixture(tmp_path)

    def deny(*args, **kwargs):
        raise OSError("read only")

    monkeypatch.setattr(monitor, "atomic_write_bytes", deny)
    assert _scan(root, cache)["cache_write_errors"] == 1
