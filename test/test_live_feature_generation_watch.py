"""A kernel event is invalidation evidence; missing watches never bless reuse."""
import os
from pathlib import Path
import sys

import pytest

from stockagent.live import completed_inference_cache as cache


@pytest.fixture(autouse=True)
def watchers(monkeypatch):
    cache._reset_feature_generation_watches()
    if sys.platform != "linux":
        pytest.skip("native watcher is Linux-only; production falls back to full scan")
    monkeypatch.setattr(cache, "_watchable_local_directory", lambda _p: True)
    yield
    cache._reset_feature_generation_watches()


def facts(root):
    return cache._parquet_source_generations(feature_roots=(root,))


@pytest.mark.parametrize("change", ["append", "same_size", "replace", "add", "delete", "directory_replace"])
def test_feature_watch_matches_full_scan_after_every_source_change(tmp_path, monkeypatch, change):
    root = tmp_path / "features"
    root.mkdir()
    source = root / "2330_features.parquet"
    source.write_bytes(b"1234")
    original = facts(root)
    assert original and facts(root) == original
    if change == "append":
        with source.open("ab") as handle:
            handle.write(b"5")
    elif change == "same_size":
        old = source.stat()
        source.write_bytes(b"5678")
        os.utime(source, ns=(old.st_atime_ns, old.st_mtime_ns))
    elif change == "replace":
        replacement = root / "replacement"
        replacement.write_bytes(b"1234")
        replacement.replace(source)
    elif change == "add":
        (root / "2317_features.parquet").write_bytes(b"5678")
    elif change == "delete":
        source.unlink()
    else:
        root.rename(tmp_path / "retained")
        root.mkdir()
        (root / source.name).write_bytes(b"1234")
    candidate = facts(root)
    monkeypatch.setenv("STOCKAGENT_LIVE_FEATURE_GENERATION_WATCH", "0")
    assert candidate == facts(root)
    assert candidate != original


def test_verified_watch_reuses_without_relisting_source(tmp_path, monkeypatch):
    (tmp_path / "a_features.parquet").write_bytes(b"data")
    expected = facts(tmp_path)
    monkeypatch.setattr(cache.os, "scandir", lambda *_a, **_kw: pytest.fail("unchanged watch must reuse exact facts"))
    assert facts(tmp_path) == expected


def test_broken_watch_and_nonlocal_filesystem_use_original_complete_scan(tmp_path, monkeypatch):
    source = tmp_path / "a_features.parquet"
    source.write_bytes(b"data")
    facts(tmp_path)
    watch = cache._FEATURE_WATCHES[str(tmp_path)]
    os.close(watch.fd)  # Simulate watch loss; must not turn into a cache hit.
    source.write_bytes(b"new!")
    observed = facts(tmp_path)
    monkeypatch.setattr(cache, "_watchable_local_directory", lambda _p: False)
    assert observed == facts(tmp_path)


def test_symlink_member_never_reuses_a_watch_on_only_its_parent(tmp_path):
    root = tmp_path / "features"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.write_bytes(b"1234")
    (root / "a_features.parquet").symlink_to(outside)
    first = facts(root)
    assert str(root) not in cache._FEATURE_WATCHES
    outside.write_bytes(b"5678")
    assert facts(root) != first


def test_manifest_layout_retains_canonical_validation(tmp_path, monkeypatch):
    from stockagent.data.partitioned_parquet import MANIFEST_SUFFIX
    path = tmp_path / ("a_features.parquet" + MANIFEST_SUFFIX)
    path.write_text('{"malformed_manifest":true}')
    with pytest.raises(ValueError):
        facts(tmp_path)
    assert str(tmp_path) not in cache._FEATURE_WATCHES


def test_watch_loss_event_forces_rescan(tmp_path, monkeypatch):
    source = tmp_path / "a_features.parquet"
    source.write_bytes(b"data")
    expected = facts(tmp_path)
    watch = cache._FEATURE_WATCHES[str(tmp_path)]
    real_read, real_scan = os.read, os.scandir
    events, scans = [b"overflow_or_ignored"], []
    def read(fd, count):
        return events.pop() if fd == watch.fd and events else real_read(fd, count)
    def scan(path):
        scans.append(str(path))
        return real_scan(path)
    monkeypatch.setattr(cache.os, "read", read)
    monkeypatch.setattr(cache.os, "scandir", scan)
    assert facts(tmp_path) == expected
    assert scans


def test_same_source_threads_share_one_scan(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    (tmp_path / "a_features.parquet").write_bytes(b"data")
    real_scan = os.scandir
    scans = []
    def scan(path):
        scans.append(str(path))
        return real_scan(path)
    monkeypatch.setattr(cache.os, "scandir", scan)
    with ThreadPoolExecutor(max_workers=4) as pool:
        values = list(pool.map(lambda _: facts(tmp_path), range(8)))
    assert all(value == values[0] for value in values)
    assert len(scans) == 1


def test_foreign_process_watch_is_not_drained(tmp_path, monkeypatch):
    (tmp_path / "a_features.parquet").write_bytes(b"data")
    expected = facts(tmp_path)
    old = cache._FEATURE_WATCHES[str(tmp_path)]
    old.pid = -1
    assert facts(tmp_path) == expected
    assert old.fd == -1
    assert cache._FEATURE_WATCHES[str(tmp_path)].pid == os.getpid()
