"""Cache reuse must preserve the complete, current GC ownership graph."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from contextlib import contextmanager

import pytest

from stockagent.data_sync import manifest_reference_cache as cache_module
from stockagent.data_sync import packed_snapshots as packed, repack_retirement as retirement
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_backup import signature


@pytest.fixture
def graph(tmp_path, monkeypatch):
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    source, cold = tmp_path/'source', tmp_path/'cold'
    source.mkdir()
    (source/'data').write_bytes(b'source-data')
    released = packed.publish_packed_snapshot(cold, 'fixture', source, node_id='test')
    relative = released.manifest_path.relative_to(cold).as_posix()
    refs = retirement._refs(released.manifest)
    return cold, tmp_path/'reference-cache', relative, released.manifest, refs


def scan(cold, cache_root, targets, *, references=None, stats=None):
    references = references if references is not None else {ref: set() for ref in targets}
    known = retirement.fresh_manifest_references(
        cold, {}, targets, references, cache_root=cache_root, stats=stats)
    return known, references


def test_warm_scan_reuses_all_references_across_different_targets(graph, monkeypatch):
    cold, root, relative, manifest, refs = graph
    first = {manifest['archive']['inventory']['relpath']}
    stats = {}
    scan(cold, root, first, stats=stats)
    assert stats['source_reads'] == 1 and stats['cache_hits'] == 0
    monkeypatch.setattr(retirement, '_read_manifest', lambda *_a: pytest.fail('unchanged source reread'))
    known, owners = scan(cold, root, refs, stats=stats)
    assert known == {Path(relative).stem}
    assert owners == {ref: {relative} for ref in refs}
    assert stats['source_reads'] == 0 and stats['cache_hits'] == 1 and stats['manifests_checked'] == 1


def test_new_shared_manifest_is_read_and_absent_owner_removed(graph, monkeypatch):
    cold, root, relative, manifest, refs = graph
    scan(cold, root, refs)
    new_relative = 'manifests/fixture/fixture-added.json'
    new_path = cold/new_relative
    new_path.write_text(json.dumps({**manifest, 'snapshot_id': 'fixture-added'}))
    stats = {}
    _, owners = scan(cold, root, refs, stats=stats)
    assert owners == {ref: {relative, new_relative} for ref in refs}
    assert stats['source_reads'] == 1 and stats['cache_hits'] == 1
    (cold/relative).unlink()
    _, owners = scan(cold, root, refs, references=owners, stats=stats)
    assert owners == {ref: {new_relative} for ref in refs}
    assert stats['manifests_checked'] == 1 and stats['cache_hits'] == 1


@pytest.mark.parametrize('change', ['ctime', 'inode', 'validator'])
def test_changed_generation_or_validator_revalidates(graph, monkeypatch, change):
    cold, root, relative, manifest, refs = graph
    scan(cold, root, refs)
    path = cold/relative
    before = path.stat()
    if change == 'ctime':
        # Preserve size/mtime: the complete signature must still invalidate.
        path.write_bytes(path.read_bytes())
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        assert signature(path)[-1] != before.st_ctime_ns
    elif change == 'inode':
        replacement = path.with_suffix('.replacement')
        replacement.write_bytes(path.read_bytes())
        os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
        replacement.replace(path)
    else:
        monkeypatch.setattr(retirement, 'MANIFEST_REFERENCE_VALIDATOR_SHA256', 'different-loaded-validator')
    stats = {}
    scan(cold, root, refs, stats=stats)
    assert stats['source_reads'] == 1 and stats['cache_hits'] == 0


@pytest.mark.parametrize('damage', ['checksum', 'binding', 'array', 'empty', 'traversal', 'sqlite'])
def test_damaged_cache_is_a_source_read_not_an_empty_graph(graph, damage):
    cold, root, relative, manifest, refs = graph
    scan(cold, root, refs)
    db_path = next(root.glob('*.sqlite3'))
    if damage == 'sqlite':
        db_path.write_bytes(b'not a sqlite database')
    else:
        with sqlite3.connect(db_path) as db:
            raw, checksum = db.execute('SELECT payload, checksum FROM manifest_refs').fetchone()
            value = json.loads(raw)
            if damage == 'binding':
                value['binding']['cold_identity'] = [0, 0]
            elif damage == 'array':
                value = []
            elif damage == 'empty':
                value['references'] = []
            elif damage == 'traversal':
                value['references'] = ['objects/../outside']
            raw = json.dumps(value).encode()
            checksum = '0'*64 if damage == 'checksum' else hashlib.sha256(raw).hexdigest()
            db.execute('UPDATE manifest_refs SET payload=?,checksum=?', (raw, checksum))
    stats = {}
    _, owners = scan(cold, root, refs, stats=stats)
    assert owners == {ref: {relative} for ref in refs}
    assert stats['source_reads'] == 1 and stats['cache_hits'] == 0


@pytest.mark.parametrize('kind', ['symlink', 'hardlink', 'fifo', 'public-mode'])
def test_unsafe_cache_file_falls_back_without_touching_target(graph, tmp_path, kind):
    cold, root, relative, manifest, refs = graph
    scan(cold, root, refs)
    database = next(root.glob('*.sqlite3'))
    target = tmp_path/'protected'
    original = database.read_bytes()
    database.unlink()
    target.write_bytes(original)
    if kind == 'symlink':
        database.symlink_to(target)
    elif kind == 'hardlink':
        os.link(target, database)
    elif kind == 'fifo':
        os.mkfifo(database)
    else:
        database.write_bytes(original)
        database.chmod(0o644)
    stats = {}
    _, owners = scan(cold, root, refs, stats=stats)
    assert not stats['cache_available'] and stats['source_reads'] == 1
    assert owners == {ref: {relative} for ref in refs}
    assert target.read_bytes() == original


def test_authority_identity_and_cache_reserve_are_independent(graph, tmp_path):
    cold, root, relative, manifest, refs = graph
    scan(cold, root, refs)
    another = tmp_path/'another-cold'
    path = another/relative
    path.parent.mkdir(parents=True)
    path.write_bytes((cold/relative).read_bytes())
    stats = {}
    scan(another, root, refs, stats=stats)
    assert stats['source_reads'] == 1 and stats['cache_hits'] == 0
    assert len(list(root.glob('*.sqlite3'))) == 2
    references = {ref: set() for ref in refs}
    retirement.fresh_manifest_references(cold, {}, refs, references,
        cache_root=root, reserve_bytes=2**64, stats=stats)
    assert stats['cache_available'] and stats['cache_hits'] == 1 and stats['source_reads'] == 0
    assert references == {ref: {relative} for ref in refs}


@pytest.mark.parametrize('change', ['symlink', 'malformed', 'during-read'])
def test_warm_cache_never_hides_invalid_or_racing_source(graph, monkeypatch, change):
    cold, root, relative, manifest, refs = graph
    scan(cold, root, refs)
    path = cold/relative
    if change == 'symlink':
        raw = path.read_bytes()
        target = path.with_suffix('.saved')
        target.write_bytes(raw)
        path.unlink()
        path.symlink_to(target)
        error, message = SnapshotError, 'not a regular file'
    elif change == 'malformed':
        path.write_bytes(b'{}')
        error, message = SnapshotError, 'unsupported'
    else:
        # Invalidate once, then mutate after the original validated read.
        path.write_bytes(path.read_bytes()+b' ')
        original = retirement._read_manifest
        def changed(*args):
            value = original(*args)
            path.write_bytes(path.read_bytes()+b' ')
            return value
        monkeypatch.setattr(retirement, '_read_manifest', changed)
        error, message = SnapshotError, 'changed after census'
    with pytest.raises(error, match=message):
        scan(cold, root, refs)


@pytest.mark.parametrize('single', [False, True])
def test_source_misses_use_bounded_parallel_reads(graph, monkeypatch, single):
    cold, root, relative, manifest, refs = graph
    for index in range(15):
        name = f'fixture-{index}'
        (cold/f'manifests/fixture/{name}.json').write_text(json.dumps({**manifest, 'snapshot_id': name}))
    original = retirement._read_manifest
    lock = threading.Lock()
    active = peak = 0
    def counted(*args):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            time.sleep(0.005)
            return original(*args)
        finally:
            with lock:
                active -= 1
    monkeypatch.setattr(retirement, '_read_manifest', counted)
    if single:
        monkeypatch.setattr(retirement, 'MANIFEST_READ_BYTES', 1)
    stats = {}
    scan(cold, root, refs, stats=stats)
    assert stats['source_reads'] == stats['manifests_checked'] == 16
    assert peak == 1 if single else 1 < peak <= retirement.MANIFEST_STAT_WORKERS


def test_oversized_cached_record_uses_complete_source(graph, monkeypatch):
    cold, root, relative, manifest, refs = graph
    monkeypatch.setattr(cache_module, 'MAX_ENTRY_BYTES', 1)
    scan(cold, root, refs)
    stats = {}
    _, owners = scan(cold, root, refs, stats=stats)
    assert owners == {ref: {relative} for ref in refs}
    assert stats['source_reads'] == 1 and stats['cache_hits'] == 0


def test_workspace_reserve_allows_reading_but_prevents_growing_the_reference_cache(graph, monkeypatch):
    from types import SimpleNamespace

    cold, root, relative, manifest, refs = graph
    observed = signature(cold/relative)
    cache = cache_module.ManifestReferenceCache(root, cold, 'validator')
    cache.put(relative, observed, Path(relative).stem, refs)
    cache.close()
    before = cache.path.stat()
    monkeypatch.setattr(cache_module.shutil,'disk_usage',lambda _path:SimpleNamespace(free=8))
    readonly = cache_module.ManifestReferenceCache(root,cold,'validator',reserve_bytes=8)
    assert readonly.get(relative,observed)==refs
    assert readonly.get(relative,(*observed[:-1], observed[-1]+1)) is None
    readonly.put(relative, observed, Path(relative).stem, {'objects/alternate'})
    readonly.close()
    after = cache.path.stat()
    assert (before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns)


def test_cache_misses_after_directory_identity_changes(graph):
    cold, root, relative, manifest, refs = graph
    cache = cache_module.ManifestReferenceCache(root, cold, 'validator')
    observed = signature(cold/relative)
    cache.put(relative, observed, Path(relative).stem, refs)
    moved = root.with_name(root.name+'-previous')
    root.rename(moved)
    root.mkdir(mode=0o700)
    assert cache.get(relative, observed) is None
    cache.close()


@pytest.mark.parametrize('invalid_namespace', [False, True])
def test_directory_enumeration_runs_in_parallel_and_closes_on_failure(tmp_path, monkeypatch, invalid_namespace):
    cold = tmp_path/'cold'
    metadata = {}
    for index in range(16):
        path = cold/'manifests'/f'dataset-{index:02d}'/'snapshot.json'
        path.parent.mkdir(parents=True)
        path.write_text('{}')
        metadata[path.relative_to(cold).as_posix()] = list(signature(path))
    if invalid_namespace:
        (cold/'manifests/invalid-file').write_text('not a namespace')
    original = os.scandir
    lock = threading.Lock()
    active = peak = 0
    @contextmanager
    def observed(path):
        nonlocal active, peak
        tracked = Path(path).parent == cold/'manifests'
        if tracked:
            with lock:
                active += 1
                peak = max(peak, active)
        try:
            if tracked:
                time.sleep(.01)
            with original(path) as entries:
                yield entries
        finally:
            if tracked:
                with lock:
                    active -= 1
    monkeypatch.setattr(cache_module.os, 'scandir', observed)
    monkeypatch.setattr(retirement, '_read_manifest', lambda *_a: pytest.fail('fixed source reread'))
    if invalid_namespace:
        with pytest.raises(SnapshotError, match='unexpected cold manifest namespace'):
            retirement.fresh_manifest_references(cold, metadata, set(), {})
    else:
        stats = {}
        retirement.fresh_manifest_references(cold, metadata, set(), {}, stats=stats)
        assert stats['manifests_checked'] == 16
        assert 1 < peak <= retirement.MANIFEST_STAT_WORKERS
    assert active == 0


def test_large_manifest_directory_remains_chunked(tmp_path, monkeypatch):
    cold, metadata = tmp_path/'cold', {}
    for index in range(530):
        path = cold/'manifests/one-dataset'/f'snapshot-{index}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{}')
        metadata[path.relative_to(cold).as_posix()] = list(signature(path))
    original = retirement.iter_manifest_signatures
    batches = []
    def observed(*args, **options):
        for batch in original(*args, **options):
            batches.append(len(batch))
            yield batch
    monkeypatch.setattr(retirement, 'MANIFEST_STAT_BATCH', 17)
    monkeypatch.setattr(retirement, 'iter_manifest_signatures', observed)
    monkeypatch.setattr(retirement, '_read_manifest', lambda *_a: pytest.fail('fixed source reread'))
    known = retirement.fresh_manifest_references(cold, metadata, set(), {})
    assert len(known) == 530 and sum(batches) == 530 and max(batches) == 17
